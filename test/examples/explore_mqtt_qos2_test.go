package examples_test

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	v5 "github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	comqtt "github.com/wind-c/comqtt/v2/mqtt"
	"github.com/wind-c/comqtt/v2/mqtt/hooks/auth"
	"github.com/wind-c/comqtt/v2/mqtt/listeners"
)

const (
	pinnedMQTTPublishResetPlan = "dial:mqtt:conn@3=reset"
	pinnedMQTTPubrelResetPlan  = "dial:mqtt:conn@6=reset"
)

type mqttQoS2Phase uint8

const (
	mqttQoS2SendPublish mqttQoS2Phase = iota
	mqttQoS2SendPubrel
	mqttQoS2Complete
)

func TestExploreMQTTQoS2Reconnect(t *testing.T) {
	runScenario := func(resendOnReset bool) func(x *explore.T) {
		return func(x *explore.T) {
			retriedPublish := x.Goal("retried-after-disconnect")
			resumedPubrel := x.Goal("resumed-pubrel")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			// AttachNet records the wiretest.Net trace for failure.pcapng without
			// injecting automatic packet/accept faults; WrapDialContext drives
			// the client-side TCP write resets below.
			x.AttachNet(vnet)

			broker := comqtt.New(&comqtt.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			if err := broker.AddHook(new(auth.AllowHook), nil); err != nil {
				x.Fatal(err)
			}
			ln := vnet.MustListen("tcp", "10.0.0.1:1883")
			if err := broker.AddListener(listeners.NewNet("explore", ln)); err != nil {
				x.Fatal(err)
			}
			if err := broker.Serve(); err != nil {
				x.Fatal(err)
			}
			x.Cleanup(func() { _ = broker.Close() })

			subHost := vnet.NewHost("10.0.0.2")
			subConn, err := subHost.DialContext(x.Context(), "tcp", "10.0.0.1:1883")
			if err != nil {
				x.Fatal(err)
			}
			defer subConn.Close()
			mqttConnectV5(x, subConn, "subscriber", 0)
			mqttSubscribeV5(x, subConn, "home")

			pubHost := vnet.NewHost("10.0.0.3")
			dial := x.WrapDialContext(
				pubHost.DialContext,
				"dial:mqtt",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferReset()),
				),
			)

			// Publish one QoS 2 message with persistent session (3600s).
			// Retain packet ID and handshake phase across reconnects so a reset
			// after PUBREC resumes with PUBREL instead of resending PUBLISH.
			const packetID uint16 = 1
			phase := mqttQoS2SendPublish
			sentPublish := false
			for attempt := range 4 {
				conn, err := dial(x.Context(), "tcp", "10.0.0.1:1883")
				if err != nil {
					continue
				}
				sessionPresent, err := mqttTryConnectV5(conn, "publisher", 3600)
				if err != nil {
					_ = conn.Close()
					continue
				}
				if phase == mqttQoS2SendPubrel && !sessionPresent {
					_ = conn.Close()
					x.Fatal("broker did not preserve persistent session after PUBREC")
				}
				if phase == mqttQoS2SendPublish {
					dup := sentPublish && sessionPresent && resendOnReset
					sentPublish = true
					if err := mqttSendPublishWaitPubrec(conn, "home", "alarm", packetID, dup); err != nil {
						_ = conn.Close()
						if !resendOnReset {
							// Buggy publisher stops retrying after a mid-handshake reset.
							break
						}
						continue
					}
					phase = mqttQoS2SendPubrel
				} else if attempt > 0 {
					resumedPubrel.Reach()
				}
				if err := mqttSendPubrelWaitPubcomp(conn, packetID); err != nil {
					_ = conn.Close()
					if !resendOnReset {
						break
					}
					continue
				}
				_ = conn.Close()
				phase = mqttQoS2Complete
				if attempt > 0 {
					retriedPublish.Reach()
				}
				break
			}

			if phase != mqttQoS2Complete {
				x.Fatal("QoS 2 publish did not complete")
			}

			got := mqttReceiveV5(subConn)
			if len(got) != 1 || got[0] != "alarm" {
				x.Fatalf("subscriber received %v, want [alarm]", got)
			}
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(false), explore.WithMaxFaults(1))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len(), "expected minimal 1-fault counterexample, got plan %s", f.Plan)
		assert.Equal(t, pinnedMQTTPublishResetPlan, f.Plan.String())
		t.Logf("minimal counterexample:\n%s", expErr.Error())

		require.NotEmpty(t, f.PCAPNG)
		assert.Equal(t, "failure.pcapng", filepath.Base(f.PCAPNG))
		parsed, rerr := readPCAPNGBlocks(f.PCAPNG)
		require.NoError(t, rerr)
		assert.NotEmpty(t, parsed.epbs)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(false), explore.WithReplay(pinnedMQTTPublishResetPlan))
		require.Error(t, err)

		rep := explore.Replay(t, pinnedMQTTPublishResetPlan, runScenario(true))
		assert.True(t, rep.Replay)
		assert.Equal(t, 1, rep.Runs)
		assert.Greater(t, rep.Sometimes["retried-after-disconnect"].TrueCount, 0)

		// Reset on the first PUBREL write after PUBREC must resume with PUBREL
		// on the persistent session without delivering a duplicate message.
		repPubrel := explore.Replay(t, pinnedMQTTPubrelResetPlan, runScenario(true), explore.WithAssertSometimesOnReplay())
		assert.True(t, repPubrel.Replay)
		assert.Equal(t, 1, repPubrel.Runs)
		assert.Greater(t, repPubrel.Sometimes["resumed-pubrel"].TrueCount, 0)
	})

	t.Run("PassesWithPersistentQoS2Retry", func(t *testing.T) {
		// Cover every baseline write across CONNECT (1-2), PUBLISH (3-5), and
		// PUBREL (6-7) so mid-handshake resets in every phase are exercised.
		rep := explore.Run(t, runScenario(true), explore.WithMaxFaults(1), explore.WithMaxPerSite(8))
		assert.Greater(t, rep.FaultPlans, 0)
		assert.Greater(t, rep.Sometimes["retried-after-disconnect"].TrueCount, 0)
		assert.Greater(t, rep.Sometimes["resumed-pubrel"].TrueCount, 0)
		t.Logf("explored runs=%d faultPlans=%d discovered=%d retried=%d resumedPubrel=%d",
			rep.Runs,
			rep.FaultPlans,
			rep.DiscoveredPlans,
			rep.Sometimes["retried-after-disconnect"].TrueCount,
			rep.Sometimes["resumed-pubrel"].TrueCount,
		)
	})
}

func mqttSessionProps(expiry uint32) *v5.Properties {
	if expiry == 0 {
		return &v5.Properties{}
	}
	return &v5.Properties{SessionExpiryInterval: &expiry}
}

func mqttWritePacket(conn io.Writer, typ byte, content v5.Packet) error {
	pkt := v5.NewControlPacket(typ)
	pkt.Content = content
	_, err := pkt.WriteTo(conn)
	return err
}

func mqttTryConnectV5(conn interface {
	io.ReadWriter
	SetReadDeadline(time.Time) error
}, clientID string, expiry uint32) (bool, error) {
	err := mqttWritePacket(conn, v5.CONNECT, &v5.Connect{
		ProtocolName:    "MQTT",
		ProtocolVersion: 5,
		ClientID:        clientID,
		KeepAlive:       60,
		CleanStart:      expiry == 0,
		Properties:      mqttSessionProps(expiry),
	})
	if err != nil {
		return false, err
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	pkt, err := v5.ReadPacket(conn)
	if err != nil {
		return false, err
	}
	ack, ok := pkt.Content.(*v5.Connack)
	if !ok || ack.ReasonCode != 0 {
		return false, io.ErrUnexpectedEOF
	}
	return ack.SessionPresent, nil
}

func mqttConnectV5(x *explore.T, conn interface {
	io.ReadWriter
	SetReadDeadline(time.Time) error
}, clientID string, expiry uint32) {
	if _, err := mqttTryConnectV5(conn, clientID, expiry); err != nil {
		x.Fatalf("connect %s: %v", clientID, err)
	}
}

func mqttSubscribeV5(x *explore.T, conn interface {
	io.ReadWriter
	SetReadDeadline(time.Time) error
}, topic string) {
	err := mqttWritePacket(conn, v5.SUBSCRIBE, &v5.Subscribe{
		PacketID:      1,
		Properties:    &v5.Properties{},
		Subscriptions: []v5.SubOptions{{Topic: topic, QoS: 1}},
	})
	if err != nil {
		x.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	pkt, err := v5.ReadPacket(conn)
	if err != nil {
		x.Fatal(err)
	}
	if _, ok := pkt.Content.(*v5.Suback); !ok {
		x.Fatalf("expected SUBACK, got %T", pkt.Content)
	}
}

func mqttSendPublishWaitPubrec(conn interface {
	io.ReadWriter
	SetReadDeadline(time.Time) error
}, topic, payload string, packetID uint16, dup bool) error {
	err := mqttWritePacket(conn, v5.PUBLISH, &v5.Publish{
		Topic:      topic,
		Payload:    []byte(payload),
		QoS:        2,
		PacketID:   packetID,
		Duplicate:  dup,
		Properties: &v5.Properties{},
	})
	if err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	pkt, err := v5.ReadPacket(conn)
	if err != nil {
		return err
	}
	rec, ok := pkt.Content.(*v5.Pubrec)
	if !ok || rec.PacketID != packetID || rec.ReasonCode >= 0x80 {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func mqttSendPubrelWaitPubcomp(conn interface {
	io.ReadWriter
	SetReadDeadline(time.Time) error
}, packetID uint16) error {
	err := mqttWritePacket(conn, v5.PUBREL, &v5.Pubrel{
		PacketID:   packetID,
		Properties: &v5.Properties{},
	})
	if err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		pkt, err := v5.ReadPacket(conn)
		if err != nil {
			return err
		}
		switch p := pkt.Content.(type) {
		case *v5.Pubrec:
			// On session resume, comqtt resends unacknowledged PUBREC before
			// processing the client's PUBREL; skip duplicates for this PacketID.
			if p.PacketID == packetID && p.ReasonCode < 0x80 {
				continue
			}
			return io.ErrUnexpectedEOF
		case *v5.Pubcomp:
			if p.PacketID != packetID || p.ReasonCode >= 0x80 {
				return io.ErrUnexpectedEOF
			}
			return nil
		default:
			return io.ErrUnexpectedEOF
		}
	}
}

func mqttReceiveV5(conn interface {
	io.Reader
	SetReadDeadline(time.Time) error
}) []string {
	var out []string
	for {
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		pkt, err := v5.ReadPacket(conn)
		if err != nil {
			return out
		}
		if pub, ok := pkt.Content.(*v5.Publish); ok {
			out = append(out, string(pub.Payload))
		}
	}
}
