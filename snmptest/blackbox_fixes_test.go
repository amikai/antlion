package snmptest

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestAgentExchangeDelayPrepopulated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvConn, cliConn := wiretest.NewPacketPair(16401, 16402)
		defer cliConn.Close()

		agent := NewUnstartedAgent(t)
		agent.PacketConn = srvConn
		agent.Set("1.3.6.1.2.1.1.1.0", OctetString("ok"))
		agent.SetDelay(100 * time.Millisecond)

		var sawInitial []time.Duration
		agent.SetOnPacket(func(ex *Exchange) {
			sawInitial = append(sawInitial, ex.Delay)
			switch ex.Request.RequestID {
			case 1:
				ex.Delay = 0
			case 2:
				ex.Delay = 40 * time.Millisecond
			case 3:
				ex.Delay += 50 * time.Millisecond
			case 4:
				ex.Delay = -time.Second
			}
		})
		agent.Start()
		defer agent.Close()

		buf := make([]byte, readBufferSize)
		for _, tc := range []struct {
			id   int32
			want time.Duration
		}{
			{1, 0},
			{2, 40 * time.Millisecond},
			{3, 150 * time.Millisecond},
			{4, 0},
		} {
			wire, err := (Packet{
				Version:   Version2c,
				Community: "public",
				PDUType:   PDUGetRequest,
				RequestID: tc.id,
				VarBinds:  []VarBind{{OID: MustParseOID("1.3.6.1.2.1.1.1.0"), Value: Null()}},
			}).MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			t0 := time.Now()
			if _, err := cliConn.Write(wire); err != nil {
				t.Fatal(err)
			}
			if _, err := cliConn.Read(buf); err != nil {
				t.Fatal(err)
			}
			if got := time.Since(t0); got != tc.want {
				t.Fatalf("id=%d elapsed = %v, want %v", tc.id, got, tc.want)
			}
		}
		for i, d := range sawInitial {
			if d != 100*time.Millisecond {
				t.Fatalf("call %d initial ex.Delay = %v, want 100ms", i, d)
			}
		}
	})
}

func TestTrapReceiverV3NonTrapDoesNotPolluteTimelinessOrDropReportable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvConn, cliConn := wiretest.NewPacketPair(16411, 16412)
		defer cliConn.Close()

		recv := NewUnstartedTrapReceiver(t)
		recv.PacketConn = srvConn
		user := V3User{Name: "auth", AuthProtocol: AuthSHA1, AuthPass: "authpass123"}
		recv.SetUser(user)
		recv.Start()
		defer recv.Close()

		senderEngine := []byte{0x80, 0x00, 0x1f, 0x88, 0x04, 'n', 't'}

		// 1. Non-reportable authentic SNMPv3 GetRequest with high boots/time:
		// must fail checkNotification and must NOT update sender timeliness clock.
		nonTrapHigh, err := encodeV3Message(Packet{
			Version:   Version3,
			PDUType:   PDUGetRequest,
			RequestID: 1,
			V3: &V3Header{
				MsgID: 1, Flags: v3FlagAuth, UserName: user.Name,
				EngineID: senderEngine, EngineBoots: 50, EngineTime: 5000,
			},
		}, &user)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.Write(nonTrapHigh); err != nil {
			t.Fatal(err)
		}
		tr1 := waitTrap(t, recv, 1)
		if tr1.ParseErr == nil || errors.Is(tr1.ParseErr, ErrNotInTimeWindow) || !strings.Contains(tr1.ParseErr.Error(), "not a trap or inform") {
			t.Fatalf("tr1.ParseErr = %v, want non-trap error", tr1.ParseErr)
		}

		// 2. Subsequent valid trap with lower boots/time must succeed (clock untouched).
		validTrap, err := encodeV3Message(Packet{
			Version:   Version3,
			PDUType:   PDUTrapV2,
			RequestID: 2,
			VarBinds:  []VarBind{{OID: oidSnmpTrap, Value: ObjectID("1.3.6.1.6.3.1.1.5.3")}},
			V3: &V3Header{
				MsgID: 2, Flags: v3FlagAuth, UserName: user.Name,
				EngineID: senderEngine, EngineBoots: 10, EngineTime: 1000,
			},
		}, &user)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.Write(validTrap); err != nil {
			t.Fatal(err)
		}
		tr2 := waitTrap(t, recv, 2)
		if tr2.ParseErr != nil {
			t.Fatalf("valid trap after non-trap got ParseErr = %v, want nil", tr2.ParseErr)
		}

		// 3. Stale non-trap must keep non-trap ParseErr (not overwritten by ErrNotInTimeWindow).
		staleNonTrap, err := encodeV3Message(Packet{
			Version:   Version3,
			PDUType:   PDUGetRequest,
			RequestID: 3,
			V3: &V3Header{
				MsgID: 3, Flags: v3FlagAuth, UserName: user.Name,
				EngineID: senderEngine, EngineBoots: 1, EngineTime: 1,
			},
		}, &user)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.Write(staleNonTrap); err != nil {
			t.Fatal(err)
		}
		tr3 := waitTrap(t, recv, 3)
		if tr3.ParseErr == nil || errors.Is(tr3.ParseErr, ErrNotInTimeWindow) || !strings.Contains(tr3.ParseErr.Error(), "not a trap or inform") {
			t.Fatalf("stale non-trap ParseErr = %v, want non-trap error", tr3.ParseErr)
		}

		// 4. Reportable authentic SNMPv3 GetRequest matching receiver EngineID
		// must be recorded with ParseErr (not silently dropped).
		reportableNonTrap, err := encodeV3Message(Packet{
			Version:   Version3,
			PDUType:   PDUGetRequest,
			RequestID: 4,
			V3: &V3Header{
				MsgID: 4, Flags: v3FlagAuth | v3FlagReportable, UserName: user.Name,
				EngineID: recv.EngineID(), EngineBoots: 1, EngineTime: 0,
			},
		}, &user)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.Write(reportableNonTrap); err != nil {
			t.Fatal(err)
		}
		tr4 := waitTrap(t, recv, 4)
		if tr4.PDUType != PDUGetRequest || tr4.ParseErr == nil || !strings.Contains(tr4.ParseErr.Error(), "not a trap or inform") {
			t.Fatalf("reportable non-trap = (PDUType=%v, ParseErr=%v), want (GetRequest, non-trap error)", tr4.PDUType, tr4.ParseErr)
		}
	})
}

func TestAgentV3GetBulkClampsSmallMaxSizeTo484(t *testing.T) {
	t.Parallel()

	agent := NewAgent(t)
	user := V3User{Name: "bulkuser", AuthProtocol: AuthSHA1, AuthPass: "authpass123"}
	agent.SetUser(user)
	agent.Set("1.3.6.1.4.1.9999.1.0", OctetString("val1"))
	agent.Set("1.3.6.1.4.1.9999.2.0", OctetString("val2"))

	reqWire, err := encodeV3Message(Packet{
		Version:        Version3,
		PDUType:        PDUGetBulkRequest,
		RequestID:      7,
		NonRepeaters:   0,
		MaxRepetitions: 2,
		VarBinds:       []VarBind{{OID: MustParseOID("1.3.6.1.4.1.9999"), Value: Null()}},
		V3: &V3Header{
			MsgID:       7,
			MaxSize:     50, // in 1..483: must clamp to v3MinMaxSize (484)
			Flags:       v3FlagAuth | v3FlagReportable,
			EngineID:    agent.EngineID(),
			EngineBoots: 1,
			EngineTime:  0,
			UserName:    user.Name,
		},
	}, &user)
	if err != nil {
		t.Fatal(err)
	}

	conn := dialUDP(t, agent.Addr)
	if _, err := conn.Write(reqWire); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, readBufferSize)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := newUSMProcessor().decodeV3Message(buf[:n], func(string, []byte) (V3User, bool) { return user, true })
	if err != nil {
		t.Fatalf("decodeV3Message: %v", err)
	}
	if len(resp.VarBinds) != 2 {
		t.Fatalf("GetBulk with MaxSize=50 returned %d varbinds, want 2 (clamped to 484)", len(resp.VarBinds))
	}
}

func TestTrapExchangeSetErrorPanicsOnUnacknowledgedTrap(t *testing.T) {
	t.Parallel()

	ex := &TrapExchange{}
	defer func() {
		if rec := recover(); rec == nil {
			t.Fatal("TrapExchange.SetError on unacknowledged trap did not panic")
		}
	}()
	ex.SetError(ErrGenErr, 1)
}
