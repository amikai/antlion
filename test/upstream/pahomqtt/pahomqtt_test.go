package pahomqtt_test

import (
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Client.Disconnect (client.go:78-80): "Disconnect will end the connection with
// the server, but not before waiting the specified number of milliseconds to
// wait for existing work to be completed. Disconnect can be safely called
// regardless of connection status."
// ClientOptions.SetConnectRetry (options.go:430-436): "If ConnectRetry is true:
// ... messages may be published (i.e. Publish will not return error) before the
// connection is established; disconnect must be called should you wish to abort
// the connection process."
// Token.Wait (token.go:39-41): "Wait will wait indefinitely for the Token to
// complete..."
//
// In eclipse-paho/paho.mqtt.golang v1.5.2, (*client).disconnect()
// (client.go:560-569) gates c.messageIds.cleanUp() behind `if done != nil`.
// When Disconnect() is called while c.conn == nil (during ConnectRetry or
// AutoReconnect backoff), stopCommsWorkers() returns nil, so queued QoS 1/2
// PublishToken, SubscribeToken, and UnsubscribeToken deadlock permanently.
func TestPahoMQTTDisconnectDeadlocksQueuedQoSTokens(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in eclipse-paho/paho.mqtt.golang v1.5.2 (to be reported): Disconnect() during ConnectRetry or AutoReconnect permanently deadlocks queued QoS 1/2 Publish, Subscribe, and Unsubscribe tokens")
	}

	t.Run("ConnectRetry", func(t *testing.T) {
		wallStart := time.Now()
		var vElapsed time.Duration
		defer func() {
			wall := time.Since(wallStart)
			t.Logf("SPEEDUP [TestPahoMQTTDisconnectDeadlocksQueuedQoSTokens/ConnectRetry]: virtual=%v wall=%v speedup=%.1fx", vElapsed, wall, float64(vElapsed)/float64(wall))
		}()

		explore.Replay(t, explore.MustPlan(explore.Step{Site: "dial:broker", At: 1, Action: "refused"}), func(x *explore.T) {
			vStart := time.Now()
			defer func() { vElapsed = time.Since(vStart) }()

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			ln := vnet.MustListen("tcp", "10.0.1.1:1883")
			srv := startMiniBroker(ln)
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(cliHost.DialContext, "dial:broker", explore.WithDialFaults(explore.DialRefused()))

			opts := mqtt.NewClientOptions().
				AddBroker("tcp://10.0.1.1:1883").
				SetClientID("pahomqtt-deadlock-retry").
				SetCleanSession(false).
				SetAutoReconnect(true).
				SetConnectRetry(true).
				SetResumeSubs(true).
				SetCustomOpenConnectionFn(func(uri *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
					return dial(x.Context(), "tcp", uri.Host)
				})
			cli := mqtt.NewClient(opts)
			x.Cleanup(func() { cli.Disconnect(0) })

			connTok := cli.Connect()
			time.Sleep(1 * time.Second)

			pub1 := cli.Publish("t/qos1", 1, false, "p1")
			pub2 := cli.Publish("t/qos2", 2, false, "p2")
			sub := cli.Subscribe("t/sub", 1, nil)
			unsub := cli.Unsubscribe("t/unsub")

			cli.Disconnect(250)

			if !connTok.WaitTimeout(2 * time.Minute) {
				x.Errorf("ConnectToken hung after Disconnect()")
			}
			for name, tok := range map[string]mqtt.Token{
				"PublishQoS1": pub1,
				"PublishQoS2": pub2,
				"Subscribe":   sub,
				"Unsubscribe": unsub,
			} {
				if !tok.WaitTimeout(2 * time.Minute) {
					x.Errorf("ConnectRetry: %s token hung forever after Disconnect()", name)
				}
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("AutoReconnect", func(t *testing.T) {
		wallStart := time.Now()
		var vElapsed time.Duration
		defer func() {
			wall := time.Since(wallStart)
			t.Logf("SPEEDUP [TestPahoMQTTDisconnectDeadlocksQueuedQoSTokens/AutoReconnect]: virtual=%v wall=%v speedup=%.1fx", vElapsed, wall, float64(vElapsed)/float64(wall))
		}()

		explore.Replay(t, explore.MustPlan(explore.Step{Site: "dial:broker", At: 2, Action: "refused"}), func(x *explore.T) {
			vStart := time.Now()
			defer func() { vElapsed = time.Since(vStart) }()

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			ln := vnet.MustListen("tcp", "10.0.1.1:1883")
			srv := startMiniBroker(ln)
			srv.onPingReq = func(connSeq int) bool { return connSeq == 1 }
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(cliHost.DialContext, "dial:broker", explore.WithDialFaults(explore.DialRefused()))

			opts := mqtt.NewClientOptions().
				AddBroker("tcp://10.0.1.1:1883").
				SetClientID("pahomqtt-deadlock-reconnect").
				SetCleanSession(false).
				SetAutoReconnect(true).
				SetResumeSubs(true).
				SetCustomOpenConnectionFn(func(uri *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
					return dial(x.Context(), "tcp", uri.Host)
				})
			cli := mqtt.NewClient(opts)
			x.Cleanup(func() { cli.Disconnect(0) })

			tok := cli.Connect()
			if !tok.WaitTimeout(opts.ConnectTimeout) || tok.Error() != nil {
				x.Fatalf("initial connect failed: %v", tok.Error())
			}

			// Wait for real KeepAlive(30s) + PingTimeout(10s) to enter reconnecting.
			if !waitUntil(2*time.Minute, func() bool {
				return !cli.IsConnectionOpen() && cli.IsConnected()
			}) {
				x.Fatalf("did not enter reconnecting")
			}

			pub1 := cli.Publish("t/qos1", 1, false, "p1")
			pub2 := cli.Publish("t/qos2", 2, false, "p2")
			sub := cli.Subscribe("t/sub", 1, nil)
			unsub := cli.Unsubscribe("t/unsub")

			cli.Disconnect(250)

			for name, tok := range map[string]mqtt.Token{
				"PublishQoS1": pub1,
				"PublishQoS2": pub2,
				"Subscribe":   sub,
				"Unsubscribe": unsub,
			} {
				if !tok.WaitTimeout(2 * time.Minute) {
					x.Errorf("AutoReconnect: %s token hung forever after Disconnect()", name)
				}
			}
		}, explore.WithStallTimeout(5*time.Second))
	})
}

// Client.Disconnect (client.go:78-80): "Disconnect will end the connection with
// the server, but not before waiting the specified number of milliseconds to
// wait for existing work to be completed. Disconnect can be safely called
// regardless of connection status."
// ClientOptions.SetMaxReconnectInterval (options.go:408-410): defaults to
// 10 * time.Minute (options.go:146).
//
// In eclipse-paho/paho.mqtt.golang v1.5.2, backoff.go:96-104 calls plain
// uncancellable time.Sleep(sleep), and client.go:351 never rechecks
// c.status.ConnectionStatus() != reconnecting after waking up. Even with ZERO
// client reuse after Disconnect(250), reconnect() wakes up ~10m later, fires
// OnReconnecting, dials the broker, completes MQTT CONNECT/CONNACK, and fires
// OnConnect.
func TestPahoMQTTDisconnectCannotCancel10mBackoff(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in eclipse-paho/paho.mqtt.golang v1.5.2 (to be reported): Disconnect() cannot cancel reconnect()'s 10m backoff sleep and resurrects the connection ~10m later")
	}

	wallStart := time.Now()
	var vElapsed time.Duration
	defer func() {
		wall := time.Since(wallStart)
		t.Logf("SPEEDUP [TestPahoMQTTDisconnectCannotCancel10mBackoff]: virtual=%v wall=%v speedup=%.1fx", vElapsed, wall, float64(vElapsed)/float64(wall))
	}()

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "broker:rapid_drop", At: 1, Action: "drop"}), func(x *explore.T) {
		vStart := time.Now()
		defer func() { vElapsed = time.Since(vStart) }()

		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		ln := vnet.MustListen("tcp", "10.0.1.1:1883")
		srv := startMiniBroker(ln)
		x.Cleanup(srv.Close)

		var disconnected atomic.Bool
		var disconnectAt atomic.Int64
		var postDialCount atomic.Int32
		var postBrokerConnect atomic.Int32
		var postOnReconnecting atomic.Int32
		var postOnConnect atomic.Int32
		var mu sync.Mutex
		var postDialDelay time.Duration
		var connCount atomic.Int32

		srv.onConnect = func(_ int) {
			if disconnected.Load() {
				postBrokerConnect.Add(1)
			}
		}

		cliHost := vnet.NewHost("10.0.0.10")
		opts := mqtt.NewClientOptions().
			AddBroker("tcp://10.0.1.1:1883").
			SetClientID("pahomqtt-backoff-resurrect").
			SetCleanSession(false).
			SetAutoReconnect(true).
			SetCustomOpenConnectionFn(func(uri *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
				if disconnected.Load() {
					postDialCount.Add(1)
					mu.Lock()
					postDialDelay = time.Since(time.Unix(0, disconnectAt.Load()))
					mu.Unlock()
				}
				return cliHost.DialContext(x.Context(), "tcp", uri.Host)
			})

		stopDropper := make(chan struct{})
		x.Cleanup(func() { close(stopDropper) })
		var dropperWG sync.WaitGroup
		x.Cleanup(dropperWG.Wait)

		opts.SetOnConnectHandler(func(_ mqtt.Client) {
			n := connCount.Add(1)
			if disconnected.Load() {
				postOnConnect.Add(1)
				return
			}
			if n == 1 && x.Point("broker:rapid_drop", "drop") == "drop" {
				dropperWG.Add(1)
				go func() {
					defer dropperWG.Done()
					for range 12 {
						select {
						case <-stopDropper:
							return
						case <-time.After(200 * time.Millisecond):
						}
						srv.dropAllConns()
						target := n + 1
						end := time.Now().Add(15 * time.Minute)
						for time.Now().Before(end) && connCount.Load() < target {
							select {
							case <-stopDropper:
								return
							case <-time.After(100 * time.Millisecond):
							}
						}
						if connCount.Load() < target {
							return
						}
						n = connCount.Load()
					}
				}()
			}
		})
		opts.SetReconnectingHandler(func(_ mqtt.Client, _ *mqtt.ClientOptions) {
			if disconnected.Load() {
				postOnReconnecting.Add(1)
			}
		})

		cli := mqtt.NewClient(opts)
		x.Cleanup(func() { cli.Disconnect(0) })

		tok := cli.Connect()
		if !tok.WaitTimeout(opts.ConnectTimeout) || tok.Error() != nil {
			x.Fatalf("initial connect failed: %v", tok.Error())
		}

		// Wait until drop 12 enters the 10-minute backoff sleep at client.go:351.
		if !waitUntil(25*time.Minute, func() bool {
			return connCount.Load() >= 12 && !cli.IsConnectionOpen() && cli.IsConnected()
		}) {
			x.Fatalf("did not reach 12th reconnect backoff")
		}

		// Disconnect and never reuse cli again.
		disconnected.Store(true)
		cli.Disconnect(250)
		disconnectAt.Store(time.Now().UnixNano())

		time.Sleep(12 * time.Minute)

		if postOnReconnecting.Load() > 0 || postDialCount.Load() > 0 || postBrokerConnect.Load() > 0 || postOnConnect.Load() > 0 {
			mu.Lock()
			d := postDialDelay
			mu.Unlock()
			x.Errorf("resurrected connection after Disconnect(250) with zero client reuse: delay=%v OnReconnecting=%d dial=%d brokerCONNECT=%d OnConnect=%d",
				d, postOnReconnecting.Load(), postDialCount.Load(), postBrokerConnect.Load(), postOnConnect.Load())
		}
	}, explore.WithStallTimeout(5*time.Second))
}
