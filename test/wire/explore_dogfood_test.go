package wire_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/pion/dtls/v3"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedDTLSOneDropPlan = explore.MustPlan(explore.Step{Site: "udp:10.1.0.2->10.1.0.1:4433", At: 1, Action: "drop"})
	pinnedDTLSDelayPlan   = explore.MustPlan(explore.Step{Site: "udp:10.1.0.2->10.1.0.1:4433", At: 1, Action: "delay:15ms"})
	pinnedDTLSDupPlan     = explore.MustPlan(explore.Step{Site: "udp:10.1.0.1:4433->10.1.0.2", At: 1, Action: "dup:5ms"})
	pinnedDTLSTwoDropPlan = explore.MustPlan(
		explore.Step{Site: "udp:10.1.0.2->10.1.0.1:4433", At: 1, Action: "drop"},
		explore.Step{Site: "udp:10.1.0.1:4433->10.1.0.2", At: 1, Action: "drop"},
	)
	pinnedYamuxOneFaultDialPlan = explore.MustPlan(explore.Step{Site: "dial:yamux", At: 1, Action: "refused"})
	pinnedYamuxWriteResetPlan   = explore.MustPlan(explore.Step{Site: "dial:yamux:conn", At: 1, Action: "reset"})
	pinnedYamuxWriteStallPlan   = explore.MustPlan(explore.Step{Site: "dial:yamux:conn", At: 1, Action: "stall"})
	pinnedYamuxTwoFaultPlan     = explore.MustPlan(
		explore.Step{Site: "dial:yamux", At: 1, Action: "refused"},
		explore.Step{Site: "dial:yamux:conn", At: 1, Action: "stall"},
	)
)

func TestExploreDogfoodDTLSHandshake(t *testing.T) {
	runScenario := func(hsTimeout, flightInterval time.Duration) func(x *explore.T) {
		return func(x *explore.T) {
			survivedDrop := x.Goal("survived-packet-drop")
			survivedDelay := x.Goal("survived-packet-delay")
			survivedDup := x.Goal("survived-packet-duplicate")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			srvPC := vnet.MustListenPacket("udp", "10.1.0.1:4433")
			x.Cleanup(func() { _ = srvPC.Close() })
			cliPC := vnet.MustListenPacket("udp", "10.1.0.2:50000")
			x.Cleanup(func() { _ = cliPC.Close() })

			x.HookPackets(vnet,
				explore.WithPacketServers(srvPC.LocalAddr()),
				explore.WithPacketFaults(
					explore.PacketDrop(),
					explore.PacketDelay(15*time.Millisecond),
					explore.PacketDuplicate(5*time.Millisecond),
				),
			)

			baseOpts := []dtls.Option{
				dtls.WithPSK(func([]byte) ([]byte, error) {
					return []byte{0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89}, nil
				}),
				dtls.WithPSKIdentityHint([]byte("antlion-explore")),
				dtls.WithCipherSuites(dtls.TLS_PSK_WITH_AES_128_GCM_SHA256),
				dtls.WithFlightInterval(flightInterval),
				dtls.WithReplayProtectionWindow(64),
			}
			srvOpts := make([]dtls.ServerOption, len(baseOpts))
			cliOpts := make([]dtls.ClientOption, len(baseOpts))
			for i, opt := range baseOpts {
				srvOpts[i] = opt
				cliOpts[i] = opt
			}

			srvConn, err := dtls.ServerWithOptions(srvPC, cliPC.LocalAddr(), srvOpts...)
			if err != nil {
				x.Fatalf("dtls.ServerWithOptions: %v", err)
			}
			cliConn, err := dtls.ClientWithOptions(cliPC, srvPC.LocalAddr(), cliOpts...)
			if err != nil {
				_ = srvConn.Close()
				x.Fatalf("dtls.ClientWithOptions: %v", err)
			}

			hsStart := time.Now()
			hsCtx, hsCancel := context.WithTimeout(x.Context(), hsTimeout)
			srvErr := make(chan error, 1)
			cliErr := make(chan error, 1)
			go func() { srvErr <- srvConn.HandshakeContext(hsCtx) }()
			go func() { cliErr <- cliConn.HandshakeContext(hsCtx) }()

			sErr := <-srvErr
			cErr := <-cliErr
			hsElapsed := time.Since(hsStart)
			hsCancel()
			if sErr != nil || cErr != nil {
				_ = cliConn.Close()
				_ = srvConn.Close()
				x.Fatalf("DTLS handshake failed (timeout=%v flight=%v): srv=%v cli=%v",
					hsTimeout, flightInterval, sErr, cErr)
			}

			// Let any 5ms delayed duplicate flight arrive on the live DTLS session
			// before application I/O so replay protection actually processes it.
			time.Sleep(6 * time.Millisecond)

			// Exchange one application message in both directions.
			echoDone := make(chan struct{})
			go func() {
				defer close(echoDone)
				buf := make([]byte, 128)
				n, rErr := srvConn.Read(buf)
				if rErr != nil {
					return
				}
				_, _ = srvConn.Write(buf[:n])
			}()

			want := []byte("dtls-explore-ping")
			_ = cliConn.SetDeadline(time.Now().Add(hsTimeout))
			if _, err := cliConn.Write(want); err != nil {
				_ = cliConn.Close()
				_ = srvConn.Close()
				<-echoDone
				x.Fatalf("cliConn.Write: %v", err)
			}
			got := make([]byte, 128)
			n, err := cliConn.Read(got)
			_ = cliConn.Close()
			_ = srvConn.Close()
			<-echoDone
			if err != nil {
				x.Fatalf("cliConn.Read: %v", err)
			}
			if !bytes.Equal(got[:n], want) {
				x.Fatalf("echo mismatch: got %q, want %q", got[:n], want)
			}

			stats := vnet.PacketStats()
			survivedDrop.ReachIf(stats.Dropped > 0)
			survivedDelay.ReachIf(hsElapsed >= 15*time.Millisecond && stats.Dropped == 0)
			survivedDup.ReachIf(stats.Duplicated > 0 && vnet.InFlightPackets() == 0)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		// Timeout shorter than flight interval fails immediately on the first dropped flight.
		_, err := explore.Check(t, runScenario(40*time.Millisecond, 100*time.Millisecond),
			explore.WithMaxFaults(1),
			explore.WithMaxPerSite(1),
		)
		if err == nil {
			t.Fatal("expected short-timeout DTLS handshake to fail under 1-fault exploration")
		}
		var expErr *explore.Error
		if !errors.As(err, &expErr) {
			t.Fatalf("expected *explore.Error, got %T: %v", err, err)
		}
		if len(expErr.Failures) != 1 {
			t.Fatalf("expected 1 failure, got %d", len(expErr.Failures))
		}
		f := expErr.Failures[0]
		if f.Kind != explore.FailureAssertion {
			t.Fatalf("failure kind = %v, want %v", f.Kind, explore.FailureAssertion)
		}
		if f.Plan.Len() != 1 || !f.Plan.Equal(pinnedDTLSOneDropPlan) {
			t.Fatalf("minimal plan = %s (len=%d), want %s", f.Plan, f.Plan.Len(), pinnedDTLSOneDropPlan)
		}
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		if _, err := explore.Check(t, runScenario(40*time.Millisecond, 100*time.Millisecond),
			explore.WithReplay(pinnedDTLSOneDropPlan)); err == nil {
			t.Fatal("expected short-timeout DTLS handshake to fail on pinned drop plan")
		}

		for _, tc := range []struct {
			name string
			plan explore.Plan
			goal string
		}{
			{name: "drop", plan: pinnedDTLSOneDropPlan, goal: "survived-packet-drop"},
			{name: "delay", plan: pinnedDTLSDelayPlan, goal: "survived-packet-delay"},
			{name: "dup", plan: pinnedDTLSDupPlan, goal: "survived-packet-duplicate"},
			{name: "two-drop", plan: pinnedDTLSTwoDropPlan, goal: "survived-packet-drop"},
		} {
			rep := explore.Replay(t, tc.plan, runScenario(2*time.Second, 50*time.Millisecond))
			if !rep.Replay || rep.Runs != 1 {
				t.Fatalf("%s replay = (replay=%v, runs=%d), want (true, 1)", tc.name, rep.Replay, rep.Runs)
			}
			if rep.Sometimes[tc.goal].TrueCount == 0 {
				t.Fatalf("%s replay did not reach goal %q", tc.name, tc.goal)
			}
		}
	})

	t.Run("PassesWithRetransmission", func(t *testing.T) {
		rep := explore.Run(t, runScenario(2*time.Second, 50*time.Millisecond),
			explore.WithMaxFaults(2),
			explore.WithMaxPerSite(1),
		)
		if rep.FaultPlans == 0 {
			t.Fatal("expected non-zero explored fault plans")
		}
		for _, goal := range []string{
			"survived-packet-drop",
			"survived-packet-delay",
			"survived-packet-duplicate",
		} {
			if rep.Sometimes[goal].TrueCount == 0 {
				t.Fatalf("goal %q was never reached", goal)
			}
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

func TestExploreDogfoodYamuxReconnect(t *testing.T) {
	runScenario := func(maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-refused")
			recoveredReset := x.Goal("recovered-after-write-reset")
			recoveredStall := x.Goal("recovered-after-write-stall")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:7000")
			var srvWG sync.WaitGroup
			srvDone := make(chan struct{})
			srvWG.Add(1)
			go func() {
				defer srvWG.Done()
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					srvWG.Add(1)
					go func(conn net.Conn) {
						defer srvWG.Done()
						defer conn.Close()
						cfg := yamux.DefaultConfig()
						cfg.LogOutput = io.Discard
						cfg.EnableKeepAlive = false
						cfg.StreamOpenTimeout = 2 * time.Second
						cfg.ConnectionWriteTimeout = 2 * time.Second
						sess, err := yamux.Server(conn, cfg)
						if err != nil {
							return
						}
						defer sess.Close()
						srvWG.Add(1)
						go func() {
							defer srvWG.Done()
							select {
							case <-srvDone:
								_ = sess.Close()
							case <-sess.CloseChan():
							}
						}()
						for {
							s, err := sess.AcceptStream()
							if err != nil {
								return
							}
							buf := make([]byte, 128)
							n, rErr := s.Read(buf)
							if rErr == nil && n > 0 {
								_, _ = s.Write(buf[:n])
							}
							_ = s.Close()
						}
					}(c)
				}
			}()
			x.Cleanup(func() {
				close(srvDone)
				_ = ln.Close()
				srvWG.Wait()
			})

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:yamux",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(
						explore.TransferReset(),
						explore.TransferStall(),
					),
				),
			)

			var (
				sawRefused bool
				sawReset   bool
				sawStall   bool
				succeeded  bool
			)
			want := []byte("yamux-explore-echo")

			for attempt := 0; attempt < maxAttempts && !succeeded; attempt++ {
				raw, err := dial(x.Context(), "tcp", ln.Addr().String())
				if err != nil {
					sawRefused = true
					continue
				}

				cfg := yamux.DefaultConfig()
				cfg.LogOutput = io.Discard
				cfg.EnableKeepAlive = false
				cfg.StreamOpenTimeout = 2 * time.Second
				cfg.ConnectionWriteTimeout = 100 * time.Millisecond
				cliSess, err := yamux.Client(raw, cfg)
				if err != nil {
					_ = raw.Close()
					continue
				}

				s, err := cliSess.OpenStream()
				if err != nil {
					_ = cliSess.Close()
					if errors.Is(err, yamux.ErrConnectionWriteTimeout) {
						sawStall = true
					} else {
						sawReset = true
					}
					continue
				}
				_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
				if _, err := s.Write(want); err != nil {
					_ = cliSess.Close()
					_ = s.Close()
					if errors.Is(err, yamux.ErrConnectionWriteTimeout) {
						sawStall = true
					} else {
						sawReset = true
					}
					continue
				}
				got := make([]byte, len(want))
				if _, err := io.ReadFull(s, got); err != nil {
					_ = cliSess.Close()
					_ = s.Close()
					if errors.Is(err, yamux.ErrConnectionWriteTimeout) {
						sawStall = true
					} else {
						sawReset = true
					}
					continue
				}
				_ = s.Close()
				_ = cliSess.Close()
				if !bytes.Equal(got, want) {
					x.Fatalf("yamux echo mismatch: got %q, want %q", got, want)
				}
				succeeded = true
			}

			if !succeeded {
				x.Fatalf("yamux echo failed after %d attempts", maxAttempts)
			}

			recoveredDial.ReachIf(sawRefused)
			recoveredReset.ReachIf(sawReset)
			recoveredStall.ReachIf(sawStall)
		}
	}

	// hashicorp/yamux v0.1.2 pools *time.Timer in a package-global sync.Pool
	// (timerPool in util.go). Across separate testing/synctest bubbles, reusing
	// a pooled timer triggers "fatal error: select on synctest channel from
	// outside bubble", so run the yamux exploration with explore.WithRealTime().
	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1),
			explore.WithRealTime(),
			explore.WithMaxFaults(1),
			explore.WithMaxPerSite(1),
		)
		if err == nil {
			t.Fatal("expected single-attempt yamux client to fail under 1-fault exploration")
		}
		var expErr *explore.Error
		if !errors.As(err, &expErr) {
			t.Fatalf("expected *explore.Error, got %T: %v", err, err)
		}
		if len(expErr.Failures) != 1 {
			t.Fatalf("expected 1 failure, got %d", len(expErr.Failures))
		}
		f := expErr.Failures[0]
		if f.Kind != explore.FailureAssertion {
			t.Fatalf("failure kind = %v, want %v", f.Kind, explore.FailureAssertion)
		}
		if f.Plan.Len() != 1 || !f.Plan.Equal(pinnedYamuxOneFaultDialPlan) {
			t.Fatalf("minimal plan = %s (len=%d), want %s", f.Plan, f.Plan.Len(), pinnedYamuxOneFaultDialPlan)
		}
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		if _, err := explore.Check(t, runScenario(1), explore.WithRealTime(), explore.WithReplay(pinnedYamuxWriteResetPlan)); err == nil {
			t.Fatal("expected single-attempt yamux client to fail on write reset")
		}
		if _, err := explore.Check(t, runScenario(1), explore.WithRealTime(), explore.WithReplay(pinnedYamuxWriteStallPlan)); err == nil {
			t.Fatal("expected single-attempt yamux client to fail on write stall")
		}

		repReset := explore.Replay(t, pinnedYamuxWriteResetPlan, runScenario(2), explore.WithRealTime())
		if !repReset.Replay || repReset.Runs != 1 {
			t.Fatalf("reset replay = (replay=%v, runs=%d), want (true, 1)", repReset.Replay, repReset.Runs)
		}
		if repReset.Sometimes["recovered-after-write-reset"].TrueCount == 0 {
			t.Fatal("expected recovered-after-write-reset goal on reset replay")
		}

		repStall := explore.Replay(t, pinnedYamuxWriteStallPlan, runScenario(2), explore.WithRealTime())
		if !repStall.Replay || repStall.Runs != 1 {
			t.Fatalf("stall replay = (replay=%v, runs=%d), want (true, 1)", repStall.Replay, repStall.Runs)
		}
		if repStall.Sometimes["recovered-after-write-stall"].TrueCount == 0 {
			t.Fatal("expected recovered-after-write-stall goal on stall replay")
		}

		if _, err := explore.Check(t, runScenario(2), explore.WithRealTime(), explore.WithReplay(pinnedYamuxTwoFaultPlan)); err == nil {
			t.Fatal("expected 2-attempt yamux client to fail on 2-fault plan")
		}
		repTwo := explore.Replay(t, pinnedYamuxTwoFaultPlan, runScenario(3), explore.WithRealTime())
		if !repTwo.Replay || repTwo.Runs != 1 {
			t.Fatalf("two-fault replay = (replay=%v, runs=%d), want (true, 1)", repTwo.Replay, repTwo.Runs)
		}
		if repTwo.Sometimes["recovered-after-dial-refused"].TrueCount == 0 {
			t.Fatal("expected recovered-after-dial-refused goal on two-fault replay")
		}
		if repTwo.Sometimes["recovered-after-write-stall"].TrueCount == 0 {
			t.Fatal("expected recovered-after-write-stall goal on two-fault replay")
		}
	})

	t.Run("PassesWithReconnect", func(t *testing.T) {
		rep := explore.Run(t, runScenario(4),
			explore.WithRealTime(),
			explore.WithMaxFaults(2),
			explore.WithMaxPerSite(2),
		)
		if rep.FaultPlans == 0 {
			t.Fatal("expected non-zero explored fault plans")
		}
		for _, goal := range []string{
			"recovered-after-dial-refused",
			"recovered-after-write-reset",
			"recovered-after-write-stall",
		} {
			if rep.Sometimes[goal].TrueCount == 0 {
				t.Fatalf("goal %q was never reached", goal)
			}
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}
