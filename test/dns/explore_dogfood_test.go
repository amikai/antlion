package dns_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/dnstest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedDNSUDPDropPlan      = explore.MustPlan(explore.Step{Site: "udp:10.0.0.10->10.0.1.1:5300", At: 1, Action: "drop"})
	pinnedDNSUDPTCFlipPlan    = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:5300->10.0.0.10", At: 1, Action: "corrupt:2:0x02"})
	pinnedDNSTCFlipAndTimeout = explore.MustPlan(
		explore.Step{Site: "udp:10.0.1.1:5300->10.0.0.10", At: 1, Action: "corrupt:2:0x02"},
		explore.Step{Site: "dial:dns", At: 1, Action: "timeout"},
	)
	pinnedDNSDropAndRefused = explore.MustPlan(
		explore.Step{Site: "udp:10.0.0.10->10.0.1.1:5300", At: 1, Action: "drop"},
		explore.Step{Site: "dial:dns", At: 1, Action: "refused"},
	)
)

func TestExploreDogfoodMiekgDNSFallback(t *testing.T) {
	runScenario := func(udpAttempts, tcpAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			retriedUDP := x.Goal("udp-succeeded-after-fault")
			fellBackTCP := x.Goal("fell-back-to-tcp")
			retriedTCPDial := x.Goal("retried-tcp-after-dial-fault")
			survivedTC := x.Goal("saw-corrupted-tc-bit-fallback")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			udpConn := vnet.MustListenPacket("udp", "10.0.1.1:5300")
			tcpLn := vnet.MustListen("tcp", "10.0.1.1:5300")

			srv := dnstest.NewUnstartedServer(x)
			srv.PacketConn = udpConn
			srv.Listener = tcpLn
			srv.SetRecords("api.example.com", dnstest.RecordA("api.example.com", "192.0.2.10", 60))
			srv.Start()

			cliHost := vnet.NewHost("10.0.0.10")

			x.HookPackets(vnet,
				explore.WithPacketServers(udpConn.LocalAddr()),
				explore.WithPacketFaults(
					explore.PacketDrop(),
					// Flip the TC (truncated) bit in byte 2 of the DNS header.
					explore.PacketCorrupt(2, 0x02),
				),
			)

			tcpDial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:dns",
				explore.WithDialFaults(
					explore.DialTimeout(),
					explore.DialRefused(),
				),
			)

			transport, sawUDPRetry, sawTC, sawTCPDialErr, err := dnsDogfoodResolve(
				x.Context(),
				cliHost.DialContext,
				tcpDial,
				srv.Addr,
				udpAttempts,
				tcpAttempts,
			)
			if err != nil {
				x.Fatalf("DNS resolve failed (udp=%d tcp=%d): %v", udpAttempts, tcpAttempts, err)
			}

			if transport == "udp" {
				retriedUDP.ReachIf(sawUDPRetry)
				return
			}
			fellBackTCP.Reach()
			survivedTC.ReachIf(sawTC)
			retriedTCPDial.ReachIf(sawTCPDialErr)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1, 0), explore.WithMaxFaults(1), explore.WithMaxPerSite(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedDNSUDPDropPlan), "got plan %s, want %s", f.Plan, pinnedDNSUDPDropPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Without TCP fallback, a dropped UDP query fails immediately.
		_, err := explore.Check(t, runScenario(1, 0), explore.WithReplay(pinnedDNSUDPDropPlan))
		require.Error(t, err)

		// A second UDP attempt recovers from a single UDP drop without TCP fallback.
		repUDPRetry := explore.Replay(t, pinnedDNSUDPDropPlan, runScenario(2, 0))
		assert.True(t, repUDPRetry.Replay)
		assert.Equal(t, 1, repUDPRetry.Runs)
		assert.Greater(t, repUDPRetry.Sometimes["udp-succeeded-after-fault"].TrueCount, 0)

		// A single UDP attempt with TC=1 corruption must fall back to TCP.
		repTC := explore.Replay(t, pinnedDNSUDPTCFlipPlan, runScenario(1, 1))
		assert.True(t, repTC.Replay)
		assert.Equal(t, 1, repTC.Runs)
		assert.Greater(t, repTC.Sometimes["fell-back-to-tcp"].TrueCount, 0)
		assert.Greater(t, repTC.Sometimes["saw-corrupted-tc-bit-fallback"].TrueCount, 0)

		// A single TCP attempt fails when TCP fallback hits dial timeout.
		_, err = explore.Check(t, runScenario(1, 1), explore.WithReplay(pinnedDNSTCFlipAndTimeout))
		require.Error(t, err)

		// Retrying TCP recovers from both DialTimeout and DialRefused on fallback.
		repTCTimeout := explore.Replay(t, pinnedDNSTCFlipAndTimeout, runScenario(1, 2))
		assert.True(t, repTCTimeout.Replay)
		assert.Equal(t, 1, repTCTimeout.Runs)
		assert.Greater(t, repTCTimeout.Sometimes["retried-tcp-after-dial-fault"].TrueCount, 0)
		assert.Greater(t, repTCTimeout.Sometimes["saw-corrupted-tc-bit-fallback"].TrueCount, 0)

		repDropRefused := explore.Replay(t, pinnedDNSDropAndRefused, runScenario(1, 2))
		assert.True(t, repDropRefused.Replay)
		assert.Equal(t, 1, repDropRefused.Runs)
		assert.Greater(t, repDropRefused.Sometimes["fell-back-to-tcp"].TrueCount, 0)
		assert.Greater(t, repDropRefused.Sometimes["retried-tcp-after-dial-fault"].TrueCount, 0)
	})

	t.Run("PassesWithUDPFallbackAndTCPRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(2, 2), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"udp-succeeded-after-fault",
			"fell-back-to-tcp",
			"retried-tcp-after-dial-fault",
			"saw-corrupted-tc-bit-fallback",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

func dnsDogfoodResolve(
	ctx context.Context,
	udpDial explore.DialFunc,
	tcpDial explore.DialFunc,
	addr string,
	udpAttempts int,
	tcpAttempts int,
) (transport string, sawUDPRetry, sawTC, sawTCPDialErr bool, err error) {
	q := new(dns.Msg)
	q.SetQuestion("api.example.com.", dns.TypeA)

	var lastErr error
	for attempt := range udpAttempts {
		if attempt > 0 {
			sawUDPRetry = true
		}
		qCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		conn, derr := udpDial(qCtx, "udp", addr)
		if derr != nil {
			cancel()
			lastErr = derr
			continue
		}
		cli := &dns.Client{Net: "udp", Timeout: 40 * time.Millisecond}
		resp, _, exErr := cli.ExchangeWithConnContext(qCtx, q, &dns.Conn{Conn: conn})
		_ = conn.Close()
		cancel()
		if exErr != nil {
			lastErr = exErr
			continue
		}
		if resp.Truncated {
			sawTC = true
			lastErr = errors.New("dns response truncated (TC=1)")
			break
		}
		if a, ok := dnsDogfoodExtractA(resp); ok && a == "192.0.2.10" {
			return "udp", sawUDPRetry, false, false, nil
		}
		lastErr = errors.New("unexpected DNS answer")
	}

	for range tcpAttempts {
		qCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		conn, derr := tcpDial(qCtx, "tcp", addr)
		if derr != nil {
			cancel()
			sawTCPDialErr = true
			lastErr = derr
			continue
		}
		cli := &dns.Client{Net: "tcp", Timeout: 100 * time.Millisecond}
		resp, _, exErr := cli.ExchangeWithConnContext(qCtx, q, &dns.Conn{Conn: conn})
		_ = conn.Close()
		cancel()
		if exErr != nil {
			lastErr = exErr
			continue
		}
		if !resp.Truncated {
			if a, ok := dnsDogfoodExtractA(resp); ok && a == "192.0.2.10" {
				return "tcp", sawUDPRetry, sawTC, sawTCPDialErr, nil
			}
		}
		lastErr = errors.New("unexpected TCP DNS answer")
	}

	if lastErr == nil {
		lastErr = errors.New("no DNS attempts configured")
	}
	return "", sawUDPRetry, sawTC, sawTCPDialErr, lastErr
}

func dnsDogfoodExtractA(m *dns.Msg) (string, bool) {
	if m == nil || m.Rcode != dns.RcodeSuccess {
		return "", false
	}
	for _, rr := range m.Answer {
		if a, ok := rr.(*dns.A); ok {
			return a.A.String(), true
		}
	}
	return "", false
}
