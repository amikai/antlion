package ntp_test

import (
	"net"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/ntptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedNTPTwoDropPlan = explore.MustPlan(
		explore.Step{Site: "udp:10.0.0.10->10.0.1.1:12300", At: 1, Action: "drop"},
		explore.Step{Site: "udp:10.0.0.10->10.0.1.2:12300", At: 1, Action: "drop"},
	)
	pinnedNTPCorruptModePlan = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:12300->10.0.0.10", At: 1, Action: "corrupt:0:0x07"})
	pinnedNTPDelayPlan       = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:12300->10.0.0.10", At: 1, Action: "delay:60ms"})
)

func TestExploreDogfoodBeevikNTPFailover(t *testing.T) {
	const wantOffset = 2 * time.Second

	runScenario := func(primaryAttempts, backupAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			failedOver := x.Goal("failed-over-to-backup")
			survivedCorrupt := x.Goal("survived-corrupt-packet")
			survivedDelay := x.Goal("survived-delayed-packet")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			startServer := func(addr string) *wiretest.PacketEndpoint {
				conn := vnet.MustListenPacket("udp", addr)
				srv := ntptest.NewUnstartedServer(x)
				srv.PacketConn = conn
				srv.SetOffset(wantOffset)
				srv.Start()
				return conn
			}

			primaryConn := startServer("10.0.1.1:12300")
			backupConn := startServer("10.0.1.2:12300")

			x.HookPackets(vnet,
				explore.WithPacketServers(primaryConn.LocalAddr(), backupConn.LocalAddr()),
				explore.WithPacketFaults(
					explore.PacketDrop(),
					// Byte 0 low 3 bits hold the NTP Mode field (client=3, server=4).
					explore.PacketCorrupt(0, 0x07),
					// Exceeds the 40ms query timeout to force retry or failover.
					explore.PacketDelay(60*time.Millisecond),
				),
			)

			dialer := func(_, remoteAddr string) (net.Conn, error) {
				return vnet.DialFromContext(x.Context(), "udp", "10.0.0.10:0", remoteAddr)
			}

			queryStart := time.Now()
			resp, source, err := ntpDogfoodQueryFailover(
				dialer,
				primaryConn.LocalAddr().String(),
				backupConn.LocalAddr().String(),
				primaryAttempts,
				backupAttempts,
			)
			elapsed := time.Since(queryStart)
			if err != nil {
				x.Fatalf("NTP failover failed (primary=%d backup=%d): %v", primaryAttempts, backupAttempts, err)
			}
			if vErr := resp.Validate(); vErr != nil {
				x.Fatalf("NTP response validation failed: %v", vErr)
			}
			if diff := absDur(resp.ClockOffset - wantOffset); diff > 5*time.Millisecond {
				x.Fatalf("ClockOffset = %v, want %v (diff=%v)", resp.ClockOffset, wantOffset, diff)
			}

			stats := vnet.PacketStats()
			survivedCorrupt.ReachIf(stats.Corrupted > 0)
			survivedDelay.ReachIf(elapsed >= 40*time.Millisecond && stats.Dropped == 0 && stats.Corrupted == 0)
			if source == "backup" {
				failedOver.Reach()
			}
		}
	}

	t.Run("FindsMinimalTwoFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1, 1), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 2, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedNTPTwoDropPlan), "got plan %s, want %s", f.Plan, pinnedNTPTwoDropPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// One attempt per server fails on the pinned 2-drop plan.
		_, err := explore.Check(t, runScenario(1, 1), explore.WithReplay(pinnedNTPTwoDropPlan))
		require.Error(t, err)

		// Adding a backup retry recovers after primary drops.
		repFailover := explore.Replay(t, pinnedNTPTwoDropPlan, runScenario(1, 2))
		assert.True(t, repFailover.Replay)
		assert.Equal(t, 1, repFailover.Runs)
		assert.Greater(t, repFailover.Sometimes["failed-over-to-backup"].TrueCount, 0)

		// Corrupted NTP Mode byte forces rejection and failover to backup.
		repCorrupt := explore.Replay(t, pinnedNTPCorruptModePlan, runScenario(1, 2))
		assert.True(t, repCorrupt.Replay)
		assert.Equal(t, 1, repCorrupt.Runs)
		assert.Greater(t, repCorrupt.Sometimes["survived-corrupt-packet"].TrueCount, 0)
		assert.Greater(t, repCorrupt.Sometimes["failed-over-to-backup"].TrueCount, 0)

		// Delayed reply exceeding timeout triggers failover to backup.
		repDelay := explore.Replay(t, pinnedNTPDelayPlan, runScenario(1, 2))
		assert.True(t, repDelay.Replay)
		assert.Equal(t, 1, repDelay.Runs)
		assert.Greater(t, repDelay.Sometimes["survived-delayed-packet"].TrueCount, 0)
		assert.Greater(t, repDelay.Sometimes["failed-over-to-backup"].TrueCount, 0)
	})

	t.Run("PassesWithFailover", func(t *testing.T) {
		rep := explore.Run(t, runScenario(1, 2), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"failed-over-to-backup",
			"survived-corrupt-packet",
			"survived-delayed-packet",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

func ntpDogfoodQueryFailover(
	dialer func(localAddress, remoteAddress string) (net.Conn, error),
	primaryAddr string,
	backupAddr string,
	primaryAttempts int,
	backupAttempts int,
) (resp *ntp.Response, source string, err error) {
	targets := []struct {
		name     string
		addr     string
		attempts int
	}{
		{name: "primary", addr: primaryAddr, attempts: primaryAttempts},
		{name: "backup", addr: backupAddr, attempts: backupAttempts},
	}

	var lastErr error
	for _, tgt := range targets {
		for range tgt.attempts {
			r, qErr := ntp.QueryWithOptions(tgt.addr, ntp.QueryOptions{
				Version:       4,
				Timeout:       40 * time.Millisecond,
				GetSystemTime: time.Now,
				Dialer:        dialer,
			})
			if qErr == nil {
				return r, tgt.name, nil
			}
			lastErr = qErr
		}
	}
	return nil, "", lastErr
}
