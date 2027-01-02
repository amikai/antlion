package ssh_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/amikai/antlion/sshtest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedSSHOneFaultDialPlan = explore.MustPlan(explore.Step{Site: "dial:ssh", At: 1, Action: "timeout"})
	pinnedSSHCutBannerPlan    = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:2222", At: 1, Action: "cut-out:16:close"})
	pinnedSSHAcceptStallPlan  = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:2222", At: 1, Action: "stall-out"})
	pinnedSSHTwoFaultPlan     = explore.MustPlan(
		explore.Step{Site: "dial:ssh", At: 1, Action: "timeout"},
		explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:2222", At: 1, Action: "stall-out"},
	)
)

func TestExploreDogfoodSSHExecReconnect(t *testing.T) {
	runScenario := func(maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-timeout")
			recoveredReset := x.Goal("recovered-after-accept-reset")
			recoveredCut := x.Goal("recovered-after-banner-cut")
			recoveredStall := x.Goal("recovered-after-accept-stall")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:2222")
			srv := sshtest.NewUnstartedServer(x)
			srv.Listener = ln
			srv.SetUser(user, pass)
			srv.SetOutput("show version", "TestOS 1.0")
			srv.Start()

			x.HookAccept(vnet,
				explore.WithAcceptFaults(
					explore.AcceptReset(),
					explore.AcceptCutAfterBytes(wiretest.DirOutbound, 16, false),
					explore.AcceptStall(wiretest.DirOutbound),
				),
			)

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:ssh",
				explore.WithDialFaults(explore.DialTimeout()),
			)

			var (
				sawDialTimeout bool
				sawReset       bool
				sawCut         bool
				sawStall       bool
				output         string
				succeeded      bool
			)

			for attempt := 0; attempt < maxAttempts && !succeeded; attempt++ {
				dialCtx, dialCancel := context.WithTimeout(x.Context(), 200*time.Millisecond)
				raw, err := dial(dialCtx, "tcp", srv.Addr)
				dialCancel()
				if err != nil {
					if errors.Is(err, context.DeadlineExceeded) {
						sawDialTimeout = true
					}
					continue
				}

				_ = raw.SetDeadline(time.Now().Add(200 * time.Millisecond))
				counted := &readCountConn{Conn: raw}
				cfg := srv.ClientConfig(user, pass)
				sc, chans, reqs, err := ssh.NewClientConn(counted, srv.Addr, cfg)
				if err != nil {
					_ = raw.Close()
					var ne net.Error
					nRead := counted.readBytes.Load()
					switch {
					case errors.As(err, &ne) && ne.Timeout():
						sawStall = true
					case nRead > 0 && nRead <= 16:
						sawCut = true
					case nRead == 0:
						sawReset = true
					}
					continue
				}

				cli := ssh.NewClient(sc, chans, reqs)
				sess, err := cli.NewSession()
				if err != nil {
					_ = cli.Close()
					continue
				}
				out, err := sess.CombinedOutput("show version")
				_ = sess.Close()
				_ = cli.Close()
				if err != nil {
					continue
				}

				output = string(out)
				succeeded = true
			}

			if !succeeded {
				x.Fatalf("SSH exec failed after %d attempts", maxAttempts)
			}
			assert.Equal(x, "TestOS 1.0", output)

			recoveredDial.ReachIf(sawDialTimeout)
			recoveredReset.ReachIf(sawReset)
			recoveredCut.ReachIf(sawCut)
			recoveredStall.ReachIf(sawStall)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithMaxFaults(1), explore.WithMaxPerSite(1))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedSSHOneFaultDialPlan), "got plan %s, want %s", f.Plan, pinnedSSHOneFaultDialPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Single-attempt client fails on a 16-byte outbound banner cut.
		_, err := explore.Check(t, runScenario(1), explore.WithReplay(pinnedSSHCutBannerPlan))
		require.Error(t, err)

		// Single-attempt client fails on an outbound accept stall (timed out cleanly at 200ms virtual time).
		_, err = explore.Check(t, runScenario(1), explore.WithReplay(pinnedSSHAcceptStallPlan))
		require.Error(t, err)

		// Reconnecting client recovers from outbound banner cut.
		repCut := explore.Replay(t, pinnedSSHCutBannerPlan, runScenario(2))
		assert.True(t, repCut.Replay)
		assert.Equal(t, 1, repCut.Runs)
		assert.Greater(t, repCut.Sometimes["recovered-after-banner-cut"].TrueCount, 0)

		// Reconnecting client recovers from accept stall via 200ms virtual deadline.
		repStall := explore.Replay(t, pinnedSSHAcceptStallPlan, runScenario(2))
		assert.True(t, repStall.Replay)
		assert.Equal(t, 1, repStall.Runs)
		assert.Greater(t, repStall.Sometimes["recovered-after-accept-stall"].TrueCount, 0)

		// Two attempts fail on dial timeout + accept stall; three attempts succeed.
		_, err = explore.Check(t, runScenario(2), explore.WithReplay(pinnedSSHTwoFaultPlan))
		require.Error(t, err)

		repTwo := explore.Replay(t, pinnedSSHTwoFaultPlan, runScenario(3))
		assert.True(t, repTwo.Replay)
		assert.Equal(t, 1, repTwo.Runs)
		assert.Greater(t, repTwo.Sometimes["recovered-after-dial-timeout"].TrueCount, 0)
		assert.Greater(t, repTwo.Sometimes["recovered-after-accept-stall"].TrueCount, 0)
	})

	t.Run("PassesWithReconnect", func(t *testing.T) {
		rep := explore.Run(t, runScenario(4),
			explore.WithMaxFaults(2),
			explore.WithMaxPerSite(2),
		)
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"recovered-after-dial-timeout",
			"recovered-after-accept-reset",
			"recovered-after-banner-cut",
			"recovered-after-accept-stall",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

type readCountConn struct {
	net.Conn
	readBytes atomic.Int64
}

func (c *readCountConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.readBytes.Add(int64(n))
	return n, err
}
