package netconf_test

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"nemith.io/netconf"
	"nemith.io/netconf/rpc"

	"github.com/amikai/antlion/netconftest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedNetconfDialFailPlan   = explore.MustPlan(explore.Step{Site: "dial:netconf", At: 1, Action: "refused"})
	pinnedNetconfAcceptCutPlan  = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:830", At: 1, Action: "cut-out:32:reset"})
	pinnedNetconfEditAfterPlan  = explore.MustPlan(explore.Step{Site: "netconf:edit", At: 1, Action: "fail-after"})
	pinnedNetconfEditBeforePlan = explore.MustPlan(explore.Step{Site: "netconf:edit", At: 1, Action: "fail-before"})
)

func TestExploreDogfoodNemithNetconfTxRetry(t *testing.T) {
	runScenario := func(maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-fault")
			recoveredAccept := x.Goal("recovered-after-accept-fault")
			recoveredEditBefore := x.Goal("recovered-after-edit-before")
			recoveredEditAfter := x.Goal("recovered-after-edit-after")
			lockReleasedOnRetry := x.Goal("lock-released-on-disconnect")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:830")
			x.HookAccept(
				vnet,
				explore.WithAcceptFilter(func(info wiretest.ConnInfo) bool {
					return info.ServerAddr != nil && info.ServerAddr.String() == ln.Addr().String()
				}),
				explore.WithAcceptFaults(
					explore.AcceptReset(),
					explore.AcceptCutAfterBytes(wiretest.DirOutbound, 32, true),
				),
			)

			srv := netconftest.NewUnstartedServer(x)
			srv.Listener = ln
			srv.Start()
			srv.SetUser(user, pass)
			srv.SetConfig(netconftest.Running, runningCfg)
			srv.SetState(stateData)

			var (
				editBeforeHit atomic.Bool
				editAfterHit  atomic.Bool
			)
			srv.SetOnRPC(func(r *netconftest.Request) {
				if r.Operation != "edit-config" {
					return
				}
				op := x.BeginOp("netconf:edit")
				if op.FailBefore() {
					editBeforeHit.Store(true)
					r.Disconnect()
					return
				}
				srv.SetConfig(netconftest.Candidate, editedCfg)
				if op.FailAfter() {
					editAfterHit.Store(true)
					r.Disconnect()
					return
				}
				r.ReplyOK()
			})

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:netconf",
				explore.WithDialFaults(explore.DialRefused()),
			)
			sshCfg := srv.ClientConfig(user, pass)

			var (
				sawDialErr    bool
				sawAcceptErr  bool
				sawDisconnect bool
				firstLockedID uint64
				reacquiredOK  bool
				committed     bool
			)

			for range maxAttempts {
				ctx, cancel := context.WithTimeout(x.Context(), 2*time.Second)
				tr, err := dialNemithWireSSH(ctx, dial, srv.Addr, sshCfg)
				if err != nil {
					cancel()
					if errors.Is(err, context.DeadlineExceeded) {
						x.Fatalf("unexpected SSH dial deadline exceeded: %v", err)
					}
					if errors.Is(err, context.Canceled) {
						x.Fatalf("unexpected cancel: %v", err)
					}
					if errors.Is(err, syscall.ECONNREFUSED) {
						sawDialErr = true
					} else {
						sawAcceptErr = true
					}
					continue
				}

				sess, err := netconf.NewSessionContext(ctx, tr, netconf.WithLogger(nil))
				if err != nil {
					_ = tr.Close()
					cancel()
					sawAcceptErr = true
					continue
				}

				err = (rpc.Lock{Target: rpc.Candidate}).Call(ctx, sess)
				if err != nil {
					var rerr netconf.RPCError
					if errors.As(err, &rerr) && rerr.Tag == netconf.ErrLockDenied {
						_ = sess.Close(ctx)
						cancel()
						x.Fatalf("candidate lock leaked after mid-session disconnect: %v", err)
					}
					_ = sess.Close(ctx)
					cancel()
					sawDisconnect = true
					continue
				}

				if firstLockedID == 0 {
					firstLockedID = sess.SessionID()
				} else if sess.SessionID() != firstLockedID && sawDisconnect {
					reacquiredOK = true
				}

				// Verify RFC 6241 §8.3.5.2 candidate rollback after any prior
				// mid-transaction disconnect before applying the edit.
				candCfg, err := (rpc.GetConfig{Source: rpc.Candidate}).Call(ctx, sess)
				if err != nil {
					_ = sess.Close(ctx)
					cancel()
					sawDisconnect = true
					continue
				}
				if string(candCfg) != runningCfg {
					_ = sess.Close(ctx)
					cancel()
					x.Fatalf("candidate datastore leaked uncommitted edit after disconnect: got %q, want %q", string(candCfg), runningCfg)
				}

				if err := (rpc.EditConfig{Target: rpc.Candidate, Config: editedCfg}).Call(ctx, sess); err != nil {
					_ = sess.Close(ctx)
					cancel()
					sawDisconnect = true
					continue
				}
				if err := (rpc.Commit{}).Call(ctx, sess); err != nil {
					_ = sess.Close(ctx)
					cancel()
					sawDisconnect = true
					continue
				}
				if err := (rpc.Unlock{Target: rpc.Candidate}).Call(ctx, sess); err != nil {
					_ = sess.Close(ctx)
					cancel()
					sawDisconnect = true
					continue
				}
				_ = sess.Close(ctx)
				cancel()
				committed = true
				break
			}

			if !committed {
				x.Fatalf("NETCONF transaction did not converge within %d attempts", maxAttempts)
			}
			if got := srv.Config(netconftest.Running); got != editedCfg {
				x.Fatalf("running config = %q, want %q", got, editedCfg)
			}

			recoveredDial.ReachIf(sawDialErr)
			recoveredAccept.ReachIf(sawAcceptErr)
			recoveredEditBefore.ReachIf(editBeforeHit.Load())
			recoveredEditAfter.ReachIf(editAfterHit.Load())
			lockReleasedOnRetry.ReachIf(reacquiredOK)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithMaxFaults(1))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedNetconfDialFailPlan), "got plan %s, want %s", f.Plan, pinnedNetconfDialFailPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		for _, plan := range []explore.Plan{
			pinnedNetconfAcceptCutPlan,
			pinnedNetconfEditBeforePlan,
			pinnedNetconfEditAfterPlan,
		} {
			_, err := explore.Check(t, runScenario(1), explore.WithReplay(plan))
			require.Error(t, err, "single-attempt client should fail on %s", plan)
		}

		repCut := explore.Replay(t, pinnedNetconfAcceptCutPlan, runScenario(3))
		assert.True(t, repCut.Replay)
		assert.Equal(t, 1, repCut.Runs)
		assert.Greater(t, repCut.Sometimes["recovered-after-accept-fault"].TrueCount, 0)

		repBefore := explore.Replay(t, pinnedNetconfEditBeforePlan, runScenario(3))
		assert.True(t, repBefore.Replay)
		assert.Equal(t, 1, repBefore.Runs)
		assert.Greater(t, repBefore.Sometimes["recovered-after-edit-before"].TrueCount, 0)
		assert.Greater(t, repBefore.Sometimes["lock-released-on-disconnect"].TrueCount, 0)

		repAfter := explore.Replay(t, pinnedNetconfEditAfterPlan, runScenario(3))
		assert.True(t, repAfter.Replay)
		assert.Equal(t, 1, repAfter.Runs)
		assert.Greater(t, repAfter.Sometimes["recovered-after-edit-after"].TrueCount, 0)
		assert.Greater(t, repAfter.Sometimes["lock-released-on-disconnect"].TrueCount, 0)
	})

	t.Run("PassesWithTxRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(4), explore.WithMaxFaults(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"recovered-after-dial-fault",
			"recovered-after-accept-fault",
			"recovered-after-edit-before",
			"recovered-after-edit-after",
			"lock-released-on-disconnect",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}
