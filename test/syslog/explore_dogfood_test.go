package syslog_test

import (
	"context"
	"testing"
	"time"

	"github.com/crewjam/rfc5424"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/syslogtest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedSyslogDialRefusedPlan   = explore.MustPlan(explore.Step{Site: "dial:syslog", At: 1, Action: "refused"})
	pinnedSyslogPartialResetPlan  = explore.MustPlan(explore.Step{Site: "dial:syslog:conn", At: 1, Action: "partial-reset:6"})
	pinnedSyslogAcceptResetPlan   = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:5140", At: 1, Action: "reset"})
	pinnedSyslogAcceptCutPlan     = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:5140", At: 1, Action: "cut-in:8:reset"})
	pinnedSyslogTwoFaultResetPlan = explore.MustPlan(
		explore.Step{Site: "dial:syslog", At: 1, Action: "refused"},
		explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:5140", At: 1, Action: "reset"},
	)
)

func TestExploreDogfoodSyslogTCPRetry(t *testing.T) {
	runScenario := func(maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-refused")
			recoveredAccept := x.Goal("recovered-after-accept-fault")
			recoveredPartialWrite := x.Goal("recovered-after-partial-reset")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5140")
			srv := syslogtest.NewUnstartedServer(x)
			srv.Listener = ln
			srv.Start()

			cliHost := vnet.NewHost("10.0.0.10")

			x.HookAccept(vnet,
				explore.WithAcceptFaults(
					explore.AcceptReset(),
					explore.AcceptClose(),
					explore.AcceptDropInbound(wiretest.DropReset),
					explore.AcceptCutAfterBytes(wiretest.DirInbound, 8, true),
				),
			)

			dial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:syslog",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferPartialReset(6)),
				),
			)

			msg := rfc5424.Message{
				Priority:  rfc5424.Daemon | rfc5424.Info,
				Timestamp: time.Date(2026, 4, 5, 12, 34, 56, 0, time.UTC),
				Hostname:  "app01.internal",
				AppName:   "worker",
				ProcessID: "4201",
				MessageID: "DOGFOOD1",
				Message:   []byte("syslog explore dogfood"),
			}
			msg.AddDatum("meta@32473", "env", "prod")

			var (
				delivered       bool
				sawDialErr      bool
				sawPartialWrite bool
				sawFullWriteErr bool
				sawUnconfirmed  bool
			)
			for range maxAttempts {
				conn, err := dial(x.Context(), "tcp", srv.Addr)
				if err != nil {
					sawDialErr = true
					continue
				}
				nWritten, wErr := msg.WriteTo(conn)
				_ = conn.Close()
				if wErr != nil {
					if nWritten > 0 {
						sawPartialWrite = true
					} else {
						sawFullWriteErr = true
					}
					continue
				}

				waitCtx, cancel := context.WithTimeout(x.Context(), 20*time.Millisecond)
				_, waitErr := srv.WaitFor(waitCtx, func(m syslogtest.Message) bool {
					return m.ParseErr == nil && m.MsgID == "DOGFOOD1"
				})
				cancel()
				if waitErr != nil {
					sawUnconfirmed = true
					continue
				}
				delivered = true
				break
			}

			if !delivered {
				x.Fatalf("syslog RFC5424 message not delivered within %d attempts (dialErr=%v partialWrite=%v writeErr=%v unconfirmed=%v)",
					maxAttempts, sawDialErr, sawPartialWrite, sawFullWriteErr, sawUnconfirmed)
			}

			msgs := srv.Messages()
			found := false
			for _, m := range msgs {
				if m.ParseErr == nil && m.MsgID == "DOGFOOD1" {
					if m.Framing != syslogtest.FramingOctetCounting || m.Msg != "syslog explore dogfood" || m.Hostname != "app01.internal" {
						x.Fatalf("unexpected delivered message: %+v", m)
					}
					found = true
				}
			}
			if !found {
				x.Fatalf("valid DOGFOOD1 message missing from server log (total=%d)", len(msgs))
			}

			recoveredDial.ReachIf(sawDialErr)
			recoveredPartialWrite.ReachIf(sawPartialWrite)
			recoveredAccept.ReachIf(sawUnconfirmed || sawFullWriteErr)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithMaxFaults(1), explore.WithMaxPerSite(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedSyslogDialRefusedPlan), "got plan %s, want %s", f.Plan, pinnedSyslogDialRefusedPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		for _, plan := range []explore.Plan{
			pinnedSyslogDialRefusedPlan,
			pinnedSyslogPartialResetPlan,
			pinnedSyslogAcceptResetPlan,
			pinnedSyslogAcceptCutPlan,
		} {
			_, err := explore.Check(t, runScenario(1), explore.WithReplay(plan))
			require.Error(t, err, "single-attempt client should fail on %s", plan)
		}

		repPartial := explore.Replay(t, pinnedSyslogPartialResetPlan, runScenario(2))
		assert.True(t, repPartial.Replay)
		assert.Equal(t, 1, repPartial.Runs)
		assert.Greater(t, repPartial.Sometimes["recovered-after-partial-reset"].TrueCount, 0)

		repCut := explore.Replay(t, pinnedSyslogAcceptCutPlan, runScenario(2))
		assert.True(t, repCut.Replay)
		assert.Equal(t, 1, repCut.Runs)
		assert.Greater(t, repCut.Sometimes["recovered-after-accept-fault"].TrueCount, 0)

		// 2 attempts fail on a 2-fault combination; 3 attempts recover.
		_, err := explore.Check(t, runScenario(2), explore.WithReplay(pinnedSyslogTwoFaultResetPlan))
		require.Error(t, err)

		repTwo := explore.Replay(t, pinnedSyslogTwoFaultResetPlan, runScenario(3))
		assert.True(t, repTwo.Replay)
		assert.Equal(t, 1, repTwo.Runs)
		assert.Greater(t, repTwo.Sometimes["recovered-after-dial-refused"].TrueCount, 0)
		assert.Greater(t, repTwo.Sometimes["recovered-after-accept-fault"].TrueCount, 0)
	})

	t.Run("PassesWithReconnectAndRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(3), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"recovered-after-dial-refused",
			"recovered-after-accept-fault",
			"recovered-after-partial-reset",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}
