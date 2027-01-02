package smtp_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-sasl"
	"github.com/emersion/go-smtp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/smtptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

const (
	pinnedSMTPBothDialFailPlan  = "dial:smtp-primary@1=refused,dial:smtp-backup@1=refused"
	pinnedSMTPPartialResetPlan  = "dial:smtp-primary:conn@1=partial-reset:4"
	pinnedSMTPTimeoutAndCutPlan = "dial:smtp-primary@1=timeout,tcp:10.0.0.10->10.0.1.2:2525@1=cut-in:48:reset"
)

func TestExploreDogfoodEmersionSMTPFailover(t *testing.T) {
	runScenario := func(maxRounds int) func(x *explore.T) {
		return func(x *explore.T) {
			failedOverToBackup := x.Goal("failed-over-to-backup")
			recoveredPartialReset := x.Goal("recovered-after-partial-reset")
			recoveredAcceptCut := x.Goal("recovered-after-accept-cut")
			recoveredDialTimeout := x.Goal("recovered-after-dial-timeout")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			primaryLn := vnet.MustListen("tcp", "10.0.1.1:2525")
			backupLn := vnet.MustListen("tcp", "10.0.1.2:2525")
			x.HookAccept(
				vnet,
				explore.WithAcceptFilter(func(info wiretest.ConnInfo) bool {
					return info.ServerAddr != nil && info.ServerAddr.String() == backupLn.Addr().String()
				}),
				explore.WithAcceptFaults(
					explore.AcceptCutAfterBytes(wiretest.DirInbound, 48, true),
				),
			)

			primary := smtptest.NewUnstartedServer(x)
			primary.Listener = primaryLn
			primary.SetUser(user, pass)
			primary.Start()

			backup := smtptest.NewUnstartedServer(x)
			backup.Listener = backupLn
			backup.SetUser(user, pass)
			backup.Start()

			cliHost := vnet.NewHost("10.0.0.10")
			primaryDial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:smtp-primary",
				explore.WithDialFaults(explore.DialRefused(), explore.DialTimeout()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferPartialReset(4), explore.TransferReset()),
				),
			)
			backupDial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:smtp-backup",
				explore.WithDialFaults(explore.DialRefused(), explore.DialTimeout()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferReset()),
				),
			)

			type mxTarget struct {
				name string
				addr string
				dial explore.DialFunc
			}
			targets := []mxTarget{
				{name: "primary", addr: primary.Addr, dial: primaryDial},
				{name: "backup", addr: backup.Addr, dial: backupDial},
			}

			var (
				delivered   bool
				deliveredBy string
				sawPrimary  bool
				sawTimeout  bool
				sawStream   bool
				sawBackup   bool
			)
			for range maxRounds {
				for _, mx := range targets {
					ctx, cancel := context.WithTimeout(x.Context(), 500*time.Millisecond)
					conn, err := mx.dial(ctx, "tcp", mx.addr)
					cancel()
					if err != nil {
						if mx.name == "primary" {
							sawPrimary = true
						}
						if strings.Contains(err.Error(), "timeout") {
							sawTimeout = true
						}
						continue
					}

					c := smtp.NewClient(conn)
					err = c.Hello("client.example")
					if err == nil {
						err = c.Auth(sasl.NewPlainClient("", user, pass))
					}
					if err == nil {
						err = c.SendMail(sender, []string{rcpt}, strings.NewReader(emersionData))
					}
					if err == nil {
						_ = c.Quit()
					}
					_ = c.Close()
					if err != nil {
						if mx.name == "primary" {
							sawPrimary = true
							sawStream = true
						} else {
							sawBackup = true
						}
						continue
					}
					delivered = true
					deliveredBy = mx.name
					break
				}
				if delivered {
					break
				}
			}

			if !delivered {
				x.Fatalf("SMTP delivery did not succeed within %d rounds", maxRounds)
			}
			allMsgs := append(primary.Messages(), backup.Messages()...)
			if len(allMsgs) == 0 {
				x.Fatal("expected at least one accepted message on primary or backup")
			}
			for _, m := range allMsgs {
				if string(m.Data) != emersionData {
					x.Fatalf("accepted message data = %q, want %q", string(m.Data), emersionData)
				}
			}

			failedOverToBackup.ReachIf(deliveredBy == "backup" && sawPrimary)
			recoveredPartialReset.ReachIf(sawStream)
			recoveredAcceptCut.ReachIf(sawBackup)
			recoveredDialTimeout.ReachIf(sawTimeout)
		}
	}

	t.Run("FindsMinimalTwoFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithMaxFaults(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 2, f.Plan.Len())
		assert.Equal(t, pinnedSMTPBothDialFailPlan, f.Plan.String())
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithReplay(pinnedSMTPTimeoutAndCutPlan))
		require.Error(t, err)

		repPartial := explore.Replay(t, pinnedSMTPPartialResetPlan, runScenario(2))
		assert.True(t, repPartial.Replay)
		assert.Equal(t, 1, repPartial.Runs)
		assert.Greater(t, repPartial.Sometimes["failed-over-to-backup"].TrueCount, 0)
		assert.Greater(t, repPartial.Sometimes["recovered-after-partial-reset"].TrueCount, 0)

		repTwo := explore.Replay(t, pinnedSMTPTimeoutAndCutPlan, runScenario(2))
		assert.True(t, repTwo.Replay)
		assert.Equal(t, 1, repTwo.Runs)
		assert.Greater(t, repTwo.Sometimes["recovered-after-dial-timeout"].TrueCount, 0)
		assert.Greater(t, repTwo.Sometimes["recovered-after-accept-cut"].TrueCount, 0)
	})

	t.Run("PassesWithMXFailoverAndRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(2), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"failed-over-to-backup",
			"recovered-after-partial-reset",
			"recovered-after-accept-cut",
			"recovered-after-dial-timeout",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}
