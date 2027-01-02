package tacacs_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nwaples/tacplus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/tacacstest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedTACACSOneFaultPlan     = explore.MustPlan(explore.Step{Site: "dial:tacacs", At: 1, Action: "timeout"})
	pinnedTACACSPartialReset     = explore.MustPlan(explore.Step{Site: "dial:tacacs:conn", At: 1, Action: "partial-reset:6"})
	pinnedTACACSAcceptDropPlan   = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:4900", At: 1, Action: "drop-in:reset"})
	pinnedTACACSTwoFaultFailover = explore.MustPlan(
		explore.Step{Site: "dial:tacacs", At: 1, Action: "timeout"},
		explore.Step{Site: "tcp:10.0.0.10->10.0.1.2:4900", At: 1, Action: "reset"},
	)
)

func TestExploreDogfoodTACACSFailover(t *testing.T) {
	runScenario := func(useBackup bool, maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			const secret = "explore-tacacs-secret"

			recoveredDial := x.Goal("recovered-after-dial-fault")
			recoveredStream := x.Goal("recovered-after-stream-fault")
			recoveredAccept := x.Goal("recovered-after-accept-fault")
			failedOver := x.Goal("failed-over-to-backup")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			startServer := func(addr, role string) *tacacstest.Server {
				ln := vnet.MustListen("tcp", addr)
				srv := tacacstest.NewUnstartedServer(x)
				srv.Listener = ln
				srv.Secret = secret
				srv.SetUser("ops", "s3cr3t", "service=shell", "role="+role, "priv-lvl=15")
				srv.Start()
				return srv
			}

			primary := startServer("10.0.1.1:4900", "primary")
			var backup *tacacstest.Server
			if useBackup {
				backup = startServer("10.0.1.2:4900", "backup")
			}

			x.HookAccept(vnet,
				explore.WithAcceptFaults(
					explore.AcceptReset(),
					explore.AcceptDropInbound(wiretest.DropReset),
				),
			)

			var clientResetCount atomic.Int64
			cliHost := vnet.NewHost("10.0.0.10")
			rawDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := cliHost.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &tacacsObsConn{Conn: c, resetCount: &clientResetCount}, nil
			}
			dial := x.WrapDialContext(
				rawDial,
				"dial:tacacs",
				explore.WithDialFaults(
					explore.DialTimeout(),
					explore.DialRefused(),
				),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(
						explore.TransferPartialReset(6),
						explore.TransferReset(),
					),
				),
			)

			targets := []*tacacstest.Server{primary}
			if backup != nil {
				targets = append(targets, backup)
			}

			var (
				sawDialErr   bool
				sawStreamErr bool
				sawAcceptErr bool
				usedBackup   bool
				authed       bool
				gotArgs      []string
			)

			for attempt := 0; attempt < maxAttempts && !authed; attempt++ {
				targetIdx := attempt % len(targets)
				srv := targets[targetIdx]

				var dialFailed atomic.Bool
				cli := &tacplus.Client{
					Addr: srv.Addr,
					ConnConfig: tacplus.ConnConfig{
						Secret:       []byte(secret),
						Mux:          true,
						ReadTimeout:  200 * time.Millisecond,
						WriteTimeout: 200 * time.Millisecond,
						Log:          func(...interface{}) {},
					},
					DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						c, err := dial(ctx, network, addr)
						if err != nil {
							dialFailed.Store(true)
						}
						return c, err
					},
				}

				resetsBefore := clientResetCount.Load()
				rep, _, err := cli.SendAuthenStart(x.Context(), &tacplus.AuthenStart{
					Action:        tacplus.AuthenActionLogin,
					AuthenType:    tacplus.AuthenTypePAP,
					AuthenService: tacplus.AuthenServiceLogin,
					User:          "ops",
					Data:          []byte("s3cr3t"),
				})
				if err != nil {
					cli.Close()
					switch {
					case dialFailed.Load():
						sawDialErr = true
					case clientResetCount.Load() > resetsBefore:
						sawStreamErr = true
					default:
						sawAcceptErr = true
					}
					continue
				}
				if rep.Status != tacplus.AuthenStatusPass {
					cli.Close()
					x.Fatalf("unexpected authentication status %d from %s", rep.Status, srv.Addr)
				}

				authResp, err := cli.SendAuthorRequest(x.Context(), &tacplus.AuthorRequest{
					AuthenMethod:  tacplus.AuthenMethodTACACSPlus,
					AuthenType:    tacplus.AuthenTypePAP,
					AuthenService: tacplus.AuthenServiceLogin,
					User:          "ops",
					Arg:           []string{"service=shell"},
				})
				cli.Close()
				if err != nil {
					if clientResetCount.Load() > resetsBefore {
						sawStreamErr = true
					} else {
						sawAcceptErr = true
					}
					continue
				}
				if authResp.Status != tacplus.AuthorStatusPassAdd {
					x.Fatalf("unexpected authorization status %d from %s", authResp.Status, srv.Addr)
				}

				gotArgs = authResp.Arg
				usedBackup = targetIdx == 1
				authed = true
			}

			if !authed {
				x.Fatalf("TACACS+ auth/author failed after %d attempts (useBackup=%v)", maxAttempts, useBackup)
			}

			wantRole := "role=primary"
			if usedBackup {
				wantRole = "role=backup"
			}
			assert.Contains(x, gotArgs, wantRole)

			recoveredDial.ReachIf(sawDialErr)
			recoveredStream.ReachIf(sawStreamErr)
			recoveredAccept.ReachIf(sawAcceptErr)
			failedOver.ReachIf(usedBackup)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(false, 1), explore.WithMaxFaults(1), explore.WithMaxPerSite(1))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedTACACSOneFaultPlan), "got plan %s, want %s", f.Plan, pinnedTACACSOneFaultPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Single-attempt client fails on a mid-header partial reset (6 of 12 header bytes).
		_, err := explore.Check(t, runScenario(false, 1), explore.WithReplay(pinnedTACACSPartialReset))
		require.Error(t, err)

		// Single-attempt client fails when the server drops the inbound request with RST.
		_, err = explore.Check(t, runScenario(false, 1), explore.WithReplay(pinnedTACACSAcceptDropPlan))
		require.Error(t, err)

		// With failover + backup retry, partial reset fails over to backup cleanly.
		repPartial := explore.Replay(t, pinnedTACACSPartialReset, runScenario(true, 3))
		assert.True(t, repPartial.Replay)
		assert.Equal(t, 1, repPartial.Runs)
		assert.Greater(t, repPartial.Sometimes["failed-over-to-backup"].TrueCount, 0)
		assert.Greater(t, repPartial.Sometimes["recovered-after-stream-fault"].TrueCount, 0)

		// Inbound drop with RST fails over to backup cleanly.
		repDrop := explore.Replay(t, pinnedTACACSAcceptDropPlan, runScenario(true, 3))
		assert.True(t, repDrop.Replay)
		assert.Equal(t, 1, repDrop.Runs)
		assert.Greater(t, repDrop.Sometimes["failed-over-to-backup"].TrueCount, 0)
		assert.Greater(t, repDrop.Sometimes["recovered-after-accept-fault"].TrueCount, 0)

		// Two attempts fail when primary dial times out and backup resets on accept.
		_, err = explore.Check(t, runScenario(true, 2), explore.WithReplay(pinnedTACACSTwoFaultFailover))
		require.Error(t, err)

		// Three attempts survive both faults and converge back onto primary.
		repTwo := explore.Replay(t, pinnedTACACSTwoFaultFailover, runScenario(true, 3))
		assert.True(t, repTwo.Replay)
		assert.Equal(t, 1, repTwo.Runs)
		assert.Greater(t, repTwo.Sometimes["recovered-after-dial-fault"].TrueCount, 0)
		assert.Greater(t, repTwo.Sometimes["recovered-after-accept-fault"].TrueCount, 0)
	})

	t.Run("PassesWithFailoverAndRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(true, 4),
			explore.WithMaxFaults(2),
			explore.WithMaxPerSite(1),
		)
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"recovered-after-dial-fault",
			"recovered-after-stream-fault",
			"recovered-after-accept-fault",
			"failed-over-to-backup",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

type tacacsObsConn struct {
	net.Conn
	resetCount *atomic.Int64
}

func (c *tacacsObsConn) Reset() error {
	c.resetCount.Add(1)
	if r, ok := c.Conn.(interface{ Reset() error }); ok {
		return r.Reset()
	}
	return c.Conn.Close()
}
