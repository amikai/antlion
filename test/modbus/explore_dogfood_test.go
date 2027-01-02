package modbus_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	gridx "github.com/grid-x/modbus"

	"github.com/amikai/antlion/modbustest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedModbusDialFailPlan   = explore.MustPlan(explore.Step{Site: "dial:modbus", At: 1, Action: "refused"})
	pinnedModbusReplyResetPlan = explore.MustPlan(explore.Step{Site: "modbus:reply", At: 1, Action: "reset"})
	pinnedModbusTwoFaultPlan   = explore.MustPlan(
		explore.Step{Site: "modbus:reply", At: 1, Action: "reset"},
		explore.Step{Site: "dial:modbus:conn", At: 2, Action: "reset"},
	)
)

type acceptWrapListener struct {
	net.Listener
	wrap func(net.Conn) net.Conn
}

func (l *acceptWrapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.wrap(c), nil
}

func TestExploreDogfoodGridXModbusWriteRetry(t *testing.T) {
	runScenario := func(maxAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-fault")
			recoveredBefore := x.Goal("recovered-after-fail-before")
			recoveredAfter := x.Goal("recovered-after-fail-after")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:502")
			srv := modbustest.NewUnstartedServer(x)
			// Wrap accepted server connections so Write faults fire strictly
			// after modbustest commits the register write.
			srv.Listener = &acceptWrapListener{
				Listener: ln,
				wrap: func(c net.Conn) net.Conn {
					return x.WrapConn(c, "modbus:reply", explore.WithWriteFaults(explore.TransferReset()))
				},
			}
			srv.SetHoldingRegisters(100, 0x0000)
			srv.Start()

			cliHost := vnet.NewHost("10.0.0.10")
			dial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:modbus",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferReset()),
				),
			)

			var sawDialErr, sawBefore, sawAfter bool
			var committed bool
			for range maxAttempts {
				handler := gridx.NewTCPClientHandler(srv.Addr, gridx.WithDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
					return dial(ctx, network, addr)
				}))
				handler.Timeout = 200 * time.Millisecond
				handler.IdleTimeout = -1
				handler.SlaveID = 1

				if err := handler.Connect(x.Context()); err != nil {
					sawDialErr = true
					continue
				}

				cli := gridx.NewClient(handler)
				reqBefore := srv.RequestCount()
				_, err := cli.WriteSingleRegister(x.Context(), 100, 0x1234)
				_ = handler.Close()
				if err != nil {
					if srv.RequestCount() > reqBefore && srv.HoldingRegisters(100, 1)[0] == 0x1234 {
						sawAfter = true
					} else {
						sawBefore = true
					}
					continue
				}
				committed = true
				break
			}

			if !committed {
				x.Fatalf("modbus WriteSingleRegister did not converge within %d attempts", maxAttempts)
			}
			if got := srv.HoldingRegisters(100, 1)[0]; got != 0x1234 {
				x.Fatalf("holding register 100 = 0x%04X, want 0x1234", got)
			}
			recoveredDial.ReachIf(sawDialErr)
			recoveredBefore.ReachIf(sawBefore)
			recoveredAfter.ReachIf(sawAfter)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1), explore.WithMaxFaults(1))
		if err == nil {
			t.Fatal("expected single-attempt client to fail under 1-fault exploration")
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
		if f.Plan.Len() != 1 || !f.Plan.Equal(pinnedModbusDialFailPlan) {
			t.Fatalf("minimal plan = %s (len=%d), want %s", f.Plan, f.Plan.Len(), pinnedModbusDialFailPlan)
		}
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// A single-attempt client fails when the server resets the reply after commit.
		if _, err := explore.Check(t, runScenario(1), explore.WithReplay(pinnedModbusReplyResetPlan)); err == nil {
			t.Fatal("expected single-attempt client to fail on post-commit reply reset")
		}

		// With retries, the client recovers from the post-commit reply reset
		// and idempotently converges holding register 100 to 0x1234.
		repAfter := explore.Replay(t, pinnedModbusReplyResetPlan, runScenario(3))
		if !repAfter.Replay || repAfter.Runs != 1 {
			t.Fatalf("reply-reset replay = (replay=%v, runs=%d), want (true, 1)", repAfter.Replay, repAfter.Runs)
		}
		if repAfter.Sometimes["recovered-after-fail-after"].TrueCount == 0 {
			t.Fatal("expected recovered-after-fail-after goal to be reached on reply reset replay")
		}

		// Two attempts are exhausted by a 2-fault combination; three attempts survive both.
		if _, err := explore.Check(t, runScenario(2), explore.WithReplay(pinnedModbusTwoFaultPlan)); err == nil {
			t.Fatal("expected 2-attempt client to fail on 2-fault plan")
		}
		repTwo := explore.Replay(t, pinnedModbusTwoFaultPlan, runScenario(3))
		if !repTwo.Replay || repTwo.Runs != 1 {
			t.Fatalf("two-fault replay = (replay=%v, runs=%d), want (true, 1)", repTwo.Replay, repTwo.Runs)
		}
		if repTwo.Sometimes["recovered-after-fail-after"].TrueCount == 0 {
			t.Fatal("expected recovered-after-fail-after goal on two-fault replay")
		}
		if repTwo.Sometimes["recovered-after-fail-before"].TrueCount == 0 {
			t.Fatal("expected recovered-after-fail-before goal on two-fault replay")
		}
	})

	t.Run("PassesWithWriteRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(4), explore.WithMaxFaults(2))
		if rep.FaultPlans == 0 {
			t.Fatal("expected non-zero explored fault plans")
		}
		for _, goal := range []string{
			"recovered-after-dial-fault",
			"recovered-after-fail-before",
			"recovered-after-fail-after",
		} {
			if rep.Sometimes[goal].TrueCount == 0 {
				t.Fatalf("goal %q was never reached", goal)
			}
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}
