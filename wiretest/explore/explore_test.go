package explore_test

import (
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/amikai/testkit/internal/leaktest"
	"github.com/amikai/testkit/wiretest/explore"
)

func TestDynamicRetrySecondFaultAndBFSMinimality(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	var failLine int
	var executedPlans []string

	runClient := func(x *explore.T) {
		var committed int
		var primarySeen, fallbackSeen bool

		act1 := x.RunOp("op:primary", func() {
			if !primarySeen {
				primarySeen = true
				committed++
			}
		})
		if act1 != explore.OpPass {
			act2 := x.RunOp("op:fallback", func() {
				if !primarySeen && !fallbackSeen {
					fallbackSeen = true
					committed++
				}
			})
			if act2 != explore.OpPass {
				_ = x.RunOp("op:primary", func() {
					if !primarySeen {
						primarySeen = true
						committed++
					}
				})
			}
		}

		if committed != 1 {
			failLine = callerLine(0) + 1
			x.Fatalf("committed count = %d, want 1", committed)
		}
	}

	rep, err := explore.Check(t, func(x *explore.T) {
		executedPlans = append(executedPlans, x.Plan().String())
		runClient(x)
	})
	if err == nil {
		t.Fatal("Check succeeded; want 2-fault duplicate-commit failure")
	}

	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %T (%v), want *explore.Error", err, err)
	}
	if len(expErr.Failures) != 1 {
		t.Fatalf("len(Failures) = %d, want 1", len(expErr.Failures))
	}
	f := expErr.Failures[0]
	if f.Kind != explore.FailureAssertion {
		t.Fatalf("Kind = %v, want FailureAssertion", f.Kind)
	}
	const wantPlan = "op:primary@1=fail-before,op:fallback@1=fail-after"
	if f.Plan.String() != wantPlan {
		t.Fatalf("Plan = %q, want %q (executed: %v)", f.Plan.String(), wantPlan, executedPlans)
	}
	if !strings.HasSuffix(f.File, "explore_test.go") || f.Line != failLine {
		t.Fatalf("failure loc = %s:%d, want explore_test.go:%d", f.File, f.Line, failLine)
	}
	if !strings.Contains(expErr.Error(), "WIRETEST_EXPLORE_REPLAY='"+wantPlan+"'") {
		t.Fatalf("error output missing CLI replay:\n%s", expErr.Error())
	}

	for i := 1; i < len(executedPlans); i++ {
		prev := explore.MustParsePlan(executedPlans[i-1]).Len()
		curr := explore.MustParsePlan(executedPlans[i]).Len()
		if curr < prev {
			t.Fatalf("non-monotonic BFS fault count: %v", executedPlans)
		}
	}
	if rep.Runs != len(executedPlans) {
		t.Fatalf("rep.Runs = %d, want %d", rep.Runs, len(executedPlans))
	}

	t.Setenv(explore.ReplayEnvVar, wantPlan)
	replayRep, replayErr := explore.Check(t, func(x *explore.T) {
		if !x.IsReplay() {
			x.Fatal("IsReplay() = false during env replay")
		}
		runClient(x)
	})
	if replayErr == nil || replayRep.Runs != 1 || !replayRep.Replay {
		t.Fatalf("env replay = (runs=%d, replay=%v, err=%v), want 1 failing replay run",
			replayRep.Runs, replayRep.Replay, replayErr)
	}
}

func TestConcurrentPreFirstFaultRaceClosure(t *testing.T) {
	_, err := explore.Check(t, func(x *explore.T) {
		planStr := x.Plan().String()
		var aFault, bFault bool
		if planStr == "A@1=fault" {
			bFault = x.Fault("B")
			aFault = x.Fault("A")
		} else {
			aFault = x.Fault("A")
			bFault = x.Fault("B")
		}
		if aFault && bFault {
			x.Fatal("caught concurrent t=0 double fault")
		}
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %v, want *explore.Error catching concurrent 2-fault pair", err)
	}
	steps := expErr.Failures[0].Plan.Steps()
	if len(steps) != 2 {
		t.Fatalf("Plan = %q, want 2-fault plan", expErr.Failures[0].Plan.String())
	}
}

func TestBeginOpAndPairedFailBeforeFailAfter(t *testing.T) {
	var seenPlans []string
	rep := explore.Explore(t, func(x *explore.T) {
		seenPlans = append(seenPlans, x.Plan().String())
		recBefore := x.Goal("recovered-before")
		recAfter := x.Goal("recovered-after")

		state := 0
		attempt := func() bool {
			op := x.BeginOp("op:set")
			if op.FailBefore() {
				return false
			}
			state++
			if op.FailAfter() {
				return false
			}
			return true
		}

		if !attempt() {
			if state == 0 {
				recBefore.Reach()
			} else {
				recAfter.Reach()
			}
			state = 0
			_ = attempt()
		}

		if !x.FailBefore("hook:commit") {
			_ = x.FailAfter("hook:commit")
		}
	}, explore.WithMaxFaults(1))

	for _, want := range []string{
		"none",
		"op:set@1=fail-before",
		"op:set@1=fail-after",
		"hook:commit@1=fail-before",
		"hook:commit@1=fail-after",
	} {
		if !slices.Contains(seenPlans, want) {
			t.Fatalf("seenPlans %v missing %q", seenPlans, want)
		}
	}
	if rep.Sometimes["recovered-before"].TrueCount == 0 || rep.Sometimes["recovered-after"].TrueCount == 0 {
		t.Fatalf("Sometimes stats = %+v, want both goals satisfied", rep.Sometimes)
	}
}

func TestSometimesAndGoalSemantics(t *testing.T) {
	var regLine int
	_, err := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("pkt")
		regLine = callerLine(0) + 1
		x.Sometimes("never-hit", false)
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureSometimes {
		t.Fatalf("unreached Sometimes err = %v, want FailureSometimes", err)
	}
	st := expErr.Failures[0].UnreachedSometimes
	if len(st) != 1 || st[0].Name != "never-hit" || st[0].Line != regLine {
		t.Fatalf("UnreachedSometimes = %+v, want line %d", st, regLine)
	}

	repFailOrSkip, err := explore.Check(t, func(x *explore.T) {
		g := x.Goal("only-hit-on-failed-or-skipped-runs")
		act := x.Choose("step", "skip-me", "fail-me")
		switch act {
		case "skip-me":
			g.Reach()
			x.Skip("skipping after Reach")
		case "fail-me":
			g.Reach()
			x.Fatal("failing after Reach")
		}
	}, explore.WithKeepGoing(10))
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %v, want *explore.Error", err)
	}
	if repFailOrSkip.Sometimes["only-hit-on-failed-or-skipped-runs"].TrueCount != 0 {
		t.Fatalf("TrueCount = %d, want 0 when only failed or skipped runs reached goal",
			repFailOrSkip.Sometimes["only-hit-on-failed-or-skipped-runs"].TrueCount)
	}
	rep, errSkipOnly := explore.Check(t, func(x *explore.T) {
		g := x.Goal("only-on-skip")
		if x.Fault("step") {
			g.Reach()
			x.SkipNow()
		}
	})
	if !errors.As(errSkipOnly, &expErr) || expErr.Failures[0].Kind != explore.FailureSometimes {
		t.Fatalf("skip-only Goal err = %v, want FailureSometimes", errSkipOnly)
	}
	if rep.Sometimes["only-on-skip"].TrueCount != 0 {
		t.Fatalf("TrueCount = %d, want 0 when only skipped run reached goal", rep.Sometimes["only-on-skip"].TrueCount)
	}

	explore.Replay(t, "none", func(x *explore.T) {
		_ = x.Fault("step")
		x.Sometimes("fault-recovery-branch", false)
	})

	_, errReplayAssert := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("step")
		x.Sometimes("fault-recovery-branch", false)
	}, explore.WithReplay("none"), explore.WithAssertSometimesOnReplay())
	if !errors.As(errReplayAssert, &expErr) || expErr.Failures[0].Kind != explore.FailureSometimes {
		t.Fatalf("WithAssertSometimesOnReplay err = %v, want FailureSometimes", errReplayAssert)
	}
}

func TestReplayFailuresAndHelperCallerLocation(t *testing.T) {
	_, err := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("op:connect")
	}, explore.WithReplay("op:connect@99=fault"))
	var expErr *explore.Error
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
		t.Fatalf("unfired replay err = %v, want FailureReplay", err)
	}
	if len(expErr.Failures[0].UnfiredSteps) != 1 || expErr.Failures[0].UnfiredSteps[0].At != 99 {
		t.Fatalf("UnfiredSteps = %+v, want op:connect@99=fault", expErr.Failures[0].UnfiredSteps)
	}

	_, err = explore.Check(t, func(x *explore.T) {
		_ = x.Op("op:write", explore.ReadOnly())
	}, explore.WithReplay("op:write@1=fail-after"))
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
		t.Fatalf("unknown action err = %v, want FailureReplay", err)
	}
	if !strings.Contains(expErr.Error(), "valid actions: fail-before") {
		t.Fatalf("unknown action message missing valid actions:\n%s", expErr.Error())
	}

	assertHelper := func(x *explore.T) {
		x.Helper()
		x.Errorf("boom from helper")
	}
	var wantLine int
	_, err = explore.Check(t, func(x *explore.T) {
		if x.Fault("trigger") {
			wantLine = callerLine(0) + 1
			assertHelper(x)
		}
	})
	if !errors.As(err, &expErr) || expErr.Failures[0].Line != wantLine {
		t.Fatalf("helper line = %d, want %d\n%v", expErr.Failures[0].Line, wantLine, err)
	}

	_, err = explore.Check(t, func(x *explore.T) {})
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureNoFaults {
		t.Fatalf("zero-faults err = %v, want FailureNoFaults", err)
	}
	explore.Explore(t, func(x *explore.T) {}, explore.WithAllowNoFaults())

	var cleanupOrder []int
	rep := explore.Explore(t, func(x *explore.T) {
		cleanupOrder = nil
		x.Cleanup(func() { cleanupOrder = append(cleanupOrder, 1) })
		x.Cleanup(func() { cleanupOrder = append(cleanupOrder, 2) })
		for range 10 {
			_ = x.Fault("poll")
		}
		time.Sleep(5 * time.Minute)
	}, explore.WithMaxFaults(1), explore.WithMaxPerSite(2))

	if rep.FaultPlans != 2 {
		t.Fatalf("FaultPlans with MaxPerSite(2) = %d, want 2", rep.FaultPlans)
	}
	if !slices.Equal(cleanupOrder, []int{2, 1}) {
		t.Fatalf("cleanupOrder = %v, want LIFO [2 1]", cleanupOrder)
	}
}

func TestPanicIsolationMaxPlansRealTimeAndTBMethods(t *testing.T) {
	_, err := explore.Check(t, func(x *explore.T) {
		x.Logf("starting plan %s", x.Plan())
		if x.Fault("boom") {
			panic("injected boom")
		}
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailurePanic {
		t.Fatalf("panic err = %v, want FailurePanic", err)
	}
	if !strings.Contains(expErr.Error(), "injected boom") || !strings.Contains(expErr.Error(), "starting plan boom@1=fault") {
		t.Fatalf("panic Error() missing panic text or buffered log:\n%s", expErr.Error())
	}

	rep := explore.Explore(t, func(x *explore.T) {
		_ = x.Choose("step", "a", "b", "c")
	}, explore.WithMaxFaults(1), explore.WithMaxPlans(2))
	if rep.FaultPlans != 2 || rep.Runs != 3 || !rep.Truncated || rep.DiscoveredPlans != 3 {
		t.Fatalf("WithMaxPlans(2) report = %+v, want Runs=3 FaultPlans=2 DiscoveredPlans=3 Truncated=true", rep)
	}

	t.Setenv(explore.ReplayEnvVar, "bad-env-token-overridden-by-Replay")
	const envKey = "WIRETEST_EXPLORE_ITER_TMP_ENV"
	var ctxErrInCleanup error
	var dirPath string

	explore.Replay(t, "rt@1=fault", func(x *explore.T) {
		x.Heartbeat()
		dirPath = x.TempDir()
		x.Setenv(envKey, "active")
		if got := os.Getenv(envKey); got != "active" {
			x.Fatalf("Getenv = %q, want active", got)
		}
		ctx := x.Context()
		x.Cleanup(func() {
			ctxErrInCleanup = ctx.Err()
		})
		if !x.Fault("rt") {
			x.Fatal("expected rt@1=fault during Replay")
		}
	}, explore.WithRealTime())

	if ctxErrInCleanup == nil {
		t.Fatal("expected x.Context() canceled before Cleanup runs")
	}
	if _, ok := os.LookupEnv(envKey); ok {
		t.Fatalf("Setenv(%q) leaked after iteration finished", envKey)
	}
	if _, statErr := os.Stat(dirPath); !os.IsNotExist(statErr) {
		t.Fatalf("TempDir %q still exists after iteration: %v", dirPath, statErr)
	}
}
