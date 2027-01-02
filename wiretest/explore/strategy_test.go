package explore_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/internal/leaktest"
	"github.com/amikai/antlion/wiretest/explore"
)

type sliceStrategy struct {
	attempts []explore.Attempt
	idx      int
	outcomes []explore.Outcome
}

func (s *sliceStrategy) Next() (explore.Attempt, bool) {
	if s.idx >= len(s.attempts) {
		return explore.Attempt{}, false
	}
	a := s.attempts[s.idx]
	s.idx++
	return a, true
}

func (s *sliceStrategy) Observe(out explore.Outcome) {
	s.outcomes = append(s.outcomes, out)
}

func fixedStrategy(s explore.Strategy) func(explore.SearchConfig) explore.Strategy {
	return func(explore.SearchConfig) explore.Strategy { return s }
}

func TestStrategyGuardsAndPrecedence(t *testing.T) {
	mustPanic(t, "WithStrategy(nil)", func() {
		explore.WithStrategy(nil)
	})
	mustPanic(t, "WithStrategy factory returning nil", func() {
		_, _ = explore.Check(t, func(*explore.T) {}, explore.WithStrategy(func(explore.SearchConfig) explore.Strategy {
			return nil
		}))
	})
	mustPanic(t, "NewBFSStrategy(negative MaxFaults)", func() {
		explore.NewBFSStrategy(explore.SearchConfig{MaxFaults: -1})
	})
	dummyStrat := fixedStrategy(&sliceStrategy{})
	dummyChooser := func(explore.ChoicePoint) string { return "" }

	mustPanic(t, "WithChooser then WithStrategy", func() {
		_, _ = explore.Check(t, func(*explore.T) {},
			explore.WithChooser(dummyChooser),
			explore.WithStrategy(dummyStrat),
		)
	})
	mustPanic(t, "WithStrategy then WithChooser", func() {
		_, _ = explore.Check(t, func(*explore.T) {},
			explore.WithStrategy(dummyStrat),
			explore.WithChooser(dummyChooser),
		)
	})
	mustPanic(t, "Attempt with both Plan and Chooser", func() {
		st := &sliceStrategy{
			attempts: []explore.Attempt{{
				Plan:    explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fault"}),
				Chooser: dummyChooser,
			}},
		}
		_, _ = explore.Check(t, func(*explore.T) {}, explore.WithStrategy(fixedStrategy(st)))
	})

	scenario := func(x *explore.T) {
		if x.Fault("op:a") {
			x.Fatal("boom")
		}
	}

	t.Run("WithReplay_overrides_WithStrategy", func(t *testing.T) {
		st := &sliceStrategy{attempts: []explore.Attempt{{Plan: explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fault"})}}}
		_, err := explore.Check(t, scenario, explore.WithStrategy(fixedStrategy(st)), explore.WithReplay(explore.Plan{}))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if st.idx != 0 || len(st.outcomes) != 0 {
			t.Fatalf("strategy invoked despite WithReplay: idx=%d outcomes=%d", st.idx, len(st.outcomes))
		}
	})

	t.Run("ReplayEnvVar_overrides_WithStrategy", func(t *testing.T) {
		t.Setenv(explore.ReplayEnvVar, "[]")
		st := &sliceStrategy{attempts: []explore.Attempt{{Plan: explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fault"})}}}
		_, err := explore.Check(t, scenario, explore.WithStrategy(fixedStrategy(st)))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if st.idx != 0 {
			t.Fatalf("strategy invoked despite ReplayEnvVar")
		}
	})

	t.Run("factory_receives_SearchConfig_and_creates_fresh_instances", func(t *testing.T) {
		var configs []explore.SearchConfig
		var instances []*sliceStrategy
		opt := explore.WithStrategy(func(cfg explore.SearchConfig) explore.Strategy {
			configs = append(configs, cfg)
			st := &sliceStrategy{attempts: []explore.Attempt{{Plan: explore.Plan{}}}}
			instances = append(instances, st)
			return st
		})
		for range 2 {
			_, err := explore.Check(t, func(x *explore.T) {
				_ = x.Fault("op:a")
			}, opt, explore.WithMaxFaults(4), explore.WithMaxPerSite(7), explore.WithMaxPlans(9))
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
		}
		wantCfg := explore.SearchConfig{MaxFaults: 4, MaxPerSite: 7, MaxPlans: 9}
		if len(configs) != 2 || configs[0] != wantCfg || configs[1] != wantCfg {
			t.Fatalf("configs = %+v, want two copies of %+v", configs, wantCfg)
		}
		if instances[0] == instances[1] {
			t.Fatal("reused WithStrategy option returned the same strategy instance across Check calls")
		}
		if instances[0].idx != 1 || instances[1].idx != 1 {
			t.Fatalf("instance indices = [%d %d], want [1 1]", instances[0].idx, instances[1].idx)
		}
	})
}

func TestCustomStrategyContractAndMaxPlans(t *testing.T) {
	t.Run("mixed_plan_and_chooser_observes_pass_skip_and_fail", func(t *testing.T) {
		st := &sliceStrategy{
			attempts: []explore.Attempt{
				// 0: static baseline (passes, reaches goal)
				{Plan: explore.Plan{}},
				// 1: dynamic chooser injecting "skip"
				{Chooser: func(cp explore.ChoicePoint) string {
					if cp.Site == "op:a" {
						return "skip"
					}
					return ""
				}},
				// 2: static plan injecting "fail"
				{Plan: explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fail"})},
				// 3: dynamic chooser injecting "pass" (never reached without KeepGoing)
				{Chooser: func(explore.ChoicePoint) string { return "" }},
			},
		}

		rep, err := explore.Check(t, func(x *explore.T) {
			g := x.Goal("saw-ok")
			act := x.Point("op:a", "skip", "fail")
			_ = x.Point("op:b", "drop")
			switch act {
			case "":
				g.Reach()
			case "skip":
				x.Skip("skipped by strategy")
			case "fail":
				x.Fatal("failed by strategy")
			}
		}, explore.WithStrategy(fixedStrategy(st)), explore.WithKeepGoing(1))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureAssertion {
			t.Fatalf("err = %v, want 1 FailureAssertion", err)
		}
		if rep.Runs != 3 || rep.SkippedRuns != 1 || rep.FaultPlans != 2 {
			t.Fatalf("report = %+v, want Runs=3 SkippedRuns=1 FaultPlans=2", rep)
		}
		if len(st.outcomes) != 3 {
			t.Fatalf("len(outcomes) = %d, want 3 (pass, skip, fail)", len(st.outcomes))
		}

		// Passing baseline outcome.
		o0 := st.outcomes[0]
		if o0.Failed || o0.Skipped || !o0.AllTargetsFired || !slices.Equal(o0.ReachedGoals, []string{"saw-ok"}) {
			t.Fatalf("outcome[0] = %+v, want passing with ReachedGoals=[saw-ok]", o0)
		}
		if len(o0.Observed) != 2 || o0.Observed[0].Site != "op:a" || o0.Observed[1].Site != "op:b" {
			t.Fatalf("outcome[0].Observed = %+v, want [op:a, op:b]", o0.Observed)
		}
		if len(o0.Trace) != 2 {
			t.Fatalf("outcome[0].Trace len = %d, want 2", len(o0.Trace))
		}

		// Skipped dynamic outcome.
		o1 := st.outcomes[1]
		wantSkip := explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "skip"})
		if !o1.Skipped || o1.Failed || !o1.Plan.Equal(wantSkip) || len(o1.ReachedGoals) != 0 {
			t.Fatalf("outcome[1] = %+v, want skipped %s with no ReachedGoals", o1, wantSkip)
		}

		// Failing static outcome.
		o2 := st.outcomes[2]
		wantFail := explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fail"})
		if !o2.Failed || len(o2.Failures) != 1 || !o2.Plan.Equal(wantFail) {
			t.Fatalf("outcome[2] = %+v, want failed %s", o2, wantFail)
		}
	})

	t.Run("max_plans_truncates_custom_strategy", func(t *testing.T) {
		st := &sliceStrategy{
			attempts: []explore.Attempt{
				{Plan: explore.Plan{}},
				{Plan: explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "f1"})},
				{Chooser: func(cp explore.ChoicePoint) string { return cp.Actions[0] }},
				{Plan: explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "f2"})},
			},
		}
		rep, err := explore.Check(t, func(x *explore.T) {
			_ = x.Point("op:a", "f1", "f2")
		}, explore.WithStrategy(fixedStrategy(st)), explore.WithMaxPlans(2))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if !rep.Truncated || rep.Runs != 3 || rep.FaultPlans != 2 {
			t.Fatalf("report = %+v, want Truncated=true Runs=3 FaultPlans=2", rep)
		}
	})

	t.Run("repeated_empty_baseline_bounded_by_max_plans", func(t *testing.T) {
		st := &sliceStrategy{
			attempts: []explore.Attempt{
				{},
				{},
				{},
				{},
				{},
			},
		}
		rep, err := explore.Check(t, func(x *explore.T) {
			_ = x.Fault("op:a")
		}, explore.WithStrategy(fixedStrategy(st)), explore.WithMaxPlans(2))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if !rep.Truncated || rep.Runs != 3 {
			t.Fatalf("report = %+v, want Truncated=true Runs=3 (1 baseline + 2 repeated)", rep)
		}
	})

	t.Run("custom_chooser_strategy_zero_faults_reports_no_faults", func(t *testing.T) {
		st := &sliceStrategy{
			attempts: []explore.Attempt{
				{Chooser: func(explore.ChoicePoint) string { return "" }},
			},
		}
		_, err := explore.Check(t, func(*explore.T) {}, explore.WithStrategy(fixedStrategy(st)))
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureNoFaults {
			t.Fatalf("err = %v, want FailureNoFaults", err)
		}
	})
}

func TestBFSStrategySyncsMaxFaults(t *testing.T) {
	t.Run("k0_does_not_fail_with_no_faults", func(t *testing.T) {
		rep, err := explore.Check(t, func(*explore.T) {},
			explore.WithStrategy(explore.NewBFSStrategy),
			explore.WithMaxFaults(0),
		)
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if rep.Runs != 1 || rep.FaultPlans != 0 {
			t.Fatalf("report = %+v, want Runs=1 FaultPlans=0", rep)
		}
	})

	t.Run("k1_does_not_set_per_site_capped", func(t *testing.T) {
		rep, err := explore.Check(t, func(x *explore.T) {
			// Only exceed MaxPerSite=2 on the 1-fault plan (via retries after fault).
			if x.Fault("op:a") {
				for range 3 {
					_ = x.Fault("op:a")
				}
			}
		}, explore.WithStrategy(explore.NewBFSStrategy), explore.WithMaxFaults(1), explore.WithMaxPerSite(2))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if rep.PerSiteCapped {
			t.Fatalf("PerSiteCapped = true, want false for MaxFaults=1")
		}
	})

	t.Run("k3_sets_per_site_capped_on_2_fault_plan", func(t *testing.T) {
		rep, err := explore.Check(t, func(x *explore.T) {
			// Only exceed MaxPerSite=2 on a 2-fault plan (both op:a and op:b faulted).
			a := x.Fault("op:a")
			b := x.Fault("op:b")
			if a && b {
				for range 2 {
					_ = x.Fault("op:a")
				}
			}
		}, explore.WithStrategy(explore.NewBFSStrategy), explore.WithMaxFaults(3), explore.WithMaxPerSite(2))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if !rep.PerSiteCapped {
			t.Fatalf("PerSiteCapped = false, want true for MaxFaults=3")
		}
	})
}

func TestWithShrinkMinimizesPlanAndRespectsGuards(t *testing.T) {
	base := leaktest.Snapshot()

	t.Run("shrinks_6_fault_plan_to_exact_2_fault_minimal_plan", func(t *testing.T) {
		scenario := func(x *explore.T) {
			g := x.Goal("baseline-ok")
			var hit [6]bool
			for i := range hit {
				hit[i] = x.Fault("op:s" + string(rune('0'+i)))
			}
			// Only index 1 and index 4 are necessary to trigger the bug.
			if hit[1] && hit[4] {
				x.Fatal("pair bug")
			}
			g.Reach()
		}

		rep, err := explore.Check(t, scenario,
			explore.WithMaxFaults(6),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		gotPlan := expErr.Failures[0].Plan
		wantShrunk := explore.MustPlan(
			explore.Step{Site: "op:s1", At: 1, Action: "fault"},
			explore.Step{Site: "op:s4", At: 1, Action: "fault"},
		)
		if expErr.Failures[0].Plan.Equal(wantShrunk) == false {
			t.Fatalf("shrunk plan = %s, want %s", gotPlan, wantShrunk)
		}
		if expErr.Failures[0].ShrinkRuns == 0 || expErr.Failures[0].ShrinkTruncated {
			t.Fatalf("shrink diagnostics = (runs=%d, truncated=%v), want (>0, false)",
				expErr.Failures[0].ShrinkRuns, expErr.Failures[0].ShrinkTruncated)
		}
		if !strings.Contains(expErr.Error(), "shrink: minimized to 2 steps in ") {
			t.Fatalf("Error() missing shrink summary line:\n%s", expErr.Error())
		}
		if rep.Sometimes["baseline-ok"].EvalCount != 0 {
			t.Fatalf("shrink polluted Report.Sometimes EvalCount: %+v", rep.Sometimes["baseline-ok"])
		}

		// Minimized plan must replay cleanly to the same failure kind.
		_, repErr := explore.Check(t, scenario, explore.WithReplay(gotPlan))
		var repExpErr *explore.Error
		if !errors.As(repErr, &repExpErr) || repExpErr.Failures[0].Kind != explore.FailureAssertion {
			t.Fatalf("replay err = %v, want FailureAssertion", repErr)
		}
	})

	t.Run("does_not_accept_different_failure_kind", func(t *testing.T) {
		scenario := func(x *explore.T) {
			a := x.Fault("op:a")
			b := x.Fault("op:b")
			c := x.Fault("op:c")
			if a && b && c {
				x.Fatal("triple assertion failure")
			}
			if a && !b && !c {
				panic("unrelated single-fault panic")
			}
		}

		_, err := explore.Check(t, scenario,
			explore.WithMaxFaults(3),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		f := expErr.Failures[0]
		if f.Kind != explore.FailureAssertion {
			t.Fatalf("kind = %v, want FailureAssertion (must not shrink into panic)", f.Kind)
		}
		wantOrig := explore.MustPlan(
			explore.Step{Site: "op:a", At: 1, Action: "fault"},
			explore.Step{Site: "op:b", At: 1, Action: "fault"},
			explore.Step{Site: "op:c", At: 1, Action: "fault"},
		)
		if !f.Plan.Equal(wantOrig) {
			t.Fatalf("plan = %s, want %s", f.Plan, wantOrig)
		}
	})

	t.Run("stops_immediately_on_unrecovered_stall", func(t *testing.T) {
		stopAll := make(chan struct{})
		var helperMu sync.Mutex
		var stopped bool
		var helperWG sync.WaitGroup
		var secondStrategyRun atomic.Bool
		var shrinkStallTriggered atomic.Bool

		cleanupAll := func() {
			helperMu.Lock()
			if !stopped {
				stopped = true
				close(stopAll)
			}
			helperMu.Unlock()
			helperWG.Wait()
		}
		defer cleanupAll()

		st := &sliceStrategy{
			attempts: []explore.Attempt{
				{Plan: explore.MustPlan(
					explore.Step{Site: "op:a", At: 1, Action: "fault"},
					explore.Step{Site: "op:b", At: 1, Action: "fault"},
					explore.Step{Site: "op:c", At: 1, Action: "fault"},
				)},
				{Plan: explore.MustPlan(explore.Step{Site: "op:second", At: 1, Action: "fault"})},
			},
		}

		resCh := make(chan error, 1)
		go func() {
			_, err := explore.Check(t, func(x *explore.T) {
				if x.Fault("op:second") {
					secondStrategyRun.Store(true)
					return
				}
				a := x.Fault("op:a")
				b := x.Fault("op:b")
				c := x.Fault("op:c")
				if a && b && c {
					x.Fatal("original assertion")
				}
				// Trigger an unrecovered stall when shrinking tests a subset.
				if !shrinkStallTriggered.Swap(true) {
					var startOnce sync.Once
					x.OnStall(func() {
						startOnce.Do(func() {
							helperMu.Lock()
							if stopped {
								helperMu.Unlock()
								return
							}
							helperWG.Add(1)
							helperMu.Unlock()
							go func() {
								defer helperWG.Done()
								ticker := time.NewTicker(3 * time.Millisecond)
								defer ticker.Stop()
								for {
									select {
									case <-stopAll:
										return
									case <-ticker.C:
										x.Heartbeat()
									}
								}
							}()
						})
					})
					<-stopAll
				}
			},
				explore.WithStrategy(fixedStrategy(st)),
				explore.WithShrink(),
				explore.WithKeepGoing(5),
				explore.WithStallTimeout(25*time.Millisecond),
			)
			resCh <- err
		}()

		select {
		case err := <-resCh:
			cleanupAll()
			var expErr *explore.Error
			if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
				t.Fatalf("err = %v, want 1 Failure", err)
			}
			if expErr.Failures[0].Kind != explore.FailureAssertion {
				t.Fatalf("kind = %v, want preserved FailureAssertion", expErr.Failures[0].Kind)
			}
			if !expErr.Failures[0].ShrinkTruncated || expErr.Failures[0].ShrinkRuns == 0 {
				t.Fatalf("shrink diagnostics = (runs=%d, truncated=%v), want (>0, true) on stall",
					expErr.Failures[0].ShrinkRuns, expErr.Failures[0].ShrinkTruncated)
			}
			if !strings.Contains(expErr.Error(), "shrink: truncated at 3 steps after ") {
				t.Fatalf("Error() missing truncated shrink summary:\n%s", expErr.Error())
			}
			if secondStrategyRun.Load() {
				t.Fatal("WithKeepGoing unexpectedly ran next attempt after unrecovered shrink stall")
			}
		case <-time.After(1500 * time.Millisecond):
			cleanupAll()
			<-resCh
			t.Fatal("Check hung after unrecovered shrink stall")
		}
	})

	t.Run("artifact_dirs_are_distinct_and_clean_across_shrink_candidates", func(t *testing.T) {
		seen := make(map[string]bool)
		_, err := explore.Check(t, func(x *explore.T) {
			dir := x.ArtifactDir()
			if seen[dir] {
				x.Fatalf("reused ArtifactDir %q across shrink candidates", dir)
			}
			seen[dir] = true
			marker := filepath.Join(dir, "marker.txt")
			if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
				x.Fatalf("ArtifactDir %q already contains marker.txt: %v", dir, statErr)
			}
			if writeErr := os.WriteFile(marker, []byte("x"), 0o644); writeErr != nil {
				x.Fatalf("WriteFile: %v", writeErr)
			}
			a := x.Fault("op:a")
			b := x.Fault("op:b")
			c := x.Fault("op:c")
			if a && b && c {
				x.Fatal("triple bug")
			}
		},
			explore.WithMaxFaults(3),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		if len(seen) < 3 {
			t.Fatalf("distinct ArtifactDirs = %d, want >= 3", len(seen))
		}
	})

	t.Run("baseline_reproducible_bug_shrinks_to_none", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			_ = x.Fault("op:a")
			_ = x.Fault("op:b")
			x.Error("first")
			x.Error("second")
		},
			explore.WithMaxFaults(2),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 2 {
			t.Fatalf("err = %v, want 2 Failures", err)
		}
		for i, f := range expErr.Failures {
			if !f.Plan.IsBaseline() {
				t.Fatalf("failure[%d].Plan = %s, want baseline", i, f.Plan)
			}
			if f.ShrinkRuns != 1 || f.ShrinkTruncated {
				t.Fatalf("failure[%d] shrink diagnostics = (runs=%d, truncated=%v), want (1, false)",
					i, f.ShrinkRuns, f.ShrinkTruncated)
			}
		}
		if !strings.Contains(expErr.Error(), "shrink: minimized to 0 steps in 1 run") {
			t.Fatalf("Error() missing singular 1-run shrink summary:\n%s", expErr.Error())
		}
	})

	t.Run("shrink_match_preserves_target_failure_among_same_kind", func(t *testing.T) {
		mustPanic(t, "WithShrinkMatch(nil)", func() {
			explore.WithShrinkMatch(nil)
		})

		scenario := func(x *explore.T) {
			a1 := x.Fault("op:a1")
			a2 := x.Fault("op:a2")
			_ = x.Fault("op:noise1")
			_ = x.Fault("op:noise2")
			b := x.Fault("op:b")
			if a1 && a2 {
				x.Fatal("bug A: target pair")
			}
			if b {
				x.Fatal("bug B: unrelated single")
			}
		}

		wantA := explore.MustPlan(
			explore.Step{Site: "op:a1", At: 1, Action: "fault"},
			explore.Step{Site: "op:a2", At: 1, Action: "fault"},
		)
		wantB := explore.MustPlan(explore.Step{Site: "op:b", At: 1, Action: "fault"})

		// Default WithShrink matches (Kind, File, Line), preserving bug A among same-kind failures.
		_, errDefault := explore.Check(t, scenario,
			explore.WithMaxFaults(5),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expDefault *explore.Error
		if !errors.As(errDefault, &expDefault) || len(expDefault.Failures) != 1 {
			t.Fatalf("default err = %v, want 1 Failure", errDefault)
		}
		if got := expDefault.Failures[0].Plan; !got.Equal(wantA) {
			t.Fatalf("default shrunk plan = %s, want %s", got, wantA)
		}
		if got := expDefault.Failures[0].Message; got != "bug A: target pair" {
			t.Fatalf("default shrunk message = %q, want bug A", got)
		}

		// Explicit Kind-only WithShrinkMatch shrinks into 1-fault bug B.
		_, errKindOnly := explore.Check(t, scenario,
			explore.WithMaxFaults(5),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrinkMatch(func(orig, cand explore.Failure) bool {
				return cand.Kind == orig.Kind
			}),
		)
		var expKindOnly *explore.Error
		if !errors.As(errKindOnly, &expKindOnly) || len(expKindOnly.Failures) != 1 {
			t.Fatalf("kind-only err = %v, want 1 Failure", errKindOnly)
		}
		if got := expKindOnly.Failures[0].Plan; !got.Equal(wantB) {
			t.Fatalf("kind-only shrunk plan = %s, want %s", got, wantB)
		}
		if got := expKindOnly.Failures[0].Message; got != "bug B: unrelated single" {
			t.Fatalf("kind-only shrunk message = %q, want bug B", got)
		}

		// Passing WithShrink after WithShrinkMatch resets to default (Kind, File, Line) matching.
		_, errReset := explore.Check(t, scenario,
			explore.WithMaxFaults(5),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrinkMatch(func(orig, cand explore.Failure) bool {
				return cand.Kind == orig.Kind
			}),
			explore.WithShrink(),
		)
		var expReset *explore.Error
		if !errors.As(errReset, &expReset) || len(expReset.Failures) != 1 {
			t.Fatalf("reset err = %v, want 1 Failure", errReset)
		}
		if got := expReset.Failures[0].Plan; !got.Equal(wantA) {
			t.Fatalf("reset shrunk plan = %s, want %s", got, wantA)
		}
	})

	t.Run("default_shrink_match_falls_back_to_kind_without_caller_location", func(t *testing.T) {
		scenario := func(x *explore.T) {
			a := x.Fault("op:a")
			_ = x.Fault("op:noise")
			if a {
				// A spinning loop triggers FailureStall with File=="" and Line==0,
				// and exits cleanly when OnStall fires so zero goroutines leak.
				var released atomic.Bool
				x.OnStall(func() { released.Store(true) })
				for !released.Load() {
					runtime.Gosched()
				}
			}
		}

		_, err := explore.Check(t, scenario,
			explore.WithMaxFaults(2),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithStallTimeout(25*time.Millisecond),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		f := expErr.Failures[0]
		if f.Kind != explore.FailureStall || f.File != "" || f.Line != 0 {
			t.Fatalf("failure = (kind=%v, file=%q, line=%d), want FailureStall with no caller location",
				f.Kind, f.File, f.Line)
		}
		wantA := explore.MustPlan(explore.Step{Site: "op:a", At: 1, Action: "fault"})
		if !f.Plan.Equal(wantA) {
			t.Fatalf("shrunk stall plan = %s, want %s", f.Plan, wantA)
		}
		if f.ShrinkRuns == 0 || f.ShrinkTruncated {
			t.Fatalf("shrink diagnostics = (runs=%d, truncated=%v), want (>0, false)", f.ShrinkRuns, f.ShrinkTruncated)
		}
		if !strings.Contains(expErr.Error(), "shrink: minimized to 1 step in ") {
			t.Fatalf("Error() missing singular 1-step shrink summary:\n%s", expErr.Error())
		}
	})

	t.Run("default_shrink_match_does_not_collapse_unlocated_goexit_into_located_fatal", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			a1 := x.Fault("op:a1")
			a2 := x.Fault("op:a2")
			_ = x.Fault("op:noise")
			b := x.Fault("op:b")
			if a1 && a2 {
				runtime.Goexit()
			}
			if b {
				x.Fatal("unrelated located assertion")
			}
		},
			explore.WithMaxFaults(4),
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		f := expErr.Failures[0]
		if f.Kind != explore.FailureAssertion || f.File != "" || f.Line != 0 {
			t.Fatalf("failure = (kind=%v, file=%q, line=%d), want unlocated FailureAssertion from Goexit",
				f.Kind, f.File, f.Line)
		}
		wantA := explore.MustPlan(
			explore.Step{Site: "op:a1", At: 1, Action: "fault"},
			explore.Step{Site: "op:a2", At: 1, Action: "fault"},
		)
		if !f.Plan.Equal(wantA) {
			t.Fatalf("shrunk plan = %s, want %s (must not collapse into located x.Fatal)", f.Plan, wantA)
		}
	})

	if leaked := leaktest.Check(base); leaked != "" {
		t.Fatalf("leaked goroutines:\n%s", leaked)
	}
}
