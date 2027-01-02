package explore_test

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/amikai/antlion/wiretest/explore"
)

func TestWatermarksDirectionAndConcurrency(t *testing.T) {
	if got := explore.WatermarkMaximize.String(); got != "maximize" {
		t.Fatalf("WatermarkMaximize.String() = %q, want maximize", got)
	}
	if got := explore.WatermarkMinimize.String(); got != "minimize" {
		t.Fatalf("WatermarkMinimize.String() = %q, want minimize", got)
	}
	if got := explore.WatermarkDirection(99).String(); got != "WatermarkDirection(99)" {
		t.Fatalf("unknown WatermarkDirection.String() = %q", got)
	}

	// Unused watermarks leave Outcome.Watermarks nil and Report.Watermarks non-nil empty.
	st := &sliceStrategy{attempts: []explore.Attempt{{Plan: explore.Plan{}}}}
	repUnused, err := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("op")
	}, explore.WithStrategy(fixedStrategy(st)))
	if err != nil {
		t.Fatalf("Check unused: %v", err)
	}
	if repUnused.Watermarks == nil || len(repUnused.Watermarks) != 0 {
		t.Fatalf("repUnused.Watermarks = %#v, want non-nil empty map", repUnused.Watermarks)
	}
	if len(st.outcomes) != 1 || st.outcomes[0].Watermarks != nil {
		t.Fatalf("st.outcomes[0].Watermarks = %#v, want nil when unused", st.outcomes[0].Watermarks)
	}

	// Concurrent Maximize and Minimize including negative int64 values.
	rep, err := explore.Check(t, func(x *explore.T) {
		var wg sync.WaitGroup
		vals := []int64{-50, -5, -100, -1}
		for _, v := range vals {
			wg.Add(1)
			go func(val int64) {
				defer wg.Done()
				x.Maximize("high", val)
				x.Minimize("low", val)
			}(v)
		}
		wg.Wait()
		if x.Fault("extra") {
			x.Maximize("high", 7)
			x.Minimize("low", -999)
		}
	}, explore.WithMaxFaults(1))
	if err != nil {
		t.Fatalf("Check concurrent: %v", err)
	}
	wantHigh := explore.Watermark{Direction: explore.WatermarkMaximize, Best: 7, Hits: 9}
	wantLow := explore.Watermark{Direction: explore.WatermarkMinimize, Best: -999, Hits: 9}
	if got := rep.Watermarks["high"]; got != wantHigh {
		t.Fatalf("high = %+v, want %+v", got, wantHigh)
	}
	if got := rep.Watermarks["low"]; got != wantLow {
		t.Fatalf("low = %+v, want %+v", got, wantLow)
	}
}

func TestWatermarksOutcomeOnFailingAndPartialRunsAndShrinkIsolation(t *testing.T) {
	pFail := explore.MustPlan(
		explore.Step{Site: "op:a", At: 1, Action: "fault"},
		explore.Step{Site: "op:b", At: 1, Action: "fault"},
	)
	pUnfired := explore.MustPlan(
		explore.Step{Site: "op:a", At: 1, Action: "fault"},
		explore.Step{Site: "op:missing", At: 1, Action: "fault"},
	)

	st := &sliceStrategy{
		attempts: []explore.Attempt{
			{Plan: pUnfired},
			{Plan: pFail},
		},
	}

	rep, err := explore.Check(t, func(x *explore.T) {
		a := x.Fault("op:a")
		b := x.Fault("op:b")
		if a && !b {
			// Only executed by shrink candidate [op:a] or partial plan pUnfired.
			x.Maximize("depth", 10)
			if x.Plan().Len() == 1 {
				x.Maximize("shrink_only", 999)
			}
		}
		if a && b {
			x.Maximize("depth", 20)
			x.Fatal("pair boom")
		}
	},
		explore.WithStrategy(fixedStrategy(st)),
		explore.WithKeepGoing(1),
		explore.WithShrink(),
	)

	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
		t.Fatalf("err = %v, want 1 Failure", err)
	}
	if len(st.outcomes) != 2 {
		t.Fatalf("len(outcomes) = %d, want 2", len(st.outcomes))
	}
	if got := st.outcomes[0].Watermarks["depth"]; got.Best != 10 || got.Hits != 1 {
		t.Fatalf("partial outcome depth = %+v, want Best=10 Hits=1", got)
	}
	if got := st.outcomes[1].Watermarks["depth"]; got.Best != 20 || got.Hits != 1 {
		t.Fatalf("failing outcome depth = %+v, want Best=20 Hits=1", got)
	}
	if _, leaked := rep.Watermarks["shrink_only"]; leaked {
		t.Fatalf("shrink candidate leaked into Report.Watermarks: %+v", rep.Watermarks)
	}
	if got := rep.Watermarks["depth"]; got.Best != 20 || got.Hits != 2 {
		t.Fatalf("Report.Watermarks[depth] = %+v, want Best=20 Hits=2", got)
	}
}

func TestWatermarksContractPanicsPropagateAcrossChildRecover(t *testing.T) {
	t.Run("empty_name_panics_even_when_recovered_in_child", func(t *testing.T) {
		defer func() {
			r := recover()
			if r == nil || !strings.Contains(stringOf(r), "empty watermark name") {
				t.Fatalf("recover() = %v, want empty watermark name panic", r)
			}
		}()
		_, _ = explore.Check(t, func(x *explore.T) {
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = recover() }()
				x.Maximize("", 1)
			}()
			wg.Wait()
		}, explore.WithAllowNoFaults())
	})

	t.Run("direction_mismatch_panics_even_when_recovered_in_child", func(t *testing.T) {
		defer func() {
			r := recover()
			if r == nil || !strings.Contains(stringOf(r), "cannot reuse as minimize") {
				t.Fatalf("recover() = %v, want direction mismatch panic", r)
			}
		}()
		_, _ = explore.Check(t, func(x *explore.T) {
			x.Maximize("metric", 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = recover() }()
				x.Minimize("metric", 0)
			}()
			wg.Wait()
		}, explore.WithAllowNoFaults())
	})

	t.Run("direction_mismatch_in_shrink_candidate_panics", func(t *testing.T) {
		defer func() {
			r := recover()
			if r == nil || !strings.Contains(stringOf(r), "cannot reuse as minimize") {
				t.Fatalf("recover() = %v, want direction mismatch panic from shrink", r)
			}
		}()
		_, _ = explore.Check(t, func(x *explore.T) {
			a := x.Fault("op:a")
			b := x.Fault("op:b")
			if a && b {
				x.Maximize("m", 5)
				x.Fatal("pair boom")
			}
			// Reached only during shrink candidate replay.
			x.Minimize("m", 1)
		},
			explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
			explore.WithMaxFaults(2),
			explore.WithShrink(),
		)
	})
}

func stringOf(v any) string {
	s, _ := v.(string)
	return s
}

func TestWithRegressSemantics(t *testing.T) {
	p1 := explore.MustPlan(explore.Step{Site: "s1", At: 1, Action: "fault"})
	p2 := explore.MustPlan(explore.Step{Site: "s2", At: 1, Action: "fault"})
	p3 := explore.MustPlan(
		explore.Step{Site: "s1", At: 1, Action: "fault"},
		explore.Step{Site: "s2", At: 1, Action: "fault"},
		explore.Step{Site: "s3", At: 1, Action: "fault"},
	)

	t.Run("mutually_exclusive_with_chooser_in_both_orders", func(t *testing.T) {
		dummyChooser := func(explore.ChoicePoint) string { return "" }
		mustPanic(t, "WithRegress then WithChooser", func() {
			_, _ = explore.Check(t, func(*explore.T) {},
				explore.WithRegress(p1),
				explore.WithChooser(dummyChooser),
			)
		})
		mustPanic(t, "WithChooser then WithRegress", func() {
			_, _ = explore.Check(t, func(*explore.T) {},
				explore.WithChooser(dummyChooser),
				explore.WithRegress(p1),
			)
		})
	})

	t.Run("empty_WithRegress_is_noop", func(t *testing.T) {
		rep := explore.Run(t, func(x *explore.T) {
			_ = x.Fault("s1")
		}, explore.WithRegress(), explore.WithMaxFaults(1))
		if rep.Runs != 2 {
			t.Fatalf("Runs = %d, want 2", rep.Runs)
		}
	})

	t.Run("appends_runs_before_strategy_commits_goal_and_ignores_max_plans_and_per_site_cap", func(t *testing.T) {
		var order []string
		var runIndices []int
		var strategySawRegress bool
		st := &sliceStrategy{attempts: []explore.Attempt{{Plan: explore.Plan{}}}}

		rep, err := explore.Check(t, func(x *explore.T) {
			if x.IsReplay() {
				x.Fatal("WithRegress run reported IsReplay() == true")
			}
			g := x.Goal("three-fault-recovered")
			order = append(order, x.Plan().String())
			runIndices = append(runIndices, x.RunIndex())
			s1 := x.Fault("s1")
			s2 := x.Fault("s2")
			s3 := x.Fault("s3")
			if s1 && s2 && s3 {
				// Exceed MaxPerSite(1) during regression run to ensure PerSiteCapped stays false.
				_ = x.Fault("s1")
				x.Maximize("reg_wm", 42)
				g.Reach()
			}
		},
			explore.WithRegress(p1),
			explore.WithRegress(p3),
			explore.WithStrategy(func(explore.SearchConfig) explore.Strategy {
				if len(order) != 2 {
					strategySawRegress = true
				}
				return st
			}),
			explore.WithMaxFaults(2),
			explore.WithMaxPerSite(1),
			explore.WithMaxPlans(1),
		)
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if strategySawRegress {
			t.Fatal("strategy factory was invoked before regression runs finished")
		}
		if rep.Replay || rep.Truncated || rep.PerSiteCapped {
			t.Fatalf("report flags = (replay=%v truncated=%v capped=%v), want all false",
				rep.Replay, rep.Truncated, rep.PerSiteCapped)
		}
		if rep.Runs != 3 || rep.FaultPlans != 2 {
			t.Fatalf("report = (runs=%d faultPlans=%d), want (3, 2)", rep.Runs, rep.FaultPlans)
		}
		if got := runIndices; len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 2 {
			t.Fatalf("runIndices = %v, want [0 1 2]", got)
		}
		if order[0] != p1.String() || order[1] != p3.String() || order[2] != "[]" {
			t.Fatalf("order = %v, want [%s %s []]", order, p1, p3)
		}
		if len(st.outcomes) != 1 || !st.outcomes[0].Plan.IsBaseline() {
			t.Fatalf("strategy observed %d outcomes (%+v), want only baseline", len(st.outcomes), st.outcomes)
		}
		if rep.Sometimes["three-fault-recovered"].TrueCount != 1 {
			t.Fatalf("Sometimes = %+v, want three-fault-recovered TrueCount=1", rep.Sometimes)
		}
		if rep.Watermarks["reg_wm"].Best != 42 || rep.Watermarks["reg_wm"].Hits != 1 {
			t.Fatalf("Watermarks = %+v, want reg_wm Best=42 Hits=1", rep.Watermarks)
		}
	})

	t.Run("failure_stops_immediately_even_with_keep_going_and_skips_shrink", func(t *testing.T) {
		strategyCalled := false
		_, err := explore.Check(t, func(x *explore.T) {
			a := x.Fault("s1")
			b := x.Fault("s2")
			_ = x.Fault("s3")
			if a && b {
				x.Fatal("reg fail")
			}
		},
			explore.WithRegress(p3, p2),
			explore.WithKeepGoing(10),
			explore.WithShrink(),
			explore.WithStrategy(func(explore.SearchConfig) explore.Strategy {
				strategyCalled = true
				return &sliceStrategy{}
			}),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("err = %v, want 1 Failure", err)
		}
		if strategyCalled {
			t.Fatal("strategy started after failing regression run")
		}
		if !expErr.Failures[0].Plan.Equal(p3) || expErr.Failures[0].ShrinkRuns != 0 {
			t.Fatalf("failure = (plan=%s shrinkRuns=%d), want unshrunk p3", expErr.Failures[0].Plan, expErr.Failures[0].ShrinkRuns)
		}
	})

	t.Run("unfired_step_fails_with_FailureReplay_before_strategy", func(t *testing.T) {
		strategyCalled := false
		_, err := explore.Check(t, func(x *explore.T) {
			_ = x.Fault("s1")
		},
			explore.WithRegress(p2),
			explore.WithStrategy(func(explore.SearchConfig) explore.Strategy {
				strategyCalled = true
				return &sliceStrategy{}
			}),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay", err)
		}
		if !strings.Contains(expErr.Failures[0].Message, "scheduled regression steps never fired") {
			t.Fatalf("message = %q, want regression unfired message", expErr.Failures[0].Message)
		}
		if strategyCalled {
			t.Fatal("strategy started after unfired regression run")
		}
	})

	t.Run("WithReplay_and_ReplayEnvVar_ignore_WithRegress", func(t *testing.T) {
		t.Setenv(explore.ReplayEnvVar, "[]")
		repEnv, errEnv := explore.Check(t, func(x *explore.T) {
			if !x.IsReplay() {
				x.Fatal("expected replay mode")
			}
			_ = x.Fault("s1")
		}, explore.WithRegress(p2))
		if errEnv != nil || !repEnv.Replay || repEnv.Runs != 1 {
			t.Fatalf("env replay = (runs=%d replay=%v err=%v), want (1, true, nil)", repEnv.Runs, repEnv.Replay, errEnv)
		}

		repOpt, errOpt := explore.Check(t, func(x *explore.T) {
			if !x.IsReplay() {
				x.Fatal("expected replay mode")
			}
			_ = x.Fault("s1")
		}, explore.WithRegress(p2), explore.WithReplay(p1))
		if errOpt != nil || !repOpt.Replay || repOpt.Runs != 1 {
			t.Fatalf("WithReplay = (runs=%d replay=%v err=%v), want (1, true, nil)", repOpt.Runs, repOpt.Replay, errOpt)
		}
	})

	t.Run("WithRegress_baseline_on_unhooked_scenario_still_triggers_FailureNoFaults", func(t *testing.T) {
		_, err := explore.Check(t, func(*explore.T) {}, explore.WithRegress(explore.Plan{}))
		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureNoFaults {
			t.Fatalf("err = %v, want FailureNoFaults", err)
		}
	})
}
