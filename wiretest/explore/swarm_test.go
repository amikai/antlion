package explore_test

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/amikai/antlion/wiretest/explore"
)

func TestNewSwarmStrategyPanicsOnNegativeConfig(t *testing.T) {
	factory := explore.NewSwarmStrategy(1)

	for _, tc := range []struct {
		name string
		cfg  explore.SearchConfig
	}{
		{name: "negative MaxFaults", cfg: explore.SearchConfig{MaxFaults: -1}},
		{name: "negative MaxPlans", cfg: explore.SearchConfig{MaxPlans: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			_ = factory(tc.cfg)
		})
	}
}

func TestNewSwarmStrategyMaxFaultsZero(t *testing.T) {
	rep, err := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("op:a")
	},
		explore.WithStrategy(explore.NewSwarmStrategy(42)),
		explore.WithMaxFaults(0),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rep.Runs != 1 || rep.FaultPlans != 0 {
		t.Fatalf("got Runs=%d FaultPlans=%d, want 1 and 0", rep.Runs, rep.FaultPlans)
	}
}

func TestNewSwarmStrategyNoFaults(t *testing.T) {
	noop := func(x *explore.T) {}

	rep, err := explore.Check(t, noop, explore.WithStrategy(explore.NewSwarmStrategy(42)))
	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureNoFaults {
		t.Fatalf("got err=%v, want single FailureNoFaults", err)
	}
	if rep.Runs != 1 || rep.FaultPlans != 0 {
		t.Fatalf("got Runs=%d FaultPlans=%d, want 1 and 0", rep.Runs, rep.FaultPlans)
	}

	rep, err = explore.Check(t, noop,
		explore.WithStrategy(explore.NewSwarmStrategy(42)),
		explore.WithAllowNoFaults(),
	)
	if err != nil {
		t.Fatalf("unexpected error with WithAllowNoFaults: %v", err)
	}
	if rep.Runs != 1 || rep.FaultPlans != 0 {
		t.Fatalf("got Runs=%d FaultPlans=%d, want 1 and 0", rep.Runs, rep.FaultPlans)
	}
}

func TestNewSwarmStrategyTrialBounds(t *testing.T) {
	scenario := func(x *explore.T) {
		_ = x.Fault("op:a")
	}

	t.Run("default MaxPlans", func(t *testing.T) {
		rep, err := explore.Check(t, scenario, explore.WithStrategy(explore.NewSwarmStrategy(7)))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantRuns := 1 + explore.DefaultSwarmPlans
		if rep.Runs != wantRuns || rep.Truncated {
			t.Fatalf("got Runs=%d Truncated=%v, want %d and false", rep.Runs, rep.Truncated, wantRuns)
		}
	})

	t.Run("explicit smaller MaxPlans", func(t *testing.T) {
		const n = 12
		rep, err := explore.Check(t, scenario,
			explore.WithStrategy(explore.NewSwarmStrategy(7)),
			explore.WithMaxPlans(n),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rep.Runs != 1+n || rep.Truncated {
			t.Fatalf("got Runs=%d Truncated=%v, want %d and false", rep.Runs, rep.Truncated, 1+n)
		}
	})

	t.Run("explicit larger MaxPlans", func(t *testing.T) {
		const n = 140
		rep, err := explore.Check(t, scenario,
			explore.WithStrategy(explore.NewSwarmStrategy(7)),
			explore.WithMaxPlans(n),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rep.Runs != 1+n || rep.Truncated {
			t.Fatalf("got Runs=%d Truncated=%v, want %d and false", rep.Runs, rep.Truncated, 1+n)
		}
	})

	t.Run("direct Next termination", func(t *testing.T) {
		s := explore.NewSwarmStrategy(7)(explore.SearchConfig{MaxFaults: 2, MaxPlans: 3})
		attempt, ok := s.Next()
		if !ok || attempt.Chooser != nil || !attempt.Plan.IsBaseline() {
			t.Fatalf("first attempt should be static baseline, got ok=%v attempt=%+v", ok, attempt)
		}
		s.Observe(explore.Outcome{
			Observed: []explore.ObservedPoint{{Site: "op:a", At: 1, Actions: []string{"fail"}}},
		})
		for i := range 3 {
			a, ok := s.Next()
			if !ok || a.Chooser == nil || !a.Plan.IsBaseline() {
				t.Fatalf("trial %d: expected dynamic chooser attempt, got ok=%v", i, ok)
			}
			s.Observe(explore.Outcome{
				Observed: []explore.ObservedPoint{{Site: "op:a", At: 1, Actions: []string{"fail"}}},
			})
		}
		if _, ok := s.Next(); ok {
			t.Fatal("expected Next to return false after MaxPlans trials")
		}
	})
}

func TestNewSwarmStrategyDeterministicAndReusableFactory(t *testing.T) {
	scenario := func(x *explore.T) {
		a := x.Fault("op:a")
		b := x.Fault("op:b")
		c := x.Fault("op:c")
		if a && b && c {
			x.Fatal("triple fault")
		}
	}
	opt := explore.WithStrategy(explore.NewSwarmStrategy(12345))

	runOnce := func() (int, int, explore.Plan) {
		rep, err := explore.Check(t, scenario, opt, explore.WithMaxFaults(3), explore.WithMaxPlans(64))
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
			t.Fatalf("expected failure, got err=%v", err)
		}
		return rep.Runs, rep.FaultPlans, expErr.Failures[0].Plan
	}

	runs1, fp1, plan1 := runOnce()
	runs2, fp2, plan2 := runOnce()
	if runs1 != runs2 || fp1 != fp2 || !plan1.Equal(plan2) {
		t.Fatalf("non-deterministic reuse: (%d,%d,%s) vs (%d,%d,%s)", runs1, fp1, plan1, runs2, fp2, plan2)
	}
}

func TestNewSwarmStrategyFindsAndShrinksThreeFaultQuorumWithNoise(t *testing.T) {
	want := explore.MustPlan(
		explore.Step{Site: "quorum:a", At: 1, Action: "fault"},
		explore.Step{Site: "quorum:b", At: 1, Action: "fault"},
		explore.Step{Site: "quorum:c", At: 1, Action: "fault"},
	)
	scenario := func(x *explore.T) {
		for _, noise := range []string{"noise:1", "noise:2", "noise:3", "noise:4", "noise:5", "noise:6"} {
			_ = x.Fault(noise)
		}
		var failed atomic.Int32
		var wg sync.WaitGroup
		for _, site := range []string{"quorum:a", "quorum:b", "quorum:c"} {
			wg.Go(func() {
				if x.Fault(site) {
					failed.Add(1)
				}
			})
		}
		wg.Wait()
		if failed.Load() == 3 {
			x.Fatal("quorum lost")
		}
	}

	_, err := explore.Check(t, scenario,
		explore.WithStrategy(explore.NewSwarmStrategy(42)),
		explore.WithMaxFaults(3),
		explore.WithMaxPlans(2048),
		explore.WithShrink(),
	)
	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
		t.Fatalf("expected failure, got err=%v", err)
	}
	f := expErr.Failures[0]
	if !f.Plan.Equal(want) {
		t.Fatalf("got plan %s, want %s", f.Plan, want)
	}
	if f.ShrinkTruncated {
		t.Fatalf("expected ShrinkTruncated=false, got true (ShrinkRuns=%d)", f.ShrinkRuns)
	}
}

func TestNewSwarmStrategyMaxFaultsMaxInt(t *testing.T) {
	rep, err := explore.Check(t, func(x *explore.T) {
		_ = x.Fault("op:a")
		_ = x.Fault("op:b")
	},
		explore.WithStrategy(explore.NewSwarmStrategy(9)),
		explore.WithMaxFaults(math.MaxInt),
		explore.WithMaxPlans(8),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rep.Runs != 9 {
		t.Fatalf("got Runs=%d, want 9", rep.Runs)
	}
}

func TestNewSwarmStrategyBeginOpCoversBothBoundaries(t *testing.T) {
	var sawBefore, sawAfter atomic.Bool
	_, err := explore.Check(t, func(x *explore.T) {
		sc := x.BeginOp("op:commit")
		if sc.FailBefore() {
			sawBefore.Store(true)
			return
		}
		if sc.FailAfter() {
			sawAfter.Store(true)
		}
	},
		explore.WithStrategy(explore.NewSwarmStrategy(11)),
		explore.WithMaxFaults(2),
		explore.WithMaxPlans(32),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sawBefore.Load() || !sawAfter.Load() {
		t.Fatalf("expected both OpFailBefore and OpFailAfter, got before=%v after=%v", sawBefore.Load(), sawAfter.Load())
	}
}

func TestNewSwarmStrategyDeepSequentialWrites(t *testing.T) {
	var hitAt6 atomic.Bool
	_, err := explore.Check(t, func(x *explore.T) {
		for i := 1; i <= 7; i++ {
			if x.Fault("op:write") && i == 6 {
				hitAt6.Store(true)
				x.Fatal("write 6 failed")
			}
		}
	},
		explore.WithStrategy(explore.NewSwarmStrategy(42)),
		explore.WithMaxFaults(1),
		explore.WithMaxPerSite(7),
		explore.WithMaxPlans(64),
	)
	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
		t.Fatalf("expected failure at write 6, got err=%v", err)
	}
	if !hitAt6.Load() {
		t.Fatal("expected write 6 to fault")
	}
	want := explore.MustPlan(explore.Step{Site: "op:write", At: 6, Action: "fault"})
	if !expErr.Failures[0].Plan.Equal(want) {
		t.Fatalf("got plan %s, want %s", expErr.Failures[0].Plan, want)
	}
}

func TestNewSwarmStrategyMultiStageDownstreamFault(t *testing.T) {
	want := explore.MustPlan(
		explore.Step{Site: "stage:1", At: 1, Action: "fault"},
		explore.Step{Site: "stage:2", At: 1, Action: "fault"},
	)
	_, err := explore.Check(t, func(x *explore.T) {
		if x.Fault("stage:1") {
			if x.Fault("stage:2") {
				x.Fatal("two-stage failure")
			}
		}
	},
		explore.WithStrategy(explore.NewSwarmStrategy(5)),
		explore.WithMaxFaults(2),
		explore.WithMaxPlans(64),
	)
	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
		t.Fatalf("expected two-stage failure, got err=%v", err)
	}
	if !expErr.Failures[0].Plan.Equal(want) {
		t.Fatalf("got plan %s, want %s", expErr.Failures[0].Plan, want)
	}
}

func TestNewSwarmStrategyGuidanceWatermarksAndGoals(t *testing.T) {
	t.Run("maximize watermark drops hitchhiker", func(t *testing.T) {
		want := explore.MustPlan(
			explore.Step{Site: "chain:1", At: 1, Action: "fault"},
			explore.Step{Site: "chain:2", At: 1, Action: "fault"},
			explore.Step{Site: "chain:3", At: 1, Action: "fault"},
			explore.Step{Site: "chain:4", At: 1, Action: "fault"},
		)
		_, err := explore.Check(t, func(x *explore.T) {
			_ = x.Fault("hitch:1")
			_ = x.Fault("hitch:2")
			_ = x.Fault("hitch:3")
			_ = x.Fault("hitch:4")
			progress := 0
			for _, site := range []string{"chain:1", "chain:2", "chain:3", "chain:4"} {
				if !x.Fault(site) {
					break
				}
				progress++
			}
			x.Maximize("progress", int64(progress))
			if progress == 4 {
				x.Fatal("chain broken")
			}
		},
			explore.WithStrategy(explore.NewSwarmStrategy(42)),
			explore.WithMaxFaults(8),
			explore.WithMaxPlans(128),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
			t.Fatalf("expected failure, got err=%v", err)
		}
		if !expErr.Failures[0].Plan.Equal(want) {
			t.Fatalf("got plan %s, want %s", expErr.Failures[0].Plan, want)
		}
		if expErr.Failures[0].ShrinkTruncated {
			t.Fatalf("expected ShrinkTruncated=false")
		}
	})

	t.Run("minimize watermark", func(t *testing.T) {
		want := explore.MustPlan(
			explore.Step{Site: "chain:1", At: 1, Action: "fault"},
			explore.Step{Site: "chain:2", At: 1, Action: "fault"},
			explore.Step{Site: "chain:3", At: 1, Action: "fault"},
			explore.Step{Site: "chain:4", At: 1, Action: "fault"},
		)
		_, err := explore.Check(t, func(x *explore.T) {
			_ = x.Fault("hitch:1")
			_ = x.Fault("hitch:2")
			_ = x.Fault("hitch:3")
			_ = x.Fault("hitch:4")
			remaining := 4
			for _, site := range []string{"chain:1", "chain:2", "chain:3", "chain:4"} {
				if !x.Fault(site) {
					break
				}
				remaining--
			}
			x.Minimize("remaining", int64(remaining))
			if remaining == 0 {
				x.Fatal("all gone")
			}
		},
			explore.WithStrategy(explore.NewSwarmStrategy(42)),
			explore.WithMaxFaults(8),
			explore.WithMaxPlans(128),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
			t.Fatalf("expected failure, got err=%v", err)
		}
		if !expErr.Failures[0].Plan.Equal(want) {
			t.Fatalf("got plan %s, want %s", expErr.Failures[0].Plan, want)
		}
	})

	t.Run("reached goals", func(t *testing.T) {
		want := explore.MustPlan(
			explore.Step{Site: "g:1", At: 1, Action: "fault"},
			explore.Step{Site: "g:2", At: 1, Action: "fault"},
			explore.Step{Site: "g:3", At: 1, Action: "fault"},
		)
		_, err := explore.Check(t, func(x *explore.T) {
			g1 := x.Goal("step1")
			g2 := x.Goal("step2")
			_ = x.Fault("noise:a")
			_ = x.Fault("noise:b")
			_ = x.Fault("noise:c")
			if x.Fault("g:1") {
				g1.Reach()
				if x.Fault("g:2") {
					g2.Reach()
					if x.Fault("g:3") {
						x.Fatal("goal bug")
					}
				}
			}
		},
			explore.WithStrategy(explore.NewSwarmStrategy(42)),
			explore.WithMaxFaults(6),
			explore.WithMaxPlans(128),
			explore.WithShrink(),
		)
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) == 0 {
			t.Fatalf("expected failure, got err=%v", err)
		}
		if !expErr.Failures[0].Plan.Equal(want) {
			t.Fatalf("got plan %s, want %s", expErr.Failures[0].Plan, want)
		}
	})
}
