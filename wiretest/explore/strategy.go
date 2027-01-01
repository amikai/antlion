package explore

import (
	"maps"
	"slices"
	"testing"
)

// Attempt selects how the next iteration makes fault decisions.
// When Chooser is non-nil, the iteration runs dynamically and reconstructs Plan
// from committed injections. Otherwise it executes static Plan.
type Attempt struct {
	Plan    Plan
	Chooser Chooser
}

// Outcome summarizes one completed iteration for a [Strategy].
type Outcome struct {
	RunIndex         int
	Plan             Plan
	Skipped          bool
	Failed           bool
	Failures         []Failure
	UnrecoveredStall bool
	AllTargetsFired  bool // static Plan mode: all scheduled steps fired; Chooser mode: true
	FaultPoints      uint64
	PerSiteCapped    bool
	Observed         []ObservedPoint
	Trace            []PointEvent
	ReachedGoals     []string // Sometimes/Goal names hit on a passing, non-skipped run
}

// Strategy drives multi-iteration exploration in [Run] and [Check].
type Strategy interface {
	Next() (Attempt, bool)
	Observe(Outcome)
}

// WithStrategy replaces the default breadth-first strategy in [Run] and
// [Check]. It panics if s is nil or combined with [WithChooser].
func WithStrategy(s Strategy) Option {
	if s == nil {
		panic("explore: nil Strategy")
	}
	return Option{apply: func(cfg *config) {
		if cfg.exploreMode == exploreChooser {
			panic("explore: WithChooser and WithStrategy are mutually exclusive")
		}
		cfg.exploreMode = exploreStrategy
		cfg.strategy = s
	}}
}

// WithShrink runs delta-debugging plan minimization after a failing iteration
// whose executed [Plan] has more than one step, replacing the reported failure
// with the smallest reproducing [Plan] of the same [FailureKind].
func WithShrink() Option {
	return Option{apply: func(cfg *config) {
		cfg.shrink = true
	}}
}

// NewBFSStrategy returns the default shortest-first breadth-first strategy
// bounded to maxFaults faults per plan. It panics if maxFaults < 0.
func NewBFSStrategy(maxFaults int) Strategy {
	if maxFaults < 0 {
		panic("explore: negative maxFaults")
	}
	return &bfsStrategy{pl: newPlanner(maxFaults)}
}

type bfsStrategy struct {
	pl *planner
}

func (s *bfsStrategy) Next() (Attempt, bool) {
	plan, ok := s.pl.next()
	if !ok {
		return Attempt{}, false
	}
	return Attempt{Plan: plan}, true
}

func (s *bfsStrategy) Observe(out Outcome) {
	if out.Skipped || out.Failed || !out.AllTargetsFired {
		return
	}
	k := out.Plan.Len()
	if k >= s.pl.maxFaults {
		return
	}
	var discovered []Step
	var preFirst []Step
	var preFirstSeen map[Step]bool
	injectedCount := 0
	for _, pt := range out.Observed {
		if pt.Action != "" {
			injectedCount++
			continue
		}
		if injectedCount == 0 && k == 1 && s.pl.maxFaults >= 2 {
			if preFirstSeen == nil {
				preFirstSeen = make(map[Step]bool)
			}
			for _, act := range pt.Actions {
				step := Step{Site: pt.Site, At: pt.At, Action: act}
				if !preFirstSeen[step] {
					preFirstSeen[step] = true
					preFirst = append(preFirst, step)
				}
			}
		}
		if injectedCount == k {
			for _, act := range pt.Actions {
				discovered = append(discovered, Step{
					Site:   pt.Site,
					At:     pt.At,
					Action: act,
				})
			}
		}
	}
	s.pl.recordCompleted(out.Plan, discovered, preFirst)
}

func (s *bfsStrategy) DiscoveredPlans() int {
	return s.pl.discoveredPlans
}

func reachedGoals(stagedTrue map[string]int) []string {
	if len(stagedTrue) == 0 {
		return nil
	}
	goals := slices.Sorted(maps.Keys(stagedTrue))
	return goals
}

func isShrinkableKind(kind FailureKind) bool {
	switch kind {
	case FailureReplay, FailureSometimes, FailureNoFaults:
		return false
	default:
		return true
	}
}

// shrinkFailure performs ddmin delta-debugging on orig.Plan to produce a
// 1-minimal reproducing plan of the same FailureKind. It returns true as its
// second value if any shrink attempt encountered an unrecovered stall.
func shrinkFailure(
	outerT testing.TB,
	outerName string,
	fn func(x *T),
	cfg *config,
	wd *watchdog,
	hostGuard *hostStateGuard,
	orig Failure,
) (Failure, bool) {
	steps := orig.Plan.Steps()
	if len(steps) <= 1 || !isShrinkableKind(orig.Kind) {
		return orig, false
	}

	shrinkST := newSometimesTable()
	for _, name := range cfg.sometimesNames {
		shrinkST.register(name, orig.File, orig.Line)
	}

	maxRuns := max(64, 4*len(steps)*len(steps))
	runs := 0
	best := orig
	n := 2

	const (
		candReject = iota
		candAccept
		candBudget
		candStall
	)

	tryCandidate := func(candSteps []Step) (Failure, int) {
		if runs >= maxRuns {
			return Failure{}, candBudget
		}
		runs++
		candPlan := Plan{steps: slices.Clone(candSteps)}
		res := executeIteration(outerT, outerName, fn, best.RunIndex, candPlan, nil, false, cfg, shrinkST, wd, hostGuard)
		if res.unrecoveredStall {
			return Failure{}, candStall
		}
		if len(res.failures) > 0 && res.failures[0].Kind == orig.Kind {
			return res.failures[0], candAccept
		}
		return Failure{}, candReject
	}

	type span struct{ start, end int }

	for len(steps) >= 2 && runs < maxRuns {
		if n > len(steps) {
			n = len(steps)
		}
		chunkSize := len(steps) / n
		rem := len(steps) % n
		spans := make([]span, n)
		pos := 0
		for i := range n {
			sz := chunkSize
			if i < rem {
				sz++
			}
			spans[i] = span{start: pos, end: pos + sz}
			pos += sz
		}

		reduced := false

		// Try complements first (removing one chunk).
		for _, sp := range spans {
			cand := make([]Step, 0, len(steps)-(sp.end-sp.start))
			cand = append(cand, steps[:sp.start]...)
			cand = append(cand, steps[sp.end:]...)
			f, status := tryCandidate(cand)
			switch status {
			case candBudget:
				return best, false
			case candStall:
				return best, true
			case candAccept:
				steps = cand
				best = f
				n = max(n-1, 2)
				reduced = true
			}
			if reduced {
				break
			}
		}
		if reduced {
			continue
		}

		// Try subsets (keeping one chunk); for n==2 these duplicate complements.
		if n > 2 {
			for _, sp := range spans {
				cand := slices.Clone(steps[sp.start:sp.end])
				f, status := tryCandidate(cand)
				switch status {
				case candBudget:
					return best, false
				case candStall:
					return best, true
				case candAccept:
					steps = cand
					best = f
					n = 2
					reduced = true
				}
				if reduced {
					break
				}
			}
			if reduced {
				continue
			}
		}

		if n >= len(steps) {
			break
		}
		n = min(n*2, len(steps))
	}

	return best, false
}
