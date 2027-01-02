package explore

import (
	"maps"
	"slices"
	"testing"
)

// Attempt selects how the next iteration makes fault decisions.
// Plan and Chooser are mutually exclusive: set Chooser for a dynamic iteration
// (reconstructing Plan from committed injections), or leave Chooser nil to
// execute static Plan. Returning an Attempt with both a non-empty Plan and a
// non-nil Chooser panics.
type Attempt struct {
	// Plan is the static fault plan executed when Chooser is nil.
	Plan Plan
	// Chooser dynamically chooses fault actions when non-nil (Plan must be empty).
	Chooser Chooser
}

// Outcome summarizes one completed iteration for a [Strategy].
type Outcome struct {
	// RunIndex is the 0-based iteration index.
	RunIndex int
	// Plan is the executed static Plan or the Plan reconstructed from dynamic injections.
	Plan Plan
	// Skipped reports whether the iteration was skipped via T.Skip, T.Skipf, or T.SkipNow.
	Skipped bool
	// Failed reports whether the iteration recorded one or more failures.
	Failed bool
	// Failures lists every failure recorded during the iteration.
	Failures []Failure
	// UnrecoveredStall reports whether a stalled iteration failed to exit within the grace window.
	UnrecoveredStall bool
	// AllTargetsFired reports whether every scheduled step fired in static Plan mode (always true in Chooser mode).
	AllTargetsFired bool
	// FaultPoints is the total number of fault decision points visited in the iteration.
	FaultPoints uint64
	// PerSiteCapped reports whether MaxPerSite omitted at least one site occurrence.
	PerSiteCapped bool
	// Observed lists decision points visited within MaxPerSite in evaluation
	// order. Deferred points such as TransferDropSilent are appended at
	// commit time rather than when first chosen.
	Observed []ObservedPoint
	// Trace lists recent pass and injected fault points for the iteration.
	Trace []PointEvent
	// ReachedGoals lists Sometimes or Goal names satisfied on a passing, non-skipped run.
	ReachedGoals []string
	// Watermarks maps each numeric guidance metric observed during the iteration
	// to its per-iteration summary (nil when no watermark was recorded).
	Watermarks map[string]Watermark
}

// Strategy drives multi-iteration exploration in [Run] and [Check].
type Strategy interface {
	Next() (Attempt, bool)
	Observe(Outcome)
}

// SearchConfig supplies exploration bounds to a [Strategy] factory passed to
// [WithStrategy].
type SearchConfig struct {
	// MaxFaults is the maximum number of faults injected per plan.
	MaxFaults int
	// MaxPerSite is the maximum discovered occurrences per site key (0 removes the limit).
	MaxPerSite uint64
	// MaxPlans is the maximum number of non-baseline plans executed (0 means unbounded).
	MaxPlans int
}

// WithStrategy replaces the default breadth-first strategy in [Run] and
// [Check]. The factory receives the resolved [SearchConfig] once per call and
// must return a non-nil [Strategy]. It panics if newStrategy is nil, returns
// nil, or is combined with [WithChooser].
func WithStrategy(newStrategy func(SearchConfig) Strategy) Option {
	if newStrategy == nil {
		panic("explore: nil Strategy factory")
	}
	return Option{apply: func(cfg *config) {
		if cfg.exploreMode == exploreChooser {
			panic("explore: WithChooser and WithStrategy are mutually exclusive")
		}
		cfg.exploreMode = exploreStrategy
		cfg.newStrategy = newStrategy
	}}
}

// WithShrink runs delta-debugging plan minimization after a failing iteration
// whose executed [Plan] has more than one step, replacing the reported failure
// with the smallest reproducing [Plan]. By default it accepts a candidate
// failure only when it matches the original failure's (Kind, File, Line), or
// Kind alone when caller location is unavailable (for example,
// [FailureDeadlock] or [FailureStall]). Passing WithShrink resets any earlier
// [WithShrinkMatch] predicate (last option wins). Shrinking is ignored in
// single-plan replay mode, and shrink candidate runs are excluded from
// Report.Runs.
func WithShrink() Option {
	return Option{apply: func(cfg *config) {
		cfg.shrink = true
		cfg.shrinkMatch = nil
	}}
}

// WithShrinkMatch enables delta-debugging plan minimization like [WithShrink],
// accepting a candidate failure only when match(orig, cand) returns true for
// the original failure and the candidate's first failure. Shrinking is ignored
// in single-plan replay mode, and shrink candidate runs are excluded from
// Report.Runs. It panics if match is nil.
func WithShrinkMatch(match func(orig, cand Failure) bool) Option {
	if match == nil {
		panic("explore: nil shrink matcher")
	}
	return Option{apply: func(cfg *config) {
		cfg.shrink = true
		cfg.shrinkMatch = match
	}}
}

// NewBFSStrategy returns the default shortest-first breadth-first strategy
// bounded to cfg.MaxFaults faults per plan. It panics if cfg.MaxFaults < 0.
func NewBFSStrategy(cfg SearchConfig) Strategy {
	if cfg.MaxFaults < 0 {
		panic("explore: negative MaxFaults")
	}
	return &bfsStrategy{pl: newPlanner(cfg.MaxFaults)}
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

func defaultShrinkMatch(orig, cand Failure) bool {
	if cand.Kind != orig.Kind {
		return false
	}
	origHasLoc := orig.File != "" && orig.Line > 0
	candHasLoc := cand.File != "" && cand.Line > 0
	if origHasLoc != candHasLoc {
		return false
	}
	if origHasLoc {
		return cand.File == orig.File && cand.Line == orig.Line
	}
	return true
}

// shrinkFailure performs ddmin delta-debugging on origFailures[0].Plan to
// produce a 1-minimal reproducing failure set matching cfg.shrinkMatch (or
// defaultShrinkMatch). It returns true as its second value if any shrink
// attempt encountered an unrecovered stall.
func shrinkFailure(
	outerT testing.TB,
	outerName string,
	fn func(x *T),
	cfg *config,
	wd *watchdog,
	wmDirs *watermarkDirs,
	hostGuard *hostStateGuard,
	origFailures []Failure,
) ([]Failure, bool) {
	orig := origFailures[0]
	steps := orig.Plan.Steps()
	if len(steps) <= 1 || !isShrinkableKind(orig.Kind) {
		return origFailures, false
	}

	shrinkST := newSometimesTable()

	maxRuns := max(64, 4*len(steps)*len(steps))
	runs := 0
	best := origFailures
	n := 2

	finish := func(out []Failure, stalled bool, minimal bool) ([]Failure, bool) {
		out = slices.Clone(out)
		for i := range out {
			out[i].ShrinkRuns = runs
			out[i].ShrinkTruncated = !minimal
		}
		return out, stalled
	}

	const (
		candReject = iota
		candAccept
		candBudget
		candStall
	)

	match := cfg.shrinkMatch
	if match == nil {
		match = defaultShrinkMatch
	}

	tryCandidate := func(candSteps []Step) ([]Failure, int) {
		if runs >= maxRuns {
			return nil, candBudget
		}
		runs++
		candPlan := Plan{steps: slices.Clone(candSteps)}
		res := executeIteration(outerT, outerName, fn, best[0].RunIndex, candPlan, nil, false, cfg, shrinkST, wd, wmDirs, hostGuard)
		if res.unrecoveredStall {
			return nil, candStall
		}
		if len(res.failures) > 0 && match(orig, res.failures[0]) {
			return res.failures, candAccept
		}
		return nil, candReject
	}

	// Check the 0-fault baseline first so bugs that need no faults shrink to "none".
	switch f, status := tryCandidate(nil); status {
	case candAccept:
		return finish(f, false, true)
	case candStall:
		return finish(best, true, false)
	case candBudget:
		return finish(best, false, false)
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
				return finish(best, false, false)
			case candStall:
				return finish(best, true, false)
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
					return finish(best, false, n == len(steps))
				case candStall:
					return finish(best, true, false)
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
			return finish(best, false, true)
		}
		n = min(n*2, len(steps))
	}

	return finish(best, false, len(steps) == 1)
}
