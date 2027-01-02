package explore

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// FailureKind classifies why an exploration or replay failed.
type FailureKind uint8

const (
	// FailureAssertion reports a failure recorded via T.Error, T.Fatal, or T.FailNow.
	FailureAssertion FailureKind = iota + 1
	// FailurePanic reports an unrecovered panic inside the scenario callback.
	FailurePanic
	// FailureDeadlock reports a native testing/synctest durable-deadlock panic.
	FailureDeadlock
	// FailureStall reports a wall-clock stall detected outside the synctest bubble.
	FailureStall
	// FailureSometimes reports registered Sometimes or Goal checks that were never satisfied.
	FailureSometimes
	// FailureNoFaults reports that zero fault points were reached while MaxFaults > 0.
	FailureNoFaults
	// FailureReplay reports invalid replay syntax, an unknown action, or an unfired replay step.
	FailureReplay
)

// String returns a human-readable label for k.
func (k FailureKind) String() string {
	switch k {
	case FailureAssertion:
		return "assertion"
	case FailurePanic:
		return "panic"
	case FailureDeadlock:
		return "deadlock"
	case FailureStall:
		return "stall"
	case FailureSometimes:
		return "sometimes"
	case FailureNoFaults:
		return "no-faults"
	case FailureReplay:
		return "replay"
	default:
		return fmt.Sprintf("FailureKind(%d)", uint8(k))
	}
}

// PointEvent records one fault decision point encountered during an iteration.
type PointEvent struct {
	// Seq is the 1-based decision-point sequence number within the iteration.
	Seq int
	// Elapsed is the time elapsed since the start of the iteration when the site was evaluated.
	Elapsed time.Duration
	// Site is the fault site identifier.
	Site string
	// At is the 1-based occurrence count of Site within the iteration.
	At uint64
	// Action is "pass" on non-faulting evaluations or the injected action token.
	Action string
	// Injected reports whether a fault was injected at this decision point.
	Injected bool
	// File is the caller source file path resolved for this fault site.
	File string
	// Line is the 1-based caller source line number resolved for this fault site.
	Line int
	// Func is the fully qualified caller function name resolved for this fault site.
	Func string
}

// SometimesStat records evaluation and passing-run satisfaction counts for a
// named [T.Sometimes] or [T.Goal] reachability check.
type SometimesStat struct {
	// Name is the registered reachability check identifier.
	Name string
	// File is the source file where the check was first registered or evaluated.
	File string
	// Line is the 1-based source line where the check was first registered or evaluated.
	Line int
	// EvalCount is the total number of evaluations across all runs (including failed runs).
	EvalCount int
	// TrueCount is the number of evaluations that were true in passing, non-skipped runs.
	TrueCount int
}

// Failure describes one failing iteration or post-exploration check.
type Failure struct {
	// Kind classifies the failure reason.
	Kind FailureKind
	// RunIndex is the 0-based iteration index on which the failure occurred.
	RunIndex int
	// Plan is the fault plan executed by the failing iteration.
	Plan Plan
	// Message is the formatted failure description.
	Message string
	// File is the caller source file associated with the failure, when available.
	File string
	// Line is the 1-based caller line number associated with the failure, when available.
	Line int
	// Stack holds captured goroutine stack traces for panics, deadlocks, and stalls.
	Stack string
	// Injected lists the scheduled fault steps that fired during the iteration.
	Injected []PointEvent
	// Trace lists recent pass and injected fault points leading up to the failure.
	Trace []PointEvent
	// Logs contains lines buffered via T.Log, T.Logf, T.Attr, and T.Output during the iteration.
	Logs []string
	// UnreachedSometimes lists unsatisfied Sometimes or Goal obligations for FailureSometimes.
	UnreachedSometimes []SometimesStat
	// UnfiredSteps lists scheduled replay steps that did not fire for FailureReplay.
	UnfiredSteps []Step
	// ShrinkRuns is the number of candidate replays executed by WithShrink or
	// WithShrinkMatch (0 when shrinking did not run).
	ShrinkRuns int
	// ShrinkTruncated reports whether shrinking stopped (due to the replay
	// budget or a candidate stall) before proving 1-minimality.
	ShrinkTruncated bool
}

// Error is the concrete error returned by [Check] when exploration or replay fails.
type Error struct {
	// TestName is the outer testing.TB name (empty in headless mode).
	TestName string
	// Failures lists every recorded iteration or post-exploration failure.
	Failures []Failure
}

// Error formats all failures with caller file:line traces and copy-pasteable replay snippets.
func (e *Error) Error() string {
	var b strings.Builder
	for idx, f := range e.Failures {
		if idx > 0 {
			b.WriteByte('\n')
		}
		formatFailure(&b, e.TestName, f)
	}
	return b.String()
}

func formatFailure(b *strings.Builder, testName string, f Failure) {
	label := testName
	if label == "" {
		label = "headless"
	}
	switch f.Kind {
	case FailureSometimes:
		fmt.Fprintf(b, "explore: %s failed reachability check (%d unreached Sometimes/Goal assertions)\n",
			label, len(f.UnreachedSometimes))
		for _, st := range f.UnreachedSometimes {
			loc := formatShortLoc(st.File, st.Line)
			if loc != "" {
				fmt.Fprintf(b, "  unreached %q registered at %s (evaluated %d times, satisfied in 0 passing runs)\n",
					st.Name, loc, st.EvalCount)
			} else {
				fmt.Fprintf(b, "  unreached %q (evaluated %d times, satisfied in 0 passing runs)\n",
					st.Name, st.EvalCount)
			}
		}
		if f.Message != "" {
			fmt.Fprintf(b, "  note: %s\n", f.Message)
		}
		return

	case FailureNoFaults:
		loc := formatShortLoc(f.File, f.Line)
		if loc != "" {
			fmt.Fprintf(b, "explore: %s reached zero fault points at %s: %s\n", label, loc, f.Message)
		} else {
			fmt.Fprintf(b, "explore: %s reached zero fault points: %s\n", label, f.Message)
		}
		return
	}

	planStr := f.Plan.String()
	fmt.Fprintf(b, "explore: %s failed on run %d [%s] (plan: %s)\n",
		label, f.RunIndex, f.Kind, planStr)

	loc := formatShortLoc(f.File, f.Line)
	if loc != "" {
		fmt.Fprintf(b, "  %s failed at %s: %s\n", f.Kind, loc, f.Message)
	} else if f.Message != "" {
		fmt.Fprintf(b, "  %s: %s\n", f.Kind, f.Message)
	}

	if f.ShrinkRuns > 0 {
		stepWord := "steps"
		if f.Plan.Len() == 1 {
			stepWord = "step"
		}
		runWord := "runs"
		if f.ShrinkRuns == 1 {
			runWord = "run"
		}
		if f.ShrinkTruncated {
			fmt.Fprintf(b, "  shrink: truncated at %d %s after %d %s\n", f.Plan.Len(), stepWord, f.ShrinkRuns, runWord)
		} else {
			fmt.Fprintf(b, "  shrink: minimized to %d %s in %d %s\n", f.Plan.Len(), stepWord, f.ShrinkRuns, runWord)
		}
	}

	if len(f.UnfiredSteps) > 0 {
		var parts []string
		for _, s := range f.UnfiredSteps {
			parts = append(parts, s.String())
		}
		fmt.Fprintf(b, "  unfired replay steps: %s\n", strings.Join(parts, ", "))
	}

	if len(f.Injected) > 0 || f.Plan.Len() > 0 {
		fmt.Fprintf(b, "  injected faults (%d/%d fired):\n", len(f.Injected), f.Plan.Len())
		for i, ev := range f.Injected {
			evLoc := formatShortLoc(ev.File, ev.Line)
			if ev.Func != "" {
				fmt.Fprintf(b, "    [%d] t=+%s %s@%d=%s at %s (%s)\n",
					i+1, ev.Elapsed, ev.Site, ev.At, ev.Action, evLoc, ev.Func)
			} else {
				fmt.Fprintf(b, "    [%d] t=+%s %s@%d=%s at %s\n",
					i+1, ev.Elapsed, ev.Site, ev.At, ev.Action, evLoc)
			}
		}
	}

	if len(f.Trace) > 0 {
		fmt.Fprintf(b, "  recent fault points (%d shown):\n", len(f.Trace))
		faultOrdinal := 0
		for _, ev := range f.Trace {
			evLoc := formatShortLoc(ev.File, ev.Line)
			if ev.Injected {
				faultOrdinal++
				fmt.Fprintf(b, "    %d. t=+%s %s@%d -> %s (%s) [FAULT %d]\n",
					ev.Seq, ev.Elapsed, ev.Site, ev.At, ev.Action, evLoc, faultOrdinal)
			} else {
				fmt.Fprintf(b, "    %d. t=+%s %s@%d -> pass (%s)\n",
					ev.Seq, ev.Elapsed, ev.Site, ev.At, evLoc)
			}
		}
	}

	if len(f.Logs) > 0 {
		b.WriteString("  logs:\n")
		for _, line := range f.Logs {
			fmt.Fprintf(b, "    %s\n", line)
		}
	}

	if f.Stack != "" {
		b.WriteString("  goroutine stacks:\n")
		for line := range strings.SplitSeq(strings.TrimRight(f.Stack, "\n"), "\n") {
			fmt.Fprintf(b, "    %s\n", line)
		}
	}

	if f.Kind != FailureReplay || len(f.UnfiredSteps) > 0 {
		if testName == "" {
			fmt.Fprintf(b, "  replay (CLI):\n    %s=%s go test -v\n",
				ReplayEnvVar, shellQuote(planStr))
		} else {
			fmt.Fprintf(b, "  replay (CLI):\n    %s=%s go test -v -run %s\n",
				ReplayEnvVar, shellQuote(planStr), shellQuote(formatRunPattern(testName)))
		}
		fmt.Fprintf(b, "  replay (Go):\n    explore.Replay(t, %s, fn)\n", formatGoPlanExpr(f.Plan))
	}
}

func formatGoPlanExpr(p Plan) string {
	steps := p.Steps()
	if len(steps) == 0 {
		return "explore.Plan{}"
	}
	var b strings.Builder
	b.WriteString("explore.MustPlan(")
	for i, s := range steps {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "explore.Step{Site: %q, At: %d, Action: %q}", s.Site, s.At, s.Action)
	}
	b.WriteByte(')')
	return b.String()
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func formatRunPattern(testName string) string {
	parts := strings.Split(testName, "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	return strings.Join(parts, "/")
}

func formatShortLoc(file string, line int) string {
	if file == "" || line <= 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", filepath.Base(file), line)
}

// Report summarizes a completed [Run], [Replay], or [Check] execution.
type Report struct {
	// Runs is the total number of iterations executed (including baseline and
	// skipped runs, excluding shrink candidate runs).
	Runs int
	// FaultPlans is the number of non-baseline fault plans executed.
	FaultPlans int
	// DiscoveredPlans is the total number of distinct non-baseline fault plans discovered.
	// Custom [Strategy] implementations may optionally implement DiscoveredPlans() int to populate this field.
	DiscoveredPlans int
	// SkippedRuns is the number of iterations skipped via T.Skip, T.Skipf, or T.SkipNow.
	SkippedRuns int
	// Truncated reports whether WithMaxPlans stopped exploration before all discovered plans ran.
	Truncated bool
	// PerSiteCapped reports whether WithMaxPerSite (or DefaultMaxPerSite) omitted
	// at least one discovered occurrence from fault exploration.
	PerSiteCapped bool
	// Replay reports whether execution ran in single-plan replay mode.
	Replay bool
	// Sometimes maps each registered Sometimes or Goal name to its summary counts.
	Sometimes map[string]SometimesStat
	// Watermarks maps each recorded guidance metric name to its merged summary
	// across non-skipped main runs (excluding shrink candidates).
	Watermarks map[string]Watermark

	skipReason string
}
