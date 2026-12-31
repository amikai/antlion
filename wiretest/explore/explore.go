package explore

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/internal/streamctl"
)

const (
	// ReplayEnvVar selects a single fault plan when set to a non-empty plan
	// string (for example, "op:bulkWrite@1=fail-after,op:bulkWrite@2=fail-before"
	// or "none") unless overridden by [Replay], [WithReplay], or [WithReplayPlan].
	ReplayEnvVar = "WIRETEST_EXPLORE_REPLAY"

	// StallEnvVar overrides the wall-clock stall watchdog timeout using
	// [time.ParseDuration] syntax ("0" or "0s" disables the watchdog) unless
	// overridden by [WithStallTimeout].
	StallEnvVar = "WIRETEST_EXPLORE_STALL"

	// DefaultMaxFaults bounds exploration to 0-, 1-, and 2-fault plans.
	DefaultMaxFaults = 2

	// DefaultMaxPerSite caps discovered fault occurrences per distinct site key
	// within one run so polling and heartbeat loops stay bounded by default.
	DefaultMaxPerSite uint64 = 3

	// DefaultStallTimeout is the real wall-clock duration without progress after
	// which the watchdog aborts a stalled iteration.
	DefaultStallTimeout = 5 * time.Second

	maxRecentPassTrace = 256
)

type replayKind uint8

const (
	replayNone replayKind = iota
	replayRaw
	replayParsed
)

type config struct {
	maxFaults       int
	maxPerSite      uint64
	maxPlans        int
	replayMode      replayKind
	replayRaw       string
	replayPlan      Plan
	stallTimeout    time.Duration
	hasStallTimeout bool
	onStall         []func()
	realTime        bool
	allowNoFaults   bool
	sometimesNames  []string
	assertSometimes bool
	keepGoing       bool
	maxFailures     int
}

func defaultConfig() config {
	return config{
		maxFaults:    DefaultMaxFaults,
		maxPerSite:   DefaultMaxPerSite,
		stallTimeout: DefaultStallTimeout,
	}
}

// Option configures [Run], [Replay], and [Check].
type Option struct {
	apply func(*config)
}

// WithMaxFaults sets the maximum faults injected per plan (default 2; 0 runs
// only the baseline pass). It panics if n < 0.
func WithMaxFaults(n int) Option {
	if n < 0 {
		panic("explore: negative MaxFaults")
	}
	return Option{apply: func(c *config) { c.maxFaults = n }}
}

// WithMaxPerSite caps discovered occurrences per site key in one run (default 3;
// 0 removes the per-site limit).
func WithMaxPerSite(n uint64) Option {
	return Option{apply: func(c *config) { c.maxPerSite = n }}
}

// WithMaxPlans caps the number of non-baseline plans executed (default 0,
// bounded only by MaxFaults and MaxPerSite). It panics if n < 0.
func WithMaxPlans(n int) Option {
	if n < 0 {
		panic("explore: negative MaxPlans")
	}
	return Option{apply: func(c *config) { c.maxPlans = n }}
}

// WithReplay parses plan and runs only that single plan, overriding [ReplayEnvVar].
func WithReplay(plan string) Option {
	return Option{apply: func(c *config) {
		c.replayMode = replayRaw
		c.replayRaw = plan
		c.replayPlan = Plan{}
	}}
}

// WithReplayPlan runs only plan, overriding [ReplayEnvVar].
func WithReplayPlan(plan Plan) Option {
	return Option{apply: func(c *config) {
		c.replayMode = replayParsed
		c.replayPlan = plan
		c.replayRaw = ""
	}}
}

// WithStallTimeout sets the real wall-clock stall timeout per iteration
// (default 5s; <= 0 disables the watchdog), overriding [StallEnvVar].
func WithStallTimeout(d time.Duration) Option {
	return Option{apply: func(c *config) {
		c.stallTimeout = d
		c.hasStallTimeout = true
	}}
}

// WithOnStall registers an external recovery callback invoked outside the
// synctest bubble after the watchdog snapshots a stall diagnostic.
func WithOnStall(fn func()) Option {
	return Option{apply: func(c *config) {
		if fn != nil {
			c.onStall = append(c.onStall, fn)
		}
	}}
}

// WithRealTime runs each iteration on the real clock without [testing/synctest],
// for tests that wrap real OS sockets.
func WithRealTime() Option {
	return Option{apply: func(c *config) { c.realTime = true }}
}

// WithAllowNoFaults allows exploration with MaxFaults > 0 to pass even when the
// baseline run reaches zero fault points.
func WithAllowNoFaults() Option {
	return Option{apply: func(c *config) { c.allowNoFaults = true }}
}

// WithSometimes pre-registers named reachability assertions before Run 0 so
// expectations placed inside unreached branches still fail when never hit.
// It panics if any name is empty.
func WithSometimes(names ...string) Option {
	for _, name := range names {
		if name == "" {
			panic("explore: empty Sometimes name")
		}
	}
	cloned := slices.Clone(names)
	return Option{apply: func(c *config) {
		c.sometimesNames = append(c.sometimesNames, cloned...)
	}}
}

// WithAssertSometimesOnReplay enforces registered [T.Sometimes] and [T.Goal]
// checks during single-plan replay in addition to full exploration.
func WithAssertSometimesOnReplay() Option {
	return Option{apply: func(c *config) { c.assertSometimes = true }}
}

// WithKeepGoing continues exploring after a failing plan until maxFailures
// failing plans are recorded (or all plans when maxFailures <= 0).
func WithKeepGoing(maxFailures int) Option {
	return Option{apply: func(c *config) {
		c.keepGoing = true
		c.maxFailures = maxFailures
	}}
}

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

// TraceEvent records one fault decision point encountered during an iteration.
type TraceEvent struct {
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
	Injected []TraceEvent
	// Trace lists recent pass and injected fault points leading up to the failure.
	Trace []TraceEvent
	// Logs contains lines buffered via T.Log, T.Logf, T.Attr, and T.Output during the iteration.
	Logs []string
	// UnreachedSometimes lists unsatisfied Sometimes or Goal obligations for FailureSometimes.
	UnreachedSometimes []SometimesStat
	// UnfiredSteps lists scheduled replay steps that did not fire for FailureReplay.
	UnfiredSteps []Step
}

// Error is the concrete error returned by [Check] when exploration or replay fails.
type Error struct {
	// TestName is the outer *testing.T name.
	TestName string
	// TotalRuns is the number of iterations executed before Check returned.
	TotalRuns int
	// Failures lists every recorded iteration or post-exploration failure.
	Failures []Failure
}

// Error formats all failures with caller file:line traces and single-line replay commands.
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
	switch f.Kind {
	case FailureSometimes:
		fmt.Fprintf(b, "explore: %s failed reachability check (%d unreached Sometimes/Goal assertions)\n",
			testName, len(f.UnreachedSometimes))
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
			fmt.Fprintf(b, "explore: %s reached zero fault points at %s: %s\n", testName, loc, f.Message)
		} else {
			fmt.Fprintf(b, "explore: %s reached zero fault points: %s\n", testName, f.Message)
		}
		return
	}

	planStr := f.Plan.String()
	fmt.Fprintf(b, "explore: %s failed on run %d [%s] (plan: %s)\n",
		testName, f.RunIndex, f.Kind, planStr)

	loc := formatShortLoc(f.File, f.Line)
	if loc != "" {
		fmt.Fprintf(b, "  %s failed at %s: %s\n", f.Kind, loc, f.Message)
	} else if f.Message != "" {
		fmt.Fprintf(b, "  %s: %s\n", f.Kind, f.Message)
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
		fmt.Fprintf(b, "  replay (CLI):\n    %s=%s go test -v -run %s\n",
			ReplayEnvVar, shellQuote(planStr), shellQuote(formatRunPattern(testName)))
		fmt.Fprintf(b, "  replay (Go):\n    explore.Replay(t, %q, fn)\n", planStr)
	}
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
	// Runs is the total number of iterations executed (including baseline and skipped runs).
	Runs int
	// FaultPlans is the number of non-baseline fault plans executed.
	FaultPlans int
	// DiscoveredPlans is the total number of distinct non-baseline fault plans discovered.
	DiscoveredPlans int
	// SkippedRuns is the number of iterations skipped via T.Skip, T.Skipf, or T.SkipNow.
	SkippedRuns int
	// Truncated reports whether WithMaxPlans stopped exploration before all discovered plans ran.
	Truncated bool
	// Replay reports whether execution ran in single-plan replay mode.
	Replay bool
	// Sometimes maps each registered Sometimes or Goal name to its summary counts.
	Sometimes map[string]SometimesStat
}

// Run systematically runs fn across bounded fault plans (or replays one
// plan when configured via [WithReplay], [WithReplayPlan], or [ReplayEnvVar]).
// On failure, Run calls t.Fatalf with caller file:line traces and a
// single-line replay command.
//
// Run executes the 0-fault baseline, all discovered 1-fault plans, and up to
// [DefaultMaxFaults] (2) faults per plan in breadth-first order, capping
// discovered occurrences per site at [DefaultMaxPerSite] (3). Because plans run
// shortest-first, the first failure reports a minimum-fault counterexample.
//
// Each iteration executes inside an isolated [testing/synctest.Test] bubble by
// default, or on the real clock when [WithRealTime] is passed. Blocking inside
// a [testing/synctest] bubble on a contended [sync.Mutex], an unbubbled
// channel, or a busy loop freezes virtual time without triggering native
// synctest deadlock detection; Run watches wall-clock progress from outside the
// bubble ([WithStallTimeout], [StallEnvVar], [T.Heartbeat], [T.OnStall]) and
// fails stalled iterations with [FailureStall] and bubble goroutine stacks.
func Run(t *testing.T, fn func(x *T), opts ...Option) *Report {
	t.Helper()
	rep, err := Check(t, fn, opts...)
	if err != nil {
		t.Fatalf("\n%v", err)
	}
	if rep.Runs > 0 && rep.SkippedRuns == rep.Runs {
		t.SkipNow()
	}
	return rep
}

// Replay executes fn once against plan (parsed via [ParsePlan]) and fails t if
// fn fails, plan is invalid, or any step in plan goes unfired during a passing
// run. Replay overrides [ReplayEnvVar].
func Replay(t *testing.T, plan string, fn func(x *T), opts ...Option) *Report {
	t.Helper()
	all := make([]Option, 0, len(opts)+1)
	all = append(all, opts...)
	all = append(all, WithReplay(plan))
	rep, err := Check(t, fn, all...)
	if err != nil {
		t.Fatalf("\n%v", err)
	}
	if rep.Runs > 0 && rep.SkippedRuns == rep.Runs {
		t.SkipNow()
	}
	return rep
}

// Check executes the same exploration or replay as [Run] and returns
// (*Report, error) without marking the outer t as failed when an iteration
// fails through [*T], panics, deadlocks, misses a [T.Sometimes] or [T.Goal]
// assertion, reaches zero fault points, leaves a replay step unfired, or trips
// the stall watchdog. On failure the returned error has concrete type [*Error].
func Check(t *testing.T, fn func(x *T), opts ...Option) (*Report, error) {
	if t == nil {
		panic("explore: nil *testing.T")
	}
	if fn == nil {
		panic("explore: nil scenario callback")
	}
	entryFrame := externalCallerFrame(nil, false)

	cfg := defaultConfig()
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}

	st := newSometimesTable()
	for _, name := range cfg.sometimesNames {
		st.register(name, entryFrame.File, entryFrame.Line)
	}

	rep := &Report{
		Sometimes: make(map[string]SometimesStat),
	}

	if !cfg.hasStallTimeout {
		if rawStall := os.Getenv(StallEnvVar); rawStall != "" {
			if rawStall == "0" || rawStall == "0s" {
				cfg.stallTimeout = 0
			} else {
				d, err := time.ParseDuration(rawStall)
				if err != nil {
					fail := Failure{
						Kind:    FailureStall,
						Message: fmt.Sprintf("invalid %s=%q: %v", StallEnvVar, rawStall, err),
						File:    entryFrame.File,
						Line:    entryFrame.Line,
					}
					rep.Sometimes = st.snapshot()
					return rep, &Error{TestName: t.Name(), Failures: []Failure{fail}}
				}
				cfg.stallTimeout = d
			}
		}
	}

	isReplay, targetPlan, replayErr := resolveReplayPlan(&cfg)
	rep.Replay = isReplay
	if replayErr != nil {
		fail := Failure{
			Kind:    FailureReplay,
			Message: replayErr.Error(),
			File:    entryFrame.File,
			Line:    entryFrame.Line,
		}
		rep.Sometimes = st.snapshot()
		return rep, &Error{TestName: t.Name(), Failures: []Failure{fail}}
	}

	var wd *watchdog
	if cfg.stallTimeout > 0 {
		wd = newWatchdog(cfg.stallTimeout, cfg.onStall)
		defer wd.stop()
	}

	hostGuard := &hostStateGuard{outerT: t}
	var failures []Failure

	if isReplay {
		res := executeIteration(t, fn, 0, targetPlan, true, &cfg, st, wd, hostGuard)
		rep.Runs = 1
		if !targetPlan.IsBaseline() {
			rep.FaultPlans = 1
		}
		if res.skipped {
			rep.SkippedRuns = 1
		}
		failures = append(failures, res.failures...)

		if len(failures) == 0 && !res.skipped {
			if len(res.unfired) > 0 {
				failures = append(failures, Failure{
					Kind:         FailureReplay,
					RunIndex:     0,
					Plan:         targetPlan,
					Message:      fmt.Sprintf("%d of %d scheduled replay steps never fired", len(res.unfired), targetPlan.Len()),
					File:         entryFrame.File,
					Line:         entryFrame.Line,
					Injected:     res.injected,
					Trace:        res.trace,
					Logs:         res.logs,
					UnfiredSteps: res.unfired,
				})
			} else {
				st.commit(res.stagedTrue)
			}
		}

		if len(failures) == 0 && cfg.assertSometimes {
			if unreached := st.unreached(); len(unreached) > 0 {
				failures = append(failures, Failure{
					Kind:               FailureSometimes,
					RunIndex:           0,
					Plan:               targetPlan,
					UnreachedSometimes: unreached,
				})
			}
		}

		rep.Sometimes = st.snapshot()
		if len(failures) > 0 {
			return rep, &Error{TestName: t.Name(), TotalRuns: rep.Runs, Failures: failures}
		}
		return rep, nil
	}

	pl := newPlanner(cfg.maxFaults, cfg.maxPerSite, cfg.maxPlans)
	var baselineFaultPoints uint64
	var baselineSkipped bool
	failedPlans := 0

	for {
		plan, ok := pl.next()
		if !ok {
			break
		}
		runIdx := rep.Runs
		res := executeIteration(t, fn, runIdx, plan, false, &cfg, st, wd, hostGuard)
		rep.Runs++
		if !plan.IsBaseline() {
			rep.FaultPlans++
		}
		if plan.IsBaseline() {
			baselineFaultPoints = res.faultPoints
			baselineSkipped = res.skipped
		}

		if res.skipped {
			rep.SkippedRuns++
			continue
		}

		if len(res.failures) > 0 {
			failedPlans++
			failures = append(failures, res.failures...)
			if !cfg.keepGoing || (cfg.maxFailures > 0 && failedPlans >= cfg.maxFailures) {
				break
			}
			continue
		}

		if res.allTargetsFired {
			st.commit(res.stagedTrue)
			pl.recordCompleted(plan, res.discovered, res.preFirst)
		}
	}

	rep.DiscoveredPlans = pl.discoveredPlans
	rep.Truncated = pl.truncated

	if len(failures) == 0 {
		if !baselineSkipped && cfg.maxFaults > 0 && !cfg.allowNoFaults && baselineFaultPoints == 0 && rep.DiscoveredPlans == 0 {
			failures = append(failures, Failure{
				Kind:    FailureNoFaults,
				Message: "baseline run reached 0 fault sites while MaxFaults > 0 (attach explorer hooks or pass WithAllowNoFaults)",
				File:    entryFrame.File,
				Line:    entryFrame.Line,
			})
		} else if unreached := st.unreached(); len(unreached) > 0 {
			var note string
			if rep.Truncated {
				note = fmt.Sprintf("exploration truncated by WithMaxPlans(%d) after %d discovered fault plans",
					cfg.maxPlans, rep.DiscoveredPlans)
			}
			failures = append(failures, Failure{
				Kind:               FailureSometimes,
				Message:            note,
				UnreachedSometimes: unreached,
			})
		}
	}

	rep.Sometimes = st.snapshot()
	if len(failures) > 0 {
		return rep, &Error{TestName: t.Name(), TotalRuns: rep.Runs, Failures: failures}
	}
	return rep, nil
}

func resolveReplayPlan(cfg *config) (bool, Plan, error) {
	switch cfg.replayMode {
	case replayParsed:
		return true, cfg.replayPlan, nil
	case replayRaw:
		p, err := ParsePlan(cfg.replayRaw)
		return true, p, err
	default:
		raw := os.Getenv(ReplayEnvVar)
		if raw == "" {
			return false, Plan{}, nil
		}
		p, err := ParsePlan(raw)
		return true, p, err
	}
}

type sometimesTable struct {
	mu      lock.Mutex
	order   []string
	entries map[string]*SometimesStat
}

func newSometimesTable() *sometimesTable {
	return &sometimesTable{
		entries: make(map[string]*SometimesStat),
	}
}

func (s *sometimesTable) register(name, file string, line int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[name]; !ok {
		s.order = append(s.order, name)
		s.entries[name] = &SometimesStat{
			Name: name,
			File: file,
			Line: line,
		}
	}
}

func (s *sometimesTable) recordEval(name, file string, line int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ent, ok := s.entries[name]
	if !ok {
		s.order = append(s.order, name)
		ent = &SometimesStat{
			Name: name,
			File: file,
			Line: line,
		}
		s.entries[name] = ent
	}
	ent.EvalCount++
}

func (s *sometimesTable) commit(stagedTrue map[string]int) {
	if len(stagedTrue) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, count := range stagedTrue {
		if ent, ok := s.entries[name]; ok {
			ent.TrueCount += count
		}
	}
}

func (s *sometimesTable) unreached() []SometimesStat {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []SometimesStat
	for _, name := range s.order {
		ent := s.entries[name]
		if ent.TrueCount == 0 {
			out = append(out, *ent)
		}
	}
	return out
}

func (s *sometimesTable) snapshot() map[string]SometimesStat {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]SometimesStat, len(s.entries))
	for name, ent := range s.entries {
		out[name] = *ent
	}
	return out
}

type embeddedTB interface {
	testing.TB
}

const parallelGuardProbeEnv = "__WIRETEST_EXPLORE_PARALLEL_GUARD__"

type hostStateGuard struct {
	mu           lock.Mutex
	outerT       *testing.T
	checkedOnce  bool
	artifactBase string
}

func (g *hostStateGuard) ensureParallelAllowedLocked() {
	if g.checkedOnce {
		return
	}
	prev, had := os.LookupEnv(parallelGuardProbeEnv)
	g.outerT.Setenv(parallelGuardProbeEnv, prev)
	if !had {
		_ = os.Unsetenv(parallelGuardProbeEnv)
	}
	g.checkedOnce = true
}

// T is the per-iteration handle passed to [Run], [Replay], and [Check]
// callbacks. T implements [testing.TB] inside the active iteration with an
// isolated [T.Context], [T.Cleanup], [T.TempDir], [T.Setenv], [T.Chdir], and
// buffered logs ([T.Log], [T.Logf], [T.Attr]) emitted only when a run fails.
//
// Attach transport hooks ([T.HookPackets] with [WithPacketServers],
// [T.HookAccept], [T.HookListenerAccept], [T.WrapDialContext] with
// [WithDialStreamOptions], [T.WrapListener], [T.WrapConn]) or operation and
// reply-loss hooks ([T.Op], [T.RunOp], [T.BeginOp], [T.DropReplyConn],
// [T.DropReplyAddr], [T.DropReplyPacket], [T.Fault], [T.Choose]) on T to
// discover and inject faults during the iteration.
type T struct {
	embeddedTB
	outerT    *testing.T
	outerName string
	runIdx    int
	isReplay  bool
	ctx       context.Context
	cancel    context.CancelFunc
	iter      *iterState
	sometimes *sometimesTable
	hostGuard *hostStateGuard
}

var _ testing.TB = (*T)(nil)

// Goal represents a named reachability obligation registered during run setup
// via [T.Goal] and satisfied from any branch or callback via [Goal.Reach] or
// [Goal.ReachIf].
type Goal struct {
	x    *T
	name string
	file string
	line int
}

// Reach marks g satisfied in the current iteration. It is safe for concurrent calls.
func (g *Goal) Reach() {
	g.ReachIf(true)
}

// ReachIf evaluates cond against g, satisfying g when cond is true. It is safe
// for concurrent calls.
func (g *Goal) ReachIf(cond bool) {
	g.x.bumpProgress()
	g.x.sometimes.recordEval(g.name, g.file, g.line)
	if cond {
		g.x.iter.stageSometimesHit(g.name)
	}
}

type envRestore struct {
	key   string
	val   string
	unset bool
}

type iterState struct {
	mu             lock.Mutex
	runIdx         int
	plan           Plan
	maxFaults      int
	maxPerSite     uint64
	isReplay       bool
	targets        map[stepTarget]string
	fired          map[stepTarget]bool
	siteCounts     map[string]uint64
	openBefore     map[string][]*OpScope
	discovered     []Step
	preFirst       []Step
	preFirstSeen   map[Step]bool
	faultPoints    uint64
	seq            int
	recentPass     []TraceEvent
	recentPassHead int
	injected       []TraceEvent
	pendingDrops   []*pendingPoint
	helperPCs      map[uintptr]struct{}
	helperNames    map[string]struct{}
	logs           []string
	cleanups       []func()
	tempDirs       []string
	artifactDir    string
	envRestores    []envRestore
	origWD         string
	hostRetired    bool
	bubbleTag      string
	finished       bool
	onStall        []func()
	stallCbDone    <-chan struct{}
	failures       []Failure
	stagedTrue     map[string]int
	startTime      time.Time
	progressSeq    atomic.Uint64
	stallCh        chan stallNotification
	failed         atomic.Bool
	skipped        atomic.Bool

	netMu            lock.Mutex
	nets             map[*wiretest.Net]*netBinding
	listeners        map[*wiretest.StreamListener]*listenerBinding
	connsByAddr      map[netip.AddrPort][]FaultControl
	connsByRaw       map[string][]FaultControl
	dropPacket       map[netip.AddrPort]int
	connDrops        map[FaultControl]*connDropState
	connHooks        map[*streamctl.Gate]*gateHooks
	closedFaultConns map[FaultControl]bool
}

func newIterState(runIdx int, plan Plan, isReplay bool, cfg *config) *iterState {
	targets := make(map[stepTarget]string, len(plan.steps))
	for _, s := range plan.steps {
		targets[stepTarget{site: s.Site, at: s.At}] = s.Action
	}
	return &iterState{
		runIdx:           runIdx,
		plan:             plan,
		maxFaults:        cfg.maxFaults,
		maxPerSite:       cfg.maxPerSite,
		isReplay:         isReplay,
		targets:          targets,
		fired:            make(map[stepTarget]bool, len(plan.steps)),
		siteCounts:       make(map[string]uint64),
		openBefore:       make(map[string][]*OpScope),
		preFirstSeen:     make(map[Step]bool),
		helperPCs:        make(map[uintptr]struct{}),
		stagedTrue:       make(map[string]int),
		stallCh:          make(chan stallNotification, 1),
		nets:             make(map[*wiretest.Net]*netBinding),
		listeners:        make(map[*wiretest.StreamListener]*listenerBinding),
		connsByAddr:      make(map[netip.AddrPort][]FaultControl),
		connsByRaw:       make(map[string][]FaultControl),
		dropPacket:       make(map[netip.AddrPort]int),
		connDrops:        make(map[FaultControl]*connDropState),
		connHooks:        make(map[*streamctl.Gate]*gateHooks),
		closedFaultConns: make(map[FaultControl]bool),
	}
}

func (s *iterState) setBubbleTag(tag string) {
	if tag == "" {
		return
	}
	s.mu.Lock()
	s.bubbleTag = tag
	s.mu.Unlock()
}

func (s *iterState) currentBubbleTag() string {
	s.mu.Lock()
	tag := s.bubbleTag
	s.mu.Unlock()
	return tag
}

func (s *iterState) markFinished() {
	s.mu.Lock()
	if s.stallCbDone == nil {
		s.finished = true
	}
	s.mu.Unlock()
}

func (s *iterState) stageSometimesHit(name string) {
	s.mu.Lock()
	s.stagedTrue[name]++
	s.mu.Unlock()
}

func (s *iterState) recordStall(runIdx int, plan Plan, msg, formattedStacks string, cbDone <-chan struct{}) (Failure, []func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished || s.stallCbDone != nil {
		return Failure{}, nil, false
	}
	s.resolvePendingDropsLocked()
	s.failed.Store(true)
	s.stallCbDone = cbDone
	fail := Failure{
		Kind:     FailureStall,
		RunIndex: runIdx,
		Plan:     plan,
		Message:  msg,
		Stack:    formattedStacks,
		Injected: slices.Clone(s.injected),
		Trace:    s.compactTraceLocked(),
		Logs:     slices.Clone(s.logs),
	}
	s.failures = append([]Failure{fail}, s.failures...)
	return fail, slices.Clone(s.onStall), true
}

func (s *iterState) stallCallbackDone() (<-chan struct{}, Failure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stallCbDone == nil {
		return nil, Failure{}
	}
	var stallFail Failure
	for _, f := range s.failures {
		if f.Kind == FailureStall {
			stallFail = f
			break
		}
	}
	return s.stallCbDone, stallFail
}

func (s *iterState) compactTraceLocked() []TraceEvent {
	nInj := len(s.injected)
	nPass := len(s.recentPass)
	if nInj == 0 && nPass == 0 {
		return nil
	}
	out := make([]TraceEvent, 0, nInj+nPass)
	i, j := 0, 0
	for i < nInj && j < nPass {
		passEv := s.recentPass[(s.recentPassHead+j)%nPass]
		if s.injected[i].Seq < passEv.Seq {
			out = append(out, s.injected[i])
			i++
		} else {
			out = append(out, passEv)
			j++
		}
	}
	if i < nInj {
		out = append(out, s.injected[i:]...)
	}
	for ; j < nPass; j++ {
		out = append(out, s.recentPass[(s.recentPassHead+j)%nPass])
	}
	return out
}

func (s *iterState) recordFailure(kind FailureKind, msg, file string, line int, stack string) {
	s.failed.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolvePendingDropsLocked()
	s.failures = append(s.failures, Failure{
		Kind:     kind,
		RunIndex: s.runIdx,
		Plan:     s.plan,
		Message:  msg,
		File:     file,
		Line:     line,
		Stack:    stack,
		Injected: slices.Clone(s.injected),
		Trace:    s.compactTraceLocked(),
		Logs:     slices.Clone(s.logs),
	})
}

func (s *iterState) ensureFailureRecorded(file string, line int) {
	s.failed.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolvePendingDropsLocked()
	if len(s.failures) == 0 {
		s.failures = append(s.failures, Failure{
			Kind:     FailureAssertion,
			RunIndex: s.runIdx,
			Plan:     s.plan,
			Message:  "test failed via Fail/FailNow",
			File:     file,
			Line:     line,
			Injected: slices.Clone(s.injected),
			Trace:    s.compactTraceLocked(),
			Logs:     slices.Clone(s.logs),
		})
	}
}

func (s *iterState) runCleanups() {
	defer func() {
		s.mu.Lock()
		more := len(s.cleanups) > 0
		s.mu.Unlock()
		if more {
			s.runCleanups()
		}
	}()
	for {
		s.mu.Lock()
		n := len(s.cleanups)
		if n == 0 {
			s.mu.Unlock()
			return
		}
		fn := s.cleanups[n-1]
		s.cleanups = s.cleanups[:n-1]
		s.mu.Unlock()
		fn()
	}
}

func (s *iterState) finishHostState(g *hostStateGuard) {
	if g != nil {
		g.mu.Lock()
	}
	s.mu.Lock()
	s.hostRetired = true
	dirs := slices.Clone(s.tempDirs)
	s.tempDirs = nil
	envs := slices.Clone(s.envRestores)
	s.envRestores = nil
	origWD := s.origWD
	s.origWD = ""
	s.mu.Unlock()

	if origWD != "" {
		_ = os.Chdir(origWD)
	}
	for i := len(envs) - 1; i >= 0; i-- {
		e := envs[i]
		if e.unset {
			_ = os.Unsetenv(e.key)
		} else {
			_ = os.Setenv(e.key, e.val)
		}
	}
	if g != nil {
		g.mu.Unlock()
	}
	for _, d := range dirs {
		_ = os.RemoveAll(d)
	}
}

type iterResult struct {
	failures        []Failure
	skipped         bool
	discovered      []Step
	preFirst        []Step
	stagedTrue      map[string]int
	faultPoints     uint64
	allTargetsFired bool
	unfired         []Step
	injected        []TraceEvent
	trace           []TraceEvent
	logs            []string
}

func executeIteration(
	outerT *testing.T,
	fn func(x *T),
	runIdx int,
	plan Plan,
	isReplay bool,
	cfg *config,
	st *sometimesTable,
	wd *watchdog,
	hostGuard *hostStateGuard,
) iterResult {
	iter := newIterState(runIdx, plan, isReplay, cfg)
	defer iter.finishHostState(hostGuard)

	if wd != nil {
		wd.arm(runIdx, plan, iter)
		defer wd.disarm()
	}

	doneCh := make(chan struct{})
	var runnerPanic any
	var runnerStack string
	var deadlockStacks string

	runBody := func(tb testing.TB, parentCtx context.Context) {
		iter.mu.Lock()
		iter.startTime = time.Now()
		iter.mu.Unlock()

		if !cfg.realTime {
			iter.setBubbleTag(currentBubbleTag())
		}

		ctx, cancel := context.WithCancel(parentCtx)
		x := &T{
			embeddedTB: tb,
			outerT:     outerT,
			outerName:  outerT.Name(),
			runIdx:     runIdx,
			isReplay:   isReplay,
			ctx:        ctx,
			cancel:     cancel,
			iter:       iter,
			sometimes:  st,
			hostGuard:  hostGuard,
		}
		x.bumpProgress()

		bodyDone := make(chan struct{})
		go func() {
			defer close(bodyDone)
			defer func() {
				if r := recover(); r != nil {
					frame := x.caller(false)
					iter.recordFailure(
						FailurePanic,
						fmt.Sprintf("panic: %v", r),
						frame.File,
						frame.Line,
						string(debug.Stack()),
					)
				}
			}()
			defer iter.runCleanups()
			defer cancel()
			runScenario(fn, x)
		}()
		<-bodyDone
		x.bumpProgress()
	}

	go func() {
		defer close(doneCh)
		defer func() {
			if r := recover(); r != nil {
				runnerPanic = r
				msg := fmt.Sprint(r)
				if strings.HasPrefix(msg, "deadlock: ") {
					deadlockStacks = formatStallStacks(captureAllStacks(), iter.currentBubbleTag())
				} else {
					runnerStack = string(debug.Stack())
				}
			}
		}()
		if cfg.realTime {
			runBody(outerT, outerT.Context())
		} else {
			synctest.Test(outerT, func(bt *testing.T) {
				runBody(bt, bt.Context())
			})
		}
	}()

	if wd == nil {
		<-doneCh
		iter.markFinished()
	} else {
		var notifiedCbDone <-chan struct{}
		var notifiedFail Failure
		doneClosed := false

		select {
		case <-doneCh:
			doneClosed = true
			iter.markFinished()
		case ev := <-iter.stallCh:
			notifiedCbDone = ev.cbDone
			notifiedFail = ev.fail
		}

		cbDone, stallFail := iter.stallCallbackDone()
		if cbDone == nil && notifiedCbDone != nil {
			cbDone = notifiedCbDone
			stallFail = notifiedFail
		}
		if cbDone != nil {
			grace := min(max(cfg.stallTimeout, 100*time.Millisecond), 250*time.Millisecond)
			graceTimer := time.NewTimer(grace)
			graceExpired := false
			select {
			case <-cbDone:
			case <-graceTimer.C:
				graceExpired = true
			}
			if !doneClosed && !graceExpired {
				select {
				case <-doneCh:
					doneClosed = true
				case <-graceTimer.C:
				}
			} else if !doneClosed {
				select {
				case <-doneCh:
					doneClosed = true
				default:
				}
			}
			graceTimer.Stop()
			if !doneClosed {
				return iterResult{
					failures: []Failure{stallFail},
					injected: stallFail.Injected,
					trace:    stallFail.Trace,
					logs:     stallFail.Logs,
				}
			}
		}
	}

	if runnerPanic != nil {
		msg := fmt.Sprint(runnerPanic)
		kind := FailurePanic
		stack := runnerStack
		if strings.HasPrefix(msg, "deadlock: ") {
			kind = FailureDeadlock
			stack = deadlockStacks
		}
		iter.recordFailure(kind, msg, "", 0, stack)
	}

	return collectIterResult(iter)
}

func runScenario(fn func(x *T), x *T) {
	fn(x)
}

func collectIterResult(iter *iterState) iterResult {
	iter.mu.Lock()
	defer iter.mu.Unlock()
	iter.resolvePendingDropsLocked()

	var unfired []Step
	for _, s := range iter.plan.steps {
		if !iter.fired[stepTarget{site: s.Site, at: s.At}] {
			unfired = append(unfired, s)
		}
	}

	return iterResult{
		failures:        slices.Clone(iter.failures),
		skipped:         iter.skipped.Load() && !iter.failed.Load(),
		discovered:      slices.Clone(iter.discovered),
		preFirst:        slices.Clone(iter.preFirst),
		stagedTrue:      maps.Clone(iter.stagedTrue),
		faultPoints:     iter.faultPoints,
		allTargetsFired: len(iter.fired) == len(iter.plan.steps),
		unfired:         unfired,
		injected:        slices.Clone(iter.injected),
		trace:           iter.compactTraceLocked(),
		logs:            slices.Clone(iter.logs),
	}
}

func (x *T) bumpProgress() {
	x.iter.progressSeq.Add(1)
}

// Plan returns the fault [Plan] scheduled for the current iteration.
func (x *T) Plan() Plan {
	return x.iter.plan
}

// RunIndex returns the 0-based index of the current iteration.
func (x *T) RunIndex() int {
	return x.runIdx
}

// IsReplay reports whether the current iteration is executing in single-plan
// replay mode.
func (x *T) IsReplay() bool {
	return x.isReplay
}

// InjectedFaults returns the number of scheduled faults fired so far in the
// current iteration.
func (x *T) InjectedFaults() int {
	x.iter.mu.Lock()
	x.iter.resolvePendingDropsLocked()
	n := len(x.iter.fired)
	x.iter.mu.Unlock()
	return n
}

// Heartbeat records progress with the out-of-bubble wall-clock stall watchdog.
func (x *T) Heartbeat() {
	x.bumpProgress()
}

// OnStall registers a per-iteration recovery callback invoked outside the
// synctest bubble if the wall-clock watchdog detects a stall.
func (x *T) OnStall(fn func()) {
	if fn == nil {
		return
	}
	x.iter.mu.Lock()
	x.iter.onStall = append(x.iter.onStall, fn)
	x.iter.mu.Unlock()
}

// Sometimes asserts that cond is true in at least one passing, non-skipped run
// across a full exploration. During single-plan replay, unsatisfied checks stay
// non-fatal unless [WithAssertSometimesOnReplay] is passed. It panics if name
// is empty.
func (x *T) Sometimes(name string, cond bool) {
	if name == "" {
		panic("explore: empty Sometimes name")
	}
	x.bumpProgress()
	frame := x.caller(false)
	x.sometimes.recordEval(name, frame.File, frame.Line)
	if cond {
		x.iter.stageSometimesHit(name)
	}
}

// Goal registers name unconditionally during run setup and returns a [*Goal]
// whose [Goal.Reach] and [Goal.ReachIf] methods may be called from conditional
// branches or concurrent callbacks. During single-plan replay, unsatisfied
// goals stay non-fatal unless [WithAssertSometimesOnReplay] is passed. It
// panics if name is empty.
func (x *T) Goal(name string) *Goal {
	if name == "" {
		panic("explore: empty Goal name")
	}
	x.bumpProgress()
	frame := x.caller(false)
	x.sometimes.register(name, frame.File, frame.Line)
	return &Goal{
		x:    x,
		name: name,
		file: frame.File,
		line: frame.Line,
	}
}

// Fault evaluates a boolean fault point on site ("<site>@<at>=fault").
func (x *T) Fault(site string) bool {
	x.Helper()
	return x.Point(site, "fault") == "fault"
}

// Choose evaluates a multi-action fault point on site, returning "" on the
// healthy pass path or one of actions when faulting.
func (x *T) Choose(site string, actions ...string) string {
	x.Helper()
	return x.Point(site, actions...)
}

// Point increments site's 1-based occurrence counter, discovers candidate fault
// steps when all prefix faults have fired, and returns "" when passing or the
// scheduled action string when faulting. It panics if site is empty or actions
// is empty or invalid.
func (x *T) Point(site string, actions ...string) string {
	if site == "" {
		panic("explore: empty fault site")
	}
	validated := validateCandidateActions(actions)
	x.bumpProgress()
	frame := x.caller(true)

	x.iter.mu.Lock()
	x.iter.resolvePendingDropsLocked()
	at, schedAct, isScheduled := x.iter.allocOccurrenceLocked(site)
	target := stepTarget{site: site, at: at}
	elapsed := time.Since(x.iter.startTime)

	if isScheduled {
		if !slices.Contains(validated, schedAct) {
			x.iter.mu.Unlock()
			x.recordReplayInvalidAction(site, at, schedAct, validated, frame)
			return ""
		}
		x.iter.recordInjectedLocked(target, schedAct, frame, elapsed)
		x.iter.mu.Unlock()
		return schedAct
	}

	x.iter.proposeLocked(target, validated)
	x.iter.recordPassLocked(target, frame, elapsed)
	x.iter.mu.Unlock()
	return ""
}

type pendingPoint struct {
	target   stepTarget
	action   string
	frame    runtime.Frame
	elapsed  time.Duration
	consumed *atomic.Bool
	resolved bool
}

func (s *iterState) registerPendingDrop(p *pendingPoint) {
	if p == nil {
		return
	}
	s.mu.Lock()
	s.pendingDrops = append(s.pendingDrops, p)
	s.mu.Unlock()
}

func (s *iterState) resolvePendingDropsLocked() {
	if len(s.pendingDrops) == 0 {
		return
	}
	kept := s.pendingDrops[:0]
	for _, p := range s.pendingDrops {
		if p.resolved {
			continue
		}
		if p.consumed != nil && p.consumed.Load() {
			p.resolved = true
			s.recordInjectedLocked(p.target, p.action, p.frame, p.elapsed)
			continue
		}
		kept = append(kept, p)
	}
	clear(s.pendingDrops[len(kept):])
	s.pendingDrops = kept
}

func (x *T) prepareTransferPoint(
	site string,
	allNames []string,
	eligibleNames []string,
	shouldDefer func(action string) bool,
) (string, *pendingPoint) {
	x.bumpProgress()
	frame := x.caller(true)

	x.iter.mu.Lock()
	x.iter.resolvePendingDropsLocked()
	at := x.iter.siteCounts[site] + 1
	x.iter.siteCounts[site] = at
	target := stepTarget{site: site, at: at}
	schedAct, isScheduled := x.iter.targets[target]
	if isScheduled || len(eligibleNames) > 0 {
		x.iter.faultPoints++
	}
	elapsed := time.Since(x.iter.startTime)

	if isScheduled {
		if !slices.Contains(allNames, schedAct) {
			x.iter.mu.Unlock()
			x.recordReplayInvalidAction(site, at, schedAct, allNames, frame)
			return "", nil
		}
		if !slices.Contains(eligibleNames, schedAct) {
			x.iter.recordPassLocked(target, frame, elapsed)
			x.iter.mu.Unlock()
			return "", nil
		}
		if shouldDefer != nil && shouldDefer(schedAct) {
			x.iter.mu.Unlock()
			return schedAct, &pendingPoint{
				target:  target,
				action:  schedAct,
				frame:   frame,
				elapsed: elapsed,
			}
		}
		x.iter.recordInjectedLocked(target, schedAct, frame, elapsed)
		x.iter.mu.Unlock()
		return schedAct, nil
	}

	if len(eligibleNames) > 0 {
		x.iter.proposeLocked(target, eligibleNames)
	}
	x.iter.recordPassLocked(target, frame, elapsed)
	x.iter.mu.Unlock()
	return "", nil
}

func (x *T) finishPendingDrop(p *pendingPoint, g *streamctl.Gate, isRead bool, token uint64) {
	g.ClearDropIfToken(isRead, token)
	if p == nil {
		return
	}
	x.iter.mu.Lock()
	if !p.resolved {
		p.resolved = true
		if idx := slices.Index(x.iter.pendingDrops, p); idx >= 0 {
			x.iter.pendingDrops = slices.Delete(x.iter.pendingDrops, idx, idx+1)
		}
		if p.consumed != nil && p.consumed.Load() {
			x.iter.recordInjectedLocked(p.target, p.action, p.frame, p.elapsed)
		} else {
			x.iter.recordPassLocked(p.target, p.frame, p.elapsed)
		}
	}
	x.iter.mu.Unlock()
}

func (s *iterState) allocOccurrenceLocked(site string) (uint64, string, bool) {
	at := s.siteCounts[site] + 1
	s.siteCounts[site] = at
	s.faultPoints++
	sched, hasSched := s.targets[stepTarget{site: site, at: at}]
	return at, sched, hasSched
}

func (s *iterState) recordInjectedLocked(target stepTarget, action string, frame runtime.Frame, elapsed time.Duration) {
	s.fired[target] = true
	s.seq++
	ev := TraceEvent{
		Seq:      s.seq,
		Elapsed:  elapsed,
		Site:     target.site,
		At:       target.at,
		Action:   action,
		Injected: true,
		File:     frame.File,
		Line:     frame.Line,
		Func:     frame.Function,
	}
	s.injected = append(s.injected, ev)
}

func (s *iterState) recordPassLocked(target stepTarget, frame runtime.Frame, elapsed time.Duration) {
	s.seq++
	ev := TraceEvent{
		Seq:      s.seq,
		Elapsed:  elapsed,
		Site:     target.site,
		At:       target.at,
		Action:   "pass",
		Injected: false,
		File:     frame.File,
		Line:     frame.Line,
		Func:     frame.Function,
	}
	if len(s.recentPass) < maxRecentPassTrace {
		s.recentPass = append(s.recentPass, ev)
		return
	}
	s.recentPass[s.recentPassHead] = ev
	s.recentPassHead = (s.recentPassHead + 1) % maxRecentPassTrace
}

func (s *iterState) proposeLocked(target stepTarget, actions []string) {
	if s.maxPerSite > 0 && target.at > s.maxPerSite {
		return
	}
	if len(s.fired) == 0 && len(s.plan.steps) == 1 && s.maxFaults >= 2 {
		for _, act := range actions {
			step := Step{Site: target.site, At: target.at, Action: act}
			if !s.preFirstSeen[step] {
				s.preFirstSeen[step] = true
				s.preFirst = append(s.preFirst, step)
			}
		}
	}
	if len(s.plan.steps) < s.maxFaults && len(s.fired) == len(s.plan.steps) {
		for _, act := range actions {
			s.discovered = append(s.discovered, Step{
				Site:   target.site,
				At:     target.at,
				Action: act,
			})
		}
	}
}

func (x *T) recordReplayInvalidAction(site string, at uint64, got string, valid []string, frame runtime.Frame) {
	msg := fmt.Sprintf("unknown action %q for site %s@%d (valid actions: %s)",
		got, site, at, strings.Join(valid, ", "))
	x.iter.recordFailure(FailureReplay, msg, frame.File, frame.Line, "")
	runtime.Goexit()
}

func validateCandidateActions(actions []string) []string {
	if len(actions) == 0 {
		panic("explore: fault site requires at least one candidate action")
	}
	out := make([]string, 0, len(actions))
	seen := make(map[string]struct{}, len(actions))
	for _, a := range actions {
		if a == "" {
			panic("explore: empty fault action name")
		}
		if a == "pass" {
			panic("explore: fault action name \"pass\" is reserved")
		}
		if _, dup := seen[a]; dup {
			panic(fmt.Sprintf("explore: duplicate fault action %q", a))
		}
		seen[a] = struct{}{}
		out = append(out, a)
	}
	return out
}

// Name returns the current iteration name.
func (x *T) Name() string {
	return fmt.Sprintf("%s/run#%d[%s]", x.outerName, x.runIdx, x.iter.plan.String())
}

// Context returns a per-iteration context canceled immediately before iteration
// cleanups run.
func (x *T) Context() context.Context {
	return x.ctx
}

// Cleanup registers fn to run in LIFO order inside the iteration bubble when
// the iteration completes.
func (x *T) Cleanup(fn func()) {
	if fn == nil {
		panic("explore: nil Cleanup function")
	}
	x.iter.mu.Lock()
	x.iter.cleanups = append(x.iter.cleanups, fn)
	x.iter.mu.Unlock()
}

// Helper marks the calling function as a test helper function when resolving
// caller file:line traces on [*T].
func (x *T) Helper() {
	var pc [1]uintptr
	if runtime.Callers(2, pc[:]) == 0 {
		return
	}
	x.iter.mu.Lock()
	if _, ok := x.iter.helperPCs[pc[0]]; !ok {
		x.iter.helperPCs[pc[0]] = struct{}{}
		x.iter.helperNames = nil
	}
	x.iter.mu.Unlock()
}

// Log formats args like [fmt.Sprintln] into the iteration's buffered log.
func (x *T) Log(args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.appendLog(frame, msg)
}

// Logf formats args like [fmt.Sprintf] into the iteration's buffered log.
func (x *T) Logf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.appendLog(frame, msg)
}

// Attr records a key-value attribute in the iteration's buffered log.
func (x *T) Attr(key, value string) {
	x.bumpProgress()
	frame := x.caller(false)
	x.appendLog(frame, fmt.Sprintf("attr %s=%s", key, value))
}

func (x *T) appendLog(frame runtime.Frame, msg string) {
	loc := formatShortLoc(frame.File, frame.Line)
	line := msg
	if loc != "" {
		line = loc + ": " + msg
	}
	x.iter.mu.Lock()
	x.iter.logs = append(x.iter.logs, line)
	x.iter.mu.Unlock()
}

type iterLogWriter struct {
	iter *iterState
}

func (w iterLogWriter) Write(p []byte) (int, error) {
	text := strings.TrimRight(string(p), "\r\n")
	if text != "" {
		w.iter.mu.Lock()
		for line := range strings.SplitSeq(text, "\n") {
			w.iter.logs = append(w.iter.logs, line)
		}
		w.iter.mu.Unlock()
	}
	return len(p), nil
}

// Output returns an [io.Writer] backed by the iteration's buffered log.
func (x *T) Output() io.Writer {
	return iterLogWriter{iter: x.iter}
}

// Error records a non-fatal assertion failure on the current iteration.
func (x *T) Error(args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
}

// Errorf records a formatted non-fatal assertion failure on the current iteration.
func (x *T) Errorf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
}

// Fail marks the current iteration as failed without stopping execution.
func (x *T) Fail() {
	x.bumpProgress()
	frame := x.caller(false)
	x.iter.ensureFailureRecorded(frame.File, frame.Line)
}

// Failed reports whether the current iteration has failed.
func (x *T) Failed() bool {
	return x.iter.failed.Load()
}

// Fatal records an assertion failure and stops execution of the calling
// goroutine in the current iteration.
func (x *T) Fatal(args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
	runtime.Goexit()
}

// Fatalf records a formatted assertion failure and stops execution of the
// calling goroutine in the current iteration.
func (x *T) Fatalf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
	runtime.Goexit()
}

// FailNow marks the current iteration as failed and stops execution of the
// calling goroutine in the current iteration.
func (x *T) FailNow() {
	x.bumpProgress()
	frame := x.caller(false)
	x.iter.ensureFailureRecorded(frame.File, frame.Line)
	runtime.Goexit()
}

// Skip logs args and skips the current iteration via [T.SkipNow].
func (x *T) Skip(args ...any) {
	x.bumpProgress()
	if len(args) > 0 {
		frame := x.caller(false)
		msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
		x.appendLog(frame, msg)
	}
	x.SkipNow()
}

// Skipf logs a formatted message and skips the current iteration via [T.SkipNow].
func (x *T) Skipf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller(false)
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.appendLog(frame, msg)
	x.SkipNow()
}

// SkipNow marks the current iteration as skipped and stops execution of the
// calling goroutine in the current iteration.
func (x *T) SkipNow() {
	x.bumpProgress()
	x.iter.skipped.Store(true)
	runtime.Goexit()
}

// Skipped reports whether the current iteration was skipped.
func (x *T) Skipped() bool {
	return x.iter.skipped.Load()
}

// TempDir creates a per-iteration temporary directory removed automatically
// after the iteration completes.
func (x *T) TempDir() string {
	x.bumpProgress()
	frame := x.caller(false)

	x.hostGuard.mu.Lock()
	defer x.hostGuard.mu.Unlock()

	x.iter.mu.Lock()
	retired := x.iter.hostRetired
	x.iter.mu.Unlock()
	if retired {
		runtime.Goexit()
	}

	dir, err := os.MkdirTemp("", "wiretest-explore-*")
	if err != nil {
		x.iter.recordFailure(FailureAssertion, fmt.Sprintf("TempDir: %v", err), frame.File, frame.Line, "")
		runtime.Goexit()
	}
	x.iter.mu.Lock()
	x.iter.tempDirs = append(x.iter.tempDirs, dir)
	x.iter.mu.Unlock()
	return dir
}

func testingArtifactsEnabled() bool {
	fl := flag.Lookup("test.artifacts")
	return fl != nil && fl.Value.String() == "true"
}

// ArtifactDir returns a per-iteration directory in which the test can store
// output files. Repeated calls within the same iteration return the same
// directory.
func (x *T) ArtifactDir() string {
	x.bumpProgress()
	frame := x.caller(false)

	x.hostGuard.mu.Lock()
	defer x.hostGuard.mu.Unlock()

	x.iter.mu.Lock()
	cached := x.iter.artifactDir
	retired := x.iter.hostRetired
	x.iter.mu.Unlock()
	if retired {
		runtime.Goexit()
	}
	if cached != "" {
		return cached
	}

	base := x.hostGuard.artifactBase
	if base == "" {
		if testingArtifactsEnabled() {
			var outerBase string
			returned := false
			func() {
				defer func() {
					if r := recover(); r != nil {
						panic(r)
					}
					if !returned {
						x.iter.recordFailure(
							FailureAssertion,
							"ArtifactDir: outer *testing.T failed to create artifact directory",
							frame.File,
							frame.Line,
							"",
						)
					}
				}()
				outerBase = x.outerT.ArtifactDir()
				returned = true
			}()

			checkBase, err := os.MkdirTemp(outerBase, "explore-*")
			if err != nil {
				x.iter.recordFailure(FailureAssertion, fmt.Sprintf("ArtifactDir: %v", err), frame.File, frame.Line, "")
				runtime.Goexit()
			}
			x.hostGuard.artifactBase = checkBase
			base = checkBase
		} else {
			checkBase, err := os.MkdirTemp(os.Getenv("GOTMPDIR"), "wiretest-explore-artifact-*")
			if err != nil {
				x.iter.recordFailure(FailureAssertion, fmt.Sprintf("ArtifactDir: %v", err), frame.File, frame.Line, "")
				runtime.Goexit()
			}
			x.outerT.Cleanup(func() { _ = os.RemoveAll(checkBase) })
			x.hostGuard.artifactBase = checkBase
			base = checkBase
		}
	}

	sub := filepath.Join(base, fmt.Sprintf("run-%d", x.runIdx))
	if err := os.MkdirAll(sub, 0o755); err != nil {
		x.iter.recordFailure(FailureAssertion, fmt.Sprintf("ArtifactDir: %v", err), frame.File, frame.Line, "")
		runtime.Goexit()
	}
	x.iter.mu.Lock()
	x.iter.artifactDir = sub
	x.iter.mu.Unlock()
	return sub
}

// Setenv sets an environment variable for the remainder of the current
// iteration and restores its previous value when the iteration finishes.
func (x *T) Setenv(key, value string) {
	unlocked := false
	x.hostGuard.mu.Lock()
	defer func() {
		if !unlocked {
			x.hostGuard.mu.Unlock()
		}
	}()

	x.iter.mu.Lock()
	retired := x.iter.hostRetired
	x.iter.mu.Unlock()
	if retired {
		return
	}

	x.hostGuard.ensureParallelAllowedLocked()
	prev, had := os.LookupEnv(key)
	if err := os.Setenv(key, value); err != nil {
		unlocked = true
		x.hostGuard.mu.Unlock()
		x.Fatalf("Setenv(%q): %v", key, err)
	}
	x.iter.mu.Lock()
	x.iter.envRestores = append(x.iter.envRestores, envRestore{
		key:   key,
		val:   prev,
		unset: !had,
	})
	x.iter.mu.Unlock()
}

// Chdir changes the working directory for the remainder of the current
// iteration and restores the original directory when the iteration finishes.
func (x *T) Chdir(dir string) {
	unlocked := false
	x.hostGuard.mu.Lock()
	defer func() {
		if !unlocked {
			x.hostGuard.mu.Unlock()
		}
	}()

	x.iter.mu.Lock()
	retired := x.iter.hostRetired
	x.iter.mu.Unlock()
	if retired {
		return
	}

	x.hostGuard.ensureParallelAllowedLocked()
	oldWD, wdErr := os.Getwd()
	if wdErr != nil {
		unlocked = true
		x.hostGuard.mu.Unlock()
		x.Fatalf("Chdir: %v", wdErr)
	}
	if err := os.Chdir(dir); err != nil {
		unlocked = true
		x.hostGuard.mu.Unlock()
		x.Fatalf("Chdir(%q): %v", dir, err)
	}

	newWD := dir
	if !filepath.IsAbs(newWD) {
		if resolved, err := os.Getwd(); err == nil {
			newWD = resolved
		}
	}
	prevPWD, hadPWD := os.LookupEnv("PWD")
	setPWD := hadPWD || (runtime.GOOS != "windows" && runtime.GOOS != "plan9")
	if setPWD {
		_ = os.Setenv("PWD", newWD)
	}

	x.iter.mu.Lock()
	if x.iter.origWD == "" {
		x.iter.origWD = oldWD
	}
	if setPWD {
		x.iter.envRestores = append(x.iter.envRestores, envRestore{
			key:   "PWD",
			val:   prevPWD,
			unset: !hadPWD,
		})
	}
	x.iter.mu.Unlock()
}

func (x *T) caller(forFaultPoint bool) runtime.Frame {
	x.iter.mu.Lock()
	if x.iter.helperNames == nil && len(x.iter.helperPCs) > 0 {
		names := make(map[string]struct{}, len(x.iter.helperPCs))
		for pc := range x.iter.helperPCs {
			if fn := pcToFuncName(pc); fn != "" {
				names[fn] = struct{}{}
			}
		}
		x.iter.helperNames = names
	}
	helpers := maps.Clone(x.iter.helperNames)
	x.iter.mu.Unlock()

	return externalCallerFrame(helpers, forFaultPoint)
}

func pcToFuncName(pc uintptr) string {
	frames := runtime.CallersFrames([]uintptr{pc})
	frame, _ := frames.Next()
	return stripRangeSuffix(frame.Function)
}

func stripRangeSuffix(fn string) string {
	const rangeSuffix = "-range"
	if idx := strings.LastIndex(fn, rangeSuffix); idx > 0 {
		digits := true
		for i := idx + len(rangeSuffix); i < len(fn); i++ {
			if fn[i] < '0' || fn[i] > '9' {
				digits = false
				break
			}
		}
		if digits {
			return fn[:idx]
		}
	}
	return fn
}

const (
	explorePkgPrefix     = "github.com/amikai/antlion/wiretest/explore."
	wiretestPkgPrefix    = "github.com/amikai/antlion/wiretest."
	wiretestSubPkgPrefix = "github.com/amikai/antlion/wiretest/"
	scenarioEntryFunc    = "github.com/amikai/antlion/wiretest/explore.runScenario"
)

func externalCallerFrame(helpers map[string]struct{}, forFaultPoint bool) runtime.Frame {
	var pcs [64]uintptr
	n := runtime.Callers(2, pcs[:])
	if n == 0 {
		return runtime.Frame{}
	}
	frames := runtime.CallersFrames(pcs[:n])
	var firstExternal, prevCandidate runtime.Frame
	for {
		frame, more := frames.Next()
		fn := stripRangeSuffix(frame.Function)

		if fn == scenarioEntryFunc {
			if prevCandidate.PC != 0 {
				return prevCandidate
			}
			return firstExternal
		}

		if isInternalFrame(frame, fn, forFaultPoint) {
			if !more {
				break
			}
			continue
		}

		if firstExternal.PC == 0 {
			firstExternal = frame
		}
		prevCandidate = frame

		if _, isHelper := helpers[fn]; !isHelper {
			return frame
		}
		if !more {
			break
		}
	}
	if prevCandidate.PC != 0 {
		return prevCandidate
	}
	return firstExternal
}

func isInternalFrame(frame runtime.Frame, fn string, forFaultPoint bool) bool {
	if strings.HasPrefix(fn, "runtime.") || strings.HasPrefix(fn, "testing.") {
		return true
	}
	isTestFile := strings.HasSuffix(frame.File, "_test.go")
	if strings.HasPrefix(fn, explorePkgPrefix) && !isTestFile {
		return true
	}
	if forFaultPoint && !isTestFile && (strings.HasPrefix(fn, wiretestPkgPrefix) || strings.HasPrefix(fn, wiretestSubPkgPrefix)) {
		return true
	}
	return false
}
