package explore

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var initialWD, _ = os.Getwd()

// T is the per-iteration handle passed to [Run], [Replay], and [Check]
// callbacks. T implements [testing.TB] inside the active iteration with an
// isolated [T.Context], [T.Cleanup], [T.TempDir], [T.Setenv], [T.Chdir], and
// buffered logs ([T.Log], [T.Logf], [T.Attr]) emitted only when a run fails.
//
// Attach transport hooks ([T.HookPackets] with [WithPacketServers],
// [T.HookAccept], [T.WrapDialContext] with [WithDialStreamOptions],
// [T.WrapConn]) or operation hooks ([T.Op], [T.RunOp], [T.BeginOp], [T.Fault],
// [T.Point]) on T to discover and inject faults during the iteration.
type T struct {
	embeddedTB
	outerT    testing.TB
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

func (x *T) bumpProgress() {
	x.iter.progressSeq.Add(1)
}

// Plan returns the fault [Plan] scheduled for the current iteration.
func (x *T) Plan() Plan {
	x.iter.mu.Lock()
	p := x.iter.effectivePlanLocked()
	x.iter.mu.Unlock()
	return p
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
	n := len(x.iter.fired)
	x.iter.mu.Unlock()
	return n
}

// Heartbeat records progress with the out-of-bubble wall-clock stall watchdog.
func (x *T) Heartbeat() {
	x.bumpProgress()
}

// OnStall registers a per-iteration recovery callback invoked outside the
// synctest bubble if the wall-clock watchdog detects a stall. Panics in
// individual callbacks are recovered and recorded in the failure logs so
// subsequent callbacks still run.
func (x *T) OnStall(fn func()) {
	if fn == nil {
		return
	}
	x.iter.mu.Lock()
	x.iter.onStall = append(x.iter.onStall, fn)
	x.iter.mu.Unlock()
}

// Sometimes asserts that cond is true in at least one passing, non-skipped run
// across a full exploration. During single-plan replay or single-run
// [WithChooser] mode, unsatisfied checks stay non-fatal unless
// [WithAssertSometimes] is passed. Call [T.Goal] at run setup for conditional
// branches that might never be reached on any run. It panics if name is empty.
func (x *T) Sometimes(name string, cond bool) {
	if name == "" {
		panic("explore: empty Sometimes name")
	}
	x.bumpProgress()
	frame := x.caller()
	x.sometimes.recordEval(name, frame.File, frame.Line)
	if cond {
		x.iter.stageSometimesHit(name)
	}
}

// Goal registers name unconditionally during run setup and returns a [*Goal]
// whose [Goal.Reach] and [Goal.ReachIf] methods may be called from conditional
// branches or concurrent callbacks. During single-plan replay or single-run
// [WithChooser] mode, unsatisfied goals stay non-fatal unless
// [WithAssertSometimes] is passed. It panics if name is empty.
func (x *T) Goal(name string) *Goal {
	if name == "" {
		panic("explore: empty Goal name")
	}
	x.bumpProgress()
	frame := x.caller()
	x.sometimes.register(name, frame.File, frame.Line)
	return &Goal{
		x:    x,
		name: name,
		file: frame.File,
		line: frame.Line,
	}
}

// Maximize records val against the named numeric guidance metric, tracking the
// highest observed value across the iteration and non-skipped main runs. It
// panics if name is empty or was already registered with [T.Minimize] in the
// same [Check] call.
func (x *T) Maximize(name string, val int64) {
	x.recordWatermark(name, WatermarkMaximize, val)
}

// Minimize records val against the named numeric guidance metric, tracking the
// lowest observed value across the iteration and non-skipped main runs. It
// panics if name is empty or was already registered with [T.Maximize] in the
// same [Check] call.
func (x *T) Minimize(name string, val int64) {
	x.recordWatermark(name, WatermarkMinimize, val)
}

func (x *T) recordWatermark(name string, dir WatermarkDirection, val int64) {
	x.bumpProgress()
	if name == "" {
		msg := "explore: empty watermark name"
		x.iter.contractPanic.CompareAndSwap(nil, &msg)
		panic(apiContractPanic{msg: msg})
	}
	if msg := x.iter.wmDirs.check(name, dir); msg != "" {
		x.iter.contractPanic.CompareAndSwap(nil, &msg)
		panic(apiContractPanic{msg: msg})
	}
	x.iter.mu.Lock()
	if x.iter.watermarks == nil {
		x.iter.watermarks = make(map[string]Watermark)
	}
	wm, ok := x.iter.watermarks[name]
	if !ok {
		x.iter.watermarks[name] = Watermark{
			Direction: dir,
			Best:      val,
			Hits:      1,
		}
	} else {
		if isBetterWatermark(dir, val, wm.Best) {
			wm.Best = val
		}
		wm.Hits++
		x.iter.watermarks[name] = wm
	}
	x.iter.mu.Unlock()
}

// Fault evaluates a boolean fault point on site ("<site>@<at>=fault").
func (x *T) Fault(site string) bool {
	x.Helper()
	return x.Point(site, "fault") == "fault"
}

// Point increments site's 1-based occurrence counter, discovers candidate fault
// steps when all prefix faults have fired, and returns "" when passing or the
// scheduled action string when faulting. It panics if site is empty or actions
// is empty or invalid.
func (x *T) Point(site string, actions ...string) string {
	x.Helper()
	act, _ := x.evalPoint(site, "", actions, nil)
	return act
}

func (x *T) point(site, skipPkg string, actions ...string) string {
	x.Helper()
	act, _ := x.evalPoint(site, skipPkg, actions, nil)
	return act
}

func (x *T) evalPoint(
	site string,
	skipPkg string,
	actions []string,
	shouldDefer func(action string) bool,
) (string, func(applied bool)) {
	if site == "" {
		panic("explore: empty fault site")
	}
	validated := validateCandidateActions(actions)
	x.bumpProgress()
	frame := x.callerSkipping(skipPkg)

	if x.iter.chooser != nil {
		return x.evalPointChooser(site, validated, frame, shouldDefer)
	}

	x.iter.mu.Lock()
	at, schedAct, isScheduled := x.iter.allocOccurrenceLocked(site)
	target := stepTarget{site: site, at: at}
	elapsed := time.Since(x.iter.startTime)

	if isScheduled {
		if !slices.Contains(validated, schedAct) {
			x.iter.mu.Unlock()
			x.recordReplayInvalidAction(site, at, schedAct, validated, frame)
			return "", nil
		}
		if shouldDefer != nil && shouldDefer(schedAct) {
			seq := x.iter.reserveSeqLocked()
			x.iter.mu.Unlock()
			return schedAct, func(applied bool) {
				x.iter.mu.Lock()
				if applied {
					x.iter.recordInjectedAtLocked(seq, target, schedAct, frame, elapsed)
					x.iter.recordObservedLocked(target, validated, schedAct, false)
				} else {
					x.iter.recordPassAtLocked(seq, target, frame, elapsed)
				}
				x.iter.mu.Unlock()
			}
		}
		x.iter.recordInjectedLocked(target, schedAct, frame, elapsed)
		x.iter.recordObservedLocked(target, validated, schedAct, false)
		x.iter.mu.Unlock()
		return schedAct, nil
	}

	x.iter.recordObservedLocked(target, validated, "", true)
	x.iter.recordPassLocked(target, frame, elapsed)
	x.iter.mu.Unlock()
	return "", nil
}

func (x *T) evalPointChooser(
	site string,
	validated []string,
	frame runtime.Frame,
	shouldDefer func(action string) bool,
) (string, func(applied bool)) {
	iter := x.iter
	iter.chooserMu.Lock()
	defer iter.chooserMu.Unlock()

	iter.mu.Lock()
	at, _, _ := iter.allocOccurrenceLocked(site)
	target := stepTarget{site: site, at: at}
	elapsed := time.Since(iter.startTime)

	chosen, shortCircuited := iter.decideChooser(target, validated, frame, elapsed, true)
	if shortCircuited {
		iter.mu.Unlock()
		return "", nil
	}
	if chosen == "" {
		iter.recordObservedLocked(target, validated, "", false)
		iter.recordPassLocked(target, frame, elapsed)
		iter.mu.Unlock()
		return "", nil
	}
	if shouldDefer != nil && shouldDefer(chosen) {
		iter.pendingFaults++
		seq := iter.reserveSeqLocked()
		iter.mu.Unlock()
		return chosen, func(applied bool) {
			iter.mu.Lock()
			iter.pendingFaults--
			if applied {
				iter.recordInjectedAtLocked(seq, target, chosen, frame, elapsed)
				iter.recordObservedLocked(target, validated, chosen, false)
			} else {
				iter.recordPassAtLocked(seq, target, frame, elapsed)
				iter.recordObservedLocked(target, validated, "", false)
			}
			iter.mu.Unlock()
		}
	}
	iter.recordInjectedLocked(target, chosen, frame, elapsed)
	iter.recordObservedLocked(target, validated, chosen, false)
	iter.mu.Unlock()
	return chosen, nil
}

func (x *T) exitGoroutine() {
	if gid := currentGoroutineID(); gid != 0 && gid == x.iter.bodyGoroutineID.Load() {
		x.iter.expectedGoexits.Add(1)
	}
	runtime.Goexit()
}

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	rest, ok := strings.CutPrefix(string(buf[:n]), "goroutine ")
	if !ok {
		return 0
	}
	idStr, _, ok := strings.Cut(rest, " ")
	if !ok {
		return 0
	}
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func (x *T) recordReplayInvalidAction(site string, at uint64, got string, valid []string, frame runtime.Frame) {
	msg := fmt.Sprintf("unknown action %q for site %s@%d (valid actions: %s)",
		got, site, at, strings.Join(valid, ", "))
	x.iter.recordFailure(FailureReplay, msg, frame.File, frame.Line, "")
	x.exitGoroutine()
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
	x.iter.mu.Lock()
	planStr := x.iter.effectivePlanLocked().String()
	x.iter.mu.Unlock()
	outer := x.outerName
	if outer == "" {
		outer = "headless"
	}
	return fmt.Sprintf("%s/run#%d[%s]", outer, x.runIdx, planStr)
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
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.appendLog(frame, msg)
}

// Logf formats args like [fmt.Sprintf] into the iteration's buffered log.
func (x *T) Logf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.appendLog(frame, msg)
}

// Attr records a key-value attribute in the iteration's buffered log.
func (x *T) Attr(key, value string) {
	x.bumpProgress()
	frame := x.caller()
	x.appendLog(frame, fmt.Sprintf("attr %s=%s", key, value))
}

func (x *T) appendLog(frame runtime.Frame, msg string) {
	loc := formatShortLoc(frame.File, frame.Line)
	line := msg
	if loc != "" {
		line = loc + ": " + msg
	}
	x.iter.mu.Lock()
	x.iter.flushOutputBufLocked()
	x.iter.logs = append(x.iter.logs, line)
	x.iter.mu.Unlock()
}

type iterLogWriter struct {
	iter *iterState
}

func (w iterLogWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.iter.mu.Lock()
	defer w.iter.mu.Unlock()

	buf := append(w.iter.outputBuf, p...)
	start := 0
	for {
		rel := bytes.IndexByte(buf[start:], '\n')
		if rel < 0 {
			break
		}
		end := start + rel
		line := buf[start:end]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		w.iter.logs = append(w.iter.logs, string(line))
		start = end + 1
	}
	if start > 0 {
		rem := copy(buf, buf[start:])
		buf = buf[:rem]
	}
	w.iter.outputBuf = buf
	return len(p), nil
}

// Output returns an [io.Writer] backed by the iteration's buffered log.
func (x *T) Output() io.Writer {
	return iterLogWriter{iter: x.iter}
}

// Error records a non-fatal assertion failure on the current iteration.
func (x *T) Error(args ...any) {
	x.bumpProgress()
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
}

// Errorf records a formatted non-fatal assertion failure on the current iteration.
func (x *T) Errorf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
}

// Fail marks the current iteration as failed without stopping execution.
func (x *T) Fail() {
	x.bumpProgress()
	frame := x.caller()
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
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
	x.exitGoroutine()
}

// Fatalf records a formatted assertion failure and stops execution of the
// calling goroutine in the current iteration.
func (x *T) Fatalf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.iter.recordFailure(FailureAssertion, msg, frame.File, frame.Line, "")
	x.exitGoroutine()
}

// FailNow marks the current iteration as failed and stops execution of the
// calling goroutine in the current iteration.
func (x *T) FailNow() {
	x.bumpProgress()
	frame := x.caller()
	x.iter.ensureFailureRecorded(frame.File, frame.Line)
	x.exitGoroutine()
}

// Skip logs args and skips the current iteration via [T.SkipNow].
func (x *T) Skip(args ...any) {
	x.bumpProgress()
	if len(args) > 0 {
		frame := x.caller()
		msg := strings.TrimSuffix(fmt.Sprintln(args...), "\n")
		x.appendLog(frame, msg)
		x.iter.mu.Lock()
		x.iter.skipReason = msg
		x.iter.mu.Unlock()
	}
	x.SkipNow()
}

// Skipf logs a formatted message and skips the current iteration via [T.SkipNow].
func (x *T) Skipf(format string, args ...any) {
	x.bumpProgress()
	frame := x.caller()
	msg := strings.TrimSuffix(fmt.Sprintf(format, args...), "\n")
	x.appendLog(frame, msg)
	x.iter.mu.Lock()
	x.iter.skipReason = msg
	x.iter.mu.Unlock()
	x.SkipNow()
}

// SkipNow marks the current iteration as skipped and stops execution of the
// calling goroutine in the current iteration.
func (x *T) SkipNow() {
	x.bumpProgress()
	x.iter.skipped.Store(true)
	x.exitGoroutine()
}

// Skipped reports whether the current iteration was skipped.
func (x *T) Skipped() bool {
	return x.iter.skipped.Load()
}

// TempDir creates a per-iteration temporary directory removed automatically
// after the iteration completes. If removing the directory fails (for example,
// because the scenario left read-only directories behind), the cleanup error is
// recorded as an iteration failure before best-effort removal.
func (x *T) TempDir() string {
	x.bumpProgress()
	frame := x.caller()

	x.hostGuard.mu.Lock()
	defer x.hostGuard.mu.Unlock()

	x.iter.mu.Lock()
	retired := x.iter.hostRetired
	x.iter.mu.Unlock()
	if retired {
		x.exitGoroutine()
	}

	dir, err := os.MkdirTemp("", "wiretest-explore-*")
	if err != nil {
		x.iter.recordFailure(FailureAssertion, fmt.Sprintf("TempDir: %v", err), frame.File, frame.Line, "")
		x.exitGoroutine()
	}
	x.iter.mu.Lock()
	x.iter.tempDirs = append(x.iter.tempDirs, tempDirEntry{
		dir:  dir,
		file: frame.File,
		line: frame.Line,
	})
	x.iter.mu.Unlock()
	return dir
}

func testingArtifactsEnabled() bool {
	fl := flag.Lookup("test.artifacts")
	return fl != nil && fl.Value.String() == "true"
}

func checkArtifactsRoot() error {
	root := "_artifacts"
	if fl := flag.Lookup("test.outputdir"); fl != nil {
		if outDir := fl.Value.String(); outDir != "" {
			root = filepath.Join(outDir, "_artifacts")
		}
	}
	if !filepath.IsAbs(root) && initialWD != "" {
		root = filepath.Join(initialWD, root)
	}
	info, err := os.Stat(root)
	if err == nil && !info.IsDir() {
		return fmt.Errorf("artifact root %q is not a directory", root)
	}
	return nil
}

func tryOuterArtifactDir(outerT testing.TB) (dir string, ok bool) {
	done := make(chan struct{})
	var panicVal any
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				panicVal = r
			}
		}()
		dir = outerT.ArtifactDir()
		ok = true
	}()
	<-done
	if panicVal != nil {
		panic(panicVal)
	}
	return dir, ok
}

func isStdlibTB(tb testing.TB) bool {
	switch tb.(type) {
	case *testing.T, *testing.B, *testing.F:
		return true
	default:
		return false
	}
}

func (g *hostStateGuard) ensureArtifactDir(iter *iterState, checkRetired bool) (dir string, isTemp bool, retired bool, err error) {
	isStdlib := isStdlibTB(g.outerT)
	isTemp = g.outerT == nil || (isStdlib && !testingArtifactsEnabled())

	g.mu.Lock()
	defer g.mu.Unlock()

	iter.mu.Lock()
	cached := iter.artifactDir
	isRetired := iter.hostRetired
	iter.mu.Unlock()
	if checkRetired && isRetired {
		return "", isTemp, true, nil
	}
	if cached != "" {
		return cached, isTemp, false, nil
	}

	base := g.artifactBase
	if base == "" {
		if !isTemp {
			if isStdlib {
				if err := checkArtifactsRoot(); err != nil {
					return "", isTemp, false, err
				}
			}
			outerBase, ok := tryOuterArtifactDir(g.outerT)
			if !ok {
				return "", isTemp, false, errors.New("outer testing.TB failed to create artifact directory")
			}
			if outerBase == "" {
				return "", isTemp, false, errors.New("outer testing.TB returned empty artifact directory")
			}
			absOuter, absErr := filepath.Abs(outerBase)
			if absErr != nil {
				return "", isTemp, false, absErr
			}
			checkBase, mkErr := os.MkdirTemp(absOuter, "explore-*")
			if mkErr != nil {
				return "", isTemp, false, mkErr
			}
			g.artifactBase = checkBase
			base = checkBase
		} else {
			checkBase, mkErr := os.MkdirTemp(os.Getenv("GOTMPDIR"), "wiretest-explore-artifact-*")
			if mkErr != nil {
				return "", isTemp, false, mkErr
			}
			if absBase, absErr := filepath.Abs(checkBase); absErr == nil {
				checkBase = absBase
			}
			if g.outerT != nil {
				g.outerT.Cleanup(func() {
					if err := os.RemoveAll(checkBase); err != nil {
						forceRemoveAll(checkBase)
					}
				})
			}
			g.artifactBase = checkBase
			base = checkBase
		}
	}

	if g.usedRunDirs == nil {
		g.usedRunDirs = make(map[int]int)
	}
	dupCount := g.usedRunDirs[iter.runIdx]
	g.usedRunDirs[iter.runIdx] = dupCount + 1
	name := fmt.Sprintf("run-%d", iter.runIdx)
	if dupCount > 0 {
		name = fmt.Sprintf("run-%d-%d", iter.runIdx, dupCount)
	}
	sub := filepath.Join(base, name)
	if mkErr := os.MkdirAll(sub, 0o755); mkErr != nil {
		return "", isTemp, false, mkErr
	}
	iter.mu.Lock()
	iter.artifactDir = sub
	iter.mu.Unlock()
	return sub, isTemp, false, nil
}

// ArtifactDir returns a per-iteration directory in which the test can store
// output files. Repeated calls within the same iteration return the same
// directory.
func (x *T) ArtifactDir() string {
	x.bumpProgress()
	frame := x.caller()

	dir, _, retired, err := x.hostGuard.ensureArtifactDir(x.iter, true)
	if retired {
		x.exitGoroutine()
	}
	if err != nil {
		x.iter.recordFailure(FailureAssertion, fmt.Sprintf("ArtifactDir: %v", err), frame.File, frame.Line, "")
		x.exitGoroutine()
	}
	return dir
}

// Setenv sets an environment variable for the remainder of the current
// iteration and restores its previous value after all [T.Cleanup] callbacks
// finish.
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
// iteration and restores the original directory after all [T.Cleanup] callbacks
// finish.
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

func (x *T) caller() runtime.Frame {
	return x.callerSkipping("")
}

func (x *T) callerSkipping(skipPkg string) runtime.Frame {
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

	return externalCallerFrame(helpers, skipPkg)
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

var (
	explorePkgPath    = reflect.TypeFor[T]().PkgPath()
	explorePkgPrefix  = explorePkgPath + "."
	scenarioEntryFunc = explorePkgPrefix + "runScenario"
)

func externalCallerFrame(helpers map[string]struct{}, skipPkg string) runtime.Frame {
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

		if isInternalFrame(frame, fn, skipPkg) {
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

func isInternalFrame(frame runtime.Frame, fn, skipPkg string) bool {
	if strings.HasPrefix(fn, "runtime.") || strings.HasPrefix(fn, "testing.") {
		return true
	}
	isTestFile := strings.HasSuffix(frame.File, "_test.go")
	if strings.HasPrefix(fn, explorePkgPrefix) && !isTestFile {
		return true
	}
	if skipPkg != "" && !isTestFile &&
		(strings.HasPrefix(fn, skipPkg+".") || strings.HasPrefix(fn, skipPkg+"/")) {
		return true
	}
	return false
}
