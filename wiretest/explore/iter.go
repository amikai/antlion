package explore

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"os"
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
	captures         []*pcapngCapture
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
	pcapngPaths     []string
	pcapngTemp      bool
	pcapngErr       error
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
				iter.finishHostState(hostGuard)
				res := iterResult{
					failures: []Failure{stallFail},
					injected: stallFail.Injected,
					trace:    stallFail.Trace,
					logs:     stallFail.Logs,
				}
				applyPCAPNGCapture(iter, cfg, hostGuard, &res, isReplay)
				return res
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

	iter.finishHostState(hostGuard)
	res := collectIterResult(iter)
	applyPCAPNGCapture(iter, cfg, hostGuard, &res, isReplay)
	return res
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
