package explore

import (
	"runtime"
	"slices"
	"time"
)

// OpAction is the fault decision at a protocol or storage operation boundary.
type OpAction string

const (
	// OpPass executes the operation and delivers its reply normally (0 faults).
	OpPass OpAction = ""
	// OpFailBefore aborts the operation before its state mutation runs (1 fault).
	OpFailBefore OpAction = "fail-before"
	// OpFailAfter lets the state mutation commit, then loses the reply (1 fault).
	OpFailAfter OpAction = "fail-after"
)

// IsPass reports whether a is [OpPass].
func (a OpAction) IsPass() bool { return a == OpPass }

// IsFailBefore reports whether a is [OpFailBefore].
func (a OpAction) IsFailBefore() bool { return a == OpFailBefore }

// IsFailAfter reports whether a is [OpFailAfter].
func (a OpAction) IsFailAfter() bool { return a == OpFailAfter }

// String returns "pass" for [OpPass] or the action token string otherwise.
func (a OpAction) String() string {
	if a == OpPass {
		return "pass"
	}
	return string(a)
}

type opConfig struct {
	actions []string
}

// OpOption configures [T.Op] and [T.RunOp].
type OpOption struct {
	apply func(*opConfig)
}

// WithOpActions restricts which fault modes an [T.Op] or [T.RunOp] point
// explores (default: [OpFailBefore] and [OpFailAfter]).
func WithOpActions(actions ...OpAction) OpOption {
	if len(actions) == 0 {
		panic("explore: WithOpActions requires at least one OpAction")
	}
	strs := make([]string, len(actions))
	for i, a := range actions {
		strs[i] = string(a)
	}
	validated := validateCandidateActions(strs)
	return OpOption{apply: func(c *opConfig) {
		c.actions = slices.Clone(validated)
	}}
}

// ReadOnly restricts [T.Op] and [T.RunOp] to [OpFailBefore], omitting
// [OpFailAfter] for side-effect-free read queries.
func ReadOnly() OpOption {
	return WithOpActions(OpFailBefore)
}

var defaultOpActions = []string{string(OpFailBefore), string(OpFailAfter)}

// Op evaluates a single-call operation fault site, returning [OpPass],
// [OpFailBefore], or [OpFailAfter] (unless restricted via [WithOpActions] or
// [ReadOnly]).
func (x *T) Op(site string, opts ...OpOption) OpAction {
	x.Helper()
	cfg := opConfig{actions: defaultOpActions}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	return OpAction(x.Point(site, cfg.actions...))
}

// RunOp evaluates [T.Op] around effect: [OpFailBefore] skips effect and returns
// [OpFailBefore], while [OpPass] and [OpFailAfter] invoke effect and return the
// chosen [OpAction].
func (x *T) RunOp(site string, effect func(), opts ...OpOption) OpAction {
	x.Helper()
	act := x.Op(site, opts...)
	if act == OpFailBefore {
		return OpFailBefore
	}
	if effect != nil {
		effect()
	}
	return act
}

// OpScope tracks one in-flight operation across separate pre-effect and
// post-effect points under a single 1-based occurrence counter.
type OpScope struct {
	x             *T
	site          string
	at            uint64
	scheduled     string
	hasScheduled  bool
	beforeCalled  bool
	abortedBefore bool
	afterCalled   bool
}

// BeginOp allocates the next 1-based occurrence of site and returns an
// [*OpScope]. [OpFailAfter] is proposed as a candidate fault only when
// [OpScope.FailAfter] is actually reached on a non-aborted execution.
func (x *T) BeginOp(site string) *OpScope {
	if site == "" {
		panic("explore: empty BeginOp site")
	}
	x.bumpProgress()

	x.iter.mu.Lock()
	at := x.iter.siteCounts[site] + 1
	x.iter.siteCounts[site] = at
	x.iter.faultPoints++
	sched, hasSched := x.iter.targets[stepTarget{site: site, at: at}]
	x.iter.mu.Unlock()

	return &OpScope{
		x:            x,
		site:         site,
		at:           at,
		scheduled:    sched,
		hasScheduled: hasSched,
	}
}

// FailBefore evaluates the pre-effect fault boundary of o. When FailBefore
// returns true, the caller must abort the operation before applying its state
// mutation.
func (o *OpScope) FailBefore() bool {
	o.x.bumpProgress()
	frame := o.x.caller(true)
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	iter.mu.Lock()
	if o.beforeCalled {
		iter.mu.Unlock()
		panic("explore: OpScope.FailBefore called more than once")
	}
	o.beforeCalled = true
	elapsed := time.Since(iter.startTime)

	if o.hasScheduled {
		if o.scheduled != string(OpFailBefore) && o.scheduled != string(OpFailAfter) {
			iter.mu.Unlock()
			o.x.recordReplayInvalidAction(o.site, o.at, o.scheduled, defaultOpActions, frame)
			return false
		}
		if o.scheduled == string(OpFailBefore) {
			o.abortedBefore = true
			iter.fired[target] = true
			iter.seq++
			ev := TraceEvent{
				Seq:      iter.seq,
				Elapsed:  elapsed,
				Site:     o.site,
				At:       o.at,
				Action:   string(OpFailBefore),
				Injected: true,
				File:     frame.File,
				Line:     frame.Line,
				Func:     frame.Function,
			}
			iter.injected = append(iter.injected, ev)
			iter.allTrace = append(iter.allTrace, ev)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	iter.proposeLocked(target, []string{string(OpFailBefore)})
	iter.seq++
	ev := TraceEvent{
		Seq:      iter.seq,
		Elapsed:  elapsed,
		Site:     o.site,
		At:       o.at,
		Action:   "pass",
		Injected: false,
		File:     frame.File,
		Line:     frame.Line,
		Func:     frame.Function,
	}
	iter.allTrace = append(iter.allTrace, ev)
	iter.mu.Unlock()
	return false
}

// FailAfter evaluates the post-effect reply-loss boundary of o. Call FailAfter
// only after [OpScope.FailBefore] returned false and the state mutation
// committed.
func (o *OpScope) FailAfter() bool {
	o.x.bumpProgress()
	frame := o.x.caller(true)
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	iter.mu.Lock()
	if o.abortedBefore {
		iter.mu.Unlock()
		panic("explore: OpScope.FailAfter called after FailBefore returned true")
	}
	if o.afterCalled {
		iter.mu.Unlock()
		panic("explore: OpScope.FailAfter called more than once")
	}
	o.afterCalled = true
	elapsed := time.Since(iter.startTime)

	if o.hasScheduled {
		if o.scheduled != string(OpFailBefore) && o.scheduled != string(OpFailAfter) {
			iter.mu.Unlock()
			o.x.recordReplayInvalidAction(o.site, o.at, o.scheduled, defaultOpActions, frame)
			return false
		}
		if o.scheduled == string(OpFailAfter) {
			iter.fired[target] = true
			iter.seq++
			ev := TraceEvent{
				Seq:      iter.seq,
				Elapsed:  elapsed,
				Site:     o.site,
				At:       o.at,
				Action:   string(OpFailAfter),
				Injected: true,
				File:     frame.File,
				Line:     frame.Line,
				Func:     frame.Function,
			}
			iter.injected = append(iter.injected, ev)
			iter.allTrace = append(iter.allTrace, ev)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	iter.proposeLocked(target, []string{string(OpFailAfter)})
	if !o.beforeCalled {
		o.recordPassTraceLocked(frame, elapsed)
	}
	iter.mu.Unlock()
	return false
}

func (o *OpScope) recordPassTraceLocked(frame runtime.Frame, elapsed time.Duration) {
	iter := o.x.iter
	iter.seq++
	iter.allTrace = append(iter.allTrace, TraceEvent{
		Seq:      iter.seq,
		Elapsed:  elapsed,
		Site:     o.site,
		At:       o.at,
		Action:   "pass",
		Injected: false,
		File:     frame.File,
		Line:     frame.Line,
		Func:     frame.Function,
	})
}

// FailBefore evaluates a pre-effect hook on site for servers with separate
// before and after callbacks. When FailBefore returns false, the next
// [T.FailAfter] on site shares the same occurrence number.
func (x *T) FailBefore(site string) bool {
	x.Helper()
	scope := x.BeginOp(site)
	if scope.FailBefore() {
		return true
	}
	x.iter.mu.Lock()
	x.iter.openBefore[site] = append(x.iter.openBefore[site], scope)
	x.iter.mu.Unlock()
	return false
}

// FailAfter evaluates a post-effect reply-loss hook on site. If a preceding
// [T.FailBefore] on site returned false, FailAfter pairs with that occurrence;
// otherwise FailAfter advances site's occurrence counter directly.
func (x *T) FailAfter(site string) bool {
	x.Helper()
	x.iter.mu.Lock()
	queue := x.iter.openBefore[site]
	var scope *OpScope
	if len(queue) > 0 {
		scope = queue[0]
		if len(queue) == 1 {
			delete(x.iter.openBefore, site)
		} else {
			x.iter.openBefore[site] = queue[1:]
		}
	}
	x.iter.mu.Unlock()

	if scope != nil {
		return scope.FailAfter()
	}
	return x.Point(site, string(OpFailAfter)) == string(OpFailAfter)
}
