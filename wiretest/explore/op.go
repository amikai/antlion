package explore

import (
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

// OpStep builds a [Step] targeting the at-th operation evaluated via [T.Op],
// [T.RunOp], or [T.BeginOp] under site. It panics if site is empty or action
// is [OpPass] or an invalid action name (such as "pass").
func OpStep(site string, at uint64, action OpAction) Step {
	if site == "" {
		panic("explore: empty site in OpStep")
	}
	if action == OpPass {
		panic("explore: OpPass is not a fault action in OpStep")
	}
	_ = validateCandidateActions([]string{string(action)})
	return Step{
		Site:   site,
		At:     at,
		Action: string(action),
	}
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
	at, sched, hasSched := x.iter.allocOccurrenceLocked(site)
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
	frame := o.x.caller()
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	if iter.chooser != nil {
		iter.chooserMu.Lock()
		defer iter.chooserMu.Unlock()

		iter.mu.Lock()
		if o.afterCalled {
			iter.mu.Unlock()
			panic("explore: OpScope.FailBefore called after FailAfter")
		}
		if o.beforeCalled {
			iter.mu.Unlock()
			panic("explore: OpScope.FailBefore called more than once")
		}
		o.beforeCalled = true
		elapsed := time.Since(iter.startTime)
		actions := []string{string(OpFailBefore)}
		chosen, shortCircuited := iter.decideChooser(target, actions, frame, elapsed, true)
		if shortCircuited {
			iter.mu.Unlock()
			return false
		}
		if chosen == string(OpFailBefore) {
			o.abortedBefore = true
			iter.recordInjectedLocked(target, string(OpFailBefore), frame, elapsed)
			iter.recordObservedLocked(target, actions, string(OpFailBefore), false)
			iter.mu.Unlock()
			return true
		}
		iter.recordObservedLocked(target, actions, "", false)
		iter.recordPassLocked(target, frame, elapsed)
		iter.mu.Unlock()
		return false
	}

	iter.mu.Lock()
	if o.afterCalled {
		iter.mu.Unlock()
		panic("explore: OpScope.FailBefore called after FailAfter")
	}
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
			iter.recordInjectedLocked(target, string(OpFailBefore), frame, elapsed)
			iter.recordObservedLocked(target, []string{string(OpFailBefore)}, string(OpFailBefore), false)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	iter.recordObservedLocked(target, []string{string(OpFailBefore)}, "", true)
	iter.recordPassLocked(target, frame, elapsed)
	iter.mu.Unlock()
	return false
}

// FailAfter evaluates the post-effect reply-loss boundary of o. Call FailAfter
// only after [OpScope.FailBefore] returned false and the state mutation
// committed.
func (o *OpScope) FailAfter() bool {
	o.x.bumpProgress()
	frame := o.x.caller()
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	if iter.chooser != nil {
		iter.chooserMu.Lock()
		defer iter.chooserMu.Unlock()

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
		actions := []string{string(OpFailAfter)}
		chosen, shortCircuited := iter.decideChooser(target, actions, frame, elapsed, !o.beforeCalled)
		if shortCircuited {
			iter.mu.Unlock()
			return false
		}
		if chosen == string(OpFailAfter) {
			iter.recordInjectedLocked(target, string(OpFailAfter), frame, elapsed)
			iter.recordObservedLocked(target, actions, string(OpFailAfter), false)
			iter.mu.Unlock()
			return true
		}
		iter.recordObservedLocked(target, actions, "", false)
		if !o.beforeCalled {
			iter.recordPassLocked(target, frame, elapsed)
		}
		iter.mu.Unlock()
		return false
	}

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
			iter.recordInjectedLocked(target, string(OpFailAfter), frame, elapsed)
			iter.recordObservedLocked(target, []string{string(OpFailAfter)}, string(OpFailAfter), false)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	iter.recordObservedLocked(target, []string{string(OpFailAfter)}, "", true)
	if !o.beforeCalled {
		iter.recordPassLocked(target, frame, elapsed)
	}
	iter.mu.Unlock()
	return false
}
