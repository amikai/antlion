package explore

import (
	"fmt"
	"slices"
	"time"
)

// OpAction is the closed fault decision enum at a protocol or storage
// operation boundary.
type OpAction uint8

const (
	// OpPass executes the operation and delivers its reply normally (0 faults).
	OpPass OpAction = iota
	// OpFailBefore aborts the operation before its state mutation runs (1 fault).
	OpFailBefore
	// OpFailAfter lets the state mutation commit, then loses the reply (1 fault).
	OpFailAfter
)

const (
	opFailBeforeToken = "fail-before"
	opFailAfterToken  = "fail-after"
)

// IsPass reports whether a is [OpPass].
func (a OpAction) IsPass() bool { return a == OpPass }

// IsFailBefore reports whether a is [OpFailBefore].
func (a OpAction) IsFailBefore() bool { return a == OpFailBefore }

// IsFailAfter reports whether a is [OpFailAfter].
func (a OpAction) IsFailAfter() bool { return a == OpFailAfter }

// String returns "pass" for [OpPass], the JSON plan action token for
// [OpFailBefore] ("fail-before") or [OpFailAfter] ("fail-after"), or a
// diagnostic representation for out-of-range values.
func (a OpAction) String() string {
	switch a {
	case OpPass:
		return "pass"
	case OpFailBefore:
		return opFailBeforeToken
	case OpFailAfter:
		return opFailAfterToken
	default:
		return fmt.Sprintf("OpAction(%d)", uint8(a))
	}
}

func opActionToken(a OpAction) (string, bool) {
	switch a {
	case OpFailBefore:
		return opFailBeforeToken, true
	case OpFailAfter:
		return opFailAfterToken, true
	default:
		return "", false
	}
}

func opActionFromToken(tok string) OpAction {
	switch tok {
	case "":
		return OpPass
	case opFailBeforeToken:
		return OpFailBefore
	case opFailAfterToken:
		return OpFailAfter
	default:
		panic(fmt.Sprintf("explore: unexpected OpAction token %q", tok))
	}
}

// OpStep builds a [Step] targeting the at-th operation evaluated via [T.Op],
// [T.RunOp], or [T.BeginOp] under site. It panics if site is empty, at is 0,
// or action is not [OpFailBefore] or [OpFailAfter].
func OpStep(site string, at uint64, action OpAction) Step {
	if site == "" {
		panic("explore: empty site in OpStep")
	}
	if at == 0 {
		panic("explore: zero occurrence count in OpStep")
	}
	tok, ok := opActionToken(action)
	if !ok {
		if action == OpPass {
			panic("explore: OpPass is not a fault action in OpStep")
		}
		panic(fmt.Sprintf("explore: invalid OpAction(%d) in OpStep", uint8(action)))
	}
	_ = validateCandidateActions([]string{string(action)})
	return Step{
		Site:   site,
		At:     at,
		Action: tok,
	}
}

type opConfig struct {
	actions []string
}

// OpOption configures [T.Op], [T.RunOp], and [T.BeginOp].
type OpOption struct {
	apply func(*opConfig)
}

// WithOpActions restricts which fault modes a [T.Op], [T.RunOp], or [T.BeginOp]
// point explores (default: [OpFailBefore] and [OpFailAfter]). Because operation
// hooks are single-axis, passing zero arguments panics. It also panics if any
// action is [OpPass], out of range, or duplicated.
func WithOpActions(actions ...OpAction) OpOption {
	if len(actions) == 0 {
		panic("explore: WithOpActions requires at least one OpAction")
	}
	strs := make([]string, len(actions))
	for i, a := range actions {
		tok, ok := opActionToken(a)
		if !ok {
			if a == OpPass {
				panic("explore: OpPass is not a fault action in WithOpActions")
			}
			panic(fmt.Sprintf("explore: invalid OpAction(%d) in WithOpActions", uint8(a)))
		}
		strs[i] = tok
	}
	validated := validateCandidateActions(strs)
	return OpOption{apply: func(c *opConfig) {
		c.actions = slices.Clone(validated)
	}}
}

// ReadOnly restricts [T.Op], [T.RunOp], and [T.BeginOp] to [OpFailBefore],
// omitting [OpFailAfter] for side-effect-free read queries.
func ReadOnly() OpOption {
	return WithOpActions(OpFailBefore)
}

var defaultOpActions = []string{opFailBeforeToken, opFailAfterToken}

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
	return opActionFromToken(x.Point(site, cfg.actions...))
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
	x              *T
	site           string
	at             uint64
	scheduled      string
	hasScheduled   bool
	allowedActions []string
	allowBefore    bool
	allowAfter     bool
	faultCounted   bool
	passRecorded   bool
	beforeCalled   bool
	abortedBefore  bool
	afterCalled    bool
}

// BeginOp allocates the next 1-based occurrence of site and returns an
// [*OpScope]. Use [ReadOnly] or [WithOpActions] to restrict which fault modes
// are explored and accepted during replay. [OpFailAfter] is proposed as a
// candidate fault only when enabled and [OpScope.FailAfter] is actually
// reached on a non-aborted execution. Merely calling BeginOp without
// evaluating an enabled [OpScope.FailBefore] or [OpScope.FailAfter] boundary
// does not count as a fault point. It panics if site is empty.
func (x *T) BeginOp(site string, opts ...OpOption) *OpScope {
	if site == "" {
		panic("explore: empty BeginOp site")
	}
	cfg := opConfig{actions: defaultOpActions}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	x.bumpProgress()

	x.iter.mu.Lock()
	at, sched, hasSched := x.iter.allocOccurrenceNoCountLocked(site)
	x.iter.mu.Unlock()

	return &OpScope{
		x:              x,
		site:           site,
		at:             at,
		scheduled:      sched,
		hasScheduled:   hasSched,
		allowedActions: cfg.actions,
		allowBefore:    slices.Contains(cfg.actions, opFailBeforeToken),
		allowAfter:     slices.Contains(cfg.actions, opFailAfterToken),
	}
}

// FailBefore evaluates the pre-effect fault boundary of o. When FailBefore
// returns true, the caller must abort the operation before applying its state
// mutation. It panics if called after [OpScope.FailAfter] or called more than
// once on the same [*OpScope].
func (o *OpScope) FailBefore() bool {
	o.x.bumpProgress()
	frame := o.x.caller()
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	if iter.chooser != nil {
		if !o.allowBefore {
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
			iter.mu.Unlock()
			return false
		}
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
		if !o.faultCounted {
			o.faultCounted = true
			iter.faultPoints++
		}
		elapsed := time.Since(iter.startTime)
		actions := []string{opFailBeforeToken}
		chosen, shortCircuited := iter.decideChooser(target, actions, frame, elapsed, !o.passRecorded)
		if shortCircuited {
			o.passRecorded = true
			iter.mu.Unlock()
			return false
		}
		if chosen == opFailBeforeToken {
			o.abortedBefore = true
			iter.recordInjectedLocked(target, opFailBeforeToken, frame, elapsed)
			iter.recordObservedLocked(target, actions, opFailBeforeToken, false)
			iter.mu.Unlock()
			return true
		}
		iter.recordObservedLocked(target, actions, "", false)
		if !o.passRecorded {
			iter.recordPassLocked(target, frame, elapsed)
			o.passRecorded = true
		}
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
		if !slices.Contains(o.allowedActions, o.scheduled) {
			iter.mu.Unlock()
			o.x.recordReplayInvalidAction(o.site, o.at, o.scheduled, o.allowedActions, frame)
			return false
		}
		if !o.allowBefore {
			iter.mu.Unlock()
			return false
		}
		if !o.faultCounted {
			o.faultCounted = true
			iter.faultPoints++
		}
		if o.scheduled == opFailBeforeToken {
			o.abortedBefore = true
			iter.recordInjectedLocked(target, opFailBeforeToken, frame, elapsed)
			iter.recordObservedLocked(target, []string{opFailBeforeToken}, opFailBeforeToken, false)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	if !o.allowBefore {
		iter.mu.Unlock()
		return false
	}
	if !o.faultCounted {
		o.faultCounted = true
		iter.faultPoints++
	}
	iter.recordObservedLocked(target, []string{opFailBeforeToken}, "", true)
	if !o.passRecorded {
		iter.recordPassLocked(target, frame, elapsed)
		o.passRecorded = true
	}
	iter.mu.Unlock()
	return false
}

// FailAfter evaluates the post-effect reply-loss boundary of o. Call FailAfter
// only after [OpScope.FailBefore] returned false and the state mutation
// committed. It panics if called after [OpScope.FailBefore] returned true or
// called more than once on the same [*OpScope].
func (o *OpScope) FailAfter() bool {
	o.x.bumpProgress()
	frame := o.x.caller()
	iter := o.x.iter
	target := stepTarget{site: o.site, at: o.at}

	if iter.chooser != nil {
		if !o.allowAfter {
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
			iter.mu.Unlock()
			return false
		}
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
		if !o.faultCounted {
			o.faultCounted = true
			iter.faultPoints++
		}
		elapsed := time.Since(iter.startTime)
		actions := []string{opFailAfterToken}
		chosen, shortCircuited := iter.decideChooser(target, actions, frame, elapsed, !o.passRecorded)
		if shortCircuited {
			o.passRecorded = true
			iter.mu.Unlock()
			return false
		}
		if chosen == opFailAfterToken {
			iter.recordInjectedLocked(target, opFailAfterToken, frame, elapsed)
			iter.recordObservedLocked(target, actions, opFailAfterToken, false)
			iter.mu.Unlock()
			return true
		}
		iter.recordObservedLocked(target, actions, "", false)
		if !o.passRecorded {
			iter.recordPassLocked(target, frame, elapsed)
			o.passRecorded = true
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
		if !slices.Contains(o.allowedActions, o.scheduled) {
			iter.mu.Unlock()
			o.x.recordReplayInvalidAction(o.site, o.at, o.scheduled, o.allowedActions, frame)
			return false
		}
		if !o.allowAfter {
			iter.mu.Unlock()
			return false
		}
		if !o.faultCounted {
			o.faultCounted = true
			iter.faultPoints++
		}
		if o.scheduled == opFailAfterToken {
			iter.recordInjectedLocked(target, opFailAfterToken, frame, elapsed)
			iter.recordObservedLocked(target, []string{opFailAfterToken}, opFailAfterToken, false)
			iter.mu.Unlock()
			return true
		}
		iter.mu.Unlock()
		return false
	}

	if !o.allowAfter {
		iter.mu.Unlock()
		return false
	}
	if !o.faultCounted {
		o.faultCounted = true
		iter.faultPoints++
	}
	iter.recordObservedLocked(target, []string{opFailAfterToken}, "", true)
	if !o.passRecorded {
		iter.recordPassLocked(target, frame, elapsed)
		o.passRecorded = true
	}
	iter.mu.Unlock()
	return false
}
