package explore

import "bytes"

// ChoicePoint describes one fault decision point evaluated during an iteration.
type ChoicePoint struct {
	// Site is the fault site key (for example, "op:write" or "udp:10.0.0.2->10.0.0.1:9000").
	Site string
	// At is the 1-based occurrence count of Site within this iteration.
	At uint64
	// Actions is the read-only non-empty slice of candidate fault actions.
	Actions []string
	// Injected is the number of faults already committed in this iteration.
	Injected int
	// MaxFaults is the configured fault budget for this iteration.
	MaxFaults int
}

// Chooser returns "" to pass without faulting, or one action from cp.Actions.
// explore serializes concurrent calls to Chooser within an iteration.
type Chooser func(cp ChoicePoint) string

// WithChooser executes a single iteration driven by c unless overridden by
// [WithReplay] or [ReplayEnvVar]. It panics if c is nil or
// combined with [WithStrategy] or [WithRegress].
func WithChooser(c Chooser) Option {
	if c == nil {
		panic("explore: nil Chooser")
	}
	return Option{apply: func(cfg *config) {
		if cfg.exploreMode == exploreStrategy {
			panic("explore: WithChooser and WithStrategy are mutually exclusive")
		}
		if len(cfg.regressPlans) > 0 {
			panic("explore: WithChooser and WithRegress are mutually exclusive")
		}
		cfg.exploreMode = exploreChooser
		cfg.chooser = c
	}}
}

// ByteChooser adapts a fuzzer byte slice (for example from testing.F) into a
// [Chooser] using sparse (skip, action) pairs so empty slices run the baseline
// and short slices can reach deep fault points.
//
// Each 2-byte pair (skip, actionByte) passes skip decision points and then
// selects cp.Actions[int(actionByte)%len(cp.Actions)] on the next point. When
// fewer than 2 bytes remain, all subsequent points pass.
func ByteChooser(data []byte) Chooser {
	data = bytes.Clone(data)
	pos := 0
	hasPending := false
	skip := 0
	var actionByte byte

	return func(cp ChoicePoint) string {
		if len(cp.Actions) == 0 {
			return ""
		}
		if !hasPending {
			if len(data)-pos < 2 {
				return ""
			}
			skip = int(data[pos])
			actionByte = data[pos+1]
			pos += 2
			hasPending = true
		}
		if skip > 0 {
			skip--
			return ""
		}
		hasPending = false
		return cp.Actions[int(actionByte)%len(cp.Actions)]
	}
}
