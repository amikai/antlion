package explore

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"slices"
)

// Step schedules Action on the At-th (1-based) occurrence of Site within a run.
type Step struct {
	// Site is the fault site identifier.
	Site string `json:"site"`
	// At is the 1-based occurrence count of Site at which Action fires.
	At uint64 `json:"at"`
	// Action is the fault action token to inject (for example, "drop" or "reset").
	Action string `json:"action"`
}

// String formats s as compact JSON.
func (s Step) String() string {
	return marshalCompactJSON(s)
}

// Plan is an immutable sequence of fault steps for one iteration.
// The zero value is the 0-fault baseline plan.
//
// Construct plans in Go with [NewPlan] or [MustPlan] from [Step] values. Plan
// marshals to and from a standard JSON array of [Step] objects ("[]" for the
// baseline plan), which is also the format accepted by [ReplayEnvVar].
type Plan struct {
	steps []Step
}

type stepTarget struct {
	site string
	at   uint64
}

// NewPlan validates steps and returns an immutable Plan. It rejects empty Site,
// At == 0, empty Action, and duplicate (Site, At) targets within the same plan.
func NewPlan(steps ...Step) (Plan, error) {
	if len(steps) == 0 {
		return Plan{}, nil
	}
	seen := make(map[stepTarget]struct{}, len(steps))
	out := make([]Step, len(steps))
	for i, s := range steps {
		if s.Site == "" {
			return Plan{}, fmt.Errorf("explore: step %d has empty site", i)
		}
		if s.At == 0 {
			return Plan{}, fmt.Errorf("explore: step %d (%s) has zero occurrence count", i, s.Site)
		}
		if s.Action == "" {
			return Plan{}, fmt.Errorf("explore: step %d (%s@%d) has empty action", i, s.Site, s.At)
		}
		t := stepTarget{site: s.Site, at: s.At}
		if _, dup := seen[t]; dup {
			return Plan{}, fmt.Errorf("explore: duplicate step target %s@%d", s.Site, s.At)
		}
		seen[t] = struct{}{}
		out[i] = s
	}
	return Plan{steps: out}, nil
}

// MustPlan is like [NewPlan] but panics on error.
func MustPlan(steps ...Step) Plan {
	p, err := NewPlan(steps...)
	if err != nil {
		panic(err)
	}
	return p
}

// Steps returns a copy of the scheduled steps in p.
func (p Plan) Steps() []Step {
	return slices.Clone(p.steps)
}

// Len returns the number of scheduled fault steps in p.
func (p Plan) Len() int {
	return len(p.steps)
}

// IsBaseline reports whether p is the 0-fault baseline plan.
func (p Plan) IsBaseline() bool {
	return len(p.steps) == 0
}

// Equal reports whether p and other contain the same set of steps regardless of order.
func (p Plan) Equal(other Plan) bool {
	if len(p.steps) != len(other.steps) {
		return false
	}
	if len(p.steps) <= 8 {
		for _, a := range p.steps {
			if !slices.Contains(other.steps, a) {
				return false
			}
		}
		return true
	}
	seen := make(map[Step]struct{}, len(p.steps))
	for _, a := range p.steps {
		seen[a] = struct{}{}
	}
	for _, b := range other.steps {
		if _, ok := seen[b]; !ok {
			return false
		}
	}
	return true
}

// MarshalJSON encodes p as a JSON array of [Step] objects ("[]" for baseline).
func (p Plan) MarshalJSON() ([]byte, error) {
	if len(p.steps) == 0 {
		return []byte("[]"), nil
	}
	return marshalCompactJSONBytes(p.steps)
}

// UnmarshalJSON decodes a JSON array of [Step] objects into p and validates it
// via [NewPlan].
func (p *Plan) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return fmt.Errorf("explore: plan must be a JSON array of Step objects")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var steps []Step
	if err := dec.Decode(&steps); err != nil {
		return fmt.Errorf("explore: invalid plan JSON: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("explore: unexpected trailing data in plan JSON")
	}
	parsed, err := NewPlan(steps...)
	if err != nil {
		return err
	}
	*p = parsed
	return nil
}

// String formats p as a compact JSON array ("[]" for baseline).
func (p Plan) String() string {
	b, err := p.MarshalJSON()
	if err != nil {
		return "[]"
	}
	return string(b)
}

func (p Plan) canonicalKey() string {
	if len(p.steps) <= 1 {
		return p.String()
	}
	sorted := slices.Clone(p.steps)
	slices.SortFunc(sorted, func(a, b Step) int {
		return cmp.Or(
			cmp.Compare(a.Site, b.Site),
			cmp.Compare(a.At, b.At),
			cmp.Compare(a.Action, b.Action),
		)
	})
	return Plan{steps: sorted}.String()
}

func marshalCompactJSONBytes(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), nil
}

func marshalCompactJSON(v any) string {
	b, err := marshalCompactJSONBytes(v)
	if err != nil {
		return ""
	}
	return string(b)
}

type oneFaultRecord struct {
	step     Step
	preSteps map[Step]struct{}
}

type planner struct {
	maxFaults       int
	buckets         [][]Plan
	heads           []int
	seen            map[string]bool
	discoveredPlans int
	oneFaultRuns    []oneFaultRecord
}

func newPlanner(maxFaults int) *planner {
	buckets := make([][]Plan, maxFaults+1)
	heads := make([]int, maxFaults+1)
	buckets[0] = []Plan{{}}
	return &planner{
		maxFaults: maxFaults,
		buckets:   buckets,
		heads:     heads,
		seen:      map[string]bool{"[]": true},
	}
}

func (p *planner) next() (Plan, bool) {
	for d := range p.buckets {
		if p.heads[d] >= len(p.buckets[d]) {
			continue
		}
		plan := p.buckets[d][p.heads[d]]
		p.heads[d]++
		return plan, true
	}
	return Plan{}, false
}

func (p *planner) enqueue(plan Plan) {
	d := plan.Len()
	if d <= 0 || d > p.maxFaults {
		return
	}
	key := plan.canonicalKey()
	if p.seen[key] {
		return
	}
	p.seen[key] = true
	p.discoveredPlans++
	p.buckets[d] = append(p.buckets[d], plan)
}

func (p *planner) recordCompleted(plan Plan, discovered []Step, preFirst []Step) {
	k := plan.Len()
	if k >= p.maxFaults {
		return
	}

	existing := make(map[stepTarget]struct{}, k)
	for _, s := range plan.steps {
		existing[stepTarget{site: s.Site, at: s.At}] = struct{}{}
	}

	for _, cand := range discovered {
		if _, dup := existing[stepTarget{site: cand.Site, at: cand.At}]; dup {
			continue
		}
		nextSteps := make([]Step, k+1)
		copy(nextSteps, plan.steps)
		nextSteps[k] = cand
		p.enqueue(Plan{steps: nextSteps})
	}

	if k == 1 && p.maxFaults >= 2 {
		currStep := plan.steps[0]
		currTarget := stepTarget{site: currStep.Site, at: currStep.At}
		currPre := make(map[Step]struct{}, len(preFirst))
		for _, s := range preFirst {
			if (stepTarget{site: s.Site, at: s.At}) != currTarget {
				currPre[s] = struct{}{}
			}
		}
		for _, prev := range p.oneFaultRuns {
			prevTarget := stepTarget{site: prev.step.Site, at: prev.step.At}
			if prevTarget == currTarget {
				continue
			}
			if _, sawPrev := currPre[prev.step]; !sawPrev {
				continue
			}
			if _, sawCurr := prev.preSteps[currStep]; !sawCurr {
				continue
			}
			p.enqueue(Plan{steps: []Step{prev.step, currStep}})
		}
		p.oneFaultRuns = append(p.oneFaultRuns, oneFaultRecord{
			step:     currStep,
			preSteps: currPre,
		})
	}
}
