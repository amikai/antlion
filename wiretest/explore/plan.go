package explore

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Step schedules Action on the At-th (1-based) occurrence of Site within a run.
type Step struct {
	// Site is the fault site identifier.
	Site string
	// At is the 1-based occurrence count of Site at which Action fires.
	At uint64
	// Action is the fault action token to inject (for example, "drop" or "reset").
	Action string
}

// String formats s as "<site>@<at>=<action>" with reserved delimiters escaped.
func (s Step) String() string {
	return escapeToken(s.Site) + "@" + strconv.FormatUint(s.At, 10) + "=" + escapeToken(s.Action)
}

// ParseStep parses one "<site>@<at>=<action>" token.
func ParseStep(raw string) (Step, error) {
	if raw == "" {
		return Step{}, fmt.Errorf("explore: empty step token")
	}
	for i := 0; i < len(raw); i++ {
		b := raw[i]
		if b <= 0x20 || b == 0x7f || b == ',' || b == '#' {
			return Step{}, fmt.Errorf("explore: invalid unescaped byte 0x%02x in step %q", b, raw)
		}
	}

	eq := strings.IndexByte(raw, '=')
	if eq < 0 {
		return Step{}, fmt.Errorf("explore: missing '=' in step %q", raw)
	}
	if strings.IndexByte(raw[eq+1:], '=') >= 0 {
		return Step{}, fmt.Errorf("explore: unexpected second '=' in step %q", raw)
	}

	left := raw[:eq]
	actRaw := raw[eq+1:]
	if strings.IndexByte(actRaw, '@') >= 0 {
		return Step{}, fmt.Errorf("explore: unescaped '@' in action of step %q", raw)
	}

	atIdx := strings.IndexByte(left, '@')
	if atIdx < 0 {
		return Step{}, fmt.Errorf("explore: missing '@' in step %q", raw)
	}
	if strings.IndexByte(left[atIdx+1:], '@') >= 0 {
		return Step{}, fmt.Errorf("explore: unexpected second '@' in step %q", raw)
	}

	siteRaw := left[:atIdx]
	atRaw := left[atIdx+1:]
	if atRaw == "" {
		return Step{}, fmt.Errorf("explore: missing occurrence count after '@' in step %q", raw)
	}

	site, err := unescapeToken(siteRaw)
	if err != nil {
		return Step{}, fmt.Errorf("explore: invalid site in step %q: %w", raw, err)
	}
	if site == "" {
		return Step{}, fmt.Errorf("explore: empty site in step %q", raw)
	}

	at, err := strconv.ParseUint(atRaw, 10, 64)
	if err != nil || at == 0 {
		return Step{}, fmt.Errorf("explore: invalid 1-based occurrence %q in step %q", atRaw, raw)
	}

	action, err := unescapeToken(actRaw)
	if err != nil {
		return Step{}, fmt.Errorf("explore: invalid action in step %q: %w", raw, err)
	}
	if action == "" {
		return Step{}, fmt.Errorf("explore: empty action in step %q", raw)
	}

	return Step{Site: site, At: at, Action: action}, nil
}

// Plan is an immutable sequence of fault steps for one iteration.
// The zero value is the 0-fault baseline plan ("none").
//
// [Plan.String] formats the baseline plan as "none" and non-empty plans as
// comma-separated "<site>@<at>=<action>" [Step] tokens where at is the 1-based
// site occurrence count and reserved delimiter bytes are escaped as uppercase
// %XX. Set [ReplayEnvVar] ("WIRETEST_EXPLORE_REPLAY") or call [Replay] to run
// a single plan; replay fails with [FailureReplay] if any scheduled step goes
// unfired during a passing run.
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

// ParsePlan parses a single-line plan token ("none" for the 0-fault baseline,
// or comma-separated "<site>@<at>=<action>" tokens). An empty string returns an
// error.
func ParsePlan(raw string) (Plan, error) {
	if raw == "" {
		return Plan{}, fmt.Errorf("explore: empty plan string (use \"none\" for baseline)")
	}
	if raw == "none" {
		return Plan{}, nil
	}
	parts := strings.Split(raw, ",")
	steps := make([]Step, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			return Plan{}, fmt.Errorf("explore: empty step segment in plan %q", raw)
		}
		s, err := ParseStep(part)
		if err != nil {
			return Plan{}, err
		}
		steps = append(steps, s)
	}
	return NewPlan(steps...)
}

// MustParsePlan is like [ParsePlan] but panics on error.
func MustParsePlan(raw string) Plan {
	p, err := ParsePlan(raw)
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

// String formats p as "none" when empty or comma-separated Step tokens.
func (p Plan) String() string {
	if len(p.steps) == 0 {
		return "none"
	}
	if len(p.steps) == 1 {
		return p.steps[0].String()
	}
	var b strings.Builder
	for i, s := range p.steps {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s.String())
	}
	return b.String()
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

const upperHex = "0123456789ABCDEF"

func isEscapedByte(b byte) bool {
	return b <= 0x20 || b == 0x7f || b == '%' || b == ',' || b == '@' || b == '=' || b == '#'
}

func escapeToken(s string) string {
	needEscape := false
	for i := 0; i < len(s); i++ {
		if isEscapedByte(s[i]) {
			needEscape = true
			break
		}
	}
	if !needEscape {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 6)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isEscapedByte(c) {
			b.WriteByte('%')
			b.WriteByte(upperHex[c>>4])
			b.WriteByte(upperHex[c&0x0f])
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func unescapeToken(s string) (string, error) {
	if strings.IndexByte(s, '%') < 0 {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b.WriteByte(s[i])
			continue
		}
		if i+2 >= len(s) {
			return "", fmt.Errorf("truncated percent escape in %q", s)
		}
		hi, ok1 := fromHex(s[i+1])
		lo, ok2 := fromHex(s[i+2])
		if !ok1 || !ok2 {
			return "", fmt.Errorf("invalid percent escape %%%c%c in %q", s[i+1], s[i+2], s)
		}
		b.WriteByte((hi << 4) | lo)
		i += 2
	}
	return b.String(), nil
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

type oneFaultRecord struct {
	step     Step
	preSteps map[Step]struct{}
}

type planner struct {
	maxFaults       int
	maxPerSite      uint64
	maxPlans        int
	buckets         [][]Plan
	heads           []int
	seen            map[string]bool
	discoveredPlans int
	executedFaults  int
	truncated       bool
	oneFaultRuns    []oneFaultRecord
}

func newPlanner(maxFaults int, maxPerSite uint64, maxPlans int) *planner {
	buckets := make([][]Plan, maxFaults+1)
	heads := make([]int, maxFaults+1)
	buckets[0] = []Plan{{}}
	return &planner{
		maxFaults:  maxFaults,
		maxPerSite: maxPerSite,
		maxPlans:   maxPlans,
		buckets:    buckets,
		heads:      heads,
		seen:       map[string]bool{"none": true},
	}
}

func (p *planner) next() (Plan, bool) {
	for d := range p.buckets {
		if p.heads[d] >= len(p.buckets[d]) {
			continue
		}
		if d > 0 && p.maxPlans > 0 && p.executedFaults >= p.maxPlans {
			p.truncated = true
			return Plan{}, false
		}
		plan := p.buckets[d][p.heads[d]]
		p.heads[d]++
		if d > 0 {
			p.executedFaults++
		}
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

func (p *planner) recordObserved(plan Plan, observed []ObservedPoint) {
	k := plan.Len()
	if k >= p.maxFaults {
		return
	}
	var discovered []Step
	var preFirst []Step
	var preFirstSeen map[Step]bool
	injectedCount := 0
	for _, pt := range observed {
		if pt.Action != "" {
			injectedCount++
			continue
		}
		if injectedCount == 0 && k == 1 && p.maxFaults >= 2 {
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
	p.recordCompleted(plan, discovered, preFirst)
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
