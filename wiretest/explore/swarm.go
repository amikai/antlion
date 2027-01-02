package explore

import (
	"encoding/binary"
	"maps"
	"math/rand/v2"
	"slices"
)

// DefaultSwarmPlans is the default number of non-baseline fault trials executed
// by [NewSwarmStrategy] when [SearchConfig.MaxPlans] is 0.
const DefaultSwarmPlans = 128

// NewSwarmStrategy returns a deterministic seeded Swarm Testing [Strategy]
// factory for [WithStrategy].
//
// It executes the 0-fault baseline run followed by cfg.MaxPlans randomized
// fault trials (or [DefaultSwarmPlans] when cfg.MaxPlans is 0), stopping after
// the baseline run when cfg.MaxFaults is 0 or the baseline run visits zero
// fault points. Each trial restricts fault injection to a random subset of
// observed fault sites using schedule-independent per-point hashing, biasing
// half of subsequent trials toward fault sites that improved [Outcome.Watermarks]
// or reached new [Outcome.ReachedGoals]. Pair with [WithShrink] or
// [WithShrinkMatch] to minimize multi-fault counterexamples.
//
// The factory panics if cfg.MaxFaults < 0 or cfg.MaxPlans < 0.
func NewSwarmStrategy(seed uint64) func(SearchConfig) Strategy {
	return func(cfg SearchConfig) Strategy {
		if cfg.MaxFaults < 0 {
			panic("explore: negative MaxFaults")
		}
		if cfg.MaxPlans < 0 {
			panic("explore: negative MaxPlans")
		}
		maxTrials := cfg.MaxPlans
		if maxTrials == 0 {
			maxTrials = DefaultSwarmPlans
		}
		return &swarmStrategy{
			maxFaults:      cfg.MaxFaults,
			maxTrials:      maxTrials,
			rng:            rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
			sites:          make(map[string]swarmSiteStat),
			bestWatermarks: make(map[string]Watermark),
			seenGoals:      make(map[string]bool),
			frontiers:      make(map[string][]string),
		}
	}
}

type swarmSiteStat struct {
	maxEvals           uint64
	verifiedSinglePass bool
}

type swarmSitePolicy struct {
	enabled    bool
	singleShot bool
	num        uint64
	den        uint64
}

type swarmStrategy struct {
	maxFaults      int
	maxTrials      int
	trials         int
	primed         bool
	rng            *rand.Rand
	sites          map[string]swarmSiteStat
	bestWatermarks map[string]Watermark
	seenGoals      map[string]bool
	frontiers      map[string][]string
}

func (s *swarmStrategy) Next() (Attempt, bool) {
	if !s.primed {
		s.primed = true
		return Attempt{}, true
	}
	if s.maxFaults == 0 || len(s.sites) == 0 || s.trials >= s.maxTrials {
		return Attempt{}, false
	}
	s.trials++

	sites := slices.Sorted(maps.Keys(s.sites))
	tightCap := min(len(sites), s.maxFaults)
	wideCap := min(len(sites), 2*tightCap)
	var m int
	if s.rng.IntN(2) == 0 {
		m = 1 + s.rng.IntN(tightCap)
	} else {
		m = 1 + s.rng.IntN(wideCap)
	}

	var chosen []string
	guided := false
	if len(s.frontiers) > 0 && s.rng.IntN(2) == 0 {
		fkeys := slices.Sorted(maps.Keys(s.frontiers))
		frontier := s.frontiers[fkeys[s.rng.IntN(len(fkeys))]]
		hotSet := make(map[string]struct{}, len(frontier))
		for _, site := range frontier {
			hotSet[site] = struct{}{}
		}
		var hot, cold []string
		for _, site := range sites {
			if _, ok := hotSet[site]; ok {
				hot = append(hot, site)
			} else {
				cold = append(cold, site)
			}
		}
		if len(hot) > 0 {
			minHot := max(1, m-len(cold))
			maxHot := min(len(hot), m)
			kHot := minHot + s.rng.IntN(maxHot-minHot+1)
			s.rng.Shuffle(len(hot), func(i, j int) { hot[i], hot[j] = hot[j], hot[i] })
			s.rng.Shuffle(len(cold), func(i, j int) { cold[i], cold[j] = cold[j], cold[i] })
			chosen = make([]string, 0, m)
			chosen = append(chosen, hot[:kHot]...)
			chosen = append(chosen, cold[:m-kHot]...)
			guided = true
		}
	}
	if !guided {
		pool := slices.Clone(sites)
		s.rng.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
		chosen = pool[:m]
	}

	policies := make(map[string]swarmSitePolicy, len(sites))
	for _, site := range sites {
		policies[site] = swarmSitePolicy{enabled: false}
	}
	for _, site := range chosen {
		st := s.sites[site]
		if st.maxEvals == 1 && st.verifiedSinglePass {
			policies[site] = swarmSitePolicy{enabled: true, singleShot: true}
			continue
		}
		e := max(st.maxEvals, 2)
		burstCap := min(e, uint64(s.maxFaults))
		burst := uint64(1)
		if s.rng.IntN(2) == 1 {
			burst = 1 + s.rng.Uint64N(burstCap)
		}
		den := max(e, burst+1)
		policies[site] = swarmSitePolicy{enabled: true, num: burst, den: den}
	}

	trialSeed := s.rng.Uint64()
	return Attempt{Chooser: func(cp ChoicePoint) string {
		if len(cp.Actions) == 0 {
			return ""
		}
		var num, den uint64
		if pol, ok := policies[cp.Site]; ok {
			if !pol.enabled {
				return ""
			}
			if pol.singleShot {
				if cp.At == 1 {
					num, den = 1, 1
				} else {
					num, den = 1, 2
				}
			} else {
				num, den = pol.num, pol.den
			}
		} else {
			if swarmHash(trialSeed, 0, cp.Site, 0, nil)&1 == 0 {
				return ""
			}
			num, den = 1, 2
		}
		if swarmHash(trialSeed, 1, cp.Site, cp.At, cp.Actions)%den >= num {
			return ""
		}
		return cp.Actions[swarmHash(trialSeed, 2, cp.Site, cp.At, cp.Actions)%uint64(len(cp.Actions))]
	}}, true
}

func (s *swarmStrategy) Observe(out Outcome) {
	if out.Skipped {
		return
	}
	evals := make(map[string]uint64)
	faulted := make(map[string]bool)
	for _, pt := range out.Observed {
		evals[pt.Site]++
		if pt.Action != "" {
			faulted[pt.Site] = true
		}
	}
	for site, count := range evals {
		st := s.sites[site]
		if count > st.maxEvals {
			st.maxEvals = count
		}
		if !faulted[site] && count == 1 && st.maxEvals == 1 {
			st.verifiedSinglePass = true
		}
		if st.maxEvals > 1 {
			st.verifiedSinglePass = false
		}
		s.sites[site] = st
	}

	steps := out.Plan.Steps()
	var firedSites []string
	if len(steps) > 0 {
		firedSet := make(map[string]struct{}, len(steps))
		for _, st := range steps {
			firedSet[st.Site] = struct{}{}
			if _, ok := s.sites[st.Site]; !ok {
				s.sites[st.Site] = swarmSiteStat{}
			}
		}
		firedSites = slices.Sorted(maps.Keys(firedSet))
	}

	for name, wm := range out.Watermarks {
		if prev, ok := s.bestWatermarks[name]; !ok || isBetterWatermark(wm.Direction, wm.Best, prev.Best) {
			s.bestWatermarks[name] = wm
			if len(firedSites) > 0 {
				s.frontiers["wm:"+name] = slices.Clone(firedSites)
			}
		}
	}
	for _, g := range out.ReachedGoals {
		if !s.seenGoals[g] {
			s.seenGoals[g] = true
			if len(firedSites) > 0 {
				s.frontiers["goal"] = slices.Clone(firedSites)
			}
		}
	}
}

func swarmHash(seed uint64, tag byte, site string, at uint64, actions []string) uint64 {
	const (
		fnvOffset64 = 14695981039346656037
		fnvPrime64  = 1099511628211
	)
	h := uint64(fnvOffset64)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], seed)
	for _, b := range buf {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	h ^= uint64(tag)
	h *= fnvPrime64
	for i := range len(site) {
		h ^= uint64(site[i])
		h *= fnvPrime64
	}
	h ^= 0xff
	h *= fnvPrime64
	binary.LittleEndian.PutUint64(buf[:], at)
	for _, b := range buf {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	for _, act := range actions {
		h ^= 0xfe
		h *= fnvPrime64
		for i := range len(act) {
			h ^= uint64(act[i])
			h *= fnvPrime64
		}
	}
	// SplitMix64 finalizer for strong bit avalanche.
	h += 0x9e3779b97f4a7c15
	h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9
	h = (h ^ (h >> 27)) * 0x94d049bb133111eb
	return h ^ (h >> 31)
}
