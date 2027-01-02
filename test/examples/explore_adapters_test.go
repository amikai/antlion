package examples_test

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bandit "github.com/alextanhongpin/go-bandit"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/c-bata/goptuna"
	"github.com/c-bata/goptuna/tpe"
	"github.com/ironpark/homun"
	"github.com/ironpark/homun/gen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

// deepConcurrentQuorumScenario passes under default MaxFaults=2 BFS, exercises
// concurrent fault points across goroutines, and fails only when all three
// quorum sites fail together (noise sites are irrelevant so shrinking drops them).
func deepConcurrentQuorumScenario(x *explore.T) {
	recovered := x.Goal("degraded-quorum-survived")
	_ = x.Point("noise:x", "fail")
	_ = x.Point("noise:y", "fail")
	_ = x.Point("noise:z", "fail")

	sites := []string{"quorum:a", "quorum:b", "quorum:c"}
	var failed atomic.Int32
	var wg sync.WaitGroup
	for _, site := range sites {
		wg.Go(func() {
			if x.Point(site, "fail") == "fail" {
				failed.Add(1)
			}
		})
	}
	wg.Wait()

	n := failed.Load()
	x.Maximize("quorum-failed", int64(n))
	x.Minimize("quorum-healthy", int64(len(sites))-int64(n))
	if n == int32(len(sites)) {
		x.Fatalf("quorum lost: %d/%d replicas failed", n, len(sites))
	}
	if n > 0 {
		recovered.Reach()
	}
}

var pinnedDeepQuorumPlan = explore.MustPlan(
	explore.Step{Site: "quorum:a", At: 1, Action: "fail"},
	explore.Step{Site: "quorum:b", At: 1, Action: "fail"},
	explore.Step{Site: "quorum:c", At: 1, Action: "fail"},
)

func sliceChooser(choices []int) explore.Chooser {
	i := 0
	return func(cp explore.ChoicePoint) string {
		if i >= len(choices) || choices[i] == 0 {
			i++
			return ""
		}
		pick := cp.Actions[(choices[i]-1)%len(cp.Actions)]
		i++
		return pick
	}
}

// Adapter 1: pgregory.net/rapid Choice-Tape Chooser (pre-draws decisions on
// the main goroutine so rapid's overrun panic during shrinking cannot fire on
// worker goroutines).
func rapidChooser(rt *rapid.T) explore.Chooser {
	choices := rapid.SliceOfN(rapid.IntRange(0, 4), 0, 12).Draw(rt, "faults")
	return sliceChooser(choices)
}

// Adapter 2: github.com/ironpark/homun Choice-Tape adapter (pre-draws decisions on
// the main goroutine so homun's tape.OverrunSignal never fires on worker goroutines).
func homunChooser(ht *homun.T) explore.Chooser {
	choices := ht.Draw("faults", gen.SliceOf(gen.IntRange(0, 4), 0, 12))
	return sliceChooser(choices)
}

// Adapter 3: github.com/c-bata/goptuna Ask-Tell Strategy.
type goptunaStrategy struct {
	study    *goptuna.Study
	primed   bool
	hasTrial bool
	trialID  int
	known    map[string][]string
}

func goptunaPointKey(site string, at uint64, actions []string) string {
	return fmt.Sprintf("%s@%d:%s", site, at, strings.Join(actions, ","))
}

func newGoptunaStrategy(seed int64) (*goptunaStrategy, error) {
	sampler := tpe.NewSampler(tpe.SamplerOptionSeed(seed), tpe.SamplerOptionNumberOfStartupTrials(8))
	logger := &goptuna.StdLogger{Logger: log.New(io.Discard, "", 0)}
	study, err := goptuna.CreateStudy("explore", goptuna.StudyOptionDirection(goptuna.StudyDirectionMaximize), goptuna.StudyOptionSampler(sampler), goptuna.StudyOptionLogger(logger))
	if err != nil {
		return nil, err
	}
	return &goptunaStrategy{
		study: study,
		known: make(map[string][]string),
	}, nil
}

func (s *goptunaStrategy) Next() (explore.Attempt, bool) {
	if !s.primed {
		s.primed = true
		s.hasTrial = false
		return explore.Attempt{}, true
	}
	id, err := s.study.Storage.CreateNewTrial(s.study.ID)
	if err != nil {
		return explore.Attempt{}, false
	}
	s.hasTrial = true
	s.trialID = id
	trial := &goptuna.Trial{Study: s.study, ID: id}
	// Pre-suggest known sites in sorted order so concurrent goroutine scheduling
	// never scrambles TPE's PRNG stream across trials.
	decisions := make(map[string]string, len(s.known))
	for _, key := range slices.Sorted(maps.Keys(s.known)) {
		decisions[key] = suggestAction(trial, key, s.known[key])
	}
	return explore.Attempt{Chooser: func(cp explore.ChoicePoint) string {
		key := goptunaPointKey(cp.Site, cp.At, cp.Actions)
		if pick, ok := decisions[key]; ok {
			return pick
		}
		pick := suggestAction(trial, key, cp.Actions)
		decisions[key] = pick
		return pick
	}}, true
}

// suggestAction uses SuggestUniform because goptuna@v0.9.0 ignores its seeded
// RNG for CategoricalDistribution startup trials and evaluates small
// categorical domains with deterministic argmax post-startup.
func suggestAction(trial *goptuna.Trial, key string, actions []string) string {
	v, err := trial.SuggestUniform(key, 0, float64(len(actions)+1))
	if err != nil {
		return ""
	}
	idx := int(v)
	if idx <= 0 || idx > len(actions) {
		return ""
	}
	return actions[idx-1]
}

func (s *goptunaStrategy) Observe(out explore.Outcome) {
	for _, pt := range out.Observed {
		key := goptunaPointKey(pt.Site, pt.At, pt.Actions)
		if _, ok := s.known[key]; !ok {
			s.known[key] = slices.Clone(pt.Actions)
		}
	}
	if !s.hasTrial {
		return
	}
	s.hasTrial = false
	score := float64(len(out.ReachedGoals))*10 + float64(out.Plan.Len()) + float64(out.Watermarks["quorum-failed"].Best)*20
	if out.Failed {
		score += 1000
	}
	_ = s.study.Storage.SetTrialValue(s.trialID, score)
	_ = s.study.Storage.SetTrialState(s.trialID, goptuna.TrialStateComplete)
}

// Adapter 4: github.com/alextanhongpin/go-bandit UCB1 Strategy.
type banditStrategy struct {
	maxFaults        int
	primed           bool
	steps            []explore.Step
	counts, lastArms []int
	rewards          []float64
	seenSig          map[string]bool
}

func newBanditStrategy(cfg explore.SearchConfig) explore.Strategy {
	return &banditStrategy{
		maxFaults: cfg.MaxFaults,
		seenSig:   make(map[string]bool),
	}
}

func (s *banditStrategy) Next() (explore.Attempt, bool) {
	s.lastArms = nil
	if len(s.steps) == 0 || s.maxFaults == 0 {
		if s.primed {
			return explore.Attempt{}, false
		}
		s.primed = true
		return explore.Attempt{}, true
	}
	c := slices.Clone(s.counts)
	r := slices.Clone(s.rewards)
	chosen := make([]explore.Step, 0, s.maxFaults)
	for i := 0; i < len(s.steps) && len(chosen) < s.maxFaults; i++ {
		ucb, _ := bandit.NewUCB(c, r)
		arm := ucb.SelectArm(0)
		c[arm] = 1 << 30
		r[arm] = -1e9
		st := s.steps[arm]
		if !slices.ContainsFunc(chosen, func(x explore.Step) bool { return x.Site == st.Site && x.At == st.At }) {
			s.lastArms = append(s.lastArms, arm)
			chosen = append(chosen, st)
		}
	}
	return explore.Attempt{Plan: explore.MustPlan(chosen...)}, true
}

func (s *banditStrategy) Observe(out explore.Outcome) {
	reward := float64(len(out.ReachedGoals)) + float64(out.Watermarks["quorum-failed"].Best)*2
	toks := make([]string, 0, len(out.Observed))
	for _, pt := range out.Observed {
		toks = append(toks, fmt.Sprintf("%s@%d=%s", pt.Site, pt.At, pt.Action))
		for _, act := range pt.Actions {
			st := explore.Step{Site: pt.Site, At: pt.At, Action: act}
			if !slices.Contains(s.steps, st) {
				s.steps = append(s.steps, st)
				s.counts = append(s.counts, 0)
				s.rewards = append(s.rewards, 0)
			}
		}
	}
	slices.Sort(toks)
	sig := strings.Join(toks, ";")
	if out.Failed {
		reward = 10
	} else if !s.seenSig[sig] {
		s.seenSig[sig] = true
		reward++
	}
	ucb, _ := bandit.NewUCB(s.counts, s.rewards)
	for _, arm := range s.lastArms {
		_ = ucb.Update(arm, reward)
	}
}

func TestExploreAdapterDeepScenarioPassesDefaultBFS(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	rep, err := explore.Check(t, deepConcurrentQuorumScenario)
	require.NoError(t, err)
	assert.Greater(t, rep.FaultPlans, 0)
	assert.Greater(t, rep.Sometimes["degraded-quorum-survived"].TrueCount, 0)
	assert.Equal(t, explore.Watermark{Direction: explore.WatermarkMaximize, Best: 2, Hits: rep.Runs}, rep.Watermarks["quorum-failed"])
	assert.Equal(t, explore.Watermark{Direction: explore.WatermarkMinimize, Best: 1, Hits: rep.Runs}, rep.Watermarks["quorum-healthy"])
}

func TestExploreAdapterWithRegress(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	// With primaryRetries=1 and backupRetries=1, a 1-fault sweep exercises
	// primary retry while the pinned 2-fault regression plan exercises failover
	// to backup and shares its T.Goal hit with the sweep.
	failoverRegress := explore.MustPlan(
		explore.PacketStep("10.0.0.10", "10.0.1.1:16100", 1, explore.PacketDrop()),
		explore.PacketStep("10.0.0.10", "10.0.1.1:16100", 2, explore.PacketDrop()),
	)
	rep := explore.Run(t, newSNMPFailoverScenario(t, 1, 1),
		explore.WithRegress(failoverRegress),
		explore.WithMaxFaults(1),
		explore.WithMaxPerSite(2),
	)
	assert.False(t, rep.Replay)
	assert.Greater(t, rep.Runs, 1)
	assert.Greater(t, rep.Sometimes["retried-on-primary"].TrueCount, 0)
	assert.Greater(t, rep.Sometimes["failed-over-to-backup"].TrueCount, 0)
}

func TestExploreAdapterTestingF(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	scenario := newSNMPFailoverScenario(t, 0, 0)
	_, err := explore.Check(t, scenario, explore.WithChooser(explore.ByteChooser([]byte{0, 0, 0, 0})), explore.WithMaxFaults(2))
	plan := assertReplaysFailure(t, err, scenario, explore.FailureAssertion)
	assert.True(t, plan.Equal(pinnedSNMPFailoverPlan), "got plan %s, want %s", plan, pinnedSNMPFailoverPlan)

	// Adding backup retry lets both steps fire and pass under Replay.
	rep := explore.Replay(t, plan, newSNMPFailoverScenario(t, 0, 1))
	assert.Equal(t, 1, rep.Runs)
}

func FuzzExploreAdaptersSNMP(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0})
	f.Add([]byte{0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		scenario := newSNMPFailoverScenario(t, 0, 0)
		_, err := explore.Check(t, scenario, explore.WithChooser(explore.ByteChooser(data)), explore.WithMaxFaults(2))
		if err != nil {
			assertReplaysFailure(t, err, scenario, explore.FailureAssertion)
		}
	})
}

func TestExploreAdapterRapid(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	t.Run("DeepConcurrentCheck", func(t *testing.T) {
		prevSeed := flag.Lookup("rapid.seed").Value.String()
		prevNoFail := flag.Lookup("rapid.nofailfile").Value.String()
		require.NoError(t, flag.Set("rapid.seed", "42"))
		require.NoError(t, flag.Set("rapid.nofailfile", "true"))
		t.Cleanup(func() {
			_ = flag.Set("rapid.seed", prevSeed)
			_ = flag.Set("rapid.nofailfile", prevNoFail)
		})

		var caught explore.Plan
		capTB := &captureRapidTB{name: t.Name()}
		rapid.Check(capTB, func(rt *rapid.T) {
			_, err := explore.Check(t, deepConcurrentQuorumScenario,
				explore.WithChooser(rapidChooser(rt)),
				explore.WithMaxFaults(5),
				explore.WithShrink(),
			)
			if err != nil {
				var expErr *explore.Error
				if errors.As(err, &expErr) && len(expErr.Failures) > 0 {
					caught = expErr.Failures[0].Plan
				}
				rt.Fatal(err)
			}
		})
		require.True(t, capTB.failed, "rapid.Check should have found the 3-fault quorum bug")
		assert.True(t, caught.Equal(pinnedDeepQuorumPlan), "expected shrunk 3-fault plan %s, got %s", pinnedDeepQuorumPlan, caught)
		assertReplayPlanFails(t, caught, deepConcurrentQuorumScenario, explore.FailureAssertion)
	})

	t.Run("MakeFuzzHeadless", func(t *testing.T) {
		scenario := newSNMPFailoverScenario(t, 0, 0)
		var caughtPlan atomic.Value
		prop := func(rt *rapid.T) {
			// Pre-draw choices on the main goroutine so rapid's overrun panic during
			// shrinking cannot be swallowed by gosnmp's internal recover().
			choices := rapid.SliceOfN(rapid.IntRange(0, 4), 0, 8).Draw(rt, "faults")
			chooser := sliceChooser(choices)
			// Nil testing.TB exercises headless Check inside rapid.MakeFuzz.
			_, err := explore.Check(nil, scenario,
				explore.WithChooser(chooser),
				explore.WithMaxFaults(2),
			)
			if err != nil {
				var expErr *explore.Error
				if errors.As(err, &expErr) && len(expErr.Failures) > 0 {
					caughtPlan.Store(expErr.Failures[0].Plan)
					rt.Fatal(err)
				}
			}
		}

		// Verify rapid.MakeFuzz executes headless Check(nil, ...) without skipping or failing on zeros.
		rapid.MakeFuzz(prop)(t, make([]byte, 128))
		require.False(t, t.Skipped(), "rapid.MakeFuzz smoke input should not skip")

		prevSeed := flag.Lookup("rapid.seed").Value.String()
		prevNoFail := flag.Lookup("rapid.nofailfile").Value.String()
		require.NoError(t, flag.Set("rapid.seed", "7"))
		require.NoError(t, flag.Set("rapid.nofailfile", "true"))
		t.Cleanup(func() {
			_ = flag.Set("rapid.seed", prevSeed)
			_ = flag.Set("rapid.nofailfile", prevNoFail)
		})
		capTB := &captureRapidTB{name: t.Name()}
		rapid.Check(capTB, prop)
		require.True(t, capTB.failed, "rapid headless check should have found the SNMP 2-fault bug")
		plan, ok := caughtPlan.Load().(explore.Plan)
		require.True(t, ok)
		assert.True(t, plan.Equal(pinnedSNMPFailoverPlan), "got plan %s, want %s", plan, pinnedSNMPFailoverPlan)
		assertReplayPlanFails(t, plan, scenario, explore.FailureAssertion)
	})
}

func TestExploreAdapterHomun(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	t.Run("SNMPFailover", func(t *testing.T) {
		scenario := newSNMPFailoverScenario(t, 0, 0)
		var caught explore.Plan
		res := homun.Run("snmp-failover", func(ht *homun.T) {
			_, err := explore.Check(t, scenario, explore.WithChooser(homunChooser(ht)), explore.WithMaxFaults(2))
			if err != nil {
				var expErr *explore.Error
				if errors.As(err, &expErr) && len(expErr.Failures) > 0 {
					caught = expErr.Failures[0].Plan
				}
				ht.Fatal(err)
			}
		}, homun.WithSeed(1), homun.WithChecks(64), homun.WithNoCache())
		require.False(t, res.Passed, "homun should have found the SNMP 2-fault bug")
		assert.True(t, caught.Equal(pinnedSNMPFailoverPlan), "got plan %s, want %s", caught, pinnedSNMPFailoverPlan)
		assertReplayPlanFails(t, caught, scenario, explore.FailureAssertion)
	})

	t.Run("DeepConcurrentQuorum", func(t *testing.T) {
		var caught explore.Plan
		res := homun.Run("deep-quorum", func(ht *homun.T) {
			_, err := explore.Check(t, deepConcurrentQuorumScenario,
				explore.WithChooser(homunChooser(ht)),
				explore.WithMaxFaults(5),
				explore.WithShrink(),
			)
			if err != nil {
				var expErr *explore.Error
				if errors.As(err, &expErr) && len(expErr.Failures) > 0 {
					caught = expErr.Failures[0].Plan
				}
				ht.Fatal(err)
			}
		}, homun.WithSeed(1), homun.WithChecks(128), homun.WithNoCache())
		require.False(t, res.Passed, "homun should have found the 3-fault quorum bug")
		assert.True(t, caught.Equal(pinnedDeepQuorumPlan), "expected shrunk 3-fault plan %s, got %s", pinnedDeepQuorumPlan, caught)
		assertReplayPlanFails(t, caught, deepConcurrentQuorumScenario, explore.FailureAssertion)
	})
}

func TestExploreAdapterGoptuna(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	_, err := explore.Check(t, deepConcurrentQuorumScenario,
		explore.WithStrategy(func(explore.SearchConfig) explore.Strategy {
			strat, stratErr := newGoptunaStrategy(42)
			require.NoError(t, stratErr)
			return strat
		}),
		explore.WithMaxFaults(6),
		explore.WithMaxPlans(80),
		explore.WithShrink(),
	)
	plan := assertReplaysFailure(t, err, deepConcurrentQuorumScenario, explore.FailureAssertion)
	assert.True(t, plan.Equal(pinnedDeepQuorumPlan), "expected shrunk 3-fault plan %s, got %s", pinnedDeepQuorumPlan, plan)
	var expErr *explore.Error
	require.ErrorAs(t, err, &expErr)
	assert.False(t, expErr.Failures[0].ShrinkTruncated)
	assert.Greater(t, expErr.Failures[0].ShrinkRuns, 0)
}

func TestExploreAdapterBandit(t *testing.T) {
	base := snapshotGoroutines()
	t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

	_, err := explore.Check(t, deepConcurrentQuorumScenario,
		explore.WithStrategy(newBanditStrategy),
		explore.WithMaxFaults(4),
		explore.WithMaxPlans(80),
		explore.WithShrink(),
	)
	plan := assertReplaysFailure(t, err, deepConcurrentQuorumScenario, explore.FailureAssertion)
	assert.True(t, plan.Equal(pinnedDeepQuorumPlan), "expected shrunk 3-fault plan %s, got %s", pinnedDeepQuorumPlan, plan)
	var expErr *explore.Error
	require.ErrorAs(t, err, &expErr)
	assert.False(t, expErr.Failures[0].ShrinkTruncated)
	assert.Greater(t, expErr.Failures[0].ShrinkRuns, 0)
}

func TestExploreAdapterSwarm(t *testing.T) {
	t.Run("SNMPFailover", func(t *testing.T) {
		base := snapshotGoroutines()
		t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

		scenario := newSNMPFailoverScenario(t, 0, 0)
		_, err := explore.Check(t, scenario,
			explore.WithStrategy(explore.NewSwarmStrategy(42)),
			explore.WithMaxFaults(2),
			explore.WithShrink(),
		)
		plan := assertReplaysFailure(t, err, scenario, explore.FailureAssertion)
		// Any 1 primary drop + 1 backup drop (request or reply) is a minimal
		// 2-fault failover counterexample; Swarm may pick either direction.
		steps := plan.Steps()
		require.Len(t, steps, 2)
		var sawPrimary, sawBackup bool
		for _, st := range steps {
			assert.Equal(t, "drop", st.Action)
			assert.Equal(t, uint64(1), st.At)
			if strings.Contains(st.Site, "10.0.1.1:16100") {
				sawPrimary = true
			}
			if strings.Contains(st.Site, "10.0.1.2:16100") {
				sawBackup = true
			}
		}
		assert.True(t, sawPrimary && sawBackup, "expected 1 primary and 1 backup drop, got %s", plan)
		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		assert.False(t, expErr.Failures[0].ShrinkTruncated)
	})

	t.Run("DeepConcurrentQuorum", func(t *testing.T) {
		base := snapshotGoroutines()
		t.Cleanup(func() { checkNoLeakedGoroutines(t, base) })

		_, err := explore.Check(t, deepConcurrentQuorumScenario,
			explore.WithStrategy(explore.NewSwarmStrategy(42)),
			explore.WithMaxFaults(5),
			explore.WithMaxPlans(80),
			explore.WithShrink(),
		)
		plan := assertReplaysFailure(t, err, deepConcurrentQuorumScenario, explore.FailureAssertion)
		assert.Equal(t, 3, plan.Len())
		assert.True(t, plan.Equal(pinnedDeepQuorumPlan), "expected shrunk 3-fault plan %s, got %s", pinnedDeepQuorumPlan, plan)
		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		f := expErr.Failures[0]
		assert.False(t, f.ShrinkTruncated)
		assert.Greater(t, f.ShrinkRuns, 0)
	})
}

func assertReplaysFailure(t *testing.T, err error, scenario func(x *explore.T), wantKind explore.FailureKind) explore.Plan {
	t.Helper()
	require.Error(t, err)
	var expErr *explore.Error
	require.ErrorAs(t, err, &expErr)
	require.NotEmpty(t, expErr.Failures)
	f := expErr.Failures[0]
	assert.Equal(t, wantKind, f.Kind)
	assertReplayPlanFails(t, f.Plan, scenario, wantKind)
	return f.Plan
}

func assertReplayPlanFails(t *testing.T, plan explore.Plan, scenario func(x *explore.T), wantKind explore.FailureKind) {
	t.Helper()
	_, err := explore.Check(t, scenario, explore.WithReplay(plan))
	require.Error(t, err, "plan %s did not replay failure", plan)
	var expErr *explore.Error
	require.ErrorAs(t, err, &expErr)
	require.NotEmpty(t, expErr.Failures)
	assert.Equal(t, wantKind, expErr.Failures[0].Kind)
	assert.True(t, plan.Equal(expErr.Failures[0].Plan), "got plan %s, want %s", expErr.Failures[0].Plan, plan)
}

type captureRapidTB struct {
	name   string
	failed bool
}

func (c *captureRapidTB) Helper()               {}
func (c *captureRapidTB) Name() string          { return c.name }
func (c *captureRapidTB) Logf(string, ...any)   {}
func (c *captureRapidTB) Log(...any)            {}
func (c *captureRapidTB) Skipf(string, ...any)  {}
func (c *captureRapidTB) Skip(...any)           {}
func (c *captureRapidTB) SkipNow()              {}
func (c *captureRapidTB) Errorf(string, ...any) { c.failed = true }
func (c *captureRapidTB) Error(...any)          { c.failed = true }
func (c *captureRapidTB) Fatalf(string, ...any) { c.failed = true }
func (c *captureRapidTB) Fatal(...any)          { c.failed = true }
func (c *captureRapidTB) FailNow()              { c.failed = true }
func (c *captureRapidTB) Fail()                 { c.failed = true }
func (c *captureRapidTB) Failed() bool          { return c.failed }

func snapshotGoroutines() map[uint64]bool {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			ids := make(map[uint64]bool)
			for block := range strings.SplitSeq(string(buf[:n]), "\n\n") {
				if id, ok := parseTestGoroutineID(strings.TrimSpace(block)); ok {
					ids[id] = true
				}
			}
			return ids
		}
		buf = make([]byte, len(buf)*2)
	}
}

func checkNoLeakedGoroutines(t *testing.T, baseline map[uint64]bool) {
	t.Helper()
	var selfBuf [64]byte
	selfID, _ := parseTestGoroutineID(string(selfBuf[:runtime.Stack(selfBuf[:], false)]))
	ignored := []string{"os/signal.loop", "os/signal.signal_recv", "internal/fuzz.", "testing.(*M).Run", "testing.(*T).Run", "runtime.ensureSigM", "net._C2func"}
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		runtime.Gosched()
		buf := make([]byte, 64<<10)
		var n int
		for {
			n = runtime.Stack(buf, true)
			if n < len(buf) {
				break
			}
			buf = make([]byte, len(buf)*2)
		}
		var leaked []string
		for raw := range strings.SplitSeq(string(buf[:n]), "\n\n") {
			block := strings.TrimSpace(raw)
			if block == "" {
				continue
			}
			id, ok := parseTestGoroutineID(block)
			if !ok || id == selfID || baseline[id] || slices.ContainsFunc(ignored, func(sub string) bool { return strings.Contains(block, sub) }) {
				continue
			}
			leaked = append(leaked, block)
		}
		if len(leaked) == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("leaked goroutines:\n%s", strings.Join(leaked, "\n\n"))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func parseTestGoroutineID(block string) (uint64, bool) {
	rest, ok := strings.CutPrefix(block, "goroutine ")
	if !ok {
		return 0, false
	}
	idStr, _, ok := strings.Cut(rest, " ")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseUint(idStr, 10, 64)
	return id, err == nil
}
