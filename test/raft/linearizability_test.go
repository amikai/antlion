// Package raft_test checks a replicated key-value store the way Jepsen does:
// clients read and write while the network breaks, and a checker decides
// whether what they saw is possible in a store that has only one copy of the
// data. All servers run in one process on a wiretest.Net, so a minute of faults
// takes about a second.
package raft_test

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/testkit/wiretest"
)

const (
	serverCount = 5
	clientCount = 5
	faultPhase  = time.Minute
)

func TestLinearizable(t *testing.T) {
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			h := simulate(t, seed, noMistake)
			t.Logf("%d operations during %q", len(h.ops), h.faults)
			if !h.linearizable(t) {
				t.Errorf("no order of the operations explains the results; see %s", h.draw(t))
			}
		})
	}
}

// Without this test, a checker that accepts everything would go unnoticed.
func TestCheckerFindsMistakes(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mistake mistake
	}{
		{"write acknowledged before it is committed", ackBeforeCommit},
		{"read from any server", readFromFollower},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// A single seed can miss a mistake, 20 in a row do not.
			for seed := range uint64(20) {
				if !simulate(t, seed, tt.mistake).linearizable(t) {
					t.Logf("found with seed %d", seed)
					return
				}
			}
			t.Error("not found with 20 seeds")
		})
	}
}

// simulate runs a cluster and its clients under random network faults and
// returns what the clients saw.
func simulate(t *testing.T, seed uint64, m mistake) (h *history) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(seed)
		defer time.Sleep(time.Minute) // lets the goroutines of the transports end
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:  time.Millisecond,
			MaxDelay:  20 * time.Millisecond,
			MaxJitter: 5 * time.Millisecond,
		})

		h = &history{start: time.Now()}
		servers := make([]*server, serverCount)
		for i := range servers {
			servers[i] = startServer(t, vnet, i, m)
		}
		defer func() {
			for _, s := range servers {
				assert.NoError(t, s.ln.Close())
				assert.NoError(t, s.raft.Shutdown().Error())
			}
		}()
		time.Sleep(5 * time.Second) // the first election

		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var clients sync.WaitGroup
		for i := range clientCount {
			clients.Go(func() { runClient(ctx, vnet, seed, i, h) })
		}

		rng := rand.New(rand.NewPCG(seed, 0))
		pause := func(limit time.Duration) {
			time.Sleep(500*time.Millisecond + time.Duration(rng.Int64N(int64(limit))))
		}
		for start := time.Now(); time.Since(start) < faultPhase; {
			pause(3 * time.Second)
			h.breakNetwork(vnet, rng, servers)
			pause(6 * time.Second)
			vnet.HealAll()
		}

		// A store that stops answering is linearizable too, so make sure that it
		// works again after the faults.
		time.Sleep(15 * time.Second)
		before := h.succeeded()
		time.Sleep(5 * time.Second)
		assert.Greater(t, h.succeeded(), before, "no operation succeeds after the network has healed")

		stop()
		clients.Wait()
		time.Sleep(30 * time.Second) // requests that clients gave up on
	})
	return h
}

// breakNetwork cuts connections in one of the shapes that Jepsen uses.
func (h *history) breakNetwork(vnet *wiretest.Net, rng *rand.Rand, servers []*server) {
	leader := max(0, slices.IndexFunc(servers, func(s *server) bool { return s.raft.State() == raft.Leader }))
	order := rng.Perm(serverCount) // position of each server
	const middle = serverCount / 2
	// keep cuts every link between servers for which connected is false.
	keep := func(connected func(from, to int) bool) {
		for from := range serverCount {
			for to := range serverCount {
				if from != to && !connected(from, to) {
					vnet.SetPartition(serverHost(from), serverHost(to), true)
				}
			}
		}
	}

	var fault string
	switch rng.IntN(6) {
	case 0:
		fault = "two halves"
		keep(func(from, to int) bool { return (order[from] < middle) == (order[to] < middle) })
	case 1:
		fault = "two halves with a bridge"
		keep(func(from, to int) bool {
			return order[from] == middle || order[to] == middle || (order[from] < middle) == (order[to] < middle)
		})
	case 2:
		fault = "ring" // every server sees a majority, but no two see the same one
		keep(func(from, to int) bool {
			d := (order[from] - order[to] + serverCount) % serverCount
			return min(d, serverCount-d) == 1
		})
	case 3:
		fault = "leader alone" // clients still reach it
		keep(func(from, to int) bool { return from != leader && to != leader })
	case 4:
		fault = "leader hears no server"
		keep(func(_, to int) bool { return to != leader })
	case 5:
		fault = "replies of the leader lost"
		for i := range clientCount {
			vnet.SetPartition(serverHost(leader), clientHost(i), true)
		}
	}
	h.addFault(fault)
}

// runClient sends operations until ctx ends. Like a real client, it tries
// another server when an operation fails.
func runClient(ctx context.Context, vnet *wiretest.Net, seed uint64, client int, h *history) {
	rng := rand.New(rand.NewPCG(seed, uint64(client+1)))
	dialer := vnet.Dialer(clientHost(client).String())
	target := rng.IntN(serverCount)
	for n := 0; ctx.Err() == nil; n++ {
		time.Sleep(time.Duration(rng.IntN(200)) * time.Millisecond)
		req := request{
			ID:  fmt.Sprintf("%d-%d", client, n),
			Key: fmt.Sprintf("key%d", rng.IntN(3)),
		}
		if rng.IntN(2) == 0 {
			req.Write, req.Value = true, req.ID // every write has its own value
		}

		call := h.now()
		result, mayHaveRun := failed, false
		var value string
		for range 8 {
			value, result = send(dialer, target, req)
			if result == done {
				break
			}
			mayHaveRun = mayHaveRun || result == unknown
			target = rng.IntN(serverCount)
			time.Sleep(time.Duration(rng.IntN(100)) * time.Millisecond)
		}
		switch {
		case result == done:
			h.add(client, req, call, h.now(), value)
		case req.Write && mayHaveRun:
			// It can still take effect at any time.
			h.add(client, req, call, math.MaxInt64, value)
		}
	}
}

// history is the record of a simulation.
type history struct {
	start time.Time

	mu     sync.Mutex
	last   int64
	ops    []porcupine.Operation
	done   int
	faults []string
	notes  []porcupine.Annotation
}

// now returns the virtual time since the start. Many things happen at the same
// virtual instant, so it adds a nanosecond where needed to keep their order.
func (h *history) now() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = max(h.last+1, int64(time.Since(h.start)))
	return h.last
}

func (h *history) add(client int, req request, call, end int64, value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if end != math.MaxInt64 {
		h.done++
	}
	h.ops = append(h.ops, porcupine.Operation{ClientId: client, Input: req, Call: call, Output: value, Return: end})
}

func (h *history) succeeded() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.done
}

func (h *history) addFault(name string) {
	at := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.faults = append(h.faults, name)
	h.notes = append(h.notes, porcupine.Annotation{Tag: "network", Start: at, Description: name})
}

// register is the specification: each key holds the value written last.
var register = porcupine.Model{
	Partition: func(ops []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range ops {
			key := op.Input.(request).Key
			byKey[key] = append(byKey[key], op)
		}
		return slices.Collect(maps.Values(byKey))
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		if req := input.(request); req.Write {
			return true, req.Value
		}
		return output == state, state
	},
	DescribeOperation: func(input, output any) string {
		if req := input.(request); req.Write {
			return fmt.Sprintf("write %s = %s", req.Key, req.Value)
		}
		return fmt.Sprintf("read %s: %q", input.(request).Key, output)
	},
}

func (h *history) linearizable(t *testing.T) bool {
	t.Helper()
	result := porcupine.CheckOperationsTimeout(register, h.ops, time.Minute)
	require.NotEqual(t, porcupine.Unknown, result, "the check takes too long")
	return result == porcupine.Ok
}

// draw writes a picture of the history and returns its path. Run the test with
// -artifacts to keep it.
func (h *history) draw(t *testing.T) string {
	t.Helper()
	_, info := porcupine.CheckOperationsVerbose(register, h.ops, time.Minute)
	info.AddAnnotations(h.notes)
	path := filepath.Join(t.ArtifactDir(), "history.html")
	require.NoError(t, porcupine.VisualizePath(register, info, path))
	return path
}
