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
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anishathalye/porcupine"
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

// A client that gets no reply cannot know whether its write took effect, so it
// sends the write again. The store must not run it twice: that would undo a
// write that another client has made since.
func TestRetryAfterLostReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet, servers := startCluster(t, 1, noMistake)
		leader := waitLeader(t, servers)
		target := serverHost(leader)
		alice, bob := vnet.NewHost(clientHost(0).String()), vnet.NewHost(clientHost(1).String())
		first := request{ID: "alice-1", Key: "key", Write: true, Value: "first"}
		second := request{ID: "bob-1", Key: "key", Write: true, Value: "second"}
		read := request{Key: "key"}

		// Only the direction of the reply is cut, and only once the connection is
		// open, so the request still arrives.
		conn, err := dial(t.Context(), alice, leader)
		require.NoError(t, err)
		vnet.SetPartition(target, alice.Addr(), true)
		_, result := exchange(t.Context(), conn, first)
		require.Equal(t, unknown, result)
		vnet.HealAll()

		value, result := send(t.Context(), bob, leader, read)
		require.Equal(t, done, result)
		require.Equal(t, "first", value, "the write without a reply was not committed")
		_, result = send(t.Context(), bob, leader, second)
		require.Equal(t, done, result)

		_, result = send(t.Context(), alice, leader, first)
		require.Equal(t, done, result)
		value, result = send(t.Context(), bob, leader, read)
		require.Equal(t, done, result)
		assert.Equal(t, "second", value, "the retry ran the write again")
	})
}

// simulate runs a cluster and its clients under random network faults and
// returns what the clients saw.
func simulate(t *testing.T, seed uint64, m mistake) (h *history) {
	synctest.Test(t, func(t *testing.T) {
		h = &history{start: time.Now()}
		vnet, servers := startCluster(t, seed, m)
		waitLeader(t, servers)

		ctx, stop := context.WithCancel(t.Context())
		var clients sync.WaitGroup
		defer func() {
			stop()
			clients.Wait()
		}()
		for i := range clientCount {
			clients.Go(func() { runClient(ctx, vnet, seed, i, h) })
		}

		rng := rand.New(rand.NewPCG(seed, 0))
		end := time.Now().Add(faultPhase)
		pause := func(limit time.Duration) {
			d := 500*time.Millisecond + time.Duration(rng.Int64N(int64(limit)))
			if remaining := time.Until(end); remaining > 0 {
				time.Sleep(min(d, remaining))
			}
		}
		for {
			pause(3 * time.Second)
			if !time.Now().Before(end) {
				break
			}
			if !h.breakNetwork(vnet, rng, servers, end) {
				break
			}
			pause(6 * time.Second)
			vnet.HealAll()
			h.endFault()
		}

		// A store that stops answering, or that only answers reads, is
		// linearizable too, so make sure that both work again after the faults.
		// The checker compares the value that is read.
		probe := newClient(vnet, seed, clientCount)
		assert.True(t, probe.do(t.Context(), h, request{ID: "recovery", Key: "recovery", Write: true, Value: "recovered"}, time.Now().Add(20*time.Second)),
			"no write succeeds after the network has healed")
		assert.True(t, probe.do(t.Context(), h, request{Key: "recovery"}, time.Now().Add(20*time.Second)),
			"no read succeeds after the network has healed")
	})
	return h
}

// breakNetwork cuts connections, mostly in the shapes that Jepsen uses. It
// reports whether a fault was applied before end.
func (h *history) breakNetwork(vnet *wiretest.Net, rng *rand.Rand, servers []*server, end time.Time) bool {
	order := rng.Perm(serverCount)
	nodes := make([]net.Addr, serverCount)
	for i, id := range order {
		nodes[i] = serverHost(id)
	}
	const middle = serverCount / 2
	// The last fault may have left an election behind.
	leaderAndOthers := func() (leader net.Addr, others []net.Addr, ok bool) {
		l := waitLeaderUntil(servers, end)
		if l < 0 || !time.Now().Before(end) {
			return nil, nil, false
		}
		for i := range serverCount {
			if i != l {
				others = append(others, serverHost(i))
			}
		}
		return serverHost(l), others, true
	}

	var fault string
	switch rng.IntN(6) {
	case 0:
		fault = "two halves"
		vnet.PartitionHalves(nodes[:middle], nodes[middle:])
	case 1:
		fault = "two halves with a bridge"
		vnet.PartitionBridge(nodes[middle], nodes[:middle], nodes[middle+1:])
	case 2:
		fault = "ring" // every server sees a majority, but no two see the same one
		vnet.PartitionMajoritiesRing(nodes...)
	case 3:
		fault = "leader alone" // clients still reach it
		leader, others, ok := leaderAndOthers()
		if !ok {
			return false
		}
		vnet.PartitionHalves([]net.Addr{leader}, others)
	case 4:
		fault = "leader hears no server"
		leader, others, ok := leaderAndOthers()
		if !ok {
			return false
		}
		for _, other := range others {
			vnet.SetPartition(other, leader, true)
		}
	case 5:
		// Replies on open connections are blocked until the partition heals or
		// the client times out, and new connections cannot be made.
		fault = "leader cannot reach clients"
		leader, _, ok := leaderAndOthers()
		if !ok {
			return false
		}
		for i := range clientCount {
			vnet.SetPartition(leader, clientHost(i), true)
		}
	}
	h.addFault(fault)
	return true
}

// runClient sends operations until ctx ends.
func runClient(ctx context.Context, vnet *wiretest.Net, seed uint64, id int, h *history) {
	c := newClient(vnet, seed, id)
	for n := 0; ctx.Err() == nil; n++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(c.rng.IntN(200)) * time.Millisecond):
		}
		req := request{
			ID:  fmt.Sprintf("%d-%d", id, n),
			Key: fmt.Sprintf("key%d", c.rng.IntN(3)),
		}
		if c.rng.IntN(2) == 0 {
			req.Write, req.Value = true, req.ID // every write has its own value
		}
		c.do(ctx, h, req, time.Now().Add(5*time.Second))
	}
}

type client struct {
	id     int
	dialer *wiretest.Host
	rng    *rand.Rand
	target int // the server that answered last
}

func newClient(vnet *wiretest.Net, seed uint64, id int) *client {
	rng := rand.New(rand.NewPCG(seed, uint64(id+1)))
	return &client{id: id, dialer: vnet.NewHost(clientHost(id).String()), rng: rng, target: rng.IntN(serverCount)}
}

// do records req in h and reports whether it succeeded. Like a real client, it
// tries other servers until deadline.
func (c *client) do(ctx context.Context, h *history, req request, deadline time.Time) bool {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	call := h.now()
	mayHaveRun := false
	for ctx.Err() == nil {
		value, result := send(ctx, c.dialer, c.target, req)
		if result == done {
			h.add(c.id, req, call, h.now(), value)
			return true
		}
		mayHaveRun = mayHaveRun || result == unknown
		c.target = c.rng.IntN(serverCount)
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(c.rng.IntN(100)) * time.Millisecond):
		}
	}
	if req.Write && mayHaveRun {
		// It can still take effect at any time.
		h.add(c.id, req, call, math.MaxInt64, "")
	}
	return false
}

// history is the record of a simulation.
type history struct {
	start time.Time

	mu     sync.Mutex
	last   int64
	ops    []porcupine.Operation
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
	h.ops = append(h.ops, porcupine.Operation{ClientId: client, Input: req, Call: call, Output: value, Return: end})
}

func (h *history) addFault(name string) {
	at := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.faults = append(h.faults, name)
	h.notes = append(h.notes, porcupine.Annotation{Tag: "network", Start: at, Description: name})
}

func (h *history) endFault() {
	at := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.notes) > 0 {
		h.notes[len(h.notes)-1].End = at
	}
}

// register is the specification: each key holds the value written last.
var register = porcupine.Model{
	Partition: func(ops []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range ops {
			key := op.Input.(request).Key
			byKey[key] = append(byKey[key], op)
		}
		partitions := make([][]porcupine.Operation, 0, len(byKey))
		for _, key := range slices.Sorted(maps.Keys(byKey)) {
			partitions = append(partitions, byKey[key])
		}
		return partitions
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
