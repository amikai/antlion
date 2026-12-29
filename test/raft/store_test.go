package raft_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/testkit/wiretest"
)

const (
	raftPort  = 8300
	storePort = 80
)

// mistake is an error in the store that the checker has to find.
type mistake int

const (
	noMistake mistake = iota
	ackBeforeCommit
	readFromFollower
)

func serverHost(i int) *net.IPAddr { return &net.IPAddr{IP: net.IPv4(10, 0, 0, byte(i+1))} }
func clientHost(i int) *net.IPAddr { return &net.IPAddr{IP: net.IPv4(10, 0, 1, byte(i+1))} }

// request reads or writes a key.
type request struct {
	ID    string // the same when a client tries again
	Key   string
	Write bool
	Value string
}

type outcome int

const (
	done    outcome = iota
	failed          // without any effect
	unknown         // the request may have run, or may still run
)

type reply struct {
	Value   string
	Outcome outcome
}

// send sends req to a server and returns its reply.
func send(ctx context.Context, dialer *wiretest.Dialer, server int, req request) (value string, result outcome) {
	conn, err := dial(ctx, dialer, server)
	if err != nil {
		return "", failed
	}
	return exchange(ctx, conn, req)
}

func dial(ctx context.Context, dialer *wiretest.Dialer, server int) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return dialer.DialContext(ctx, "tcp", fmt.Sprintf("%v:%d", serverHost(server), storePort))
}

// exchange sends req on conn, waits for the reply, and closes conn.
func exchange(ctx context.Context, conn net.Conn, req request) (value string, result outcome) {
	defer conn.Close()
	ioDeadline := time.Now().Add(3 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(ioDeadline) {
		ioDeadline = d
	}
	if err := conn.SetDeadline(ioDeadline); err != nil {
		return "", failed
	}
	var r reply
	if json.NewEncoder(conn).Encode(req) != nil || json.NewDecoder(conn).Decode(&r) != nil {
		return "", unknown
	}
	return r.Value, r.Outcome
}

// startCluster starts all servers in the current synctest bubble and stops them
// when t ends.
func startCluster(t *testing.T, seed uint64, m mistake) (*wiretest.Net, []*server) {
	t.Helper()
	vnet := wiretest.NewNet(seed)
	vnet.SetStreamConfig(wiretest.StreamConfig{
		MinDelay:  time.Millisecond,
		MaxDelay:  20 * time.Millisecond,
		MaxJitter: 5 * time.Millisecond,
	})
	servers := make([]*server, serverCount)
	t.Cleanup(func() {
		assert.NoError(t, vnet.Close())
		for _, s := range servers {
			if s != nil {
				s.close(t)
			}
		}
	})
	for i := range servers {
		servers[i] = startServer(t, vnet, i, m)
	}
	return vnet, servers
}

// waitLeader returns the leader of the newest term. All servers must be
// connected. An old leader can take a moment to notice that it was replaced.
func waitLeader(t *testing.T, servers []*server) int {
	t.Helper()
	leader := waitLeaderUntil(servers, time.Now().Add(30*time.Second))
	require.GreaterOrEqual(t, leader, 0, "no leader within 30 seconds")
	return leader
}

func waitLeaderUntil(servers []*server, deadline time.Time) int {
	for {
		leader, newest := -1, uint64(0)
		for i, s := range servers {
			if term := s.raft.CurrentTerm(); s.raft.State() == raft.Leader && term > newest {
				leader, newest = i, term
			}
		}
		if leader >= 0 {
			return leader
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return -1
		}
		time.Sleep(min(50*time.Millisecond, remaining))
	}
}

// server is one replica of the store.
type server struct {
	raft    *raft.Raft
	trans   *raft.NetworkTransport
	ln      net.Listener
	data    *data
	mistake mistake
	wg      sync.WaitGroup

	mu        sync.Mutex
	readyTerm uint64 // the term in which the server has applied all older writes
}

func startServer(t *testing.T, vnet *wiretest.Net, i int, m mistake) *server {
	t.Helper()
	var cluster raft.Configuration
	for n := range serverCount {
		cluster.Servers = append(cluster.Servers, raft.Server{
			ID:      raft.ServerID(fmt.Sprint(n)),
			Address: raft.ServerAddress(fmt.Sprintf("%v:%d", serverHost(n), raftPort)),
		})
	}
	self := cluster.Servers[i]
	logger := hclog.NewNullLogger()
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  streamLayer{vnet.MustListen("tcp", string(self.Address)), vnet.Dialer(serverHost(i).String())},
		MaxPool: 3,
		// No pipelining: in raft v1.8.0, a pipeline that a partition has broken
		// can block Shutdown forever.
		MaxRPCsInFlight: 1,
		Timeout:         10 * time.Second,
		Logger:          logger,
	})
	cfg := raft.DefaultConfig()
	cfg.LocalID = self.ID
	cfg.Logger = logger
	store, snapshots := raft.NewInmemStore(), raft.NewDiscardSnapshotStore()
	require.NoError(t, raft.BootstrapCluster(cfg, store, store, snapshots, trans, cluster))

	s := &server{
		trans:   trans,
		ln:      vnet.MustListen("tcp", fmt.Sprintf("%v:%d", serverHost(i), storePort)),
		data:    &data{values: map[string]string{}, applied: map[string]bool{}},
		mistake: m,
	}
	var err error
	s.raft, err = raft.NewRaft(cfg, s.data, store, store, snapshots, trans)
	require.NoError(t, err)
	s.wg.Go(s.serve)
	return s
}

func (s *server) close(t *testing.T) {
	t.Helper()
	assert.NoError(t, s.ln.Close())
	assert.NoError(t, s.raft.Shutdown().Error())
	assert.NoError(t, s.trans.Close())
	s.wg.Wait()
}

func (s *server) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Go(func() {
			defer conn.Close()
			if conn.SetDeadline(time.Now().Add(5*time.Second)) != nil {
				return
			}
			var req request
			if json.NewDecoder(conn).Decode(&req) != nil {
				return
			}
			var r reply
			if req.Write {
				r.Outcome = s.write(req)
			} else {
				r.Value, r.Outcome = s.read(req.Key)
			}
			_ = json.NewEncoder(conn).Encode(r) // the client may be gone
		})
	}
}

func (s *server) write(req request) outcome {
	cmd, err := json.Marshal(req)
	if err != nil {
		return failed
	}
	future := s.raft.Apply(cmd, 2*time.Second)
	if s.mistake == ackBeforeCommit && s.raft.State() == raft.Leader {
		return done
	}
	switch err := future.Error(); {
	case err == nil:
		return done
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrEnqueueTimeout):
		return failed
	default:
		return unknown
	}
}

// read returns the value of key if this server is the leader, and stayed so
// until all writes that clients know of were in s.data.
func (s *server) read(key string) (string, outcome) {
	if s.mistake == readFromFollower {
		return s.data.get(key), done
	}
	term := s.raft.CurrentTerm()
	if err := s.catchUp(term); err != nil {
		return "", failed
	}
	if s.raft.VerifyLeader().Error() != nil || s.raft.CurrentTerm() != term {
		return "", failed
	}
	return s.data.get(key), done
}

// catchUp waits until a new leader has applied the writes of earlier leaders.
func (s *server) catchUp(term uint64) error {
	s.mu.Lock()
	ready := s.readyTerm == term
	s.mu.Unlock()
	if ready {
		return nil
	}
	if err := s.raft.Barrier(2 * time.Second).Error(); err != nil {
		return err
	}
	s.mu.Lock()
	s.readyTerm = max(s.readyTerm, term)
	s.mu.Unlock()
	return nil
}

// data is the state machine that raft replicates.
type data struct {
	mu      sync.Mutex
	values  map[string]string
	applied map[string]bool // IDs, so that a write sent twice runs once
}

func (d *data) Apply(l *raft.Log) any {
	var req request
	if err := json.Unmarshal(l.Data, &req); err != nil {
		panic(err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.applied[req.ID] {
		d.applied[req.ID] = true
		d.values[req.Key] = req.Value
	}
	return nil
}

func (d *data) get(key string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.values[key]
}

func (*data) Snapshot() (raft.FSMSnapshot, error) { return nil, errors.ErrUnsupported }
func (*data) Restore(io.ReadCloser) error         { return errors.ErrUnsupported }

// streamLayer connects a NetworkTransport to a virtual network.
type streamLayer struct {
	net.Listener
	dialer *wiretest.Dialer
}

func (s streamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.dialer.DialContext(ctx, "tcp", string(addr))
}
