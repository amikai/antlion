package examples_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	raftPort         = 8300
	raftSnapshotSize = 1 << 20
)

type raftStreamLayer struct {
	net.Listener
	dialer *wiretest.Dialer
}

func (s raftStreamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.dialer.DialContext(ctx, "tcp", string(addr))
}

type raftFSM struct{}

func (raftFSM) Apply(*raft.Log) any                 { return nil }
func (raftFSM) Snapshot() (raft.FSMSnapshot, error) { return raftFSM{}, nil }
func (raftFSM) Release()                            {}

func (raftFSM) Restore(r io.ReadCloser) error {
	_, err := io.Copy(io.Discard, r)
	return err
}

func (raftFSM) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(make([]byte, raftSnapshotSize)); err != nil {
		return err
	}
	return sink.Close()
}

type raftSnapshotStore struct {
	raft.SnapshotStore
	onWrite func(n int)
}

func (s raftSnapshotStore) Create(v raft.SnapshotVersion, index, term uint64, c raft.Configuration, ci uint64, tr raft.Transport) (raft.SnapshotSink, error) {
	sink, err := s.SnapshotStore.Create(v, index, term, c, ci, tr)
	return &raftSnapshotSink{SnapshotSink: sink, onWrite: s.onWrite}, err
}

type raftSnapshotSink struct {
	raft.SnapshotSink
	written int
	onWrite func(n int)
}

func (s *raftSnapshotSink) Write(p []byte) (int, error) {
	n, err := s.SnapshotSink.Write(p)
	s.written += n
	s.onWrite(s.written)
	return n, err
}

func raftHost(i int) *net.IPAddr {
	return &net.IPAddr{IP: net.IPv4(10, 0, 0, byte(i))}
}

func raftStartServer(t *testing.T, vnet *wiretest.Net, i int, onWrite func(n int)) *raft.Raft {
	t.Helper()
	var cluster raft.Configuration
	for n := 1; n <= 3; n++ {
		cluster.Servers = append(cluster.Servers, raft.Server{
			ID:      raft.ServerID(fmt.Sprint(n)),
			Address: raft.ServerAddress(fmt.Sprintf("%v:%d", raftHost(n), raftPort)),
		})
	}
	self := cluster.Servers[i-1]
	logger := hclog.NewNullLogger()
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  raftStreamLayer{vnet.MustListen("tcp", string(self.Address)), vnet.Dialer(raftHost(i).String())},
		MaxPool: 3,
		Timeout: 10 * time.Second,
		Logger:  logger,
	})
	cfg := raft.DefaultConfig()
	cfg.LocalID = self.ID
	cfg.Logger = logger
	cfg.TrailingLogs = 1
	store := raft.NewInmemStore()
	snaps := raftSnapshotStore{raft.NewInmemSnapshotStore(), onWrite}
	require.NoError(t, raft.BootstrapCluster(cfg, store, store, snaps, trans, cluster))
	r, err := raft.NewRaft(cfg, raftFSM{}, store, store, snaps, trans)
	require.NoError(t, err)
	return r
}

func raftWaitLeader(timeout time.Duration, servers ...*raft.Raft) *raft.Raft {
	for start := time.Now(); time.Since(start) < timeout; time.Sleep(100 * time.Millisecond) {
		for _, r := range servers {
			if r.State() == raft.Leader {
				return r
			}
		}
	}
	return nil
}

func TestRaftPartitionAndFailover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		defer time.Sleep(time.Minute)

		var leaderIdx atomic.Int32
		var isolateOnce sync.Once
		servers := make([]*raft.Raft, 3)
		for i := range servers {
			onSnapshot := func(int) {}
			if i == 2 {
				onSnapshot = func(received int) {
					if received >= raftSnapshotSize {
						isolateOnce.Do(func() {
							vnet.Isolate(raftHost(int(leaderIdx.Load()) + 1))
						})
					}
				}
			}
			servers[i] = raftStartServer(t, vnet, i+1, onSnapshot)
		}
		defer func() {
			vnet.Close()
			for _, r := range servers {
				assert.NoError(t, r.Shutdown().Error())
			}
		}()

		vnet.Isolate(raftHost(3))
		first := raftWaitLeader(time.Minute, servers[:2]...)
		require.NotNil(t, first)
		leader := slices.Index(servers, first)
		leaderIdx.Store(int32(leader))

		for range 10 {
			require.NoError(t, first.Apply([]byte("command"), 0).Error())
		}
		require.NoError(t, first.Snapshot().Error())
		require.Zero(t, servers[2].AppliedIndex())

		vnet.Rejoin(raftHost(3))
		time.Sleep(time.Minute)

		rest := []*raft.Raft{servers[1-leader], servers[2]}
		next := raftWaitLeader(time.Minute, rest...)
		require.NotNil(t, next)
		assert.NotEqual(t, first, next)
	})
}
