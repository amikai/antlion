package examples_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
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

func TestRaftPartitionAndFailover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		servers := make([]*raft.Raft, 3)
		transports := make([]*raft.NetworkTransport, 3)
		defer func() {
			_ = vnet.Close()
			for i, r := range servers {
				if r != nil {
					assert.NoError(t, r.Shutdown().Error())
				}
				if transports[i] != nil {
					assert.NoError(t, transports[i].Close())
				}
			}
		}()

		for i := range servers {
			servers[i], transports[i] = raftStartServer(t, vnet, i+1)
		}

		vnet.Isolate(raftHost(3))
		first := raftWaitLeader(time.Minute, servers[:2]...)
		require.NotNil(t, first)
		leader := slices.Index(servers, first)

		for range 10 {
			require.NoError(t, first.Apply([]byte("command"), 0).Error())
		}
		require.NoError(t, first.Snapshot().Error())
		snapIndex := first.AppliedIndex()
		require.NotZero(t, snapIndex)
		require.Zero(t, servers[2].AppliedIndex())

		vnet.Rejoin(raftHost(3))
		for start := time.Now(); servers[2].AppliedIndex() < snapIndex && time.Since(start) < time.Minute; time.Sleep(100 * time.Millisecond) {
		}
		require.GreaterOrEqual(t, servers[2].AppliedIndex(), snapIndex)

		vnet.Isolate(raftHost(leader + 1))
		rest := []*raft.Raft{servers[1-leader], servers[2]}
		next := raftWaitLeader(time.Minute, rest...)
		require.NotNil(t, next)
		assert.NotEqual(t, first, next)
	})
}

func raftHost(i int) *net.IPAddr {
	return &net.IPAddr{IP: net.IPv4(10, 0, 0, byte(i))}
}

func raftStartServer(t *testing.T, vnet *wiretest.Net, i int) (*raft.Raft, *raft.NetworkTransport) {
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
	snaps := raft.NewInmemSnapshotStore()
	require.NoError(t, raft.BootstrapCluster(cfg, store, store, snaps, trans, cluster))
	r, err := raft.NewRaft(cfg, raftFSM{}, store, store, snaps, trans)
	require.NoError(t, err)
	return r, trans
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
