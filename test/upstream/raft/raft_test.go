package raft_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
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
	raftPort     = 8300
	snapshotSize = 1 << 20
)

// streamLayer connects a NetworkTransport to a virtual network.
type streamLayer struct {
	net.Listener
	vnet *wiretest.Net
	ip   string
}

func (s streamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.vnet.DialFromContext(ctx, "tcp", s.ip+":0", string(addr))
}

// fsm has no state. Its snapshot is snapshotSize bytes long.
type fsm struct{}

func (fsm) Apply(*raft.Log) any                 { return nil }
func (fsm) Snapshot() (raft.FSMSnapshot, error) { return fsm{}, nil }
func (fsm) Release()                            {}

func (fsm) Restore(r io.ReadCloser) error {
	_, err := io.Copy(io.Discard, r)
	return err
}

func (fsm) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(make([]byte, snapshotSize)); err != nil {
		return err
	}
	return sink.Close()
}

// snapshotStore calls onWrite with the number of bytes of each snapshot that
// the server has received or written so far.
type snapshotStore struct {
	raft.SnapshotStore
	onWrite func(n int)
}

func (s snapshotStore) Create(v raft.SnapshotVersion, index, term uint64, c raft.Configuration, ci uint64, tr raft.Transport) (raft.SnapshotSink, error) {
	sink, err := s.SnapshotStore.Create(v, index, term, c, ci, tr)
	return &snapshotSink{SnapshotSink: sink, onWrite: s.onWrite}, err
}

type snapshotSink struct {
	raft.SnapshotSink
	written int
	onWrite func(n int)
}

func (s *snapshotSink) Write(p []byte) (int, error) {
	n, err := s.SnapshotSink.Write(p)
	s.written += n
	s.onWrite(s.written)
	return n, err
}

func host(i int) *net.IPAddr { return &net.IPAddr{IP: net.IPv4(10, 0, 0, byte(i))} }

// startServer starts server number i of three on 10.0.0.i with DefaultConfig
// and a transport timeout of 10 seconds.
func startServer(t *testing.T, vnet *wiretest.Net, i int, onWrite func(n int)) *raft.Raft {
	t.Helper()
	var cluster raft.Configuration
	for n := 1; n <= 3; n++ {
		cluster.Servers = append(cluster.Servers, raft.Server{
			ID:      raft.ServerID(fmt.Sprint(n)),
			Address: raft.ServerAddress(fmt.Sprintf("%v:%d", host(n), raftPort)),
		})
	}
	self := cluster.Servers[i-1]
	logger := hclog.NewNullLogger()
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  streamLayer{vnet.MustListen("tcp", string(self.Address)), vnet, host(i).String()},
		MaxPool: 3,
		Timeout: 10 * time.Second,
		Logger:  logger,
	})
	cfg := raft.DefaultConfig()
	cfg.LocalID = self.ID
	cfg.Logger = logger
	cfg.TrailingLogs = 1 // a server that was away needs the snapshot
	store := raft.NewInmemStore()
	snaps := snapshotStore{raft.NewInmemSnapshotStore(), onWrite}
	require.NoError(t, raft.BootstrapCluster(cfg, store, store, snaps, trans, cluster))
	r, err := raft.NewRaft(cfg, fsm{}, store, store, snaps, trans)
	require.NoError(t, err)
	return r
}

// waitLeader returns the server among servers that becomes the leader within
// timeout, or nil.
func waitLeader(timeout time.Duration, servers ...*raft.Raft) *raft.Raft {
	for start := time.Now(); time.Since(start) < timeout; time.Sleep(100 * time.Millisecond) {
		for _, r := range servers {
			if r.State() == raft.Leader {
				return r
			}
		}
	}
	return nil
}

// NetworkTransportConfig.Timeout "is used to apply I/O deadlines. For
// InstallSnapshot, we multiply the timeout by (SnapshotSize / TimeoutScale)",
// and the README says that a cluster of three "can tolerate a single node
// failure". Only the sender of a snapshot sets a deadline. The receiver reads
// it without one, on the goroutine that also answers vote requests. If the
// leader falls silent in the middle of a snapshot, that server cannot vote, so
// the two servers that are left do not elect a leader.
func TestRaftLeaderSilentDuringSnapshot(t *testing.T) {
	for _, tt := range []struct {
		name     string
		silentAt int // bytes of the snapshot that have arrived by then
	}{
		{"after the snapshot", snapshotSize},
		{"during the snapshot", snapshotSize / 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.silentAt < snapshotSize && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in hashicorp/raft v1.8.0, https://github.com/hashicorp/raft/issues/779: a follower that receives a snapshot from a silent leader cannot vote")
			}
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				defer time.Sleep(time.Minute) // lets the goroutines of the transports end

				var leader int // index in servers, set before server 3 comes back
				servers := make([]*raft.Raft, 3)
				for i := range servers {
					onSnapshot := func(int) {}
					if i == 2 {
						onSnapshot = func(received int) {
							if received >= tt.silentAt {
								vnet.Isolate(host(leader + 1))
							}
						}
					}
					servers[i] = startServer(t, vnet, i+1, onSnapshot)
				}
				defer func() {
					vnet.Close() // ends the read that has no deadline
					for _, r := range servers {
						assert.NoError(t, r.Shutdown().Error())
					}
				}()

				// Server 3 is away while the leader compacts its log into a snapshot.
				vnet.Isolate(host(3))
				first := waitLeader(time.Minute, servers[:2]...)
				require.NotNil(t, first)
				leader = slices.Index(servers, first)
				for range 10 {
					require.NoError(t, first.Apply([]byte("command"), 0).Error())
				}
				require.NoError(t, first.Snapshot().Error())
				require.Zero(t, servers[2].AppliedIndex())

				// It comes back and gets the snapshot. The leader falls silent once
				// silentAt bytes have arrived.
				vnet.Rejoin(host(3))
				time.Sleep(time.Minute)

				// Elections take a few seconds, and the timeout for a snapshot of
				// this size is 40 seconds.
				rest := []*raft.Raft{servers[1-leader], servers[2]}
				assert.NotNil(t, waitLeader(10*time.Minute, rest...),
					"two of three servers are up and connected, but elect no leader within 10 minutes")
			})
		})
	}
}

// Future documents that Error "blocks until the future arrives and then
// returns the error status", and names ErrRaftShutdown as one of its errors.
// VerifyLeader puts its request into a buffered channel. Once the server is
// shut down, nobody reads that channel, and Error never returns. A program
// that lets its reads finish before it exits then does not exit.
func TestRaftVerifyLeaderDuringShutdown(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/raft v1.8.0, not reported yet: VerifyLeader blocks forever when the server shuts down")
	}
	// No synctest: the blocked goroutines would keep the bubble from ending.
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	servers := make([]*raft.Raft, 3)
	for i := range servers {
		servers[i] = startServer(t, vnet, i+1, func(int) {})
	}
	leader := waitLeader(time.Minute, servers...)
	require.NotNil(t, leader)
	for _, r := range servers {
		require.NoError(t, r.Shutdown().Error())
	}

	// Whether one call blocks is up to a select with two ready cases, so try a
	// few.
	const calls = 20
	errs := make(chan error, calls)
	for range calls {
		go func() { errs <- leader.VerifyLeader().Error() }()
	}
	timeout := time.After(5 * time.Second)
	for returned := range calls {
		select {
		case err := <-errs:
			require.ErrorIs(t, err, raft.ErrRaftShutdown)
		case <-timeout:
			t.Fatalf("%d of %d calls of VerifyLeader are still blocked 5s after Shutdown", calls-returned, calls)
		}
	}
}
