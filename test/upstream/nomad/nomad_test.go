package nomad_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/rpc"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/client"
	"github.com/hashicorp/nomad/client/config"
	"github.com/hashicorp/nomad/helper/pool"
	"github.com/hashicorp/nomad/nomad"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/raft"
	autopilot "github.com/hashicorp/raft-autopilot"
	"github.com/hashicorp/yamux"
)

type fakeStatusRPC struct {
	onRaftStats func()
}

func (f *fakeStatusRPC) Ping(_ *structs.GenericRequest, _ *struct{}) error {
	return nil
}

func (f *fakeStatusRPC) RaftStats(_ *structs.GenericRequest, reply *structs.RaftStats) error {
	if f.onRaftStats != nil {
		f.onRaftStats()
	}
	reply.LastTerm = 1
	reply.LastIndex = 1
	return nil
}

func serveNomadRPC(ln net.Listener, register func(*rpc.Server)) {
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleNomadConn(conn, register)
		}
	}()
}

func handleNomadConn(conn net.Conn, register func(*rpc.Server)) {
	defer conn.Close()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return
	}
	if pool.RPCType(buf[0]) != pool.RpcMultiplexV2 {
		return
	}
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	sess, err := yamux.Server(conn, cfg)
	if err != nil {
		return
	}
	defer sess.Close()
	srv := rpc.NewServer()
	register(srv)
	for {
		stream, err := sess.Accept()
		if err != nil {
			return
		}
		go func(st net.Conn) {
			defer st.Close()
			b := make([]byte, 1)
			if _, err := io.ReadFull(st, b); err != nil {
				return
			}
			if pool.RPCType(b[0]) != pool.RpcNomad {
				return
			}
			codec := pool.NewServerCodec(st)
			for {
				if err := srv.ServeRequest(codec); err != nil {
					return
				}
			}
		}(stream)
	}
}

// Exported StatsFetcher GoDoc states:
// "it also limits to a single in-flight RPC to any given server, so goroutines
// don't accumulate as we run the health check fairly frequently."
func TestNomadStatsFetcherInflightDeletedOnContextCancel(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/nomad v2.1.1 (https://github.com/hashicorp/nomad/issues/28908): StatsFetcher.Fetch deletes inflight entry on ctx cancellation while RPC goroutine is still running")
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	defer ln.Close()

	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	var inFlight, maxInFlight, totalCalls atomic.Int32
	entered := make(chan int32, 16)

	serveNomadRPC(ln, func(srv *rpc.Server) {
		_ = srv.RegisterName("Status", &fakeStatusRPC{
			onRaftStats: func() {
				cur := inFlight.Add(1)
				totalCalls.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				entered <- cur
				<-release
				inFlight.Add(-1)
			},
		})
	})

	yamuxCfg := yamux.DefaultConfig()
	yamuxCfg.LogOutput = io.Discard
	cp := pool.NewPool(hclog.NewNullLogger(), time.Minute, 10, nil, yamuxCfg, 2*time.Second)
	defer cp.Shutdown()

	sf := nomad.NewStatsFetcher(hclog.NewNullLogger(), cp, "global")
	servers := map[raft.ServerID]*autopilot.Server{
		"srv-1": {
			ID:      "srv-1",
			Name:    "srv-1",
			Address: raft.ServerAddress(ln.Addr().String()),
		},
	}

	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	_ = sf.Fetch(ctx1, servers)
	cancel1()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first Status.RaftStats never reached server")
	}

	for range 4 {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_ = sf.Fetch(ctx, servers)
		cancel()
	}

	time.Sleep(100 * time.Millisecond)

	gotTotal := totalCalls.Load()
	gotMax := maxInFlight.Load()
	releaseOnce.Do(func() { close(release) })

	if gotMax > 1 || gotTotal > 1 {
		t.Fatalf("StatsFetcher allowed %d total (%d concurrent) in-flight RPCs to the same server after ctx cancellation; expected 1", gotTotal, gotMax)
	}
}

type fakeNodeRPC struct {
	mu           sync.Mutex
	srvAddr      string
	maxQuerySeen []time.Duration
	onBlock      func() error
	regOnce      sync.Once
	regCh        chan struct{}
}

func (f *fakeNodeRPC) Register(_ *structs.NodeRegisterRequest, reply *structs.NodeUpdateResponse) error {
	reply.Index = 1
	reply.HeartbeatTTL = time.Minute
	reply.Servers = []*structs.NodeServerInfo{{RPCAdvertiseAddr: f.srvAddr}}
	if f.regCh != nil {
		f.regOnce.Do(func() { close(f.regCh) })
	}
	return nil
}

func (f *fakeNodeRPC) UpdateStatus(_ *structs.NodeUpdateStatusRequest, reply *structs.NodeUpdateResponse) error {
	reply.Index = 1
	reply.HeartbeatTTL = time.Minute
	reply.Servers = []*structs.NodeServerInfo{{RPCAdvertiseAddr: f.srvAddr}}
	return nil
}

func (f *fakeNodeRPC) Block(args *structs.GenericRequest, _ *struct{}) error {
	f.mu.Lock()
	f.maxQuerySeen = append(f.maxQuerySeen, args.MaxQueryTime)
	fn := f.onBlock
	f.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return structs.ErrNoLeader
}

func (f *fakeNodeRPC) snapshotMaxQueryTimes() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Duration, len(f.maxQuerySeen))
	copy(out, f.maxQuerySeen)
	return out
}

// Exported Config.RPCHoldTimeout GoDoc states:
// "RPCHoldTimeout is how long an RPC can be \"held\" before it is errored."
// Recursive retry in Client.rpc adds RPCHoldTimeout to deadline and grows
// MaxQueryTime unboundedly, and SetTimeToBlock(0) after expiry resets
// QueryOptions.TimeToBlock() to DefaultBlockingRPCQueryTime (300s).
func TestNomadClientRPCBlockingQueryDeadlineExtendsForever(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/nomad v2.1.1 (https://github.com/hashicorp/nomad/issues/28910): Client.rpc recursive blocking-query retry extends deadline indefinitely and SetTimeToBlock(0) resets to 300s")
	}

	t.Run("no_leader_grows_deadline_and_block_time", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
		defer ln.Close()

		var stopReturningErr atomic.Bool
		fake := &fakeNodeRPC{
			srvAddr: ln.Addr().String(),
			regCh:   make(chan struct{}),
			onBlock: func() error {
				if stopReturningErr.Load() {
					return errors.New("stop-non-retryable")
				}
				return structs.ErrNoLeader
			},
		}
		serveNomadRPC(ln, func(srv *rpc.Server) {
			_ = srv.RegisterName("Status", &fakeStatusRPC{})
			_ = srv.RegisterName("Node", fake)
			_ = srv.RegisterName("Test", fake)
		})

		cli, cleanup := client.TestRPCOnlyClient(t, func(c *config.Config) {
			c.RPCHoldTimeout = 80 * time.Millisecond
		}, ln.Addr(), nil)
		defer cleanup()

		select {
		case <-fake.regCh:
		case <-time.After(2 * time.Second):
			t.Fatal("client did not register with fake server")
		}
		time.Sleep(30 * time.Millisecond)

		const origBlock = 60 * time.Millisecond
		const hold = 80 * time.Millisecond
		const initialDeadline = origBlock + hold

		req := &structs.GenericRequest{
			QueryOptions: structs.QueryOptions{
				MinQueryIndex: 1,
				MaxQueryTime:  origBlock,
			},
		}
		var reply struct{}

		done := make(chan error, 1)
		start := time.Now()
		go func() {
			done <- cli.RPC("Test.Block", req, &reply)
		}()

		select {
		case err := <-done:
			elapsed := time.Since(start)
			seen := fake.snapshotMaxQueryTimes()
			if err == nil || err.Error() == "stop-non-retryable" {
				t.Fatalf("unexpected err=%v elapsed=%v seen=%v", err, elapsed, seen)
			}
			for _, d := range seen {
				if d > origBlock {
					t.Fatalf("MaxQueryTime grew above original %v: seen=%v", origBlock, seen)
				}
			}
		case <-time.After(450 * time.Millisecond):
			stopReturningErr.Store(true)
			select {
			case <-done:
			case <-time.After(1 * time.Second):
				t.Log("done did not exit within 1s after stopReturningErr")
			}
			seen := fake.snapshotMaxQueryTimes()
			t.Fatalf("Client.RPC blocking query did not return within 450ms (initial deadline %v = block %v + hold %v); attempts=%d maxQueryTimes=%v",
				initialDeadline, origBlock, hold, len(seen), seen)
		}
	})

	t.Run("expired_deadline_resets_block_time_to_300s", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
		defer ln.Close()

		var callNum atomic.Int32
		fake := &fakeNodeRPC{
			srvAddr: ln.Addr().String(),
			regCh:   make(chan struct{}),
			onBlock: func() error {
				if callNum.Add(1) == 1 {
					time.Sleep(100 * time.Millisecond)
					return structs.ErrNoLeader
				}
				return errors.New("stop-non-retryable")
			},
		}
		serveNomadRPC(ln, func(srv *rpc.Server) {
			_ = srv.RegisterName("Status", &fakeStatusRPC{})
			_ = srv.RegisterName("Node", fake)
			_ = srv.RegisterName("Test", fake)
		})

		cli, cleanup := client.TestRPCOnlyClient(t, func(c *config.Config) {
			c.RPCHoldTimeout = 40 * time.Millisecond
		}, ln.Addr(), nil)
		defer cleanup()

		select {
		case <-fake.regCh:
		case <-time.After(2 * time.Second):
			t.Fatal("client did not register with fake server")
		}
		time.Sleep(30 * time.Millisecond)

		const origBlock = 20 * time.Millisecond
		req := &structs.GenericRequest{
			QueryOptions: structs.QueryOptions{
				MinQueryIndex: 1,
				MaxQueryTime:  origBlock,
			},
		}
		var reply struct{}
		_ = cli.RPC("Test.Block", req, &reply)

		seen := fake.snapshotMaxQueryTimes()
		zeroQ := structs.QueryOptions{MinQueryIndex: 1, MaxQueryTime: 0}
		if len(seen) >= 2 && seen[1] == 0 {
			t.Fatalf("after deadline expired, retry sent MinQueryIndex=1 MaxQueryTime=0 (QueryOptions.TimeToBlock()=%v); seen=%v",
				zeroQ.TimeToBlock(), seen)
		}
	})
}

// Exported Config.RPCDialTimeout GoDoc states:
// "RPCDialTimeout is the timeout used when establishing new outbound RPC
// connections to peer servers. Defaults to 10s."
func TestNomadConnPoolGetNewConnSilentTLSHangsPastDialTimeout(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/nomad v2.1.1 (https://github.com/hashicorp/nomad/issues/28909): ConnPool.getNewConn ignores dialTimeout during TLS handshake and multiplex write")
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	defer ln.Close()

	var connsMu sync.Mutex
	var serverConns []net.Conn
	defer func() {
		connsMu.Lock()
		for _, c := range serverConns {
			_ = c.Close()
		}
		connsMu.Unlock()
	}()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if fc, ok := c.(*wiretest.FaultConn); ok {
				fc.Stall(wiretest.DirOutbound, true)
			}
			connsMu.Lock()
			serverConns = append(serverConns, c)
			connsMu.Unlock()
		}
	}()

	tlsWrap := func(_ string, conn net.Conn) (net.Conn, error) {
		tc := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: true,
			ServerName:         "server.global.nomad",
		})
		if err := tc.Handshake(); err != nil {
			tc.Close()
			return nil, err
		}
		return tc, nil
	}

	yamuxCfg := yamux.DefaultConfig()
	yamuxCfg.LogOutput = io.Discard
	const dialTimeout = 100 * time.Millisecond
	cp := pool.NewPool(hclog.NewNullLogger(), time.Minute, 10, tlsWrap, yamuxCfg, dialTimeout)
	defer cp.Shutdown()

	addr := ln.Addr()
	errCh := make(chan error, 2)
	for range 2 {
		go func() {
			var reply structs.RaftStats
			errCh <- cp.RPC("global", addr, "Status.RaftStats", &structs.GenericRequest{}, &reply)
		}()
	}

	deadline := time.After(400 * time.Millisecond)
	got := 0
	for got < 2 {
		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected timeout error from silent TLS peer, got nil")
			}
			got++
		case <-deadline:
			connsMu.Lock()
			for _, c := range serverConns {
				_ = c.Close()
			}
			connsMu.Unlock()
			t.Fatalf("ConnPool.RPC hung past 400ms (dialTimeout=%v); only %d/2 callers returned", dialTimeout, got)
		}
	}
}
