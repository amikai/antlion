package tikv_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type fakePDClient struct {
	pd.Client
	clusterID uint64
	mu        sync.Mutex
	stores    map[uint64]*metapb.Store
	region    *router.Region
	ts        atomic.Int64
}

func (p *fakePDClient) WithCallerComponent(caller.Component) pd.Client { return p }
func (p *fakePDClient) GetClusterID(context.Context) uint64            { return p.clusterID }
func (p *fakePDClient) Close()                                         {}
func (p *fakePDClient) GetTS(context.Context) (int64, int64, error) {
	return p.ts.Add(10000), 0, nil
}
func (p *fakePDClient) GetGCStatesClient(uint32) gc.GCStatesClient { return fakeGCClient{} }
func (p *fakePDClient) GetStore(_ context.Context, storeID uint64, _ ...opt.GetStoreOption) (*metapb.Store, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stores[storeID], nil
}
func (p *fakePDClient) GetAllStores(context.Context, ...opt.GetStoreOption) ([]*metapb.Store, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*metapb.Store, 0, len(p.stores))
	for _, s := range p.stores {
		out = append(out, s)
	}
	return out, nil
}
func (p *fakePDClient) GetRegion(_ context.Context, _ []byte, _ ...opt.GetRegionOption) (*router.Region, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.region, nil
}
func (p *fakePDClient) GetRegionByID(_ context.Context, _ uint64, _ ...opt.GetRegionOption) (*router.Region, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.region, nil
}

type fakeGCClient struct{ gc.GCStatesClient }

func (fakeGCClient) GetGCState(context.Context, ...gc.GCStatesAPIOption) (gc.GCState, error) {
	return gc.GCState{}, nil
}

type wireRPCClient struct {
	host *wiretest.Host
}

func (c *wireRPCClient) Close() error                              { return nil }
func (c *wireRPCClient) CloseAddr(string) error                    { return nil }
func (c *wireRPCClient) SetEventListener(tikv.ClientEventListener) {}
func (c *wireRPCClient) SendRequestAsync(_ context.Context, _ string, _ *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	cb.Invoke(nil, errors.New("not implemented"))
}

func (c *wireRPCClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type != tikvrpc.CmdResolveLock {
		return nil, errors.New("unexpected command")
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := c.host.DialContext(rctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if dl, ok := rctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(req.ClusterId))
	if _, err := conn.Write(hdr[:]); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, err
	}
	return &tikvrpc.Response{
		Resp: &kvrpcpb.ResolveLockResponse{},
	}, nil
}

func startResolveServer(ln net.Listener, handler func(conn net.Conn, clusterID uint32)) func() {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				var hdr [4]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil {
					return
				}
				handler(conn, binary.BigEndian.Uint32(hdr[:]))
			}()
		}
	}()
	return func() {
		_ = ln.Close()
		wg.Wait()
	}
}

// Public interface tikv.Client.SendRequest(ctx, addr, req, timeout) targets
// the specified store address addr.
//
// Because reqCollapse shares a package-global singleflight.Group keyed only by
// regionID-startVersion-isAsync (omitting addr, ForwardedHost, ClusterId, and
// CommitVersion) and detaches calls with context.Background() and
// ReadTimeoutShort (30s), a retry to healthy store 2 after timing out against
// silent store 1 joins the hung call and never contacts store 2.
func TestTiKVReqCollapseCrossStoreSilentLeader(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in tikv/client-go bc42b92, not reported yet: reqCollapse shares a global singleflight key omitting addr/ClusterId/ForwardedHost/CommitVersion and detaches calls for 30s")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		store1Ln := vnet.MustListen("tcp", "10.0.1.1:20160")
		store2Ln := vnet.MustListen("tcp", "10.0.1.2:20160")

		var store1Hits, store2Hits atomic.Int32
		stop1 := startResolveServer(store1Ln, func(conn net.Conn, _ uint32) {
			store1Hits.Add(1)
			_, _ = io.Copy(io.Discard, conn)
		})
		defer stop1()

		stop2 := startResolveServer(store2Ln, func(conn net.Conn, clusterID uint32) {
			store2Hits.Add(1)
			var hdr [4]byte
			binary.BigEndian.PutUint32(hdr[:], clusterID)
			_, _ = conn.Write(hdr[:])
		})
		defer stop2()

		cliHost := vnet.NewHost("10.0.0.10")
		pdCli := &fakePDClient{
			clusterID: 1,
			stores: map[uint64]*metapb.Store{
				1: {Id: 1, Address: "10.0.1.1:20160"},
				2: {Id: 2, Address: "10.0.1.2:20160"},
			},
		}
		store, err := tikv.NewTestTiKVStore(&wireRPCClient{host: cliHost}, pdCli, nil, nil, 0)
		if err != nil {
			t.Fatalf("NewTestTiKVStore: %v", err)
		}
		defer store.Close()

		makeReq := func() *tikvrpc.Request {
			r := tikvrpc.NewRequest(tikvrpc.CmdResolveLock, &kvrpcpb.ResolveLockRequest{
				StartVersion:  100,
				CommitVersion: 0,
			})
			r.RegionId = 1
			r.ClusterId = 1
			return r
		}

		_, errA := store.GetTiKVClient().SendRequest(context.Background(), "10.0.1.1:20160", makeReq(), 200*time.Millisecond)
		if !errors.Is(errA, context.DeadlineExceeded) {
			t.Fatalf("caller A expected DeadlineExceeded from silent store 1, got %v", errA)
		}

		_, errB := store.GetTiKVClient().SendRequest(context.Background(), "10.0.1.2:20160", makeReq(), 200*time.Millisecond)
		if errB != nil {
			t.Errorf("caller B to healthy store 2 failed (store1Hits=%d store2Hits=%d): %v",
				store1Hits.Load(), store2Hits.Load(), errB)
		}
		if store2Hits.Load() != 1 {
			t.Errorf("expected store 2 to receive 1 request, got %d (store1Hits=%d)",
				store2Hits.Load(), store1Hits.Load())
		}

		time.Sleep(tikv.ReadTimeoutShort + time.Second)
	})
}

// Public LockResolver.ResolveLocksForRead returns ignoreLocks for locks whose
// transaction can be ignored (rolled back), and public TxnStatus.IsRolledBack()
// requires s.ttl == 0 && s.commitTS == 0.
//
// After checkAllSecondaries determines an expired async-commit transaction's
// outcome, resolveAsyncCommitLock leaves status.ttl non-zero (regression from
// PR #1629). Rolled-back transactions fail IsRolledBack() and
// StatusCacheable(), so ResolveLocksForRead omits them from IgnoreLocks and
// re-queries TiKV on every encounter.
func TestTiKVResolveAsyncCommitStatusTTLCleared(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in tikv/client-go bc42b92, not reported yet: resolveAsyncCommitLock leaves status.ttl non-zero after checkAllSecondaries finishes")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		storeLn := vnet.MustListen("tcp", "10.0.2.1:20160")
		var checkTxnCalls atomic.Int32
		stop := startResolveServer(storeLn, func(conn net.Conn, clusterID uint32) {
			var hdr [4]byte
			binary.BigEndian.PutUint32(hdr[:], clusterID)
			_, _ = conn.Write(hdr[:])
		})
		defer stop()

		cliHost := vnet.NewHost("10.0.0.20")
		r := &metapb.Region{
			Id:          1,
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
			Peers:       []*metapb.Peer{{Id: 11, StoreId: 1}},
		}
		pdCli := &fakePDClient{
			clusterID: 1,
			stores:    map[uint64]*metapb.Store{1: {Id: 1, Address: "10.0.2.1:20160"}},
			region:    &router.Region{Meta: r, Leader: r.Peers[0]},
		}
		pdCli.ts.Store(10_000)

		store, err := tikv.NewTestTiKVStore(&asyncCommitWireClient{
			host:          cliHost,
			checkTxnCalls: &checkTxnCalls,
		}, pdCli, nil, nil, 0)
		if err != nil {
			t.Fatalf("NewTestTiKVStore: %v", err)
		}
		defer store.Close()

		lr := store.GetLockResolver()
		lockTS := oracle.ComposeTS(1000, 0)
		lock := &txnlock.Lock{
			Key:            []byte("k2"),
			Primary:        []byte("k1"),
			TxnID:          lockTS,
			TTL:            3000,
			LockType:       kvrpcpb.Op_Put,
			UseAsyncCommit: true,
		}

		bo := retry.NewBackoffer(context.Background(), 5000)
		_, ignoreLocks, _, err := lr.ResolveLocksForRead(bo, oracle.ComposeTS(11_000, 0), []*txnlock.Lock{lock}, false)
		if err != nil {
			t.Fatalf("ResolveLocksForRead rollback case: %v", err)
		}
		if len(ignoreLocks) != 1 || ignoreLocks[0] != lockTS {
			t.Errorf("rolled-back async-commit lock missing from IgnoreLocks: got %v, want [%d]", ignoreLocks, lockTS)
		}

		prevChecks := checkTxnCalls.Load()
		bo2 := retry.NewBackoffer(context.Background(), 5000)
		if _, _, _, err := lr.ResolveLocksForRead(bo2, oracle.ComposeTS(11_000, 0), []*txnlock.Lock{lock}, false); err != nil {
			t.Fatalf("ResolveLocksForRead rollback case 2: %v", err)
		}
		if got := checkTxnCalls.Load(); got != prevChecks {
			t.Errorf("expected rolled-back async-commit status to be cached (CheckTxnStatus calls stayed %d), got %d", prevChecks, got)
		}
	})
}

type asyncCommitWireClient struct {
	host          *wiretest.Host
	checkTxnCalls *atomic.Int32
}

func (c *asyncCommitWireClient) Close() error                              { return nil }
func (c *asyncCommitWireClient) CloseAddr(string) error                    { return nil }
func (c *asyncCommitWireClient) SetEventListener(tikv.ClientEventListener) {}
func (c *asyncCommitWireClient) SendRequestAsync(_ context.Context, _ string, _ *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	cb.Invoke(nil, errors.New("not implemented"))
}

func (c *asyncCommitWireClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := c.host.DialContext(rctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var hdr [4]byte
	if _, err := conn.Write(hdr[:]); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, err
	}
	switch req.Type {
	case tikvrpc.CmdCheckTxnStatus:
		c.checkTxnCalls.Add(1)
		in := req.CheckTxnStatus()
		return &tikvrpc.Response{
			Resp: &kvrpcpb.CheckTxnStatusResponse{
				LockTtl: 3000,
				Action:  kvrpcpb.Action_NoAction,
				LockInfo: &kvrpcpb.LockInfo{
					Key:            in.PrimaryKey,
					PrimaryLock:    in.PrimaryKey,
					LockVersion:    in.LockTs,
					LockTtl:        3000,
					UseAsyncCommit: true,
					MinCommitTs:    in.LockTs + 100,
					Secondaries:    [][]byte{[]byte("k2")},
				},
			},
		}, nil
	case tikvrpc.CmdCheckSecondaryLocks:
		return &tikvrpc.Response{
			Resp: &kvrpcpb.CheckSecondaryLocksResponse{
				Locks:    nil,
				CommitTs: 0,
			},
		}, nil
	case tikvrpc.CmdResolveLock:
		return &tikvrpc.Response{Resp: &kvrpcpb.ResolveLockResponse{}}, nil
	default:
		return nil, errors.New("unexpected rpc")
	}
}
