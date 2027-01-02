package dskit_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest/explore"
	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/kv/codec"
	"github.com/grafana/dskit/kv/memberlist"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
)

type staticDNS struct{}

func (staticDNS) Resolve(context.Context, []string) error { return nil }
func (staticDNS) Addresses() []string                     { return nil }

type noopFlush struct{}

func (noopFlush) Flush()                            {}
func (noopFlush) TransferOut(context.Context) error { return ring.ErrTransferDisabled }

func newDefaultKVConfig(c codec.Codec) memberlist.KVConfig {
	var cfg memberlist.KVConfig
	flagext.DefaultValues(&cfg)
	cfg.TCPTransport = memberlist.TCPTransportConfig{BindAddrs: []string{"127.0.0.1"}}
	cfg.Codecs = []codec.Codec{c}
	cfg.GossipInterval = 100 * time.Millisecond
	cfg.PushPullInterval = 5 * time.Second
	cfg.ReceivedMessagesQueueSize = 16
	cfg.ProcessedMessagesQueueSize = 16
	cfg.GossipNodes = 1
	cfg.RetransmitMult = 2
	cfg.ClusterLabelVerificationDisabled = true
	return cfg
}

// grafana/dskit memberlist.KV.WatchKey GoDoc
// (kv/memberlist/memberlist_client.go:1099-1102):
// "WatchKey watches for value changes for given key. If the key exists, 'f'
// function is first called with its current value. When value changes, 'f'
// function is called with the latest value."
//
// In mergeValueForKey (kv/memberlist/memberlist_client.go:2016-2021 at
// 89b1f36eeaa7), when merging an expired LEFT tombstone, result.RemoveTombstones
// mutates m.store[key] in place, change.RemoveTombstones empties change, and
// mergeValueForKey returns (nil, 0, curr.Deleted, curr.UpdateTime, nil) without
// bumping Version or calling notifyWatchers. WatchKey subscribers keep stale
// ring entries even though Get no longer contains the removed instance.
//
// Pinned plans:
//   - cache=false: cache@1=disabled,delivery@1=push-pull
//   - cache=true:  cache@1=enabled,delivery@1=push-pull
func TestDskitMemberlistExpiredTombstoneDropsWatch(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in grafana/dskit 89b1f36eeaa7 (https://github.com/grafana/dskit/issues/1233): mergeValueForKey mutates m.store on expired LEFT tombstone and returns nil/0 without notifying WatchKey")
	}

	cases := []struct {
		name string
		plan explore.Plan
	}{
		{name: "cache=false", plan: explore.MustPlan(explore.Step{Site: "cache", At: 1, Action: "disabled"}, explore.Step{Site: "delivery", At: 1, Action: "push-pull"})},
		{name: "cache=true", plan: explore.MustPlan(explore.Step{Site: "cache", At: 1, Action: "enabled"}, explore.Step{Site: "delivery", At: 1, Action: "push-pull"})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			explore.Replay(t, tc.plan, func(x *explore.T) {
				ctx := x.Context()
				c := ring.GetCodec()

				cfg := newDefaultKVConfig(c)
				cfg.LeftIngestersTimeout = 10 * time.Second
				cfg.ObsoleteEntriesTimeout = 10 * time.Minute
				cfg.LocalStateCacheEnabled = x.Point("cache", "disabled", "enabled") == "enabled"

				mkv := memberlist.NewKV(cfg, log.NewNopLogger(), staticDNS{}, prometheus.NewRegistry())
				if err := services.StartAndAwaitRunning(ctx, mkv); err != nil {
					x.Fatalf("start kv: %v", err)
				}
				x.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), mkv) })
				cli, err := memberlist.NewClient(mkv, c)
				if err != nil {
					x.Fatalf("new client: %v", err)
				}

				peerCfg := newDefaultKVConfig(c)
				peerCfg.LeftIngestersTimeout = 0 // retain expired LEFT tombstone to send
				peer := memberlist.NewKV(peerCfg, log.NewNopLogger(), staticDNS{}, prometheus.NewRegistry())
				if err := services.StartAndAwaitRunning(ctx, peer); err != nil {
					x.Fatalf("start peer: %v", err)
				}
				x.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), peer) })
				peerCli, err := memberlist.NewClient(peer, c)
				if err != nil {
					x.Fatalf("new peer client: %v", err)
				}

				const key = "collectors/ring"
				oldTS := time.Now().Add(-1 * time.Hour).Unix()
				leftTS := oldTS + 10

				if err := cli.CAS(ctx, key, func(any) (any, bool, error) {
					return &ring.Desc{Ingesters: map[string]ring.InstanceDesc{
						"ing-a": {Id: "ing-a", Addr: "10.0.0.1", Timestamp: oldTS, State: ring.ACTIVE, Tokens: []uint32{1, 2}},
						"ing-b": {Id: "ing-b", Addr: "10.0.0.2", Timestamp: time.Now().Unix(), State: ring.ACTIVE, Tokens: []uint32{3, 4}},
					}}, false, nil
				}); err != nil {
					x.Fatalf("seed local: %v", err)
				}

				counts := make(chan int, 8)
				watchCtx, stopWatch := context.WithCancel(ctx)
				var wg sync.WaitGroup
				wg.Go(func() {
					cli.WatchKey(watchCtx, key, func(val any) bool {
						counts <- len(val.(*ring.Desc).Ingesters)
						return true
					})
				})
				x.Cleanup(func() { stopWatch(); wg.Wait() })

				if got := <-counts; got != 2 {
					x.Fatalf("initial WatchKey count = %d, want 2", got)
				}

				if err := peerCli.CAS(ctx, key, func(any) (any, bool, error) {
					return &ring.Desc{Ingesters: map[string]ring.InstanceDesc{
						"ing-a": {Id: "ing-a", Addr: "10.0.0.1", Timestamp: leftTS, State: ring.LEFT},
					}}, false, nil
				}); err != nil {
					x.Fatalf("seed peer: %v", err)
				}

				if x.Point("delivery", "push-pull", "notify") == "notify" {
					raw := peer.LocalState(true)
					if len(raw) > 4 {
						mkv.NotifyMsg(raw[4:])
						time.Sleep(150 * time.Millisecond)
					}
				} else {
					mkv.MergeRemoteState(peer.LocalState(true), true)
				}

				gotVal, err := cli.Get(ctx, key)
				if err != nil {
					x.Fatalf("get: %v", err)
				}
				if got := len(gotVal.(*ring.Desc).Ingesters); got != 1 {
					x.Fatalf("store count after expired tombstone merge = %d, want 1", got)
				}

				select {
				case n := <-counts:
					if n != 1 {
						x.Errorf("WatchKey notified with %d ingesters, want 1", n)
					}
				case <-time.After(300 * time.Millisecond):
					x.Errorf("WatchKey never notified after ing-a was removed in place by expired LEFT tombstone merge")
				}
			}, explore.WithRealTime())
		})
	}
}

// grafana/dskit ring.Lifecycler initRing comment
// (ring/lifecycler.go:734-743 at 89b1f36eeaa7):
// "If the ingester is in the JOINING state this means it crashed due to a
// failed token transfer or some other reason during startup. We want to set it
// back to PENDING in order to start the lifecycle from the beginning."
//
// Line 741 mutates the local map-value copy instanceDesc.State = PENDING
// without writing it back to ringDesc.Ingesters[i.ID] or updating Timestamp.
// Returning the unmodified ringDesc causes memberlist.KV CAS to fail all 10
// retries with errNoChangeDetected and puts the Lifecycler permanently into
// services.Failed.
//
// Pinned plan: restart:state@1=joining
func TestDskitLifecyclerInitRingJoiningValueCopy(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in grafana/dskit 89b1f36eeaa7 (https://github.com/grafana/dskit/issues/1234): ring.Lifecycler.initRing mutates map value copy instanceDesc.State = PENDING, failing 10 memberlist CAS retries into services.Failed")
	}

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "restart:state", At: 1, Action: "joining"}), func(x *explore.T) {
		ctx := x.Context()
		c := ring.GetCodec()
		cfg := newDefaultKVConfig(c)

		mkv := memberlist.NewKV(cfg, log.NewNopLogger(), staticDNS{}, prometheus.NewRegistry())
		if err := services.StartAndAwaitRunning(ctx, mkv); err != nil {
			x.Fatalf("start kv: %v", err)
		}
		x.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), mkv) })
		cli, err := memberlist.NewClient(mkv, c)
		if err != nil {
			x.Fatalf("new client: %v", err)
		}

		initialState := ring.PENDING
		if x.Point("restart:state", "joining") == "joining" {
			initialState = ring.JOINING
		}

		const ringKey = "collectors/ingester"
		now := time.Now().Unix()
		if err := cli.CAS(ctx, ringKey, func(any) (any, bool, error) {
			return &ring.Desc{
				Ingesters: map[string]ring.InstanceDesc{
					"ing1": {
						Id:                  "ing1",
						Addr:                "127.0.0.1:9095",
						Timestamp:           now,
						State:               initialState,
						Tokens:              []uint32{1, 4},
						RegisteredTimestamp: now - 3600,
					},
				},
			}, false, nil
		}); err != nil {
			x.Fatalf("seed ring: %v", err)
		}

		var ringCfg ring.Config
		flagext.DefaultValues(&ringCfg)
		ringCfg.KVStore.Mock = cli
		lcCfg := ring.LifecyclerConfig{
			RingConfig:           ringCfg,
			NumTokens:            2,
			HeartbeatPeriod:      500 * time.Millisecond,
			HeartbeatTimeout:     time.Minute,
			JoinAfter:            10 * time.Second,
			ObservePeriod:        0,
			MinReadyDuration:     time.Millisecond,
			Addr:                 "127.0.0.1",
			Port:                 9095,
			ID:                   "ing1",
			UnregisterOnShutdown: false,
		}
		lc, err := ring.NewLifecycler(lcCfg, noopFlush{}, "ingester", ringKey, false, log.NewNopLogger(), prometheus.NewRegistry())
		if err != nil {
			x.Fatalf("new lifecycler: %v", err)
		}
		if err := lc.StartAsync(ctx); err != nil {
			x.Fatalf("start lifecycler: %v", err)
		}
		x.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), lc) })

		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) {
			if lc.State() == services.Failed {
				x.Fatalf("Lifecycler failed restarting from %v state: %v", initialState, lc.FailureCase())
			}
			v, err := cli.Get(ctx, ringKey)
			if err != nil {
				x.Fatalf("get ring: %v", err)
			}
			if v.(*ring.Desc).Ingesters["ing1"].State == ring.PENDING {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		v, _ := cli.Get(ctx, ringKey)
		x.Fatalf("timed out waiting for %v -> PENDING transition; current=%v state=%v",
			initialState, v.(*ring.Desc).Ingesters["ing1"].State, lc.State())
	}, explore.WithRealTime())
}
