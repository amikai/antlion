package pubsub_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/net/connmgr"
	"github.com/multiformats/go-multiaddr"
)

// faultRelay forwards TCP connections from hA to hB through wiretest.FaultConn
// so tests can deterministically stall A->B outbound traffic (while B->A keeps
// flowing) or reset the live connection with an abrupt TCP RST.
type faultRelay struct {
	ln      net.Listener
	mu      sync.Mutex
	stalled bool
	closed  bool
	conns   []*wiretest.FaultConn
}

func startFaultRelay(t *testing.T, target string) *faultRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &faultRelay{ln: ln}
	t.Cleanup(func() { r.close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", target)
			if err != nil {
				_ = c.Close()
				continue
			}
			fc := wiretest.WrapConn(u, wiretest.StreamFault{})
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				_ = fc.Close()
				_ = c.Close()
				return
			}
			if r.stalled {
				fc.Stall(wiretest.DirOutbound, true)
			}
			r.conns = append(r.conns, fc)
			r.mu.Unlock()

			// B -> A flows freely unless Reset/Close tears down fc.
			go func() {
				_, _ = io.Copy(c, fc)
				_ = c.Close()
				_ = fc.Close()
			}()
			// A -> B passes through fc.Write so Stall(DirOutbound, true) pauses it in wiretest.
			go func() {
				_, _ = io.Copy(fc, c)
				_ = c.Close()
				_ = fc.Close()
			}()
		}
	}()
	return r
}

func (r *faultRelay) addr() multiaddr.Multiaddr {
	port := r.ln.Addr().(*net.TCPAddr).Port
	ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", port))
	if err != nil {
		panic(err)
	}
	return ma
}

func (r *faultRelay) setStall(on bool) {
	r.mu.Lock()
	r.stalled = on
	conns := append([]*wiretest.FaultConn(nil), r.conns...)
	r.mu.Unlock()
	for _, fc := range conns {
		fc.Stall(wiretest.DirOutbound, on)
	}
}

func (r *faultRelay) resetAll() int {
	r.mu.Lock()
	r.closed = true
	conns := append([]*wiretest.FaultConn(nil), r.conns...)
	r.mu.Unlock()
	_ = r.ln.Close()
	for _, fc := range conns {
		_ = fc.Reset()
	}
	return len(conns)
}

func (r *faultRelay) close() {
	r.mu.Lock()
	r.closed = true
	conns := append([]*wiretest.FaultConn(nil), r.conns...)
	r.mu.Unlock()
	_ = r.ln.Close()
	for _, fc := range conns {
		_ = fc.Close()
	}
}

type noopRawTracer struct{}

func (noopRawTracer) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (noopRawTracer) OnClosedOutboundStream(peer.ID)                       {}
func (noopRawTracer) Join(string)                                          {}
func (noopRawTracer) Leave(string)                                         {}
func (noopRawTracer) Graft(peer.ID, string)                                {}
func (noopRawTracer) Prune(peer.ID, string)                                {}
func (noopRawTracer) ValidateMessage(*pubsub.Message)                      {}
func (noopRawTracer) DeliverMessage(*pubsub.Message)                       {}
func (noopRawTracer) RejectMessage(*pubsub.Message, string)                {}
func (noopRawTracer) DuplicateMessage(*pubsub.Message)                     {}
func (noopRawTracer) ThrottlePeer(peer.ID)                                 {}
func (noopRawTracer) RecvRPC(*pubsub.RPC)                                  {}
func (noopRawTracer) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (noopRawTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}
func (noopRawTracer) DropRPC(*pubsub.RPC, peer.ID)                         {}
func (noopRawTracer) UndeliverableMessage(*pubsub.Message)                 {}

type dropTracker struct {
	noopRawTracer
	droppedPublish atomic.Bool
	droppedPruneA  atomic.Bool
	droppedGraftB  atomic.Bool
}

func (d *dropTracker) DropRPC(rpc *pubsub.RPC, _ peer.ID) {
	if len(rpc.GetPublish()) > 0 {
		d.droppedPublish.Store(true)
	}
	if ctl := rpc.GetControl(); ctl != nil {
		for _, p := range ctl.GetPrune() {
			if p.GetTopicID() == "topicA" {
				d.droppedPruneA.Store(true)
			}
		}
		for _, g := range ctl.GetGraft() {
			if g.GetTopicID() == "topicB" {
				d.droppedGraftB.Store(true)
			}
		}
	}
}

type recvTracker struct {
	noopRawTracer
	from         peer.ID
	graftedA     atomic.Bool
	sawPruneA    atomic.Bool
	sawGraftB    atomic.Bool
	topicAAfter  atomic.Int64
	afterRelease atomic.Bool
}

func (r *recvTracker) Graft(p peer.ID, topic string) {
	if p == r.from && topic == "topicA" {
		r.graftedA.Store(true)
	}
}

func (r *recvTracker) RecvRPC(rpc *pubsub.RPC) {
	if rpc.From() != r.from || rpc.GetControl() == nil {
		return
	}
	for _, p := range rpc.GetControl().GetPrune() {
		if p.GetTopicID() == "topicA" {
			r.sawPruneA.Store(true)
		}
	}
	for _, g := range rpc.GetControl().GetGraft() {
		if g.GetTopicID() == "topicB" {
			r.sawGraftB.Store(true)
		}
	}
}

func (r *recvTracker) SendRPC(rpc *pubsub.RPC, to peer.ID) {
	if to != r.from || !r.afterRelease.Load() {
		return
	}
	for _, m := range rpc.GetPublish() {
		if m.GetTopic() == "topicA" {
			r.topicAAfter.Add(1)
		}
	}
}

// GossipSub v1.0/v1.1 mesh links stay synchronized via GRAFT/PRUNE control
// RPCs. In go-libp2p-pubsub, pushControl and piggybackControl exist to retain
// and retry dropped GRAFT/PRUNE control messages when a peer's outbound queue
// is full ("remove IHAVE/IWANT/IDONTWANT from control message, gossip is not
// retried").
//
// In v0.20.0, pushControl executes `gs.control[p] = ctl` instead of merging
// GRAFT/PRUNE into any existing pending control entry, so a subsequent dropped
// GRAFT(topicB) silently overwrites a pending PRUNE(topicA) and leaves topic
// meshes permanently desynchronized.
func TestGossipSubPushControlOverwritesPendingControl(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in libp2p/go-libp2p-pubsub v0.20.0 (https://github.com/libp2p/go-libp2p-pubsub/issues/759): pushControl overwrites pending GRAFT/PRUNE control messages on outbound queue drop")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hA, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()
	hB, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	bPort, err := hB.Addrs()[0].ValueForProtocol(multiaddr.P_TCP)
	if err != nil {
		t.Fatal(err)
	}
	relay := startFaultRelay(t, "127.0.0.1:"+bPort)

	drops := &dropTracker{}
	recv := &recvTracker{from: hA.ID()}

	params := pubsub.DefaultGossipSubParams()
	params.HeartbeatInterval = 150 * time.Millisecond
	params.HeartbeatInitialDelay = 50 * time.Millisecond

	psA, err := pubsub.NewGossipSub(ctx, hA,
		pubsub.WithGossipSubParams(params),
		pubsub.WithPeerOutboundQueueSize(1),
		pubsub.WithRawTracer(drops),
	)
	if err != nil {
		t.Fatal(err)
	}
	psB, err := pubsub.NewGossipSub(ctx, hB,
		pubsub.WithGossipSubParams(params),
		pubsub.WithRawTracer(recv),
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := hA.Connect(ctx, peer.AddrInfo{ID: hB.ID(), Addrs: []multiaddr.Multiaddr{relay.addr()}}); err != nil {
		t.Fatal(err)
	}

	topicA, err := psA.Join("topicA")
	if err != nil {
		t.Fatal(err)
	}
	subA, err := topicA.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	topicBOnA, err := psA.Join("topicB")
	if err != nil {
		t.Fatal(err)
	}
	topicAOnB, err := psB.Join("topicA")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicAOnB.Subscribe(); err != nil {
		t.Fatal(err)
	}
	topicBOnB, err := psB.Join("topicB")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicBOnB.Subscribe(); err != nil {
		t.Fatal(err)
	}

	// Connect a 3rd subscriber hC on topicA so hB's p.topics["topicA"] stays
	// non-empty after hA unsubscribes, proving hB still forwards topicA
	// messages to hA because PRUNE was lost.
	hC, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hC.Close()
	psC, err := pubsub.NewGossipSub(ctx, hC, pubsub.WithGossipSubParams(params))
	if err != nil {
		t.Fatal(err)
	}
	if err := hC.Connect(ctx, peer.AddrInfo{ID: hB.ID(), Addrs: hB.Addrs()}); err != nil {
		t.Fatal(err)
	}
	topicAOnC, err := psC.Join("topicA")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicAOnC.Subscribe(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for !recv.graftedA.Load() || len(psA.ListPeers("topicB")) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("mesh setup timeout: graftedA=%v topicBPeers=%d", recv.graftedA.Load(), len(psA.ListPeers("topicB")))
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Stall A->B via wiretest.FaultConn and fill A's outbound queue (size 1).
	relay.setStall(true)
	payload := bytes.Repeat([]byte("x"), 256*1024)
	for i := 0; i < 64 && !drops.droppedPublish.Load(); i++ {
		if err := topicA.Publish(ctx, append(bytes.Clone(payload), byte(i))); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !drops.droppedPublish.Load() {
		t.Fatal("failed to fill A->B outbound queue")
	}

	// Leave topicA (PRUNE(topicA) dropped into gs.control[hB]), then
	// subscribe to topicB (GRAFT(topicB) dropped and overwrites gs.control[hB]).
	subA.Cancel()
	if _, err := topicBOnA.Subscribe(); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for !(drops.droppedPruneA.Load() && drops.droppedGraftB.Load()) {
		if time.Now().After(deadline) {
			t.Fatalf("expected both control RPCs to drop: droppedPruneA=%v droppedGraftB=%v",
				drops.droppedPruneA.Load(), drops.droppedGraftB.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	relay.setStall(false)
	time.Sleep(1500 * time.Millisecond)

	recv.afterRelease.Store(true)
	if err := topicAOnB.Publish(ctx, []byte("after-leave")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)

	t.Logf("sawGraftB=%v sawPruneA=%v topicAMessagesSentToAAfterLeave=%d",
		recv.sawGraftB.Load(), recv.sawPruneA.Load(), recv.topicAAfter.Load())
	if !recv.sawGraftB.Load() {
		t.Fatalf("expected B to receive GRAFT(topicB) after queue drained")
	}
	if !recv.sawPruneA.Load() {
		t.Fatalf("BUG: PRUNE(topicA) was silently overwritten by dropped GRAFT(topicB); B never received PRUNE(topicA) and still pushed %d topicA message(s) to A",
			recv.topicAAfter.Load())
	}
}

type pruneCounter struct {
	noopRawTracer
	target        peer.ID
	grafts        atomic.Int32
	prunes        atomic.Int32
	sawPruneFromB atomic.Bool
	onPrune       func(count int32)
}

func (pc *pruneCounter) Graft(p peer.ID, topic string) {
	if p == pc.target && topic == "test" {
		pc.grafts.Add(1)
	}
}

func (pc *pruneCounter) Prune(p peer.ID, topic string) {
	if p == pc.target && topic == "test" {
		n := pc.prunes.Add(1)
		if pc.onPrune != nil {
			pc.onPrune(n)
		}
	}
}

func (pc *pruneCounter) RecvRPC(rpc *pubsub.RPC) {
	if rpc.From() != pc.target || rpc.GetControl() == nil {
		return
	}
	for _, p := range rpc.GetControl().GetPrune() {
		if p.GetTopicID() == "test" {
			pc.sawPruneFromB.Store(true)
		}
	}
}

// Exported GoDoc on TopicScoreParams.MeshFailurePenaltyWeight (score_params.go:158-162):
// "P3b: sticky mesh propagation failures. This is a sticky penalty that applies
// when a peer gets pruned from the mesh with an active mesh message delivery
// penalty."
//
// In v0.20.0, (*peerScore).Prune omits the tstats.inMesh check (unlike
// OnClosedOutboundStream), and handlePrune invokes gs.tracer.Prune even when
// the peer is no longer in gs.mesh[topic]. A concurrent PRUNE/Leave race
// double-charges sticky P3b for a single mesh membership.
func TestGossipSubPruneDoubleChargesP3b(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in libp2p/go-libp2p-pubsub v0.20.0 (to be reported): peerScore.Prune omits inMesh check and double-charges sticky P3b on concurrent PRUNE")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hA, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()
	hB, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	bPort, err := hB.Addrs()[0].ValueForProtocol(multiaddr.P_TCP)
	if err != nil {
		t.Fatal(err)
	}
	relay := startFaultRelay(t, "127.0.0.1:"+bPort)

	var scoreMu sync.Mutex
	var lastScoreB float64
	inspect := func(scores map[peer.ID]float64) {
		scoreMu.Lock()
		if s, ok := scores[hB.ID()]; ok {
			lastScoreB = s
		}
		scoreMu.Unlock()
	}

	scoreParams := &pubsub.PeerScoreParams{
		Topics: map[string]*pubsub.TopicScoreParams{
			"test": {
				TopicWeight:                     1,
				TimeInMeshWeight:                0,
				TimeInMeshQuantum:               time.Second,
				TimeInMeshCap:                   1,
				FirstMessageDeliveriesWeight:    0,
				FirstMessageDeliveriesDecay:     0.9,
				FirstMessageDeliveriesCap:       10,
				MeshMessageDeliveriesWeight:     -1,
				MeshMessageDeliveriesDecay:      0.9999,
				MeshMessageDeliveriesCap:        10,
				MeshMessageDeliveriesThreshold:  5,
				MeshMessageDeliveriesWindow:     10 * time.Millisecond,
				MeshMessageDeliveriesActivation: time.Second,
				MeshFailurePenaltyWeight:        -1,
				MeshFailurePenaltyDecay:         0.9999,
				InvalidMessageDeliveriesWeight:  0,
				InvalidMessageDeliveriesDecay:   0.9,
			},
		},
		AppSpecificScore:         func(peer.ID) float64 { return 0 },
		AppSpecificWeight:        0,
		IPColocationFactorWeight: 0,
		BehaviourPenaltyWeight:   0,
		DecayInterval:            time.Second,
		DecayToZero:              0.01,
		RetainScore:              time.Minute,
	}

	thresholds := &pubsub.PeerScoreThresholds{
		GossipThreshold:             -100,
		PublishThreshold:            -100,
		GraylistThreshold:           -100,
		AcceptPXThreshold:           0,
		OpportunisticGraftThreshold: 0,
	}

	gsParams := pubsub.DefaultGossipSubParams()
	gsParams.D = 2
	gsParams.Dlo = 1
	gsParams.Dhi = 2
	gsParams.Dscore = 2
	gsParams.Dout = 0
	gsParams.HeartbeatInitialDelay = 100 * time.Millisecond
	gsParams.HeartbeatInterval = 300 * time.Millisecond

	var subB *pubsub.Subscription
	var subBReady atomic.Bool
	pc := &pruneCounter{
		target: hB.ID(),
		onPrune: func(n int32) {
			if n == 1 && subBReady.Load() {
				subB.Cancel()
			}
		},
	}

	psA, err := pubsub.NewGossipSub(ctx, hA,
		pubsub.WithGossipSubParams(gsParams),
		pubsub.WithPeerScore(scoreParams, thresholds),
		pubsub.WithPeerScoreInspect(inspect, 50*time.Millisecond),
		pubsub.WithRawTracer(pc),
	)
	if err != nil {
		t.Fatal(err)
	}
	psB, err := pubsub.NewGossipSub(ctx, hB, pubsub.WithGossipSubParams(gsParams))
	if err != nil {
		t.Fatal(err)
	}

	if err := hA.Connect(ctx, peer.AddrInfo{ID: hB.ID(), Addrs: []multiaddr.Multiaddr{relay.addr()}}); err != nil {
		t.Fatal(err)
	}

	topicA, err := psA.Join("test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicA.Subscribe(); err != nil {
		t.Fatal(err)
	}
	topicB, err := psB.Join("test")
	if err != nil {
		t.Fatal(err)
	}
	subB, err = topicB.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	subBReady.Store(true)

	deadline := time.Now().Add(5 * time.Second)
	for pc.grafts.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for A to graft B")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	// Hold A->B via wiretest.FaultConn so A's heartbeat PRUNE is delayed while
	// B leaves and sends its own concurrent PRUNE.
	relay.setStall(true)

	deadline = time.Now().Add(8 * time.Second)
	for pc.prunes.Load() < 1 || !pc.sawPruneFromB.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for local prune and peer PRUNE on A (grafts=%d prunes=%d sawPruneFromB=%v)",
				pc.grafts.Load(), pc.prunes.Load(), pc.sawPruneFromB.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	relay.setStall(false)

	scoreMu.Lock()
	score := lastScoreB
	scoreMu.Unlock()

	t.Logf("A observed grafts=%d prunes=%d for B; final score=%.4f (expected ~ -50.0: -25 P3 + -25 single P3b)",
		pc.grafts.Load(), pc.prunes.Load(), score)
	if score < -55 {
		t.Fatalf("BUG: P3b meshFailurePenalty double-charged for a single mesh membership (score=%.4f, expected ~ -50.0)", score)
	}
}

// GossipSubRouter protects mesh peers via cmgr.Protect(p, "pubsub:"+topic) on
// Graft (tag_tracer.go:92-95) and unprotects them on Prune (tag_tracer.go:97-100).
// go-libp2p's BasicConnMgr.Protect entries are never cleared on disconnect.
//
// In v0.20.0, OnClosedOutboundStream deletes disconnected peers from
// gs.mesh[topic] without calling gs.tagTracer.untagMeshPeer(p, topic), so
// ConnManager.Protect stays permanently leaked after an abrupt disconnect.
func TestGossipSubOnClosedOutboundStreamLeaksProtect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in libp2p/go-libp2p-pubsub v0.20.0 (https://github.com/libp2p/go-libp2p-pubsub/issues/760): OnClosedOutboundStream removes mesh peers without unprotecting them in ConnManager")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cmA, err := connmgr.NewConnManager(1, 2,
		connmgr.WithGracePeriod(0),
		connmgr.WithSilencePeriod(time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cmA.Close()

	hA, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.ConnectionManager(cmA),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()

	hB, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	bPort, err := hB.Addrs()[0].ValueForProtocol(multiaddr.P_TCP)
	if err != nil {
		t.Fatal(err)
	}
	relay := startFaultRelay(t, "127.0.0.1:"+bPort)

	params := pubsub.DefaultGossipSubParams()
	params.HeartbeatInitialDelay = 50 * time.Millisecond
	params.HeartbeatInterval = 100 * time.Millisecond

	psA, err := pubsub.NewGossipSub(ctx, hA, pubsub.WithGossipSubParams(params))
	if err != nil {
		t.Fatal(err)
	}
	psB, err := pubsub.NewGossipSub(ctx, hB, pubsub.WithGossipSubParams(params))
	if err != nil {
		t.Fatal(err)
	}

	if err := hA.Connect(ctx, peer.AddrInfo{ID: hB.ID(), Addrs: []multiaddr.Multiaddr{relay.addr()}}); err != nil {
		t.Fatal(err)
	}

	topicA, err := psA.Join("test-topic")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicA.Subscribe(); err != nil {
		t.Fatal(err)
	}
	topicB, err := psB.Join("test-topic")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topicB.Subscribe(); err != nil {
		t.Fatal(err)
	}

	const tag = "pubsub:test-topic"
	deadline := time.Now().Add(5 * time.Second)
	for !cmA.IsProtected(hB.ID(), tag) {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for peer B to be grafted and protected in mesh")
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("while connected in mesh: IsProtected(%s, %q) = %v", hB.ID(), tag, cmA.IsProtected(hB.ID(), tag))

	// Abruptly reset B's live connection via wiretest.FaultConn.Reset().
	if n := relay.resetAll(); n == 0 {
		t.Fatal("expected at least one relayed connection to reset")
	}

	deadline = time.Now().Add(5 * time.Second)
	for hA.Network().Connectedness(hB.ID()) != network.NotConnected || len(psA.ListPeers("test-topic")) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for disconnect cleanup: connectedness=%v peers=%d",
				hA.Network().Connectedness(hB.ID()), len(psA.ListPeers("test-topic")))
		}
		time.Sleep(20 * time.Millisecond)
	}

	time.Sleep(500 * time.Millisecond)

	protected := cmA.IsProtected(hB.ID(), tag)
	t.Logf("after FaultConn.Reset + 500ms: IsProtected(%s, %q) = %v (ListPeers=%d)",
		hB.ID(), tag, protected, len(psA.ListPeers("test-topic")))
	if protected {
		t.Fatalf("BUG: disconnected peer B remains permanently protected with tag %q in ConnManager", tag)
	}
}
