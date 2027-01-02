package dapr_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest/explore"
	"github.com/dapr/dapr/pkg/healthz"
	"github.com/dapr/dapr/pkg/placement"
	"github.com/dapr/dapr/pkg/placement/peers"
	v1pb "github.com/dapr/dapr/pkg/proto/placement/v1"
	secfake "github.com/dapr/dapr/pkg/security/fake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func freePort(t testing.TB) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func opForName(name string) v1pb.HostOperation {
	switch name {
	case "lock":
		return v1pb.HostOperation_LOCK
	case "update":
		return v1pb.HostOperation_UPDATE
	case "unlock":
		return v1pb.HostOperation_UNLOCK
	default:
		return v1pb.HostOperation_REPORT
	}
}

func hostsInTable(t *v1pb.PlacementTables) []string {
	seen := make(map[string]bool)
	for _, entry := range t.GetEntries() {
		for name := range entry.GetLoadMap() {
			seen[name] = true
		}
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func startPlacement(x *explore.T, dissTimeout, coalesceWindow time.Duration) v1pb.PlacementClient {
	x.Helper()

	ctx, cancel := context.WithTimeout(x.Context(), 15*time.Second)
	x.Cleanup(cancel)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", freePort(x))
	grpcPort := freePort(x)
	grpcAddr := fmt.Sprintf("127.0.0.1:%d", grpcPort)

	p, err := placement.New(placement.Options{
		NodeID:                    "p1",
		Port:                      grpcPort,
		ListenAddress:             "127.0.0.1",
		Security:                  secfake.New(),
		Healthz:                   healthz.New(),
		KeepAliveTime:             2 * time.Second,
		KeepAliveTimeout:          3 * time.Second,
		ReplicationFactor:         10,
		DisseminateTimeout:        dissTimeout,
		DisseminateCoalesceWindow: coalesceWindow,
		Peers:                     []peers.PeerInfo{{ID: "p1", Address: raftAddr}},
	})
	if err != nil {
		x.Fatalf("placement.New: %v", err)
	}

	nctx, ncancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.Run(nctx) }()
	x.Cleanup(func() {
		ncancel()
		<-done
	})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		qctx, qcancel := context.WithTimeout(nctx, 100*time.Millisecond)
		_, qerr := p.StatePlacementTables(qctx)
		qcancel()
		if qerr == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		x.Fatalf("grpc.NewClient: %v", err)
	}
	x.Cleanup(func() { _ = conn.Close() })
	return v1pb.NewPlacementClient(conn)
}

// Dapr placement's disseminator guarantees that closing a host stream removes
// that host from subsequent placement tables:
//
//	// Always queue the deletion rather than immediately starting a new
//	// dissemination round. This allows rapid sequential disconnections (as
//	// happen during a rolling update) to be batched together. The queued
//	// deletions will be processed when the current dissemination round
//	// completes, or when a new connection triggers a round via handleAdd.
//
//	(pkg/placement/internal/loops/disseminator/closeconn.go)
//
// Under default config (DisseminateCoalesceWindow = 0), when hostA disconnects
// during LOCK(v=1) while replacement hostB is queued in waitingToDisseminate,
// namespaces.connections stays 1 (keeping the disseminator alive) while
// len(d.streams) drops to 0. handleCloseStream returns early at
// closeconn.go:48-50 without deleting closeStream.StreamIDx from d.store, so
// the follow-up round disseminates the closed hostA as live to hostB.
func TestDaprPlacementGhostHostOnDisconnect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dapr/dapr v1.19.3 (https://github.com/dapr/dapr/issues/11418): handleCloseStream returns early when len(d.streams) == 0 without deleting from d.store, disseminating closed hostA as live")
	}

	plan := explore.MustPlan(explore.Step{Site: "streamA:lock-phase", At: 1, Action: "close_while_B_queued"})

	explore.Replay(t, plan, func(x *explore.T) {
		ctx := x.Context()
		cli := startPlacement(x, 500*time.Millisecond, 0)

		// 1. hostA (actorA) connects and receives LOCK v=1.
		sA, err := cli.ReportDaprStatus(ctx)
		if err != nil {
			x.Fatalf("streamA: %v", err)
		}
		hA := &v1pb.Host{Name: "hostA", Id: "hostA", Namespace: "default", Entities: []string{"actorA"}, Port: 1001}
		if err := sA.Send(hA); err != nil {
			x.Fatalf("sendA: %v", err)
		}
		ordA, err := sA.Recv()
		if err != nil || ordA.GetOperation() != "lock" {
			x.Fatalf("recvA lock: %v err=%v", ordA, err)
		}

		// 2. While hostA is in LOCK v=1, hostB connects (queued in waitingToDisseminate).
		sB, err := cli.ReportDaprStatus(ctx)
		if err != nil {
			x.Fatalf("streamB: %v", err)
		}
		hB := &v1pb.Host{Name: "hostB", Id: "hostB", Namespace: "default", Entities: []string{"actorB"}, Port: 1002}
		if err := sB.Send(hB); err != nil {
			x.Fatalf("sendB: %v", err)
		}
		time.Sleep(40 * time.Millisecond)

		// 3. Inject fault: hostA closes mid-LOCK while hostB is queued.
		if x.Point("streamA:lock-phase", "close_while_B_queued") != "close_while_B_queued" {
			x.Fatalf("expected pinned fault to fire")
		}
		_ = sA.CloseSend()

		// 4. Drive hostB through the follow-up round started by handleTimeout.
		var sawOrder bool
		var lastVersion uint64
		for range 6 {
			ordB, rerr := sB.Recv()
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break
				}
				x.Fatalf("recvB: %v", rerr)
			}
			sawOrder = true
			v := ordB.GetVersion()
			if v < lastVersion {
				x.Errorf("non-monotonic placement table version: got %d after %d", v, lastVersion)
			}
			lastVersion = max(lastVersion, v)

			if ordB.GetOperation() == "update" {
				hosts := hostsInTable(ordB.GetTables())
				if slices.Contains(hosts, "hostA") {
					x.Errorf("GHOST HOST: closed hostA disseminated as live to hostB in round v=%d (hosts=%v)", v, hosts)
				}
			}

			op := opForName(ordB.GetOperation())
			_ = sB.Send(&v1pb.Host{
				Name: "hostB", Id: "hostB", Namespace: "default",
				Entities: hB.Entities, Port: 1002, Operation: op, Version: &v,
			})
			if ordB.GetOperation() == "unlock" {
				break
			}
		}
		_ = sB.CloseSend()

		if !sawOrder {
			x.Fatalf("hostB received no orders")
		}
	}, explore.WithRealTime())
}

// Dapr placement's disseminator tracks in-flight phase acknowledgments and
// advances the round when a disconnected stream was the last non-responder:
//
//	// If this stream was already counted towards the current dissemination
//	// phase, decrement the counter so the round can still complete without it.
//	// Without this, streamsInTargetState would exceed len(d.streams) after
//	// deletion.
//
//	(pkg/placement/internal/loops/disseminator/closeconn.go)
//
// Under default config (DisseminateCoalesceWindow = 0, default
// disseminateTimeoutDefault = 8 * time.Second), non-actor sidecars participate
// in LOCK -> UPDATE -> UNLOCK rounds. When a non-actor stream disconnects after
// all other streams have acked, handleCloseStream returns early on
// `!d.store.Has(closeStream.StreamIDx)` (closeconn.go:54-56) before calling
// d.advancePhase(ctx), stalling the entire namespace for the full
// DisseminateTimeout.
func TestDaprPlacementNoActorCloseStall(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dapr/dapr v1.19.3 (https://github.com/dapr/dapr/issues/11419): handleCloseStream returns early when !d.store.Has before calling advancePhase, stalling the namespace for DisseminateTimeout")
	}

	const dissTimeout = 3 * time.Second
	plan := explore.MustPlan(explore.Step{Site: "streamB:lock-ack", At: 1, Action: "disconnect"})

	explore.Replay(t, plan, func(x *explore.T) {
		ctx := x.Context()
		cli := startPlacement(x, dissTimeout, 0)

		// 1. Actor host A completes round 1.
		sA, err := cli.ReportDaprStatus(ctx)
		if err != nil {
			x.Fatalf("streamA: %v", err)
		}
		hA := &v1pb.Host{Name: "hostA", Id: "hostA", Namespace: "default", Entities: []string{"actorA"}, Port: 1001}
		if err := sA.Send(hA); err != nil {
			x.Fatalf("sendA: %v", err)
		}
		for _, want := range []string{"lock", "update", "unlock"} {
			ord, rerr := sA.Recv()
			if rerr != nil || ord.GetOperation() != want {
				x.Fatalf("round1 A got %v err=%v want %s", ord, rerr, want)
			}
			v := ord.GetVersion()
			_ = sA.Send(&v1pb.Host{
				Name: "hostA", Id: "hostA", Namespace: "default",
				Entities: hA.Entities, Port: 1001, Operation: opForName(want), Version: &v,
			})
		}

		// 2. Non-actor host B joins and completes its one-shot table push.
		sB, err := cli.ReportDaprStatus(ctx)
		if err != nil {
			x.Fatalf("streamB: %v", err)
		}
		if err := sB.Send(&v1pb.Host{Name: "hostB", Id: "hostB", Namespace: "default", Entities: nil, Port: 1002}); err != nil {
			x.Fatalf("sendB: %v", err)
		}
		for _, want := range []string{"lock", "update", "unlock"} {
			ord, rerr := sB.Recv()
			if rerr != nil || ord.GetOperation() != want {
				x.Fatalf("oneshot B got %v err=%v want %s", ord, rerr, want)
			}
			v := ord.GetVersion()
			_ = sB.Send(&v1pb.Host{
				Name: "hostB", Id: "hostB", Namespace: "default",
				Port: 1002, Operation: opForName(want), Version: &v,
			})
		}
		time.Sleep(50 * time.Millisecond)

		// 3. Host A updates entities -> starts round 2 (LOCK v=2) on both A and B.
		hA2 := &v1pb.Host{Name: "hostA", Id: "hostA", Namespace: "default", Entities: []string{"actorA", "actorA2"}, Port: 1001}
		if err := sA.Send(hA2); err != nil {
			x.Fatalf("sendA2: %v", err)
		}
		ordA, err := sA.Recv()
		if err != nil || ordA.GetOperation() != "lock" {
			x.Fatalf("round2 A lock got %v err=%v", ordA, err)
		}
		ordB, err := sB.Recv()
		if err != nil || ordB.GetOperation() != "lock" {
			x.Fatalf("round2 B lock got %v err=%v", ordB, err)
		}
		v2 := ordA.GetVersion()

		// 4. A acks LOCK v=2; non-actor B disconnects as the last non-responder.
		_ = sA.Send(&v1pb.Host{
			Name: "hostA", Id: "hostA", Namespace: "default",
			Entities: hA2.Entities, Port: 1001, Operation: v1pb.HostOperation_LOCK, Version: &v2,
		})
		time.Sleep(30 * time.Millisecond)

		start := time.Now()
		if x.Point("streamB:lock-ack", "disconnect") != "disconnect" {
			x.Fatalf("expected pinned fault to fire")
		}
		_ = sB.CloseSend()

		// 5. A MUST receive UPDATE v=2 promptly via advancePhase, not stall for dissTimeout.
		ordA2, err := sA.Recv()
		elapsed := time.Since(start)
		if err != nil {
			x.Fatalf("round2 A after B close: %v", err)
		}
		if ordA2.GetOperation() != "update" || ordA2.GetVersion() != v2 {
			x.Errorf("STALL/RESET: after non-actor B closed during LOCK v=%d, A got op=%s v=%d after %v (expected UPDATE v=%d immediately)",
				v2, ordA2.GetOperation(), ordA2.GetVersion(), elapsed, v2)
		}
		if elapsed > dissTimeout/2 {
			x.Errorf("STALL: took %v (dissTimeout=%v) to advance past closed non-actor stream B", elapsed, dissTimeout)
		}
		_ = sA.CloseSend()
	}, explore.WithRealTime())
}

// Dapr placement exposes --disseminate-coalesce-window as a documented CLI
// flag:
//
//	"if >0, after a dissemination round completes, defer the next round by this
//	window so additional host registers/disconnects arriving inside the window
//	collapse into a single round. ... Recommended 100-250ms for clusters with
//	frequent rapid churn (eg. >50 replica scale-ups)."
//
//	(cmd/placement/options/options.go:126)
//
// In pkg/placement/internal/loops/disseminator/disseminator.go,
// handleShutdown calls stopCoalesceTimer without waiting for an already-fired
// time.AfterFunc callback and returns the *disseminator to dissCache
// (sync.Pool). When another namespace reuses the pooled *disseminator,
// disseminator.New writes diss.loop = LoopFactory.NewLoop(diss) concurrently
// with the stale timer callback reading d.loop to enqueue &loops.CoalesceFire{},
// causing a data race under -race (torn-interface risk and cross-namespace
// stale CoalesceFire injection).
func TestDaprPlacementCoalesceTimerPoolRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dapr/dapr v1.19.3 (https://github.com/dapr/dapr/issues/11420): pooled *disseminator coalesceTimer callback races on d.loop with disseminator.New and can enqueue stale CoalesceFire into another namespace")
	}

	plan := explore.MustPlan(explore.Step{Site: "coalesce:shutdown", At: 1, Action: "close_at_timer_edge"})

	explore.Replay(t, plan, func(x *explore.T) {
		ctx := x.Context()
		cli := startPlacement(x, 5*time.Second, 2*time.Millisecond)

		closeAtTimerEdge := x.Point("coalesce:shutdown", "close_at_timer_edge") == "close_at_timer_edge"
		if !closeAtTimerEdge {
			x.Fatalf("expected pinned fault to fire")
		}

		var wg sync.WaitGroup
		for w := range 8 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := range 25 {
					ns := fmt.Sprintf("ns-%d-%d", worker, i)
					s, serr := cli.ReportDaprStatus(ctx)
					if serr != nil {
						return
					}
					h := &v1pb.Host{Name: "h", Id: "h", Namespace: ns, Entities: []string{"actorA"}, Port: 1001}
					if serr = s.Send(h); serr != nil {
						return
					}
					for _, want := range []string{"lock", "update", "unlock"} {
						ord, rerr := s.Recv()
						if rerr != nil || ord.GetOperation() != want {
							_ = s.CloseSend()
							return
						}
						v := ord.GetVersion()
						_ = s.Send(&v1pb.Host{
							Name: "h", Id: "h", Namespace: ns,
							Entities: h.Entities, Port: 1001, Operation: opForName(want), Version: &v,
						})
					}
					if closeAtTimerEdge {
						time.Sleep(1800 * time.Microsecond)
					}
					_ = s.CloseSend()
					for {
						if _, rerr := s.Recv(); rerr != nil {
							break
						}
					}
				}
			}(w)
		}
		wg.Wait()
	}, explore.WithRealTime())
}
