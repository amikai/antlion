package dragonboat_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	pb "github.com/lni/dragonboat/v3/raftpb"
	sm "github.com/lni/dragonboat/v3/statemachine"
)

type noopSM struct {
	val uint64
}

func (s *noopSM) Update(data []byte) (sm.Result, error) {
	s.val++
	return sm.Result{Value: s.val}, nil
}

func (s *noopSM) Lookup(query interface{}) (interface{}, error) {
	return s.val, nil
}

func (s *noopSM) SaveSnapshot(w io.Writer, _ sm.ISnapshotFileCollection, _ <-chan struct{}) error {
	return nil
}

func (s *noopSM) RecoverFromSnapshot(r io.Reader, _ []sm.SnapshotFile, _ <-chan struct{}) error {
	return nil
}

func (s *noopSM) Close() error { return nil }

func newNoopSM(_, _ uint64) sm.IStateMachine {
	return &noopSM{}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

var (
	magicNum          = [2]byte{0xAE, 0x7D}
	raftMethod uint16 = 100
)

// readIndexProxy relays Dragonboat TCP raft frames through wiretest.FaultConn
// and uses FaultConn.DropNext(DirOutbound, DropSilent) to silently drop one
// Heartbeat carrying a ReadIndex hint while recording ReadIndexResp hints
// delivered on the wire.
type readIndexProxy struct {
	listenAddr string
	targetAddr string
	dropArmed  atomic.Bool
	dropped    atomic.Int64
	mu         sync.Mutex
	seenResp   []uint64
	ln         net.Listener
	wg         sync.WaitGroup
	stopOnce   sync.Once
	stopC      chan struct{}
}

func newReadIndexProxy(t *testing.T, targetAddr string) *readIndexProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &readIndexProxy{
		listenAddr: ln.Addr().String(),
		targetAddr: targetAddr,
		ln:         ln,
		stopC:      make(chan struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p
}

func (p *readIndexProxy) Close() {
	p.stopOnce.Do(func() {
		close(p.stopC)
		_ = p.ln.Close()
	})
	p.wg.Wait()
}

func (p *readIndexProxy) takeRespHints() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.seenResp
	p.seenResp = nil
	return out
}

func (p *readIndexProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go func(src net.Conn) {
			defer p.wg.Done()
			defer src.Close()
			dst, err := net.DialTimeout("tcp", p.targetAddr, 2*time.Second)
			if err != nil {
				return
			}
			dstFC := wiretest.WrapConn(dst, wiretest.StreamFault{})
			defer dstFC.Close()
			done := make(chan struct{}, 2)
			go func() {
				p.forwardFrames(dstFC, src)
				done <- struct{}{}
			}()
			go func() {
				_, _ = io.Copy(src, dstFC)
				done <- struct{}{}
			}()
			select {
			case <-done:
			case <-p.stopC:
			}
		}(c)
	}
}

func (p *readIndexProxy) forwardFrames(dst *wiretest.FaultConn, src net.Conn) {
	magic := make([]byte, 2)
	hdr := make([]byte, 18)
	for {
		if _, err := io.ReadFull(src, magic); err != nil {
			return
		}
		if !bytes.Equal(magic, magicNum[:]) {
			_, _ = dst.Write(magic)
			_, _ = io.Copy(dst, src)
			return
		}
		if _, err := io.ReadFull(src, hdr); err != nil {
			return
		}
		method := binary.BigEndian.Uint16(hdr[0:2])
		sz := binary.BigEndian.Uint64(hdr[2:10])
		payload := make([]byte, sz)
		if _, err := io.ReadFull(src, payload); err != nil {
			return
		}
		dropFrame := false
		if method == raftMethod {
			var batch pb.MessageBatch
			if err := batch.Unmarshal(payload); err == nil {
				for _, m := range batch.Requests {
					if m.Type == pb.Heartbeat && m.Hint != 0 && p.dropArmed.CompareAndSwap(true, false) {
						dropFrame = true
						p.dropped.Add(1)
						break
					}
					if m.Type == pb.ReadIndexResp {
						p.mu.Lock()
						p.seenResp = append(p.seenResp, m.Hint)
						p.mu.Unlock()
					}
				}
			}
		}
		frame := make([]byte, 0, len(magic)+len(hdr)+len(payload))
		frame = append(frame, magic...)
		frame = append(frame, hdr...)
		frame = append(frame, payload...)
		if dropFrame {
			dst.DropNext(wiretest.DirOutbound, wiretest.DropSilent)
		}
		if _, err := dst.Write(frame); err != nil {
			return
		}
	}
}

// NodeHost.SyncRead GoDoc (nodehost.go:590-596):
// "SyncRead performs a synchronous linearizable read on the specified Raft
// cluster. The specified context parameter must has the timeout value set.
// ... It returns the query result from the Lookup method or the error
// encountered."
//
// In v3.3.8, handleReadIndexLeaderConfirmation (internal/raft/raft.go:1771-1790)
// populates remote pb.ReadIndexResp messages with the triggering heartbeat's
// Hint/HintHigh instead of each confirmed request's s.ctx.Low/s.ctx.High. When
// one ReadIndex-carrying Heartbeat is lost and a later read confirms both
// entries, the earlier follower SyncRead receives the wrong correlation hint
// and times out while the leader's later SyncRead succeeds.
func TestDragonboatReadIndexWrongHint(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in lni/dragonboat v3.3.8 (https://github.com/lni/dragonboat/issues/425): handleReadIndexLeaderConfirmation sends triggering heartbeat Hint/HintHigh instead of s.ctx, timing out earlier follower SyncRead")
	}

	const clusterID = uint64(1)
	realAddrs := [3]string{freePort(t), freePort(t), freePort(t)}
	proxies := [3]*readIndexProxy{}
	proxyAddrs := make(map[uint64]string, 3)
	for i := 0; i < 3; i++ {
		proxies[i] = newReadIndexProxy(t, realAddrs[i])
		defer proxies[i].Close()
		proxyAddrs[uint64(i+1)] = proxies[i].listenAddr
	}

	nhs := make([]*dragonboat.NodeHost, 3)
	for i := 0; i < 3; i++ {
		dir := t.TempDir()
		nhc := config.NodeHostConfig{
			WALDir:         dir,
			NodeHostDir:    dir,
			RTTMillisecond: 50,
			RaftAddress:    proxyAddrs[uint64(i+1)],
			ListenAddress:  realAddrs[i],
		}
		nh, err := dragonboat.NewNodeHost(nhc)
		if err != nil {
			t.Fatalf("NewNodeHost(%d): %v", i+1, err)
		}
		nhs[i] = nh
		defer nh.Stop()

		cfg := config.Config{
			NodeID:             uint64(i + 1),
			ClusterID:          clusterID,
			ElectionRTT:        20,
			HeartbeatRTT:       2,
			CheckQuorum:        true,
			SnapshotEntries:    1000,
			CompactionOverhead: 100,
		}
		if err := nh.StartCluster(proxyAddrs, false, newNoopSM, cfg); err != nil {
			t.Fatalf("StartCluster(%d): %v", i+1, err)
		}
	}

	var leaderID uint64
	var leaderIdx, followerIdx int
	deadline := time.Now().Add(15 * time.Second)
	for {
		lid, ok, _ := nhs[0].GetLeaderID(clusterID)
		if ok && lid != 0 {
			leaderID = lid
			leaderIdx = int(lid - 1)
			followerIdx = (leaderIdx + 1) % 3
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leader election")
		}
		time.Sleep(50 * time.Millisecond)
	}
	otherFollowerIdx := (leaderIdx + 2) % 3

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	sess := nhs[leaderIdx].GetNoOPSession(clusterID)
	if _, err := nhs[leaderIdx].SyncPropose(ctx, sess, []byte("init")); err != nil {
		cancel()
		t.Fatalf("initial SyncPropose failed: %v", err)
	}
	cancel()

	for _, idx := range []int{followerIdx, otherFollowerIdx} {
		deadline = time.Now().Add(10 * time.Second)
		for {
			lid, ok, _ := nhs[idx].GetLeaderID(clusterID)
			if ok && lid == leaderID {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("follower %d did not learn leader %d", idx+1, leaderID)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	// Arm wiretest.FaultConn.DropNext(DirOutbound, DropSilent) to drop the
	// single ReadIndex-carrying Heartbeat(ctx1) batch sent to each follower.
	d1Before := proxies[followerIdx].dropped.Load()
	d2Before := proxies[otherFollowerIdx].dropped.Load()
	proxies[followerIdx].dropArmed.Store(true)
	proxies[otherFollowerIdx].dropArmed.Store(true)

	var wg sync.WaitGroup
	var fErr, lErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		rctx, rcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer rcancel()
		_, fErr = nhs[followerIdx].SyncRead(rctx, clusterID, nil)
	}()

	waitStart := time.Now()
	for proxies[followerIdx].dropped.Load() == d1Before ||
		proxies[otherFollowerIdx].dropped.Load() == d2Before {
		if time.Since(waitStart) > 2*time.Second {
			t.Fatal("timed out waiting for Heartbeat(ctx1) drop on both followers")
		}
		time.Sleep(1 * time.Millisecond)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		lctx, lcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer lcancel()
		_, lErr = nhs[leaderIdx].SyncRead(lctx, clusterID, nil)
	}()

	wg.Wait()
	curLeader, ok, _ := nhs[leaderIdx].GetLeaderID(clusterID)
	if !ok || curLeader != leaderID {
		t.Fatalf("unexpected leadership change %d -> %d", leaderID, curLeader)
	}
	if lErr != nil {
		t.Fatalf("later leader SyncRead failed: %v", lErr)
	}
	if fErr != nil {
		t.Fatalf("earlier follower SyncRead failed (%v) while leader stayed %d and later leader SyncRead succeeded (ReadIndexResp hints delivered to follower: %v)",
			fErr, leaderID, proxies[followerIdx].takeRespHints())
	}
}
