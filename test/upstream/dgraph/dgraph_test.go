package dgraph_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/dgraph-io/dgo/v250/protos/api"
	_ "github.com/dgraph-io/dgraph/v25/conn"
	"github.com/dgraph-io/dgraph/v25/protos/pb"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	buildOnce sync.Once
	builtBin  string
	buildErr  error
)

func dgraphBinary(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("DGRAPH_BIN"); p != "" {
		return p
	}
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "antlion-dgraph-bin-*")
		if err != nil {
			buildErr = err
			return
		}
		builtBin = filepath.Join(dir, "dgraph")
		cmd := exec.Command("go", "build", "-race", "-o", builtBin, "github.com/dgraph-io/dgraph/v25/dgraph")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("go build dgraph: %w\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatalf("%v", buildErr)
	}
	return builtBin
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func freePortOffset(t *testing.T) int {
	t.Helper()
	for range 200 {
		off := 10000 + (freePort(t) % 20000)
		l1, err1 := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 5080+off))
		if err1 != nil {
			continue
		}
		l2, err2 := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 6080+off))
		_ = l1.Close()
		if err2 != nil {
			continue
		}
		_ = l2.Close()
		return off
	}
	t.Fatal("failed to find free port offset")
	return 0
}

type raftFilterFunc func(fromID, toID uint64, msg raftpb.Message) bool

type raftProxy struct {
	pb.UnimplementedRaftServer
	toID       uint64
	targetAddr string
	listenAddr string
	srv        *grpc.Server
	ln         net.Listener

	mu     sync.Mutex
	filter raftFilterFunc

	maxCommitSeen atomic.Uint64
}

func startRaftProxy(t *testing.T, toID uint64, targetAddr string) *raftProxy {
	t.Helper()
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	ln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	p := &raftProxy{
		toID:       toID,
		targetAddr: targetAddr,
		listenAddr: ln.Addr().String(),
		ln:         ln,
		srv: grpc.NewServer(
			grpc.MaxRecvMsgSize(64<<20),
			grpc.MaxSendMsgSize(64<<20),
		),
	}
	pb.RegisterRaftServer(p.srv, p)
	go func() {
		_ = p.srv.Serve(ln)
	}()
	t.Cleanup(func() {
		p.srv.Stop()
		_ = ln.Close()
	})
	return p
}

func (p *raftProxy) setFilter(fn raftFilterFunc) {
	p.mu.Lock()
	p.filter = fn
	p.mu.Unlock()
}

func (p *raftProxy) shouldDrop(fromID uint64, msg raftpb.Message) bool {
	p.mu.Lock()
	fn := p.filter
	p.mu.Unlock()
	if fn == nil {
		return false
	}
	return fn(fromID, p.toID, msg)
}

func (p *raftProxy) dialTarget() (*grpc.ClientConn, error) {
	return grpc.NewClient(p.targetAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64<<20),
			grpc.MaxCallSendMsgSize(64<<20),
		),
	)
}

func (p *raftProxy) Heartbeat(req *api.Payload, stream pb.Raft_HeartbeatServer) error {
	cc, err := p.dialTarget()
	if err != nil {
		return err
	}
	defer cc.Close()
	upstream, err := pb.NewRaftClient(cc).Heartbeat(stream.Context(), req)
	if err != nil {
		return err
	}
	for {
		info, err := upstream.Recv()
		if err != nil {
			return err
		}
		if err := stream.Send(info); err != nil {
			return err
		}
	}
}

func (p *raftProxy) JoinCluster(ctx context.Context, rc *pb.RaftContext) (*api.Payload, error) {
	cc, err := p.dialTarget()
	if err != nil {
		return nil, err
	}
	defer cc.Close()
	return pb.NewRaftClient(cc).JoinCluster(ctx, rc)
}

func (p *raftProxy) IsPeer(ctx context.Context, rc *pb.RaftContext) (*pb.PeerResponse, error) {
	cc, err := p.dialTarget()
	if err != nil {
		return nil, err
	}
	defer cc.Close()
	return pb.NewRaftClient(cc).IsPeer(ctx, rc)
}

func (p *raftProxy) RaftMessage(stream pb.Raft_RaftMessageServer) error {
	cc, err := p.dialTarget()
	if err != nil {
		return err
	}
	defer cc.Close()
	upstream, err := pb.NewRaftClient(cc).RaftMessage(stream.Context())
	if err != nil {
		return err
	}
	var fromID uint64
	for {
		batch, err := stream.Recv()
		if err == io.EOF {
			return upstream.CloseSend()
		}
		if err != nil {
			return err
		}
		if fromID == 0 && batch.GetContext() != nil {
			fromID = batch.GetContext().GetId()
		}
		if batch.Payload != nil && len(batch.Payload.Data) > 0 {
			filtered := p.filterBatch(fromID, batch.Payload.Data)
			if len(filtered) == 0 {
				continue
			}
			batch = &pb.RaftBatch{
				Context: batch.Context,
				Payload: &api.Payload{Data: filtered},
			}
		}
		if err := upstream.Send(batch); err != nil {
			return err
		}
	}
}

func (p *raftProxy) filterBatch(fromID uint64, data []byte) []byte {
	var out bytes.Buffer
	for idx := 0; idx < len(data); {
		if len(data[idx:]) < 4 {
			break
		}
		sz := int(binary.LittleEndian.Uint32(data[idx : idx+4]))
		idx += 4
		if idx+sz > len(data) {
			break
		}
		raw := data[idx : idx+sz]
		idx += sz

		var msg raftpb.Message
		if err := msg.Unmarshal(raw); err != nil {
			continue
		}
		if msg.Commit > 0 {
			for {
				cur := p.maxCommitSeen.Load()
				if msg.Commit <= cur || p.maxCommitSeen.CompareAndSwap(cur, msg.Commit) {
					break
				}
			}
		}
		if p.shouldDrop(fromID, msg) {
			continue
		}
		_ = binary.Write(&out, binary.LittleEndian, uint32(len(raw)))
		out.Write(raw)
	}
	return out.Bytes()
}

type zeroProc struct {
	id         uint64
	proxy      *raftProxy
	cmd        *exec.Cmd
	clientConn *grpc.ClientConn
	client     pb.ZeroClient
	mu         sync.Mutex
	logs       bytes.Buffer
	exited     chan struct{}
}

func startZeroProc(t *testing.T, id uint64, peerAddr string, useProxy bool) *zeroProc {
	t.Helper()
	off := freePortOffset(t)
	realAddr := fmt.Sprintf("127.0.0.1:%d", 5080+off)

	var proxy *raftProxy
	myAddr := realAddr
	if useProxy {
		proxy = startRaftProxy(t, id, realAddr)
		myAddr = proxy.listenAddr
	}

	walDir := t.TempDir()
	args := []string{
		"zero",
		"--port_offset", fmt.Sprintf("%d", off),
		"--my", myAddr,
		"--wal", walDir,
		"--raft", fmt.Sprintf("idx=%d; learner=false;", id),
		"--rebalance_interval", "0",
		"--telemetry", "reports=false;",
		"--logtostderr",
	}
	if peerAddr != "" {
		args = append(args, "--peer", peerAddr)
	}
	cmd := exec.Command(dgraphBinary(t), args...)
	zp := &zeroProc{
		id:     id,
		proxy:  proxy,
		cmd:    cmd,
		exited: make(chan struct{}),
	}
	cmd.Stdout = &lockedWriter{mu: &zp.mu, buf: &zp.logs}
	cmd.Stderr = &lockedWriter{mu: &zp.mu, buf: &zp.logs}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start zero %d: %v", id, err)
	}
	go func() {
		_ = cmd.Wait()
		close(zp.exited)
	}()

	cc, err := grpc.NewClient(realAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64<<20),
			grpc.MaxCallSendMsgSize(64<<20),
		),
	)
	if err != nil {
		t.Fatalf("dial zero %d: %v", id, err)
	}
	zp.clientConn = cc
	zp.client = pb.NewZeroClient(cc)

	t.Cleanup(func() {
		_ = cc.Close()
		zp.stop()
	})
	return zp
}

func (z *zeroProc) stop() {
	select {
	case <-z.exited:
		return
	default:
	}
	if z.cmd.Process != nil {
		_ = z.cmd.Process.Kill()
	}
	select {
	case <-z.exited:
	case <-time.After(5 * time.Second):
	}
}

func (z *zeroProc) logText() string {
	z.mu.Lock()
	defer z.mu.Unlock()
	return z.logs.String()
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func waitForZeroLeader(t *testing.T, nodes []*zeroProc, timeout time.Duration) *zeroProc {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			select {
			case <-n.exited:
				continue
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			resp, err := n.client.Connect(ctx, &pb.Member{ClusterInfoOnly: true})
			cancel()
			if err == nil {
				for id, m := range resp.GetState().GetZeros() {
					if m.Leader && id == n.id {
						return n
					}
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, n := range nodes {
		t.Logf("zero %d logs:\n%s", n.id, n.logText())
	}
	t.Fatalf("timed out waiting for zero leader")
	return nil
}

func waitForClusterSize(t *testing.T, leader *zeroProc, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		resp, err := leader.client.Connect(ctx, &pb.Member{ClusterInfoOnly: true})
		cancel()
		if err == nil && len(resp.GetState().GetZeros()) == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d zeros in cluster", want)
}

// Published paper/dgraph.tex states:
//   - "Zero also runs an oracle which hands out monotonically-increasing logical
//     timestamps for transactions in the cluster"
//   - "A uid once allocated is never reallocated or reassigned. Thus, every node
//     in the graph can be referenced by a unique integer."
//   - "if any transaction Tx_i commits before Tx_j starts, then
//     T_commit^{Tx_i} < T_start^{Tx_j}."
func TestDgraphZeroFailoverStaleLeaseDuplicateUID(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dgraph-io/dgraph v25.5.2 (https://github.com/dgraph-io/dgraph/issues/9942): Zero calls updateLeases before prior-term Raft entries apply, reissuing UIDs on failover")
	}

	z1 := startZeroProc(t, 1, "", true)
	waitForZeroLeader(t, []*zeroProc{z1}, 15*time.Second)

	z2 := startZeroProc(t, 2, z1.proxy.listenAddr, true)
	z3 := startZeroProc(t, 3, z1.proxy.listenAddr, true)
	waitForClusterSize(t, z1, 3, 20*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	first, err := z1.client.AssignIds(ctx, &pb.Num{Val: 1, Type: pb.Num_UID})
	cancel()
	if err != nil {
		t.Fatalf("initial AssignIds: %v", err)
	}
	if first.EndId != 1 {
		t.Fatalf("expected initial UID 1, got %+v", first)
	}
	time.Sleep(1500 * time.Millisecond)
	baseCommit := max(z2.proxy.maxCommitSeen.Load(), z3.proxy.maxCommitSeen.Load())
	if baseCommit == 0 {
		t.Fatalf("expected followers to observe committed index > 0")
	}

	dropNewCommit := func(fromID, _ uint64, msg raftpb.Message) bool {
		return fromID == 1 && msg.Commit > baseCommit &&
			(msg.Type == raftpb.MsgApp || msg.Type == raftpb.MsgHeartbeat)
	}
	z2.proxy.setFilter(dropNewCommit)
	z3.proxy.setFilter(dropNewCommit)

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	renewed, err := z1.client.AssignIds(ctx, &pb.Num{Val: 10005, Type: pb.Num_UID})
	cancel()
	if err != nil {
		t.Fatalf("renewed AssignIds on Z1: %v", err)
	}

	z1.stop()
	z2.proxy.setFilter(nil)
	z3.proxy.setFilter(nil)

	newLeader := waitForZeroLeader(t, []*zeroProc{z2, z3}, 20*time.Second)

	var after *pb.AssignedIds
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		after, err = newLeader.client.AssignIds(ctx, &pb.Num{Val: 5, Type: pb.Num_UID})
		cancel()
		if err == nil {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("AssignIds on new leader %d failed: %v", newLeader.id, err)
	}

	if after.StartId <= renewed.EndId {
		t.Fatalf("DUPLICATE UID ALLOCATION: Z1 issued [%d..%d], new leader Z%d reissued [%d..%d]",
			renewed.StartId, renewed.EndId, newLeader.id, after.StartId, after.EndId)
	}
}

func TestDgraphZeroFailoverStaleLeaseDuplicateTsAndStaleStartTs(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dgraph-io/dgraph v25.5.2 (https://github.com/dgraph-io/dgraph/issues/9942): Zero calls updateLeases before prior-term Raft entries apply, reissuing timestamps and accepting stale StartTs")
	}

	z1 := startZeroProc(t, 1, "", true)
	waitForZeroLeader(t, []*zeroProc{z1}, 15*time.Second)

	z2 := startZeroProc(t, 2, z1.proxy.listenAddr, true)
	z3 := startZeroProc(t, 3, z1.proxy.listenAddr, true)
	waitForClusterSize(t, z1, 3, 20*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	first, err := z1.client.Timestamps(ctx, &pb.Num{Val: 1})
	cancel()
	if err != nil {
		t.Fatalf("initial Timestamps: %v", err)
	}
	if first.EndId != 1 {
		t.Fatalf("expected initial ts 1, got %+v", first)
	}
	time.Sleep(1500 * time.Millisecond)
	baseCommit := max(z2.proxy.maxCommitSeen.Load(), z3.proxy.maxCommitSeen.Load())
	if baseCommit == 0 {
		t.Fatalf("expected followers to observe committed index > 0")
	}

	dropNewCommit := func(fromID, _ uint64, msg raftpb.Message) bool {
		return fromID == 1 && msg.Commit > baseCommit &&
			(msg.Type == raftpb.MsgApp || msg.Type == raftpb.MsgHeartbeat)
	}
	z2.proxy.setFilter(dropNewCommit)
	z3.proxy.setFilter(dropNewCommit)

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	renewed, err := z1.client.Timestamps(ctx, &pb.Num{Val: 10005})
	cancel()
	if err != nil {
		t.Fatalf("renewed Timestamps on Z1: %v", err)
	}

	z1.stop()
	z2.proxy.setFilter(nil)
	z3.proxy.setFilter(nil)

	newLeader := waitForZeroLeader(t, []*zeroProc{z2, z3}, 20*time.Second)

	var after *pb.AssignedIds
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		after, err = newLeader.client.Timestamps(ctx, &pb.Num{Val: 1})
		cancel()
		if err == nil {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("Timestamps on new leader %d failed: %v", newLeader.id, err)
	}
	if after.StartId <= renewed.EndId {
		t.Errorf("DUPLICATE/NON-MONOTONIC TS: Z1 issued [%d..%d], new leader Z%d reissued [%d..%d]",
			renewed.StartId, renewed.EndId, newLeader.id, after.StartId, after.EndId)
	}

	staleStartTs := renewed.EndId - 1
	key := strconv.FormatUint(42, 36)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	res, err := newLeader.client.CommitOrAbort(ctx, &api.TxnContext{
		StartTs: staleStartTs,
		Keys:    []string{key},
	})
	cancel()
	if err == nil && !res.Aborted {
		t.Errorf("STALE STARTTS ACCEPTED (CommitTs < StartTs): StartTs=%d committed with CommitTs=%d on new leader Z%d",
			staleStartTs, res.CommitTs, newLeader.id)
	}
}

type fakeWorker struct {
	pb.UnimplementedWorkerServer
	pb.UnimplementedRaftServer

	gid   uint32
	addr  string
	mu    sync.Mutex
	moves []*pb.MovePredicatePayload
	dels  []*pb.MovePredicatePayload
}

func startFakeWorker(t *testing.T, gid uint32) *fakeWorker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake worker: %v", err)
	}
	fw := &fakeWorker{gid: gid, addr: ln.Addr().String()}
	srv := grpc.NewServer()
	pb.RegisterWorkerServer(srv, fw)
	pb.RegisterRaftServer(srv, fw)
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = ln.Close()
	})
	return fw
}

func (fw *fakeWorker) Heartbeat(_ *api.Payload, stream pb.Raft_HeartbeatServer) error {
	info := &pb.HealthInfo{
		Instance: "alpha",
		Address:  fw.addr,
		Group:    fmt.Sprintf("%d", fw.gid),
		Status:   "healthy",
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := stream.Send(info); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ticker.C:
		}
	}
}

func (fw *fakeWorker) MovePredicate(_ context.Context, in *pb.MovePredicatePayload) (*api.Payload, error) {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if in.DestGid == 0 {
		fw.dels = append(fw.dels, in)
	} else {
		fw.moves = append(fw.moves, in)
	}
	return &api.Payload{}, nil
}

func (fw *fakeWorker) lastMove() *pb.MovePredicatePayload {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if len(fw.moves) == 0 {
		return nil
	}
	return fw.moves[len(fw.moves)-1]
}

func (fw *fakeWorker) lastDelete() *pb.MovePredicatePayload {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if len(fw.dels) == 0 {
		return nil
	}
	return fw.dels[len(fw.dels)-1]
}

// Published paper/dgraph.tex:400-405 states:
// "Zero catches this by assigning a timestamp to the move operation. Any
// commits (on this shard) at a higher timestamp would be aborted, until the
// shard move has completed and the shard is brought back to the read-write
// mode."
func TestDgraphZeroCommitAfterMoveTsNotAborted(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dgraph-io/dgraph v25.5.2 (https://github.com/dgraph-io/dgraph/issues/9943): checkPreds/lease TOCTOU lets MoveTablet silently drop committed txns with CommitTs > MoveTs")
	}

	z1 := startZeroProc(t, 1, "", true)
	waitForZeroLeader(t, []*zeroProc{z1}, 15*time.Second)

	_ = startZeroProc(t, 2, z1.proxy.listenAddr, true)
	_ = startZeroProc(t, 3, z1.proxy.listenAddr, true)
	waitForClusterSize(t, z1, 3, 20*time.Second)

	w1 := startFakeWorker(t, 1)
	w2 := startFakeWorker(t, 2)

	for _, w := range []*fakeWorker{w1, w2} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := z1.client.Connect(ctx, &pb.Member{Id: uint64(w.gid), GroupId: w.gid, Addr: w.addr, ForceGroupId: true})
		cancel()
		if err != nil {
			t.Fatalf("Connect group %d: %v", w.gid, err)
		}
	}
	time.Sleep(1500 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := z1.client.ShouldServe(ctx, &pb.Tablet{GroupId: 1, Predicate: "0-balance"})
	cancel()
	if err != nil {
		t.Fatalf("ShouldServe: %v", err)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	_, err = z1.client.Timestamps(ctx, &pb.Num{Val: 1})
	cancel()
	if err != nil {
		t.Fatalf("initial Timestamps: %v", err)
	}

	var curAttempt atomic.Int64
	var curSrc atomic.Uint32
	curSrc.Store(1)
	var stopSpam atomic.Bool
	type committed struct {
		attempt  int64
		gid      uint32
		startTs  uint64
		commitTs uint64
	}
	committedPerAttempt := make([]committed, 0, 1024)
	var attemptMu sync.Mutex
	var spamWg sync.WaitGroup
	var nextStart atomic.Uint64
	nextStart.Store(1)
	for range 16 {
		spamWg.Add(1)
		go func() {
			defer spamWg.Done()
			for !stopSpam.Load() {
				att := curAttempt.Load()
				gid := curSrc.Load()
				st := nextStart.Add(1)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				res, err := z1.client.CommitOrAbort(ctx, &api.TxnContext{
					StartTs: st,
					Preds:   []string{fmt.Sprintf("%d-0-balance", gid)},
				})
				cancel()
				if err == nil && !res.Aborted {
					attemptMu.Lock()
					committedPerAttempt = append(committedPerAttempt, committed{attempt: att, gid: gid, startTs: st, commitTs: res.CommitTs})
					attemptMu.Unlock()
				}
			}
		}()
	}
	defer func() {
		stopSpam.Store(true)
		spamWg.Wait()
	}()

	srcGid := uint32(1)
	dstGid := uint32(2)
	for attempt := range 80 {
		curAttempt.Store(int64(attempt))
		attemptMu.Lock()
		committedPerAttempt = committedPerAttempt[:0]
		attemptMu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, moveErr := z1.client.MoveTablet(ctx, &pb.MoveTabletRequest{
			Namespace: 0,
			Tablet:    "balance",
			DstGroup:  dstGid,
		})
		cancel()

		srcW := w1
		if srcGid == 2 {
			srcW = w2
		}
		mv := srcW.lastMove()
		if moveErr != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if mv != nil {
			attemptMu.Lock()
			snapshot := append([]committed(nil), committedPerAttempt...)
			attemptMu.Unlock()
			for _, r := range snapshot {
				if r.attempt == int64(attempt) && r.gid == srcGid && r.commitTs > mv.TxnTs {
					stopSpam.Store(true)
					spamWg.Wait()
					t.Fatalf("SILENT DATA LOSS (attempt %d): txn StartTs=%d committed on group %d with CommitTs=%d > MoveTs=%d (MoveTablet succeeded and deleted pred=%q from group %d: del=%+v)",
						attempt, r.startTs, srcGid, r.commitTs, mv.TxnTs, mv.Predicate, srcGid, srcW.lastDelete())
				}
			}
			srcGid, dstGid = dstGid, srcGid
			curSrc.Store(srcGid)
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// Plain fault (Go data race / concurrent map read and write):
// Zero.RemoveNode reads s.state.Groups without holding s.RLock(), racing with
// Raft proposal application mutating s.state.Groups under s.Lock().
func TestDgraphZeroRemoveNodeDataRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in dgraph-io/dgraph v25.5.2 (https://github.com/dgraph-io/dgraph/issues/9944): Zero.RemoveNode reads s.state.Groups without RLock, racing with applyProposal")
	}

	z1 := startZeroProc(t, 1, "", false)
	waitForZeroLeader(t, []*zeroProc{z1}, 15*time.Second)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = z1.client.ShouldServe(ctx, &pb.Tablet{
				GroupId:   uint32((i % 8) + 1),
				Predicate: "0-racepred-" + string(rune('a'+(i%26))) + string(rune('0'+(i%10))),
			})
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = z1.client.RemoveNode(ctx, &pb.RemoveNodeRequest{
				GroupId: uint32((i % 8) + 1),
				NodeId:  999,
			})
			cancel()
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		logs := z1.logText()
		if strings.Contains(logs, "WARNING: DATA RACE") || strings.Contains(logs, "concurrent map") {
			close(stop)
			wg.Wait()
			t.Fatalf("DATA RACE / CONCURRENT MAP CRASH in Zero.RemoveNode:\n%s", logs)
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	logs := z1.logText()
	if strings.Contains(logs, "WARNING: DATA RACE") || strings.Contains(logs, "concurrent map") {
		t.Fatalf("DATA RACE / CONCURRENT MAP CRASH in Zero.RemoveNode:\n%s", logs)
	}
}
