package rqlite_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/rqlite/rqlite/v10/cdc"
	"github.com/rqlite/rqlite/v10/cluster"
	clstrPB "github.com/rqlite/rqlite/v10/cluster/proto"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/tcp"
	"google.golang.org/protobuf/encoding/protowire"
	pb "google.golang.org/protobuf/proto"
)

type fakeDB struct {
	mu       sync.Mutex
	execs    int
	backups  int
	onBackup func(*command.BackupRequest, io.Writer) (int, error)
}

func (f *fakeDB) Execute(_ context.Context, _ *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
	f.mu.Lock()
	f.execs++
	f.mu.Unlock()
	return []*command.ExecuteQueryResponse{
		{Result: &command.ExecuteQueryResponse_E{E: &command.ExecuteResult{RowsAffected: 1}}},
	}, 1, nil
}

func (f *fakeDB) Query(_ context.Context, qr *command.QueryRequest) ([]*command.QueryRows, command.ConsistencyLevel, uint64, error) {
	return []*command.QueryRows{{Columns: []string{"ok"}}}, qr.Level, 1, nil
}

func (f *fakeDB) Request(_ context.Context, _ *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
	return nil, 0, 1, nil
}

func (f *fakeDB) Backup(_ context.Context, br *command.BackupRequest, dst io.Writer) (int, error) {
	f.mu.Lock()
	f.backups++
	cb := f.onBackup
	f.mu.Unlock()
	if cb != nil {
		return cb(br, dst)
	}
	return 0, nil
}

func (f *fakeDB) Load(_ context.Context, _ *command.LoadRequest) error { return nil }

type fakeMgr struct {
	leaderAddr string
}

func (m *fakeMgr) LeaderAddr() (string, error)                              { return m.leaderAddr, nil }
func (m *fakeMgr) CommitIndex() (uint64, error)                             { return 0, nil }
func (m *fakeMgr) Remove(context.Context, *command.RemoveNodeRequest) error { return nil }
func (m *fakeMgr) Demote(context.Context, *command.DemoteNodeRequest) error { return nil }
func (m *fakeMgr) Promote(context.Context, *command.PromoteNodeRequest) error {
	return nil
}
func (m *fakeMgr) Notify(*command.NotifyRequest) error { return nil }
func (m *fakeMgr) Join(*command.JoinRequest) error     { return nil }
func (m *fakeMgr) Stepdown(bool, string) error         { return nil }

// cluster/DESIGN.md documents: "The wire format above the mux header is
// straightforward: an 8-byte little-endian length prefix followed by a
// marshaled proto.Command protobuf."
//
// PR #3050 replaced io.ReadFull with io.ReadAll(io.LimitReader(conn, int64(sz)))
// in cluster.Service.handleConn without checking len(p) != sz, so truncated
// frames ending on a valid protobuf field boundary are accepted and executed.
func TestRqliteClusterServiceRejectsTruncatedFrame(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in rqlite/rqlite v10.11.2 (6e76148), not reported yet: cluster.Service.handleConn accepts truncated length-prefixed RPC frames on EOF")
	}

	t.Run("execute_truncated_before_eof", func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:4002")
		defer ln.Close()

		db := &fakeDB{}
		svc := cluster.New(ln, db, &fakeMgr{leaderAddr: "10.0.1.1:4002"}, nil)
		if err := svc.Open(); err != nil {
			t.Fatalf("svc.Open: %v", err)
		}
		defer svc.Close()

		fullCmd := &clstrPB.Command{
			Type: clstrPB.Command_COMMAND_TYPE_EXECUTE,
			Request: &clstrPB.Command_ExecuteRequest{
				ExecuteRequest: &command.ExecuteRequest{
					Request: &command.Request{
						Statements: []*command.Statement{{Sql: "INSERT INTO t VALUES (1)"}},
					},
				},
			},
			Credentials: &clstrPB.Credentials{Username: "alice", Password: "secret"},
		}
		fullBytes, err := pb.Marshal(fullCmd)
		if err != nil {
			t.Fatalf("marshal full: %v", err)
		}
		truncBytes, err := pb.Marshal(&clstrPB.Command{Type: fullCmd.Type, Request: fullCmd.Request})
		if err != nil {
			t.Fatalf("marshal truncated: %v", err)
		}

		cliHost := vnet.NewHost("10.0.0.10")
		conn, err := cliHost.DialContext(context.Background(), "tcp", "10.0.1.1:4002")
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()

		var lenBuf [8]byte
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(fullBytes)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			t.Fatalf("write len: %v", err)
		}
		if _, err := conn.Write(truncBytes); err != nil {
			t.Fatalf("write body: %v", err)
		}
		if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}

		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var respLenBuf [8]byte
		_, readErr := io.ReadFull(conn, respLenBuf[:])

		db.mu.Lock()
		execs := db.execs
		db.mu.Unlock()

		if readErr == nil || execs != 0 {
			t.Fatalf("server accepted truncated EXECUTE frame (%d/%d bytes): execs=%d readErr=%v",
				len(truncBytes), len(fullBytes), execs, readErr)
		}
	})

	t.Run("backup_stream_truncated_before_trailer_flag", func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:4002")
		defer ln.Close()

		db := &fakeDB{
			onBackup: func(_ *command.BackupRequest, dst io.Writer) (int, error) {
				return dst.Write([]byte("fake-gzip"))
			},
		}
		svc := cluster.New(ln, db, &fakeMgr{leaderAddr: "10.0.1.1:4002"}, nil)
		if err := svc.Open(); err != nil {
			t.Fatalf("svc.Open: %v", err)
		}
		defer svc.Close()

		brBytes, err := pb.Marshal(&command.BackupRequest{
			Format:   command.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY,
			Compress: true,
		})
		if err != nil {
			t.Fatalf("marshal BackupRequest: %v", err)
		}
		var truncBytes []byte
		truncBytes = protowire.AppendTag(truncBytes, 1, protowire.VarintType)
		truncBytes = protowire.AppendVarint(truncBytes, uint64(clstrPB.Command_COMMAND_TYPE_BACKUP_STREAM))
		truncBytes = protowire.AppendTag(truncBytes, 5, protowire.BytesType)
		truncBytes = protowire.AppendBytes(truncBytes, brBytes)

		var fullBytes []byte
		fullBytes = append(fullBytes, truncBytes...)
		fullBytes = protowire.AppendTag(fullBytes, 16, protowire.VarintType)
		fullBytes = protowire.AppendVarint(fullBytes, 1)

		cliHost := vnet.NewHost("10.0.0.10")
		conn, err := cliHost.DialContext(context.Background(), "tcp", "10.0.1.1:4002")
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()

		var lenBuf [8]byte
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(fullBytes)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			t.Fatalf("write len: %v", err)
		}
		if _, err := conn.Write(truncBytes); err != nil {
			t.Fatalf("write body: %v", err)
		}
		if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}

		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var respLenBuf [8]byte
		_, readErr := io.ReadFull(conn, respLenBuf[:])
		var resp clstrPB.CommandBackupResponse
		if readErr == nil {
			respBuf := make([]byte, binary.LittleEndian.Uint64(respLenBuf[:]))
			if _, err := io.ReadFull(conn, respBuf); err == nil {
				_ = pb.Unmarshal(respBuf, &resp)
			}
		}

		db.mu.Lock()
		backups := db.backups
		db.mu.Unlock()

		if readErr == nil || backups != 0 {
			t.Fatalf("server accepted truncated BACKUP_STREAM frame (%d/%d bytes): backups=%d crc32c_trailer=%v close_conn=%v readErr=%v",
				len(truncBytes), len(fullBytes), backups, resp.Crc32CTrailer, resp.CloseConnection, readErr)
		}
	})
}

// Exported GoDoc in cdc/fifo.go states:
// "It is safe for concurrent use."
// "Close gracefully shuts down the queue, ensuring all pending operations are finished."
func TestRqliteCDCQueueCloseDoesNotDeadlockConcurrentOps(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in rqlite/rqlite v10.11.2 (6e76148), not reported yet: cdc.Queue deadlocks concurrent DeleteRange/Len/Enqueue calls when Close runs concurrently")
	}

	t.Run("DeleteRange", func(t *testing.T) {
		for i := range 20 {
			q, err := cdc.NewQueue(filepath.Join(t.TempDir(), "fifo.db"))
			if err != nil {
				t.Fatalf("NewQueue: %v", err)
			}
			for j := uint64(1); j <= 5; j++ {
				if err := q.Enqueue(&cdc.Event{Index: j, Data: bytes.Repeat([]byte("x"), 4096)}); err != nil {
					t.Fatalf("seed Enqueue: %v", err)
				}
			}

			var wg sync.WaitGroup
			errCh := make(chan error, 10)
			for range 10 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errCh <- q.DeleteRange(5)
				}()
			}
			q.Close()

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
				close(errCh)
				for err := range errCh {
					if err != nil && !errors.Is(err, cdc.ErrQueueClosed) {
						t.Fatalf("iter %d unexpected err: %v", i, err)
					}
				}
			case <-time.After(1 * time.Second):
				t.Fatalf("iter %d: cdc.Queue.DeleteRange deadlocked after concurrent Close()", i)
			}
		}
	})

	t.Run("Len", func(t *testing.T) {
		for i := range 20 {
			q, err := cdc.NewQueue(filepath.Join(t.TempDir(), "fifo.db"))
			if err != nil {
				t.Fatalf("NewQueue: %v", err)
			}
			for j := uint64(1); j <= 5; j++ {
				if err := q.Enqueue(&cdc.Event{Index: j, Data: bytes.Repeat([]byte("x"), 4096)}); err != nil {
					t.Fatalf("seed Enqueue: %v", err)
				}
			}

			var wg sync.WaitGroup
			for range 10 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_ = q.Len()
				}()
			}
			q.Close()

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(1 * time.Second):
				t.Fatalf("iter %d: cdc.Queue.Len deadlocked after concurrent Close()", i)
			}
		}
	})
}

// Plain fault (permanent shutdown deadlock): tcp.Mux.Serve blocks forever in
// wg.Wait() when a handleConn goroutine is stuck sending on an unbuffered
// sub-listener channel handler.c after a sub-listener stops calling Accept.
func TestRqliteTCPMuxServeExitsOnShutdownWithUnacceptedConn(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in rqlite/rqlite v10.11.2 (6e76148), not reported yet: tcp.Mux.Serve deadlocks in wg.Wait on shutdown when handleConn blocks on unbuffered handler.c")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	ln := vnet.MustListen("tcp", "10.0.1.1:4002")
	mux, err := tcp.NewMux(ln, nil)
	if err != nil {
		t.Fatalf("NewMux: %v", err)
	}
	subLn := mux.Listen(cluster.MuxRaftHeader)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- mux.Serve()
	}()

	cliHost := vnet.NewHost("10.0.0.10")
	conn, err := cliHost.DialContext(context.Background(), "tcp", "10.0.1.1:4002")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte{cluster.MuxRaftHeader}); err != nil {
		t.Fatalf("write header: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	_ = ln.Close()
	_ = mux.Close()

	select {
	case <-serveDone:
		if _, err := subLn.Accept(); err == nil {
			t.Fatal("expected closed error from sub-listener Accept after Serve exited")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("tcp.Mux.Serve() deadlocked in wg.Wait() because handleConn is blocked sending on unbuffered handler.c")
	}
}
