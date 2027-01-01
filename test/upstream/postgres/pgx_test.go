package postgres_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgproto3"
)

func connectPG(t *testing.T, dial pgconn.DialFunc, addr string) *pgconn.PgConn {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split addr %q: %v", addr, err)
	}
	cfg, err := pgconn.ParseConfig("host=" + host + " port=" + port + " user=test database=test sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	cfg.DialFunc = dial
	conn, err := pgconn.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("ConnectConfig: %v", err)
	}
	return conn
}

// Exported pgconn docs state:
// "Timeout checks if err was caused by a timeout. To be specific, it is true
// if err was caused within pgconn by a context.DeadlineExceeded or an
// implementer of net.Error where Timeout() is true."
// "ErrConnClosed is returned (possibly wrapped) when an operation is attempted
// on a connection that the driver has already closed..."
//
// In fact, Pipeline.receiveMessage stores the raw error in p.err and calls
// asyncClose() without calling p.fail(...), and ResultReader.receiveMessage
// calls asyncClose() without calling rr.pipeline.fail(err). Subsequent
// GetResults() or Close() calls overwrite p.err with ErrConnClosed (or return
// an unnormalized *net.OpError on Sync timeout).
func TestPGXPipelineClosePreservesError(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in jackc/pgx c0000eb, not reported yet: Pipeline.Close overwrites prior GetResults/ResultReader errors with ErrConnClosed and returns unnormalized timeout on Sync")
	}

	t.Run("request_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := newPGFakeServer(ln)
			srv.onMessage = func(_ net.Conn, _ *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					time.Sleep(10 * time.Second)
				}
				return true
			}
			srv.start()
			defer srv.Close()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			defer conn.Close(context.Background())

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			p := conn.StartPipeline(ctx)
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			_, getErr := p.GetResults()
			closeErr := p.Close()
			if !errors.Is(getErr, context.DeadlineExceeded) || !pgconn.Timeout(getErr) {
				t.Fatalf("GetResults = %T(%v), want Timeout wrapping DeadlineExceeded", getErr, getErr)
			}
			if !errors.Is(closeErr, context.DeadlineExceeded) || !pgconn.Timeout(closeErr) {
				t.Fatalf("Pipeline.Close = %T(%v), want %T(%v)", closeErr, closeErr, getErr, getErr)
			}
			<-conn.CleanupDone()
		})
	})

	t.Run("request_reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := newPGFakeServer(ln)
			srv.onMessage = func(c net.Conn, _ *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					if sc, ok := c.(*wiretest.StreamConn); ok {
						_ = sc.Reset()
					} else {
						_ = c.Close()
					}
					return false
				}
				return true
			}
			srv.start()
			defer srv.Close()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			defer conn.Close(context.Background())

			p := conn.StartPipeline(context.Background())
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			_, getErr := p.GetResults()
			closeErr := p.Close()
			if getErr == nil {
				t.Fatalf("GetResults = nil, want reset error")
			}
			if errors.Is(closeErr, pgconn.ErrConnClosed) && !errors.Is(getErr, pgconn.ErrConnClosed) {
				t.Fatalf("Pipeline.Close replaced %T(%v) with %T(%v)", getErr, getErr, closeErr, closeErr)
			}
			<-conn.CleanupDone()
		})
	})

	t.Run("sync_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := newPGFakeServer(ln)
			srv.onMessage = func(_ net.Conn, be *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					be.Send(&pgproto3.ParseComplete{})
					be.Send(&pgproto3.BindComplete{})
					be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
						{Name: []byte("n"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1},
					}})
					be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}})
					be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
					_ = be.Flush()
					time.Sleep(10 * time.Second)
				}
				return true
			}
			srv.start()
			defer srv.Close()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			defer conn.Close(context.Background())

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			p := conn.StartPipeline(ctx)
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			res, err := p.GetResults()
			if err != nil {
				t.Fatalf("GetResults(1): %v", err)
			}
			if r := res.(*pgconn.ResultReader).Read(); r.Err != nil {
				t.Fatalf("Read: %v", r.Err)
			}
			_, syncErr := p.GetResults()
			closeErr := p.Close()
			if !errors.Is(syncErr, context.DeadlineExceeded) || !pgconn.Timeout(syncErr) {
				t.Fatalf("GetResults(sync) = %T(%v), want Timeout wrapping DeadlineExceeded", syncErr, syncErr)
			}
			if !errors.Is(closeErr, context.DeadlineExceeded) || !pgconn.Timeout(closeErr) {
				t.Fatalf("Pipeline.Close = %T(%v), want %T(%v)", closeErr, closeErr, syncErr, syncErr)
			}
			<-conn.CleanupDone()
		})
	})

	t.Run("resultreader_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := newPGFakeServer(ln)
			srv.onMessage = func(_ net.Conn, be *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					be.Send(&pgproto3.ParseComplete{})
					be.Send(&pgproto3.BindComplete{})
					be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
						{Name: []byte("n"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1},
					}})
					_ = be.Flush()
					time.Sleep(10 * time.Second)
				}
				return true
			}
			srv.start()
			defer srv.Close()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			defer conn.Close(context.Background())

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			p := conn.StartPipeline(ctx)
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			res, err := p.GetResults()
			if err != nil {
				t.Fatalf("GetResults: %v", err)
			}
			readErr := res.(*pgconn.ResultReader).Read().Err
			closeErr := p.Close()
			if !errors.Is(readErr, context.DeadlineExceeded) || !pgconn.Timeout(readErr) {
				t.Fatalf("ResultReader.Read = %T(%v), want Timeout wrapping DeadlineExceeded", readErr, readErr)
			}
			if !errors.Is(closeErr, context.DeadlineExceeded) || !pgconn.Timeout(closeErr) {
				t.Fatalf("Pipeline.Close = %T(%v), want %T(%v)", closeErr, closeErr, readErr, readErr)
			}
			<-conn.CleanupDone()
		})
	})

	t.Run("double_getresults_eof", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := newPGFakeServer(ln)
			srv.onMessage = func(c net.Conn, _ *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					_ = c.Close()
					return false
				}
				return true
			}
			srv.start()
			defer srv.Close()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			defer conn.Close(context.Background())

			p := conn.StartPipeline(context.Background())
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			p.SendQueryParams("SELECT 2", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			_, err1 := p.GetResults()
			_, err2 := p.GetResults()
			closeErr := p.Close()
			if !errors.Is(err1, io.ErrUnexpectedEOF) {
				t.Fatalf("GetResults(1) = %T(%v), want ErrUnexpectedEOF", err1, err1)
			}
			if !errors.Is(err2, io.ErrUnexpectedEOF) || !errors.Is(closeErr, io.ErrUnexpectedEOF) {
				t.Fatalf("GetResults(2)=%T(%v) Close=%T(%v), want ErrUnexpectedEOF", err2, err2, closeErr, closeErr)
			}
			<-conn.CleanupDone()
		})
	})
}

type observeDeadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *observeDeadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

// Exported PgConn.CleanupDone GoDoc states:
// "CleanupDone returns a channel that will be closed after all underlying
// resources have been cleaned up."
//
// When a concurrent context cancellation invokes HandleUnwatchAfterCancel(),
// it calls SetDeadline(time.Time{}) after asyncClose installs its 15-second
// drain deadline, clearing the deadline so io.Copy(io.Discard, pgConn.conn)
// blocks indefinitely on a silent peer and CleanupDone never closes.
func TestPGXAsyncCloseDeadlineWipedByUnwatch(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in jackc/pgx c0000eb, not reported yet: asyncClose 15s drain deadline is cleared by concurrent HandleUnwatchAfterCancel")
	}

	t.Run("prepare_cancel_handler_realtime", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		stopSrv := make(chan struct{})
		srv := newPGFakeServer(ln)
		srv.onMessage = func(_ net.Conn, _ *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
			if _, ok := msg.(*pgproto3.Sync); ok {
				<-stopSrv
				return false
			}
			return true
		}
		srv.start()
		defer func() {
			close(stopSrv)
			srv.Close()
		}()

		var observed *observeDeadlineConn
		var d net.Dialer
		host, port, err := net.SplitHostPort(ln.Addr().String())
		if err != nil {
			t.Fatalf("split addr: %v", err)
		}
		cfg, err := pgconn.ParseConfig("host=" + host + " port=" + port + " user=test database=test sslmode=disable")
		if err != nil {
			t.Fatalf("ParseConfig: %v", err)
		}
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			// Wrap only the primary connection, not CancelRequest dials.
			if observed == nil {
				observed = &observeDeadlineConn{Conn: c}
				return observed, nil
			}
			return c, nil
		}
		cfg.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
			return &pgconn.CancelRequestContextWatcherHandler{
				Conn:               c,
				CancelRequestDelay: 0,
				DeadlineDelay:      20 * time.Millisecond,
			}
		}
		conn, err := pgconn.ConnectConfig(context.Background(), cfg)
		if err != nil {
			t.Fatalf("ConnectConfig: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if _, err := conn.Prepare(ctx, "s1", "SELECT 1", nil); err == nil {
			t.Fatalf("expected timeout error from Prepare")
		}

		time.Sleep(50 * time.Millisecond)

		observed.mu.Lock()
		dls := append([]time.Time(nil), observed.deadlines...)
		observed.mu.Unlock()
		if len(dls) == 0 {
			t.Fatalf("expected SetDeadline calls, got none")
		}
		last := dls[len(dls)-1]
		if last.IsZero() || time.Until(last) < 5*time.Second {
			t.Fatalf("asyncClose 15s drain deadline wiped by HandleUnwatchAfterCancel: last=%v all=%v", last, dls)
		}
	})

	t.Run("pipeline_cleanup_done_synctest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			stopSrv := make(chan struct{})
			srv := newPGFakeServer(ln)
			srv.onMessage = func(_ net.Conn, _ *pgproto3.Backend, msg pgproto3.FrontendMessage, _ *byte) bool {
				if _, ok := msg.(*pgproto3.Sync); ok {
					<-stopSrv
					return false
				}
				return true
			}
			srv.start()
			defer func() {
				close(stopSrv)
				srv.Close()
			}()

			conn := connectPG(t, vnet.NewHost("10.0.0.10").DialContext, "10.0.1.1:5432")
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			p := conn.StartPipeline(ctx)
			p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
			if err := p.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if _, err := p.GetResults(); err == nil {
				t.Fatalf("expected timeout error from GetResults")
			}

			// Let asyncClose install its 15s drain deadline and block in io.Copy.
			synctest.Wait()
			_ = p.Close()

			select {
			case <-conn.CleanupDone():
			case <-time.After(1 * time.Minute):
				t.Fatalf("CleanupDone() did not close after 1m (15s drain deadline was wiped by Unwatch)")
			}
		})
	})
}
