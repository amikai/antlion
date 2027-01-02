// Package pgx_test holds pure testing/synctest regression tests for jackc/pgx
// v5.14.1 over wiretest.Net with pinned wiretest/explore replay plans.
package pgx_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type miniPGServer struct {
	ln       net.Listener
	onCopyIn func(conn net.Conn, be *pgproto3.Backend) bool

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func startMiniPGServer(ln net.Listener, onCopyIn func(conn net.Conn, be *pgproto3.Backend) bool) *miniPGServer {
	s := &miniPGServer{
		ln:       ln,
		onCopyIn: onCopyIn,
		conns:    make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s
}

func (s *miniPGServer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	_ = s.ln.Close()
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
}

func (s *miniPGServer) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return
			}
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = c.Close()
			return
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(conn net.Conn) {
			defer s.wg.Done()
			defer func() {
				_ = conn.Close()
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
			}()
			s.serveConn(conn)
		}(c)
	}
}

func (s *miniPGServer) serveConn(conn net.Conn) {
	be := pgproto3.NewBackend(conn, conn)
	for {
		msg, err := be.ReceiveStartupMessage()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.SSLRequest:
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return
			}
			continue
		case *pgproto3.StartupMessage:
		default:
			return
		}
		break
	}

	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "16.4"})
	be.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	be.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1234, SecretKey: []byte{1, 2, 3, 4}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := be.Flush(); err != nil {
		return
	}

	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *pgproto3.Terminate:
			return
		case *pgproto3.Query:
			sql := strings.ToUpper(strings.TrimSpace(m.String))
			if strings.HasPrefix(sql, "COPY ") && strings.Contains(sql, "FROM STDIN") {
				if s.onCopyIn != nil && !s.onCopyIn(conn, be) {
					return
				}
				be.Send(&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
				if err := be.Flush(); err != nil {
					return
				}
				for {
					cm, err := be.Receive()
					if err != nil {
						return
					}
					switch cm.(type) {
					case *pgproto3.CopyData:
					case *pgproto3.CopyDone:
						be.Send(&pgproto3.CommandComplete{CommandTag: []byte("COPY 1")})
						be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
						if err := be.Flush(); err != nil {
							return
						}
						goto nextQuery
					case *pgproto3.CopyFail:
						be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "57014", Message: "copy failed"})
						be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
						if err := be.Flush(); err != nil {
							return
						}
						goto nextQuery
					default:
						return
					}
				}
			}
			be.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
				{Name: []byte("ok"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1, Format: 0},
			}})
			be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}})
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err := be.Flush(); err != nil {
				return
			}
		case *pgproto3.Sync:
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err := be.Flush(); err != nil {
				return
			}
		}
	nextQuery:
	}
}

type slowChunkReader struct {
	chunks int
	delay  time.Duration
	onStep func(before bool)
}

func (r *slowChunkReader) Read(p []byte) (int, error) {
	if r.onStep != nil {
		r.onStep(true)
	}
	time.Sleep(r.delay)
	if r.onStep != nil {
		r.onStep(false)
	}
	if r.chunks <= 0 {
		return 0, io.EOF
	}
	r.chunks--
	return copy(p, "1\t2\n"), nil
}

type delayedBufferReader struct {
	buf   *bytes.Buffer
	delay time.Duration
}

func (d *delayedBufferReader) Read(p []byte) (int, error) {
	time.Sleep(d.delay)
	return d.buf.Read(p)
}

func closePGConn(x *explore.T, conn *pgconn.PgConn) {
	cctx, cancel := context.WithTimeout(x.Context(), 5*time.Second)
	defer cancel()
	_ = conn.Close(cctx)
}

func logReplayMetrics(t *testing.T, name string, virt, wall time.Duration) {
	t.Helper()
	t.Logf("METRICS case=%s virtual=%v wall=%v speedup=%.1fx", name, virt, wall, float64(virt)/float64(max(wall, 1)))
}

// TestPgxCopyFromReaderGoroutineLeak proves that pgconn.PgConn.CopyFrom returns
// while its background io.Reader goroutine is still active on two error paths:
//
// Broken contract in jackc/pgx v5.14.1 (pgconn/pgconn.go:1746-1759; HEAD:1747-1760):
//
//	On the normal exit path (pgconn/pgconn.go:1770-1772), CopyFrom closes
//	abortCopyChan and calls wg.Wait() ("Make sure io goroutine finishes before
//	writing."). However, on the bufferingReceiveErr != nil early return
//	(pgconn/pgconn.go:1746-1752) it omits both close(abortCopyChan) and
//	wg.Wait(), and on the serverError != nil early return
//	(pgconn/pgconn.go:1755-1759) it closes abortCopyChan without wg.Wait().
//	Because default OnPgError (pgconn/config.go:450) already returns false on
//	Severity == "FATAL", any standard client encountering PostgreSQL FATAL 57P01
//	or a mid-COPY TCP disconnect suffers a use-after-return / -race data race on
//	its caller-owned io.Reader (e.g., *bytes.Buffer).
func TestPgxCopyFromReaderGoroutineLeak(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in jackc/pgx v5.14.1 (https://github.com/jackc/pgx/issues/2793): PgConn.CopyFrom returns while background io.Reader goroutine is still active")
	}

	t.Run("server_eof", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "server_eof", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.MustPlan(explore.Step{Site: "copy:srv", At: 1, Action: "fail-before"}), func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, func(conn net.Conn, be *pgproto3.Backend) bool {
				be.Send(&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
				_ = be.Flush()
				if x.Op("copy:srv") == explore.OpFailBefore {
					_ = conn.Close()
					return false
				}
				return true
			})
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			cfg, err := pgconn.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable&connect_timeout=5")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			ctx, cancel := context.WithTimeout(x.Context(), 10*time.Second)
			defer cancel()
			conn, err := pgconn.ConnectConfig(ctx, cfg)
			if err != nil {
				x.Fatalf("ConnectConfig: %v", err)
			}
			defer closePGConn(x, conn)

			var returned atomic.Bool
			var postReturn atomic.Int64
			r := &slowChunkReader{
				chunks: 6,
				delay:  500 * time.Millisecond,
				onStep: func(_ bool) {
					if returned.Load() {
						postReturn.Add(1)
					}
				},
			}

			_, copyErr := conn.CopyFrom(ctx, r, "COPY t FROM STDIN")
			returned.Store(true)
			if copyErr == nil {
				x.Fatalf("expected error from CopyFrom on server EOF")
			}
			time.Sleep(5 * time.Second)
			if n := postReturn.Load(); n > 0 {
				x.Errorf("CopyFrom returned err=%v while reader goroutine remained active (%d post-return events)", copyErr, n)
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("fatal_default_on_pg_error", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "fatal_default_on_pg_error", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.MustPlan(explore.Step{Site: "copy:fatal", At: 1, Action: "fail-after"}), func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(2)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, func(conn net.Conn, be *pgproto3.Backend) bool {
				be.Send(&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
				_ = be.Flush()
				if x.Op("copy:fatal") == explore.OpFailAfter {
					be.Send(&pgproto3.ErrorResponse{
						Severity: "FATAL",
						Code:     "57P01",
						Message:  "terminating connection due to administrator command",
					})
					_ = be.Flush()
					return false
				}
				return true
			})
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			// Uses pgconn's default OnPgError (returns false on Severity == "FATAL").
			cfg, err := pgconn.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable&connect_timeout=5")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			ctx, cancel := context.WithTimeout(x.Context(), 10*time.Second)
			defer cancel()
			conn, err := pgconn.ConnectConfig(ctx, cfg)
			if err != nil {
				x.Fatalf("ConnectConfig: %v", err)
			}
			defer closePGConn(x, conn)

			var returned atomic.Bool
			var postReturn atomic.Int64
			r := &slowChunkReader{
				chunks: 6,
				delay:  500 * time.Millisecond,
				onStep: func(_ bool) {
					if returned.Load() {
						postReturn.Add(1)
					}
				},
			}

			_, copyErr := conn.CopyFrom(ctx, r, "COPY t FROM STDIN")
			returned.Store(true)
			if copyErr == nil {
				x.Fatalf("expected error from CopyFrom on FATAL ErrorResponse")
			}
			time.Sleep(5 * time.Second)
			if n := postReturn.Load(); n > 0 {
				x.Errorf("CopyFrom returned err=%v while reader goroutine remained active (%d post-return events)", copyErr, n)
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("caller_buffer_race", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "caller_buffer_race", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.MustPlan(explore.Step{Site: "copy:fatal", At: 1, Action: "fail-after"}), func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(3)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, func(conn net.Conn, be *pgproto3.Backend) bool {
				be.Send(&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
				_ = be.Flush()
				if x.Op("copy:fatal") == explore.OpFailAfter {
					be.Send(&pgproto3.ErrorResponse{
						Severity: "FATAL",
						Code:     "57P01",
						Message:  "admin shutdown",
					})
					_ = be.Flush()
					return false
				}
				return true
			})
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			cfg, err := pgconn.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable&connect_timeout=5")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			ctx, cancel := context.WithTimeout(x.Context(), 10*time.Second)
			defer cancel()
			conn, err := pgconn.ConnectConfig(ctx, cfg)
			if err != nil {
				x.Fatalf("ConnectConfig: %v", err)
			}
			defer closePGConn(x, conn)

			buf := bytes.NewBufferString("1\t2\n3\t4\n")
			r := &delayedBufferReader{buf: buf, delay: 100 * time.Millisecond}

			_, copyErr := conn.CopyFrom(ctx, r, "COPY t FROM STDIN")
			if copyErr == nil {
				x.Fatalf("expected CopyFrom error")
			}
			// Under -race, resetting the caller-owned buffer after CopyFrom returns
			// races with the orphaned goroutine still calling buf.Read.
			buf.Reset()
			time.Sleep(500 * time.Millisecond)
		}, explore.WithStallTimeout(5*time.Second))
	})
}

// TestPgxPoolCheckConnsHealthIgnoresMinIdleConns proves that
// pgxpool.Pool.checkConnsHealth evicts idle connections down to MinConns rather
// than preserving MinIdleConns, destroying all MinIdleConns standby connections
// every MaxConnIdleTime (30m) and recreating them 500ms later.
//
// Broken public contract in jackc/pgx v5.14.1 (pgxpool/pool.go:204-209,
// Config.MinIdleConns GoDoc; bug at pgxpool/pool.go:587, HEAD:594):
//
//	"MinIdleConns is the minimum number of idle connections in the pool. You
//	can increase this to ensure that there are always idle connections
//	available. This can help reduce tail latencies during request processing, as
//	you can avoid the latency of establishing a new connection while handling
//	requests. It is superior to MinConns for this purpose. Similar to MinConns,
//	the pool might temporarily dip below MinIdleConns after connection closes."
//
// Issue #2278 / PR #2279 updated NewWithConfig, ParseConfig, and checkMinConns
// to preserve MinIdleConns, but omitted idleConns > p.minIdleConns from the
// MaxConnIdleTime case in checkConnsHealth.
func TestPgxPoolCheckConnsHealthIgnoresMinIdleConns(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in jackc/pgx v5.14.1 (https://github.com/jackc/pgx/issues/2794): Pool.checkConnsHealth ignores MinIdleConns during MaxConnIdleTime eviction")
	}

	t.Run("idle_churn_65m", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "idle_churn_65m", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.Plan{}, func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(10)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, nil)
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			cfg, err := pgxpool.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.MaxConns = 4
			cfg.MinConns = 0
			cfg.MinIdleConns = 2
			cfg.HealthCheckPeriod = time.Minute
			cfg.MaxConnIdleTime = 30 * time.Minute
			cfg.MaxConnLifetime = 2 * time.Hour
			cfg.ConnConfig.ConnectTimeout = 5 * time.Second
			cfg.ConnConfig.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			pool, err := pgxpool.NewWithConfig(x.Context(), cfg)
			if err != nil {
				x.Fatalf("NewWithConfig: %v", err)
			}
			defer pool.Close()

			// Offset by 10s to avoid sampling on an exact 1m HealthCheckPeriod boundary.
			time.Sleep(65*time.Minute + 10*time.Second)
			stat := pool.Stat()
			if stat.MaxIdleDestroyCount() != 0 || stat.NewConnsCount() != 2 || stat.IdleConns() != 2 {
				x.Errorf("expected idleDestroy=0 newConns=2 idle=2, got idleDestroy=%d newConns=%d idle=%d",
					stat.MaxIdleDestroyCount(), stat.NewConnsCount(), stat.IdleConns())
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("active_load_35m", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "active_load_35m", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.Plan{}, func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(11)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, nil)
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			cfg, err := pgxpool.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.MaxConns = 6
			cfg.MinConns = 0
			cfg.MinIdleConns = 2
			cfg.HealthCheckPeriod = time.Minute
			cfg.MaxConnIdleTime = 30 * time.Minute
			cfg.MaxConnLifetime = 2 * time.Hour
			cfg.ConnConfig.ConnectTimeout = 5 * time.Second
			cfg.ConnConfig.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			pool, err := pgxpool.NewWithConfig(x.Context(), cfg)
			if err != nil {
				x.Fatalf("NewWithConfig: %v", err)
			}
			defer pool.Close()

			time.Sleep(100 * time.Millisecond)
			c1, err := pool.Acquire(x.Context())
			if err != nil {
				x.Fatalf("Acquire 1: %v", err)
			}
			defer c1.Release()
			c2, err := pool.Acquire(x.Context())
			if err != nil {
				x.Fatalf("Acquire 2: %v", err)
			}
			defer c2.Release()

			time.Sleep(35 * time.Minute)
			stat := pool.Stat()
			if stat.MaxIdleDestroyCount() != 0 || stat.NewConnsCount() != 4 || stat.IdleConns() != 2 {
				x.Errorf("expected idleDestroy=0 newConns=4 idle=2, got idleDestroy=%d newConns=%d idle=%d total=%d",
					stat.MaxIdleDestroyCount(), stat.NewConnsCount(), stat.IdleConns(), stat.TotalConns())
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("excess_and_lifetime_70m", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() { logReplayMetrics(t, "excess_and_lifetime_70m", virt, time.Since(wallStart)) }()

		explore.Replay(t, explore.Plan{}, func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(12)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:5432")
			srv := startMiniPGServer(ln, nil)
			x.Cleanup(srv.Close)

			cliHost := vnet.NewHost("10.0.0.10")
			cfg, err := pgxpool.ParseConfig("postgres://u:p@10.0.1.1:5432/db?sslmode=disable")
			if err != nil {
				x.Fatalf("ParseConfig: %v", err)
			}
			cfg.MaxConns = 4
			cfg.MinConns = 0
			cfg.MinIdleConns = 2
			cfg.HealthCheckPeriod = time.Minute
			cfg.MaxConnIdleTime = 30 * time.Minute
			cfg.MaxConnLifetime = time.Hour
			cfg.MaxConnLifetimeJitter = 5 * time.Minute
			cfg.ConnConfig.ConnectTimeout = 5 * time.Second
			cfg.ConnConfig.DialFunc = pgconn.DialFunc(cliHost.DialContext)

			pool, err := pgxpool.NewWithConfig(x.Context(), cfg)
			if err != nil {
				x.Fatalf("NewWithConfig: %v", err)
			}
			defer pool.Close()

			time.Sleep(100 * time.Millisecond)
			c1, err := pool.Acquire(x.Context())
			if err != nil {
				x.Fatalf("Acquire 1: %v", err)
			}
			c2, err := pool.Acquire(x.Context())
			if err != nil {
				c1.Release()
				x.Fatalf("Acquire 2: %v", err)
			}
			c3, err := pool.Acquire(x.Context())
			if err != nil {
				c1.Release()
				c2.Release()
				x.Fatalf("Acquire 3: %v", err)
			}
			c1.Release()
			c2.Release()
			c3.Release()

			time.Sleep(35 * time.Minute)
			stat := pool.Stat()
			if stat.MaxIdleDestroyCount() != 1 || stat.NewConnsCount() != 3 || stat.IdleConns() != 2 {
				x.Errorf("at 35m expected idleDestroy=1 newConns=3 idle=2, got idleDestroy=%d newConns=%d idle=%d",
					stat.MaxIdleDestroyCount(), stat.NewConnsCount(), stat.IdleConns())
			}

			time.Sleep(35 * time.Minute)
			stat2 := pool.Stat()
			if stat2.MaxLifetimeDestroyCount() != 2 || stat2.IdleConns() != 2 {
				x.Errorf("at 70m expected lifetimeDestroy=2 idle=2, got lifetimeDestroy=%d idle=%d",
					stat2.MaxLifetimeDestroyCount(), stat2.IdleConns())
			}
		}, explore.WithStallTimeout(5*time.Second))
	})
}
