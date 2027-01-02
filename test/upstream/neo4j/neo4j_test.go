package neo4j_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest/explore"
	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/neo4j/neo4j-go-driver/v6/neo4j/config"
)

// neo4j/neo4j-go-driver neo4j.Driver GoDoc (neo4j/driver.go:52-53):
// "Driver represents a pool of connections to a neo4j server or cluster. It's
// safe for concurrent use."
//
// In neo4j/internal/router/router.go:357-396, removeServerFromList mutates
// the live routing-table slice backing array in place via
// append(list[0:i], list[i+1:]...) while GetOrUpdateReaders,
// GetOrUpdateWriters, Readers, and Writers return uncopied slices without
// holding dbRoutersMut, racing with Pool.getPenaltiesForServers and
// corrupting slice elements even on a single goroutine.
//
// Note: neo4j/config.Config exposes no custom DialContext hook, so this test
// replays against real loopback TCP servers with explore.WithRealTime().
//
// Pinned plan: srv:n0:run@1=db-unavail
func TestNeo4jRouterSliceRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in neo4j/neo4j-go-driver v6.4.0 (https://github.com/neo4j/neo4j-go-driver/issues/736): Router.removeServerFromList mutates live routing-table slices in place without synchronization, causing a data race under -race")
	}

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "srv:n0:run", At: 1, Action: "db-unavail"}), func(x *explore.T) {
		var addrsMu sync.RWMutex
		var addrs [3]string

		makeHandler := func(name string) func(net.Conn, *fakeBoltServer) {
			return func(raw net.Conn, srv *fakeBoltServer) {
				if err := doBolt54Handshake(raw); err != nil {
					return
				}
				inFailed := false
				var qid int64
				connID := fmt.Sprintf("b1-%s-%d", name, srv.connSeq.Add(1))
				for {
					msg, err := readBoltMsg(raw)
					if err != nil {
						return
					}
					switch msg.tag {
					case tagHello:
						_ = writeSuccess(raw, map[string]any{
							"server":        "Neo4j/5.20.0",
							"connection_id": connID,
							"hints":         map[string]any{"telemetry.enabled": false},
						})
					case tagLogon, tagLogoff, tagReset, tagRollback, tagTele:
						if msg.tag == tagReset {
							inFailed = false
						}
						_ = writeSuccess(raw, map[string]any{})
					case tagGoodbye:
						return
					case tagRoute:
						addrsMu.RLock()
						a := addrs
						addrsMu.RUnlock()
						_ = writeSuccess(raw, map[string]any{
							"rt": map[string]any{
								"ttl": int64(60),
								"db":  "neo4j",
								"servers": []any{
									map[string]any{"role": "ROUTE", "addresses": []string{a[0], a[1], a[2]}},
									map[string]any{"role": "READ", "addresses": []string{a[0], a[1], a[2]}},
									map[string]any{"role": "WRITE", "addresses": []string{a[0], a[1], a[2]}},
								},
							},
						})
					case tagBegin:
						if inFailed {
							_ = writeIgnored(raw)
							continue
						}
						_ = writeSuccess(raw, map[string]any{})
					case tagRun:
						if inFailed {
							_ = writeIgnored(raw)
							continue
						}
						qid++
						if x.Point("srv:"+name+":run", "db-unavail") == "db-unavail" || name == "n0" {
							inFailed = true
							_ = writeFailure(raw, "Neo.TransientError.General.DatabaseUnavailable", "unavailable")
							continue
						}
						_ = writeSuccess(raw, map[string]any{"fields": []string{"ok"}, "t_first": int64(1), "qid": qid})
					case tagPull:
						if inFailed {
							_ = writeIgnored(raw)
							continue
						}
						_ = writeRecord(raw, []any{int64(1)})
						_ = writeSuccess(raw, map[string]any{"t_last": int64(1)})
					case tagDiscard:
						if inFailed {
							_ = writeIgnored(raw)
							continue
						}
						_ = writeSuccess(raw, map[string]any{"t_last": int64(1)})
					case tagCommit:
						if inFailed {
							_ = writeIgnored(raw)
							continue
						}
						_ = writeSuccess(raw, map[string]any{"bookmark": "bm-1"})
					}
				}
			}
		}

		for i := range 3 {
			name := fmt.Sprintf("n%d", i)
			s, err := startFakeBoltServer(makeHandler(name))
			if err != nil {
				x.Fatalf("startFakeBoltServer(%s): %v", name, err)
			}
			addrsMu.Lock()
			addrs[i] = s.Addr()
			addrsMu.Unlock()
			x.Cleanup(s.Close)
		}

		for round := range 20 {
			drv, err := neo4j.NewDriver("neo4j://"+addrs[0], neo4j.BasicAuth("neo4j", "pass", ""), func(c *config.Config) {
				c.AddressResolver = func(config.ServerAddress) []config.ServerAddress {
					addrsMu.RLock()
					a := addrs
					addrsMu.RUnlock()
					out := make([]config.ServerAddress, 0, 3)
					for _, addr := range a {
						h, p, _ := net.SplitHostPort(addr)
						out = append(out, config.NewServerAddress(h, p))
					}
					return out
				}
				c.MaxTransactionRetryTime = 50 * time.Millisecond
			})
			if err != nil {
				x.Fatalf("round %d NewDriver: %v", round, err)
			}
			var wg sync.WaitGroup
			start := make(chan struct{})
			for w := range 6 {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					<-start
					ctx, cancel := context.WithTimeout(x.Context(), 150*time.Millisecond)
					defer cancel()
					sess := drv.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "neo4j"})
					defer sess.Close(ctx)
					if worker%2 == 0 {
						_, _ = sess.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
							res, err := tx.Run(ctx, "CREATE (n)", nil)
							if err != nil {
								return nil, err
							}
							return res.Collect(ctx)
						})
					} else {
						_, _ = sess.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
							res, err := tx.Run(ctx, "RETURN 1", nil)
							if err != nil {
								return nil, err
							}
							return res.Collect(ctx)
						})
					}
				}(w)
			}
			close(start)
			wg.Wait()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = drv.Close(ctx)
			cancel()
		}
	}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
}

// neo4j/neo4j-go-driver config.Config (neo4j/config/driver.go:102-152) separates
// per-socket dial timeout from overall pool acquisition timeout:
//   - ConnectionAcquisitionTimeout: "Maximum amount of time to either acquire an
//     idle connection from the pool or create a new connection (when the pool is
//     not full)." (default: 1 * time.Minute)
//   - SocketConnectTimeout: "Connect timeout that will be set on underlying
//     sockets." (default: 5 * time.Second)
//
// In neo4j/internal/pool/pool.go:233-236, Pool.Borrow checks
// errorutil.IsTimeoutError(err) without checking ctx.Err() != nil and
// immediately returns *errorutil.PoolTimeout instead of trying remaining
// healthy nodes. Because retry.IsRetryable (neo4j/internal/retry/state.go:139-141)
// rejects *errorutil.PoolTimeout, a single blackholed node aborts cluster
// failover on the first attempt even with ample ConnectionAcquisitionTimeout
// and MaxTransactionRetryTime remaining.
//
// Note: neo4j/config.Config exposes no custom DialContext hook, so this test
// drives unmodified v6.4.0 via neo4j.NewDriver with RFC 5737 TEST-NET-1
// (192.0.2.1:7687) as the blackholed writer and explore.WithRealTime().
//
// Pinned plan: dial:192.0.2.1:7687@1=timeout
func TestNeo4jSocketConnectTimeoutAbortsFailover(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in neo4j/neo4j-go-driver v6.4.0 (https://github.com/neo4j/neo4j-go-driver/issues/737): Pool.Borrow misclassifies per-node SocketConnectTimeout as non-retryable PoolTimeout, aborting failover to healthy writers")
	}

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "dial:192.0.2.1:7687", At: 1, Action: "timeout"}), func(x *explore.T) {
		var healthyWriterReached atomic.Bool
		var writerAddr string

		makeHandler := func(role string) func(net.Conn, *fakeBoltServer) {
			return func(raw net.Conn, s *fakeBoltServer) {
				if role == "writer" {
					healthyWriterReached.Store(true)
				}
				if err := doBolt54Handshake(raw); err != nil {
					return
				}
				connID := fmt.Sprintf("b2-%s-%d", role, s.connSeq.Add(1))
				for {
					msg, err := readBoltMsg(raw)
					if err != nil {
						return
					}
					switch msg.tag {
					case tagHello:
						_ = writeSuccess(raw, map[string]any{
							"server":        "Neo4j/5.20.0",
							"connection_id": connID,
							"hints":         map[string]any{"telemetry.enabled": false},
						})
					case tagLogon, tagLogoff, tagReset, tagBegin, tagRollback, tagTele:
						_ = writeSuccess(raw, map[string]any{})
					case tagGoodbye:
						return
					case tagRoute:
						writers := []string{writerAddr}
						if x.Point("dial:192.0.2.1:7687", "timeout") == "timeout" {
							writers = []string{"192.0.2.1:7687", writerAddr}
						}
						_ = writeSuccess(raw, map[string]any{
							"rt": map[string]any{
								"ttl": int64(60),
								"db":  "neo4j",
								"servers": []any{
									map[string]any{"role": "ROUTE", "addresses": []string{writerAddr}},
									map[string]any{"role": "READ", "addresses": []string{writerAddr}},
									map[string]any{"role": "WRITE", "addresses": writers},
								},
							},
						})
					case tagRun:
						_ = writeSuccess(raw, map[string]any{"fields": []string{"ok"}, "t_first": int64(1), "qid": int64(1)})
					case tagPull:
						_ = writeRecord(raw, []any{int64(1)})
						_ = writeSuccess(raw, map[string]any{"t_last": int64(1)})
					case tagCommit:
						_ = writeSuccess(raw, map[string]any{"bookmark": "bm-1"})
					}
				}
			}
		}

		writerSrv, err := startFakeBoltServer(makeHandler("writer"))
		if err != nil {
			x.Fatalf("startFakeBoltServer(writer): %v", err)
		}
		x.Cleanup(writerSrv.Close)
		writerAddr = writerSrv.Addr()

		routerSrv, err := startFakeBoltServer(makeHandler("router"))
		if err != nil {
			x.Fatalf("startFakeBoltServer(router): %v", err)
		}
		x.Cleanup(routerSrv.Close)

		drv, err := neo4j.NewDriver("neo4j://"+routerSrv.Addr(), neo4j.BasicAuth("neo4j", "pass", ""), func(c *config.Config) {
			c.SocketConnectTimeout = 150 * time.Millisecond
			c.ConnectionAcquisitionTimeout = 5 * time.Second
			c.MaxTransactionRetryTime = 5 * time.Second
		})
		if err != nil {
			x.Fatalf("NewDriver: %v", err)
		}
		x.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = drv.Close(ctx)
		})

		ctx, cancel := context.WithTimeout(x.Context(), 5*time.Second)
		defer cancel()
		sess := drv.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "neo4j"})
		defer sess.Close(ctx)

		_, err = sess.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
			res, err := tx.Run(ctx, "CREATE (n)", nil)
			if err != nil {
				return nil, err
			}
			return res.Collect(ctx)
		})
		if err != nil {
			x.Fatalf("ExecuteWrite failed on single-node SocketConnectTimeout (healthyWriterReached=%v): %v", healthyWriterReached.Load(), err)
		}
		if !healthyWriterReached.Load() {
			x.Fatalf("expected failover to healthy writer %s", writerAddr)
		}
	}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
}
