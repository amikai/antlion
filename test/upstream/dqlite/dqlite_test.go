//go:build nosqlite3

// go-dqlite builds outside C libdqlite only with -tags nosqlite3:
//
//	ANTLION_UPSTREAM_BUGS=1 go test -tags nosqlite3 ./...
package dqlite_test

import (
	"context"
	"database/sql"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/canonical/go-dqlite/v3/client"
	"github.com/canonical/go-dqlite/v3/driver"
)

func tcpDial(dial func(context.Context, string, string) (net.Conn, error)) client.DialFunc {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return dial(ctx, "tcp", addr)
	}
}

func openDriverDB(t *testing.T, drv *driver.Driver, name string) *sql.DB {
	t.Helper()
	c, err := drv.OpenConnector(name)
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	return sql.OpenDB(c)
}

// Go stdlib database/sql/driver.StmtQueryContext documents:
// "QueryContext must honor the context timeout and return when it is canceled."
//
// Protocol.More ignores ctx deadlines and cancellation, so multi-batch
// QueryContext hangs indefinitely in rows.Next() when a server stalls between
// row batches (also blocking sql.Rows.awaitDone on dc.Lock()).
func TestGoDqliteMultiBatchQueryNextIgnoresContextDeadline(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in canonical/go-dqlite f88c3ad, not reported yet: Protocol.More ignores ctx deadline and cancellation in multi-batch QueryContext")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		const addr = "10.0.1.1:9001"
		ln := vnet.MustListen("tcp", addr)
		node := startFakeNode(1, addr, ln)
		node.stallBatch2 = true
		defer node.Close()

		store := client.NewInmemNodeStore()
		if err := store.Set(context.Background(), []client.NodeInfo{{ID: 1, Address: addr, Role: client.Voter}}); err != nil {
			t.Fatal(err)
		}

		cliHost := vnet.NewHost("10.0.0.10")
		drv, err := driver.New(store, driver.WithDialFunc(tcpDial(cliHost.DialContext)))
		if err != nil {
			t.Fatal(err)
		}

		db := openDriverDB(t, drv, "test.db")
		defer db.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		rows, err := db.QueryContext(ctx, "SELECT n FROM t")
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		defer rows.Close()

		if !rows.Next() {
			t.Fatalf("expected first row, err=%v", rows.Err())
		}
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("Scan: %v", err)
		}

		done := make(chan struct{})
		began := time.Now()
		go func() {
			defer close(done)
			_ = rows.Next()
		}()

		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
			if elapsed := time.Since(began); elapsed > 500*time.Millisecond {
				t.Errorf("rows.Next() outlived 200ms context deadline: took %v (err=%v)", elapsed, rows.Err())
			}
		case <-timer.C:
			node.Close()
			<-done
			t.Errorf("rows.Next() hung past 200ms context deadline (still blocked after 2s)")
		}
	})
}

// Exported client/leader.go GoDoc documents:
// "If no leader is found, the function will keep retrying (with a capped
// exponential backoff) until the given context is canceled."
//
// Config.RetryStrategies calls unconditional time.Sleep(duration) without
// selecting on ctx.Done(), so FindLeader and driver.Connector.Connect outlive
// context deadlines by up to BackoffCap (default 1s).
func TestGoDqliteFindLeaderBackoffIgnoresContextCancellation(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in canonical/go-dqlite f88c3ad, not reported yet: Config.RetryStrategies sleeps without checking ctx.Done()")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		const addr = "10.0.1.1:9001"
		store := client.NewInmemNodeStore()
		if err := store.Set(context.Background(), []client.NodeInfo{{ID: 1, Address: addr, Role: client.Voter}}); err != nil {
			t.Fatal(err)
		}

		cliHost := vnet.NewHost("10.0.0.10")
		drv, err := driver.New(
			store,
			driver.WithDialFunc(tcpDial(cliHost.DialContext)),
			driver.WithConnectionBackoffFactor(100*time.Millisecond),
			driver.WithConnectionBackoffCap(1*time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		began := time.Now()
		conn, err := drv.OpenConnector("test.db")
		if err != nil {
			t.Fatal(err)
		}
		_, err = conn.Connect(ctx)
		elapsed := time.Since(began)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if elapsed > 100*time.Millisecond {
			t.Errorf("Connect outlived 50ms context deadline during backoff sleep: took %v (err=%v)", elapsed, err)
		}
	})
}

// Go stdlib database/sql/driver.ErrBadConn documents:
// "To prevent duplicate operations, ErrBadConn should NOT be returned if
// there's a possibility that the database server might have performed the
// operation. Even if the server sends back an error, you shouldn't return
// ErrBadConn."
//
// driverError maps post-send receive failures to driver.ErrBadConn, causing
// database/sql to silently retry committed ExecContext writes and duplicate
// server state.
func TestGoDqliteExecPostCommitReplyLossDoubleExecution(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in canonical/go-dqlite f88c3ad, not reported yet: driverError maps post-send errors to driver.ErrBadConn, double-executing committed writes")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		const addr = "10.0.1.1:9001"
		ln := vnet.MustListen("tcp", addr)
		node := startFakeNode(1, addr, ln)
		defer node.Close()

		droppedOnce := false
		node.onExec = func() bool {
			if !droppedOnce {
				droppedOnce = true
				return true
			}
			return false
		}

		store := client.NewInmemNodeStore()
		if err := store.Set(context.Background(), []client.NodeInfo{{ID: 1, Address: addr, Role: client.Voter}}); err != nil {
			t.Fatal(err)
		}

		cliHost := vnet.NewHost("10.0.0.10")
		drv, err := driver.New(
			store,
			driver.WithDialFunc(tcpDial(cliHost.DialContext)),
			driver.WithConnectionBackoffFactor(10*time.Millisecond),
			driver.WithConnectionBackoffCap(20*time.Millisecond),
		)
		if err != nil {
			t.Fatal(err)
		}

		db := openDriverDB(t, drv, "test.db")
		defer db.Close()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err = db.ExecContext(ctx, "INSERT INTO items(x) VALUES (1)")
		got := node.execCount.Load()
		if err == nil && got > 1 {
			t.Errorf("single ExecContext returned nil error, but server committed %d times", got)
		}
		if got > 1 {
			t.Errorf("non-idempotent write executed %d times (err=%v)", got, err)
		}
		if _, err2 := db.ExecContext(ctx, "INSERT INTO items(x) VALUES (2)"); err2 != nil {
			t.Errorf("follow-up ExecContext failed: %v", err2)
		}
	})
}
