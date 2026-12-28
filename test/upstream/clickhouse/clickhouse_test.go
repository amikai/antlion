package clickhouse_test

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in ClickHouse/clickhouse-go v2.53.0, " + issue + ": " + symptom)
	}
}

const serverAddr = "10.0.1.1:9000"

// run calls f in a synctest bubble with a server and a client whose pool holds
// at most maxOpenConns connections.
func run(t *testing.T, maxOpenConns int, f func(t *testing.T, srv *server, client driver.Conn)) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		srv := newServer(vnet.MustListen("tcp", serverAddr))
		d := vnet.Dialer("10.0.0.1")
		client, err := clickhouse.Open(&clickhouse.Options{
			Addr:         []string{serverAddr},
			MaxOpenConns: maxOpenConns,
			DialContext: func(ctx context.Context, addr string) (net.Conn, error) {
				return d.DialContext(ctx, "tcp", addr)
			},
		})
		require.NoError(t, err)
		defer client.Close()
		defer vnet.Close()
		defer srv.Close()
		f(t, srv, client)
	})
}

// The documentation of Batch.Flush says: "For native protocol this transmits
// the buffered block to the server and clears the local buffer." The one of
// WithReleaseConnection says: "The driver will reacquire a connection when it
// needs to transmit data."
//
// When the server refuses the new INSERT, for example because it is busy, Flush
// returns the error and keeps the row. The next Flush does not start another
// INSERT. It sends the row on the old connection, where the server drops it,
// returns nil and clears the buffer.
func TestClickHouseFlushRetryLosesRows(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/ClickHouse/clickhouse-go/issues/2416", "after a refused Flush the next one returns nil, but its rows are lost")
	run(t, 5, func(t *testing.T, srv *server, client driver.Conn) {
		batch, err := client.PrepareBatch(t.Context(), "INSERT INTO t", driver.WithReleaseConnection())
		require.NoError(t, err)
		require.NoError(t, batch.Append(uint64(1)))

		srv.rejecting.Store(true)
		require.ErrorContains(t, batch.Flush(), "Too many simultaneous queries")
		require.Equal(t, 1, batch.Rows())
		srv.rejecting.Store(false)

		require.NoError(t, batch.Flush())
		require.Equal(t, 0, batch.Rows())
		assert.NoError(t, batch.Send())
		assert.EqualValues(t, 1, srv.stored.Load(), "rows in the table")
	})
}

// A Flush that gets no connection, because the pool is busy or the server is
// down, sets the connection of the batch to nil. AppendStruct uses it.
func TestClickHouseAppendStructPanicsAfterFailedFlush(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/ClickHouse/clickhouse-go/issues/2418", "AppendStruct panics after a Flush that got no connection")
	run(t, 1, func(t *testing.T, _ *server, client driver.Conn) {
		type row struct {
			N uint64 `ch:"n"`
		}
		batch, err := client.PrepareBatch(t.Context(), "INSERT INTO t", driver.WithReleaseConnection())
		require.NoError(t, err)
		require.NoError(t, batch.AppendStruct(&row{1}))

		other, err := client.PrepareBatch(t.Context(), "INSERT INTO t")
		require.NoError(t, err)
		require.ErrorIs(t, batch.Flush(), clickhouse.ErrAcquireConnTimeout)
		require.NoError(t, other.Close())

		assert.NotPanics(t, func() { assert.NoError(t, batch.AppendStruct(&row{2})) })
	})
}

// PrepareBatch takes a connection from the pool before it parses the query. For
// a query that is not an INSERT it returns an error and never gives the
// connection back, so the client is unusable after MaxOpenConns such calls.
func TestClickHouseInvalidInsertLeaksConnection(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/ClickHouse/clickhouse-go/issues/2417", "PrepareBatch with an invalid INSERT takes a connection from the pool for good")
	run(t, 1, func(t *testing.T, _ *server, client driver.Conn) {
		_, err := client.PrepareBatch(t.Context(), "INSRT INTO t")
		require.ErrorContains(t, err, "invalid INSERT query")

		assert.Equal(t, 0, client.Stats().Open, "connections in use")
		assert.NoError(t, client.Ping(t.Context()))
	})
}

// The release notes of v2.52.0 say: "Context deadlines now only limit how long
// the client waits". Exec sets the deadline before it writes. These calls do
// not, so they wait for as long as the server does not read.
func TestClickHouseDeadlineIgnoredDuringWrite(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/ClickHouse/clickhouse-go/issues/2419", "Query, QueryRow, AsyncInsert and Batch.Flush ignore the context deadline while they write")
	large := "SELECT '" + strings.Repeat("x", 4<<20) + "'"
	for name, call := range map[string]func(context.Context, driver.Conn, driver.Batch) error{
		"Query": func(ctx context.Context, client driver.Conn, _ driver.Batch) error {
			_, err := client.Query(ctx, large)
			return err
		},
		"QueryRow": func(ctx context.Context, client driver.Conn, _ driver.Batch) error {
			return client.QueryRow(ctx, large).Err()
		},
		"AsyncInsert": func(ctx context.Context, client driver.Conn, _ driver.Batch) error {
			return client.AsyncInsert(ctx, large, true)
		},
		"Flush": func(_ context.Context, _ driver.Conn, batch driver.Batch) error {
			return batch.Flush()
		},
	} {
		t.Run(name, func(t *testing.T) {
			run(t, 5, func(t *testing.T, srv *server, client driver.Conn) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				// Leave an idle connection for the calls that need one.
				require.NoError(t, client.Ping(ctx))
				batch, err := client.PrepareBatch(ctx, "INSERT INTO t")
				require.NoError(t, err)
				for n := range uint64(1 << 19) {
					require.NoError(t, batch.Append(n))
				}
				require.NoError(t, client.Ping(ctx))

				srv.stalled.Store(true)
				done := make(chan error, 1)
				go func() { done <- call(ctx, client, batch) }()
				select {
				case err := <-done:
					assert.Error(t, err)
				case <-time.After(time.Hour):
					assert.Fail(t, "still waiting an hour after a deadline of 5s")
				}
			})
		})
	}
}

// With the setting extremes = 1, ClickHouse sends the minimum and the maximum of
// each column in a packet of its own after the result. The client returns them
// as two more rows. Over HTTP it does not.
func TestClickHouseExtremesReturnedAsRows(t *testing.T) {
	skipUpstreamBug(t, "not reported yet", "with extremes = 1 a result has two rows too many")
	run(t, 5, func(t *testing.T, srv *server, client driver.Conn) {
		srv.answer = func(out *proto.Buffer) {
			putBlock(out, chproto.ServerData, 1, 2, 3)
			putBlock(out, chproto.ServerExtremes, 1, 3)
			endOfStream(out)
		}
		rows, err := client.Query(t.Context(), "SELECT n FROM t")
		require.NoError(t, err)
		var got []uint64
		for rows.Next() {
			var n uint64
			require.NoError(t, rows.Scan(&n))
			got = append(got, n)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []uint64{1, 2, 3}, got)
	})
}

// HasData has no documentation. When a query fails, HasData returns false, and
// in about half of the runs Err returns nil, so the failed query looks like an
// empty result. After Next, Err always returns the error.
func TestClickHouseHasDataHidesError(t *testing.T) {
	skipUpstreamBug(t, "not reported yet", "after HasData returned false for a failed query, Err can return nil")
	run(t, 5, func(t *testing.T, srv *server, client driver.Conn) {
		srv.answer = func(out *proto.Buffer) { putException(out, "Memory limit exceeded") }
		const runs = 50
		hidden := 0
		for range runs {
			rows, err := client.Query(t.Context(), "SELECT n FROM t")
			require.NoError(t, err)
			synctest.Wait() // the exception has arrived
			require.False(t, rows.HasData())
			if rows.Err() == nil {
				hidden++
			}
			require.Error(t, rows.Close())
		}
		assert.Zero(t, hidden, "failed queries without an error, of %d", runs)
	})
}
