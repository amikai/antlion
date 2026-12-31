package litestream_test

import (
	"context"
	"database/sql"
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/wrap"
	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/s3"
	lswebdav "github.com/benbjohnson/litestream/webdav"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/superfly/ltx"
	"golang.org/x/net/webdav"
	_ "modernc.org/sqlite"
)

func skip(t *testing.T, bug string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in " + bug)
	}
}

// open returns a database with an empty table t, replicated only by the calls
// of the test, and a second connection that plays the application.
func open(t *testing.T, client litestream.ReplicaClient) (*litestream.DB, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	app, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	t.Cleanup(func() { app.Close() })
	exec(t, app, "PRAGMA journal_mode = wal")
	exec(t, app, "CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)")

	db := litestream.NewDB(path)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	require.NoError(t, db.Open())
	t.Cleanup(func() { db.Close(context.Background()) })
	return db, app
}

func exec(t *testing.T, app *sql.DB, query string) {
	t.Helper()
	_, err := app.Exec(query)
	require.NoError(t, err)
}

// restore restores the replica and returns how many rows came back.
func restore(t *testing.T, r *litestream.Replica, at time.Time) (int, error) {
	t.Helper()
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = filepath.Join(t.TempDir(), "restored")
	opt.Timestamp = at
	if err := r.Restore(t.Context(), opt); err != nil {
		return 0, err
	}
	out, err := sql.Open("sqlite", opt.OutputPath)
	require.NoError(t, err)
	defer out.Close()
	var n int
	require.NoError(t, out.QueryRow("SELECT count(*) FROM t").Scan(&n))
	return n, nil
}

// firstConnFault breaks only the first connection, all later ones are healthy.
type firstConnFault struct {
	net.Listener
	fault wrap.StreamFault
	used  atomic.Bool
}

func (l *firstConnFault) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil || l.used.Swap(true) {
		return c, err
	}
	return wrap.WrapConn(c, l.fault), nil
}

func davClient(url string) *lswebdav.ReplicaClient {
	client := lswebdav.NewReplicaClient()
	client.URL, client.Path = url, "/replica"
	return client
}

// The guide for storage clients describes files that are complete: "WriteLTXFile
// writes an LTX stream and returns its level, TXID range, size in bytes, and
// original timestamp." The WebDAV client uploads straight to the final name.
// When the connection breaks in the middle, a server that writes in place, such
// as the one of golang.org/x/net/webdav that rclone uses, keeps the first part.
// The next sync sees the name in the listing, takes the file as uploaded and
// never sends it again. The replica reports that it is in sync, but it cannot be
// restored. The SFTP and file clients write to a temporary name and rename.
func TestWebDAVInterruptedUploadIsRepeated(t *testing.T) {
	skip(t, "benbjohnson/litestream v0.5.21, https://github.com/benbjohnson/litestream/issues/1796: a broken WebDAV upload is taken as complete, and the replica cannot be restored")
	srv := httptest.NewUnstartedServer(&webdav.Handler{FileSystem: webdav.NewMemFS(), LockSystem: webdav.NewMemLS()})
	srv.Listener = &firstConnFault{
		Listener: srv.Listener,
		fault:    wrap.StreamFault{Direction: wiretest.DirInbound, DisconnectAfterBytes: 100_000},
	}
	srv.Start()
	defer srv.Close()

	db, app := open(t, davClient(srv.URL))
	require.NoError(t, db.SyncAndWait(t.Context()))

	exec(t, app, "INSERT INTO t (x) VALUES (randomblob(200000))")
	require.Error(t, db.SyncAndWait(t.Context()), "the connection should break during this upload")

	// The network is healthy from here on.
	require.NoError(t, db.SyncAndWait(t.Context()))
	status, err := db.SyncStatus(t.Context())
	require.NoError(t, err)
	require.True(t, status.InSync)

	rows, err := restore(t, db.Replica, time.Time{})
	require.NoError(t, err, "the replica is in sync, but cannot be restored")
	assert.Equal(t, 1, rows)
}

// Restore documents that it gives the latest state, and litestream refuses a
// replica whose file list has a gap. A PROPFIND reply that breaks off in the
// middle must therefore be an error. gowebdav drops the error of its XML decoder
// and returns the entries read so far, so litestream restores an old state and
// reports success.
func TestWebDAVBrokenListingIsAnError(t *testing.T) {
	skip(t, "studio-b12/gowebdav v0.13.0, https://github.com/studio-b12/gowebdav/issues/93: ReadDir returns part of a directory without an error, and litestream restores old data")
	dav := &webdav.Handler{FileSystem: webdav.NewMemFS(), LockSystem: webdav.NewMemLS()}
	var cut atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cut.Load() || r.Method != "PROPFIND" || !strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/ltx/0") {
			dav.ServeHTTP(w, r)
			return
		}
		rec := httptest.NewRecorder()
		dav.ServeHTTP(rec, r)
		maps.Copy(w.Header(), rec.Header())
		w.WriteHeader(rec.Code)
		io.WriteString(w, rec.Body.String()[:rec.Body.Len()/10])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler) // drops the connection
	}))
	defer srv.Close()

	db, app := open(t, davClient(srv.URL))
	for range 10 {
		exec(t, app, "INSERT INTO t (x) VALUES (1)")
		require.NoError(t, db.SyncAndWait(t.Context()))
	}
	rows, err := restore(t, db.Replica, time.Time{})
	require.NoError(t, err)
	require.Equal(t, 10, rows)

	cut.Store(true)
	rows, err = restore(t, db.Replica, time.Time{})
	if err == nil {
		assert.Equal(t, 10, rows, "the listing broke off, and restore reported success with old data")
	}
}

// The pattern guide says that useMetadata=true is there to "fetch accurate
// timestamps from backend metadata (required for point-in-time restores)". When
// a HeadObject request keeps failing, the S3 client drops the error and uses the
// upload time instead. A file that was uploaded later than it was written, for
// example after a network outage, then counts as too new, and the restore
// returns an older state than the one asked for, without an error.
func TestS3TimestampRestoreReportsFailedHead(t *testing.T) {
	skip(t, "benbjohnson/litestream v0.5.21, not reported yet: a timestamp restore ignores failed HeadObject requests and returns an older state")
	bucket := &bucket{objects: map[string]object{}}
	srv := httptest.NewServer(bucket)
	defer srv.Close()

	client := s3.NewReplicaClient()
	client.AccessKeyID, client.SecretAccessKey = "id", "secret"
	client.Region, client.Bucket, client.Path = "us-east-1", "bucket", "replica"
	client.Endpoint, client.ForcePathStyle = srv.URL, true

	db, app := open(t, client)
	require.NoError(t, db.SyncAndWait(t.Context()))
	time.Sleep(1100 * time.Millisecond) // S3 lists times in seconds
	exec(t, app, "INSERT INTO t (x) VALUES (1)")
	require.NoError(t, db.Sync(t.Context()))
	time.Sleep(10 * time.Millisecond)
	target := time.Now()
	time.Sleep(1100 * time.Millisecond)
	require.NoError(t, db.Replica.Sync(t.Context())) // uploaded late

	rows, err := restore(t, db.Replica, target)
	require.NoError(t, err)
	require.Equal(t, 1, rows)

	bucket.failHead.Store(true)
	rows, err = restore(t, db.Replica, target)
	if err == nil {
		assert.Equal(t, 1, rows, "restore reported success with a state older than the timestamp asked for")
	}
}

type object struct {
	data     []byte
	meta     http.Header
	modified time.Time
}

// bucket is an S3 server that knows the requests of a small replica.
type bucket struct {
	failHead atomic.Bool

	mu      sync.Mutex
	objects map[string]object
}

func (b *bucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")
	switch {
	case r.Method == http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		meta := http.Header{}
		for name, values := range r.Header {
			if strings.HasPrefix(name, "X-Amz-Meta-") {
				meta[name] = values
			}
		}
		b.objects[key] = object{data, meta, time.Now()}
		w.Header().Set("ETag", `"etag"`)
	case r.Method == http.MethodGet && key == "":
		type entry struct {
			Key          string
			Size         int
			LastModified string
		}
		result := struct {
			XMLName  xml.Name `xml:"ListBucketResult"`
			Contents []entry
		}{}
		query := r.URL.Query()
		for _, name := range slices.Sorted(maps.Keys(b.objects)) {
			if strings.HasPrefix(name, query.Get("prefix")) && name > query.Get("start-after") {
				o := b.objects[name]
				result.Contents = append(result.Contents, entry{name, len(o.data), o.modified.UTC().Format("2006-01-02T15:04:05.000Z")})
			}
		}
		xml.NewEncoder(w).Encode(result)
	default:
		o, ok := b.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		if r.Method == http.MethodHead && b.failHead.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		maps.Copy(w.Header(), o.meta)
		http.ServeContent(w, r, "", o.modified, strings.NewReader(string(o.data)))
	}
}

// stallingClient keeps its files on disk, but sends the first one it is asked for
// over a connection that goes silent after half of the file.
type stallingClient struct {
	*file.ReplicaClient
	vnet    *wiretest.Net
	stalled atomic.Bool
}

func (c *stallingClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	f, err := c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil || c.stalled.Swap(true) {
		return f, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	conn, err := c.vnet.DialFromContext(ctx, "tcp", "10.0.0.1:0", "10.0.1.1:80")
	if err != nil {
		return nil, err
	}
	fmt.Fprintln(conn, strconv.Quote(string(data[:len(data)/2])))
	// Like an HTTP response body, the read ends when its context is canceled.
	context.AfterFunc(ctx, func() { conn.Close() })
	return conn, nil
}

// ResumableReader documents its stall timeout: "bounds a single Read of an open
// stream. Nothing else does". Compaction opens each source itself and hands the
// open stream to the reader, which then has no function to cancel it and reads
// without the timeout. One silent connection blocks the compaction, for S3 until
// the 24 hour timeout of its HTTP client. Meanwhile the store refuses every
// other compaction and every snapshot of the database with ErrMaintenanceBusy.
// A restore opens its files through the reader and recovers after 30 seconds.
func TestCompactionSurvivesStalledRead(t *testing.T) {
	skip(t, "benbjohnson/litestream v0.5.21, not reported yet: compaction waits forever on a connection that goes silent")
	disk := file.NewReplicaClient(t.TempDir())
	db, app := open(t, disk)
	for range 3 {
		exec(t, app, "INSERT INTO t (x) VALUES (randomblob(100000))")
		require.NoError(t, db.SyncAndWait(t.Context()))
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:80")
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Sends the first half back, then stays silent with an open connection.
			var data string
			if _, err := fmt.Fscanf(conn, "%q\n", &data); err == nil {
				io.WriteString(conn, data)
			}
		}()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		compactor := litestream.NewCompactor(&stallingClient{ReplicaClient: disk, vnet: vnet}, nil)
		done := make(chan error, 1)
		go func() {
			_, err := compactor.Compact(ctx, 1)
			done <- err
		}()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(time.Hour):
			t.Error("compaction is still blocked after an hour on a silent connection")
			cancel()
			<-done
		}
	})
}

// Store.Heartbeat documents: "Sends pings only when all databases have synced
// successfully within the heartbeat interval." When the step from the WAL to the
// local LTX files fails, as with a full disk, the replica still counts every pass
// without new files as a success. The pings go on, although nothing that the
// application writes is replicated any more.
func TestHeartbeatStopsWhenSyncFails(t *testing.T) {
	skip(t, "benbjohnson/litestream v0.5.21, not reported yet: heartbeat pings continue while replication is stopped by a local error")
	var pings atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { pings.Add(1) }))
	defer srv.Close()

	path := filepath.Join(t.TempDir(), "db")
	app, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	defer app.Close()
	exec(t, app, "PRAGMA journal_mode = wal")
	exec(t, app, "CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)")

	db := litestream.NewDB(path)
	db.MonitorInterval = 20 * time.Millisecond
	client := file.NewReplicaClient(t.TempDir())
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.SyncInterval = 20 * time.Millisecond
	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	store.ShutdownSyncTimeout = 0
	store.HeartbeatCheckInterval = 20 * time.Millisecond
	store.Heartbeat = litestream.NewHeartbeatClient(srv.URL, time.Minute)
	store.Heartbeat.Interval = 300 * time.Millisecond
	require.NoError(t, store.Open(t.Context()))
	defer store.Close(context.Background())
	require.Eventually(t, func() bool { return pings.Load() > 0 }, 10*time.Second, 10*time.Millisecond)

	// A directory in the place of the next staging file makes every sync fail.
	_, txid, err := db.MaxLTX()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(db.LTXPath(0, txid+1, txid+1)+".tmp", 0o755))
	exec(t, app, "INSERT INTO t (x) VALUES (1)")
	require.Error(t, db.Sync(t.Context()))

	time.Sleep(time.Second) // more than three heartbeat intervals
	before := pings.Load()
	time.Sleep(time.Second)
	assert.Zero(t, pings.Load()-before, "pings sent although no write has been replicated for over a second")

	rows, err := restore(t, litestream.NewReplicaWithClient(nil, client), time.Time{})
	require.NoError(t, err)
	require.Zero(t, rows, "the row should not have been replicated")
}
