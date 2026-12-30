package centrifugo_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge-go"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests run the real Centrifugo server, built from the version in
// go.mod, on a real PostgreSQL 16 or later. TESTKIT_POSTGRES_DSN is the URL of
// a server where the tests may create databases.
func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in centrifugal/centrifugo v6.11.0, not reported yet: %s", symptom)
	}
	if os.Getenv("TESTKIT_POSTGRES_DSN") == "" {
		t.Skip("TESTKIT_POSTGRES_DSN is not set")
	}
}

// deliveryTime is far more than the outbox poll interval of 100 ms.
const deliveryTime = 5 * time.Second

type centrifugo struct {
	bin, config, addr string
}

// newCentrifugo builds the server and prepares its configuration with a new
// database. It returns the URL of that database too.
func newCentrifugo(t *testing.T) (*centrifugo, string) {
	t.Helper()
	admin, err := pgx.Connect(t.Context(), os.Getenv("TESTKIT_POSTGRES_DSN"))
	require.NoError(t, err)
	defer func() { _ = admin.Close(t.Context()) }()
	name := fmt.Sprintf("testkit_centrifugo_%d", time.Now().UnixNano())
	_, err = admin.Exec(t.Context(), "CREATE DATABASE "+name)
	require.NoError(t, err)
	dsn, err := url.Parse(os.Getenv("TESTKIT_POSTGRES_DSN"))
	require.NoError(t, err)
	dsn.Path = "/" + name

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().(*net.TCPAddr)
	require.NoError(t, l.Close())

	config, err := json.Marshal(map[string]any{
		"client":      map[string]any{"insecure": true},
		"http_api":    map[string]any{"insecure": true},
		"http_server": map[string]any{"address": "127.0.0.1", "port": addr.Port},
		"broker": map[string]any{
			"enabled":  true,
			"type":     "postgres",
			"postgres": map[string]any{"dsn": dsn.String()},
		},
		"channel": map[string]any{"without_namespace": map[string]any{
			"history_size":               100,
			"history_ttl":                "10m",
			"force_recovery":             true,
			"force_positioning":          true,
			"allow_subscribe_for_client": true,
		}},
	})
	require.NoError(t, err)
	dir := t.TempDir()
	c := &centrifugo{
		bin:    filepath.Join(dir, "centrifugo"),
		config: filepath.Join(dir, "config.json"),
		addr:   addr.String(),
	}
	require.NoError(t, os.WriteFile(c.config, config, 0o600))
	out, err := exec.Command("go", "build", "-o", c.bin, "github.com/centrifugal/centrifugo/v6").CombinedOutput()
	require.NoError(t, err, "%s", out)
	return c, dsn.String()
}

// start runs the server until the returned function is called.
func (c *centrifugo) start(t *testing.T) (stop func()) {
	t.Helper()
	cmd := exec.Command(c.bin, "-c", c.config)
	require.NoError(t, cmd.Start())
	stopped := false
	stop = func() {
		if !stopped {
			stopped = true
			_ = cmd.Process.Signal(os.Interrupt)
			_ = cmd.Wait()
		}
	}
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", c.addr)
		if err != nil {
			return false
		}
		return conn.Close() == nil
	}, 20*time.Second, 50*time.Millisecond, "server does not listen")
	return stop
}

func (c *centrifugo) api(t *testing.T, method string, params any) {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	resp, err := http.Post("http://"+c.addr+"/api/"+method, "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var reply struct{ Error json.RawMessage }
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&reply))
	require.Empty(t, reply.Error, method)
}

// subscribe returns the data of the publications that a client gets from
// channel "news". The client is subscribed when subscribe returns.
func (c *centrifugo) subscribe(t *testing.T) <-chan string {
	t.Helper()
	client := centrifuge.NewJsonClient("ws://"+c.addr+"/connection/websocket", centrifuge.Config{})
	t.Cleanup(client.Close)
	sub, err := client.NewSubscription("news", centrifuge.SubscriptionConfig{Positioned: true, Recoverable: true})
	require.NoError(t, err)
	subscribed := make(chan struct{}, 10)
	pubs := make(chan string, 10)
	sub.OnSubscribed(func(centrifuge.SubscribedEvent) { subscribed <- struct{}{} })
	sub.OnPublication(func(e centrifuge.PublicationEvent) { pubs <- string(e.Data) })
	require.NoError(t, sub.Subscribe())
	require.NoError(t, client.Connect())
	select {
	case <-subscribed:
	case <-time.After(10 * time.Second):
		t.Fatal("client is not subscribed")
	}
	return pubs
}

func assertDelivered(t *testing.T, pubs <-chan string, want string) {
	t.Helper()
	select {
	case got := <-pubs:
		assert.Equal(t, want, got)
	case <-time.After(deliveryTime):
		assert.Fail(t, "publication is not delivered", "%s was committed, but the subscriber did not get it in %v", want, deliveryTime)
	}
}

// A new node starts reading the outbox after the highest id in the table, over
// all shards. Ids are in commit order only within one shard, so a transaction
// that is open at that moment on another shard has a lower id, and the node
// never reads its publication.
//
// RegisterEventHandler in internal/pgstreambroker says: "any message published
// after RegisterEventHandler returns is guaranteed to be delivered". The broker
// also reports ReliableDelivery, which turns off the periodic position check
// that force_positioning asks for, so the subscriber is not told either.
func TestCentrifugoPostgresPublicationOpenDuringStart(t *testing.T) {
	skipUpstreamBug(t, "a publication whose transaction is open while a node starts is never delivered by that node")

	server, dsn := newCentrifugo(t)
	server.start(t)() // creates the schema

	db, err := pgx.Connect(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(t.Context()) })
	other, err := pgx.Connect(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close(t.Context()) })

	// Find a channel on another shard. On the same shard its publication
	// would wait for the open transaction.
	var otherChannel string
	require.NoError(t, db.QueryRow(t.Context(), `
		SELECT 'other' || i FROM generate_series(1, 100) AS i
		 WHERE abs(hashtext('other' || i)::bigint) % 8 <> abs(hashtext('news')::bigint) % 8
		 LIMIT 1`).Scan(&otherChannel))

	const publish = `SELECT cf_stream_publish(p_channel => $1, p_data => $2::jsonb, p_history_ttl => interval '10 minutes', p_history_size => 100)`
	// Without an earlier publication, the subscribe call would wait for the
	// open transaction, which creates the metadata row of the channel.
	_, err = db.Exec(t.Context(), publish, "news", `"earlier"`)
	require.NoError(t, err)
	tx, err := db.Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), publish, "news", `"order paid"`)
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), publish, otherChannel, `"unrelated"`)
	require.NoError(t, err)

	server.start(t)
	pubs := server.subscribe(t)
	require.NoError(t, tx.Commit(t.Context()))
	assertDelivered(t, pubs, `"order paid"`)
}

// history_remove deletes the rows that the outbox workers read. A publication
// that no worker has read yet, at most 100 ms old by default, is gone for all
// subscribers although its publish call succeeded.
//
// The server API docs say about history_remove: "Current top stream position
// meta data kept untouched to avoid client disconnects due to insufficient
// state." Here the next publication ends the subscription with exactly that
// code. With the Redis broker the same calls deliver every publication.
func TestCentrifugoPostgresHistoryRemoveAfterPublish(t *testing.T) {
	skipUpstreamBug(t, "history_remove right after publish drops the publication for live subscribers")

	server, _ := newCentrifugo(t)
	server.start(t)
	pubs := server.subscribe(t)

	server.api(t, "publish", map[string]any{"channel": "news", "data": "first"})
	assertDelivered(t, pubs, `"first"`)

	server.api(t, "publish", map[string]any{"channel": "news", "data": "last"})
	server.api(t, "history_remove", map[string]any{"channel": "news"})
	assertDelivered(t, pubs, `"last"`)
}
