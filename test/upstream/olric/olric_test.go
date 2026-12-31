package olric_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/wrap"
	"github.com/hashicorp/memberlist"
	"github.com/olric-data/olric"
	"github.com/olric-data/olric/config"
	"github.com/olric-data/olric/hasher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Olric opens its own listeners, so these tests run a cluster of real nodes in
// one process, over loopback and in real time.

const keys = 20 // spread over 7 partitions, so each of two nodes owns some

type node struct {
	*olric.EmbeddedClient
	db         *olric.Olric
	addr       string // the address that serves DMaps
	gossipPort int
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// startNode starts a node and joins it to peers. The configuration is
// config.New("local") with the changes of configure, which may be nil.
func startNode(t *testing.T, configure func(*config.Config), peers ...*node) *node {
	t.Helper()
	cfg := config.New("local")
	cfg.Logger = log.New(io.Discard, "", 0)
	cfg.PartitionCount = 7
	cfg.BindAddr, cfg.BindPort = "127.0.0.1", freePort(t)
	addr := net.JoinHostPort(cfg.BindAddr, strconv.Itoa(cfg.BindPort))
	cfg.MemberlistConfig = memberlist.DefaultLocalConfig()
	cfg.MemberlistConfig.Name = addr
	cfg.MemberlistConfig.BindAddr = "127.0.0.1"
	cfg.MemberlistConfig.BindPort = freePort(t)
	cfg.MemberlistConfig.AdvertisePort = cfg.MemberlistConfig.BindPort
	for _, p := range peers {
		cfg.Peers = append(cfg.Peers, fmt.Sprintf("127.0.0.1:%d", p.gossipPort))
	}
	started := make(chan struct{})
	cfg.Started = func() { close(started) }
	if configure != nil {
		configure(cfg)
	}

	db, err := olric.New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Shutdown(ctx)
	})
	failed := make(chan error, 1)
	go func() { failed <- db.Start() }()
	select {
	case <-started:
	case err := <-failed:
		require.FailNow(t, "node did not start", "%v", err)
	case <-time.After(20 * time.Second):
		require.FailNow(t, "node did not start in time")
	}
	return &node{EmbeddedClient: db.NewEmbeddedClient(), db: db, addr: addr, gossipPort: cfg.MemberlistConfig.BindPort}
}

// startPair starts two nodes and waits until both own partitions, and until each
// partition has replicas-1 backups.
func startPair(t *testing.T, replicas int, configure func(*config.Config)) (*node, *node) {
	t.Helper()
	both := func(cfg *config.Config) {
		cfg.ReplicaCount = replicas
		if configure != nil {
			configure(cfg)
		}
	}
	a := startNode(t, both)
	b := startNode(t, both, a)
	require.Eventually(t, func() bool {
		table, err := a.RoutingTable(t.Context())
		if err != nil {
			return false
		}
		owners := map[string]bool{}
		for _, route := range table {
			if len(route.PrimaryOwners) != 1 || len(route.ReplicaOwners) != replicas-1 {
				return false
			}
			owners[route.PrimaryOwners[0]] = true
		}
		return len(owners) == 2
	}, 20*time.Second, 50*time.Millisecond)
	return a, b
}

func newDMap(t *testing.T, client olric.Client, name string) olric.DMap {
	t.Helper()
	dm, err := client.NewDMap(name)
	require.NoError(t, err)
	return dm
}

func putAll(t *testing.T, dm olric.DMap) {
	t.Helper()
	for i := range keys {
		require.NoError(t, dm.Put(t.Context(), fmt.Sprint("key", i), "value"))
	}
}

func getString(t *testing.T, dm olric.DMap, key string) string {
	t.Helper()
	resp, err := dm.Get(t.Context(), key)
	require.NoError(t, err)
	value, err := resp.String()
	require.NoError(t, err)
	return value
}

// The documentation of Expire is: "Expire updates the expiry for the given key."
// With ReplicaCount 2 it also clears the value. The owner of the key sends its
// backups an entry with the new expiry and no value, and because that entry is
// the newest one, every later Get returns it.
func TestOlricExpireKeepsReplicatedValue(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, https://github.com/olric-data/olric/issues/305: Expire clears the value when ReplicaCount is above 1")
	}
	a, _ := startPair(t, 2, nil)
	client, err := olric.NewClusterClient([]string{a.addr})
	require.NoError(t, err)
	defer client.Close(context.Background())
	dm := newDMap(t, client, "expire")

	putAll(t, dm)
	for i := range keys {
		key := fmt.Sprint("key", i)
		require.Equal(t, "value", getString(t, dm, key))
		require.NoError(t, dm.Expire(t.Context(), key, time.Hour))
		assert.Equal(t, "value", getString(t, dm, key), key)
	}
}

// LockContext.Lease "sets or updates the timeout of the acquired lock", and
// Unlock "returns ErrNoSuchLock if there is no lock for the given key". Lease
// goes through Expire, so with ReplicaCount 2 it clears the token of the lock.
// The holder can no longer release the lock, and nobody else can take it until
// it times out.
func TestOlricUnlockAfterLease(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, https://github.com/olric-data/olric/issues/305: a lock cannot be released after Lease when ReplicaCount is above 1")
	}
	a, _ := startPair(t, 2, nil)
	client, err := olric.NewClusterClient([]string{a.addr})
	require.NoError(t, err)
	defer client.Close(context.Background())
	dm := newDMap(t, client, "lock")

	lock, err := dm.LockWithTimeout(t.Context(), "job", time.Hour, time.Second)
	require.NoError(t, err)
	require.NoError(t, lock.Lease(t.Context(), time.Hour))
	require.NoError(t, lock.Unlock(t.Context()))
}

// The documentation of Expire is: "Expire updates the expiry for the given key."
// The embedded client has a second way to lose the value in Expire, at any
// ReplicaCount: when another node owns the key, it forwards the call as a Put
// without a value and without the expiry.
func TestOlricEmbeddedExpireKeepsValue(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, not reported yet: Expire of the embedded client clears a value that another node owns")
	}
	a, _ := startPair(t, 1, nil)
	dm := newDMap(t, a, "expire")

	putAll(t, dm)
	for i := range keys {
		key := fmt.Sprint("key", i)
		require.NoError(t, dm.Expire(t.Context(), key, time.Hour))
		assert.Equal(t, "value", getString(t, dm, key), key)
	}
}

// The README says of a partition whose data is still on a previous owner: "The
// previous owners are only used for read and delete." After a node joins, it
// owns partitions whose data is still on the previous owner, until the balancer
// moves it (every 15 seconds by default). Get asks the previous owner too.
// Delete looks only at the new owner, finds nothing there, and reports success.
// The balancer then moves the deleted keys in.
func TestOlricDeleteWhileRebalancing(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, not reported yet: Delete does nothing for keys that have not moved to their new owner yet")
	}
	const interval = 3 * time.Second
	configure := func(cfg *config.Config) { cfg.TriggerBalancerInterval = interval }
	a := startNode(t, configure)
	dm := newDMap(t, a, "delete")
	putAll(t, dm)

	startNode(t, configure, a)
	require.Eventually(t, func() bool {
		table, err := a.RoutingTable(t.Context())
		if err != nil {
			return false
		}
		for _, route := range table {
			if len(route.PrimaryOwners) > 1 {
				return true
			}
		}
		return false
	}, 20*time.Second, 20*time.Millisecond, "expected at least one partition awaiting rebalance")
	for i := range keys {
		_, err := dm.Delete(t.Context(), fmt.Sprint("key", i))
		require.NoError(t, err)
	}

	time.Sleep(3 * interval) // let the balancer finish
	for i := range keys {
		key := fmt.Sprint("key", i)
		_, err := dm.Get(t.Context(), key)
		assert.ErrorIs(t, err, olric.ErrKeyNotFound, key)
	}
}

// The README says of keys with an expiry: "Periodically Redis tests a few keys
// at random among keys with an expire set. All the keys that are already expired
// are deleted from the keyspace." The eviction stops after the first DMap of a
// partition. Since Go 1.24, sync.Map visits its keys in a fixed order, so it is
// the same DMap every time, and the others keep their expired keys in memory
// for as long as that DMap has one key in the partition.
func TestOlricEvictsEveryDMap(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, not reported yet: expired keys are deleted from only one DMap per partition")
	}
	a := startNode(t, func(cfg *config.Config) { cfg.PartitionCount = 1 })
	names := []string{"dmap1", "dmap2", "dmap3", "dmap4"}
	for _, name := range names {
		dm := newDMap(t, a, name)
		require.NoError(t, dm.Put(t.Context(), "stays", "value"))
		for i := range 10 {
			require.NoError(t, dm.Put(t.Context(), fmt.Sprint("expires", i), "value", olric.PX(100*time.Millisecond)))
		}
	}

	// The eviction runs about ten times a second on each CPU.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		st, err := a.Stats(t.Context(), a.addr)
		require.NoError(c, err)
		for _, partition := range st.Partitions {
			require.Len(c, partition.DMaps, len(names))
			for name, dm := range partition.DMaps {
				assert.Equal(c, 1, dm.Length, "keys in %s", name)
			}
		}
	}, 10*time.Second, 100*time.Millisecond)
}

// The README says of the write quorum: "If the number of successful write
// operations is below W, the primary owner returns ErrWriteQuorum." With W=1 the
// owner's own copy is enough. But when a backup does not answer, Put returns the
// network error, so one frozen node stops all writes to the keys it backs up
// until the cluster drops that node.
func TestOlricWriteQuorumWithFrozenBackup(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in olric-data/olric v0.8.1, not reported yet: Put fails when a backup does not answer, although WriteQuorum is 1")
	}
	// Every connection that a node opens to another node.
	var (
		mu     sync.Mutex
		conns  []*wrap.Conn
		frozen bool
	)
	a, _ := startPair(t, 2, func(cfg *config.Config) {
		cfg.WriteQuorum = 1
		cfg.Client = config.NewClient()
		cfg.Client.ReadTimeout = 500 * time.Millisecond
		cfg.Client.MaxRetries = -1
		cfg.Client.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			defer mu.Unlock()
			fc := wrap.WrapConn(conn, wrap.StreamFault{})
			fc.Stall(wiretest.DirInbound, frozen)
			conns = append(conns, fc)
			return fc, nil
		}
	})
	dm := newDMap(t, a, "quorum")
	table, err := a.RoutingTable(t.Context())
	require.NoError(t, err)
	// A key that a owns, so that b is only its backup.
	var key string
	for i := range keys {
		k := fmt.Sprint("key", i)
		part := hasher.NewDefaultHasher().Sum64([]byte("quorum"+k)) % uint64(len(table))
		if table[part].PrimaryOwners[0] == a.addr {
			key = k
			break
		}
	}
	require.NotEmpty(t, key)
	require.NoError(t, dm.Put(t.Context(), key, "before"))

	t.Cleanup(func() {
		mu.Lock()
		frozen = false
		for _, conn := range conns {
			conn.Stall(wiretest.DirInbound, false)
		}
		mu.Unlock()
	})
	mu.Lock()
	frozen = true
	for _, conn := range conns {
		conn.Stall(wiretest.DirInbound, true)
	}
	mu.Unlock()
	require.NoError(t, dm.Put(t.Context(), key, "after"))
}
