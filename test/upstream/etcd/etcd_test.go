package etcd_test

import (
	"context"
	"net"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/client/v3/leasing"
	"go.etcd.io/etcd/client/v3/naming/endpoints"
	"go.etcd.io/etcd/client/v3/naming/resolver"
	gresolver "google.golang.org/grpc/resolver"
)

const notReported = "not reported yet"

// skipUpstreamBug takes the link of the upstream issue, or notReported.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in etcd-io/etcd client/v3 v3.7.5, " + issue + ": " + symptom)
	}
}

// run calls f with an etcd server and two hosts, a and b. It uses the real
// clock: every watch of the etcd client waits on a channel that the package
// makes when it is loaded, and that keeps the clock of a synctest bubble from
// moving.
func run(t *testing.T, f func(t *testing.T, vnet *wiretest.Net, a, b *host)) {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	stop := startServer(vnet.MustListen("tcp", serverAddr))
	defer stop()
	a, b := newHost(t, vnet, "10.0.0.1"), newHost(t, vnet, "10.0.0.2")
	defer a.Close()
	defer b.Close()
	f(t, vnet, a, b)
}

// holdReplies keeps everything that the server sends to h on the network.
// The returned function delivers it.
func holdReplies(vnet *wiretest.Net, h *host) (release func()) {
	server, client := &net.IPAddr{IP: net.ParseIP("10.0.1.1")}, &net.IPAddr{IP: net.ParseIP(h.ip)}
	vnet.Hold(server, client)
	return func() { vnet.Release(server, client) }
}

// compactAway makes the server forget every revision before the current one,
// as Kubernetes and etcd's auto compaction do every few minutes.
func compactAway(t *testing.T, h *host) {
	resp, err := h.Put(t.Context(), "unrelated", "")
	require.NoError(t, err)
	_, err = h.Compact(t.Context(), resp.Header.Revision)
	require.NoError(t, err)
}

// requireReconnected waits until h can reach the server again.
func requireReconnected(t *testing.T, h *host) {
	require.Eventually(t, func() bool {
		_, err := h.Get(t.Context(), "unrelated")
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
}

// testWatchReconnect watches a key that was written before the watch, breaks
// the connection and writes the key again. It returns the values seen.
func testWatchReconnect(t *testing.T, opts ...clientv3.OpOption) (values []string) {
	run(t, func(t *testing.T, _ *wiretest.Net, a, b *host) {
		_, err := b.Put(t.Context(), "job", "before the watch")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		watch := a.Watch(ctx, "job", append(opts, clientv3.WithCreatedNotify())...)
		created := <-watch
		require.True(t, created.Created)

		a.disconnect()
		a.reconnect()
		_, err = b.Put(t.Context(), "job", "after the watch")
		require.NoError(t, err)
		for resp := range watch {
			require.NoError(t, resp.Err())
			for _, ev := range resp.Events {
				values = append(values, string(ev.Kv.Value))
			}
			if len(values) > 0 && values[len(values)-1] == "after the watch" {
				cancel()
			}
		}
	})
	return values
}

func TestWatchReconnectWithRevision(t *testing.T) {
	t.Parallel()
	// The first Put is revision 2.
	assert.Equal(t, []string{"after the watch"}, testWatchReconnect(t, clientv3.WithRev(3)))
}

// The documentation of Watcher says: "If the requested revision is 0 or
// unspecified, the returned channel will return watch events that happen after
// the server receives the watch request." When the connection breaks before the
// first event, the client resumes the watch at the revision that the store had
// when the watch was created, and that revision is included. If it changed a
// watched key, the watch reports a change from before it began.
func TestWatchReconnectWithoutRevision(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/etcd-io/etcd/issues/23224", "after a reconnect, a watch without a revision reports an event from before the watch")
	t.Parallel()
	assert.Equal(t, []string{"after the watch"}, testWatchReconnect(t))
}

// testLockGivesUp lets a call Lock with a timeout of half a second on a free lock.
// The server's replies are held for held. Then b has to get the lock, which a
// does not have.
func testLockGivesUp(t *testing.T, held time.Duration) {
	run(t, func(t *testing.T, vnet *wiretest.Net, a, b *host) {
		sa, err := concurrency.NewSession(a.Client)
		require.NoError(t, err)
		defer sa.Close()
		sb, err := concurrency.NewSession(b.Client)
		require.NoError(t, err)
		defer sb.Close()

		timer := time.AfterFunc(held, holdReplies(vnet, a))
		defer timer.Stop()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		mutex := concurrency.NewMutex(sa, "lock")
		if err := mutex.Lock(ctx); err == nil {
			require.NoError(t, mutex.Unlock(t.Context()))
		} else {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			time.Sleep(held)
			// What a careful caller may try. It returns ErrLockReleased.
			t.Log("Unlock after the failed Lock:", mutex.Unlock(t.Context()))
		}

		ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		assert.NoError(t, concurrency.NewMutex(sb, "lock").Lock(ctx), "b takes a lock that nobody holds")
	})
}

func TestMutexLockFastReply(t *testing.T) {
	t.Parallel()
	testLockGivesUp(t, 50*time.Millisecond)
}

// The documentation of Mutex.Lock says: "If the context is canceled while
// trying to acquire the lock, the mutex tries to clean its stale lock entry."
// It does not when the context ends during the first request, which creates the
// entry. The entry then belongs to a session that is kept alive, so the lock
// stays taken although nobody holds it, and Unlock refuses to remove it.
func TestMutexLockSlowReply(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/etcd-io/etcd/issues/23222", "Mutex.Lock that times out leaves the lock taken for as long as the session lives")
	t.Parallel()
	testLockGivesUp(t, time.Second)
}

// The documentation of Mutex.Lock says: "Lock locks the mutex with a cancelable
// context." When the context ends while Lock waits for another holder, Lock
// deletes its entry with the context of the client, which has no deadline. With
// a server that has gone silent it does not return.
func TestMutexLockSilentServer(t *testing.T) {
	skipUpstreamBug(t, notReported, "Mutex.Lock does not return when its context ends while the server is silent")
	t.Parallel()
	run(t, func(t *testing.T, vnet *wiretest.Net, a, b *host) {
		sb, err := concurrency.NewSession(b.Client)
		require.NoError(t, err)
		defer sb.Close()
		require.NoError(t, concurrency.NewMutex(sb, "lock").Lock(t.Context()))
		sa, err := concurrency.NewSession(a.Client)
		require.NoError(t, err)
		defer sa.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- concurrency.NewMutex(sa, "lock").Lock(ctx) }()
		time.Sleep(time.Second) // Lock waits for b now
		release := holdReplies(vnet, a)
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			release()
		case <-time.After(10 * time.Second):
			t.Error("Lock with a timeout of 2s still runs after 11s")
			release()
			<-done
		}
	})
}

// testSTMReadSet runs a transaction that reads with read, while another client
// changes the key "a" before the first commit. It returns how often the
// transaction ran.
func testSTMReadSet(t *testing.T, read func(stm concurrency.STM)) (attempts int) {
	run(t, func(t *testing.T, _ *wiretest.Net, a, b *host) {
		_, err := concurrency.NewSTM(a.Client, func(stm concurrency.STM) error {
			attempts++
			read(stm)
			if attempts == 1 {
				if _, err := b.Put(t.Context(), "a", "changed"); err != nil {
					return err
				}
			}
			stm.Put("sum", "")
			return nil
		}, concurrency.WithIsolation(concurrency.RepeatableReads))
		require.NoError(t, err)
	})
	return attempts
}

func TestSTMGetKeysTogether(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 2, testSTMReadSet(t, func(stm concurrency.STM) {
		stm.Get("a", "b")
	}), "times the transaction ran")
}

// The documentation of STM.Get says that it "inserts the key in the txn's read
// set". With several keys, Get returns as soon as it finds one that was read
// before. The others are not read and do not get into the read set, so a change
// to them goes unnoticed and the transaction commits on old data. Get also
// returns the value of the key it found instead of that of the first key.
func TestSTMGetKeysAgain(t *testing.T) {
	skipUpstreamBug(t, notReported, "STM.Get with several keys skips all of them when one was read before, so a conflict is missed")
	t.Parallel()
	assert.Equal(t, 2, testSTMReadSet(t, func(stm concurrency.STM) {
		stm.Get("b")
		stm.Get("a", "b")
	}), "times the transaction ran")
}

// clientConn receives the addresses that a resolver finds.
type clientConn struct {
	gresolver.ClientConn
	addrs chan []string
}

func (c *clientConn) UpdateState(s gresolver.State) error {
	var addrs []string
	for _, ep := range s.Endpoints {
		addrs = append(addrs, ep.Addresses[0].Addr)
	}
	c.addrs <- addrs
	return nil
}

func (c *clientConn) ReportError(error) {}

// testResolver moves a service from one address to another while the resolver
// has no connection, and expects the resolver to find out.
func testResolver(t *testing.T, compact bool) {
	run(t, func(t *testing.T, _ *wiretest.Net, a, b *host) {
		service, err := endpoints.NewManager(b.Client, "service")
		require.NoError(t, err)
		require.NoError(t, service.AddEndpoint(t.Context(), "service/1", endpoints.Endpoint{Addr: "old"}))

		builder, err := resolver.NewBuilder(a.Client)
		require.NoError(t, err)
		cc := &clientConn{addrs: make(chan []string, 10)}
		r, err := builder.Build(gresolver.Target{URL: url.URL{Scheme: "etcd", Path: "/service"}}, cc, gresolver.BuildOptions{})
		require.NoError(t, err)
		defer r.Close()
		require.Equal(t, []string{"old"}, <-cc.addrs)

		a.disconnect()
		require.NoError(t, service.Update(t.Context(), []*endpoints.UpdateWithOpts{
			endpoints.NewDeleteUpdateOpts("service/1"),
			endpoints.NewAddUpdateOpts("service/2", endpoints.Endpoint{Addr: "new"}),
		}))
		if compact {
			compactAway(t, b)
		}
		a.reconnect()

		requireReconnected(t, a)
		// ResolveNow is how gRPC asks for new addresses when it cannot connect.
		r.ResolveNow(gresolver.ResolveNowOptions{})
		select {
		case addrs := <-cc.addrs:
			assert.Equal(t, []string{"new"}, addrs)
		case <-time.After(5 * time.Second):
			t.Error("the resolver still reports the old address 5s after the client reconnected")
		}
	})
}

func TestResolverReconnect(t *testing.T) {
	t.Parallel()
	testResolver(t, false)
}

// The package naming offers "an etcd-backed gRPC resolver for discovering gRPC
// services". Its documentation does not say what happens when the watch of the
// resolver fails. When the server compacts its history while the client is
// disconnected, the watch ends with ErrCompacted. The resolver then stops for
// good without telling gRPC, which keeps the old addresses as long as the
// connection to the service exists. ResolveNow does nothing.
func TestResolverReconnectAfterCompaction(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/etcd-io/etcd/issues/23223", "the gRPC resolver stops for good when its watch is compacted, and gRPC keeps the old addresses")
	t.Parallel()
	testResolver(t, true)
}

// countingKV counts reads with a context that has already ended.
type countingKV struct {
	clientv3.KV
	futile atomic.Int64
}

func (kv *countingKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if ctx.Err() != nil {
		kv.futile.Add(1)
	}
	return kv.KV.Get(ctx, key, opts...)
}

// testLeasing lets a cache a key, breaks a's connection and then lets b write
// the key. The context of a's Get is cancelled after Get returned if cancelGet
// is set, as with a context for each request.
func testLeasing(t *testing.T, cancelGet bool) {
	run(t, func(t *testing.T, _ *wiretest.Net, a, b *host) {
		kv := &countingKV{KV: a.KV}
		a.KV = kv
		cacheA, closeA, err := leasing.NewKV(a.Client, "leasing/")
		require.NoError(t, err)
		defer closeA()
		cacheB, closeB, err := leasing.NewKV(b.Client, "leasing/")
		require.NoError(t, err)
		defer closeB()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err = cacheA.Get(ctx, "key")
		require.NoError(t, err)
		if cancelGet {
			cancel()
		}

		a.disconnect()
		compactAway(t, b)
		compactAway(t, b)
		a.reconnect()
		requireReconnected(t, a)

		ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err = cacheB.Put(ctx, "key", "value")
		assert.NoError(t, err, "a write by another client")
		assert.Less(t, kv.futile.Load(), int64(100), "reads with a context that has ended")
	})
}

func TestLeasingCompactedWatch(t *testing.T) {
	t.Parallel()
	testLeasing(t, false)
}

// The documentation of the package leasing says: "If another leasing client
// writes to a leased key, then the owner relinquishes its exclusive access,
// permitting the writer to modify the key". The owner watches for such writes.
// When that watch is compacted, it reads the key again, but with the context of
// the Get that cached the key. Once that context has ended, the owner reads in
// an endless loop without a pause, which takes a whole CPU, and never gives up
// the key. Writers wait until the owner's process ends.
func TestLeasingCompactedWatchAfterGetContextEnds(t *testing.T) {
	skipUpstreamBug(t, notReported, "leasing spins and blocks other writers when its watch is compacted after the context of Get ended")
	t.Parallel()
	testLeasing(t, true)
}
