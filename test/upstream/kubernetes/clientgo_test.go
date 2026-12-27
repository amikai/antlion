package kubernetes_test

import (
	"context"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

const serverAddr = "10.0.1.1:80"

// The values that the core Kubernetes components use.
const (
	leaseDuration = 15 * time.Second
	renewDeadline = 10 * time.Second
	retryPeriod   = 2 * time.Second
)

var (
	serverHost = &net.IPAddr{IP: net.ParseIP("10.0.1.1")}
	hostA      = &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
	hostB      = &net.IPAddr{IP: net.ParseIP("10.0.0.2")}
)

// notReported stands in for the link of a bug that has no upstream issue yet.
const notReported = "not reported yet"

// skipUpstreamBug takes the link of the upstream issue, or notReported.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in kubernetes/client-go v0.38.0, " + issue + ": " + symptom)
	}
}

// run calls f in a synctest bubble with an API server on a virtual network.
func run(t *testing.T, f func(t *testing.T, vnet *wiretest.Net, api *apiServer)) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		api, stop := startServer(vnet.MustListen("tcp", serverAddr))
		defer stop()
		f(t, vnet, api)
	})
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

func dialFrom(vnet *wiretest.Net, host net.Addr) dialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return vnet.DialFromContext(ctx, network, host.String()+":0", addr)
	}
}

func newClient(t *testing.T, dial dialFunc) *kubernetes.Clientset {
	client, err := kubernetes.NewForConfig(&rest.Config{
		Host:          "http://" + serverAddr,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		Dial:          dial,
	})
	require.NoError(t, err)
	return client
}

// elector is candidate "a" for the Lease "job", on hostA.
type elector struct {
	cancel   context.CancelFunc
	started  chan struct{}
	stopped  chan time.Time // when OnStoppedLeading was called
	returned chan struct{}
}

func startElector(t *testing.T, vnet *wiretest.Net, releaseOnCancel bool) *elector {
	ctx, cancel := context.WithCancel(quiet(t))
	e := &elector{
		cancel:   cancel,
		started:  make(chan struct{}),
		stopped:  make(chan time.Time, 1),
		returned: make(chan struct{}),
	}
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Namespace: "default", Name: "job"},
			Client:     newClient(t, dialFrom(vnet, hostA)).CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: "a"},
		},
		LeaseDuration:   leaseDuration,
		RenewDeadline:   renewDeadline,
		RetryPeriod:     retryPeriod,
		ReleaseOnCancel: releaseOnCancel,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(e.started) },
			OnStoppedLeading: func() { e.stopped <- time.Now() },
		},
	})
	require.NoError(t, err)
	go func() {
		defer close(e.returned)
		le.Run(ctx)
	}()
	return e
}

// leadForAMinute returns between two renewals, never at the same time as one.
func leadForAMinute() {
	time.Sleep(time.Minute + retryPeriod/2)
}

// quiet returns a context that makes client-go log nothing.
func quiet(t *testing.T) context.Context {
	return klog.NewContext(t.Context(), klog.Logger{})
}

// testPartition cuts off a leader and returns how long after its last renewal
// it is told to stop.
func testPartition(t *testing.T, releaseOnCancel bool) (led time.Duration) {
	run(t, func(t *testing.T, vnet *wiretest.Net, api *apiServer) {
		a := startElector(t, vnet, releaseOnCancel)
		<-a.started
		leadForAMinute()

		vnet.Isolate(hostA)
		led = (<-a.stopped).Sub(api.lastWrite("a"))
		vnet.HealAll()
		<-a.returned
	})
	return led
}

func TestLeaderStopsWhenCutOff(t *testing.T) {
	t.Parallel()
	assert.Equal(t, retryPeriod+renewDeadline, testPartition(t, false))
}

// The documentation of LeaderElectionConfig says: "RenewDeadline is the
// duration that the acting master will retry refreshing leadership before
// giving up." With ReleaseOnCancel, a leader that gave up first tries to
// release the Lease, for up to another RenewDeadline, and only then calls
// OnStoppedLeading and cancels the context of OnStartedLeading. By then the
// Lease has expired and another candidate may lead.
func TestLeaderStopsWhenCutOffWithReleaseOnCancel(t *testing.T) {
	t.Parallel()
	skipUpstreamBug(t, "https://github.com/kubernetes/kubernetes/issues/145409", "with ReleaseOnCancel a leader that is cut off is told to stop only after its lease has expired")
	assert.Less(t, testPartition(t, true), leaseDuration)
}

// testReply delays the reply to one renewal, then cuts off the leader. It
// returns how long after its last renewal the leader is told to stop.
func testReply(t *testing.T, delay time.Duration) (led time.Duration) {
	run(t, func(t *testing.T, vnet *wiretest.Net, api *apiServer) {
		a := startElector(t, vnet, false)
		<-a.started
		leadForAMinute()

		renewed := make(chan struct{})
		api.onNextWrite(func() {
			vnet.Hold(serverHost, hostA)
			close(renewed)
		})
		<-renewed
		time.Sleep(delay)
		vnet.Release(serverHost, hostA)
		synctest.Wait()

		vnet.Isolate(hostA)
		led = (<-a.stopped).Sub(api.lastWrite("a"))
		vnet.HealAll()
		<-a.returned
	})
	return led
}

func TestLeaderStopsAfterFastReply(t *testing.T) {
	t.Parallel()
	assert.Less(t, testReply(t, 0), leaseDuration)
}

// The other candidates count LeaseDuration from the renewal, but the leader
// counts from the moment that the reply arrives. So after a slow reply it goes
// on when its Lease has expired. The package documentation does not promise
// that there is only one leader. It does say that the ratio of LeaseDuration to
// RenewDeadline is the tolerance to clocks of different speed, and here all
// clocks are the same.
func TestLeaderStopsAfterSlowReply(t *testing.T) {
	t.Parallel()
	skipUpstreamBug(t, notReported, "a leader counts its lease from the reply and not from the request, so after a slow reply it leads longer than the lease")
	assert.LessOrEqual(t, testReply(t, 9*time.Second), leaseDuration)
}

// A process that was frozen for longer than LeaseDuration finds the Lease in
// the hands of another candidate when it goes on. The documentation of
// OnStoppedLeading says that it "is called when a LeaderElector client stops
// leading". LeaderElector sees the new holder in its first request, and
// IsLeader returns false from then on, but OnStoppedLeading is called only
// after another RenewDeadline.
func TestLeaderStopsWhenLeaseIsTaken(t *testing.T) {
	t.Parallel()
	skipUpstreamBug(t, notReported, "a leader that sees another holder in the lease goes on for RenewDeadline")
	run(t, func(t *testing.T, vnet *wiretest.Net, api *apiServer) {
		a := startElector(t, vnet, false)
		<-a.started
		leadForAMinute()

		// Nothing can freeze one goroutine, so b takes the Lease at once.
		leases := newClient(t, dialFrom(vnet, hostB)).CoordinationV1().Leases("default")
		lease, err := leases.Get(t.Context(), "job", metav1.GetOptions{})
		require.NoError(t, err)
		lease.Spec.HolderIdentity = new("b")
		_, err = leases.Update(t.Context(), lease, metav1.UpdateOptions{})
		require.NoError(t, err)

		assert.Less(t, (<-a.stopped).Sub(api.lastWrite("b")), 2*retryPeriod)
		<-a.returned
	})
}

func TestReleaseOnCancel(t *testing.T) {
	t.Parallel()
	run(t, func(t *testing.T, vnet *wiretest.Net, api *apiServer) {
		a := startElector(t, vnet, true)
		<-a.started
		a.cancel()
		<-a.returned
		assert.Empty(t, api.holder("job"))
	})
}

// The documentation of LeaderElectionConfig says: "ReleaseOnCancel should be
// set true if the lock should be released when the run context is cancelled."
// When the context ends while the request that acquires the Lease is on its
// way, Run returns without a release. The process is gone, but the other
// candidates have to wait for LeaseDuration.
func TestReleaseOnCancelWhileAcquiring(t *testing.T) {
	t.Parallel()
	skipUpstreamBug(t, notReported, "a cancel while the lease is being acquired leaves the lease held, although ReleaseOnCancel is set")
	run(t, func(t *testing.T, vnet *wiretest.Net, api *apiServer) {
		acquired := make(chan struct{})
		api.onNextWrite(func() {
			vnet.Hold(serverHost, hostA)
			close(acquired)
		})
		a := startElector(t, vnet, true)
		<-acquired
		a.cancel()
		time.Sleep(100 * time.Millisecond)
		vnet.Release(serverHost, hostA)
		<-a.returned
		assert.Empty(t, api.holder("job"))
	})
}

// The documentation of Reflector.RunWithContext says: "Run will exit when the
// context is canceled." While the server refuses connections, a reflector that
// starts with a watch-list, the default since v0.35, sleeps between its
// attempts without looking at the context, for up to a minute. Shutdown of the
// informer factory waits for it. Most Pods are killed after 30 seconds.
func TestInformerShutdownWhileServerIsDown(t *testing.T) {
	t.Parallel()
	skipUpstreamBug(t, notReported, "the shutdown of an informer takes up to a minute while the server refuses connections")
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1) // nobody listens
		defer vnet.Close()
		dials := make(chan struct{})
		dial := dialFrom(vnet, hostA)
		factory := informers.NewSharedInformerFactory(newClient(t, func(ctx context.Context, network, addr string) (net.Conn, error) {
			dials <- struct{}{}
			return dial(ctx, network, addr)
		}), 0)
		factory.Coordination().V1().Leases().Informer()
		ctx, cancel := context.WithCancel(quiet(t))
		factory.StartWithContext(ctx)

		for range 7 { // after the seventh dial the reflector sleeps for 30 seconds or more
			<-dials
		}
		synctest.Wait()
		cancel()
		start := time.Now()
		factory.Shutdown()
		assert.Less(t, time.Since(start), time.Second)
	})
}
