package examples_test

import (
	"cmp"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

const (
	k8sServerAddr    = "10.0.1.1:80"
	k8sLeaseDuration = 15 * time.Second
	k8sRenewDeadline = 10 * time.Second
	k8sRetryPeriod   = 2 * time.Second
)

func TestK8sLeaderElection(t *testing.T) {
	const hostA = "10.0.0.1"

	t.Run("PartitionCutOff", func(t *testing.T) {
		k8sRun(t, func(t *testing.T, vnet *wiretest.Net, api *k8sAPIServer) {
			d := vnet.NewHost(hostA)
			a := k8sStartElector(t, d, false)
			<-a.started
			time.Sleep(time.Minute + k8sRetryPeriod/2)

			vnet.Isolate(d.Addr())
			led := (<-a.stopped).Sub(api.lastWrite("a"))
			vnet.HealAll()
			<-a.returned

			assert.Equal(t, k8sRetryPeriod+k8sRenewDeadline, led)
		})
	})

	t.Run("DelayedRenewReply", func(t *testing.T) {
		k8sRun(t, func(t *testing.T, vnet *wiretest.Net, api *k8sAPIServer) {
			const replyDelay = 2 * time.Second
			serverHost := &net.IPAddr{IP: net.ParseIP("10.0.1.1")}
			d := vnet.NewHost(hostA)
			a := k8sStartElector(t, d, false)
			<-a.started
			time.Sleep(time.Minute + k8sRetryPeriod/2)

			renewed := make(chan struct{})
			api.onNextWrite(func() {
				vnet.Hold(serverHost, d.Addr())
				close(renewed)
			})
			<-renewed
			time.Sleep(replyDelay)
			vnet.Release(serverHost, d.Addr())
			synctest.Wait()

			vnet.Isolate(d.Addr())
			led := (<-a.stopped).Sub(api.lastWrite("a"))
			vnet.HealAll()
			<-a.returned

			assert.Equal(t, replyDelay+k8sRetryPeriod+k8sRenewDeadline, led)
			assert.Less(t, led, k8sLeaseDuration)
		})
	})

	t.Run("ReleaseOnCancel", func(t *testing.T) {
		k8sRun(t, func(t *testing.T, vnet *wiretest.Net, api *k8sAPIServer) {
			a := k8sStartElector(t, vnet.NewHost(hostA), true)
			<-a.started
			time.Sleep(time.Minute)

			a.cancel()
			<-a.returned
			assert.Empty(t, api.holder("job"))
		})
	})
}

func k8sRun(t *testing.T, f func(t *testing.T, vnet *wiretest.Net, api *k8sAPIServer)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })
		api, stop := k8sStartServer(vnet.MustListen("tcp", k8sServerAddr))
		t.Cleanup(stop)
		f(t, vnet, api)
	})
}

type k8sElector struct {
	cancel   context.CancelFunc
	started  chan struct{}
	stopped  chan time.Time
	returned chan struct{}
}

func k8sStartElector(t *testing.T, d *wiretest.Host, releaseOnCancel bool) *k8sElector {
	t.Helper()
	transport := &http.Transport{DialContext: d.DialContext}
	t.Cleanup(transport.CloseIdleConnections)
	client, err := kubernetes.NewForConfig(&rest.Config{
		Host:          "http://" + k8sServerAddr,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		Transport:     transport,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(klog.NewContext(t.Context(), klog.Logger{}))
	e := &k8sElector{
		cancel:   cancel,
		started:  make(chan struct{}),
		stopped:  make(chan time.Time, 1),
		returned: make(chan struct{}),
	}
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Namespace: "default", Name: "job"},
			Client:     client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: "a"},
		},
		LeaseDuration:   k8sLeaseDuration,
		RenewDeadline:   k8sRenewDeadline,
		RetryPeriod:     k8sRetryPeriod,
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
	t.Cleanup(func() {
		cancel()
		<-e.returned
	})
	return e
}

type k8sAPIServer struct {
	mu     sync.Mutex
	rv     int
	leases map[string]*coordinationv1.Lease
	wrote  map[string]time.Time
	hook   func()
}

func k8sStartServer(ln net.Listener) (*k8sAPIServer, func()) {
	api := &k8sAPIServer{
		leases: make(map[string]*coordinationv1.Lease),
		wrote:  make(map[string]time.Time),
	}
	srv := &http.Server{Handler: api}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	return api, func() {
		_ = srv.Close()
		<-done
	}
}

func (s *k8sAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	lease, status := s.handle(r)
	w.Header().Set("Content-Type", "application/json")
	if status != nil {
		w.WriteHeader(int(status.ErrStatus.Code))
		_ = json.NewEncoder(w).Encode(status.ErrStatus)
		return
	}
	_ = json.NewEncoder(w).Encode(lease)
}

func (s *k8sAPIServer) handle(r *http.Request) (*coordinationv1.Lease, *apierrors.StatusError) {
	leaseResource := schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}
	_, name, _ := strings.Cut(r.URL.Path, "/leases")
	name = strings.TrimPrefix(name, "/")
	var sent coordinationv1.Lease
	if r.Method != http.MethodGet {
		if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
			return nil, apierrors.NewBadRequest(err.Error())
		}
	}
	name = cmp.Or(name, sent.Name)

	s.mu.Lock()
	defer s.mu.Unlock()
	stored := s.leases[name]
	switch r.Method {
	case http.MethodPost:
		if stored != nil {
			return nil, apierrors.NewAlreadyExists(leaseResource, name)
		}
	case http.MethodPut:
		if stored == nil {
			return nil, apierrors.NewNotFound(leaseResource, name)
		}
		if sent.ResourceVersion != stored.ResourceVersion {
			return nil, apierrors.NewConflict(leaseResource, name, nil)
		}
	default:
		if stored == nil {
			return nil, apierrors.NewNotFound(leaseResource, name)
		}
		return stored, nil
	}
	s.rv++
	sent.TypeMeta = metav1.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"}
	sent.ResourceVersion = strconv.Itoa(s.rv)
	s.leases[name] = &sent
	s.wrote[k8sHolderOf(&sent)] = time.Now()
	if s.hook != nil {
		s.hook()
		s.hook = nil
	}
	return &sent, nil
}

func k8sHolderOf(lease *coordinationv1.Lease) string {
	if lease == nil || lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

func (s *k8sAPIServer) holder(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return k8sHolderOf(s.leases[name])
}

func (s *k8sAPIServer) onNextWrite(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = f
}

func (s *k8sAPIServer) lastWrite(identity string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wrote[identity]
}
