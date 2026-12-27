package kubernetes_test

import (
	"cmp"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// apiServer is a kube-apiserver that only knows Leases, without watches. It
// checks resource versions as the real one does.
type apiServer struct {
	mu     sync.Mutex
	rv     int
	leases map[string]*coordinationv1.Lease
	wrote  map[string]time.Time // when each holder last wrote a Lease
	hook   func()
}

var leaseResource = schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}

// startServer serves the Kubernetes API on ln until stop is called.
func startServer(ln net.Listener) (api *apiServer, stop func()) {
	api = &apiServer{leases: make(map[string]*coordinationv1.Lease), wrote: make(map[string]time.Time)}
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

func (s *apiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	lease, status := s.handle(r)
	w.Header().Set("Content-Type", "application/json")
	if status != nil {
		w.WriteHeader(int(status.ErrStatus.Code))
		_ = json.NewEncoder(w).Encode(status.ErrStatus)
		return
	}
	_ = json.NewEncoder(w).Encode(lease)
}

func (s *apiServer) handle(r *http.Request) (*coordinationv1.Lease, *apierrors.StatusError) {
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
	s.wrote[holderOf(&sent)] = time.Now()
	if s.hook != nil {
		s.hook()
		s.hook = nil
	}
	return &sent, nil
}

// holderOf returns who holds lease, or "" when it was released.
func holderOf(lease *coordinationv1.Lease) string {
	if lease == nil || lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

// holder returns who holds the Lease called name.
func (s *apiServer) holder(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return holderOf(s.leases[name])
}

// onNextWrite calls f once, when the next write is done and before its reply is
// sent.
func (s *apiServer) onNextWrite(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = f
}

// lastWrite returns when identity last wrote a Lease.
func (s *apiServer) lastWrite(identity string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wrote[identity]
}
