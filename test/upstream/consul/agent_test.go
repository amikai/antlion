package consul_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/consul/api"
)

// fault says how the agent treats one request.
type fault int

const (
	noFault       fault = iota
	refuse              // close the connection, the request has no effect
	loseReply           // act, then close the connection without a reply
	truncateReply       // act, then close the connection in the middle of the body
)

// session is a session with the time at which it expires, or zero.
type session struct {
	api.SessionEntry
	expires time.Time
}

// agent is a small Consul agent: sessions, the KV store with locks and
// blocking queries, user events and the log stream.
type agent struct {
	http.Server

	mu       sync.Mutex
	changed  chan struct{} // closed and replaced at every change
	cut      chan struct{} // closed and replaced by outage
	index    uint64
	sessions map[string]*session
	kv       map[string]*api.KVPair
	deleted  map[string]uint64 // index at which a key was deleted
	events   []*api.UserEvent
	monitors int // open log streams
	fault    func(*http.Request) fault
}

func newAgent(l net.Listener) *agent {
	a := &agent{
		changed:  make(chan struct{}),
		cut:      make(chan struct{}),
		index:    1,
		sessions: map[string]*session{},
		kv:       map[string]*api.KVPair{},
		deleted:  map[string]uint64{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/session/create", a.createSession)
	mux.HandleFunc("PUT /v1/session/renew/{id}", a.renewSession)
	mux.HandleFunc("PUT /v1/session/destroy/{id}", func(w http.ResponseWriter, r *http.Request) {
		a.destroySession(r.PathValue("id"))
		fmt.Fprint(w, "true")
	})
	mux.HandleFunc("GET /v1/kv/{key...}", a.getKV)
	mux.HandleFunc("PUT /v1/kv/{key...}", a.putKV)
	mux.HandleFunc("DELETE /v1/kv/{key...}", a.deleteKV)
	mux.HandleFunc("GET /v1/event/list", a.listEvents)
	mux.HandleFunc("GET /v1/agent/monitor", a.monitor)
	a.Handler = a.withFaults(mux)
	go a.Serve(l)
	return a
}

// setFault makes f choose the fault of each request from now on.
func (a *agent) setFault(f func(*http.Request) fault) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fault = f
}

// startOutage closes the connections of all waiting requests and refuses new
// ones until setFault is called again.
func (a *agent) startOutage() {
	a.setFault(func(*http.Request) fault { return refuse })
	a.mu.Lock()
	defer a.mu.Unlock()
	close(a.cut)
	a.cut = make(chan struct{})
}

// bufferedReply holds a reply back until its fault is applied.
type bufferedReply struct {
	http.ResponseWriter
	code int
	body []byte
}

func (b *bufferedReply) WriteHeader(code int) { b.code = code }

func (b *bufferedReply) Write(p []byte) (int, error) {
	b.body = append(b.body, p...)
	return len(p), nil
}

func (a *agent) withFaults(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		f := noFault
		if a.fault != nil {
			f = a.fault(r)
		}
		cut := a.cut
		a.mu.Unlock()
		if f == refuse {
			panic(http.ErrAbortHandler)
		}
		if strings.HasSuffix(r.URL.Path, "/monitor") {
			next.ServeHTTP(w, r)
			return
		}
		rep := &bufferedReply{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rep, r)
		select {
		case <-cut:
			panic(http.ErrAbortHandler)
		default:
		}
		if f == loseReply {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(rep.body)))
		w.WriteHeader(rep.code)
		if f == truncateReply {
			w.Write(rep.body[:len(rep.body)/2])
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		w.Write(rep.body)
	})
}

// change runs f with the next index and wakes the blocking queries.
func (a *agent) change(f func(index uint64)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.index++
	f(a.index)
	close(a.changed)
	a.changed = make(chan struct{})
}

// block answers a blocking query. query returns the current index and result.
func (a *agent) block(w http.ResponseWriter, r *http.Request, query func() (uint64, any)) {
	minIndex, _ := strconv.ParseUint(r.FormValue("index"), 10, 64)
	wait, err := time.ParseDuration(r.FormValue("wait"))
	if err != nil {
		wait = 5 * time.Minute
	}
	timeout := time.After(wait)
	a.mu.Lock()
	defer a.mu.Unlock()
	cut := a.cut
	index, result := query()
	for waiting := true; waiting && minIndex != 0 && index == minIndex; index, result = query() {
		changed := a.changed
		a.mu.Unlock()
		select {
		case <-changed:
		case <-timeout:
			waiting = false
		case <-cut:
			waiting = false
		case <-r.Context().Done():
			waiting = false
		}
		a.mu.Lock()
	}
	w.Header().Set("X-Consul-Index", strconv.FormatUint(index, 10))
	if result == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(result)
}

func (a *agent) createSession(w http.ResponseWriter, r *http.Request) {
	var req struct{ Name, TTL, Behavior string }
	json.NewDecoder(r.Body).Decode(&req)
	a.change(func(index uint64) {
		s := &session{SessionEntry: api.SessionEntry{
			CreateIndex: index, ID: fmt.Sprintf("session-%d", index), Name: req.Name, TTL: req.TTL, Behavior: req.Behavior,
		}}
		a.sessions[s.ID] = s
		a.renew(s)
		json.NewEncoder(w).Encode(map[string]string{"ID": s.ID})
	})
}

// renew starts the TTL of s again. Like Consul, it waits for twice the TTL.
func (a *agent) renew(s *session) {
	ttl, _ := time.ParseDuration(s.TTL)
	if ttl == 0 {
		return
	}
	s.expires = time.Now().Add(2 * ttl)
	time.AfterFunc(2*ttl, func() {
		a.mu.Lock()
		expired := !time.Now().Before(s.expires)
		a.mu.Unlock()
		if expired {
			a.destroySession(s.ID)
		}
	})
}

func (a *agent) renewSession(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.sessions[r.PathValue("id")]
	if s == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	a.renew(s)
	json.NewEncoder(w).Encode([]api.SessionEntry{s.SessionEntry})
}

func (a *agent) destroySession(id string) {
	a.change(func(index uint64) {
		s := a.sessions[id]
		delete(a.sessions, id)
		for key, pair := range a.kv {
			if s == nil || pair.Session != id {
				continue
			}
			if s.Behavior == api.SessionBehaviorDelete {
				delete(a.kv, key)
				a.deleted[key] = index
				continue
			}
			released := *pair
			released.Session, released.ModifyIndex = "", index
			a.kv[key] = &released
		}
	})
}

// sessionIDs returns the IDs of the live sessions with the given name.
func (a *agent) sessionIDs(name string) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var ids []string
	for id, s := range a.sessions {
		if s.Name == name {
			ids = append(ids, id)
		}
	}
	return ids
}

func (a *agent) getKV(w http.ResponseWriter, r *http.Request) {
	key, recurse := r.PathValue("key"), r.URL.Query().Has("recurse")
	match := func(k string) bool { return k == key || recurse && strings.HasPrefix(k, key) }
	a.block(w, r, func() (uint64, any) {
		index := uint64(1)
		var pairs []*api.KVPair
		for k, pair := range a.kv {
			if match(k) {
				pairs = append(pairs, pair)
				index = max(index, pair.ModifyIndex)
			}
		}
		for k, i := range a.deleted {
			if match(k) {
				index = max(index, i)
			}
		}
		if len(pairs) == 0 {
			return index, nil
		}
		slices.SortFunc(pairs, func(x, y *api.KVPair) int { return strings.Compare(x.Key, y.Key) })
		return index, pairs
	})
}

func (a *agent) putKV(w http.ResponseWriter, r *http.Request) {
	value, _ := io.ReadAll(r.Body)
	q := r.URL.Query()
	a.change(func(index uint64) {
		key := r.PathValue("key")
		old := a.kv[key]
		if old == nil {
			old = &api.KVPair{}
		}
		pair := &api.KVPair{Key: key, CreateIndex: old.CreateIndex, ModifyIndex: index, Value: value, Session: old.Session}
		pair.Flags, _ = strconv.ParseUint(q.Get("flags"), 10, 64)
		ok := true
		switch {
		case q.Has("acquire"):
			pair.Session = q.Get("acquire")
			if a.sessions[pair.Session] == nil {
				http.Error(w, "invalid session", http.StatusInternalServerError)
				return
			}
			ok = old.Session == "" || old.Session == pair.Session
		case q.Has("release"):
			ok = old.Session == q.Get("release")
			pair.Session = ""
		case q.Has("cas"):
			ok = q.Get("cas") == strconv.FormatUint(old.ModifyIndex, 10)
		}
		if ok {
			a.kv[key] = pair
		}
		fmt.Fprint(w, ok)
	})
}

func (a *agent) deleteKV(w http.ResponseWriter, r *http.Request) {
	a.change(func(index uint64) {
		delete(a.kv, r.PathValue("key"))
		a.deleted[r.PathValue("key")] = index
		fmt.Fprint(w, true)
	})
}

// fire adds a user event.
func (a *agent) fire(name, payload string) {
	a.change(func(index uint64) {
		// The index of an event is the exclusive or of the two halves of its ID.
		id := fmt.Sprintf("00000000-0000-0000-0000-%012x", index)
		a.events = append(a.events, &api.UserEvent{ID: id, Name: name, Payload: []byte(payload)})
	})
}

func (a *agent) listEvents(w http.ResponseWriter, r *http.Request) {
	a.block(w, r, func() (uint64, any) {
		if len(a.events) == 0 {
			return 1, []*api.UserEvent{}
		}
		return (&api.Event{}).IDToIndex(a.events[len(a.events)-1].ID), a.events
	})
}

// monitor sends a log line every second until the client goes away.
func (a *agent) monitor(w http.ResponseWriter, r *http.Request) {
	add := func(n int) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.monitors += n
	}
	add(1)
	defer add(-1)
	for {
		fmt.Fprintln(w, "a log line")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (a *agent) openMonitors() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.monitors
}
