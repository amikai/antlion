package streamctl

import (
	"net"
	"reflect"
	"runtime"
	"weak"

	"github.com/amikai/antlion/internal/lock"
)

type cleanupKey struct {
	addr uintptr
	gen  uint64
}

type weakEntry[V any] struct {
	gen   uint64
	match func(any) (matched, dead bool)
	val   V
}

type weakRegistry[V any] struct {
	mu      lock.Mutex
	nextGen uint64
	entries map[uintptr]weakEntry[V]
}

var gateReg weakRegistry[weak.Pointer[Gate]]

func lookupAddr(v any) (uintptr, bool) {
	if v == nil {
		return 0, false
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return 0, false
	}
	addr := rv.Pointer()
	if addr == 0 {
		return 0, false
	}
	return addr, true
}

func makeMatcher[T any](owner *T) func(any) (matched, dead bool) {
	wp := weak.Make(owner)
	return func(v any) (matched, dead bool) {
		live := wp.Value()
		if live == nil {
			return false, true
		}
		t, ok := v.(*T)
		return ok && t == live, false
	}
}

func registerWeak[T any, V any](r *weakRegistry[V], owner *T, val V) {
	if owner == nil {
		return
	}
	addr := reflect.ValueOf(owner).Pointer()
	if addr == 0 {
		return
	}
	entry := weakEntry[V]{
		match: makeMatcher(owner),
		val:   val,
	}
	r.mu.Lock()
	r.nextGen++
	gen := r.nextGen
	entry.gen = gen
	if r.entries == nil {
		r.entries = make(map[uintptr]weakEntry[V])
	}
	r.entries[addr] = entry
	r.mu.Unlock()

	runtime.AddCleanup(owner, func(key cleanupKey) {
		r.mu.Lock()
		if cur, ok := r.entries[key.addr]; ok && cur.gen == key.gen {
			delete(r.entries, key.addr)
		}
		r.mu.Unlock()
	}, cleanupKey{addr: addr, gen: gen})
}

func lookupWeak[V any, R any](r *weakRegistry[V], target any, resolve func(V) (R, bool)) (R, bool) {
	var zero R
	addr, ok := lookupAddr(target)
	if !ok {
		return zero, false
	}
	r.mu.Lock()
	entry, found := r.entries[addr]
	if !found {
		r.mu.Unlock()
		return zero, false
	}
	res, alive := resolve(entry.val)
	if !alive {
		delete(r.entries, addr)
		r.mu.Unlock()
		return zero, false
	}
	matched, dead := entry.match(target)
	if dead {
		delete(r.entries, addr)
		r.mu.Unlock()
		return zero, false
	}
	r.mu.Unlock()
	if !matched {
		return zero, false
	}
	return res, true
}

// Register associates owner with g using weak pointers and a generation-tagged
// cleanup so the registry never leaks owners or suffers ABA address reuse.
//
// Because the registry retains weak references to both owner and g, the caller
// must keep g strongly reachable (typically as a field on owner) for as long
// as Lookup should find it.
func Register[T any](owner *T, g *Gate) {
	if g == nil {
		return
	}
	registerWeak(&gateReg, owner, weak.Make(g))
}

// Lookup returns the Gate registered for c, if any. It safely handles nil
// interfaces, typed nil pointers, and non-pointer net.Conn implementations.
func Lookup(c net.Conn) (*Gate, bool) {
	return lookupWeak(&gateReg, c, func(wp weak.Pointer[Gate]) (*Gate, bool) {
		g := wp.Value()
		return g, g != nil
	})
}
