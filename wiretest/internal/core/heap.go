package core

import (
	"sync"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

// Event is a single timestamped item ordered deterministically by (At, Seq).
type Event[T any] struct {
	At   time.Time
	Seq  uint64
	Item T
}

// EventHeap is a caller-locked min-heap ordered by (At, Seq). Callers must
// serialize access under their own lock.
type EventHeap[T any] struct {
	items []Event[T]
	seq   uint64
}

func eventLess[T any](a, b Event[T]) bool {
	if !a.At.Equal(b.At) {
		return a.At.Before(b.At)
	}
	return a.Seq < b.Seq
}

// Push inserts item scheduled at at, returning its monotonically assigned
// sequence number and whether it preempted the previous head (true when the
// heap was empty or at is strictly before the previous head timestamp).
func (h *EventHeap[T]) Push(at time.Time, item T) (seq uint64, preempted bool) {
	hadHead := len(h.items) > 0
	var prevHead time.Time
	if hadHead {
		prevHead = h.items[0].At
	}
	h.seq++
	seq = h.seq
	h.items = append(h.items, Event[T]{At: at, Seq: seq, Item: item})
	h.siftUp(len(h.items) - 1)
	return seq, !hadHead || at.Before(prevHead)
}

// Peek returns the earliest event without removing it.
func (h *EventHeap[T]) Peek() (Event[T], bool) {
	if len(h.items) == 0 {
		var zero Event[T]
		return zero, false
	}
	return h.items[0], true
}

// Pop removes and returns the earliest event, zeroing the vacated slice slot
// for GC.
func (h *EventHeap[T]) Pop() (Event[T], bool) {
	n := len(h.items)
	if n == 0 {
		var zero Event[T]
		return zero, false
	}
	top := h.items[0]
	last := n - 1
	if last == 0 {
		var zero Event[T]
		h.items[0] = zero
		h.items = nil
		return top, true
	}
	h.items[0] = h.items[last]
	var zero Event[T]
	h.items[last] = zero
	h.items = h.items[:last]
	h.siftDown(0)
	return top, true
}

// Len reports the number of queued events.
func (h *EventHeap[T]) Len() int { return len(h.items) }

// Clear removes all queued events and releases element references for GC.
func (h *EventHeap[T]) Clear() {
	clear(h.items)
	h.items = nil
}

// DrainDue pops every event with At <= now in (At, Seq) order, invoking fn for
// each event if non-nil.
func (h *EventHeap[T]) DrainDue(now time.Time, fn func(Event[T])) {
	for len(h.items) > 0 && !h.items[0].At.After(now) {
		ev, _ := h.Pop()
		if fn != nil {
			fn(ev)
		}
	}
}

func (h *EventHeap[T]) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !eventLess(h.items[i], h.items[parent]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *EventHeap[T]) siftDown(i int) {
	n := len(h.items)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && eventLess(h.items[right], h.items[left]) {
			smallest = right
		}
		if !eventLess(h.items[smallest], h.items[i]) {
			break
		}
		h.items[i], h.items[smallest] = h.items[smallest], h.items[i]
		i = smallest
	}
}

// Scheduler drives lazy virtual-clock timers for an external lock owner
// (typically Net.mu). No background goroutine is spawned until the first
// pending event is registered via EnsureStartedLocked.
type Scheduler struct {
	mu          *lock.Mutex
	closed      *bool
	closedCh    <-chan struct{}
	nextAt      func() (time.Time, bool)
	onDueLocked func(now time.Time) (postUnlock func())

	started bool
	wake    chan struct{}
	wg      sync.WaitGroup
}

// NewScheduler constructs a lazy Scheduler synchronized by mu. closedCh must
// be closed when *closed transitions to true. onDueLocked runs with mu held
// and may return a postUnlock callback invoked strictly after mu is released.
func NewScheduler(
	mu *lock.Mutex,
	closed *bool,
	closedCh <-chan struct{},
	nextAt func() (time.Time, bool),
	onDueLocked func(now time.Time) (postUnlock func()),
) *Scheduler {
	return &Scheduler{
		mu:          mu,
		closed:      closed,
		closedCh:    closedCh,
		nextAt:      nextAt,
		onDueLocked: onDueLocked,
		wake:        make(chan struct{}),
	}
}

// EnsureStartedLocked lazily starts the scheduler goroutine when hasPending &&
// !started, or wakes it to recompute its timer when preempted is true.
// Callers must hold mu.
func (s *Scheduler) EnsureStartedLocked(hasPending, preempted bool) {
	if *s.closed || !hasPending {
		return
	}
	if !s.started {
		s.started = true
		s.wg.Add(1)
		go s.run()
		return
	}
	if preempted {
		NotifyChan(&s.wake)
	}
}

// CloseLocked wakes the scheduler goroutine so it exits promptly. Callers must
// hold mu, set *closed = true, close closedCh, and unlock mu before calling
// Wait.
func (s *Scheduler) CloseLocked() {
	if s.started {
		NotifyChan(&s.wake)
	}
}

// Wait blocks until the scheduler goroutine (if started) has exited. Callers
// must not hold mu.
func (s *Scheduler) Wait() {
	s.wg.Wait()
}

func (s *Scheduler) run() {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		if *s.closed {
			s.mu.Unlock()
			return
		}
		now := time.Now()
		var postUnlock func()
		if s.onDueLocked != nil {
			postUnlock = s.onDueLocked(now)
		}
		if *s.closed {
			s.mu.Unlock()
			if postUnlock != nil {
				postUnlock()
			}
			return
		}
		at, ok := s.nextAt()
		wake := s.wake
		s.mu.Unlock()

		if postUnlock != nil {
			postUnlock()
		}

		if !ok {
			select {
			case <-wake:
				continue
			case <-s.closedCh:
				return
			}
		}
		wait := time.Until(at)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-wake:
			timer.Stop()
		case <-s.closedCh:
			timer.Stop()
			return
		}
	}
}
