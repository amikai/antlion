package core

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

func TestEventHeapDeterminism(t *testing.T) {
	var h EventHeap[string]
	t0 := time.Unix(100, 0)

	seq1, pre1 := h.Push(t0.Add(10*time.Millisecond), "late")
	if !pre1 || seq1 != 1 {
		t.Fatalf("push1 = (%d, %v), want (1, true)", seq1, pre1)
	}
	seq2, pre2 := h.Push(t0.Add(10*time.Millisecond), "late-2")
	if pre2 || seq2 != 2 {
		t.Fatalf("push2 = (%d, %v), want (2, false)", seq2, pre2)
	}
	seq3, pre3 := h.Push(t0.Add(5*time.Millisecond), "early-1")
	if !pre3 || seq3 != 3 {
		t.Fatalf("push3 = (%d, %v), want (3, true)", seq3, pre3)
	}
	seq4, pre4 := h.Push(t0.Add(5*time.Millisecond), "early-2")
	if pre4 || seq4 != 4 {
		t.Fatalf("push4 = (%d, %v), want (4, false)", seq4, pre4)
	}
	_, pre5 := h.Push(t0.Add(20*time.Millisecond), "latest")
	if pre5 {
		t.Fatal("push5 unexpectedly preempted head")
	}

	if h.Len() != 5 {
		t.Fatalf("Len = %d, want 5", h.Len())
	}
	top, ok := h.Peek()
	if !ok || top.Item != "early-1" {
		t.Fatalf("Peek = (%+v, %v), want early-1", top, ok)
	}

	var drained []string
	h.DrainDue(t0.Add(10*time.Millisecond), func(ev Event[string]) {
		drained = append(drained, ev.Item)
	})
	want := []string{"early-1", "early-2", "late", "late-2"}
	if !slices.Equal(drained, want) {
		t.Fatalf("drained = %v, want %v", drained, want)
	}
	if h.Len() != 1 {
		t.Fatalf("Len after DrainDue = %d, want 1", h.Len())
	}

	last, ok := h.Pop()
	if !ok || last.Item != "latest" {
		t.Fatalf("Pop = (%+v, %v), want latest", last, ok)
	}
	if _, ok := h.Pop(); ok {
		t.Fatal("expected Pop on empty heap to return false")
	}
	if _, ok := h.Peek(); ok {
		t.Fatal("expected Peek on empty heap to return false")
	}

	h.Push(t0, "a")
	h.Clear()
	if h.Len() != 0 {
		t.Fatalf("Len after Clear = %d, want 0", h.Len())
	}
}

func TestSchedulerLazyPreemptAndPostUnlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu       lock.Mutex
			closed   bool
			closedCh = make(chan struct{})
			heap     EventHeap[string]
			events   []string
			postRan  int
		)

		sched := NewScheduler(
			&mu,
			&closed,
			closedCh,
			func() (time.Time, bool) {
				ev, ok := heap.Peek()
				if !ok {
					return time.Time{}, false
				}
				return ev.At, true
			},
			func(now time.Time) func() {
				var batch []string
				heap.DrainDue(now, func(ev Event[string]) {
					batch = append(batch, ev.Item)
				})
				if len(batch) == 0 {
					return nil
				}
				return func() {
					// Must run strictly after mu is unlocked: acquiring mu here
					// would deadlock if Scheduler still held it.
					mu.Lock()
					postRan += len(batch)
					events = append(events, batch...)
					mu.Unlock()
				}
			},
		)

		mu.Lock()
		sched.EnsureStartedLocked(false, false)
		if sched.started {
			t.Fatal("scheduler started with no pending events")
		}
		mu.Unlock()

		start := time.Now()
		mu.Lock()
		_, pre := heap.Push(start.Add(100*time.Millisecond), "late")
		sched.EnsureStartedLocked(true, pre)
		mu.Unlock()
		synctest.Wait()

		mu.Lock()
		_, pre = heap.Push(start.Add(20*time.Millisecond), "early")
		sched.EnsureStartedLocked(true, pre)
		mu.Unlock()

		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got := slices.Clone(events)
		mu.Unlock()
		if !slices.Equal(got, []string{"early"}) {
			t.Fatalf("at 20ms events = %v, want [early]", got)
		}

		time.Sleep(80 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(events)
		mu.Unlock()
		if !slices.Equal(got, []string{"early", "late"}) {
			t.Fatalf("at 100ms events = %v, want [early late]", got)
		}

		mu.Lock()
		_, pre = heap.Push(time.Now().Add(15*time.Millisecond), "after-idle")
		sched.EnsureStartedLocked(true, pre)
		mu.Unlock()
		time.Sleep(15 * time.Millisecond)
		synctest.Wait()

		mu.Lock()
		got = slices.Clone(events)
		gotPost := postRan
		closed = true
		close(closedCh)
		sched.CloseLocked()
		mu.Unlock()
		sched.Wait()

		if !slices.Equal(got, []string{"early", "late", "after-idle"}) {
			t.Fatalf("final events = %v, want [early late after-idle]", got)
		}
		if gotPost != 3 {
			t.Fatalf("postRan = %d, want 3", gotPost)
		}
	})
}

func TestSchedulerCloseWithoutStart(t *testing.T) {
	var (
		mu       lock.Mutex
		closed   bool
		closedCh = make(chan struct{})
	)
	sched := NewScheduler(&mu, &closed, closedCh, func() (time.Time, bool) { return time.Time{}, false }, nil)
	mu.Lock()
	closed = true
	close(closedCh)
	sched.CloseLocked()
	mu.Unlock()
	sched.Wait()
}
