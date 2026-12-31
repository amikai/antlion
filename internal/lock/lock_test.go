//go:build !antlion_deadlock

package lock_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

func TestLockDefaultDisabled(t *testing.T) {
	if lock.Enabled {
		t.Fatal("lock.Enabled = true in default build; want false")
	}

	var mu lock.Mutex
	n := 0
	mu.Lock()
	n++
	mu.Unlock()

	var rw lock.RWMutex
	rw.Lock()
	n++
	rw.Unlock()
	rw.RLock()
	got := n
	rw.RUnlock()
	if got != 2 {
		t.Fatalf("n = %d, want 2", got)
	}
}

func TestChanMutexLockUnlockAndContext(t *testing.T) {
	cm := lock.NewChanMutex()
	alias := cm

	cm.Lock()
	entered := make(chan struct{})
	done := make(chan struct{})
	shared := 0
	go func() {
		defer close(done)
		alias.Lock()
		close(entered)
		shared++
		alias.Unlock()
	}()

	select {
	case <-entered:
		t.Fatal("second Lock acquired while first holder still held ChanMutex")
	default:
	}

	shared = 10
	cm.Unlock()
	<-done
	if shared != 11 {
		t.Fatalf("shared = %d; want 11", shared)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := cm.LockContext(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("LockContext(canceled) on unlocked mutex = %v; want context.Canceled", err)
	}

	if err := cm.LockContext(t.Context()); err != nil {
		t.Fatalf("LockContext(active) after canceled attempt = %v; want nil", err)
	}

	waitCtx, waitCancel := context.WithCancel(t.Context())
	waitErr := make(chan error, 1)
	go func() {
		waitErr <- alias.LockContext(waitCtx)
	}()
	waitCancel()
	if err := <-waitErr; !errors.Is(err, context.Canceled) {
		cm.Unlock()
		t.Fatalf("contended LockContext(canceled) = %v; want context.Canceled", err)
	}

	contendedAcquired := make(chan error, 1)
	go func() {
		err := alias.LockContext(t.Context())
		if err == nil {
			alias.Unlock()
		}
		contendedAcquired <- err
	}()
	cm.Unlock()
	if err := <-contendedAcquired; err != nil {
		t.Fatalf("contended LockContext(active) after unlock = %v; want nil", err)
	}
}

func TestChanMutexSynctestDurableBlocking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cm := lock.NewChanMutex()
		cm.Lock()

		start := time.Now()
		done := make(chan time.Duration, 1)
		go func() {
			cm.Lock()
			done <- time.Since(start)
			cm.Unlock()
		}()

		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		cm.Unlock()

		if got := <-done; got != 50*time.Millisecond {
			t.Fatalf("waiter acquired after %v; want 50ms", got)
		}
	})
}
