//go:build antlion_deadlock

package lock_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

const helperEnv = "ANTLION_DEADLOCK_HELPER"

func TestDeadlockEnabled(t *testing.T) {
	if !lock.Enabled {
		t.Fatal("lock.Enabled = false in deadlock build; want true")
	}
}

func TestDeadlockDetectsABBAPotentialCycle(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperABBA", "abba", "POTENTIAL DEADLOCK: Inconsistent locking.")
}

func TestDeadlockHelperABBA(t *testing.T) {
	if os.Getenv(helperEnv) != "abba" {
		return
	}
	var a, b lock.Mutex
	a.Lock()
	b.Lock()
	b.Unlock()
	a.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.Lock()
		a.Lock()
		a.Unlock()
		b.Unlock()
	}()
	<-done
}

func TestDeadlockDetectsRecursiveLock(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperRecursive", "recursive", "POTENTIAL DEADLOCK: Recursive locking:")
}

func TestDeadlockHelperRecursive(t *testing.T) {
	if os.Getenv(helperEnv) != "recursive" {
		return
	}
	var a lock.Mutex
	a.Lock()
	defer a.Unlock()
	a.Lock()
}

func TestDeadlockDetectsChanMutexABBAPotentialCycle(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperChanMutexABBA", "chan_abba", "POTENTIAL DEADLOCK: Inconsistent locking.")
}

func TestDeadlockDetectsChanMutexLiveContendedABBA(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperChanMutexLiveContendedABBA", "chan_live_abba", "POTENTIAL DEADLOCK: Inconsistent locking.")
}

func TestDeadlockHelperChanMutexLiveContendedABBA(t *testing.T) {
	if os.Getenv(helperEnv) != "chan_live_abba" {
		return
	}
	cm := lock.NewChanMutex()
	var mu lock.Mutex

	g1Held := make(chan struct{})
	g2Held := make(chan struct{})

	go func() {
		cm.Lock()
		close(g1Held)
		<-g2Held
		mu.Lock()
		mu.Unlock()
		cm.Unlock()
	}()

	<-g1Held
	mu.Lock()
	close(g2Held)
	cm.Lock()
	cm.Unlock()
	mu.Unlock()
}

func TestDeadlockHelperChanMutexABBA(t *testing.T) {
	if os.Getenv(helperEnv) != "chan_abba" {
		return
	}
	cm := lock.NewChanMutex()
	var mu lock.Mutex

	cm.Lock()
	mu.Lock()
	mu.Unlock()
	cm.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		mu.Lock()
		if err := cm.LockContext(t.Context()); err == nil {
			cm.Unlock()
		}
		mu.Unlock()
	}()
	<-done
}

func TestDeadlockDetectsChanMutexRecursiveLock(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperChanMutexRecursiveLock", "chan_recursive", "POTENTIAL DEADLOCK: Recursive locking:")
}

func TestDeadlockHelperChanMutexRecursiveLock(t *testing.T) {
	if os.Getenv(helperEnv) != "chan_recursive" {
		return
	}
	cm := lock.NewChanMutex()
	cm.Lock()
	defer cm.Unlock()
	cm.Lock()
}

func TestDeadlockDetectsChanMutexRecursiveLockContext(t *testing.T) {
	runDeadlockHelper(t, "TestDeadlockHelperChanMutexRecursiveLockContext", "chan_recursive_ctx", "POTENTIAL DEADLOCK: Recursive locking:")
}

func TestDeadlockHelperChanMutexRecursiveLockContext(t *testing.T) {
	if os.Getenv(helperEnv) != "chan_recursive_ctx" {
		return
	}
	cm := lock.NewChanMutex()
	cm.Lock()
	defer cm.Unlock()
	_ = cm.LockContext(t.Context())
}

func runDeadlockHelper(t *testing.T, testName, mode, wantSubstr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+testName+"$")
	cmd.Env = append(os.Environ(), helperEnv+"="+mode)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("helper %s exited 0; want deadlock detection exit 2\n%s", testName, out)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("helper %s exit = %v; want exit status 2\n%s", testName, err, out)
	}
	if !strings.Contains(string(out), wantSubstr) {
		t.Fatalf("helper %s output missing %q:\n%s", testName, wantSubstr, out)
	}
}

func TestDeadlockSynctestCompatible(t *testing.T) {
	for i := range 3 {
		synctest.Test(t, func(t *testing.T) {
			var mu lock.Mutex
			var rw lock.RWMutex
			start := time.Now()
			done := make(chan struct{})

			go func() {
				defer close(done)
				time.Sleep(50 * time.Millisecond)
				mu.Lock()
				rw.RLock()
				rw.RUnlock()
				mu.Unlock()
			}()

			synctest.Wait()
			<-done
			if got := time.Since(start); got != 50*time.Millisecond {
				t.Fatalf("bubble %d elapsed = %v; want 50ms", i, got)
			}

			mu.Lock()
			rw.Lock()
			rw.Unlock()
			mu.Unlock()
		})
	}
}

func TestDeadlockChanMutexSynctestCompatible(t *testing.T) {
	for i := range 3 {
		synctest.Test(t, func(t *testing.T) {
			cm := lock.NewChanMutex()
			var mu lock.Mutex
			start := time.Now()

			cm.Lock()
			waiterDone := make(chan time.Duration, 1)
			go func() {
				cm.Lock()
				mu.Lock()
				elapsed := time.Since(start)
				mu.Unlock()
				cm.Unlock()
				waiterDone <- elapsed
			}()

			ctxErrCh := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				ctxErrCh <- cm.LockContext(ctx)
			}()

			synctest.Wait()
			time.Sleep(50 * time.Millisecond)
			if err := <-ctxErrCh; !errors.Is(err, context.DeadlineExceeded) {
				cm.Unlock()
				t.Fatalf("bubble %d LockContext err = %v; want DeadlineExceeded", i, err)
			}
			cm.Unlock()

			if got := <-waiterDone; got != 50*time.Millisecond {
				t.Fatalf("bubble %d waiter elapsed = %v; want 50ms", i, got)
			}
		})
	}
}
