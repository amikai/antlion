package streamctl

import (
	"errors"
	"net"
	"os"
	"reflect"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type stubConn struct {
	net.Conn
	gate *Gate
}

type valConn struct {
	net.Conn
	id int
}

type uncomparableErr struct {
	data []byte
}

func (e uncomparableErr) Error() string { return "uncomparable" }

func assertChanClosed(t *testing.T, ch <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-ch:
	default:
		t.Fatalf("%s was not closed", name)
	}
}

func assertChanOpen(t *testing.T, ch <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("%s was unexpectedly closed", name)
	default:
	}
}

func TestGateFailStallAndCancelCh(t *testing.T) {
	g := NewGate("conn-1", true)
	if g.Key() != "conn-1" {
		t.Fatalf("Key() = %v, want conn-1", g.Key())
	}

	errA := uncomparableErr{data: []byte("a")}
	cancel := g.CancelCh(true)
	snap := g.Inspect(Snapshot{})
	wake := snap.Read.Wake

	g.Fail(true, errA)
	assertChanClosed(t, cancel, "cancelCh after Fail(errA)")
	assertChanClosed(t, wake, "wake after Fail(errA)")

	cancel2 := g.CancelCh(true)
	assertChanOpen(t, cancel2, "replaced cancelCh after Fail")
	if cancel2 == cancel {
		t.Fatal("cancelCh was not replaced")
	}

	snap = g.Inspect(Snapshot{})
	if !snap.Read.Failing || snap.Read.Stalled || snap.Read.FailErr == nil {
		t.Fatalf("unexpected read snap after Fail: %+v", snap.Read)
	}
	if snap.Write.Failing || snap.Write.Stalled {
		t.Fatalf("write direction mutated by read Fail: %+v", snap.Write)
	}

	errB := uncomparableErr{data: []byte("b")}
	g.Fail(true, errB)
	assertChanClosed(t, cancel2, "cancelCh after Fail(errB)")

	cancel3 := g.CancelCh(true)
	g.Stall(true, true)
	assertChanClosed(t, cancel3, "cancelCh after Stall(true)")
	snap = g.Inspect(Snapshot{})
	if snap.Read.Failing || snap.Read.FailErr != nil || !snap.Read.Stalled {
		t.Fatalf("unexpected read snap after Stall(true): %+v", snap.Read)
	}

	cancel4 := g.CancelCh(true)
	g.Stall(true, true)
	assertChanOpen(t, cancel4, "cancelCh on no-op Stall(true)")

	g.Stall(true, false)
	assertChanClosed(t, cancel4, "cancelCh after Stall(false)")
	snap = g.Inspect(Snapshot{})
	if snap.Read.Stalled {
		t.Fatalf("read still stalled after Stall(false): %+v", snap.Read)
	}

	g.Fail(false, errors.New("boom"))
	cancelW := g.CancelCh(false)
	g.Stall(false, false)
	assertChanOpen(t, cancelW, "write cancelCh on no-op Stall(false)")
	snap = g.Inspect(Snapshot{})
	if !snap.Write.Failing {
		t.Fatalf("Stall(false) cleared Failing: %+v", snap.Write)
	}

	g.Fail(false, nil)
	assertChanClosed(t, cancelW, "write cancelCh after Fail(nil)")
	snap = g.Inspect(Snapshot{})
	if snap.Write.Failing || snap.Write.FailErr != nil || snap.Write.Stalled {
		t.Fatalf("write not cleared after Fail(nil): %+v", snap.Write)
	}

	g.Stall(false, true)
	cancelW2 := g.CancelCh(false)
	g.Fail(false, nil)
	assertChanClosed(t, cancelW2, "write cancelCh after Fail(nil) clearing Stall")
	snap = g.Inspect(Snapshot{})
	if snap.Write.Stalled {
		t.Fatalf("write still stalled after Fail(nil): %+v", snap.Write)
	}
}

func TestGateDropTokens(t *testing.T) {
	g := NewGate("drop", true)

	cancel := g.CancelCh(true)
	tok1, consumed1 := g.ArmDrop(true, 3)
	if tok1 == 0 || consumed1 == nil {
		t.Fatalf("ArmDrop returned (%d, %v)", tok1, consumed1)
	}
	assertChanClosed(t, cancel, "cancelCh after ArmDrop")
	if got := g.Inspect(Snapshot{}).Read.PendingDrop; got != 3 {
		t.Fatalf("PendingDrop = %d, want 3", got)
	}

	tok2, consumed2 := g.ArmDrop(true, 2)
	if tok2 == tok1 {
		t.Fatalf("expected distinct tokens, both %d", tok1)
	}
	cancel2 := g.CancelCh(true)
	g.ClearDropIfToken(true, tok1)
	assertChanOpen(t, cancel2, "cancelCh on stale ClearDropIfToken")
	if got := g.Inspect(Snapshot{}).Read.PendingDrop; got != 2 {
		t.Fatalf("PendingDrop after stale clear = %d, want 2", got)
	}

	act, gotConsumed := g.TakeDrop(true)
	assertChanOpen(t, cancel2, "cancelCh after TakeDrop")
	if act != 2 || gotConsumed != consumed2 {
		t.Fatalf("TakeDrop = (%d, %v), want (2, %v)", act, gotConsumed, consumed2)
	}
	if gotConsumed.Load() {
		t.Fatal("TakeDrop must not eagerly set consumed=true")
	}
	if got := g.Inspect(Snapshot{}).Read.PendingDrop; got != 0 {
		t.Fatalf("PendingDrop after TakeDrop = %d, want 0", got)
	}

	tok3, _ := g.ArmDrop(false, 1)
	cancelW := g.CancelCh(false)
	if g.TakeOutboundDrop(9) {
		t.Fatal("TakeOutboundDrop matched wrong action")
	}
	g.ClearDropIfToken(false, tok3)
	assertChanClosed(t, cancelW, "write cancelCh after ClearDropIfToken")
	if got := g.Inspect(Snapshot{}).Write.PendingDrop; got != 0 {
		t.Fatalf("write PendingDrop after clear = %d, want 0", got)
	}

	g.ArmDrop(false, 2)
	if g.TakeOutboundDrop(0) {
		t.Fatal("TakeOutboundDrop matched 0")
	}
	if !g.TakeOutboundDrop(2) {
		t.Fatal("TakeOutboundDrop failed to match 2")
	}
	if g.TakeOutboundDrop(2) {
		t.Fatal("TakeOutboundDrop matched twice")
	}

	g.ArmDrop(true, 1)
	cancel3 := g.CancelCh(true)
	tok0, c0 := g.ArmDrop(true, 0)
	if tok0 != 0 || c0 != nil {
		t.Fatalf("ArmDrop(0) = (%d, %v), want (0, nil)", tok0, c0)
	}
	assertChanClosed(t, cancel3, "cancelCh after ArmDrop(0)")
}

func TestGatePreTransferAndLifecycleHooksOutsideLock(t *testing.T) {
	g := NewGate("hooks", true)

	var closedCalls, discCalls atomic.Int32
	g.SetLifecycleHooks(
		func() {
			closedCalls.Add(1)
			_ = g.Inspect(Snapshot{})
			_ = g.CancelCh(true)
		},
		func() {
			discCalls.Add(1)
			_ = g.Inspect(Snapshot{})
			_ = g.CancelCh(false)
		},
	)

	var called bool
	g.SetPreTransferHook(func(isRead bool, buf []byte, snap DirSnapshot) (bool, int, error) {
		called = true
		return true, len(buf), nil
	})
	fn := g.PreTransferHook()
	handled, n, err := fn(true, []byte("hi"), g.Inspect(Snapshot{}).Read)
	if !called || !handled || n != 2 || err != nil {
		t.Fatalf("preTransfer = (called=%v, handled=%v, n=%d, err=%v)", called, handled, n, err)
	}

	cancelR := g.CancelCh(true)
	cancelW := g.CancelCh(false)
	if !g.MarkDisconnected() {
		t.Fatal("first MarkDisconnected returned false")
	}
	assertChanClosed(t, cancelR, "read cancelCh on MarkDisconnected")
	assertChanClosed(t, cancelW, "write cancelCh on MarkDisconnected")
	if g.MarkDisconnected() {
		t.Fatal("second MarkDisconnected returned true")
	}
	if discCalls.Load() != 1 {
		t.Fatalf("onDisconnected calls = %d, want 1", discCalls.Load())
	}

	cancelR2 := g.CancelCh(true)
	cancelW2 := g.CancelCh(false)
	g.MarkClosed()
	g.MarkClosed()
	assertChanClosed(t, cancelR2, "read cancelCh on MarkClosed")
	assertChanClosed(t, cancelW2, "write cancelCh on MarkClosed")
	if closedCalls.Load() != 1 {
		t.Fatalf("onClosed calls = %d, want 1", closedCalls.Load())
	}

	g2 := NewGate("hooks-2", true)
	var disc2 atomic.Int32
	g2.SetLifecycleHooks(nil, func() { disc2.Add(1) })
	g2.MarkClosed()
	if g2.MarkDisconnected() || disc2.Load() != 0 {
		t.Fatalf("MarkDisconnected after MarkClosed invoked hook (%d)", disc2.Load())
	}
}

func TestGateHalfCloseAndSyncFromBase(t *testing.T) {
	g := NewGate("sync", true)
	cancelR := g.CancelCh(true)
	cancelW := g.CancelCh(false)

	g.MarkReadClosed()
	assertChanClosed(t, cancelR, "read cancelCh after MarkReadClosed")
	assertChanOpen(t, cancelW, "write cancelCh after MarkReadClosed")

	if _, err := g.AcquireDir(true, nil); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("AcquireDir(read) = %v, want net.ErrClosed", err)
	}
	if _, err := g.AcquireDir(false, nil); err != nil {
		t.Fatalf("AcquireDir(write) = %v, want nil", err)
	}
	g.ReleaseDir(false)

	var closedCount, discCount atomic.Int32
	g.SetLifecycleHooks(
		func() {
			closedCount.Add(1)
			_ = g.Inspect(Snapshot{})
		},
		func() {
			discCount.Add(1)
			_ = g.Inspect(Snapshot{})
		},
	)
	baseClosedCh := make(chan struct{})
	base := Snapshot{
		Gate:     GateDisconnected,
		ClosedCh: baseClosedCh,
		Write: DirSnapshot{
			Closed:   true,
			Deadline: time.Now().Add(time.Minute),
		},
	}
	g.SyncFromBase(base)
	if discCount.Load() != 1 || closedCount.Load() != 0 {
		t.Fatalf("counts after disconnect sync = (%d, %d), want (1, 0)", closedCount.Load(), discCount.Load())
	}
	merged := g.Inspect(base)
	if merged.Gate != GateDisconnected || merged.ClosedCh != baseClosedCh || !merged.Write.Closed || merged.Write.Deadline.IsZero() {
		t.Fatalf("unexpected merged snapshot: %+v", merged)
	}
	if _, err := g.AcquireDir(false, func() Snapshot { return base }); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("AcquireDir after disconnect = %v, want ErrDisconnected", err)
	}

	g.SyncFromBase(Snapshot{Gate: GateClosed})
	if closedCount.Load() != 1 {
		t.Fatalf("closedCount after closed sync = %d, want 1", closedCount.Load())
	}
}

func TestGateAcquireDirSerializationAndWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGate("serial", true)

		var dl atomic.Value
		dl.Store(time.Time{})
		inspect := func() Snapshot {
			_ = g.CancelCh(true)
			return Snapshot{
				Read: DirSnapshot{Deadline: dl.Load().(time.Time)},
			}
		}

		snap, err := g.AcquireDir(true, inspect)
		if err != nil || snap.CancelCh == nil {
			t.Fatalf("AcquireDir = (%+v, %v), want live CancelCh and nil err", snap, err)
		}

		done := make(chan error, 1)
		go func() {
			_, err := g.AcquireDir(true, inspect)
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("second AcquireDir completed early: %v", err)
		default:
		}

		if _, err := g.AcquireDir(false, nil); err != nil {
			t.Fatalf("AcquireDir(write) = %v, want nil", err)
		}
		g.ReleaseDir(false)

		g.ReleaseDir(true)
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatalf("second AcquireDir err = %v, want nil", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, err := g.AcquireDir(true, inspect)
			errCh <- err
		}()
		synctest.Wait()
		dl.Store(time.Now())
		g.NotifyDeadline(true)
		synctest.Wait()
		if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("AcquireDir deadline wake err = %v, want os.ErrDeadlineExceeded", err)
		}

		dl.Store(time.Now().Add(50 * time.Millisecond))
		go func() {
			_, err := g.AcquireDir(true, inspect)
			errCh <- err
		}()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("AcquireDir timer err = %v, want os.ErrDeadlineExceeded", err)
		}

		dl.Store(time.Time{})
		g.Stall(true, true)
		go func() {
			_, err := g.AcquireDir(true, inspect)
			errCh <- err
		}()
		synctest.Wait()
		g.MarkClosed()
		synctest.Wait()
		if err := <-errCh; !errors.Is(err, net.ErrClosed) {
			t.Fatalf("AcquireDir close err = %v, want net.ErrClosed", err)
		}
	})
}

func TestGateAcquireDirConcurrentRace(t *testing.T) {
	g := NewGate("race", true)
	done := make(chan struct{})
	const workers = 4
	var active atomic.Int32

	for i := range workers {
		go func(id int) {
			defer func() { done <- struct{}{} }()
			for j := range 200 {
				if _, err := g.AcquireDir(true, func() Snapshot { return Snapshot{} }); err != nil {
					if errors.Is(err, net.ErrClosed) {
						return
					}
					t.Errorf("AcquireDir err = %v", err)
					return
				}
				if n := active.Add(1); n != 1 {
					t.Errorf("concurrent read holders = %d", n)
				}
				if j%7 == 0 {
					g.Fail(true, nil)
					g.Stall(true, id%2 == 0)
					g.NotifyDeadline(true)
				}
				active.Add(-1)
				g.ReleaseDir(true)
			}
		}(i)
	}
	for range workers {
		<-done
	}
}

func TestRegistryLookupAndGC(t *testing.T) {
	if g, ok := Lookup(nil); ok || g != nil {
		t.Fatalf("Lookup(nil) = (%v, %v)", g, ok)
	}
	var typedNil *stubConn
	if g, ok := Lookup(typedNil); ok || g != nil {
		t.Fatalf("Lookup(typedNil) = (%v, %v)", g, ok)
	}
	if g, ok := Lookup(valConn{id: 1}); ok || g != nil {
		t.Fatalf("Lookup(valConn) = (%v, %v)", g, ok)
	}

	c := &stubConn{}
	c.gate = NewGate(c, true)
	Register(c, c.gate)
	got, ok := Lookup(c)
	if !ok || got != c.gate {
		t.Fatalf("Lookup(c) = (%v, %v), want (%v, true)", got, ok, c.gate)
	}

	g2 := NewGate(c, true)
	c.gate = g2
	Register(c, g2)
	got, ok = Lookup(c)
	if !ok || got != g2 {
		t.Fatalf("Lookup(c) after re-register = (%v, %v), want (%v, true)", got, ok, g2)
	}

	collected := make(chan struct{}, 1)
	var addr uintptr
	func() {
		ephem := &stubConn{}
		ephem.gate = NewGate(ephem, true)
		addr = reflect.ValueOf(ephem).Pointer()
		Register(ephem, ephem.gate)
		runtime.AddCleanup(ephem, func(ch chan struct{}) {
			ch <- struct{}{}
		}, collected)
		if g, ok := Lookup(ephem); !ok || g != ephem.gate {
			t.Fatalf("Lookup(ephem) = (%v, %v)", g, ok)
		}
	}()
	for range 10 {
		runtime.GC()
		runtime.Gosched()
		select {
		case <-collected:
			goto doneGC
		default:
			time.Sleep(time.Millisecond)
		}
	}
	t.Fatal("ephemeral registered conn with gate key cycle was not garbage collected")
doneGC:
	for range 50 {
		gateReg.mu.Lock()
		_, stillPresent := gateReg.entries[addr]
		gateReg.mu.Unlock()
		if !stillPresent {
			return
		}
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
	gateReg.mu.Lock()
	_, stillPresent := gateReg.entries[addr]
	gateReg.mu.Unlock()
	if stillPresent {
		t.Fatal("registry entry for collected conn was not cleaned up")
	}
}

func TestGateAbortedPrecedenceAndNoBusySpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGate("aborted", true)

		// 1. Default abort error is syscall.ETIMEDOUT when AbortErr is nil.
		closedCh := make(chan struct{})
		close(closedCh)
		if _, err := g.AcquireDir(true, func() Snapshot {
			return Snapshot{Gate: GateAborted, ClosedCh: closedCh}
		}); err != syscall.ETIMEDOUT {
			t.Fatalf("AcquireDir(GateAborted, nil err) = %v, want ETIMEDOUT", err)
		}

		// 2. Custom AbortErr propagates through Inspect and AcquireDir.
		customErr := errors.New("keepalive dead")
		abortedSnap := Snapshot{Gate: GateAborted, AbortErr: customErr, ClosedCh: closedCh}
		inspected := g.Inspect(abortedSnap)
		if inspected.Gate != GateAborted || inspected.AbortErr != customErr {
			t.Fatalf("Inspect(GateAborted) = (%v, %v), want (GateAborted, %v)", inspected.Gate, inspected.AbortErr, customErr)
		}
		if _, err := g.AcquireDir(true, func() Snapshot { return abortedSnap }); err != customErr {
			t.Fatalf("AcquireDir(GateAborted, customErr) = %v, want %v", err, customErr)
		}

		// 3. Queued waiter wakes immediately when base transitions to GateAborted
		// and closes ClosedCh (no busy-spin on closed fcClosedCh).
		g2 := NewGate("aborted-wait", true)
		var isAborted atomic.Bool
		liveClosedCh := make(chan struct{})
		inspect := func() Snapshot {
			if isAborted.Load() {
				return Snapshot{Gate: GateAborted, AbortErr: customErr, ClosedCh: liveClosedCh}
			}
			return Snapshot{Gate: GateOpen, ClosedCh: liveClosedCh}
		}
		if _, err := g2.AcquireDir(true, inspect); err != nil {
			t.Fatalf("initial AcquireDir: %v", err)
		}
		waitErr := make(chan error, 1)
		go func() {
			_, err := g2.AcquireDir(true, inspect)
			waitErr <- err
		}()
		synctest.Wait()
		select {
		case err := <-waitErr:
			t.Fatalf("queued AcquireDir returned early: %v", err)
		default:
		}

		isAborted.Store(true)
		close(liveClosedCh)
		synctest.Wait()
		select {
		case err := <-waitErr:
			if err != customErr {
				t.Fatalf("queued AcquireDir after GateAborted = %v, want %v", err, customErr)
			}
		default:
			t.Fatal("queued AcquireDir did not exit after GateAborted")
		}
		g2.ReleaseDir(true)

		// 4. GateDisconnected and GateClosed supersede GateAborted.
		g2.MarkDisconnected()
		if _, err := g2.AcquireDir(true, inspect); !errors.Is(err, ErrDisconnected) {
			t.Fatalf("AcquireDir after MarkDisconnected = %v, want ErrDisconnected", err)
		}
		g2.MarkClosed()
		if _, err := g2.AcquireDir(true, inspect); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("AcquireDir after MarkClosed = %v, want net.ErrClosed", err)
		}
	})
}

func TestGateBaseWakePreserved(t *testing.T) {
	g := NewGate("base-wake", true)
	baseReadWake := make(chan struct{})
	baseWriteWake := make(chan struct{})
	base := Snapshot{
		Read:  DirSnapshot{Wake: baseReadWake},
		Write: DirSnapshot{Wake: baseWriteWake},
	}

	snap := g.Inspect(base)
	if snap.Read.BaseWake != baseReadWake {
		t.Fatal("Inspect did not preserve Read.BaseWake")
	}
	if snap.Write.BaseWake != baseWriteWake {
		t.Fatal("Inspect did not preserve Write.BaseWake")
	}
	if snap.Read.Wake == baseReadWake || snap.Read.Wake == nil {
		t.Fatal("Inspect did not keep Gate's own Read.Wake")
	}

	dirSnap, err := g.AcquireDir(true, func() Snapshot { return base })
	if err != nil {
		t.Fatalf("AcquireDir: %v", err)
	}
	defer g.ReleaseDir(true)
	if dirSnap.BaseWake != baseReadWake {
		t.Fatal("AcquireDir did not preserve Read.BaseWake")
	}
}

func TestGateDisconnectResetHook(t *testing.T) {
	g := NewGate("disc-reset", true)
	if err := g.DisconnectReset(); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("DisconnectReset without hook = %v, want ErrUnsupported", err)
	}

	sentinel := errors.New("reset-err")
	var called atomic.Int32
	g.SetDisconnectResetHook(func() error {
		called.Add(1)
		// Must run strictly outside Gate.mu.
		g.MarkDisconnected()
		_ = g.Inspect(Snapshot{})
		return sentinel
	})
	if err := g.DisconnectReset(); !errors.Is(err, sentinel) {
		t.Fatalf("DisconnectReset = %v, want %v", err, sentinel)
	}
	if called.Load() != 1 {
		t.Fatalf("hook calls = %d, want 1", called.Load())
	}
	if st := g.Inspect(Snapshot{}).Gate; st != GateDisconnected {
		t.Fatalf("Gate state after DisconnectReset = %v, want GateDisconnected", st)
	}
}

func TestGateClearDropOnReleaseAtomic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGate("drop-release", true)

		// 1. Queued caller waking from ReleaseDir never sees an unconsumed drop
		// registered with ClearDropOnRelease.
		if _, err := g.AcquireDir(true, nil); err != nil {
			t.Fatalf("AcquireDir #1: %v", err)
		}
		tok, _ := g.ArmDrop(true, 3)
		g.ClearDropOnRelease(true, tok)

		nextSnapCh := make(chan DirSnapshot, 1)
		go func() {
			snap, err := g.AcquireDir(true, nil)
			if err != nil {
				t.Errorf("AcquireDir #2: %v", err)
				return
			}
			nextSnapCh <- snap
			g.ReleaseDir(true)
		}()
		synctest.Wait()

		cancelBefore := g.CancelCh(true)
		g.ReleaseDir(true)
		assertChanClosed(t, cancelBefore, "cancelCh on ReleaseDir drop cleanup")
		synctest.Wait()

		nextSnap := <-nextSnapCh
		if nextSnap.PendingDrop != 0 {
			t.Fatalf("queued caller observed PendingDrop = %d, want 0", nextSnap.PendingDrop)
		}

		// 2. User-armed drop (without ClearDropOnRelease) survives ReleaseDir.
		if _, err := g.AcquireDir(true, nil); err != nil {
			t.Fatalf("AcquireDir #3: %v", err)
		}
		g.ArmDrop(true, 2)
		g.ReleaseDir(true)
		if got := g.Inspect(Snapshot{}).Read.PendingDrop; got != 2 {
			t.Fatalf("user-armed PendingDrop after ReleaseDir = %d, want 2", got)
		}
		g.TakeDrop(true)

		// 3. Stale ClearDropOnRelease token does not clobber a newer ArmDrop.
		if _, err := g.AcquireDir(false, nil); err != nil {
			t.Fatalf("AcquireDir(write): %v", err)
		}
		tok1, _ := g.ArmDrop(false, 1)
		g.ClearDropOnRelease(false, tok1)
		g.ArmDrop(false, 3)
		g.ReleaseDir(false)
		if got := g.Inspect(Snapshot{}).Write.PendingDrop; got != 3 {
			t.Fatalf("newer PendingDrop clobbered on ReleaseDir: got %d, want 3", got)
		}
	})
}
