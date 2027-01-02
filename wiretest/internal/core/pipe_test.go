package core

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestPipeReadCancelPriorityOverReadyBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		defer srv.Close()
		defer cli.Close()

		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		if _, err := srv.CommitWrite([]byte("ready"), time.Now()); err != nil {
			t.Fatalf("CommitWrite: %v", err)
		}
		srv.ReleaseWriter()

		cancel := make(chan struct{})
		close(cancel)
		buf := make([]byte, 16)
		n, err := cli.Read(buf, cancel)
		if n != 0 || !errors.Is(err, ErrCanceled) {
			t.Fatalf("Read with closed cancel = (%d, %v), want (0, ErrCanceled)", n, err)
		}
		if got := cli.Stats().Ready; got != 5 {
			t.Fatalf("Ready bytes consumed on cancel: got %d, want 5", got)
		}

		n, err = cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "ready" {
			t.Fatalf("Read after cancel = (%q, %v), want (\"ready\", nil)", buf[:n], err)
		}
	})
}

func TestPipeTwoPhaseReservedWriteAcrossShrink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(100, nil)
		defer srv.Close()
		defer cli.Close()

		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		defer srv.ReleaseWriter()

		reserved, err := srv.WaitWritable(80, nil)
		if err != nil || reserved != 80 {
			t.Fatalf("WaitWritable = (%d, %v), want (80, nil)", reserved, err)
		}

		cli.SetReadBufferSize(10)

		payload := bytes.Repeat([]byte("x"), reserved)
		written, err := srv.CommitWrite(payload, time.Now())
		if err != nil || written != 80 {
			t.Fatalf("CommitWrite after shrink = (%d, %v), want (80, nil)", written, err)
		}

		waitDone := make(chan int, 1)
		go func() {
			r, err := srv.WaitWritable(10, nil)
			if err == nil {
				srv.ReleaseWriteReservation()
			}
			waitDone <- r
		}()
		synctest.Wait()
		select {
		case r := <-waitDone:
			t.Fatalf("WaitWritable did not block after shrink; got %d", r)
		default:
		}

		tmp := make([]byte, 80)
		if _, err := cli.Read(tmp, nil); err != nil {
			t.Fatalf("Read: %v", err)
		}
		synctest.Wait()
		select {
		case r := <-waitDone:
			if r != 10 {
				t.Fatalf("unblocked WaitWritable = %d, want 10", r)
			}
		default:
			t.Fatal("WaitWritable remained blocked after drain")
		}
	})
}

func TestPipeBlockRebaseNoTeleport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		defer srv.Close()
		defer cli.Close()

		start := time.Now()
		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		if _, err := srv.CommitWrite([]byte("A"), start.Add(100*time.Millisecond)); err != nil {
			t.Fatalf("CommitWrite A: %v", err)
		}
		srv.ReleaseWriter()

		time.Sleep(20 * time.Millisecond)
		if !srv.SetWriteBlocked(true, true) {
			t.Fatal("SetWriteBlocked(true, true) = false, want true with inflight chunk")
		}

		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter B: %v", err)
		}
		if _, err := srv.CommitWrite([]byte("B"), time.Now().Add(50*time.Millisecond)); err != nil {
			t.Fatalf("CommitWrite B: %v", err)
		}
		srv.ReleaseWriter()

		time.Sleep(10 * time.Second)
		healAt := time.Now()
		srv.SetWriteBlocked(false, false)

		buf := make([]byte, 1)
		n, err := cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "A" {
			t.Fatalf("Read A = (%q, %v), want (\"A\", nil)", buf[:n], err)
		}
		if got := time.Since(healAt); got != 80*time.Millisecond {
			t.Fatalf("A arrived at heal+%v, want heal+80ms", got)
		}

		n, err = cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "B" {
			t.Fatalf("Read B = (%q, %v), want (\"B\", nil)", buf[:n], err)
		}
		if got := time.Since(healAt); got != 80*time.Millisecond {
			t.Fatalf("B arrived at heal+%v, want heal+80ms", got)
		}
	})
}

func TestPipeCloseWriteAtDelayedFIN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bothClosed atomic.Bool
		srv, cli := NewPipePair(DefaultPipeBufSize, func() {
			bothClosed.Store(true)
		})

		start := time.Now()
		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		if _, err := srv.CommitWrite([]byte("hi"), start.Add(30*time.Millisecond)); err != nil {
			t.Fatalf("CommitWrite: %v", err)
		}
		srv.ReleaseWriter()

		if err := srv.CloseWriteAt(start.Add(80 * time.Millisecond)); err != nil {
			t.Fatalf("CloseWriteAt: %v", err)
		}

		buf := make([]byte, 8)
		n, err := cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "hi" {
			t.Fatalf("Read data = (%q, %v), want (\"hi\", nil)", buf[:n], err)
		}
		if got := time.Since(start); got != 30*time.Millisecond {
			t.Fatalf("data arrived at %v, want 30ms", got)
		}

		n, err = cli.Read(buf, nil)
		if n != 0 || err != io.EOF {
			t.Fatalf("Read FIN = (%d, %v), want (0, io.EOF)", n, err)
		}
		if got := time.Since(start); got != 80*time.Millisecond {
			t.Fatalf("FIN arrived at %v, want 80ms", got)
		}

		_ = srv.Close()
		_ = cli.Close()
		if !bothClosed.Load() {
			t.Fatal("onBothClosed did not fire")
		}
	})
}

func TestPipeAbortPeerImmediateAndAfterInflightRebase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		customErr := errors.New("custom rst")
		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		_, _ = srv.CommitWrite([]byte("drop"), time.Now())
		srv.ReleaseWriter()
		_ = srv.AbortPeer(customErr, false)

		buf := make([]byte, 8)
		if n, err := cli.Read(buf, nil); n != 0 || err != customErr {
			t.Fatalf("cli.Read after immediate AbortPeer = (%d, %v), want (0, %v)", n, err, customErr)
		}
		if err := cli.AcquireWriter(nil); err != customErr {
			t.Fatalf("cli.AcquireWriter after immediate AbortPeer = %v, want %v", err, customErr)
		}
		if n, err := srv.Read(buf, nil); n != 0 || err != net.ErrClosed {
			t.Fatalf("srv.Read after AbortPeer = (%d, %v), want (0, net.ErrClosed)", n, err)
		}

		srv2, cli2 := NewPipePair(DefaultPipeBufSize, nil)
		start := time.Now()
		_ = srv2.AcquireWriter(nil)
		_, _ = srv2.CommitWrite([]byte("keep"), start.Add(50*time.Millisecond))
		srv2.ReleaseWriter()
		_ = srv2.AbortPeer(syscall.ECONNRESET, true)

		time.Sleep(10 * time.Millisecond)
		srv2.SetWriteBlocked(true, true)
		cli2.SetWriteBlocked(true, true)
		time.Sleep(10 * time.Second)
		healAt := time.Now()
		srv2.SetWriteBlocked(false, false)
		cli2.SetWriteBlocked(false, false)

		n, err := cli2.Read(buf, nil)
		if err != nil || string(buf[:n]) != "keep" {
			t.Fatalf("cli2.Read = (%q, %v), want (\"keep\", nil)", buf[:n], err)
		}
		if got := time.Since(healAt); got != 40*time.Millisecond {
			t.Fatalf("rebased data arrived at heal+%v, want heal+40ms", got)
		}
		if n, err := cli2.Read(buf, nil); n != 0 || err != syscall.ECONNRESET {
			t.Fatalf("cli2.Read reset = (%d, %v), want (0, ECONNRESET)", n, err)
		}
		if err := cli2.AcquireWriter(nil); err != syscall.ECONNRESET {
			t.Fatalf("cli2.AcquireWriter = %v, want ECONNRESET", err)
		}
	})
}

func TestPipeAbortLocalIsolatesPeerAndCloseSupersedes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bothClosed atomic.Bool
		srv, cli := NewPipePair(DefaultPipeBufSize, func() {
			bothClosed.Store(true)
		})

		now := time.Now()
		_ = srv.AcquireWriter(nil)
		_, _ = srv.CommitWrite([]byte("delivered"), now)
		_, _ = srv.CommitWrite([]byte("inflight"), now.Add(50*time.Millisecond))
		srv.ReleaseWriter()

		if err := srv.AbortLocal(syscall.ETIMEDOUT); err != nil {
			t.Fatalf("AbortLocal: %v", err)
		}
		if bothClosed.Load() {
			t.Fatal("AbortLocal must not fire onBothClosed")
		}
		snap := srv.Snapshot()
		if snap.State != LifeAborted || snap.AbortErr != syscall.ETIMEDOUT {
			t.Fatalf("Snapshot() after AbortLocal = (State=%v, AbortErr=%v), want (LifeAborted, ETIMEDOUT)", snap.State, snap.AbortErr)
		}

		buf := make([]byte, 32)
		if _, err := srv.Read(buf, nil); err != syscall.ETIMEDOUT {
			t.Fatalf("srv.Read = %v, want ETIMEDOUT", err)
		}
		if err := srv.AcquireWriter(nil); err != syscall.ETIMEDOUT {
			t.Fatalf("srv.AcquireWriter = %v, want ETIMEDOUT", err)
		}
		if err := srv.SetReadDeadline(time.Now().Add(time.Second)); err != net.ErrClosed {
			t.Fatalf("SetReadDeadline after AbortLocal = %v, want net.ErrClosed", err)
		}
		if err := srv.SetWriteDeadline(time.Now().Add(time.Second)); err != net.ErrClosed {
			t.Fatalf("SetWriteDeadline after AbortLocal = %v, want net.ErrClosed", err)
		}
		if err := srv.SetDeadline(time.Now().Add(time.Second)); err != net.ErrClosed {
			t.Fatalf("SetDeadline after AbortLocal = %v, want net.ErrClosed", err)
		}

		n, err := cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "delivered" {
			t.Fatalf("cli.Read = (%q, %v), want (\"delivered\", nil)", buf[:n], err)
		}
		_ = cli.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		if n, err := cli.Read(buf, nil); n != 0 || err != os.ErrDeadlineExceeded {
			t.Fatalf("cli.Read after delivered = (%d, %v), want (0, ErrDeadlineExceeded)", n, err)
		}

		if err := srv.Close(); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		if snap := srv.Snapshot(); snap.State != LifeClosed || snap.AbortErr != nil {
			t.Fatalf("Snapshot() after Close = (State=%v, AbortErr=%v), want (LifeClosed, nil)", snap.State, snap.AbortErr)
		}
		if _, err := srv.Read(buf, nil); err != net.ErrClosed {
			t.Fatalf("srv.Read after Close = %v, want net.ErrClosed", err)
		}
		if err := srv.AcquireWriter(nil); err != net.ErrClosed {
			t.Fatalf("srv.AcquireWriter after Close = %v, want net.ErrClosed", err)
		}

		_ = cli.SetReadDeadline(time.Time{})
		if n, err := cli.Read(buf, nil); n != 0 || err != io.EOF {
			t.Fatalf("cli.Read after srv.Close = (%d, %v), want (0, io.EOF)", n, err)
		}
		_ = cli.Close()
		if !bothClosed.Load() {
			t.Fatal("onBothClosed did not fire after both Close calls")
		}
	})
}

func TestPipeWriteErrNonBlockingWhileWriteBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		defer srv.Close()
		defer cli.Close()

		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		defer srv.ReleaseWriter()

		if err := srv.WriteErr(); err != nil {
			t.Fatalf("initial WriteErr = %v, want nil", err)
		}

		_ = cli.AbortPeer(syscall.ECONNRESET, false)
		if err := srv.WriteErr(); err != syscall.ECONNRESET {
			t.Fatalf("WriteErr after peer reset = %v, want ECONNRESET", err)
		}

		if err := srv.AbortLocal(syscall.ETIMEDOUT); err != nil {
			t.Fatalf("AbortLocal: %v", err)
		}
		if err := srv.WriteErr(); err != syscall.ETIMEDOUT {
			t.Fatalf("WriteErr after AbortLocal = %v, want ETIMEDOUT", err)
		}

		if err := srv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := srv.WriteErr(); err != net.ErrClosed {
			t.Fatalf("WriteErr after Close = %v, want net.ErrClosed", err)
		}

		srv2, cli2 := NewPipePair(DefaultPipeBufSize, nil)
		defer srv2.Close()
		defer cli2.Close()
		if err := srv2.AcquireWriter(nil); err != nil {
			t.Fatalf("srv2.AcquireWriter: %v", err)
		}
		defer srv2.ReleaseWriter()
		_ = cli2.CloseRead()
		if err := srv2.WriteErr(); err != syscall.EPIPE {
			t.Fatalf("WriteErr after peer CloseRead = %v, want EPIPE", err)
		}
	})
}

func TestPipeSnapshotAndDeadBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(10, nil)
		snap := srv.Snapshot()
		if snap.State != LifeOpen || snap.Read.Closed || snap.Write.Closed {
			t.Fatalf("unexpected initial snapshot: %+v", snap)
		}

		if srv.SetWriteBlocked(true, true) {
			t.Fatal("SetWriteBlocked(true, true) = true with empty inflight, want false")
		}
		_ = cli.CloseRead()
		_ = srv.AcquireWriter(nil)
		_, _ = srv.WaitWritable(10, nil)
		if n, err := srv.CommitWrite(bytes.Repeat([]byte("d"), 10), time.Now()); err != nil || n != 10 {
			t.Fatalf("CommitWrite into deadBytes = (%d, %v)", n, err)
		}
		srv.ReleaseWriter()

		srv.SetWriteBlocked(false, false)
		if _, err := srv.WaitWritable(1, nil); err != syscall.EPIPE {
			t.Fatalf("WaitWritable after heal+CloseRead = %v, want EPIPE", err)
		}
		_ = srv.Close()
		_ = cli.Close()
		if st := srv.Snapshot().State; st != LifeClosed {
			t.Fatalf("Snapshot().State = %v, want LifeClosed", st)
		}
	})
}

func TestPipeAbortLocalCloseWriteFinQueuedNoPhantomEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bothClosed atomic.Int32
		srv, cli := NewPipePair(DefaultPipeBufSize, func() {
			bothClosed.Add(1)
		})

		srv.SetWriteBlocked(true, true)
		cli.SetWriteBlocked(true, true)

		if err := srv.CloseWriteAt(time.Now().Add(50 * time.Millisecond)); err != nil {
			t.Fatalf("CloseWriteAt: %v", err)
		}
		if !srv.Snapshot().Write.Closed {
			t.Fatal("Snapshot().Write.Closed = false after CloseWriteAt, want true")
		}
		if err := srv.AcquireWriter(nil); err != net.ErrClosed {
			t.Fatalf("AcquireWriter after deferred CloseWriteAt = %v, want net.ErrClosed", err)
		}

		if err := srv.AbortLocal(syscall.ETIMEDOUT); err != nil {
			t.Fatalf("AbortLocal: %v", err)
		}
		if bothClosed.Load() != 0 {
			t.Fatalf("onBothClosed fired %d times after AbortLocal, want 0", bothClosed.Load())
		}
		if snap := srv.Snapshot(); snap.State != LifeAborted || snap.AbortErr != syscall.ETIMEDOUT {
			t.Fatalf("Snapshot() = (%v, %v), want (LifeAborted, ETIMEDOUT)", snap.State, snap.AbortErr)
		}

		// Heal partition: peer must NOT observe a phantom io.EOF from the
		// discarded chunkFin.
		srv.SetWriteBlocked(false, false)
		cli.SetWriteBlocked(false, false)

		_ = cli.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		buf := make([]byte, 8)
		if n, err := cli.Read(buf, nil); n != 0 || err != os.ErrDeadlineExceeded {
			t.Fatalf("cli.Read after AbortLocal+heal = (%d, %v), want (0, ErrDeadlineExceeded)", n, err)
		}

		// Explicit Close on both sides should fire onBothClosed exactly once.
		_ = srv.Close()
		_ = cli.Close()
		if got := bothClosed.Load(); got != 1 {
			t.Fatalf("onBothClosed count = %d, want 1", got)
		}
	})
}

func TestPipeAbortLocalAfterCloseDisconnectAndHalfClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 1. After AbortPeer(..., true): AbortLocal must NOT wipe queued chunkReset.
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		start := time.Now()
		_ = srv.AcquireWriter(nil)
		_, _ = srv.CommitWrite([]byte("tail"), start.Add(40*time.Millisecond))
		srv.ReleaseWriter()
		_ = srv.AbortPeer(syscall.ECONNRESET, true)
		_ = srv.AbortLocal(syscall.ETIMEDOUT)

		if snap := srv.Snapshot(); snap.State != LifeClosed {
			t.Fatalf("Snapshot().State after AbortPeer+AbortLocal = %v, want LifeClosed", snap.State)
		}
		buf := make([]byte, 16)
		n, err := cli.Read(buf, nil)
		if err != nil || string(buf[:n]) != "tail" {
			t.Fatalf("cli.Read = (%q, %v), want (\"tail\", nil)", buf[:n], err)
		}
		if n, err := cli.Read(buf, nil); n != 0 || err != syscall.ECONNRESET {
			t.Fatalf("cli.Read reset = (%d, %v), want (0, ECONNRESET)", n, err)
		}

		// 2. After Disconnect(..., true): AbortLocal must NOT wipe queued chunkReset or overwrite state.
		srv2, cli2 := NewPipePair(DefaultPipeBufSize, nil)
		discErr := errors.New("disconnected")
		_ = srv2.AcquireWriter(nil)
		_, _ = srv2.CommitWrite([]byte("msg"), time.Now().Add(30*time.Millisecond))
		srv2.ReleaseWriter()
		_ = srv2.Disconnect(discErr, syscall.ECONNRESET, true, true)
		_ = srv2.AbortLocal(syscall.ETIMEDOUT)

		if snap := srv2.Snapshot(); snap.State != LifeDisconnected || snap.AbortErr != nil {
			t.Fatalf("Snapshot() after Disconnect+AbortLocal = (%v, %v), want (LifeDisconnected, nil)", snap.State, snap.AbortErr)
		}
		if srv2.r.readLocalAbortErr != discErr || srv2.w.writeLocalAbortErr != discErr {
			t.Fatalf("AbortLocal overwrote Disconnect localErr: r=%v w=%v, want %v", srv2.r.readLocalAbortErr, srv2.w.writeLocalAbortErr, discErr)
		}
		n, err = cli2.Read(buf, nil)
		if err != nil || string(buf[:n]) != "msg" {
			t.Fatalf("cli2.Read = (%q, %v), want (\"msg\", nil)", buf[:n], err)
		}
		if n, err := cli2.Read(buf, nil); n != 0 || err != syscall.ECONNRESET {
			t.Fatalf("cli2.Read reset = (%d, %v), want (0, ECONNRESET)", n, err)
		}

		// 3. After immediate half-close CloseWrite: State is still LifeOpen, so AbortLocal aborts open read half.
		srv3, cli3 := NewPipePair(DefaultPipeBufSize, nil)
		defer srv3.Close()
		defer cli3.Close()
		_ = srv3.CloseWriteAt(time.Time{})
		if st := srv3.Snapshot().State; st != LifeOpen {
			t.Fatalf("Snapshot().State after CloseWrite = %v, want LifeOpen", st)
		}
		_ = srv3.AbortLocal(syscall.ETIMEDOUT)
		if snap := srv3.Snapshot(); snap.State != LifeAborted || snap.AbortErr != syscall.ETIMEDOUT {
			t.Fatalf("Snapshot() after CloseWrite+AbortLocal = (%v, %v), want (LifeAborted, ETIMEDOUT)", snap.State, snap.AbortErr)
		}
		if _, err := srv3.Read(buf, nil); err != syscall.ETIMEDOUT {
			t.Fatalf("srv3.Read = %v, want ETIMEDOUT", err)
		}
		if err := srv3.AcquireWriter(nil); err != net.ErrClosed {
			t.Fatalf("srv3.AcquireWriter = %v, want net.ErrClosed", err)
		}

		// 4. Disconnect supersedes LifeAborted.
		discErr2 := errors.New("disc-supersede")
		_ = srv3.Disconnect(discErr2, nil, false, false)
		if snap := srv3.Snapshot(); snap.State != LifeDisconnected || snap.AbortErr != nil {
			t.Fatalf("Snapshot() after Disconnect = (%v, %v), want (LifeDisconnected, nil)", snap.State, snap.AbortErr)
		}
		if srv3.r.readLocalAbortErr != discErr2 {
			t.Fatalf("Disconnect did not overwrite localAbortErr: got %v, want %v", srv3.r.readLocalAbortErr, discErr2)
		}
	})
}

func TestPipePeerResetPendingCloseReadThenHeal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		defer srv.Close()
		defer cli.Close()

		// Queue delayed outbound data + deferred reset on srv while unblocked.
		_ = srv.AcquireWriter(nil)
		_, _ = srv.CommitWrite([]byte("pending"), time.Now().Add(50*time.Millisecond))
		srv.ReleaseWriter()
		_ = srv.AbortPeer(syscall.ECONNRESET, true)

		// Partition engages: moves peerResetAt -> peerResetPending on cli's write half.
		srv.SetWriteBlocked(true, true)
		cli.SetWriteBlocked(true, true)

		// Peer closes its read side while partitioned, discarding srv's inflight chunkReset.
		_ = cli.CloseRead()

		// Start a blocked writer on cli waiting on a full buffer so we also verify wakeups.
		srv.SetReadBufferSize(4)
		_ = cli.AcquireWriter(nil)
		_, _ = cli.CommitWrite([]byte("1234"), time.Now())
		writeErrCh := make(chan error, 1)
		go func() {
			_, err := cli.WaitWritable(4, nil)
			writeErrCh <- err
		}()
		synctest.Wait()
		select {
		case err := <-writeErrCh:
			t.Fatalf("WaitWritable returned while partitioned: %v", err)
		default:
		}

		// Heal partition: peerResetPending must resolve to readReset=true even
		// though inflight was cleared by CloseRead, waking cli's writer with ECONNRESET.
		srv.SetWriteBlocked(false, false)
		cli.SetWriteBlocked(false, false)
		synctest.Wait()

		select {
		case err := <-writeErrCh:
			if err != syscall.ECONNRESET {
				t.Fatalf("WaitWritable after CloseRead+heal = %v, want ECONNRESET", err)
			}
		default:
			t.Fatal("WaitWritable remained stranded after CloseRead+heal")
		}
		cli.ReleaseWriter()
	})
}

func TestPipeUnblockedInflightDoesNotBlockUntilDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(10, nil)
		defer srv.Close()
		defer cli.Close()

		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		defer srv.ReleaseWriter()

		due := time.Now().Add(50 * time.Millisecond)
		r1, err := srv.WaitWritable(10, nil)
		if err != nil || r1 != 10 {
			t.Fatalf("first WaitWritable = (%d, %v), want (10, nil)", r1, err)
		}
		if n, err := srv.CommitWrite(bytes.Repeat([]byte("a"), 10), due); err != nil || n != 10 {
			t.Fatalf("first CommitWrite = (%d, %v), want (10, nil)", n, err)
		}

		// Unblocked inflight bytes do not consume bufMax before deliverAt elapses.
		r2, err := srv.WaitWritable(5, nil)
		if err != nil || r2 != 5 {
			t.Fatalf("second WaitWritable with unblocked inflight = (%d, %v), want (5, nil)", r2, err)
		}
		if n, err := srv.CommitWrite(bytes.Repeat([]byte("b"), 5), due); err != nil || n != 5 {
			t.Fatalf("second CommitWrite = (%d, %v), want (5, nil)", n, err)
		}
		if st := cli.Stats(); st.Ready != 0 || st.Inflight != 15 {
			t.Fatalf("Stats before due = %+v, want {Ready:0 Inflight:15}", st)
		}

		// Once deliverAt elapses without a peer Read, WaitWritable flushes due
		// chunks into buf and blocks at bufMax.
		time.Sleep(50 * time.Millisecond)
		waitRes := make(chan int, 1)
		go func() {
			// Draining six bytes leaves room for just one of the two requested.
			r, werr := srv.WaitWritable(2, nil)
			if werr == nil {
				srv.ReleaseWriteReservation()
			}
			waitRes <- r
		}()
		synctest.Wait()
		select {
		case r := <-waitRes:
			t.Fatalf("WaitWritable did not block after due chunks flushed; got %d", r)
		default:
		}
		if st := cli.Stats(); st.Ready != 15 || st.Inflight != 0 {
			t.Fatalf("Stats after due flush = %+v, want {Ready:15 Inflight:0}", st)
		}

		tmp := make([]byte, 6)
		if n, err := cli.Read(tmp, nil); err != nil || n != 6 {
			t.Fatalf("cli.Read = (%d, %v), want (6, nil)", n, err)
		}
		synctest.Wait()
		select {
		case r := <-waitRes:
			if r != 1 {
				t.Fatalf("unblocked WaitWritable = %d, want 1", r)
			}
		default:
			t.Fatal("WaitWritable remained blocked after peer drained below bufMax")
		}
	})
}

func TestPipeBlockedInflightCountsTowardBackpressureAndUnblockWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(10, nil)
		defer srv.Close()
		defer cli.Close()

		srv.SetWriteBlocked(true, true)
		if err := srv.AcquireWriter(nil); err != nil {
			t.Fatalf("AcquireWriter: %v", err)
		}
		defer srv.ReleaseWriter()

		r1, err := srv.WaitWritable(10, nil)
		if err != nil || r1 != 10 {
			t.Fatalf("WaitWritable = (%d, %v), want (10, nil)", r1, err)
		}
		if n, err := srv.CommitWrite(bytes.Repeat([]byte("z"), 10), time.Now().Add(50*time.Millisecond)); err != nil || n != 10 {
			t.Fatalf("CommitWrite = (%d, %v), want (10, nil)", n, err)
		}

		waitRes := make(chan int, 1)
		go func() {
			r, werr := srv.WaitWritable(1, nil)
			if werr == nil {
				srv.ReleaseWriteReservation()
			}
			waitRes <- r
		}()
		synctest.Wait()
		select {
		case r := <-waitRes:
			t.Fatalf("WaitWritable did not block with blocked inflight at bufMax; got %d", r)
		default:
		}

		// Forward-only unblock (rev remains true) releases blocked inflight
		// from backpressure and wakes the writer.
		srv.SetWriteBlocked(false, true)
		synctest.Wait()
		select {
		case r := <-waitRes:
			if r != 1 {
				t.Fatalf("WaitWritable after forward unblock = %d, want 1", r)
			}
		default:
			t.Fatal("WaitWritable remained stranded after forward unblock")
		}
	})
}

func TestPipeReversePartitionCloseReadMatchesOpenPreDelivery(t *testing.T) {
	run := func(t *testing.T, fwdBlocked, closePeerRead bool) error {
		t.Helper()
		var gotErr error
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPipePair(8, nil)
			defer srv.Close()
			defer cli.Close()

			cli.SetWriteBlocked(fwdBlocked, true)
			if err := cli.AcquireWriter(nil); err != nil {
				t.Fatalf("AcquireWriter: %v", err)
			}
			defer cli.ReleaseWriter()

			r1, err := cli.WaitWritable(8, nil)
			if err != nil || r1 != 8 {
				t.Fatalf("first WaitWritable = (%d, %v), want (8, nil)", r1, err)
			}
			due := time.Now().Add(50 * time.Millisecond)
			if n, err := cli.CommitWrite(bytes.Repeat([]byte("a"), 8), due); err != nil || n != 8 {
				t.Fatalf("first CommitWrite = (%d, %v), want (8, nil)", n, err)
			}

			if closePeerRead {
				_ = srv.CloseRead()
			}

			if err := cli.SetWriteDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatalf("SetWriteDeadline: %v", err)
			}
			r2, err := cli.WaitWritable(1, nil)
			if err == nil {
				if r2 != 1 {
					t.Fatalf("second WaitWritable = %d, want 1", r2)
				}
				if _, cerr := cli.CommitWrite([]byte("b"), due); cerr != nil {
					t.Fatalf("second CommitWrite: %v", cerr)
				}
			}
			gotErr = err
		})
		return gotErr
	}

	openErr := run(t, false, false)
	closedErr := run(t, false, true)
	if openErr != nil || closedErr != nil {
		t.Fatalf("reverse-only partition pre-delivery write diverged: open=%v closed=%v, want (nil, nil)", openErr, closedErr)
	}

	fwdOpenErr := run(t, true, false)
	fwdClosedErr := run(t, true, true)
	if fwdOpenErr != os.ErrDeadlineExceeded || fwdClosedErr != os.ErrDeadlineExceeded {
		t.Fatalf("forward-blocked write must still charge held inflight: open=%v closed=%v, want (ErrDeadlineExceeded, ErrDeadlineExceeded)", fwdOpenErr, fwdClosedErr)
	}
}

func TestPipeHiddenCloseDiscardsPayloadAndRetiresMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var closed atomic.Int32
		srv, cli := NewPipePair(4, func() { closed.Add(1) })
		defer srv.Close()
		defer cli.Close()
		cli.SetWriteBlocked(false, true)
		if err := cli.AcquireWriter(nil); err != nil {
			t.Fatal(err)
		}
		defer cli.ReleaseWriter()
		write := func(at time.Time) {
			t.Helper()
			if n, err := cli.WaitWritable(4, nil); n != 4 || err != nil {
				t.Fatalf("reserve = (%d, %v), want (4, nil)", n, err)
			}
			if _, err := cli.CommitWrite([]byte("data"), at); err != nil {
				t.Fatal(err)
			}
		}
		due := time.Now().Add(time.Second)
		write(due)
		_ = srv.CloseRead()
		write(time.Now()) // queued behind the first write
		if got := srv.Stats(); got != (PipeStats{}) {
			t.Fatalf("closed reader stats = %+v", got)
		}
		if len(cli.w.inflight) != 2 {
			t.Fatalf("pending records = %d, want 2", len(cli.w.inflight))
		}
		for _, ch := range cli.w.inflight {
			if ch.data != nil || ch.discarded != 4 || !ch.deliverAt.Equal(due) {
				t.Fatalf("expected just size and delivery time, got %+v", ch)
			}
		}
		_ = srv.CloseWriteAt(time.Time{})
		_ = cli.CloseRead()
		_ = cli.CloseWriteAt(due)
		if cli.w.inflight != nil || cli.w.inflightBytes != 0 || closed.Load() != 1 {
			t.Fatalf("after FIN: queue=%v bytes=%d callbacks=%d", cli.w.inflight, cli.w.inflightBytes, closed.Load())
		}
	})
}

func TestPipeHiddenCloseUnlimitedRetiresDueChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPipePair(DefaultPipeBufSize, nil)
		defer srv.Close()
		defer cli.Close()
		cli.SetWriteBlocked(false, true)
		_ = srv.CloseRead()
		if err := cli.AcquireWriter(nil); err != nil {
			t.Fatal(err)
		}
		defer cli.ReleaseWriter()
		for i := 0; i < 3; i++ {
			if n, err := cli.WaitWritable(1, nil); err != nil || n != 1 {
				t.Fatalf("reserve = (%d, %v), want (1, nil)", n, err)
			}
			if len(cli.w.inflight) != 0 || cli.w.deadBytes != i {
				t.Fatalf("before write %d: pending=%d dead=%d", i, len(cli.w.inflight), cli.w.deadBytes)
			}
			if _, err := cli.CommitWrite([]byte("x"), time.Now().Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond)
		}
		srv.SetReadBufferSize(3)
		_ = cli.SetWriteDeadline(time.Now().Add(time.Millisecond))
		if n, err := cli.WaitWritable(1, nil); n != 0 || err != os.ErrDeadlineExceeded {
			t.Fatalf("after shrink: reserve = (%d, %v), want (0, timeout)", n, err)
		}
	})
}
