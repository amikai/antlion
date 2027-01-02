package core

import (
	"bytes"
	"net"
	"syscall"
	"time"
)

func (e *PipeEnd) closeLocalChannelsLocked() {
	if !e.localClosedChClosed {
		e.localClosedChClosed = true
		close(e.localClosedCh)
	}
	if !e.r.readLocalClosedChClosed {
		e.r.readLocalClosedChClosed = true
		close(e.r.readLocalClosedCh)
	}
	if !e.w.writeLocalClosedChClosed {
		e.w.writeLocalClosedChClosed = true
		close(e.w.writeLocalClosedCh)
	}
}

// discardReadLocked releases payloads and control frames immediately. While a
// partition hides the close, keep only byte counts and delivery times so the
// writer sees the same backpressure as it would with an idle reader.
func (h *pipeHalf) discardReadLocked() {
	if (h.blocked || h.revBlocked) && !h.writeClosed && !h.finQueued {
		h.deadBytes += h.buf.Len()
		for i := range h.inflight {
			ch := &h.inflight[i]
			ch.discarded += len(ch.data)
			ch.data = nil
		}
	} else {
		h.deadBytes = 0
		h.inflight = nil
		h.inflightBytes = 0
	}
	h.buf = bytes.Buffer{}
}

func (h *pipeHalf) closeReadLocked() bool {
	fire := false
	if !h.readClosed {
		h.readClosed = true
		h.discardReadLocked()
		close(h.readClosedCh)
		if h.tracker.dec() {
			fire = true
		}
	}
	if h.finQueued {
		h.finQueued = false
		if !h.writeClosed {
			h.writeClosed = true
			h.closeWriteChLocked()
			if h.tracker.dec() {
				fire = true
			}
		}
	}
	return fire
}

func (h *pipeHalf) closeWriteImmediateLocked() bool {
	h.finQueued = false
	if !h.writeClosed {
		h.writeClosed = true
		if h.readClosed {
			h.discardReadLocked()
		}
		h.closeWriteChLocked()
		return h.tracker.dec()
	}
	h.closeWriteChLocked()
	return false
}

func (h *pipeHalf) resetReadLocked(err error) bool {
	fire := false
	h.readReset = true
	h.writerResetErr = err
	h.discardReadLocked()
	if !h.readClosed {
		h.readClosed = true
		close(h.readClosedCh)
		if h.tracker.dec() {
			fire = true
		}
	} else {
		NotifyChan(&h.writeWake)
	}
	if h.finQueued {
		h.finQueued = false
		if !h.writeClosed {
			h.writeClosed = true
			h.closeWriteChLocked()
			if h.tracker.dec() {
				fire = true
			}
		}
	}
	return fire
}

func (h *pipeHalf) resetWriteLocked(err error) bool {
	h.finQueued = false
	h.writeReset = true
	h.readerResetErr = err
	h.buf = bytes.Buffer{}
	h.inflight = nil
	h.inflightBytes = 0
	if !h.writeClosed {
		h.writeClosed = true
		h.closeWriteChLocked()
		return h.tracker.dec()
	}
	h.closeWriteChLocked()
	NotifyChan(&h.readWake)
	return false
}

func (e *PipeEnd) enqueueDeferredResetLocked(err error) bool {
	tail := e.w.inflight[len(e.w.inflight)-1]
	if tail.pendingBlock {
		e.w.inflight = append(e.w.inflight, inflightChunk{
			kind:         chunkReset,
			resetErr:     err,
			pendingBlock: true,
			blockedDelay: tail.blockedDelay,
		})
		e.r.peerResetPending = true
		e.r.peerResetErr = err
	} else {
		resetAt := tail.deliverAt
		if e.w.lastDeliverAt.After(resetAt) {
			resetAt = e.w.lastDeliverAt
		}
		e.w.inflight = append(e.w.inflight, inflightChunk{
			kind:      chunkReset,
			resetErr:  err,
			deliverAt: resetAt,
		})
		e.r.peerResetAt = resetAt
		e.r.peerResetErr = err
	}
	NotifyChan(&e.w.readable)
	f1 := e.r.closeReadLocked()
	f2 := e.w.closeWriteImmediateLocked()
	return f1 || f2
}

func (h *pipeHalf) freezeInflightLocked(now time.Time) {
	for i := range h.inflight {
		ch := &h.inflight[i]
		if ch.pendingBlock {
			continue
		}
		delay := ch.deliverAt.Sub(now)
		if delay < 0 {
			delay = 0
		}
		ch.pendingBlock = true
		ch.blockedDelay = delay
		ch.deliverAt = time.Time{}
	}
}

func (h *pipeHalf) rebaseInflightLocked(now time.Time) (changed bool, resetAt time.Time) {
	if len(h.inflight) == 0 {
		return false, time.Time{}
	}
	prev := now
	if h.lastDeliverAt.After(prev) {
		prev = h.lastDeliverAt
	}
	for i := range h.inflight {
		ch := &h.inflight[i]
		if !ch.pendingBlock {
			if ch.deliverAt.After(prev) {
				prev = ch.deliverAt
			}
			continue
		}
		d := now.Add(ch.blockedDelay)
		if prev.After(d) {
			d = prev
		}
		ch.deliverAt = d
		ch.pendingBlock = false
		ch.blockedDelay = 0
		prev = d
		changed = true
		if ch.kind == chunkReset {
			resetAt = d
		}
	}
	if changed {
		h.lastDeliverAt = prev
		NotifyChan(&h.readable)
	}
	return changed, resetAt
}

// Close performs a graceful close on both halves. Explicit Close supersedes
// any prior AbortLocal error with net.ErrClosed.
func (e *PipeEnd) Close() error {
	first, second := e.lockHalves()
	e.r.readConnState = LifeClosed
	e.w.writeConnState = LifeClosed
	e.r.readExplicitClose = true
	e.w.writeExplicitClose = true
	e.closeLocalChannelsLocked()
	f1 := e.r.closeReadLocked()
	f2 := e.w.closeWriteImmediateLocked()
	NotifyChan(&e.r.readWake)
	NotifyChan(&e.w.writeWake)
	fire := f1 || f2
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		e.r.tracker.fire()
	}
	return nil
}

// CloseRead shuts down the inbound half, discarding unread buffered and inflight
// bytes while preserving backpressure if a partition hides the close.
func (e *PipeEnd) CloseRead() error {
	e.r.mu.Lock()
	fire := e.r.closeReadLocked()
	e.r.mu.Unlock()
	if fire {
		e.r.tracker.fire()
	}
	return nil
}

// CloseWriteAt shuts down the outbound half. A zero finAt closes writeClosedCh
// immediately. A non-zero finAt queues FIN behind earlier chunks unless the
// reader has already closed and there is nothing left to deliver.
func (e *PipeEnd) CloseWriteAt(finAt time.Time) error {
	h := e.w
	h.mu.Lock()
	var fire bool
	if finAt.IsZero() || h.readClosed {
		fire = h.closeWriteImmediateLocked()
	} else if !h.writeClosed && !h.finQueued {
		now := time.Now()
		if h.blocked {
			delay := finAt.Sub(now)
			if delay < 0 {
				delay = 0
			}
			h.finQueued = true
			h.inflight = append(h.inflight, inflightChunk{
				kind:         chunkFin,
				pendingBlock: true,
				blockedDelay: delay,
			})
		} else {
			deliverAt := finAt
			if h.lastDeliverAt.After(deliverAt) {
				deliverAt = h.lastDeliverAt
			}
			h.lastDeliverAt = deliverAt
			if !deliverAt.After(now) && len(h.inflight) == 0 {
				fire = h.closeWriteImmediateLocked()
			} else {
				h.finQueued = true
				h.inflight = append(h.inflight, inflightChunk{
					kind:      chunkFin,
					deliverAt: deliverAt,
				})
				NotifyChan(&h.readable)
			}
		}
	}
	h.mu.Unlock()
	if fire {
		h.tracker.fire()
	}
	return nil
}

// AbortPeer aborts the connection with err (defaulting to syscall.ECONNRESET).
// When afterInflight is true and outbound inflight chunks exist, the reset is
// queued behind them so the peer drains earlier data before observing err.
func (e *PipeEnd) AbortPeer(err error, afterInflight bool) error {
	if err == nil {
		err = syscall.ECONNRESET
	}
	fire := false
	first, second := e.lockHalves()
	e.r.readConnState = LifeClosed
	e.w.writeConnState = LifeClosed
	e.r.readExplicitClose = true
	e.w.writeExplicitClose = true
	e.closeLocalChannelsLocked()

	if !e.r.readClosed || !e.w.writeClosed {
		if afterInflight && !e.w.readClosed && len(e.w.inflight) > 0 {
			fire = e.enqueueDeferredResetLocked(err)
		} else {
			f1 := e.r.resetReadLocked(err)
			f2 := e.w.resetWriteLocked(err)
			fire = f1 || f2
		}
	}
	NotifyChan(&e.r.readWake)
	NotifyChan(&e.w.writeWake)
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		e.r.tracker.fire()
	}
	return nil
}

// Disconnect transitions this endpoint to LifeDisconnected with localErr
// without setting explicitClose so a later Close supersedes it with net.ErrClosed.
func (e *PipeEnd) Disconnect(localErr, peerErr error, useReset, afterInflight bool) error {
	if peerErr == nil && useReset {
		peerErr = syscall.ECONNRESET
	}
	if localErr == nil {
		localErr = net.ErrClosed
	}
	fire := false
	first, second := e.lockHalves()
	if e.r.readConnState != LifeOpen || e.w.writeConnState != LifeOpen {
		second.mu.Unlock()
		first.mu.Unlock()
		return nil
	}
	e.r.readConnState = LifeDisconnected
	e.w.writeConnState = LifeDisconnected
	e.r.readLocalAborted = true
	e.r.readLocalAbortErr = localErr
	e.w.writeLocalAborted = true
	e.w.writeLocalAbortErr = localErr
	e.closeLocalChannelsLocked()

	if !e.r.readClosed || !e.w.writeClosed {
		if useReset && afterInflight && !e.w.readClosed && len(e.w.inflight) > 0 {
			fire = e.enqueueDeferredResetLocked(peerErr)
		} else if useReset {
			f1 := e.r.resetReadLocked(peerErr)
			f2 := e.w.resetWriteLocked(peerErr)
			fire = f1 || f2
		} else {
			f1 := e.r.closeReadLocked()
			f2 := e.w.closeWriteImmediateLocked()
			fire = f1 || f2
		}
	}
	NotifyChan(&e.r.readWake)
	NotifyChan(&e.w.writeWake)
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		e.r.tracker.fire()
	}
	return nil
}

// AbortLocal terminates only this local endpoint with err without closing peer
// channels or firing onBothClosed. Outbound inflight chunks (including any
// deferred FIN) are discarded while already-delivered peer bytes remain intact.
// If the endpoint is already closed or disconnected, AbortLocal is a no-op.
func (e *PipeEnd) AbortLocal(err error) error {
	if err == nil {
		err = net.ErrClosed
	}
	first, second := e.lockHalves()
	if e.r.readConnState != LifeOpen || e.w.writeConnState != LifeOpen {
		second.mu.Unlock()
		first.mu.Unlock()
		return nil
	}
	if !e.r.readLocalAborted {
		e.r.readLocalAborted = true
		e.r.readLocalAbortErr = err
	}
	if !e.w.writeLocalAborted {
		e.w.writeLocalAborted = true
		e.w.writeLocalAbortErr = err
	}
	if len(e.w.inflight) > 0 {
		clear(e.w.inflight)
		e.w.inflight = nil
		e.w.inflightBytes = 0
	}
	e.w.finQueued = false
	e.closeLocalChannelsLocked()
	NotifyChan(&e.r.readWake)
	NotifyChan(&e.w.writeWake)
	second.mu.Unlock()
	first.mu.Unlock()
	return nil
}

// SetWriteBlocked updates the forward and reverse block flags on the outbound
// half, freezing inflight delays when fwd engages and rebasing them when lifted.
// It reports whether outbound inflight chunks were present under the lock.
func (e *PipeEnd) SetWriteBlocked(fwd, rev bool) (hadOutboundInflight bool) {
	first, second := e.lockHalves()
	w := e.w
	hadOutboundInflight = len(w.inflight) > 0
	wasBlocked := w.blocked
	w.blocked = fwd
	w.revBlocked = rev
	if !wasBlocked && fwd {
		w.freezeInflightLocked(time.Now())
		if !e.r.peerResetAt.IsZero() {
			e.r.peerResetPending = true
			e.r.peerResetAt = time.Time{}
		}
	} else if wasBlocked && !fwd {
		_, resetAt := w.rebaseInflightLocked(time.Now())
		if e.r.peerResetPending {
			e.r.peerResetPending = false
			if !resetAt.IsZero() {
				e.r.peerResetAt = resetAt
				NotifyChan(&e.r.writeWake)
			} else {
				e.r.readReset = true
				e.r.writerResetErr = e.r.peerResetErr
				NotifyChan(&e.r.writeWake)
				NotifyChan(&e.r.writable)
			}
		}
	}
	if !fwd || !rev {
		NotifyChan(&w.readWake)
		NotifyChan(&w.writeWake)
	}
	if !fwd && !rev {
		w.deadBytes = 0
		if w.readClosed {
			w.inflight = nil
			w.inflightBytes = 0
		}
	}
	if !fwd && (wasBlocked || !rev) && w.backpressureUsedLocked() < w.bufMax {
		NotifyChan(&w.writable)
	}
	second.mu.Unlock()
	first.mu.Unlock()
	return hadOutboundInflight
}

// SetReadBufferSize updates the inbound buffer capacity. Negative values remove
// the limit; zero blocks non-empty peer writes until increased.
func (e *PipeEnd) SetReadBufferSize(size int) {
	h := e.r
	h.mu.Lock()
	h.bufMax = normalizeBufSize(size)
	if h.backpressureUsedLocked() < h.bufMax {
		NotifyChan(&h.writable)
	}
	h.mu.Unlock()
}

// SetDeadline sets both read and write deadlines atomically.
func (e *PipeEnd) SetDeadline(t time.Time) error {
	first, second := e.lockHalves()
	closed := e.r.readConnState != LifeOpen || e.w.writeConnState != LifeOpen || e.r.readLocalAborted || e.w.writeLocalAborted
	if !closed {
		e.r.readDeadline = t
		NotifyChan(&e.r.readWake)
		e.w.writeDeadline = t
		NotifyChan(&e.w.writeWake)
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	return nil
}

// SetReadDeadline sets the inbound read deadline.
func (e *PipeEnd) SetReadDeadline(t time.Time) error {
	h := e.r
	h.mu.Lock()
	closed := h.readConnState != LifeOpen || h.readLocalAborted
	if !closed {
		h.readDeadline = t
		NotifyChan(&h.readWake)
	}
	h.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	return nil
}

// SetWriteDeadline sets the outbound write deadline.
func (e *PipeEnd) SetWriteDeadline(t time.Time) error {
	h := e.w
	h.mu.Lock()
	closed := h.writeConnState != LifeOpen || h.writeLocalAborted
	if !closed {
		h.writeDeadline = t
		NotifyChan(&h.writeWake)
	}
	h.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	return nil
}

// Stats returns the current inbound ready and inflight byte counts.
func (e *PipeEnd) Stats() PipeStats {
	h := e.r
	h.mu.Lock()
	s := PipeStats{Ready: h.buf.Len()}
	if !h.readClosed {
		s.Inflight = h.inflightBytes
	}
	h.mu.Unlock()
	return s
}

// Snapshot returns a consistent snapshot of both directions and lifecycle state.
func (e *PipeEnd) Snapshot() PipeSnapshot {
	first, second := e.lockHalves()
	st := e.r.readConnState
	if st == LifeOpen {
		st = e.w.writeConnState
	}
	var abortErr error
	if st == LifeOpen && (e.r.readLocalAborted || e.w.writeLocalAborted) {
		st = LifeAborted
		if e.r.readLocalAbortErr != nil {
			abortErr = e.r.readLocalAbortErr
		} else {
			abortErr = e.w.writeLocalAbortErr
		}
	}
	aborted := e.r.readLocalAborted || e.w.writeLocalAborted ||
		e.r.readReset || e.w.writeReset ||
		e.r.peerResetPending || !e.r.peerResetAt.IsZero()
	snap := PipeSnapshot{
		State:    st,
		Aborted:  aborted,
		AbortErr: abortErr,
		ClosedCh: e.localClosedCh,
		Read: PipeDirSnapshot{
			Closed:   e.r.readClosed,
			ClosedCh: e.r.readClosedCh,
			Deadline: e.r.readDeadline,
			Wake:     e.r.readWake,
		},
		Write: PipeDirSnapshot{
			Closed:   e.w.writeClosed || e.w.finQueued,
			ClosedCh: e.w.writeClosedCh,
			Deadline: e.w.writeDeadline,
			Wake:     e.w.writeWake,
		},
	}
	second.mu.Unlock()
	first.mu.Unlock()
	return snap
}
