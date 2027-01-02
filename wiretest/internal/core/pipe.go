package core

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

// DefaultPipeBufSize is the default per-direction single-pool buffer capacity.
// Negative values remove the limit (matching Go stdlib's synctestNetPipe);
// normalizeBufSize(-1) yields math.MaxInt. Finite sizes are opt-in via
// SetReadBufferSize or StreamConfig.ReadBufferSize.
const DefaultPipeBufSize = -1

// ErrCanceled is returned when the caller-supplied cancel channel closes before progress completes.
var ErrCanceled = errors.New("wiretest/core: canceled")

// LifeState reports the lifecycle state of a PipeEnd.
type LifeState uint8

const (
	LifeOpen LifeState = iota
	LifeClosed
	LifeDisconnected
	LifeAborted
)

// PipeStats reports inbound buffer occupancy for a PipeEnd.
type PipeStats struct {
	Ready    int
	Inflight int
}

// PipeDirSnapshot is a point-in-time snapshot of one direction.
type PipeDirSnapshot struct {
	Closed   bool
	ClosedCh <-chan struct{}
	Deadline time.Time
	Wake     <-chan struct{}
}

// PipeSnapshot is a point-in-time snapshot of a PipeEnd.
type PipeSnapshot struct {
	State    LifeState
	Aborted  bool
	AbortErr error
	ClosedCh <-chan struct{}
	Read     PipeDirSnapshot
	Write    PipeDirSnapshot
}

type chunkKind uint8

const (
	chunkData chunkKind = iota
	chunkReset
	chunkFin
)

type inflightChunk struct {
	kind         chunkKind
	data         []byte
	discarded    int // payload length after a hidden peer close
	resetErr     error
	deliverAt    time.Time
	pendingBlock bool
	blockedDelay time.Duration
}

type pairCloseTracker struct {
	rem atomic.Int32
	fn  func()
}

func newPairCloseTracker(fn func()) *pairCloseTracker {
	if fn == nil {
		return nil
	}
	t := &pairCloseTracker{fn: fn}
	t.rem.Store(4)
	return t
}

func (t *pairCloseTracker) dec() bool {
	return t != nil && t.rem.Add(-1) == 0
}

func (t *pairCloseTracker) fire() {
	if t != nil {
		t.fn()
	}
}

func normalizeBufSize(size int) int {
	if size < 0 {
		return math.MaxInt
	}
	return size
}

// pipeHalf carries bytes, FIN, and RST from one writer to one peer reader.
// Cross-half lock order is always order 0 -> order 1.
type pipeHalf struct {
	order   uint8
	tracker *pairCloseTracker

	mu            lock.Mutex
	buf           bytes.Buffer
	bufMax        int
	inflight      []inflightChunk
	inflightBytes int
	lastDeliverAt time.Time
	deadBytes     int
	reservedBytes int

	blocked    bool
	revBlocked bool

	readErr         error
	readErrIsReset  bool
	writeErr        error
	writeErrIsReset bool

	readClosed          bool
	writeClosed         bool
	finQueued           bool
	writeClosedChClosed bool
	readConnState       LifeState
	writeConnState      LifeState
	readReset           bool
	writeReset          bool
	writerResetErr      error
	readerResetErr      error
	peerResetAt         time.Time
	peerResetErr        error
	peerResetPending    bool

	readExplicitClose        bool
	writeExplicitClose       bool
	readLocalAborted         bool
	readLocalAbortErr        error
	writeLocalAborted        bool
	writeLocalAbortErr       error
	readLocalClosedCh        chan struct{}
	readLocalClosedChClosed  bool
	writeLocalClosedCh       chan struct{}
	writeLocalClosedChClosed bool

	readClosedCh  chan struct{}
	writeClosedCh chan struct{}
	readable      chan struct{}
	writable      chan struct{}
	readDeadline  time.Time
	writeDeadline time.Time
	readWake      chan struct{}
	writeWake     chan struct{}

	writeBusy bool
	writeFree chan struct{}
}

func newPipeHalf(bufMax int, order uint8, tracker *pairCloseTracker) *pipeHalf {
	return &pipeHalf{
		order:              order,
		tracker:            tracker,
		bufMax:             bufMax,
		readClosedCh:       make(chan struct{}),
		writeClosedCh:      make(chan struct{}),
		readLocalClosedCh:  make(chan struct{}),
		writeLocalClosedCh: make(chan struct{}),
		readable:           make(chan struct{}),
		writable:           make(chan struct{}),
		readWake:           make(chan struct{}),
		writeWake:          make(chan struct{}),
		writeFree:          make(chan struct{}),
	}
}

// PipeEnd is one endpoint of a paired bidirectional stream created by NewPipePair.
type PipeEnd struct {
	r, w                *pipeHalf
	localClosedCh       chan struct{}
	localClosedChClosed bool
}

// NewPipePair creates two paired endpoints with a strict cross-half lock order (0 -> 1).
// Negative bufMax removes the buffer limit; zero blocks non-empty writes until increased.
// onBothClosed, if non-nil, runs outside all locks once all four half-directions close.
func NewPipePair(bufMax int, onBothClosed func()) (srv, cli *PipeEnd) {
	norm := normalizeBufSize(bufMax)
	tracker := newPairCloseTracker(onBothClosed)
	h0 := newPipeHalf(norm, 0, tracker)
	h1 := newPipeHalf(norm, 1, tracker)
	srv = &PipeEnd{
		r:             h1,
		w:             h0,
		localClosedCh: make(chan struct{}),
	}
	cli = &PipeEnd{
		r:             h0,
		w:             h1,
		localClosedCh: make(chan struct{}),
	}
	return srv, cli
}

func (e *PipeEnd) lockHalves() (first, second *pipeHalf) {
	first, second = e.r, e.w
	if first.order > second.order {
		first, second = second, first
	}
	first.mu.Lock()
	second.mu.Lock()
	return first, second
}

func (h *pipeHalf) backpressureUsedLocked() int {
	used := h.buf.Len() + h.deadBytes + h.reservedBytes
	if h.blocked {
		used += h.inflightBytes
	}
	return used
}

func (h *pipeHalf) closeWriteChLocked() {
	if !h.writeClosedChClosed {
		h.writeClosedChClosed = true
		close(h.writeClosedCh)
	}
}

func (h *pipeHalf) readerResetErrOrDefault() error {
	if h.readerResetErr != nil {
		return h.readerResetErr
	}
	return syscall.ECONNRESET
}

func (h *pipeHalf) writerResetErrOrDefault() error {
	if h.writerResetErr != nil {
		return h.writerResetErr
	}
	return syscall.ECONNRESET
}

func (h *pipeHalf) noteReadReset(err error) {
	if err == nil {
		err = syscall.ECONNRESET
	}
	h.mu.Lock()
	if !h.readErrIsReset {
		h.readErr = err
		h.readErrIsReset = true
		NotifyChan(&h.readWake)
	}
	h.mu.Unlock()
}

func (h *pipeHalf) noteWriteReset(err error) {
	if err == nil {
		err = syscall.ECONNRESET
	}
	h.mu.Lock()
	if !h.writeErrIsReset {
		h.writeErr = err
		h.writeErrIsReset = true
		NotifyChan(&h.writeWake)
	}
	h.mu.Unlock()
}

func (h *pipeHalf) localReadErrLocked(cancel <-chan struct{}) error {
	if h.readExplicitClose || h.readClosed {
		return net.ErrClosed
	}
	if h.readLocalAborted {
		return h.readLocalAbortErr
	}
	if chanClosed(cancel) {
		return ErrCanceled
	}
	if !h.readDeadline.IsZero() && !time.Now().Before(h.readDeadline) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (h *pipeHalf) checkWriteDeadlineLocked(checkDeadline bool) error {
	if !checkDeadline {
		return nil
	}
	if !h.writeDeadline.IsZero() && !time.Now().Before(h.writeDeadline) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (h *pipeHalf) writeStateErrLocked(cancel <-chan struct{}, checkDeadline bool) error {
	if h.writeExplicitClose || h.writeClosed || h.finQueued {
		return net.ErrClosed
	}
	if h.writeLocalAborted {
		return h.writeLocalAbortErr
	}
	if chanClosed(cancel) {
		return ErrCanceled
	}
	if h.peerResetPending {
		if h.writeErr != nil {
			return h.writeErr
		}
		return h.checkWriteDeadlineLocked(checkDeadline)
	}
	if !h.peerResetAt.IsZero() {
		if time.Now().Before(h.peerResetAt) {
			if h.writeErr != nil {
				return h.writeErr
			}
			return h.checkWriteDeadlineLocked(checkDeadline)
		}
		h.peerResetAt = time.Time{}
		h.readReset = true
		if h.peerResetErr != nil {
			h.writerResetErr = h.peerResetErr
		}
	}
	if !h.revBlocked && h.readReset {
		h.writeErr = h.writerResetErrOrDefault()
		h.writeErrIsReset = true
	} else if !h.blocked && !h.revBlocked && h.readClosed {
		h.writeErr = syscall.EPIPE
		h.writeErrIsReset = false
	}
	if h.writeErr != nil {
		return h.writeErr
	}
	return h.checkWriteDeadlineLocked(checkDeadline)
}

func (h *pipeHalf) waitWriteReady(readyCh <-chan struct{}, cancel <-chan struct{}) {
	effDL := h.writeDeadline
	wake := h.writeWake
	peerResetAt := h.peerResetAt
	readClosedCh := h.readClosedCh
	if h.revBlocked || h.readClosed {
		readClosedCh = nil
	}
	h.mu.Unlock()

	waitTarget := effDL
	if !peerResetAt.IsZero() && (waitTarget.IsZero() || peerResetAt.Before(waitTarget)) {
		waitTarget = peerResetAt
	}
	WaitDeadline7(waitTarget, h.writeClosedCh, h.writeLocalClosedCh, readClosedCh, readyCh, wake, cancel, nil)
}

func (h *pipeHalf) flushDueLocked(now time.Time) bool {
	fire := false
	i := 0
flushLoop:
	for i < len(h.inflight) {
		ch := h.inflight[i]
		if ch.pendingBlock || ch.deliverAt.After(now) {
			break
		}
		switch ch.kind {
		case chunkReset:
			if h.buf.Len() > 0 {
				break flushLoop
			}
			h.inflightBytes = 0
			h.writeReset = true
			h.readerResetErr = ch.resetErr
			clear(h.inflight)
			h.inflight = nil
			return fire
		case chunkFin:
			h.finQueued = false
			if !h.writeClosed {
				h.writeClosed = true
				if h.tracker.dec() {
					fire = true
				}
			}
			h.closeWriteChLocked()
			i++
		default:
			if ch.discarded > 0 {
				h.deadBytes += ch.discarded
				h.inflightBytes -= ch.discarded
			} else if len(ch.data) > 0 {
				_, _ = h.buf.Write(ch.data)
				h.inflightBytes -= len(ch.data)
			}
			i++
		}
	}
	if i > 0 {
		clear(h.inflight[:i])
		h.inflight = h.inflight[i:]
		if len(h.inflight) == 0 {
			h.inflight = nil
		}
	}
	return fire
}

// Read reads ready bytes from the inbound half into p. Priority: explicitClose,
// localAbortErr, cancel (before consuming ready bytes), readDeadline, then peer
// reset, sticky readErr, due inflight flush, ready bytes, inflight wait, and EOF.
func (e *PipeEnd) Read(p []byte, cancel <-chan struct{}) (int, error) {
	h := e.r
	for {
		h.mu.Lock()
		if err := h.localReadErrLocked(cancel); err != nil {
			h.mu.Unlock()
			return 0, err
		}

		blocked := h.blocked
		var nextDeliver time.Time
		var fire bool
		if !blocked && !h.writeReset && h.readErr == nil {
			fire = h.flushDueLocked(time.Now())
		}
		if !blocked && h.writeReset {
			err := h.readerResetErrOrDefault()
			h.readErr = err
			h.readErrIsReset = true
			h.mu.Unlock()
			if fire {
				h.tracker.fire()
			}
			e.w.noteWriteReset(err)
			return 0, err
		}
		if err := h.readErr; err != nil {
			isReset := h.readErrIsReset
			h.mu.Unlock()
			if fire {
				h.tracker.fire()
			}
			if isReset {
				e.w.noteWriteReset(err)
			}
			return 0, err
		}
		if !blocked {
			if h.buf.Len() > 0 {
				n, _ := h.buf.Read(p)
				if n > 0 && h.backpressureUsedLocked() < h.bufMax {
					NotifyChan(&h.writable)
				}
				h.mu.Unlock()
				if fire {
					h.tracker.fire()
				}
				return n, nil
			}
			if len(h.inflight) > 0 {
				if !h.inflight[0].pendingBlock {
					nextDeliver = h.inflight[0].deliverAt
				}
			} else if h.writeClosed {
				h.readErr = io.EOF
				h.readErrIsReset = false
				h.mu.Unlock()
				if fire {
					h.tracker.fire()
				}
				return 0, io.EOF
			}
		}

		dl, readable, wake := h.readDeadline, h.readable, h.readWake
		var writeClosedCh <-chan struct{}
		if blocked {
			readable = nil
		} else if len(h.inflight) == 0 {
			writeClosedCh = h.writeClosedCh
		}
		h.mu.Unlock()
		if fire {
			h.tracker.fire()
		}

		waitTarget := dl
		if !nextDeliver.IsZero() && (waitTarget.IsZero() || nextDeliver.Before(waitTarget)) {
			waitTarget = nextDeliver
		}
		WaitDeadline7(waitTarget, h.readClosedCh, h.readLocalClosedCh, writeClosedCh, readable, wake, cancel, nil)
	}
}

// AcquireWriter acquires exclusive single-writer ownership on the outbound half.
// Callers must pair a nil return with ReleaseWriter.
func (e *PipeEnd) AcquireWriter(cancel <-chan struct{}) error {
	h := e.w
	for {
		h.mu.Lock()
		if err := h.writeStateErrLocked(cancel, true); err != nil {
			isReset := h.writeErrIsReset
			h.mu.Unlock()
			if isReset {
				e.r.noteReadReset(err)
			}
			return err
		}
		if !h.writeBusy {
			h.writeBusy = true
			h.mu.Unlock()
			return nil
		}
		h.waitWriteReady(h.writeFree, cancel)
	}
}

// ReleaseWriter releases single-writer ownership and wakes the next waiting writer.
func (e *PipeEnd) ReleaseWriter() {
	h := e.w
	h.mu.Lock()
	h.writeBusy = false
	NotifyChan(&h.writeFree)
	h.mu.Unlock()
}

// WaitWritable reserves min(wantLen, avail) bytes in the outbound buffer so a
// subsequent CommitWrite never needs to retry even if bufMax shrinks while unlocked.
func (e *PipeEnd) WaitWritable(wantLen int, cancel <-chan struct{}) (reserved int, err error) {
	if wantLen <= 0 {
		return 0, nil
	}
	h := e.w
	for {
		h.mu.Lock()
		if err := h.writeStateErrLocked(cancel, true); err != nil {
			isReset := h.writeErrIsReset
			h.mu.Unlock()
			if isReset {
				e.r.noteReadReset(err)
			}
			return 0, err
		}
		// A closed reader cannot retire expired records, even at the unlimited default.
		if !h.blocked && (h.bufMax != math.MaxInt || h.readClosed) && len(h.inflight) > 0 {
			_ = h.flushDueLocked(time.Now())
		}
		used := h.backpressureUsedLocked()
		if avail := h.bufMax - used; avail > 0 {
			reserved = min(wantLen, avail)
			h.reservedBytes += reserved
			h.mu.Unlock()
			return reserved, nil
		}
		h.waitWriteReady(h.writable, cancel)
	}
}

// CommitWrite releases any pending reservation from WaitWritable, rechecks
// close/abort/reset/EPIPE errors, and enqueues data. If a partition hides a
// closed reader, only the size and timing are needed for backpressure.
func (e *PipeEnd) CommitWrite(data []byte, deliverAt time.Time) (written int, err error) {
	h := e.w
	h.mu.Lock()
	released := h.reservedBytes
	h.reservedBytes = 0

	if err := h.writeStateErrLocked(nil, false); err != nil {
		isReset := h.writeErrIsReset
		if released > 0 && h.backpressureUsedLocked() < h.bufMax {
			NotifyChan(&h.writable)
		}
		h.mu.Unlock()
		if isReset {
			e.r.noteReadReset(err)
		}
		return 0, err
	}

	if len(data) == 0 {
		if released > 0 && h.backpressureUsedLocked() < h.bufMax {
			NotifyChan(&h.writable)
		}
		h.mu.Unlock()
		return 0, nil
	}

	now := time.Now()
	ch := inflightChunk{kind: chunkData}
	if h.blocked {
		ch.pendingBlock = true
		ch.blockedDelay = max(deliverAt.Sub(now), 0)
	} else {
		if h.lastDeliverAt.After(deliverAt) {
			deliverAt = h.lastDeliverAt
		}
		h.lastDeliverAt = deliverAt
		ch.deliverAt = deliverAt
	}
	if !h.blocked && !deliverAt.After(now) && len(h.inflight) == 0 {
		if h.readClosed {
			h.deadBytes += len(data)
		} else {
			_, _ = h.buf.Write(data)
		}
	} else {
		if h.readClosed {
			ch.discarded = len(data)
		} else {
			ch.data = append([]byte(nil), data...)
		}
		h.inflight = append(h.inflight, ch)
		h.inflightBytes += len(data)
	}
	if !h.blocked && !h.readClosed {
		NotifyChan(&h.readable)
	}
	if released > len(data) && h.backpressureUsedLocked() < h.bufMax {
		NotifyChan(&h.writable)
	}
	h.mu.Unlock()
	return len(data), nil
}

// ReleaseWriteReservation releases any unconsumed reservation from WaitWritable
// and wakes waiting writers if buffer space is available.
func (e *PipeEnd) ReleaseWriteReservation() {
	h := e.w
	h.mu.Lock()
	if h.reservedBytes > 0 {
		h.reservedBytes = 0
		if h.backpressureUsedLocked() < h.bufMax {
			NotifyChan(&h.writable)
		}
	}
	h.mu.Unlock()
}

// WriteErr returns the current local close/abort or sticky peer ECONNRESET/EPIPE
// error on the outbound half without acquiring writeBusy or blocking.
func (e *PipeEnd) WriteErr() error {
	h := e.w
	h.mu.Lock()
	local := h.writeExplicitClose || h.writeClosed || h.finQueued || h.writeLocalAborted
	err := h.writeStateErrLocked(nil, false)
	notifyReset := !local && err != nil && h.writeErrIsReset
	h.mu.Unlock()
	if notifyReset {
		e.r.noteReadReset(err)
	}
	return err
}
