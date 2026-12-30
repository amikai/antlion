package wiretest

import (
	"bytes"
	"context"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
)

// DefaultPipeBufferSize is the default per-direction read buffer capacity in
// bytes for connections created by [NewPipePair] and [NewPipeListener].
const DefaultPipeBufferSize = 64 << 10

type pipeStreamConn interface {
	net.Conn
	CloseRead() error
	CloseWrite() error
	Reset() error
	SetLinger(int) error
	SetReadBufferSize(int) error
}

var (
	_ net.Listener   = (*PipeListener)(nil)
	_ pipeStreamConn = (*PipeConn)(nil)
	_ pipeStreamConn = (*FaultConn)(nil)
)

func normalizeBufferSize(size int) int {
	if size < 0 {
		return math.MaxInt
	}
	return size
}

type pendingPipeDial struct {
	srvConn  *PipeConn
	accepted chan struct{}
	ctxDone  <-chan struct{}
	claimed  bool
}

// PipeListener is an in-memory [net.Listener] whose [PipeListener.Accept] and
// [PipeListener.DialContext] methods pair callers over buffered, full-duplex
// [PipeConn] streams. [PipeListener.Accept] and [PipeListener.DialContext]
// block only on channels, so they are durably blocking inside a
// [testing/synctest] bubble and let the bubble's fake clock advance. When used
// inside a [testing/synctest] bubble, create the listener inside that bubble.
type PipeListener struct {
	closed   chan struct{}
	mu       lock.Mutex
	isClosed bool
	deadline time.Time
	wake     chan struct{}
	pending  []*pendingPipeDial
	bufSize  atomic.Int64
}

// NewPipeListener returns an open [PipeListener] whose connections start with
// [DefaultPipeBufferSize] read buffers.
func NewPipeListener() *PipeListener {
	l := &PipeListener{
		closed: make(chan struct{}),
		wake:   make(chan struct{}),
	}
	l.bufSize.Store(int64(DefaultPipeBufferSize))
	return l
}

// SetReadBufferSize sets the initial read buffer size applied to connections
// created by subsequent [PipeListener.DialContext] calls. A negative size
// removes the buffer limit; zero blocks non-empty peer writes until
// [PipeConn.SetReadBufferSize] increases the limit.
func (l *PipeListener) SetReadBufferSize(size int) {
	l.bufSize.Store(int64(normalizeBufferSize(size)))
}

// SetDeadline sets the deadline associated with the listener. A zero time value
// disables the deadline. After [PipeListener.Close], it returns
// [net.ErrClosed].
func (l *PipeListener) SetDeadline(t time.Time) error {
	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		return net.ErrClosed
	}
	l.deadline = t
	notifyChan(&l.wake)
	l.mu.Unlock()
	return nil
}

// Accept waits for a [PipeListener.DialContext] call and returns the server end
// ([*PipeConn]) of the paired stream. After [PipeListener.Close] it returns
// [net.ErrClosed]. If the deadline set by [PipeListener.SetDeadline] expires,
// Accept returns a [*net.OpError] wrapping [os.ErrDeadlineExceeded].
func (l *PipeListener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		if l.isClosed {
			l.mu.Unlock()
			return nil, net.ErrClosed
		}
		dl := l.deadline
		if !dl.IsZero() && !time.Now().Before(dl) {
			l.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "pipe", Addr: pipeAddr{}, Err: os.ErrDeadlineExceeded}
		}
		for i, pd := range l.pending {
			if chanClosed(pd.ctxDone) {
				continue
			}
			l.pending = slices.Delete(l.pending, i, i+1)
			pd.claimed = true
			close(pd.accepted)
			l.mu.Unlock()
			return pd.srvConn, nil
		}
		wake := l.wake
		l.mu.Unlock()

		var (
			timer  *time.Timer
			timerC <-chan time.Time
		)
		if !dl.IsZero() {
			wait := time.Until(dl)
			if wait <= 0 {
				continue
			}
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case <-l.closed:
			if timer != nil {
				timer.Stop()
			}
			return nil, net.ErrClosed
		case <-wake:
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
		}
	}
}

// Close stops the listener and unblocks pending [PipeListener.Accept] and
// [PipeListener.DialContext] calls with [net.ErrClosed]. Connections already
// accepted stay open. Close is idempotent.
func (l *PipeListener) Close() error {
	l.mu.Lock()
	if !l.isClosed {
		l.isClosed = true
		l.pending = nil
		close(l.closed)
	}
	l.mu.Unlock()
	return nil
}

// Addr returns a fixed address with network "pipe" and string "localhost:0".
func (l *PipeListener) Addr() net.Addr { return pipeAddr{} }

// DialContext waits for [PipeListener.Accept] and returns the client end
// ([*PipeConn]) of a new buffered stream, ignoring network and address. The
// connection is always raw, so TLS clients perform their own handshake. It
// returns [net.ErrClosed] after [PipeListener.Close], or ctx.Err() if ctx ends
// before [PipeListener.Accept] takes the connection. Canceling ctx after
// DialContext returns does not affect the connection. Inside a
// [testing/synctest] bubble, if ctx.Done() is non-nil, the cancellation channel
// must have been created inside the same bubble (deriving via
// [context.WithValue] from a parent created outside the bubble still inherits
// the parent's Done channel); [context.Background] and [context.TODO] remain
// safe.
func (l *PipeListener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		return nil, net.ErrClosed
	}
	l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctxDone := ctx.Done()
	srvConn, cliConn := newPipePair(int(l.bufSize.Load()))
	pd := &pendingPipeDial{
		srvConn:  srvConn,
		accepted: make(chan struct{}),
		ctxDone:  ctxDone,
	}
	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		_ = srvConn.Close()
		_ = cliConn.Close()
		return nil, net.ErrClosed
	}
	if chanClosed(ctxDone) {
		l.mu.Unlock()
		_ = srvConn.Close()
		_ = cliConn.Close()
		return nil, ctx.Err()
	}
	l.pending = append(l.pending, pd)
	notifyChan(&l.wake)
	l.mu.Unlock()

	var err error
	select {
	case <-pd.accepted:
		return cliConn, nil
	case <-l.closed:
		err = net.ErrClosed
	case <-ctxDone:
		err = ctx.Err()
	}

	l.mu.Lock()
	if pd.claimed {
		l.mu.Unlock()
		return cliConn, nil
	}
	if idx := slices.Index(l.pending, pd); idx >= 0 {
		l.pending = slices.Delete(l.pending, idx, idx+1)
	}
	l.mu.Unlock()
	_ = srvConn.Close()
	_ = cliConn.Close()
	return nil, err
}

// NewPipePair returns a connected pair of buffered in-memory stream
// connections initialized with [DefaultPipeBufferSize] read buffers.
func NewPipePair() (srv, cli *PipeConn) {
	return newPipePair(DefaultPipeBufferSize)
}

func newPipePair(bufSize int) (srv, cli *PipeConn) {
	return newAddressedPipePair(bufSize, nil, nil, nil)
}

func newAddressedPipePair(bufSize int, srvAddr, cliAddr *net.TCPAddr, onBothClosed func()) (srv, cli *PipeConn) {
	size := normalizeBufferSize(bufSize)
	tracker := newPairCloseTracker(onBothClosed)
	hSrvToCli := newPipeHalf(size, 0, tracker)
	hCliToSrv := newPipeHalf(size, 1, tracker)
	var netName string
	if srvAddr != nil || cliAddr != nil {
		netName = "tcp"
	}
	srv = &PipeConn{
		r:          hCliToSrv,
		w:          hSrvToCli,
		netName:    netName,
		localAddr:  cloneTCPAddr(srvAddr),
		remoteAddr: cloneTCPAddr(cliAddr),
	}
	cli = &PipeConn{
		r:          hSrvToCli,
		w:          hCliToSrv,
		netName:    netName,
		localAddr:  cloneTCPAddr(cliAddr),
		remoteAddr: cloneTCPAddr(srvAddr),
	}
	return srv, cli
}

func cloneTCPAddr(addr *net.TCPAddr) *net.TCPAddr {
	if addr == nil {
		return nil
	}
	return &net.TCPAddr{
		IP:   append(net.IP(nil), addr.IP...),
		Port: addr.Port,
		Zone: addr.Zone,
	}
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

// PipeConn is a buffered, full-duplex in-memory [net.Conn] supporting TCP
// half-close semantics ([PipeConn.CloseRead] and [PipeConn.CloseWrite]) and
// dynamic read-buffer backpressure. Concurrent [PipeConn.Read] and
// [PipeConn.Write] calls execute independently on opposite halves; concurrent
// [PipeConn.Write] calls serialize without interleaving partial chunks, and
// blocking waits use bubble-local channels and timers so they remain durably
// blocking under [testing/synctest].
type PipeConn struct {
	r, w       *pipeHalf
	netName    string
	localAddr  *net.TCPAddr
	remoteAddr *net.TCPAddr
}

func (c *PipeConn) networkName() string {
	if c.netName != "" {
		return c.netName
	}
	return "pipe"
}

func (c *PipeConn) sourceAddr() net.Addr {
	if c.localAddr != nil {
		return cloneTCPAddr(c.localAddr)
	}
	return pipeAddr{}
}

func (c *PipeConn) destAddr() net.Addr {
	if c.remoteAddr != nil {
		return cloneTCPAddr(c.remoteAddr)
	}
	return pipeAddr{}
}

// Read reads from the connection's inbound half, draining any buffered bytes
// written before peer [PipeConn.CloseWrite] or [PipeConn.Close] before
// returning [io.EOF]. If the peer aborted the connection with [PipeConn.Reset],
// unread buffered bytes are discarded and Read returns [syscall.ECONNRESET].
// Error checks prioritize local read close ([net.ErrClosed]), then an expired
// read deadline ([os.ErrDeadlineExceeded], even if unread data or peer
// close/reset is present), then peer [PipeConn.Reset] ([syscall.ECONNRESET]),
// before reading buffered data or returning [io.EOF].
func (c *PipeConn) Read(b []byte) (int, error) {
	n, err := c.r.read(b)
	if err == syscall.ECONNRESET {
		c.w.noteWriteReset()
	}
	if err != nil && err != io.EOF {
		return n, &net.OpError{Op: "read", Net: c.networkName(), Source: c.sourceAddr(), Addr: c.destAddr(), Err: err}
	}
	return n, err
}

// Write writes p to the peer's inbound half, blocking when the peer's read
// buffer is full until space is drained, buffer size grows, a deadline expires,
// or either side closes. Error checks prioritize local write close
// ([net.ErrClosed]), then peer [PipeConn.Reset] ([syscall.ECONNRESET]) or peer
// read close ([syscall.EPIPE]), then an expired write deadline
// ([os.ErrDeadlineExceeded]); concurrent Write calls serialize so multi-chunk
// writes do not interleave, and zero-length writes observe closed, reset, and
// deadline errors.
func (c *PipeConn) Write(p []byte) (int, error) {
	n, err := c.w.write(p)
	if err == syscall.ECONNRESET {
		c.r.noteReadReset()
	}
	if err != nil {
		return n, &net.OpError{Op: "write", Net: c.networkName(), Source: c.sourceAddr(), Addr: c.destAddr(), Err: err}
	}
	return n, nil
}

// CloseRead shuts down the reading side of the connection, discards unread
// buffered bytes, wakes blocked local readers with [net.ErrClosed], and wakes
// blocked peer writers with [syscall.EPIPE]. CloseRead leaves the connection
// open for outbound writes, deadline updates, and [PipeConn.SetLinger], and is
// idempotent.
func (c *PipeConn) CloseRead() error {
	c.r.closeRead()
	return nil
}

// CloseWrite shuts down the writing side of the connection without discarding
// already-buffered peer reads, waking local writers with [net.ErrClosed] and
// allowing the peer to drain buffered data before observing [io.EOF].
// CloseWrite leaves the connection open for inbound reads, deadline updates,
// and [PipeConn.SetLinger], and is idempotent.
func (c *PipeConn) CloseWrite() error {
	c.w.closeWrite()
	return nil
}

// Close shuts down both halves of the connection and marks the connection
// closed so subsequent [PipeConn.SetDeadline], [PipeConn.SetReadDeadline],
// [PipeConn.SetWriteDeadline], and [PipeConn.SetLinger] calls return a
// [*net.OpError] wrapping [net.ErrClosed]. If [PipeConn.SetLinger] armed a
// zero linger while at least one half remained open locally, Close aborts the
// connection like [PipeConn.Reset]. Otherwise Close performs a graceful FIN
// close, discarding unread local inbound bytes while preserving
// already-delivered outbound bytes for the peer to drain before [io.EOF].
// Unlike OS TCP sockets, which emit RST when closed with unread receive-buffer
// bytes, Close sends FIN unless SetLinger(0) was set so bytes written into the
// shared outbound buffer and [StreamFault.DisconnectAfterBytes] with
// ResetOnDisconnect false drain cleanly before [io.EOF]. Close is idempotent
// and always returns nil.
func (c *PipeConn) Close() error {
	fire := false
	first, second := c.lockHalves()
	c.r.readConnClosed = true
	c.w.writeConnClosed = true
	if c.r.lingerZero && (!c.r.readClosed || !c.w.writeClosed) {
		f1 := c.r.resetReadLocked()
		f2 := c.w.resetWriteLocked()
		fire = f1 || f2
	} else if !c.r.lingerZero {
		f1 := c.r.closeReadLocked()
		f2 := c.w.closeWriteLocked()
		fire = f1 || f2
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		c.r.tracker.fire()
	}
	return nil
}

func (c *PipeConn) lockHalves() (first, second *pipeHalf) {
	first, second = c.r, c.w
	if first.order > second.order {
		first, second = second, first
	}
	first.mu.Lock()
	second.mu.Lock()
	return first, second
}

// Reset aborts the connection like a TCP RST: it atomically closes both halves
// locally (waking local callers with [net.ErrClosed] and causing subsequent
// deadline and linger setters to fail with [net.ErrClosed]), discards buffered
// unread bytes in both directions, and wakes peer [PipeConn.Read] and
// [PipeConn.Write] calls with [syscall.ECONNRESET] instead of [io.EOF] or
// [syscall.EPIPE]. After [PipeConn.Close], or once both halves are closed
// locally, Reset leaves half buffers and peer signals unchanged (so the peer
// can still drain bytes written before the close) while still marking the local
// endpoint closed for subsequent deadline and linger setters. Reset is
// idempotent and always returns nil.
func (c *PipeConn) Reset() error {
	fire := false
	first, second := c.lockHalves()
	c.r.readConnClosed = true
	c.w.writeConnClosed = true
	if !c.r.readClosed || !c.w.writeClosed {
		f1 := c.r.resetReadLocked()
		f2 := c.w.resetWriteLocked()
		fire = f1 || f2
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		c.r.tracker.fire()
	}
	return nil
}

func (c *PipeConn) LocalAddr() net.Addr  { return c.sourceAddr() }
func (c *PipeConn) RemoteAddr() net.Addr { return c.destAddr() }

// SetLinger sets the behavior of [PipeConn.Close]. If sec == 0, [PipeConn.Close]
// aborts the connection like [PipeConn.Reset], discarding unread buffered data
// in both directions and waking peer operations with [syscall.ECONNRESET]. If
// sec < 0 (the default) or sec > 0, [PipeConn.Close] performs a graceful
// background FIN close so already-written outbound bytes remain available for
// the peer to drain before [io.EOF]. After [PipeConn.Close] or
// [PipeConn.Reset], SetLinger returns a [*net.OpError] wrapping
// [net.ErrClosed].
func (c *PipeConn) SetLinger(sec int) error {
	first, second := c.lockHalves()
	closed := c.r.readConnClosed || c.w.writeConnClosed
	if !closed {
		c.r.lingerZero = sec == 0
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if closed {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: c.sourceAddr(), Addr: c.destAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetDeadline sets both the read and write deadlines atomically with respect
// to concurrent deadline setters on this connection. After [PipeConn.Close] or
// [PipeConn.Reset], it leaves deadlines unchanged and returns a [*net.OpError]
// wrapping [net.ErrClosed].
func (c *PipeConn) SetDeadline(t time.Time) error {
	first, second := c.lockHalves()
	closed := c.r.readConnClosed || c.w.writeConnClosed
	if !closed {
		c.r.setReadDeadlineLocked(t)
		c.w.setWriteDeadlineLocked(t)
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if closed {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: nil, Addr: c.sourceAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetReadDeadline sets the deadline for future and pending [PipeConn.Read]
// calls. After [PipeConn.Close] or [PipeConn.Reset], it leaves the deadline
// unchanged and returns a [*net.OpError] wrapping [net.ErrClosed].
func (c *PipeConn) SetReadDeadline(t time.Time) error {
	if !c.r.setReadDeadline(t) {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: nil, Addr: c.sourceAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetWriteDeadline sets the deadline for future and pending [PipeConn.Write]
// calls. After [PipeConn.Close] or [PipeConn.Reset], it leaves the deadline
// unchanged and returns a [*net.OpError] wrapping [net.ErrClosed].
func (c *PipeConn) SetWriteDeadline(t time.Time) error {
	if !c.w.setWriteDeadline(t) {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: nil, Addr: c.sourceAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetReadBufferSize dynamically adjusts the inbound read buffer capacity in
// bytes. Negative values remove the limit; zero blocks peer writes until
// increased. Shrinking preserves already-buffered unread bytes and applies
// backpressure until drained below size; growing wakes blocked peer writers.
// SetReadBufferSize always returns nil.
func (c *PipeConn) SetReadBufferSize(size int) error {
	c.r.setBufferSize(normalizeBufferSize(size))
	return nil
}

// pipeHalf carries bytes, EOF, and RST from its writer to its reader. blocked
// says that the network stops that direction. revBlocked says that it stops the
// opposite direction, which carries the reader's close and RST to the writer.
// readErr and writeErr keep the peer signal that a Read or Write already
// returned, because a later partition cannot take it back.
type pipeHalf struct {
	order           uint8
	tracker         *pairCloseTracker
	mu              lock.Mutex
	buf             bytes.Buffer
	bufMax          int
	deadBytes       int
	blocked         bool
	revBlocked      bool
	readErr         error
	writeErr        error
	readClosed      bool
	writeClosed     bool
	readConnClosed  bool
	writeConnClosed bool
	lingerZero      bool
	readReset       bool
	writeReset      bool
	readClosedCh    chan struct{}
	writeClosedCh   chan struct{}
	readable        chan struct{}
	writable        chan struct{}
	readDeadline    time.Time
	writeDeadline   time.Time
	readWake        chan struct{}
	writeWake       chan struct{}
	writeBusy       bool
	writeFree       chan struct{}
}

func newPipeHalf(bufMax int, order uint8, tracker *pairCloseTracker) *pipeHalf {
	return &pipeHalf{
		order:         order,
		tracker:       tracker,
		bufMax:        bufMax,
		readClosedCh:  make(chan struct{}),
		writeClosedCh: make(chan struct{}),
		readable:      make(chan struct{}),
		writable:      make(chan struct{}),
		readWake:      make(chan struct{}),
		writeWake:     make(chan struct{}),
		writeFree:     make(chan struct{}),
	}
}

func (h *pipeHalf) setBlocked(v, rev bool) {
	h.mu.Lock()
	h.blocked, h.revBlocked = v, rev
	if !v || !rev {
		notifyChan(&h.readWake)
		notifyChan(&h.writeWake)
	}
	if !v && !rev {
		h.deadBytes = 0
	}
	h.mu.Unlock()
}

func (h *pipeHalf) localReadErrLocked() error {
	if h.readClosed {
		return net.ErrClosed
	}
	if !h.readDeadline.IsZero() && !time.Now().Before(h.readDeadline) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (h *pipeHalf) writeErrLocked() error {
	if h.writeClosed {
		return net.ErrClosed
	}
	// A plain close shows up only as the answer to data that reached the peer,
	// so it needs both directions.
	if !h.revBlocked && h.readReset {
		h.writeErr = syscall.ECONNRESET
	} else if !h.blocked && !h.revBlocked && h.readClosed {
		h.writeErr = syscall.EPIPE
	}
	if h.writeErr != nil {
		return h.writeErr
	}
	if !h.writeDeadline.IsZero() && !time.Now().Before(h.writeDeadline) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

// noteReadReset and noteWriteReset carry an RST that one half returned to the
// other half of the same endpoint, since an RST ends both directions.
func (h *pipeHalf) noteReadReset() {
	h.mu.Lock()
	if h.readErr != syscall.ECONNRESET {
		h.readErr = syscall.ECONNRESET
		notifyChan(&h.readWake)
	}
	h.mu.Unlock()
}

func (h *pipeHalf) noteWriteReset() {
	h.mu.Lock()
	if h.writeErr != syscall.ECONNRESET {
		h.writeErr = syscall.ECONNRESET
		notifyChan(&h.writeWake)
	}
	h.mu.Unlock()
}

func (h *pipeHalf) acquireWrite() error {
	for {
		h.mu.Lock()
		if err := h.writeErrLocked(); err != nil {
			h.mu.Unlock()
			return err
		}
		if !h.writeBusy {
			h.writeBusy = true
			h.mu.Unlock()
			return nil
		}
		dl, free, wake := h.writeDeadline, h.writeFree, h.writeWake
		readClosedCh := h.readClosedCh
		if h.revBlocked || h.readClosed {
			readClosedCh = nil
		}
		h.mu.Unlock()
		waitDeadline(dl, h.writeClosedCh, readClosedCh, free, wake)
	}
}

func (h *pipeHalf) releaseWrite() {
	h.mu.Lock()
	h.writeBusy = false
	notifyChan(&h.writeFree)
	h.mu.Unlock()
}

func (h *pipeHalf) read(b []byte) (int, error) {
	for {
		h.mu.Lock()
		if err := h.localReadErrLocked(); err != nil {
			h.mu.Unlock()
			return 0, err
		}
		blocked := h.blocked
		if !blocked {
			if h.writeReset {
				h.readErr = syscall.ECONNRESET
				h.mu.Unlock()
				return 0, syscall.ECONNRESET
			}
			if h.buf.Len() > 0 {
				n, _ := h.buf.Read(b)
				if n > 0 && h.buf.Len() < h.bufMax {
					notifyChan(&h.writable)
				}
				h.mu.Unlock()
				return n, nil
			}
			if h.writeClosed {
				h.readErr = io.EOF
				h.mu.Unlock()
				return 0, io.EOF
			}
		} else if err := h.readErr; err != nil {
			h.mu.Unlock()
			return 0, err
		}
		dl, readable, wake := h.readDeadline, h.readable, h.readWake
		writeClosedCh := h.writeClosedCh
		if blocked {
			writeClosedCh = nil
			readable = nil
		}
		h.mu.Unlock()

		waitDeadline(dl, h.readClosedCh, writeClosedCh, readable, wake)
	}
}

func (h *pipeHalf) write(p []byte) (int, error) {
	if err := h.acquireWrite(); err != nil {
		return 0, err
	}
	defer h.releaseWrite()

	total := 0
	for {
		h.mu.Lock()
		if err := h.writeErrLocked(); err != nil {
			h.mu.Unlock()
			return total, err
		}
		if total == len(p) {
			h.mu.Unlock()
			return total, nil
		}
		used := h.buf.Len() + h.deadBytes
		if avail := h.bufMax - used; avail > 0 {
			chunk := min(avail, len(p)-total)
			if h.readClosed {
				h.deadBytes += chunk
				total += chunk
			} else {
				n, _ := h.buf.Write(p[total : total+chunk])
				total += n
				notifyChan(&h.readable)
			}
			if total == len(p) {
				h.mu.Unlock()
				return total, nil
			}
		}
		dl, writable, wake := h.writeDeadline, h.writable, h.writeWake
		readClosedCh := h.readClosedCh
		if h.revBlocked || h.readClosed {
			readClosedCh = nil
		}
		h.mu.Unlock()

		waitDeadline(dl, h.writeClosedCh, readClosedCh, writable, wake)
	}
}

func (h *pipeHalf) closeReadLocked() bool {
	if !h.readClosed {
		h.readClosed = true
		if h.blocked || h.revBlocked {
			h.deadBytes += h.buf.Len()
		}
		h.buf = bytes.Buffer{}
		close(h.readClosedCh)
		return h.tracker.dec()
	}
	return false
}

func (h *pipeHalf) closeRead() {
	h.mu.Lock()
	fire := h.closeReadLocked()
	h.mu.Unlock()
	if fire {
		h.tracker.fire()
	}
}

func (h *pipeHalf) closeWriteLocked() bool {
	if !h.writeClosed {
		h.writeClosed = true
		close(h.writeClosedCh)
		return h.tracker.dec()
	}
	return false
}

func (h *pipeHalf) closeWrite() {
	h.mu.Lock()
	fire := h.closeWriteLocked()
	h.mu.Unlock()
	if fire {
		h.tracker.fire()
	}
}

func (h *pipeHalf) resetReadLocked() bool {
	h.readReset = true
	if h.blocked || h.revBlocked {
		h.deadBytes += h.buf.Len()
	}
	h.buf = bytes.Buffer{}
	if !h.readClosed {
		h.readClosed = true
		close(h.readClosedCh)
		return h.tracker.dec()
	}
	// Writers no longer watch readClosedCh after an earlier close.
	notifyChan(&h.writeWake)
	return false
}

func (h *pipeHalf) resetWriteLocked() bool {
	h.writeReset = true
	h.buf = bytes.Buffer{}
	if !h.writeClosed {
		h.writeClosed = true
		close(h.writeClosedCh)
		return h.tracker.dec()
	}
	return false
}

func (h *pipeHalf) setBufferSize(size int) {
	h.mu.Lock()
	h.bufMax = size
	if h.buf.Len()+h.deadBytes < h.bufMax {
		notifyChan(&h.writable)
	}
	h.mu.Unlock()
}

func (h *pipeHalf) setReadDeadlineLocked(t time.Time) {
	h.readDeadline = t
	notifyChan(&h.readWake)
}

func (h *pipeHalf) setWriteDeadlineLocked(t time.Time) {
	h.writeDeadline = t
	notifyChan(&h.writeWake)
}

func (h *pipeHalf) setReadDeadline(t time.Time) bool {
	h.mu.Lock()
	closed := h.readConnClosed
	if !closed {
		h.setReadDeadlineLocked(t)
	}
	h.mu.Unlock()
	return !closed
}

func (h *pipeHalf) setWriteDeadline(t time.Time) bool {
	h.mu.Lock()
	closed := h.writeConnClosed
	if !closed {
		h.setWriteDeadlineLocked(t)
	}
	h.mu.Unlock()
	return !closed
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "localhost:0" }
