package wiretest

import (
	"bytes"
	"context"
	"io"
	"math"
	"math/bits"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
	"github.com/amikai/testkit/wiretest/internal/streamctl"
)

// DefaultPipeBufferSize is the default per-direction read buffer capacity in
// bytes for connections created by [NewPipePair] and [NewPipeListener].
const DefaultPipeBufferSize = 64 << 10

// FaultControl is implemented by [*StreamConn] and [*FaultConn] to provide
// live fault injection and stream control across both virtual and wrapped OS
// connections.
type FaultControl interface {
	net.Conn
	CloseRead() error
	CloseWrite() error
	Reset() error
	SetLinger(int) error
	SetReadBufferSize(int) error
	Fail(dir Direction, err error)
	Stall(dir Direction, on bool)
	DropNext(dir Direction, action DropAction)
	Fault() StreamFault
	SetFault(fault StreamFault)
}

var (
	_ net.Listener = (*PipeListener)(nil)
	_ FaultControl = (*StreamConn)(nil)
	_ FaultControl = (*FaultConn)(nil)
)

func normalizeBufferSize(size int) int {
	if size < 0 {
		return math.MaxInt
	}
	return size
}

// serializationDuration computes the time required to serialize size bytes at
// bps bytes/sec without intermediate int64 overflow.
func serializationDuration(size int, bps int64) time.Duration {
	if size <= 0 || bps <= 0 {
		return 0
	}
	b := int64(size)
	secs := b / bps
	rem := b % bps
	const maxSecs = math.MaxInt64 / int64(time.Second)
	if secs > maxSecs {
		return math.MaxInt64
	}
	hi, lo := bits.Mul64(uint64(rem), uint64(time.Second))
	remNs, _ := bits.Div64(hi, lo, uint64(bps))
	secNs := secs * int64(time.Second)
	if int64(remNs) > math.MaxInt64-secNs {
		return math.MaxInt64
	}
	return time.Duration(secNs + int64(remNs))
}

func addDurationClamped(t time.Time, d time.Duration) time.Time {
	if d <= 0 {
		return t
	}
	return t.Add(d)
}

type pendingPipeDial struct {
	srvConn  *StreamConn
	accepted chan struct{}
	ctxDone  <-chan struct{}
	claimed  bool
}

// PipeListener is an in-memory [net.Listener] whose [PipeListener.Accept] and
// [PipeListener.DialContext] methods pair callers over buffered, full-duplex
// [StreamConn] streams. [PipeListener.Accept] and [PipeListener.DialContext]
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
// [StreamConn.SetReadBufferSize] increases the limit.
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
// ([*StreamConn]) of the paired stream. After [PipeListener.Close] it returns
// [net.ErrClosed]. If the deadline set by [PipeListener.SetDeadline] expires,
// Accept returns a [*net.OpError] wrapping [os.ErrDeadlineExceeded].
func (l *PipeListener) Accept() (net.Conn, error) {
	srvConn, accepted, err := l.acceptClaim()
	if err != nil {
		return nil, err
	}
	close(accepted)
	return srvConn, nil
}

// acceptClaim claims a pending dial from l without releasing DialContext yet;
// callers must close accepted after initializing fault state and hooks.
func (l *PipeListener) acceptClaim() (*StreamConn, chan struct{}, error) {
	for {
		l.mu.Lock()
		if l.isClosed {
			l.mu.Unlock()
			return nil, nil, net.ErrClosed
		}
		dl := l.deadline
		if !dl.IsZero() && !time.Now().Before(dl) {
			l.mu.Unlock()
			return nil, nil, &net.OpError{Op: "accept", Net: "pipe", Addr: pipeAddr{}, Err: os.ErrDeadlineExceeded}
		}
		for i, pd := range l.pending {
			if chanClosed(pd.ctxDone) {
				continue
			}
			l.pending = slices.Delete(l.pending, i, i+1)
			pd.claimed = true
			l.mu.Unlock()
			return pd.srvConn, pd.accepted, nil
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
			return nil, nil, net.ErrClosed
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
// ([*StreamConn]) of a new buffered stream, ignoring network and address. The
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
		<-pd.accepted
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
func NewPipePair() (srv, cli *StreamConn) {
	return newPipePair(DefaultPipeBufferSize)
}

func newPipePair(bufSize int) (srv, cli *StreamConn) {
	return newAddressedPipePair(bufSize, bufSize, nil, nil, nil)
}

func newAddressedPipePair(srvToCliBufSize, cliToSrvBufSize int, srvAddr, cliAddr *net.TCPAddr, onBothClosed func()) (srv, cli *StreamConn) {
	tracker := newPairCloseTracker(onBothClosed)
	hSrvToCli := newPipeHalf(normalizeBufferSize(srvToCliBufSize), 0, tracker)
	hCliToSrv := newPipeHalf(normalizeBufferSize(cliToSrvBufSize), 1, tracker)
	var netName string
	if srvAddr != nil || cliAddr != nil {
		netName = "tcp"
	}
	srv = &StreamConn{
		r:          hCliToSrv,
		w:          hSrvToCli,
		netName:    netName,
		localAddr:  cloneTCPAddr(srvAddr),
		remoteAddr: cloneTCPAddr(cliAddr),
	}
	cli = &StreamConn{
		r:          hSrvToCli,
		w:          hCliToSrv,
		netName:    netName,
		localAddr:  cloneTCPAddr(cliAddr),
		remoteAddr: cloneTCPAddr(srvAddr),
	}
	hSrvToCli.txConn = srv
	hSrvToCli.rxConn = cli
	hCliToSrv.txConn = cli
	hCliToSrv.rxConn = srv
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

// StreamConn is a buffered, full-duplex in-memory [net.Conn] supporting TCP
// half-close semantics ([StreamConn.CloseRead] and [StreamConn.CloseWrite]),
// dynamic read-buffer backpressure, asynchronous inflight delay and bandwidth
// pacing, and live fault injection ([StreamConn.Fail], [StreamConn.Stall],
// [StreamConn.DropNext], [StreamConn.SetFault], and [StreamConn.Reset]).
// Concurrent [StreamConn.Read] and [StreamConn.Write] calls execute
// independently on opposite halves; concurrent [StreamConn.Write] calls
// serialize without interleaving partial chunks, and blocking waits use
// bubble-local channels and timers so they remain durably blocking under
// [testing/synctest].
type StreamConn struct {
	r, w       *pipeHalf
	netName    string
	localAddr  *net.TCPAddr
	remoteAddr *net.TCPAddr

	// epFault is guarded by lockHalves() on writes and mirrored into
	// r.rxFault / w.txFault so Read locks only r.mu and Write locks only w.mu.
	epFault     StreamFault
	transferred atomic.Int64
}

func (c *StreamConn) networkName() string {
	if c.netName != "" {
		return c.netName
	}
	return "pipe"
}

func (c *StreamConn) sourceAddr() net.Addr {
	if c.localAddr != nil {
		return cloneTCPAddr(c.localAddr)
	}
	return pipeAddr{}
}

func (c *StreamConn) destAddr() net.Addr {
	if c.remoteAddr != nil {
		return cloneTCPAddr(c.remoteAddr)
	}
	return pipeAddr{}
}

func (c *StreamConn) wrapErr(op string, err error) error {
	if err == nil || err == io.EOF || err == ErrDisconnected {
		return err
	}
	switch err {
	case net.ErrClosed, os.ErrDeadlineExceeded, syscall.ECONNRESET, syscall.EPIPE:
		return &net.OpError{Op: op, Net: c.networkName(), Source: c.sourceAddr(), Addr: c.destAddr(), Err: err}
	default:
		return err
	}
}

// Read reads from the connection's inbound half, draining any ready or inflight
// bytes written before peer [StreamConn.CloseWrite] or [StreamConn.Close]
// before returning [io.EOF]. If the peer aborted the connection with
// [StreamConn.Reset], unread buffered and inflight bytes are discarded and Read
// returns [syscall.ECONNRESET]. Error checks prioritize local read close
// ([net.ErrClosed] or [ErrDisconnected]), then an expired read deadline
// ([os.ErrDeadlineExceeded], even if unread data or peer close/reset is
// present), then local [StreamConn.Fail] / [StreamConn.Stall], then peer
// [StreamConn.Reset] ([syscall.ECONNRESET]), before reading buffered data or
// returning [io.EOF].
func (c *StreamConn) Read(b []byte) (int, error) {
	n, peerReset, err := c.r.read(c, b)
	if peerReset {
		c.w.noteWriteReset()
	}
	return n, c.wrapErr("read", err)
}

// Write writes p to the peer's inbound half, asynchronously queueing delayed or
// bandwidth-paced chunks into the half's inflight queue and returning
// immediately while buffer space remains. Write blocks only when the peer's
// read buffer (ready + inflight + dead bytes) is full or [StreamConn.Stall] is
// active, until space is drained, buffer size grows, a deadline expires, or
// either side closes. Error checks prioritize local write close
// ([net.ErrClosed] or [ErrDisconnected]), then peer [StreamConn.Reset]
// ([syscall.ECONNRESET]) or peer read close ([syscall.EPIPE]), then an expired
// write deadline ([os.ErrDeadlineExceeded]), then local [StreamConn.Fail] /
// [StreamConn.Stall]; concurrent Write calls serialize so multi-chunk writes do
// not interleave, and zero-length writes observe closed, reset, deadline, fail,
// and stall states.
func (c *StreamConn) Write(p []byte) (int, error) {
	n, peerReset, err := c.w.write(c, p)
	if peerReset {
		c.r.noteReadReset()
	}
	return n, c.wrapErr("write", err)
}

// CloseRead shuts down the reading side of the connection, discards unread
// buffered and inflight bytes, wakes blocked local readers with
// [net.ErrClosed], and wakes blocked peer writers with [syscall.EPIPE].
// CloseRead leaves the connection open for outbound writes, deadline updates,
// and [StreamConn.SetLinger], and is idempotent.
func (c *StreamConn) CloseRead() error {
	c.r.closeRead()
	return nil
}

// CloseWrite shuts down the writing side of the connection without discarding
// already-buffered or inflight peer reads, waking local writers with
// [net.ErrClosed] and allowing the peer to drain buffered and inflight data
// before observing [io.EOF]. CloseWrite leaves the connection open for inbound
// reads, deadline updates, and [StreamConn.SetLinger], and is idempotent.
func (c *StreamConn) CloseWrite() error {
	c.w.closeWrite()
	return nil
}

// Close shuts down both halves of the connection and marks the connection
// closed so subsequent [StreamConn.SetDeadline], [StreamConn.SetReadDeadline],
// [StreamConn.SetWriteDeadline], and [StreamConn.SetLinger] calls return a
// [*net.OpError] wrapping [net.ErrClosed]. If [StreamConn.SetLinger] armed a
// zero linger while at least one half remained open locally, Close aborts the
// connection like [StreamConn.Reset]. Otherwise Close performs a graceful FIN
// close, discarding unread local inbound bytes while preserving
// already-delivered and inflight outbound bytes for the peer to drain before
// [io.EOF]. Close is idempotent and always returns nil.
func (c *StreamConn) Close() error {
	fire := false
	first, second := c.lockHalves()
	c.r.readConnState = connLifeClosed
	c.w.writeConnState = connLifeClosed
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

func (c *StreamConn) lockHalves() (first, second *pipeHalf) {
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
// and inflight unread bytes in both directions, and wakes peer
// [StreamConn.Read] and [StreamConn.Write] calls with [syscall.ECONNRESET]
// instead of [io.EOF] or [syscall.EPIPE]. After [StreamConn.Close], or once
// both halves are closed locally, Reset leaves half buffers and peer signals
// unchanged (so the peer can still drain bytes written before the close) while
// still marking the local endpoint closed for subsequent deadline and linger
// setters. Reset is idempotent and always returns nil.
func (c *StreamConn) Reset() error {
	fire := false
	first, second := c.lockHalves()
	c.r.readConnState = connLifeClosed
	c.w.writeConnState = connLifeClosed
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

// disconnect transitions c from open to disconnected (for DisconnectAfterBytes,
// DropClose, DropReset, and explore partial-reset). When deferResetOnInflight
// is true and c.w has inflight chunks queued, the reset marker is appended to
// c.w.inflight at lastDeliverAt so the peer drains already-sent inflight bytes
// before observing ECONNRESET.
func (c *StreamConn) disconnect(useReset, deferResetOnInflight bool) {
	fire := false
	first, second := c.lockHalves()
	if c.r.readConnState == connLifeOpen && c.w.writeConnState == connLifeOpen {
		c.r.readConnState = connLifeDisconnected
		c.w.writeConnState = connLifeDisconnected
		if !c.r.readClosed || !c.w.writeClosed {
			if useReset {
				if deferResetOnInflight && len(c.w.inflight) > 0 {
					resetAt := c.w.lastDeliverAt
					c.r.peerResetAt = resetAt
					f1 := c.r.closeReadLocked()
					c.w.inflight = append(c.w.inflight, inflightChunk{
						deliverAt: resetAt,
						reset:     true,
					})
					notifyChan(&c.w.readable)
					f2 := c.w.closeWriteLocked()
					fire = f1 || f2
				} else {
					f1 := c.r.resetReadLocked()
					f2 := c.w.resetWriteLocked()
					fire = f1 || f2
				}
			} else {
				f1 := c.r.closeReadLocked()
				f2 := c.w.closeWriteLocked()
				fire = f1 || f2
			}
		}
	}
	second.mu.Unlock()
	first.mu.Unlock()
	if fire {
		c.r.tracker.fire()
	}
}

func (c *StreamConn) LocalAddr() net.Addr  { return c.sourceAddr() }
func (c *StreamConn) RemoteAddr() net.Addr { return c.destAddr() }

// SetLinger sets the behavior of [StreamConn.Close]. If sec == 0,
// [StreamConn.Close] aborts the connection like [StreamConn.Reset], discarding
// unread buffered and inflight data in both directions and waking peer
// operations with [syscall.ECONNRESET]. If sec < 0 (the default) or sec > 0,
// [StreamConn.Close] performs a graceful FIN close so already-written outbound
// bytes remain available for the peer to drain before [io.EOF]. After
// [StreamConn.Close], [StreamConn.Reset], or an injected disconnect, SetLinger
// returns a [*net.OpError] wrapping [net.ErrClosed].
func (c *StreamConn) SetLinger(sec int) error {
	first, second := c.lockHalves()
	closed := c.r.readConnState != connLifeOpen || c.w.writeConnState != connLifeOpen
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
// to concurrent deadline setters on this connection. After [StreamConn.Close],
// [StreamConn.Reset], or an injected disconnect, it leaves deadlines unchanged
// and returns a [*net.OpError] wrapping [net.ErrClosed].
func (c *StreamConn) SetDeadline(t time.Time) error {
	first, second := c.lockHalves()
	closed := c.r.readConnState != connLifeOpen || c.w.writeConnState != connLifeOpen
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

// SetReadDeadline sets the deadline for future and pending [StreamConn.Read]
// calls. After [StreamConn.Close], [StreamConn.Reset], or an injected
// disconnect, it leaves the deadline unchanged and returns a [*net.OpError]
// wrapping [net.ErrClosed].
func (c *StreamConn) SetReadDeadline(t time.Time) error {
	if !c.r.setReadDeadline(t) {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: nil, Addr: c.sourceAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetWriteDeadline sets the deadline for future and pending [StreamConn.Write]
// calls. After [StreamConn.Close], [StreamConn.Reset], or an injected
// disconnect, it leaves the deadline unchanged and returns a [*net.OpError]
// wrapping [net.ErrClosed].
func (c *StreamConn) SetWriteDeadline(t time.Time) error {
	if !c.w.setWriteDeadline(t) {
		return &net.OpError{Op: "set", Net: c.networkName(), Source: nil, Addr: c.sourceAddr(), Err: net.ErrClosed}
	}
	return nil
}

// SetReadBufferSize dynamically adjusts the inbound read buffer capacity in
// bytes. Negative values remove the limit; zero blocks peer writes until
// increased. Shrinking preserves already-buffered and inflight unread bytes and
// applies backpressure until drained below size; growing wakes blocked peer
// writers. SetReadBufferSize always returns nil.
func (c *StreamConn) SetReadBufferSize(size int) error {
	c.r.setBufferSize(normalizeBufferSize(size))
	return nil
}

// SetFault replaces the endpoint's active [StreamFault] configuration, re-seeds
// its PRNGs, and resets its transferred byte counter. When called on a
// [Net]-backed connection, it overrides any currently drawn fault on this
// connection (including clearing it with a zero [StreamFault]) until a future
// [Net.SetLinkStreamConfig], [Net.ClearLinkStreamConfig], or
// [Net.SetStreamConfig] updates the link's physical parameters. SetFault panics
// if fault is invalid.
func (c *StreamConn) SetFault(fault StreamFault) {
	validateStreamFault(fault)
	c.applyFault(fault, true)
}

func (c *StreamConn) applyFault(fault StreamFault, explicit bool) {
	first, second := c.lockHalves()
	c.epFault = fault
	c.transferred.Store(0)

	inActive := fault.Direction.inbound()
	outActive := fault.Direction.outbound()

	if inActive && fault.active() {
		c.r.rxFault = halfFaultCfg{
			active:               true,
			delay:                fault.Delay,
			jitter:               fault.Jitter,
			tailRate:             fault.TailRate,
			tailDelay:            fault.TailDelay,
			bandwidth:            fault.Bandwidth,
			maxSegment:           fault.MaxSegment,
			disconnectAfterBytes: fault.DisconnectAfterBytes,
			resetOnDisconnect:    fault.ResetOnDisconnect,
			rng:                  newRNG(fault.Seed, 0),
		}
	} else {
		c.r.rxFault = halfFaultCfg{}
	}
	if outActive && fault.active() {
		c.w.txFault = halfFaultCfg{
			active:               true,
			delay:                fault.Delay,
			jitter:               fault.Jitter,
			tailRate:             fault.TailRate,
			tailDelay:            fault.TailDelay,
			bandwidth:            fault.Bandwidth,
			maxSegment:           fault.MaxSegment,
			disconnectAfterBytes: fault.DisconnectAfterBytes,
			resetOnDisconnect:    fault.ResetOnDisconnect,
			rng:                  newRNG(fault.Seed, 1),
		}
	} else {
		c.w.txFault = halfFaultCfg{}
	}
	if explicit {
		// Suppress link-level physical & one-shot faults on both halves so
		// single-direction SetFault replaces any Net-drawn faults on the
		// opposite direction as well, until a later Net config change.
		c.r.linkPhysSuppressed = true
		c.r.linkOneShotSuppressed = true
		c.w.linkPhysSuppressed = true
		c.w.linkOneShotSuppressed = true
	}
	second.mu.Unlock()
	first.mu.Unlock()
}

// initAcceptedFault initializes c's endpoint fault from a listener accept draw
// without suppressing future live Net.SetLinkStreamConfig updates.
func (c *StreamConn) initAcceptedFault(fault StreamFault, linkDriven bool) {
	first, second := c.lockHalves()
	c.epFault = fault
	c.transferred.Store(0)

	inActive := fault.Direction.inbound()
	outActive := fault.Direction.outbound()
	inDelay := fault.Delay
	inJitter := fault.Jitter
	inTailRate := fault.TailRate
	inTailDelay := fault.TailDelay
	inBW := fault.Bandwidth
	outDelay := fault.Delay
	outJitter := fault.Jitter
	outTailRate := fault.TailRate
	outTailDelay := fault.TailDelay
	outBW := fault.Bandwidth
	if linkDriven {
		// On Net-backed streams, continuous physical timing comes from each
		// pipeHalf's live linkPhys so SetLinkStreamConfig takes effect
		// immediately without double-delaying. Keep one-shot segmentation and
		// disconnect thresholds on the endpoint fault.
		inDelay, inJitter, inTailRate, inTailDelay, inBW = 0, 0, 0, 0, 0
		outDelay, outJitter, outTailRate, outTailDelay, outBW = 0, 0, 0, 0, 0
	}

	if inActive && (inDelay > 0 || inJitter > 0 || (inTailRate > 0 && inTailDelay > 0) || inBW > 0 || fault.MaxSegment > 0 || fault.DisconnectAfterBytes > 0) {
		c.r.rxFault = halfFaultCfg{
			active:               true,
			delay:                inDelay,
			jitter:               inJitter,
			tailRate:             inTailRate,
			tailDelay:            inTailDelay,
			bandwidth:            inBW,
			maxSegment:           fault.MaxSegment,
			disconnectAfterBytes: fault.DisconnectAfterBytes,
			resetOnDisconnect:    fault.ResetOnDisconnect,
			rng:                  newRNG(fault.Seed, 0),
		}
	} else {
		c.r.rxFault = halfFaultCfg{}
	}
	if outActive && (outDelay > 0 || outJitter > 0 || (outTailRate > 0 && outTailDelay > 0) || outBW > 0 || fault.MaxSegment > 0 || fault.DisconnectAfterBytes > 0) {
		c.w.txFault = halfFaultCfg{
			active:               true,
			delay:                outDelay,
			jitter:               outJitter,
			tailRate:             outTailRate,
			tailDelay:            outTailDelay,
			bandwidth:            outBW,
			maxSegment:           fault.MaxSegment,
			disconnectAfterBytes: fault.DisconnectAfterBytes,
			resetOnDisconnect:    fault.ResetOnDisconnect,
			rng:                  newRNG(fault.Seed, 1),
		}
	} else {
		c.w.txFault = halfFaultCfg{}
	}
	second.mu.Unlock()
	first.mu.Unlock()
}

// Fault returns a copy of the active [StreamFault] configuration.
func (c *StreamConn) Fault() StreamFault {
	first, second := c.lockHalves()
	f := c.epFault
	second.mu.Unlock()
	first.mu.Unlock()
	return f
}

// Fail sets dir to return err immediately on subsequent reads or writes until
// cleared with a nil error or replaced by [StreamConn.Stall]. Passing nil
// restores normal traffic (clearing either a failure error or a stall) and
// wakes any stalled operations in dir. Closed connections and expired deadlines
// still take precedence over the injected error. Fail panics if dir is invalid.
func (c *StreamConn) Fail(dir Direction, err error) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	mode := dirModeOpen
	if err != nil {
		mode = dirModeFail
	}
	first, second := c.lockHalves()
	if dir.inbound() {
		if c.r.rxCtrl.mode != mode || err != nil {
			c.r.rxCtrl.mode = mode
			c.r.rxCtrl.err = err
			notifyChan(&c.r.readWake)
		}
	}
	if dir.outbound() {
		if c.w.txCtrl.mode != mode || err != nil {
			c.w.txCtrl.mode = mode
			c.w.txCtrl.err = err
			notifyChan(&c.w.writeWake)
		}
	}
	second.mu.Unlock()
	first.mu.Unlock()
}

// Stall blocks subsequent reads or writes in dir until cleared with on=false,
// replaced by [StreamConn.Fail], interrupted by the direction's deadline, or
// woken by closing or resetting the connection. The other direction continues
// normally. Calling Stall(dir, false) clears an active stall without clearing
// an injected [StreamConn.Fail] error. Stall panics if dir is invalid.
func (c *StreamConn) Stall(dir Direction, on bool) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	first, second := c.lockHalves()
	if dir.inbound() {
		changed := false
		if on {
			if c.r.rxCtrl.mode != dirModeStall || c.r.rxCtrl.err != nil {
				c.r.rxCtrl.mode = dirModeStall
				c.r.rxCtrl.err = nil
				changed = true
			}
		} else if c.r.rxCtrl.mode == dirModeStall {
			c.r.rxCtrl.mode = dirModeOpen
			changed = true
		}
		if changed {
			notifyChan(&c.r.readWake)
		}
	}
	if dir.outbound() {
		changed := false
		if on {
			if c.w.txCtrl.mode != dirModeStall || c.w.txCtrl.err != nil {
				c.w.txCtrl.mode = dirModeStall
				c.w.txCtrl.err = nil
				changed = true
			}
		} else if c.w.txCtrl.mode == dirModeStall {
			c.w.txCtrl.mode = dirModeOpen
			changed = true
		}
		if changed {
			notifyChan(&c.w.writeWake)
		}
	}
	second.mu.Unlock()
	first.mu.Unlock()
}

// DropNext arms a one-shot drop for the next non-empty transfer in dir. With
// [DirBoth], inbound and outbound drops arm independently. Passing [DropNone]
// disarms dir. DropNext panics if dir or action is invalid.
func (c *StreamConn) DropNext(dir Direction, action DropAction) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	if !action.valid() {
		panic("wiretest: invalid DropAction")
	}
	first, second := c.lockHalves()
	if dir.inbound() {
		c.r.rxCtrl.setDrop(action, nil)
	}
	if dir.outbound() {
		c.w.txCtrl.setDrop(action, nil)
	}
	second.mu.Unlock()
	first.mu.Unlock()
}

type connLifeState uint8

const (
	connLifeOpen connLifeState = iota
	connLifeClosed
	connLifeDisconnected
)

type linkStreamPhys struct {
	minDelay       time.Duration
	maxDelay       time.Duration
	maxJitter      time.Duration
	tailRate       float64
	tailDelay      time.Duration
	bandwidth      int64
	readBufferSize int
}

func linkPhysFromConfig(cfg StreamConfig) linkStreamPhys {
	return linkStreamPhys{
		minDelay:       cfg.MinDelay,
		maxDelay:       cfg.MaxDelay,
		maxJitter:      cfg.MaxJitter,
		tailRate:       cfg.TailRate,
		tailDelay:      cfg.TailDelay,
		bandwidth:      cfg.Bandwidth,
		readBufferSize: cfg.ReadBufferSize,
	}
}

type inflightChunk struct {
	data      []byte
	deliverAt time.Time
	reset     bool
}

type halfFaultCfg struct {
	active               bool
	delay                time.Duration
	jitter               time.Duration
	tailRate             float64
	tailDelay            time.Duration
	bandwidth            int64
	maxSegment           int
	disconnectAfterBytes int64
	resetOnDisconnect    bool
	rng                  *rand.Rand
}

// pipeHalf carries bytes, EOF, and RST from its writer to its reader. blocked
// says that the network stops that direction. revBlocked says that it stops the
// opposite direction, which carries the reader's close and RST to the writer.
// readErr and writeErr keep the peer signal that a Read or Write already
// returned, because a later partition cannot take it back.
type pipeHalf struct {
	order          uint8
	tracker        *pairCloseTracker
	txConn         *StreamConn
	rxConn         *StreamConn
	mu             lock.Mutex
	buf            bytes.Buffer
	bufMax         int
	inflight       []inflightChunk
	inflightBytes  int
	txBusyUntil    time.Time
	lastDeliverAt  time.Time
	deadBytes      int
	blocked        bool
	revBlocked     bool
	readErr        error
	writeErr       error
	readClosed     bool
	writeClosed    bool
	readConnState  connLifeState
	writeConnState connLifeState
	lingerZero     bool
	readReset      bool
	writeReset     bool
	peerResetAt    time.Time
	readClosedCh   chan struct{}
	writeClosedCh  chan struct{}
	readable       chan struct{}
	writable       chan struct{}
	readDeadline   time.Time
	writeDeadline  time.Time
	readWake       chan struct{}
	writeWake      chan struct{}
	writeBusy      bool
	writeFree      chan struct{}

	// Live endpoint controls for the reader (rxCtrl) and writer (txCtrl).
	rxCtrl dirFault
	txCtrl dirFault

	// Explicit endpoint StreamFault mirrors (set under lockHalves).
	rxFault halfFaultCfg
	txFault halfFaultCfg

	// Continuous physical link parameters pushed live by Net under
	// Net.mu -> pipeHalf.mu.
	hasLinkPhys        bool
	lastNetPhys        linkStreamPhys
	linkPhysSuppressed bool
	linkDelay          time.Duration
	linkJitter         time.Duration
	linkTailRate       float64
	linkTailDelay      time.Duration
	linkBandwidth      int64
	linkRNG            *rand.Rand

	// Per-half one-shot link faults for asymmetric SetLinkStreamConfig
	// overrides (drawn once at dial/accept, never reset by live updates).
	linkOneShotSuppressed bool
	linkMaxSegment        int
	linkDiscBytes         int64
	linkDiscReset         bool
	linkDiscTransferred   int64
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

func (h *pipeHalf) initLinkRNG(seed uint64) {
	h.mu.Lock()
	h.linkRNG = newRNG(seed, uint64(h.order))
	h.mu.Unlock()
}

type drawnLinkPhys struct {
	delay     time.Duration
	jitter    time.Duration
	tailRate  float64
	tailDelay time.Duration
	bandwidth int64
}

func (f *halfFaultCfg) clearPhys() {
	f.delay = 0
	f.jitter = 0
	f.tailRate = 0
	f.tailDelay = 0
	f.bandwidth = 0
	f.active = f.active && (f.maxSegment > 0 || f.disconnectAfterBytes > 0)
}

// setLinkPhys updates the continuous physical link parameters on h under
// Net.mu -> pipeHalf.mu. Unchanged configs are a no-op so PRNG state and
// explicit endpoint overrides stay intact across SetPartition/Hold/Heal calls.
func (h *pipeHalf) setLinkPhys(phys linkStreamPhys, initial bool) drawnLinkPhys {
	h.mu.Lock()
	if !initial && h.hasLinkPhys && h.lastNetPhys == phys {
		res := drawnLinkPhys{
			delay:     h.linkDelay,
			jitter:    h.linkJitter,
			tailRate:  h.linkTailRate,
			tailDelay: h.linkTailDelay,
			bandwidth: h.linkBandwidth,
		}
		h.mu.Unlock()
		return res
	}
	prevBuf := h.lastNetPhys.readBufferSize
	h.hasLinkPhys = true
	h.lastNetPhys = phys
	if !initial {
		h.linkPhysSuppressed = false
		// Clear any explicit SetFault physical timing so live Net physical
		// updates cleanly replace it instead of summing or blocking heal.
		h.txFault.clearPhys()
		h.rxFault.clearPhys()
	}

	// Draw base delay and jitter for this physical config.
	if h.linkRNG == nil {
		h.linkRNG = newRNG(0, uint64(h.order))
	}
	minD := phys.minDelay
	maxD := max(phys.maxDelay, minD)
	delay := minD
	if span := maxD - minD; span > 0 {
		delay += drawDurationInclusive(h.linkRNG, span)
	}
	var jitter time.Duration
	if phys.maxJitter > 0 {
		jitter = drawDurationInclusive(h.linkRNG, phys.maxJitter)
		if jitter > 0 && delay > math.MaxInt64-(jitter-1) {
			jitter = 0
		}
	}
	tailDelay := phys.tailDelay
	if phys.tailRate > 0 && tailDelay > 0 {
		maxBase := delay
		if jitter > 0 {
			maxBase += jitter - 1
		}
		if maxBase == math.MaxInt64 {
			tailDelay = 0
		} else if tailDelay > math.MaxInt64-maxBase {
			tailDelay = math.MaxInt64 - maxBase
		}
	}
	h.linkDelay = delay
	h.linkJitter = jitter
	h.linkTailRate = phys.tailRate
	h.linkTailDelay = tailDelay
	h.linkBandwidth = phys.bandwidth

	if !initial && phys.readBufferSize != prevBuf {
		newMax := DefaultPipeBufferSize
		if phys.readBufferSize != 0 {
			newMax = normalizeBufferSize(phys.readBufferSize)
		}
		h.bufMax = newMax
		if h.buf.Len()+h.inflightBytes+h.deadBytes < h.bufMax {
			notifyChan(&h.writable)
		}
	}
	res := drawnLinkPhys{
		delay:     h.linkDelay,
		jitter:    h.linkJitter,
		tailRate:  h.linkTailRate,
		tailDelay: h.linkTailDelay,
		bandwidth: h.linkBandwidth,
	}
	h.mu.Unlock()
	return res
}

func (h *pipeHalf) initLinkPhysFromDrawn(phys linkStreamPhys, delay, jitter, tailDelay time.Duration, seed uint64) {
	h.mu.Lock()
	h.hasLinkPhys = true
	h.lastNetPhys = phys
	h.linkPhysSuppressed = false
	h.linkDelay = delay
	h.linkJitter = jitter
	h.linkTailRate = phys.tailRate
	h.linkTailDelay = tailDelay
	h.linkBandwidth = phys.bandwidth
	h.linkRNG = newRNG(seed, uint64(h.order))
	h.mu.Unlock()
}

func (h *pipeHalf) setLinkOneShot(maxSeg int, discBytes int64, discReset bool) {
	h.mu.Lock()
	h.linkMaxSegment = maxSeg
	h.linkDiscBytes = discBytes
	h.linkDiscReset = discReset
	h.linkDiscTransferred = 0
	h.mu.Unlock()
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
		if h.buf.Len()+h.inflightBytes < h.bufMax {
			notifyChan(&h.writable)
		}
	}
	h.mu.Unlock()
}

func (h *pipeHalf) localReadErrLocked() error {
	if h.readConnState == connLifeDisconnected {
		return ErrDisconnected
	}
	if h.readClosed {
		return net.ErrClosed
	}
	if !h.readDeadline.IsZero() && !time.Now().Before(h.readDeadline) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (h *pipeHalf) writeErrLocked() error {
	if h.writeConnState == connLifeDisconnected {
		return ErrDisconnected
	}
	if h.writeClosed {
		return net.ErrClosed
	}
	if !h.peerResetAt.IsZero() {
		if time.Now().Before(h.peerResetAt) {
			if h.writeErr != nil {
				return h.writeErr
			}
			if !h.writeDeadline.IsZero() && !time.Now().Before(h.writeDeadline) {
				return os.ErrDeadlineExceeded
			}
			return nil
		}
		h.peerResetAt = time.Time{}
		h.readReset = true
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
		peerResetAt := h.peerResetAt
		readClosedCh := h.readClosedCh
		if h.revBlocked || h.readClosed {
			readClosedCh = nil
		}
		h.mu.Unlock()
		waitTarget := dl
		if !peerResetAt.IsZero() && (waitTarget.IsZero() || peerResetAt.Before(waitTarget)) {
			waitTarget = peerResetAt
		}
		waitDeadline(waitTarget, h.writeClosedCh, readClosedCh, free, wake)
	}
}

func (h *pipeHalf) releaseWrite() {
	h.mu.Lock()
	h.writeBusy = false
	notifyChan(&h.writeFree)
	h.mu.Unlock()
}

// flushDueLocked promotes all inflight chunks whose deliverAt <= now into
// h.buf. When a due disconnect reset marker is reached, it discards h.buf and
// marks h.writeReset so subsequent reads observe syscall.ECONNRESET.
func (h *pipeHalf) flushDueLocked(now time.Time) {
	i := 0
	for i < len(h.inflight) && !h.inflight[i].deliverAt.After(now) {
		ch := h.inflight[i]
		if ch.reset {
			h.buf = bytes.Buffer{}
			h.writeReset = true
			i++
			break
		}
		if len(ch.data) > 0 {
			_, _ = h.buf.Write(ch.data)
			h.inflightBytes -= len(ch.data)
		}
		i++
	}
	if i > 0 {
		clear(h.inflight[:i])
		h.inflight = h.inflight[i:]
		if len(h.inflight) == 0 {
			h.inflight = nil
		}
	}
}

// scheduleChunkLocked computes the sender serialization completion time
// (txBusyUntil) and receiver FIFO arrival time (lastDeliverAt) for a chunk.
func (h *pipeHalf) scheduleChunkLocked(now time.Time, chunkLen int, propDelay time.Duration, bps int64) time.Time {
	txDur := serializationDuration(chunkLen, bps)
	departAt := now
	if h.txBusyUntil.After(departAt) {
		departAt = h.txBusyUntil
	}
	departAt = addDurationClamped(departAt, txDur)
	h.txBusyUntil = departAt

	deliverAt := addDurationClamped(departAt, propDelay)
	if h.lastDeliverAt.After(deliverAt) {
		deliverAt = h.lastDeliverAt
	}
	h.lastDeliverAt = deliverAt
	return deliverAt
}

func (h *pipeHalf) effectiveTimingLocked() (propDelay time.Duration, bps int64) {
	// Sum active propagation delays and pick the tightest positive bandwidth
	// bottleneck across the link layer and endpoint tx/rx fault layers.
	var delay time.Duration
	addDelay := func(d time.Duration) {
		if d <= 0 {
			return
		}
		if delay > math.MaxInt64-d {
			delay = math.MaxInt64
		} else {
			delay += d
		}
	}
	applyBW := func(bw int64) {
		if bw <= 0 {
			return
		}
		if bps == 0 || bw < bps {
			bps = bw
		}
	}

	if h.hasLinkPhys && !h.linkPhysSuppressed {
		addDelay(nextDelay(h.linkRNG, h.linkDelay, h.linkJitter, h.linkTailRate, h.linkTailDelay))
		applyBW(h.linkBandwidth)
	}
	if h.txFault.active {
		addDelay(nextDelay(h.txFault.rng, h.txFault.delay, h.txFault.jitter, h.txFault.tailRate, h.txFault.tailDelay))
		applyBW(h.txFault.bandwidth)
	}
	if h.rxFault.active {
		addDelay(nextDelay(h.rxFault.rng, h.rxFault.delay, h.rxFault.jitter, h.rxFault.tailRate, h.rxFault.tailDelay))
		applyBW(h.rxFault.bandwidth)
	}
	return delay, bps
}

func (h *pipeHalf) txMaxSegLocked() int {
	seg := 0
	if !h.linkOneShotSuppressed && h.linkMaxSegment > 0 {
		seg = h.linkMaxSegment
	}
	if h.txFault.active && h.txFault.maxSegment > 0 {
		if seg == 0 || h.txFault.maxSegment < seg {
			seg = h.txFault.maxSegment
		}
	}
	if h.rxFault.active && h.rxFault.maxSegment > 0 {
		if seg == 0 || h.rxFault.maxSegment < seg {
			seg = h.rxFault.maxSegment
		}
	}
	return seg
}

func (h *pipeHalf) rxMaxSegLocked() int {
	seg := 0
	if !h.linkOneShotSuppressed && h.linkMaxSegment > 0 {
		seg = h.linkMaxSegment
	}
	if h.rxFault.active && h.rxFault.maxSegment > 0 {
		if seg == 0 || h.rxFault.maxSegment < seg {
			seg = h.rxFault.maxSegment
		}
	}
	return seg
}

func (h *pipeHalf) read(c *StreamConn, b []byte) (int, bool, error) {
	for {
		h.mu.Lock()
		if err := h.localReadErrLocked(); err != nil {
			h.mu.Unlock()
			return 0, false, err
		}
		if h.rxCtrl.mode == dirModeFail {
			err := h.rxCtrl.err
			h.mu.Unlock()
			return 0, false, err
		}
		if h.rxCtrl.mode == dirModeStall {
			dl, wake := h.readDeadline, h.readWake
			closedCh := h.readClosedCh
			h.mu.Unlock()
			waitDeadline(dl, closedCh, wake, nil, nil)
			continue
		}

		blocked := h.blocked
		var nextDeliver time.Time
		if !blocked {
			if h.writeReset {
				h.readErr = syscall.ECONNRESET
				h.mu.Unlock()
				return 0, true, syscall.ECONNRESET
			}
			if err := h.readErr; err != nil {
				h.mu.Unlock()
				return 0, err == syscall.ECONNRESET, err
			}
			h.flushDueLocked(time.Now())
			if h.writeReset {
				h.readErr = syscall.ECONNRESET
				h.mu.Unlock()
				return 0, true, syscall.ECONNRESET
			}
			if h.buf.Len() > 0 {
				if h.rxCtrl.drop != DropNone && len(b) > 0 {
					action := h.rxCtrl.drop
					h.rxCtrl.drop = DropNone
					h.rxCtrl.markDropConsumed()
					discard := min(len(b), h.buf.Len())
					h.buf.Next(discard)
					if h.buf.Len()+h.inflightBytes+h.deadBytes < h.bufMax {
						notifyChan(&h.writable)
					}
					h.mu.Unlock()
					if action == DropSilent {
						continue
					}
					c.disconnect(action == DropReset, false)
					if action == DropReset {
						return 0, false, syscall.ECONNRESET
					}
					return 0, false, io.EOF
				}
				readSlice := b
				if len(readSlice) > 0 {
					if maxSeg := h.rxMaxSegLocked(); maxSeg > 0 && len(readSlice) > maxSeg {
						readSlice = readSlice[:maxSeg]
					}
					if h.rxFault.active && h.rxFault.disconnectAfterBytes > 0 {
						rem := h.rxFault.disconnectAfterBytes - c.transferred.Load()
						if rem <= 0 {
							discReset := h.rxFault.resetOnDisconnect
							h.mu.Unlock()
							c.disconnect(discReset, false)
							return 0, false, ErrDisconnected
						}
						if int64(len(readSlice)) > rem {
							readSlice = readSlice[:int(rem)]
						}
					}
				}
				n, _ := h.buf.Read(readSlice)
				if n > 0 && h.buf.Len()+h.inflightBytes+h.deadBytes < h.bufMax {
					notifyChan(&h.writable)
				}
				var triggerDisc, discReset bool
				if n > 0 && h.rxFault.active && h.rxFault.disconnectAfterBytes > 0 {
					if c.transferred.Add(int64(n)) >= h.rxFault.disconnectAfterBytes {
						triggerDisc = true
						discReset = h.rxFault.resetOnDisconnect
					}
				}
				h.mu.Unlock()
				if triggerDisc {
					c.disconnect(discReset, false)
				}
				return n, false, nil
			}
			if len(h.inflight) > 0 {
				nextDeliver = h.inflight[0].deliverAt
			} else if h.writeClosed {
				h.readErr = io.EOF
				h.mu.Unlock()
				return 0, false, io.EOF
			}
		} else if err := h.readErr; err != nil {
			h.mu.Unlock()
			return 0, err == syscall.ECONNRESET, err
		}

		dl, readable, wake := h.readDeadline, h.readable, h.readWake
		writeClosedCh := h.writeClosedCh
		if blocked {
			writeClosedCh = nil
			readable = nil
		} else if h.writeClosed && len(h.inflight) > 0 {
			// writeClosedCh is already closed while inflight chunks remain;
			// disable it so select sleeps until nextDeliver instead of spinning
			// and freezing the testing/synctest clock.
			writeClosedCh = nil
		}
		h.mu.Unlock()

		waitTarget := dl
		if !nextDeliver.IsZero() && (waitTarget.IsZero() || nextDeliver.Before(waitTarget)) {
			waitTarget = nextDeliver
		}
		waitDeadline(waitTarget, h.readClosedCh, writeClosedCh, readable, wake)
	}
}

func (h *pipeHalf) write(c *StreamConn, p []byte) (int, bool, error) {
	if err := h.acquireWrite(); err != nil {
		return 0, err == syscall.ECONNRESET, err
	}
	defer h.releaseWrite()

	total := 0
	for {
		h.mu.Lock()
		if err := h.writeErrLocked(); err != nil {
			h.mu.Unlock()
			return total, err == syscall.ECONNRESET, err
		}
		if h.txCtrl.mode == dirModeFail {
			err := h.txCtrl.err
			h.mu.Unlock()
			return total, false, err
		}
		if h.txCtrl.mode == dirModeStall {
			dl, wake := h.writeDeadline, h.writeWake
			peerResetAt := h.peerResetAt
			readClosedCh := h.readClosedCh
			if h.revBlocked || h.readClosed {
				readClosedCh = nil
			}
			h.mu.Unlock()
			waitTarget := dl
			if !peerResetAt.IsZero() && (waitTarget.IsZero() || peerResetAt.Before(waitTarget)) {
				waitTarget = peerResetAt
			}
			waitDeadline(waitTarget, h.writeClosedCh, readClosedCh, wake, nil)
			continue
		}
		remaining := len(p) - total
		if h.txCtrl.drop != DropNone && remaining > 0 {
			action := h.txCtrl.drop
			h.txCtrl.drop = DropNone
			h.txCtrl.markDropConsumed()
			h.mu.Unlock()
			if action == DropSilent {
				return len(p), false, nil
			}
			c.disconnect(action == DropReset, false)
			return total, false, ErrDisconnected
		}
		if total == len(p) {
			h.mu.Unlock()
			return total, false, nil
		}

		used := h.buf.Len() + h.inflightBytes + h.deadBytes
		if avail := h.bufMax - used; avail > 0 {
			chunk := min(avail, remaining)
			if maxSeg := h.txMaxSegLocked(); maxSeg > 0 && chunk > maxSeg {
				chunk = maxSeg
			}

			// Clamp chunk against endpoint DisconnectAfterBytes and/or per-half
			// link disconnect budget.
			if h.txFault.active && h.txFault.disconnectAfterBytes > 0 {
				rem := h.txFault.disconnectAfterBytes - c.transferred.Load()
				if rem <= 0 {
					discReset := h.txFault.resetOnDisconnect
					h.mu.Unlock()
					c.disconnect(discReset, true)
					return total, false, ErrDisconnected
				}
				if int64(chunk) > rem {
					chunk = int(rem)
				}
			}
			if !h.linkOneShotSuppressed && h.linkDiscBytes > 0 {
				rem := h.linkDiscBytes - h.linkDiscTransferred
				if rem <= 0 {
					discReset := h.linkDiscReset
					h.mu.Unlock()
					c.disconnect(discReset, true)
					return total, false, ErrDisconnected
				}
				if int64(chunk) > rem {
					chunk = int(rem)
				}
			}

			if h.readClosed {
				h.deadBytes += chunk
				total += chunk
			} else {
				now := time.Now()
				propDelay, bps := h.effectiveTimingLocked()
				deliverAt := h.scheduleChunkLocked(now, chunk, propDelay, bps)
				if !deliverAt.After(now) && len(h.inflight) == 0 {
					n, _ := h.buf.Write(p[total : total+chunk])
					total += n
				} else {
					cp := append([]byte(nil), p[total:total+chunk]...)
					h.inflight = append(h.inflight, inflightChunk{
						data:      cp,
						deliverAt: deliverAt,
					})
					h.inflightBytes += chunk
					total += chunk
				}
				notifyChan(&h.readable)
			}

			var triggerDisc, discReset bool
			if h.txFault.active && h.txFault.disconnectAfterBytes > 0 {
				if c.transferred.Add(int64(chunk)) >= h.txFault.disconnectAfterBytes {
					triggerDisc = true
					discReset = h.txFault.resetOnDisconnect
				}
			}
			if !h.linkOneShotSuppressed && h.linkDiscBytes > 0 {
				h.linkDiscTransferred += int64(chunk)
				if h.linkDiscTransferred >= h.linkDiscBytes {
					triggerDisc = true
					if h.linkDiscReset {
						discReset = true
					}
				}
			}

			if triggerDisc {
				h.mu.Unlock()
				c.disconnect(discReset, true)
				if total == len(p) {
					return total, false, nil
				}
				continue
			}
			if total == len(p) {
				h.mu.Unlock()
				return total, false, nil
			}
			// More bytes remain and space may still be available for the next
			// segment chunk; re-enter the loop without blocking.
			if avail > chunk {
				h.mu.Unlock()
				continue
			}
		}

		dl, writable, wake := h.writeDeadline, h.writable, h.writeWake
		peerResetAt := h.peerResetAt
		readClosedCh := h.readClosedCh
		if h.revBlocked || h.readClosed {
			readClosedCh = nil
		}
		h.mu.Unlock()

		waitTarget := dl
		if !peerResetAt.IsZero() && (waitTarget.IsZero() || peerResetAt.Before(waitTarget)) {
			waitTarget = peerResetAt
		}
		waitDeadline(waitTarget, h.writeClosedCh, readClosedCh, writable, wake)
	}
}

func (h *pipeHalf) closeReadLocked() bool {
	if !h.readClosed {
		h.readClosed = true
		if h.blocked || h.revBlocked {
			h.deadBytes += h.buf.Len() + h.inflightBytes
		}
		h.buf = bytes.Buffer{}
		h.inflight = nil
		h.inflightBytes = 0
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
		h.deadBytes += h.buf.Len() + h.inflightBytes
	}
	h.buf = bytes.Buffer{}
	h.inflight = nil
	h.inflightBytes = 0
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
	h.inflight = nil
	h.inflightBytes = 0
	if !h.writeClosed {
		h.writeClosed = true
		close(h.writeClosedCh)
		return h.tracker.dec()
	}
	// Readers waiting on inflight chunks after an earlier CloseWrite do not
	// watch writeClosedCh, so wake them explicitly.
	notifyChan(&h.readWake)
	return false
}

func (h *pipeHalf) setBufferSize(size int) {
	h.mu.Lock()
	h.bufMax = size
	if h.buf.Len()+h.inflightBytes+h.deadBytes < h.bufMax {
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
	closed := h.readConnState != connLifeOpen
	if !closed {
		h.setReadDeadlineLocked(t)
	}
	h.mu.Unlock()
	return !closed
}

func (h *pipeHalf) setWriteDeadline(t time.Time) bool {
	h.mu.Lock()
	closed := h.writeConnState != connLifeOpen
	if !closed {
		h.setWriteDeadlineLocked(t)
	}
	h.mu.Unlock()
	return !closed
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "localhost:0" }

func toStreamGateState(st connLifeState) streamctl.GateState {
	switch st {
	case connLifeClosed:
		return streamctl.GateClosed
	case connLifeDisconnected:
		return streamctl.GateDisconnected
	default:
		return streamctl.GateOpen
	}
}

type streamConnBackend struct {
	c *StreamConn
}

func (b streamConnBackend) Key() any { return b.c }

func (b streamConnBackend) Inspect() streamctl.Snapshot {
	first, second := b.c.lockHalves()
	gate := b.c.r.readConnState
	if gate == connLifeOpen {
		gate = b.c.w.writeConnState
	}
	snap := streamctl.Snapshot{
		Gate: toStreamGateState(gate),
		Read: streamctl.DirSnapshot{
			Closed:      b.c.r.readClosed,
			ClosedCh:    b.c.r.readClosedCh,
			Failing:     b.c.r.rxCtrl.mode == dirModeFail,
			FailErr:     b.c.r.rxCtrl.err,
			Stalled:     b.c.r.rxCtrl.mode == dirModeStall,
			PendingDrop: uint8(b.c.r.rxCtrl.drop),
			Deadline:    b.c.r.readDeadline,
			Wake:        b.c.r.readWake,
		},
		Write: streamctl.DirSnapshot{
			Closed:      b.c.w.writeClosed,
			ClosedCh:    b.c.w.writeClosedCh,
			Failing:     b.c.w.txCtrl.mode == dirModeFail,
			FailErr:     b.c.w.txCtrl.err,
			Stalled:     b.c.w.txCtrl.mode == dirModeStall,
			PendingDrop: uint8(b.c.w.txCtrl.drop),
			Deadline:    b.c.w.writeDeadline,
			Wake:        b.c.w.writeWake,
		},
	}
	second.mu.Unlock()
	first.mu.Unlock()
	return snap
}

func (b streamConnBackend) TakeOutboundDrop(expected uint8) bool {
	b.c.w.mu.Lock()
	matched := expected != 0 && b.c.w.txCtrl.drop == DropAction(expected)
	if matched {
		b.c.w.txCtrl.setDrop(DropNone, nil)
	}
	b.c.w.mu.Unlock()
	return matched
}

func (b streamConnBackend) ArmDrop(isRead bool, action uint8) (uint64, *atomic.Bool) {
	act := DropAction(action)
	if !act.valid() {
		panic("wiretest: invalid DropAction")
	}
	consumed := new(atomic.Bool)
	if isRead {
		b.c.r.mu.Lock()
		token := b.c.r.rxCtrl.setDrop(act, consumed)
		b.c.r.mu.Unlock()
		return token, consumed
	}
	b.c.w.mu.Lock()
	token := b.c.w.txCtrl.setDrop(act, consumed)
	b.c.w.mu.Unlock()
	return token, consumed
}

func (b streamConnBackend) ClearDropIfToken(isRead bool, token uint64) {
	if token == 0 {
		return
	}
	if isRead {
		b.c.r.mu.Lock()
		if b.c.r.rxCtrl.dropToken == token {
			b.c.r.rxCtrl.setDrop(DropNone, nil)
		}
		b.c.r.mu.Unlock()
		return
	}
	b.c.w.mu.Lock()
	if b.c.w.txCtrl.dropToken == token {
		b.c.w.txCtrl.setDrop(DropNone, nil)
	}
	b.c.w.mu.Unlock()
}

func (b streamConnBackend) DisconnectReset() error {
	b.c.disconnect(true, false)
	return nil
}
