package wiretest

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest/internal/core"
	"github.com/amikai/antlion/wiretest/internal/streamctl"
)

// DefaultPipeBufferSize is the default per-direction receive buffer capacity
// sentinel for [StreamConn] pairs: -1 (unlimited, matching Go stdlib's
// synctestNetPipe). Set a positive size via [StreamConn.SetReadBufferSize],
// [PipeListener.SetReadBufferSize], or [StreamConfig.ReadBufferSize] to opt
// into deterministic backpressure.
const DefaultPipeBufferSize = core.DefaultPipeBufSize

var (
	_ net.Conn     = (*StreamConn)(nil)
	_ net.Listener = (*PipeListener)(nil)
)

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "localhost:0" }

func chanClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

type pendingPipeDial struct {
	srvConn  *StreamConn
	accepted chan struct{}
	ctxDone  <-chan struct{}
	claimed  bool
}

// PipeListener accepts zero-fault in-memory [*StreamConn] connections paired
// directly through [PipeListener.DialContext] without a [Net] switch.
type PipeListener struct {
	mu       lock.Mutex
	closed   chan struct{}
	isClosed bool
	deadline time.Time
	wake     chan struct{}
	pending  []*pendingPipeDial
	bufSize  atomic.Int64
}

// NewPipeListener returns an open [PipeListener] whose connections start with
// unlimited ([DefaultPipeBufferSize]) read buffers.
func NewPipeListener() *PipeListener {
	l := &PipeListener{
		closed: make(chan struct{}),
		wake:   make(chan struct{}),
	}
	l.bufSize.Store(int64(normalizeBufferSize(DefaultPipeBufferSize)))
	return l
}

// SetReadBufferSize sets the initial read buffer size applied to connections
// created by subsequent [PipeListener.DialContext] calls. A negative size
// removes the limit; zero blocks non-empty peer writes until grown.
func (l *PipeListener) SetReadBufferSize(size int) {
	l.bufSize.Store(int64(normalizeBufferSize(size)))
}

// SetDeadline sets the listener accept deadline. After Close, it returns
// [net.ErrClosed].
func (l *PipeListener) SetDeadline(t time.Time) error {
	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		return net.ErrClosed
	}
	l.deadline = t
	core.NotifyChan(&l.wake)
	l.mu.Unlock()
	return nil
}

// Accept waits for a [PipeListener.DialContext] call and returns the server
// [*StreamConn].
func (l *PipeListener) Accept() (net.Conn, error) {
	srvConn, accepted, err := l.acceptClaim()
	if err != nil {
		return nil, err
	}
	close(accepted)
	return srvConn, nil
}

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

// Close closes the listener and unblocks pending Accept and DialContext calls
// with [net.ErrClosed]. Already accepted connections stay open.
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

// DialContext pairs the caller with [PipeListener.Accept] over a fresh
// [*StreamConn] stream. Panics if ctx is nil.
func (l *PipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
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
	buf := int(l.bufSize.Load())
	srvConn, cliConn := newAddressedPipePair(buf, buf, pipeAddr{}, pipeAddr{}, nil)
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
	core.NotifyChan(&l.wake)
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

// StreamConn is an in-memory full-duplex stream connection returned by
// [NewPipePair], [PipeListener], and [Net]. Beyond [net.Conn], it supports
// half-close ([StreamConn.CloseRead], [StreamConn.CloseWrite]), immediate RST
// ([StreamConn.Reset]), dynamic buffer sizing ([StreamConn.SetReadBufferSize]),
// and live directional fault controls ([StreamConn.Stall], [StreamConn.Fail],
// [StreamConn.DropNext], [StreamConn.CutAfterBytes], and
// [StreamConn.SetMaxSegment]).
//
// [StreamConn.Write] defaults to an unlimited receive buffer (matching Go
// stdlib's synctestNetPipe) and buffers delayed and bandwidth-paced data in
// flight without waiting for the [testing/synctest] clock, so callers holding a
// [sync.Mutex] across Write (such as [golang.org/x/crypto/ssh] during
// handshake) or protocols like HTTP/2 do not stall. Finite receive-buffer
// backpressure is opt-in via [StreamConn.SetReadBufferSize],
// [PipeListener.SetReadBufferSize], or a positive
// [StreamConfig.ReadBufferSize]; [StreamConn.SetReadBufferSize](0) still sets
// a zero-byte cap that blocks non-empty peer writes until grown, whereas
// [StreamConfig.ReadBufferSize] == 0 selects the unlimited default. Inside
// [testing/synctest.Test], create each endpoint inside the bubble callback that
// uses it.
//
// StreamConn matches [*net.TCPConn] on deadlines, half-close draining, error
// classes, and [StreamConn.SetLinger], while omitting OS file-descriptor
// methods (File, SyscallConn). Five TCP behaviors intentionally differ from OS
// sockets for deterministic testing:
//
//   - Unlimited default receive buffer. Per-direction buffers are unbounded by
//     default; configure a positive buffer size to test backpressure. When a
//     finite cap is set, unblocked in-flight bytes do not count toward the cap
//     until their delivery time elapses.
//
//   - Local half-close errors. After [StreamConn.CloseRead], local Read calls
//     return [net.ErrClosed] instead of [io.EOF]. After
//     [StreamConn.CloseWrite], local Write calls return [net.ErrClosed] instead
//     of [syscall.EPIPE].
//
//   - First write after peer close. Once the peer closes its read half, the
//     next [StreamConn.Write] immediately returns [syscall.EPIPE] instead of
//     accepting one probe write before an asynchronous RST arrives.
//
//   - Close with unread inbound bytes. [StreamConn.Close] sends a graceful FIN
//     even when unread bytes remain buffered so previously written outbound
//     bytes still drain before [io.EOF]. Call [StreamConn.SetLinger] with 0
//     before Close, or call [StreamConn.Reset], to abort immediately with
//     [syscall.ECONNRESET].
//
//   - Zero-length Read on an empty open pipe. Read([]byte{}) or Read(nil) on
//     an empty open pipe blocks until the peer writes data, a read deadline
//     expires, or the connection closes.
type StreamConn struct {
	end         *core.PipeEnd
	peer        *StreamConn
	gate        *streamctl.Gate
	netName     string
	localAddr   net.Addr
	remoteAddr  net.Addr
	peerAborted atomic.Bool

	ctrlMu            lock.Mutex
	lingerZero        bool
	maxSeg            int
	rxCutSet          bool
	rxCutRem          int64
	rxCutReset        bool
	txCutSet          bool
	txCutRem          int64
	txCutReset        bool
	policy            StreamOutboundPolicy
	keepAliveOn       bool
	keepAliveCfg      net.KeepAliveConfig
	writeSeq          uint64
	onWriteActivity   func(seq uint64, at time.Time)
	onKeepAliveChange func(on bool, cfg net.KeepAliveConfig)
	onDisconnect      func(useReset bool)
	onReset           func()
	disconnectFired   bool
}

// NewPipePair returns a connected pair of zero-fault in-memory [*StreamConn]
// endpoints backed by unlimited ([DefaultPipeBufferSize]) buffers.
func NewPipePair() (srv, cli *StreamConn) {
	return newAddressedPipePair(DefaultPipeBufferSize, DefaultPipeBufferSize, pipeAddr{}, pipeAddr{}, nil)
}

func newAddressedPipePair(srvBuf, cliBuf int, srvAddr, cliAddr net.Addr, onBothClosed func()) (srv, cli *StreamConn) {
	srvEnd, cliEnd := core.NewPipePair(DefaultPipeBufferSize, onBothClosed)
	if srvBuf != DefaultPipeBufferSize {
		srvEnd.SetReadBufferSize(srvBuf)
	}
	if cliBuf != DefaultPipeBufferSize {
		cliEnd.SetReadBufferSize(cliBuf)
	}
	netName := "pipe"
	if srvAddr != nil && srvAddr.Network() != "" {
		netName = srvAddr.Network()
	}
	srv = &StreamConn{
		end:        srvEnd,
		netName:    netName,
		localAddr:  srvAddr,
		remoteAddr: cliAddr,
	}
	cli = &StreamConn{
		end:        cliEnd,
		netName:    netName,
		localAddr:  cliAddr,
		remoteAddr: srvAddr,
	}
	srv.peer = cli
	cli.peer = srv
	srv.gate = streamctl.NewGate(srv, true)
	cli.gate = streamctl.NewGate(cli, true)
	srv.gate.SetDisconnectResetHook(func() error { return srv.disconnect(true, true) })
	cli.gate.SetDisconnectResetHook(func() error { return cli.disconnect(true, true) })
	streamctl.Register(srv, srv.gate)
	streamctl.Register(cli, cli.gate)
	return srv, cli
}

func baseSnapFromCore(ps core.PipeSnapshot) streamctl.Snapshot {
	var st streamctl.GateState
	switch ps.State {
	case core.LifeClosed:
		st = streamctl.GateClosed
	case core.LifeDisconnected:
		st = streamctl.GateDisconnected
	case core.LifeAborted:
		st = streamctl.GateAborted
	default:
		st = streamctl.GateOpen
	}
	return streamctl.Snapshot{
		Gate:     st,
		AbortErr: ps.AbortErr,
		ClosedCh: ps.ClosedCh,
		Read: streamctl.DirSnapshot{
			Closed:   ps.Read.Closed,
			ClosedCh: ps.Read.ClosedCh,
			Deadline: ps.Read.Deadline,
			Wake:     ps.Read.Wake,
		},
		Write: streamctl.DirSnapshot{
			Closed:   ps.Write.Closed,
			ClosedCh: ps.Write.ClosedCh,
			Deadline: ps.Write.Deadline,
			Wake:     ps.Write.Wake,
		},
	}
}

func (c *StreamConn) inspectBase() streamctl.Snapshot {
	return baseSnapFromCore(c.end.Snapshot())
}

func cloneAddr(a net.Addr) net.Addr {
	switch v := a.(type) {
	case *net.TCPAddr:
		return &net.TCPAddr{IP: append(net.IP(nil), v.IP...), Port: v.Port, Zone: v.Zone}
	case *net.UDPAddr:
		return cloneUDPAddr(v)
	case *net.IPAddr:
		return &net.IPAddr{IP: append(net.IP(nil), v.IP...), Zone: v.Zone}
	default:
		return a
	}
}

// LocalAddr returns the local network address.
func (c *StreamConn) LocalAddr() net.Addr { return cloneAddr(c.localAddr) }

// RemoteAddr returns the remote network address.
func (c *StreamConn) RemoteAddr() net.Addr { return cloneAddr(c.remoteAddr) }

// SetLinger configures Close behavior. Passing sec == 0 causes [StreamConn.Close]
// on an open connection to abort the peer immediately with
// [syscall.ECONNRESET]; any non-zero sec closes cleanly with a graceful FIN.
func (c *StreamConn) SetLinger(sec int) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return c.setSockOptClosedErr()
	}
	c.ctrlMu.Lock()
	c.lingerZero = sec == 0
	c.ctrlMu.Unlock()
	return nil
}

// SetReadBufferSize dynamically resizes the inbound buffer capacity. A negative
// value removes the cap; zero blocks non-empty peer writes until grown.
// After the connection is closed, disconnected, or aborted, it returns a
// [*net.OpError] wrapping [net.ErrClosed].
func (c *StreamConn) SetReadBufferSize(size int) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return c.setSockOptClosedErr()
	}
	c.end.SetReadBufferSize(size)
	return nil
}

func (c *StreamConn) setOpClosedErr() error {
	return &net.OpError{Op: "set", Net: c.netName, Addr: cloneAddr(c.localAddr), Err: net.ErrClosed}
}

func (c *StreamConn) setSockOptClosedErr() error {
	return &net.OpError{Op: "set", Net: c.netName, Source: cloneAddr(c.localAddr), Addr: cloneAddr(c.remoteAddr), Err: net.ErrClosed}
}

// SetDeadline sets both read and write deadlines.
func (c *StreamConn) SetDeadline(t time.Time) error {
	if err := c.end.SetDeadline(t); err != nil {
		return c.setOpClosedErr()
	}
	c.gate.NotifyDeadline(true)
	c.gate.NotifyDeadline(false)
	return nil
}

// SetReadDeadline sets the read deadline.
func (c *StreamConn) SetReadDeadline(t time.Time) error {
	if err := c.end.SetReadDeadline(t); err != nil {
		return c.setOpClosedErr()
	}
	c.gate.NotifyDeadline(true)
	return nil
}

// SetWriteDeadline sets the write deadline.
func (c *StreamConn) SetWriteDeadline(t time.Time) error {
	if err := c.end.SetWriteDeadline(t); err != nil {
		return c.setOpClosedErr()
	}
	c.gate.NotifyDeadline(false)
	return nil
}

// SetKeepAlive toggles opt-in TCP keep-alive probing.
func (c *StreamConn) SetKeepAlive(keepalive bool) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return c.setSockOptClosedErr()
	}
	c.ctrlMu.Lock()
	c.keepAliveOn = keepalive
	cfg := c.keepAliveCfg
	fn := c.onKeepAliveChange
	c.ctrlMu.Unlock()
	if fn != nil {
		fn(keepalive, cfg)
	}
	return nil
}

// SetKeepAlivePeriod sets the keep-alive idle duration. Matching Go's
// (*net.TCPConn).SetKeepAlivePeriod, negative durations leave the period
// unchanged and return nil, while zero selects the default 15s idle period.
func (c *StreamConn) SetKeepAlivePeriod(d time.Duration) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return c.setSockOptClosedErr()
	}
	if d < 0 {
		return nil
	}
	c.ctrlMu.Lock()
	if d == 0 {
		c.keepAliveCfg.Idle = 15 * time.Second
	} else {
		c.keepAliveCfg.Idle = d
	}
	on := c.keepAliveOn
	cfg := c.keepAliveCfg
	fn := c.onKeepAliveChange
	c.ctrlMu.Unlock()
	if fn != nil {
		fn(on, cfg)
	}
	return nil
}

// SetKeepAliveConfig configures opt-in TCP keep-alive parameters.
func (c *StreamConn) SetKeepAliveConfig(cfg net.KeepAliveConfig) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return c.setSockOptClosedErr()
	}
	c.ctrlMu.Lock()
	c.keepAliveOn = cfg.Enable
	c.keepAliveCfg = cfg
	fn := c.onKeepAliveChange
	c.ctrlMu.Unlock()
	if fn != nil {
		fn(cfg.Enable, cfg)
	}
	return nil
}

// Fail sets dir to return err immediately on subsequent Read or Write calls
// until cleared with a nil error or replaced by [StreamConn.Stall]. Unlike
// [FaultConn.Fail], Fail wakes an already-blocked Read immediately. Passing nil
// clears any active failure or stall in dir and wakes stalled callers. Closed
// connections and expired deadlines take precedence over err. Panics if dir is
// invalid.
func (c *StreamConn) Fail(dir Direction, err error) {
	validateDirection(dir)
	if dir.includesRead() {
		c.gate.Fail(true, err)
	}
	if dir.includesWrite() {
		c.gate.Fail(false, err)
	}
}

// Stall blocks subsequent Read or Write calls in dir when on is true, until
// resumed with on == false, replaced by [StreamConn.Fail], interrupted by a
// deadline, or woken by closing or resetting the connection. Panics if dir is
// invalid.
func (c *StreamConn) Stall(dir Direction, on bool) {
	validateDirection(dir)
	if dir.includesRead() {
		c.gate.Stall(true, on)
	}
	if dir.includesWrite() {
		c.gate.Stall(false, on)
	}
}

// DropNext arms a one-shot drop action on the next non-empty transfer in dir.
// Passing [DropNone] clears any pending drop. Panics if dir or action is
// invalid.
func (c *StreamConn) DropNext(dir Direction, action DropAction) {
	validateDirection(dir)
	validateDropAction(action)
	if dir.includesRead() {
		c.gate.ArmDrop(true, uint8(action))
	}
	if dir.includesWrite() {
		c.gate.ArmDrop(false, uint8(action))
	}
}

// CutAfterBytes configures a byte threshold after which the connection
// disconnects cleanly (reset == false) or with TCP RST (reset == true). With
// [DirBoth], inbound and outbound byte budgets are tracked independently.
// Re-calling CutAfterBytes resets the remaining budget for dir; passing n == 0
// clears the cut for dir. Panics if dir is invalid or n < 0.
func (c *StreamConn) CutAfterBytes(dir Direction, n int64, reset bool) {
	validateDirection(dir)
	if n < 0 {
		panic("wiretest: negative CutAfterBytes")
	}
	c.ctrlMu.Lock()
	if dir.includesRead() {
		c.rxCutSet = n > 0
		c.rxCutRem = n
		c.rxCutReset = reset
	}
	if dir.includesWrite() {
		c.txCutSet = n > 0
		c.txCutRem = n
		c.txCutReset = reset
	}
	c.ctrlMu.Unlock()
}

// SetMaxSegment caps the bytes transferred per single Read call and splits
// outbound Write payloads internally into segments of at most n bytes while
// still returning (len(p), nil) per [io.Writer]. Passing 0 disables the cap;
// negative values panic.
func (c *StreamConn) SetMaxSegment(n int) {
	if n < 0 {
		panic("wiretest: negative SetMaxSegment")
	}
	c.ctrlMu.Lock()
	c.maxSeg = n
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setOutboundPolicy(p StreamOutboundPolicy) {
	c.ctrlMu.Lock()
	c.policy = p
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setWriteActivityHook(fn func(seq uint64, at time.Time)) {
	c.ctrlMu.Lock()
	c.onWriteActivity = fn
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setKeepAliveHook(fn func(on bool, cfg net.KeepAliveConfig)) {
	c.ctrlMu.Lock()
	c.onKeepAliveChange = fn
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setDisconnectHook(fn func(useReset bool)) {
	c.ctrlMu.Lock()
	c.onDisconnect = fn
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setResetHook(fn func()) {
	c.ctrlMu.Lock()
	c.onReset = fn
	c.ctrlMu.Unlock()
}

func (c *StreamConn) setWriteBlocked(fwd, rev bool) bool {
	return c.end.SetWriteBlocked(fwd, rev)
}

func (c *StreamConn) abortLocal(err error) error {
	return c.end.AbortLocal(err)
}

func (c *StreamConn) abortPeer(err error, afterInflight bool) error {
	snap := c.end.Snapshot()
	hasOpenHalf := !(snap.Read.Closed && snap.Write.Closed)
	res := c.end.AbortPeer(err, afterInflight)
	if res == nil && snap.State == core.LifeOpen && hasOpenHalf {
		c.peerAborted.Store(true)
	}
	return res
}

// Close closes the connection. If SetLinger(0) was configured before closing
// and the halves are not already closed, Close aborts the peer with ECONNRESET.
func (c *StreamConn) Close() error {
	c.ctrlMu.Lock()
	lingerZero := c.lingerZero
	c.ctrlMu.Unlock()
	var err error
	if lingerZero {
		snap := c.end.Snapshot()
		if !snap.Read.Closed || !snap.Write.Closed {
			err = c.end.AbortPeer(syscall.ECONNRESET, false)
			if err == nil {
				c.peerAborted.Store(true)
			}
		} else {
			err = c.end.Close()
		}
	} else {
		err = c.end.Close()
	}
	c.gate.MarkClosed()
	return err
}

// CloseRead closes the reading side of the connection.
func (c *StreamConn) CloseRead() error {
	err := c.end.CloseRead()
	c.gate.MarkReadClosed()
	return err
}

// CloseWrite sends a graceful FIN while preserving buffered/inflight bytes for
// the peer to drain before io.EOF.
func (c *StreamConn) CloseWrite() error {
	err := c.end.CloseWriteAt(time.Time{})
	c.gate.MarkWriteClosed()
	return err
}

// Reset aborts both directions with syscall.ECONNRESET.
func (c *StreamConn) Reset() error {
	snap := c.end.Snapshot()
	wasOpen := snap.State == core.LifeOpen
	hasOpenHalf := !(snap.Read.Closed && snap.Write.Closed)
	err := c.end.AbortPeer(syscall.ECONNRESET, false)
	c.gate.MarkClosed()
	if wasOpen && err == nil {
		if hasOpenHalf {
			c.peerAborted.Store(true)
		}
		c.ctrlMu.Lock()
		fn := c.onReset
		c.ctrlMu.Unlock()
		if fn != nil {
			fn()
		}
	}
	return err
}

func (c *StreamConn) disconnect(useReset, afterInflight bool) error {
	if c.end.Snapshot().State != core.LifeOpen {
		return nil
	}
	var peerErr error
	if useReset {
		peerErr = syscall.ECONNRESET
	}
	err := c.end.Disconnect(ErrDisconnected, peerErr, useReset, afterInflight)
	c.gate.MarkDisconnected()
	c.ctrlMu.Lock()
	var fn func(bool)
	if !c.disconnectFired {
		c.disconnectFired = true
		fn = c.onDisconnect
	}
	c.ctrlMu.Unlock()
	if fn != nil {
		fn(useReset)
	}
	return err
}

func (c *StreamConn) readCap(bufLen int) int {
	capLen := bufLen
	c.ctrlMu.Lock()
	if c.maxSeg > 0 && c.maxSeg < capLen {
		capLen = c.maxSeg
	}
	if c.rxCutSet && int64(capLen) > c.rxCutRem {
		capLen = int(c.rxCutRem)
	}
	c.ctrlMu.Unlock()
	if c.peer != nil {
		if sc, ok := c.peer.ctrlPolicy().(StreamReadSegmenter); ok {
			if peerSeg := sc.MaxReadSegment(); peerSeg > 0 && peerSeg < capLen {
				capLen = peerSeg
			}
		}
	}
	return capLen
}

func (c *StreamConn) recordReadBytes(n int) (disconnect, reset bool) {
	if n <= 0 {
		return false, false
	}
	c.ctrlMu.Lock()
	if c.rxCutSet {
		c.rxCutRem -= int64(n)
		if c.rxCutRem <= 0 {
			c.rxCutSet = false
			c.rxCutRem = 0
			disconnect = true
			reset = c.rxCutReset
		}
	}
	c.ctrlMu.Unlock()
	return disconnect, reset
}

func (c *StreamConn) wrapIOErr(op string, err error) error {
	if err == nil {
		return nil
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, ErrDisconnected) {
		return err
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ETIMEDOUT) {
		return &net.OpError{Op: op, Net: c.netName, Source: cloneAddr(c.localAddr), Addr: cloneAddr(c.remoteAddr), Err: err}
	}
	return err
}

// Read reads data from the stream into b. Active [StreamConn.Fail],
// [StreamConn.Stall], and [StreamConn.DropNext] controls take precedence even
// when unread bytes are already buffered.
func (c *StreamConn) Read(b []byte) (int, error) {
	for {
		snap, err := c.gate.AcquireDir(true, c.inspectBase)
		if err != nil {
			return 0, c.wrapIOErr("read", err)
		}
		if pre := c.gate.PreTransferHook(); pre != nil {
			handled, n, perr := pre(true, b, snap)
			if handled {
				c.gate.ReleaseDir(true)
				return n, c.wrapIOErr("read", perr)
			}
			full := c.gate.Inspect(c.inspectBase())
			if full.Gate != streamctl.GateOpen || full.Read.Closed {
				c.gate.ReleaseDir(true)
				if full.Gate == streamctl.GateDisconnected {
					return 0, ErrDisconnected
				}
				if full.Gate == streamctl.GateAborted {
					aerr := full.AbortErr
					if aerr == nil {
						aerr = syscall.ETIMEDOUT
					}
					return 0, c.wrapIOErr("read", aerr)
				}
				return 0, c.wrapIOErr("read", net.ErrClosed)
			}
			snap = full.Read
		}
		if snap.Failing {
			c.gate.ReleaseDir(true)
			return 0, snap.FailErr
		}
		if snap.Stalled {
			core.WaitDeadline(snap.Deadline, snap.ClosedCh, snap.Wake, snap.BaseWake, snap.CancelCh)
			c.gate.ReleaseDir(true)
			continue
		}

		readSlice := b
		var dropScratch []byte
		if len(b) > 0 && snap.PendingDrop != 0 {
			dropScratch = make([]byte, len(b))
			readSlice = dropScratch
		} else if len(b) > 0 {
			readSlice = b[:c.readCap(len(b))]
		}
		n, rerr := c.end.Read(readSlice, snap.CancelCh)
		if errors.Is(rerr, core.ErrCanceled) {
			c.gate.ReleaseDir(true)
			continue
		}
		if dropScratch != nil && n > 0 {
			act, consumed := c.gate.TakeDrop(true)
			if act != 0 {
				if consumed != nil {
					consumed.Store(true)
				}
				switch DropAction(act) {
				case DropSilent:
					c.gate.ReleaseDir(true)
					continue
				case DropReset:
					_ = c.disconnect(true, false)
					c.gate.ReleaseDir(true)
					return 0, c.wrapIOErr("read", syscall.ECONNRESET)
				case DropClose:
					_ = c.disconnect(false, false)
					c.gate.ReleaseDir(true)
					return 0, io.EOF
				}
			}
			copy(b, dropScratch[:n])
		}
		if n > 0 {
			if disc, reset := c.recordReadBytes(n); disc {
				_ = c.disconnect(reset, false)
			}
		}
		c.gate.ReleaseDir(true)
		return n, c.wrapIOErr("read", rerr)
	}
}

func (c *StreamConn) planOutbound(now time.Time, chunk []byte) (plan ChunkPlan) {
	c.ctrlMu.Lock()
	pol := c.policy
	maxSeg := c.maxSeg
	cutSet := c.txCutSet
	cutRem := c.txCutRem
	cutReset := c.txCutReset
	c.ctrlMu.Unlock()

	if maxSeg > 0 && len(chunk) > maxSeg {
		chunk = chunk[:maxSeg]
	}
	if cutSet && cutRem < int64(len(chunk)) {
		if cutRem <= 0 {
			chunk = chunk[:0]
		} else {
			chunk = chunk[:int(cutRem)]
		}
	}

	plan = ChunkPlan{Size: len(chunk), DeliverAt: now}
	if pol != nil {
		plan = pol.PlanChunk(now, chunk)
		if plan.Size < 0 {
			plan.Size = 0
		}
		if plan.Size == 0 && !plan.Disconnect {
			plan.Size = len(chunk)
		}
		if plan.Size > len(chunk) {
			plan.Size = len(chunk)
		}
	}
	if maxSeg > 0 && plan.Size > maxSeg {
		plan.Size = maxSeg
	}
	if cutSet && int64(plan.Size) >= cutRem {
		plan.Size = int(cutRem)
		plan.Disconnect = true
		plan.Reset = cutReset
	}
	return plan
}

func (c *StreamConn) recordWriteBytes(n int) (seq uint64, fn func(uint64, time.Time)) {
	if n <= 0 {
		return 0, nil
	}
	c.ctrlMu.Lock()
	if c.txCutSet {
		c.txCutRem -= int64(n)
		if c.txCutRem <= 0 {
			c.txCutSet = false
			c.txCutRem = 0
		}
	}
	c.writeSeq++
	seq = c.writeSeq
	fn = c.onWriteActivity
	c.ctrlMu.Unlock()
	return seq, fn
}

// Write writes p to the stream. Outbound bytes buffer asynchronously (unbounded
// by default) without waiting for flight delay to elapse. When a finite read
// buffer size is configured, unblocked in-flight bytes do not count against
// backpressure until their delivery time elapses; once delivered unread bytes
// or blocked in-flight bytes reach the cap, Write blocks until the peer reads,
// the write deadline expires, or the connection closes.
func (c *StreamConn) Write(p []byte) (int, error) {
	total := 0
	rem := p
	for {
		snap, err := c.gate.AcquireDir(false, c.inspectBase)
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				if werr := c.end.WriteErr(); werr != nil && !errors.Is(werr, os.ErrDeadlineExceeded) {
					return total, c.wrapIOErr("write", werr)
				}
			}
			return total, c.wrapIOErr("write", err)
		}
		if pre := c.gate.PreTransferHook(); pre != nil {
			handled, n, perr := pre(false, rem, snap)
			if handled {
				c.gate.ReleaseDir(false)
				return total + n, c.wrapIOErr("write", perr)
			}
			full := c.gate.Inspect(c.inspectBase())
			if full.Gate != streamctl.GateOpen || full.Write.Closed {
				c.gate.ReleaseDir(false)
				if full.Gate == streamctl.GateDisconnected {
					return total, ErrDisconnected
				}
				if full.Gate == streamctl.GateAborted {
					aerr := full.AbortErr
					if aerr == nil {
						aerr = syscall.ETIMEDOUT
					}
					return total, c.wrapIOErr("write", aerr)
				}
				return total, c.wrapIOErr("write", net.ErrClosed)
			}
			snap = full.Write
		}
		if snap.Failing {
			c.gate.ReleaseDir(false)
			return total, snap.FailErr
		}
		if snap.Stalled {
			core.WaitDeadline(snap.Deadline, snap.ClosedCh, snap.Wake, snap.BaseWake, snap.CancelCh)
			c.gate.ReleaseDir(false)
			continue
		}
		if len(rem) > 0 && snap.PendingDrop != 0 {
			act, consumed := c.gate.TakeDrop(false)
			if act != 0 {
				if consumed != nil {
					consumed.Store(true)
				}
				switch DropAction(act) {
				case DropSilent:
					c.gate.ReleaseDir(false)
					return total + len(rem), nil
				case DropClose:
					_ = c.disconnect(false, false)
					c.gate.ReleaseDir(false)
					return total, ErrDisconnected
				case DropReset:
					_ = c.disconnect(true, false)
					c.gate.ReleaseDir(false)
					return total, ErrDisconnected
				}
			}
		}

		if err := c.end.AcquireWriter(snap.CancelCh); err != nil {
			c.gate.ReleaseDir(false)
			if errors.Is(err, core.ErrCanceled) {
				continue
			}
			return total, c.wrapIOErr("write", err)
		}

		if len(rem) == 0 {
			c.end.ReleaseWriter()
			c.gate.ReleaseDir(false)
			return total, nil
		}

		canceled := false
		for len(rem) > 0 {
			avail, werr := c.end.WaitWritable(len(rem), snap.CancelCh)
			if werr != nil {
				if errors.Is(werr, core.ErrCanceled) {
					canceled = true
					break
				}
				c.end.ReleaseWriter()
				c.gate.ReleaseDir(false)
				return total, c.wrapIOErr("write", werr)
			}
			now := time.Now()
			plan := c.planOutbound(now, rem[:avail])
			if plan.Disconnect && plan.Size == 0 {
				c.end.ReleaseWriteReservation()
				c.end.ReleaseWriter()
				_ = c.disconnect(plan.Reset, true)
				c.gate.ReleaseDir(false)
				return total, ErrDisconnected
			}
			written, cerr := c.end.CommitWrite(rem[:plan.Size], plan.DeliverAt)
			total += written
			rem = rem[written:]
			seq, actFn := c.recordWriteBytes(written)
			if actFn != nil {
				actFn(seq, now)
			}
			if cerr != nil {
				c.end.ReleaseWriter()
				c.gate.ReleaseDir(false)
				return total, c.wrapIOErr("write", cerr)
			}
			if plan.Disconnect {
				c.end.ReleaseWriter()
				_ = c.disconnect(plan.Reset, true)
				c.gate.ReleaseDir(false)
				if len(rem) == 0 {
					return total, nil
				}
				return total, ErrDisconnected
			}
		}
		c.end.ReleaseWriter()
		c.gate.ReleaseDir(false)
		if !canceled {
			return total, nil
		}
	}
}
