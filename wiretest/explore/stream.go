package explore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
	"github.com/amikai/testkit/wiretest"
)

// TransferInfo describes one non-empty Read or Write call on a wrapped [Conn].
// At is the 1-based transfer count in Dir on that [Conn].
type TransferInfo struct {
	Site       string
	Dir        wiretest.Direction
	At         uint64
	Data       []byte
	BufLen     int
	LocalAddr  net.Addr
	RemoteAddr net.Addr
}

type transferFaultKind uint8

const (
	transferDrop transferFaultKind = iota + 1
	transferPartialReset
	transferStall
	transferFail
	transferCustom
)

// TransferFault defines a named per-Read or per-Write stream fault candidate
// for [T.WrapConn], [T.WrapListener], and [WithDialStreamOptions].
type TransferFault struct {
	name   string
	action wiretest.DropAction
	kind   transferFaultKind
	n      int
	err    error
	custom func(fc *wiretest.FaultConn, buf []byte, dir wiretest.Direction) (int, error)
}

// TransferReset drops the transfer and resets the connection via
// [wiretest.FaultConn.DropNext] with [wiretest.DropReset] (token: "reset").
func TransferReset() TransferFault {
	return TransferFault{
		name:   "reset",
		kind:   transferDrop,
		action: wiretest.DropReset,
	}
}

// TransferClose drops the transfer and closes the connection via
// [wiretest.FaultConn.DropNext] with [wiretest.DropClose] (token: "close").
func TransferClose() TransferFault {
	return TransferFault{
		name:   "close",
		kind:   transferDrop,
		action: wiretest.DropClose,
	}
}

// TransferDropSilent discards the transfer payload and leaves the connection
// open via [wiretest.FaultConn.DropNext] with [wiretest.DropSilent]
// (token: "drop-silent").
func TransferDropSilent() TransferFault {
	return TransferFault{
		name:   "drop-silent",
		kind:   transferDrop,
		action: wiretest.DropSilent,
	}
}

// TransferPartialReset transfers at most maxBytes of the buffer, then aborts
// the connection via [wiretest.FaultConn.Reset], falling back to
// [wiretest.FaultConn.Close] if Reset is unsupported (token: "partial-reset:<n>").
// It panics if maxBytes < 0.
func TransferPartialReset(maxBytes int) TransferFault {
	if maxBytes < 0 {
		panic("explore: negative TransferPartialReset maxBytes")
	}
	return TransferFault{
		name: fmt.Sprintf("partial-reset:%d", maxBytes),
		kind: transferPartialReset,
		n:    maxBytes,
	}
}

// TransferStall stalls the direction via [wiretest.FaultConn.Stall] before
// executing the transfer (token: "stall").
func TransferStall() TransferFault {
	return TransferFault{
		name: "stall",
		kind: transferStall,
	}
}

// TransferFail injects err via [wiretest.FaultConn.Fail] on the direction
// before executing the transfer (token: "err:<name>"). It panics if name is
// empty or err is nil.
func TransferFail(name string, err error) TransferFault {
	if name == "" {
		panic("explore: empty TransferFail name")
	}
	if err == nil {
		panic("explore: nil TransferFail error")
	}
	tok := "err:" + name
	_ = validateCandidateActions([]string{tok})
	return TransferFault{
		name: tok,
		kind: transferFail,
		err:  err,
	}
}

// TransferCustom defines a custom named per-transfer stream fault candidate.
func TransferCustom(
	name string,
	fn func(fc *wiretest.FaultConn, buf []byte, dir wiretest.Direction) (int, error),
) TransferFault {
	if fn == nil {
		panic("explore: nil TransferCustom callback")
	}
	_ = validateCandidateActions([]string{name})
	return TransferFault{
		name:   name,
		kind:   transferCustom,
		custom: fn,
	}
}

var errGateProbe = errors.New("explore: gate probe")

func (f TransferFault) execute(c *Conn, isRead bool, dir wiretest.Direction, buf []byte) (int, error) {
	switch f.kind {
	case transferDrop:
		c.fc.DropNext(dir, f.action)
		defer c.fc.DropNext(dir, wiretest.DropNone)
		n, err := c.rawIO(isRead, buf)
		if isRead {
			if f.action == wiretest.DropReset && errors.Is(err, syscall.ECONNRESET) {
				c.markDisconnected()
			} else if f.action == wiretest.DropClose && errors.Is(err, io.EOF) {
				c.fc.Fail(wiretest.DirInbound, errGateProbe)
				_, probeErr := c.fc.Read(nil)
				c.fc.Fail(wiretest.DirInbound, c.injectedReadErr)
				if errors.Is(probeErr, wiretest.ErrDisconnected) {
					c.markDisconnected()
				}
			}
		}
		return n, err
	case transferPartialReset:
		var n int
		var ioErr error
		if f.n > 0 {
			n, ioErr = c.rawIO(isRead, buf[:min(f.n, len(buf))])
		}
		teardownErr := c.teardownPartialReset()
		if ioErr != nil {
			return n, ioErr
		}
		if teardownErr != nil {
			return n, teardownErr
		}
		if gateErr := c.dirErr(isRead); gateErr != nil {
			return n, gateErr
		}
		return n, wiretest.ErrDisconnected
	case transferStall:
		if isRead {
			c.injectedReadErr = nil
		}
		c.fc.Stall(dir, true)
		return c.rawIO(isRead, buf)
	case transferFail:
		if isRead {
			c.injectedReadErr = f.err
		}
		c.fc.Fail(dir, f.err)
		return c.rawIO(isRead, buf)
	case transferCustom:
		return f.custom(c.fc, buf, dir)
	default:
		panic(fmt.Sprintf("explore: invalid TransferFault kind %d", uint8(f.kind)))
	}
}

type streamConfig struct {
	writeFaults []TransferFault
	writeNames  []string
	writeByName map[string]TransferFault
	readFaults  []TransferFault
	readNames   []string
	readByName  map[string]TransferFault
	filter      func(TransferInfo) bool
}

func newStreamConfig(opts []StreamOption) *streamConfig {
	cfg := &streamConfig{
		writeFaults: []TransferFault{TransferReset()},
	}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(cfg)
		}
	}
	if len(cfg.writeFaults) > 0 {
		names := make([]string, len(cfg.writeFaults))
		byName := make(map[string]TransferFault, len(cfg.writeFaults))
		for i, f := range cfg.writeFaults {
			if f.kind == 0 {
				panic("explore: zero-value TransferFault in WithWriteFaults")
			}
			names[i] = f.name
			byName[f.name] = f
		}
		cfg.writeNames = validateCandidateActions(names)
		cfg.writeByName = byName
	}
	if len(cfg.readFaults) > 0 {
		names := make([]string, len(cfg.readFaults))
		byName := make(map[string]TransferFault, len(cfg.readFaults))
		for i, f := range cfg.readFaults {
			if f.kind == 0 {
				panic("explore: zero-value TransferFault in WithReadFaults")
			}
			names[i] = f.name
			byName[f.name] = f
		}
		cfg.readNames = validateCandidateActions(names)
		cfg.readByName = byName
	}
	return cfg
}

// StreamOption configures [T.WrapConn], [T.WrapListener], and
// [WithDialStreamOptions].
type StreamOption struct {
	apply func(*streamConfig)
}

// WithWriteFaults sets outbound Write fault candidates (default:
// [TransferReset]). Passing zero arguments disables Write fault interception.
func WithWriteFaults(faults ...TransferFault) StreamOption {
	cloned := slices.Clone(faults)
	return StreamOption{apply: func(c *streamConfig) { c.writeFaults = cloned }}
}

// WithReadFaults enables inbound Read fault interception (default: disabled).
// Passing zero arguments disables Read fault interception.
func WithReadFaults(faults ...TransferFault) StreamOption {
	cloned := slices.Clone(faults)
	return StreamOption{apply: func(c *streamConfig) { c.readFaults = cloned }}
}

// WithTransferFilter restricts stream fault exploration to transfers matching pred.
func WithTransferFilter(pred func(TransferInfo) bool) StreamOption {
	return StreamOption{apply: func(c *streamConfig) { c.filter = pred }}
}

type connGateState uint8

const (
	connOpen connGateState = iota
	connClosed
	connDisconnected
)

// Conn wraps a [*wiretest.FaultConn] to explore per-Write and per-Read faults
// while forwarding CloseRead, CloseWrite, Reset, and SetReadBufferSize.
type Conn struct {
	x               *T
	fc              *wiretest.FaultConn
	writeSite       string
	readSite        string
	cfg             *streamConfig
	writeAt         atomic.Uint64
	readAt          atomic.Uint64
	injectedReadErr error

	mu            lock.Mutex
	state         connGateState
	closedCh      chan struct{}
	readClosed    bool
	writeClosed   bool
	closingRead   int
	closingWrite  int
	readClosedCh  chan struct{}
	writeClosedCh chan struct{}
	readDeadline  time.Time
	writeDeadline time.Time
	readWake      chan struct{}
	writeWake     chan struct{}
	readBusy      bool
	writeBusy     bool
	readFree      chan struct{}
	writeFree     chan struct{}
}

var _ net.Conn = (*Conn)(nil)

// WrapConn wraps c to explore per-Write and optional per-Read stream faults
// under site. If c is already a [*wiretest.FaultConn] or [*Conn], WrapConn
// reuses its underlying [*wiretest.FaultConn] directly so [T.DropReplyConn] and
// [T.HookAccept] controls target the same connection.
func (x *T) WrapConn(c net.Conn, site string, opts ...StreamOption) *Conn {
	return x.wrapConn(c, site, false, opts...)
}

func (x *T) wrapConn(c net.Conn, site string, fromListenerAccept bool, opts ...StreamOption) *Conn {
	if c == nil {
		panic("explore: nil net.Conn in WrapConn")
	}
	if site == "" {
		panic("explore: empty site in WrapConn")
	}
	cfg := newStreamConfig(opts)

	var fc *wiretest.FaultConn
	_, alreadyExploreConn := c.(*Conn)
	switch v := c.(type) {
	case *Conn:
		fc = v.fc
	case *wiretest.FaultConn:
		fc = v
	default:
		fc = wiretest.WrapConn(c, wiretest.StreamFault{})
	}
	x.iter.registerWrappedConn(fc, fromListenerAccept && !alreadyExploreConn)

	writeSite := site
	readSite := site
	if len(cfg.writeNames) > 0 && len(cfg.readNames) > 0 {
		writeSite = site + ":write"
		readSite = site + ":read"
	}

	closedCh := make(chan struct{})
	readClosedCh := make(chan struct{})
	writeClosedCh := make(chan struct{})
	state := connOpen
	var readClosed, writeClosed bool
	if x.iter.isConnClosed(fc) {
		state = connClosed
		readClosed = true
		writeClosed = true
		close(closedCh)
		close(readClosedCh)
		close(writeClosedCh)
	}

	return &Conn{
		x:             x,
		fc:            fc,
		writeSite:     writeSite,
		readSite:      readSite,
		cfg:           cfg,
		state:         state,
		closedCh:      closedCh,
		readClosed:    readClosed,
		writeClosed:   writeClosed,
		readClosedCh:  readClosedCh,
		writeClosedCh: writeClosedCh,
		readWake:      make(chan struct{}),
		writeWake:     make(chan struct{}),
		readFree:      make(chan struct{}),
		writeFree:     make(chan struct{}),
	}
}

func notifyExploreChan(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

func waitExploreDeadline(dl time.Time, ch1, ch2, ch3, ch4 <-chan struct{}) {
	var timerC <-chan time.Time
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timerC = timer.C
	}
	select {
	case <-ch1:
	case <-ch2:
	case <-ch3:
	case <-ch4:
	case <-timerC:
	}
}

func (c *Conn) stateErrLocked() error {
	switch c.state {
	case connClosed:
		return net.ErrClosed
	case connDisconnected:
		return wiretest.ErrDisconnected
	default:
		return nil
	}
}

func (c *Conn) dirStateErrLocked(isRead bool) error {
	if err := c.stateErrLocked(); err != nil {
		return err
	}
	if isRead && c.readClosed || !isRead && c.writeClosed {
		return net.ErrClosed
	}
	return nil
}

func (c *Conn) dirErr(isRead bool) error {
	c.mu.Lock()
	err := c.dirStateErrLocked(isRead)
	c.mu.Unlock()
	return err
}

func (c *Conn) checkLocked(isRead bool) error {
	if err := c.dirStateErrLocked(isRead); err != nil {
		return err
	}
	dl := c.writeDeadline
	if isRead {
		dl = c.readDeadline
	}
	if !dl.IsZero() && !time.Now().Before(dl) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (c *Conn) closeReadLocked() {
	if !c.readClosed {
		c.readClosed = true
		close(c.readClosedCh)
	}
}

func (c *Conn) closeWriteLocked() {
	if !c.writeClosed {
		c.writeClosed = true
		close(c.writeClosedCh)
	}
}

func (c *Conn) closeLocked() {
	if c.state == connOpen {
		close(c.closedCh)
	}
	c.state = connClosed
	c.closeReadLocked()
	c.closeWriteLocked()
}

func (c *Conn) acquireDir(isRead bool) error {
	for {
		c.mu.Lock()
		if err := c.checkLocked(isRead); err != nil {
			c.mu.Unlock()
			return err
		}
		busy := &c.writeBusy
		free := &c.writeFree
		dl := c.writeDeadline
		wake := c.writeWake
		dirClosedCh := c.writeClosedCh
		if isRead {
			busy = &c.readBusy
			free = &c.readFree
			dl = c.readDeadline
			wake = c.readWake
			dirClosedCh = c.readClosedCh
		}
		if !*busy {
			*busy = true
			c.mu.Unlock()
			return nil
		}
		freeCh := *free
		closedCh := c.closedCh
		c.mu.Unlock()

		waitExploreDeadline(dl, closedCh, dirClosedCh, freeCh, wake)
	}
}

func (c *Conn) releaseDir(isRead bool) {
	c.mu.Lock()
	if isRead {
		c.readBusy = false
		notifyExploreChan(&c.readFree)
	} else {
		c.writeBusy = false
		notifyExploreChan(&c.writeFree)
	}
	c.mu.Unlock()
}

func (c *Conn) markDisconnected() {
	c.mu.Lock()
	if c.state == connOpen {
		c.state = connDisconnected
		close(c.closedCh)
	}
	c.mu.Unlock()
	c.x.iter.untrackConn(c.fc)
}

func (c *Conn) markClosedFromIO(isRead bool) {
	var fullClose bool
	c.mu.Lock()
	if isRead && (c.readClosed || c.closingRead > 0) {
		c.closeReadLocked()
	} else if !isRead && (c.writeClosed || c.closingWrite > 0) {
		c.closeWriteLocked()
	} else {
		c.closeLocked()
		fullClose = true
	}
	c.mu.Unlock()
	if fullClose {
		c.x.iter.markConnClosed(c.fc)
	}
}

func (c *Conn) rawIO(isRead bool, buf []byte) (int, error) {
	var n int
	var err error
	if isRead {
		n, err = c.fc.Read(buf)
	} else {
		n, err = c.fc.Write(buf)
	}
	if err != nil {
		if errors.Is(err, wiretest.ErrDisconnected) {
			c.markDisconnected()
		} else if errors.Is(err, net.ErrClosed) {
			c.markClosedFromIO(isRead)
		}
	}
	if n == 0 && err != nil {
		if gateErr := c.dirErr(isRead); gateErr != nil {
			return 0, gateErr
		}
	}
	return n, err
}

func (c *Conn) teardownPartialReset() error {
	c.markDisconnected()
	rErr := c.fc.Reset()
	if errors.Is(rErr, errors.ErrUnsupported) {
		rErr = c.fc.Close()
	}
	if rErr != nil && !errors.Is(rErr, net.ErrClosed) {
		return rErr
	}
	return nil
}

func (c *Conn) transfer(isRead bool, buf []byte) (int, error) {
	if len(buf) == 0 {
		if err := c.dirErr(isRead); err != nil {
			return 0, err
		}
		return c.rawIO(isRead, buf)
	}
	if err := c.acquireDir(isRead); err != nil {
		return 0, err
	}
	defer c.releaseDir(isRead)

	if !isRead {
		if act, ok := c.x.iter.popQueuedConnDrop(c.fc); ok {
			c.x.bumpProgress()
			c.fc.DropNext(wiretest.DirOutbound, act)
			defer c.fc.DropNext(wiretest.DirOutbound, wiretest.DropNone)
			return c.rawIO(false, buf)
		}
	}

	var (
		site    string
		names   []string
		byName  map[string]TransferFault
		counter *atomic.Uint64
		dir     wiretest.Direction
	)
	if isRead {
		site = c.readSite
		names = c.cfg.readNames
		byName = c.cfg.readByName
		counter = &c.readAt
		dir = wiretest.DirInbound
	} else {
		site = c.writeSite
		names = c.cfg.writeNames
		byName = c.cfg.writeByName
		counter = &c.writeAt
		dir = wiretest.DirOutbound
	}

	if len(names) == 0 {
		return c.rawIO(isRead, buf)
	}

	at := counter.Add(1)
	if c.cfg.filter != nil {
		info := TransferInfo{
			Site:       site,
			Dir:        dir,
			At:         at,
			BufLen:     len(buf),
			LocalAddr:  c.fc.LocalAddr(),
			RemoteAddr: c.fc.RemoteAddr(),
		}
		if !isRead {
			info.Data = slices.Clone(buf)
		}
		if !c.cfg.filter(info) {
			return c.rawIO(isRead, buf)
		}
	}

	act := c.x.Point(site, names...)
	if act == "" {
		return c.rawIO(isRead, buf)
	}
	return byName[act].execute(c, isRead, dir, buf)
}

// FaultConn returns the underlying [*wiretest.FaultConn].
func (c *Conn) FaultConn() *wiretest.FaultConn {
	return c.fc
}

// Read reads data from the underlying [*wiretest.FaultConn], evaluating any
// configured [WithReadFaults] on non-empty buffers.
func (c *Conn) Read(b []byte) (int, error) {
	return c.transfer(true, b)
}

// Write writes p to the underlying [*wiretest.FaultConn], evaluating any
// configured [WithWriteFaults] on non-empty writes unless an armed one-shot
// [T.DropReplyConn], [T.DropReplyAddr], or [AcceptDropOutbound] drop is already
// pending on this connection.
func (c *Conn) Write(p []byte) (int, error) {
	return c.transfer(false, p)
}

// Close closes the underlying connection and removes it from live reply-drop tracking.
func (c *Conn) Close() error {
	c.mu.Lock()
	c.closeLocked()
	c.mu.Unlock()
	c.x.iter.markConnClosed(c.fc)
	return c.fc.Close()
}

// Reset aborts the underlying connection with TCP RST and removes it from live
// reply-drop tracking when supported.
func (c *Conn) Reset() error {
	err := c.fc.Reset()
	if err != nil && errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	c.mu.Lock()
	c.closeLocked()
	c.mu.Unlock()
	c.x.iter.markConnClosed(c.fc)
	return err
}

// CloseRead half-closes the read side of the underlying [*wiretest.FaultConn].
func (c *Conn) CloseRead() error {
	c.mu.Lock()
	c.closingRead++
	c.mu.Unlock()

	err := c.fc.CloseRead()

	c.mu.Lock()
	c.closingRead--
	if err == nil {
		c.closeReadLocked()
	}
	c.mu.Unlock()
	return err
}

// CloseWrite half-closes the write side of the underlying [*wiretest.FaultConn].
func (c *Conn) CloseWrite() error {
	c.mu.Lock()
	c.closingWrite++
	c.mu.Unlock()

	err := c.fc.CloseWrite()

	c.mu.Lock()
	c.closingWrite--
	if err == nil {
		c.closeWriteLocked()
	}
	c.mu.Unlock()
	return err
}

// SetReadBufferSize forwards to [wiretest.FaultConn.SetReadBufferSize].
func (c *Conn) SetReadBufferSize(size int) error {
	return c.fc.SetReadBufferSize(size)
}

// LocalAddr forwards to [wiretest.FaultConn.LocalAddr].
func (c *Conn) LocalAddr() net.Addr {
	return c.fc.LocalAddr()
}

// RemoteAddr forwards to [wiretest.FaultConn.RemoteAddr].
func (c *Conn) RemoteAddr() net.Addr {
	return c.fc.RemoteAddr()
}

// SetDeadline forwards to [wiretest.FaultConn.SetDeadline].
func (c *Conn) SetDeadline(t time.Time) error {
	if err := c.fc.SetDeadline(t); err != nil {
		return err
	}
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	notifyExploreChan(&c.readWake)
	notifyExploreChan(&c.writeWake)
	c.mu.Unlock()
	return nil
}

// SetReadDeadline forwards to [wiretest.FaultConn.SetReadDeadline].
func (c *Conn) SetReadDeadline(t time.Time) error {
	if err := c.fc.SetReadDeadline(t); err != nil {
		return err
	}
	c.mu.Lock()
	c.readDeadline = t
	notifyExploreChan(&c.readWake)
	c.mu.Unlock()
	return nil
}

// SetWriteDeadline forwards to [wiretest.FaultConn.SetWriteDeadline].
func (c *Conn) SetWriteDeadline(t time.Time) error {
	if err := c.fc.SetWriteDeadline(t); err != nil {
		return err
	}
	c.mu.Lock()
	c.writeDeadline = t
	notifyExploreChan(&c.writeWake)
	c.mu.Unlock()
	return nil
}

type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// Listener wraps a [net.Listener], tracking accepted connections for
// [T.DropReplyConn] and [T.DropReplyAddr], wrapping them with [T.WrapConn], and
// forwarding DialContext for virtual listeners.
type Listener struct {
	x    *T
	ln   net.Listener
	site string
	opts []StreamOption
}

var _ net.Listener = (*Listener)(nil)

// WrapListener wraps ln so every accepted connection is tracked in LIFO order
// for [T.DropReplyConn] and [T.DropReplyAddr] and wrapped with [T.WrapConn].
func (x *T) WrapListener(ln net.Listener, site string, opts ...StreamOption) *Listener {
	if ln == nil {
		panic("explore: nil net.Listener in WrapListener")
	}
	if site == "" {
		panic("explore: empty site in WrapListener")
	}
	_ = newStreamConfig(opts)
	return &Listener{
		x:    x,
		ln:   ln,
		site: site,
		opts: slices.Clone(opts),
	}
}

// Accept waits for and returns the next connection to the listener, tracked for
// [T.DropReplyConn] and wrapped with [T.WrapConn].
func (l *Listener) Accept() (net.Conn, error) {
	raw, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	wrapped := l.x.wrapConn(raw, l.site, true, l.opts...)
	l.x.iter.trackConn(wrapped.RemoteAddr(), wrapped.FaultConn())
	return wrapped, nil
}

// Close closes the underlying listener.
func (l *Listener) Close() error {
	return l.ln.Close()
}

// Addr returns the underlying listener's network address.
func (l *Listener) Addr() net.Addr {
	return l.ln.Addr()
}

// DialContext forwards to the underlying listener's DialContext method when
// implemented (preserving virtual transport auto-detection in dnstest and
// restconftest), or falls back to [net.Dialer.DialContext].
func (l *Listener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if d, ok := l.ln.(contextDialer); ok {
		return d.DialContext(ctx, network, address)
	}
	var d net.Dialer
	return d.DialContext(ctx, network, address)
}

// DialFunc matches [net.Dialer.DialContext], [wiretest.Net.DialContext], and
// [wiretest.Dialer.DialContext].
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// DialInfo describes one intercepted client dial attempt in [T.WrapDialContext].
// At is the 1-based dial attempt count on that wrapped [DialFunc].
type DialInfo struct {
	Site    string
	At      uint64
	Network string
	Address string
}

// DialFault defines a named client dial failure candidate for [T.WrapDialContext].
type DialFault struct {
	name  string
	errFn func(ctx context.Context, info DialInfo) error
}

type dialStringAddr struct {
	network string
	address string
}

func (a dialStringAddr) Network() string { return a.network }
func (a dialStringAddr) String() string  { return a.address }

type dialTimeoutError struct{}

func (dialTimeoutError) Error() string   { return "i/o timeout" }
func (dialTimeoutError) Timeout() bool   { return true }
func (dialTimeoutError) Temporary() bool { return true }
func (dialTimeoutError) Is(target error) bool {
	return target == context.DeadlineExceeded || target == os.ErrDeadlineExceeded
}

// DialRefused fails the dial attempt with [syscall.ECONNREFUSED] wrapped in
// [*net.OpError] (token: "refused").
func DialRefused() DialFault {
	return DialFault{
		name: "refused",
		errFn: func(_ context.Context, info DialInfo) error {
			return &net.OpError{
				Op:   "dial",
				Net:  info.Network,
				Addr: dialStringAddr{network: info.Network, address: info.Address},
				Err:  syscall.ECONNREFUSED,
			}
		},
	}
}

// DialTimeout fails the dial attempt with a timeout [*net.OpError] matching
// [net.Error.Timeout], [context.DeadlineExceeded], and [os.ErrDeadlineExceeded]
// (token: "timeout").
func DialTimeout() DialFault {
	return DialFault{
		name: "timeout",
		errFn: func(_ context.Context, info DialInfo) error {
			return &net.OpError{
				Op:   "dial",
				Net:  info.Network,
				Addr: dialStringAddr{network: info.Network, address: info.Address},
				Err:  dialTimeoutError{},
			}
		},
	}
}

// DialCustom defines a custom named client dial failure candidate.
func DialCustom(name string, errFn func(ctx context.Context, info DialInfo) error) DialFault {
	if errFn == nil {
		panic("explore: nil DialCustom callback")
	}
	_ = validateCandidateActions([]string{name})
	return DialFault{name: name, errFn: errFn}
}

type dialConfig struct {
	faults        []DialFault
	names         []string
	byName        map[string]func(context.Context, DialInfo) error
	filter        func(DialInfo) bool
	hasStreamOpts bool
	streamOpts    []StreamOption
}

func newDialConfig(opts []DialOption) *dialConfig {
	cfg := &dialConfig{
		faults: []DialFault{DialRefused()},
	}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(cfg)
		}
	}
	names := make([]string, len(cfg.faults))
	byName := make(map[string]func(context.Context, DialInfo) error, len(cfg.faults))
	for i, f := range cfg.faults {
		if f.errFn == nil {
			panic("explore: DialFault has nil callback")
		}
		names[i] = f.name
		byName[f.name] = f.errFn
	}
	cfg.names = validateCandidateActions(names)
	cfg.byName = byName
	if cfg.hasStreamOpts {
		_ = newStreamConfig(cfg.streamOpts)
	}
	return cfg
}

// DialOption configures [T.WrapDialContext].
type DialOption struct {
	apply func(*dialConfig)
}

// WithDialFaults sets candidate client dial faults (default: [DialRefused]).
func WithDialFaults(faults ...DialFault) DialOption {
	if len(faults) == 0 {
		panic("explore: WithDialFaults requires at least one DialFault")
	}
	cloned := slices.Clone(faults)
	return DialOption{apply: func(c *dialConfig) { c.faults = cloned }}
}

// WithDialFilter restricts client dial fault exploration to attempts matching pred.
func WithDialFilter(pred func(DialInfo) bool) DialOption {
	return DialOption{apply: func(c *dialConfig) { c.filter = pred }}
}

// WithDialStreamOptions wraps successfully dialed [net.Conn] connections using
// [T.WrapConn] under "<site>:conn" with opts.
func WithDialStreamOptions(opts ...StreamOption) DialOption {
	cloned := slices.Clone(opts)
	return DialOption{apply: func(c *dialConfig) {
		c.hasStreamOpts = true
		c.streamOpts = cloned
	}}
}

// WrapDialContext wraps dial to explore client dial failures under site and
// optionally wrap dialed streams when [WithDialStreamOptions] is passed.
func (x *T) WrapDialContext(dial DialFunc, site string, opts ...DialOption) DialFunc {
	if dial == nil {
		panic("explore: nil DialFunc in WrapDialContext")
	}
	if site == "" {
		panic("explore: empty site in WrapDialContext")
	}
	cfg := newDialConfig(opts)
	var dialAt atomic.Uint64

	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		at := dialAt.Add(1)
		info := DialInfo{
			Site:    site,
			At:      at,
			Network: network,
			Address: address,
		}
		if cfg.filter == nil || cfg.filter(info) {
			if act := x.Point(site, cfg.names...); act != "" {
				err := cfg.byName[act](ctx, info)
				if err == nil {
					panic(fmt.Sprintf("explore: DialFault %q returned nil error", act))
				}
				return nil, err
			}
		}
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if cfg.hasStreamOpts {
			return x.WrapConn(conn, site+":conn", cfg.streamOpts...), nil
		}
		return conn, nil
	}
}
