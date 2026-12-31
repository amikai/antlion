package explore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/internal/streamctl"
)

// FaultControl is the stream fault-control interface satisfied by
// [*wiretest.StreamConn], [*wiretest.FaultConn], and [*Conn].
type FaultControl interface {
	net.Conn
	CloseRead() error
	CloseWrite() error
	Reset() error
	SetLinger(sec int) error
	SetReadBufferSize(size int) error
	Fail(dir wiretest.Direction, err error)
	Stall(dir wiretest.Direction, on bool)
	DropNext(dir wiretest.Direction, action wiretest.DropAction)
}

var (
	_ FaultControl = (*wiretest.StreamConn)(nil)
	_ FaultControl = (*wiretest.FaultConn)(nil)
	_ FaultControl = (*Conn)(nil)
)

// TransferInfo describes one non-empty Read or Write call on a wrapped [Conn].
type TransferInfo struct {
	// Site is the stream fault site identifier for this direction.
	Site string
	// Dir is DirInbound for Read calls or DirOutbound for Write calls.
	Dir wiretest.Direction
	// At is the 1-based non-empty transfer count in Dir on this Conn.
	At uint64
	// Data is a copy of the write payload for DirOutbound, or nil for DirInbound.
	Data []byte
	// BufLen is the length in bytes of the caller's Read or Write slice.
	BufLen int
	// LocalAddr is the wrapped connection's local network address.
	LocalAddr net.Addr
	// RemoteAddr is the wrapped connection's remote network address.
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
	custom func(fc FaultControl, buf []byte, dir wiretest.Direction) (int, error)
}

// TransferReset drops the transfer and resets the connection via
// [FaultControl.DropNext] with [wiretest.DropReset] (token: "reset").
func TransferReset() TransferFault {
	return TransferFault{
		name:   "reset",
		kind:   transferDrop,
		action: wiretest.DropReset,
	}
}

// TransferClose drops the transfer and closes the connection via
// [FaultControl.DropNext] with [wiretest.DropClose] (token: "close").
func TransferClose() TransferFault {
	return TransferFault{
		name:   "close",
		kind:   transferDrop,
		action: wiretest.DropClose,
	}
}

// TransferDropSilent discards the transfer payload and leaves the connection
// open via [FaultControl.DropNext] with [wiretest.DropSilent]
// (token: "drop-silent").
func TransferDropSilent() TransferFault {
	return TransferFault{
		name:   "drop-silent",
		kind:   transferDrop,
		action: wiretest.DropSilent,
	}
}

// TransferPartialReset transfers at most maxBytes of the buffer, then aborts
// the connection via [FaultControl.Reset], falling back to [net.Conn.Close] if
// Reset is unsupported (token: "partial-reset:<n>"). It panics if maxBytes < 0.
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

// TransferStall stalls the direction via [FaultControl.Stall] before executing
// the transfer (token: "stall").
func TransferStall() TransferFault {
	return TransferFault{
		name: "stall",
		kind: transferStall,
	}
}

// TransferFail injects err via [FaultControl.Fail] on the direction before
// executing the transfer (token: "err:<name>"). It panics if name is empty or
// err is nil.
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
	fn func(fc FaultControl, buf []byte, dir wiretest.Direction) (int, error),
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

func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == b
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	return va.Type() == vb.Type() && va.Comparable() && vb.Comparable() && va.Equal(vb)
}

func (f TransferFault) eligibleFor(dirSnap streamctl.DirSnapshot) bool {
	switch f.kind {
	case transferDrop:
		return !dirSnap.Failing && dirSnap.PendingDrop == 0
	case transferFail:
		return !(dirSnap.Failing && sameError(dirSnap.FailErr, f.err))
	case transferStall:
		return !dirSnap.Stalled
	case transferPartialReset, transferCustom:
		return true
	default:
		return false
	}
}

func eligibleTransferNames(faults []TransferFault, dirSnap streamctl.DirSnapshot) []string {
	var out []string
	for _, f := range faults {
		if f.eligibleFor(dirSnap) {
			out = append(out, f.name)
		}
	}
	return out
}

func dirOf(isRead bool) wiretest.Direction {
	if isRead {
		return wiretest.DirInbound
	}
	return wiretest.DirOutbound
}

func gateDirErr(g *streamctl.Gate, isRead bool) error {
	snap := g.Inspect(streamctl.Snapshot{})
	switch snap.Gate {
	case streamctl.GateClosed:
		return net.ErrClosed
	case streamctl.GateDisconnected:
		return wiretest.ErrDisconnected
	}
	if isRead && snap.Read.Closed || !isRead && snap.Write.Closed {
		return net.ErrClosed
	}
	return nil
}

func (f TransferFault) executeDeferred(c *Conn, isRead bool, dir wiretest.Direction, buf []byte) (int, error) {
	switch f.kind {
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
		if gateErr := gateDirErr(c.gate, isRead); gateErr != nil {
			return n, gateErr
		}
		return n, wiretest.ErrDisconnected
	case transferCustom:
		return f.custom(c.fc, buf, dir)
	default:
		panic(fmt.Sprintf("explore: invalid deferred TransferFault kind %d", uint8(f.kind)))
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

var errExploreDeferred = errors.New("explore: deferred transfer fault")

type transferCall struct {
	c        *Conn
	bufPtr   uintptr
	bufLen   int
	done     bool
	pending  *pendingPoint
	token    uint64
	hasDrop  bool
	deferred *TransferFault
}

type dirHooks struct {
	mu    lock.Mutex
	calls []*transferCall
}

func (d *dirHooks) register(c *Conn, isRead bool, buf []byte) (call *transferCall, ioBuf []byte, copied bool) {
	ioBuf = buf
	for {
		ptr := reflect.ValueOf(ioBuf).Pointer()
		end := ptr + uintptr(len(ioBuf))

		d.mu.Lock()
		overlaps := false
		for _, existing := range d.calls {
			eEnd := existing.bufPtr + uintptr(existing.bufLen)
			if ptr < eEnd && existing.bufPtr < end {
				overlaps = true
				break
			}
		}
		if !overlaps {
			call = &transferCall{
				c:      c,
				bufPtr: ptr,
				bufLen: len(ioBuf),
			}
			d.calls = append(d.calls, call)
			d.mu.Unlock()
			return call, ioBuf, copied
		}
		d.mu.Unlock()

		if isRead {
			ioBuf = make([]byte, len(buf))
		} else {
			ioBuf = bytes.Clone(buf)
		}
		copied = true
	}
}

func (d *dirHooks) claim(buf []byte) *transferCall {
	ptr := reflect.ValueOf(buf).Pointer()
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, call := range d.calls {
		end := call.bufPtr + uintptr(call.bufLen)
		if ptr >= call.bufPtr && ptr < end {
			if call.done {
				return nil
			}
			call.done = true
			return call
		}
	}
	return nil
}

type gateHooks struct {
	iter  *iterState
	gate  *streamctl.Gate
	key   FaultControl
	read  dirHooks
	write dirHooks
}

func (gh *gateHooks) dir(isRead bool) *dirHooks {
	if isRead {
		return &gh.read
	}
	return &gh.write
}

func (gh *gateHooks) preTransfer(isRead bool, buf []byte, snap streamctl.DirSnapshot) (bool, int, error) {
	if len(buf) == 0 {
		return false, 0, nil
	}
	dh := gh.dir(isRead)
	call := dh.claim(buf)
	if call == nil {
		return false, 0, nil
	}
	c := call.c

	if !isRead {
		if act, ok := c.x.iter.popQueuedConnDrop(c.key); ok {
			c.x.bumpProgress()
			token, _ := c.gate.ArmDrop(false, uint8(act))
			c.gate.ClearDropOnRelease(false, token)
			dh.mu.Lock()
			call.token = token
			call.hasDrop = true
			dh.mu.Unlock()
			return false, 0, nil
		}
	}

	var (
		site    string
		faults  []TransferFault
		names   []string
		byName  map[string]TransferFault
		counter *atomic.Uint64
		dir     wiretest.Direction
	)
	if isRead {
		site = c.readSite
		faults = c.cfg.readFaults
		names = c.cfg.readNames
		byName = c.cfg.readByName
		counter = &c.readAt
		dir = wiretest.DirInbound
	} else {
		site = c.writeSite
		faults = c.cfg.writeFaults
		names = c.cfg.writeNames
		byName = c.cfg.writeByName
		counter = &c.writeAt
		dir = wiretest.DirOutbound
	}

	if len(names) == 0 {
		return false, 0, nil
	}

	at := counter.Add(1)
	dirSnap := snap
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
			return false, 0, nil
		}
		refreshed := c.gate.Inspect(streamctl.Snapshot{})
		switch refreshed.Gate {
		case streamctl.GateClosed:
			return true, 0, net.ErrClosed
		case streamctl.GateDisconnected:
			return true, 0, wiretest.ErrDisconnected
		}
		if isRead {
			dirSnap = refreshed.Read
		} else {
			dirSnap = refreshed.Write
		}
		dirSnap.Deadline = snap.Deadline
		if dirSnap.Closed {
			return true, 0, net.ErrClosed
		}
		if !dirSnap.Deadline.IsZero() && !time.Now().Before(dirSnap.Deadline) {
			return true, 0, os.ErrDeadlineExceeded
		}
	}

	eligible := eligibleTransferNames(faults, dirSnap)
	act, pending := c.x.prepareTransferPoint(site, names, eligible, func(name string) bool {
		return byName[name].kind == transferDrop
	})
	if act == "" {
		return false, 0, nil
	}

	f := byName[act]
	switch f.kind {
	case transferDrop:
		token, consumed := c.gate.ArmDrop(isRead, uint8(f.action))
		c.gate.ClearDropOnRelease(isRead, token)
		if pending != nil {
			pending.consumed = consumed
			c.x.iter.registerPendingDrop(pending)
		}
		dh.mu.Lock()
		call.pending = pending
		call.token = token
		call.hasDrop = true
		dh.mu.Unlock()
		return false, 0, nil
	case transferStall:
		c.fc.Stall(dir, true)
		return false, 0, nil
	case transferFail:
		c.fc.Fail(dir, f.err)
		return false, 0, nil
	case transferPartialReset:
		if !isRead && f.n == 0 {
			token, _ := c.gate.ArmDrop(false, uint8(wiretest.DropReset))
			c.gate.ClearDropOnRelease(false, token)
			dh.mu.Lock()
			call.token = token
			call.hasDrop = true
			dh.mu.Unlock()
			return false, 0, nil
		}
		fc := f
		dh.mu.Lock()
		call.deferred = &fc
		dh.mu.Unlock()
		return true, 0, errExploreDeferred
	case transferCustom:
		fc := f
		dh.mu.Lock()
		call.deferred = &fc
		dh.mu.Unlock()
		return true, 0, errExploreDeferred
	default:
		panic(fmt.Sprintf("explore: invalid TransferFault kind %d", uint8(f.kind)))
	}
}

func canonicalKey(fc FaultControl, g *streamctl.Gate) FaultControl {
	if g != nil {
		if k, ok := g.Key().(FaultControl); ok && k != nil {
			return k
		}
	}
	return fc
}

// Conn wraps a [FaultControl] ([*wiretest.StreamConn] or [*wiretest.FaultConn]) to
// explore per-Write and per-Read faults while implementing [FaultControl].
type Conn struct {
	x         *T
	fc        FaultControl
	key       FaultControl
	rawConn   net.Conn
	gate      *streamctl.Gate
	hooks     *gateHooks
	writeSite string
	readSite  string
	cfg       *streamConfig
	writeAt   atomic.Uint64
	readAt    atomic.Uint64
}

var _ net.Conn = (*Conn)(nil)

// WrapConn wraps c to explore per-Write and optional per-Read stream faults
// under site. If c already implements [FaultControl] (such as
// [*wiretest.StreamConn] or [*wiretest.FaultConn]) or is a [*Conn], WrapConn reuses it
// directly without adding another [*wiretest.FaultConn] layer so [T.DropReplyConn] and
// [T.HookAccept] controls target the same connection.
func (x *T) WrapConn(c net.Conn, site string, opts ...StreamOption) *Conn {
	if c == nil {
		panic("explore: nil net.Conn in WrapConn")
	}
	if site == "" {
		panic("explore: empty site in WrapConn")
	}
	cfg := newStreamConfig(opts)

	var (
		fc      FaultControl
		rawConn net.Conn
		g       *streamctl.Gate
	)
	switch v := c.(type) {
	case *Conn:
		fc = v.fc
		rawConn = v.rawConn
		g = v.gate
	default:
		if fcFound, isFC := c.(FaultControl); isFC {
			if found, ok := streamctl.Lookup(c); ok {
				fc = fcFound
				g = found
			}
		}
		if g == nil {
			rawConn = c
			wrapped := wiretest.WrapConn(c, wiretest.StreamFault{})
			fc = wrapped
			var ok bool
			g, ok = streamctl.Lookup(wrapped)
			if !ok {
				panic("explore: unsupported FaultControl in WrapConn")
			}
		}
	}
	key := canonicalKey(fc, g)
	gh := x.iter.registerWrappedConn(key, g)

	writeSite := site
	readSite := site
	if len(cfg.writeNames) > 0 && len(cfg.readNames) > 0 {
		writeSite = site + ":write"
		readSite = site + ":read"
	}

	return &Conn{
		x:         x,
		fc:        fc,
		key:       key,
		rawConn:   rawConn,
		gate:      g,
		hooks:     gh,
		writeSite: writeSite,
		readSite:  readSite,
		cfg:       cfg,
	}
}

func (c *Conn) rawIO(isRead bool, buf []byte) (int, error) {
	if isRead {
		return c.fc.Read(buf)
	}
	return c.fc.Write(buf)
}

func (c *Conn) teardownPartialReset() error {
	rErr := c.gate.DisconnectReset()
	if errors.Is(rErr, errors.ErrUnsupported) {
		c.gate.MarkDisconnected()
		if c.rawConn != nil {
			cErr := c.rawConn.Close()
			if cErr != nil && !errors.Is(cErr, net.ErrClosed) {
				return cErr
			}
			return nil
		}
		cErr := c.fc.Close()
		if cErr != nil && !errors.Is(cErr, net.ErrClosed) {
			return cErr
		}
		return nil
	}
	c.gate.MarkDisconnected()
	if rErr != nil && !errors.Is(rErr, net.ErrClosed) {
		return rErr
	}
	return nil
}

func (c *Conn) transfer(isRead bool, buf []byte) (int, error) {
	if len(buf) == 0 {
		return c.rawIO(isRead, buf)
	}
	dh := c.hooks.dir(isRead)
	call, ioBuf, copied := dh.register(c, isRead, buf)
	var (
		hasDrop bool
		pending *pendingPoint
		token   uint64
	)
	defer func() {
		if hasDrop {
			c.x.finishPendingDrop(pending, c.gate, isRead, token)
		}
	}()
	defer func() {
		dh.mu.Lock()
		hasDrop = call.hasDrop
		pending = call.pending
		token = call.token
		if idx := slices.Index(dh.calls, call); idx >= 0 {
			dh.calls = slices.Delete(dh.calls, idx, idx+1)
		}
		dh.mu.Unlock()
	}()

	n, err := c.rawIO(isRead, ioBuf)
	if errors.Is(err, errExploreDeferred) {
		dh.mu.Lock()
		df := call.deferred
		call.deferred = nil
		dh.mu.Unlock()
		if df != nil {
			f := *df
			n, err = f.executeDeferred(c, isRead, dirOf(isRead), ioBuf)
		}
	}
	if isRead && copied && n > 0 {
		copy(buf[:n], ioBuf[:n])
	}
	return n, err
}

// FaultConn returns the underlying [FaultControl] ([*wiretest.StreamConn] or
// [*wiretest.FaultConn]).
func (c *Conn) FaultConn() FaultControl {
	return c.fc
}

// Read reads data from the underlying [FaultControl], evaluating any configured
// [WithReadFaults] on non-empty buffers.
func (c *Conn) Read(b []byte) (int, error) {
	return c.transfer(true, b)
}

// Write writes p to the underlying [FaultControl], evaluating any configured
// [WithWriteFaults] on non-empty writes unless an armed one-shot
// [T.DropReplyConn], [T.DropReplyAddr], or [AcceptDropOutbound] drop is already
// pending on this connection. A queued or migrated reply drop is owned by the
// next non-empty Write attempt and disarmed if that Write fails before
// consuming the drop.
func (c *Conn) Write(p []byte) (int, error) {
	return c.transfer(false, p)
}

// Close closes the underlying connection and removes it from live reply-drop tracking.
func (c *Conn) Close() error {
	err := c.fc.Close()
	c.gate.MarkClosed()
	return err
}

// Reset aborts the underlying connection with TCP RST and removes it from live
// reply-drop tracking when supported.
func (c *Conn) Reset() error {
	err := c.fc.Reset()
	if err != nil && errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	c.gate.MarkClosed()
	return err
}

// CloseRead half-closes the read side of the underlying [FaultControl].
func (c *Conn) CloseRead() error {
	return c.fc.CloseRead()
}

// CloseWrite half-closes the write side of the underlying [FaultControl].
func (c *Conn) CloseWrite() error {
	return c.fc.CloseWrite()
}

// SetReadBufferSize forwards to [FaultControl.SetReadBufferSize].
func (c *Conn) SetReadBufferSize(size int) error {
	return c.fc.SetReadBufferSize(size)
}

// SetLinger forwards to [FaultControl.SetLinger], or returns
// [errors.ErrUnsupported] if no underlying [FaultControl] is present.
func (c *Conn) SetLinger(sec int) error {
	if c.fc == nil {
		return errors.ErrUnsupported
	}
	return c.fc.SetLinger(sec)
}

func applyGateDir(dir wiretest.Direction, fn func(isRead bool)) {
	switch dir {
	case wiretest.DirBoth:
		fn(true)
		fn(false)
	case wiretest.DirInbound:
		fn(true)
	case wiretest.DirOutbound:
		fn(false)
	default:
		panic(fmt.Sprintf("explore: invalid Direction(%d)", uint8(dir)))
	}
}

// Fail forwards to [FaultControl.Fail].
func (c *Conn) Fail(dir wiretest.Direction, err error) {
	if c.fc != nil {
		c.fc.Fail(dir, err)
		return
	}
	applyGateDir(dir, func(isRead bool) {
		if c.gate != nil {
			c.gate.Fail(isRead, err)
		}
	})
}

// Stall forwards to [FaultControl.Stall].
func (c *Conn) Stall(dir wiretest.Direction, on bool) {
	if c.fc != nil {
		c.fc.Stall(dir, on)
		return
	}
	applyGateDir(dir, func(isRead bool) {
		if c.gate != nil {
			c.gate.Stall(isRead, on)
		}
	})
}

// DropNext forwards to [FaultControl.DropNext].
func (c *Conn) DropNext(dir wiretest.Direction, action wiretest.DropAction) {
	if c.fc != nil {
		c.fc.DropNext(dir, action)
		return
	}
	if action != wiretest.DropNone {
		_ = dropActionToken(action)
	}
	applyGateDir(dir, func(isRead bool) {
		if c.gate != nil {
			c.gate.ArmDrop(isRead, uint8(action))
		}
	})
}

// LocalAddr forwards to [net.Conn.LocalAddr].
func (c *Conn) LocalAddr() net.Addr {
	return c.fc.LocalAddr()
}

// RemoteAddr forwards to [net.Conn.RemoteAddr].
func (c *Conn) RemoteAddr() net.Addr {
	return c.fc.RemoteAddr()
}

// SetDeadline forwards to [net.Conn.SetDeadline].
func (c *Conn) SetDeadline(t time.Time) error {
	return c.fc.SetDeadline(t)
}

// SetReadDeadline forwards to [net.Conn.SetReadDeadline].
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.fc.SetReadDeadline(t)
}

// SetWriteDeadline forwards to [net.Conn.SetWriteDeadline].
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.fc.SetWriteDeadline(t)
}

type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type deadlineListener interface {
	SetDeadline(t time.Time) error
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
	wrapped := l.x.WrapConn(raw, l.site, l.opts...)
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

// SetDeadline forwards to the underlying listener's SetDeadline method when
// implemented, or returns [errors.ErrUnsupported].
func (l *Listener) SetDeadline(t time.Time) error {
	if dl, ok := l.ln.(deadlineListener); ok {
		return dl.SetDeadline(t)
	}
	return errors.ErrUnsupported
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
// [wiretest.Host.DialContext].
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// DialInfo describes one intercepted client dial attempt in [T.WrapDialContext].
type DialInfo struct {
	// Site is the dial fault site identifier passed to T.WrapDialContext.
	Site string
	// At is the 1-based dial attempt count on this wrapped DialFunc.
	At uint64
	// Network is the network string passed to DialFunc (for example, "tcp").
	Network string
	// Address is the destination address passed to DialFunc.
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
