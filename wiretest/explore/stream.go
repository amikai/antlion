package explore

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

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
// the connection via [wiretest.FaultConn.Reset] (token: "partial-reset:<n>").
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

func (f TransferFault) executeWrite(fc *wiretest.FaultConn, p []byte) (int, error) {
	switch f.kind {
	case transferDrop:
		fc.DropNext(wiretest.DirOutbound, f.action)
		return fc.Write(p)
	case transferPartialReset:
		var n int
		var err error
		if f.n > 0 && len(p) > 0 {
			limit := min(f.n, len(p))
			n, err = fc.Write(p[:limit])
		}
		_ = fc.Reset()
		if err != nil {
			return n, err
		}
		return n, wiretest.ErrDisconnected
	case transferStall:
		fc.Stall(wiretest.DirOutbound, true)
		return fc.Write(p)
	case transferFail:
		fc.Fail(wiretest.DirOutbound, f.err)
		return fc.Write(p)
	case transferCustom:
		return f.custom(fc, p, wiretest.DirOutbound)
	default:
		panic(fmt.Sprintf("explore: invalid TransferFault kind %d", uint8(f.kind)))
	}
}

func (f TransferFault) executeRead(fc *wiretest.FaultConn, b []byte) (int, error) {
	switch f.kind {
	case transferDrop:
		fc.DropNext(wiretest.DirInbound, f.action)
		return fc.Read(b)
	case transferPartialReset:
		var n int
		var err error
		if f.n > 0 && len(b) > 0 {
			limit := min(f.n, len(b))
			n, err = fc.Read(b[:limit])
		}
		_ = fc.Reset()
		if err != nil {
			return n, err
		}
		return n, wiretest.ErrDisconnected
	case transferStall:
		fc.Stall(wiretest.DirInbound, true)
		return fc.Read(b)
	case transferFail:
		fc.Fail(wiretest.DirInbound, f.err)
		return fc.Read(b)
	case transferCustom:
		return f.custom(fc, b, wiretest.DirInbound)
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

// Conn wraps a [*wiretest.FaultConn] to explore per-Write and per-Read faults
// while forwarding CloseRead, CloseWrite, Reset, and SetReadBufferSize.
type Conn struct {
	x         *T
	fc        *wiretest.FaultConn
	writeSite string
	readSite  string
	cfg       *streamConfig
	writeAt   atomic.Uint64
	readAt    atomic.Uint64
}

var _ net.Conn = (*Conn)(nil)

// WrapConn wraps c to explore per-Write and optional per-Read stream faults
// under site. If c is already a [*wiretest.FaultConn] or [*Conn], WrapConn
// reuses its underlying [*wiretest.FaultConn] directly so [T.DropReplyConn] and
// [T.HookAccept] controls target the same connection.
func (x *T) WrapConn(c net.Conn, site string, opts ...StreamOption) *Conn {
	if c == nil {
		panic("explore: nil net.Conn in WrapConn")
	}
	if site == "" {
		panic("explore: empty site in WrapConn")
	}
	cfg := newStreamConfig(opts)

	var fc *wiretest.FaultConn
	switch v := c.(type) {
	case *Conn:
		fc = v.fc
	case *wiretest.FaultConn:
		fc = v
	default:
		fc = wiretest.WrapConn(c, wiretest.StreamFault{})
	}

	writeSite := site
	readSite := site
	if len(cfg.writeNames) > 0 && len(cfg.readNames) > 0 {
		writeSite = site + ":write"
		readSite = site + ":read"
	}

	return &Conn{
		x:         x,
		fc:        fc,
		writeSite: writeSite,
		readSite:  readSite,
		cfg:       cfg,
	}
}

// FaultConn returns the underlying [*wiretest.FaultConn].
func (c *Conn) FaultConn() *wiretest.FaultConn {
	return c.fc
}

// Read reads data from the underlying [*wiretest.FaultConn], evaluating any
// configured [WithReadFaults] on non-empty buffers.
func (c *Conn) Read(b []byte) (int, error) {
	if len(b) == 0 || len(c.cfg.readNames) == 0 {
		return c.fc.Read(b)
	}
	at := c.readAt.Add(1)
	if c.cfg.filter != nil {
		info := TransferInfo{
			Site:       c.readSite,
			Dir:        wiretest.DirInbound,
			At:         at,
			BufLen:     len(b),
			LocalAddr:  c.fc.LocalAddr(),
			RemoteAddr: c.fc.RemoteAddr(),
		}
		if !c.cfg.filter(info) {
			return c.fc.Read(b)
		}
	}
	act := c.x.Point(c.readSite, c.cfg.readNames...)
	if act == "" {
		return c.fc.Read(b)
	}
	return c.cfg.readByName[act].executeRead(c.fc, b)
}

// Write writes p to the underlying [*wiretest.FaultConn], evaluating any
// configured [WithWriteFaults] on non-empty writes unless an armed one-shot
// [T.DropReplyConn], [T.DropReplyAddr], or [AcceptDropOutbound] drop is already
// pending on this connection.
func (c *Conn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return c.fc.Write(p)
	}
	if c.x.iter.consumeArmedConnDrop(c.fc) {
		c.x.bumpProgress()
		return c.fc.Write(p)
	}
	if len(c.cfg.writeNames) == 0 {
		return c.fc.Write(p)
	}
	at := c.writeAt.Add(1)
	if c.cfg.filter != nil {
		info := TransferInfo{
			Site:       c.writeSite,
			Dir:        wiretest.DirOutbound,
			At:         at,
			Data:       slices.Clone(p),
			BufLen:     len(p),
			LocalAddr:  c.fc.LocalAddr(),
			RemoteAddr: c.fc.RemoteAddr(),
		}
		if !c.cfg.filter(info) {
			return c.fc.Write(p)
		}
	}
	act := c.x.Point(c.writeSite, c.cfg.writeNames...)
	if act == "" {
		return c.fc.Write(p)
	}
	return c.cfg.writeByName[act].executeWrite(c.fc, p)
}

// Close closes the underlying connection and removes it from live reply-drop tracking.
func (c *Conn) Close() error {
	c.x.iter.untrackConn(c.fc)
	return c.fc.Close()
}

// Reset aborts the underlying connection with TCP RST and removes it from live
// reply-drop tracking.
func (c *Conn) Reset() error {
	c.x.iter.untrackConn(c.fc)
	return c.fc.Reset()
}

// CloseRead half-closes the read side of the underlying [*wiretest.FaultConn].
func (c *Conn) CloseRead() error {
	return c.fc.CloseRead()
}

// CloseWrite half-closes the write side of the underlying [*wiretest.FaultConn].
func (c *Conn) CloseWrite() error {
	return c.fc.CloseWrite()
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
	return c.fc.SetDeadline(t)
}

// SetReadDeadline forwards to [wiretest.FaultConn.SetReadDeadline].
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.fc.SetReadDeadline(t)
}

// SetWriteDeadline forwards to [wiretest.FaultConn.SetWriteDeadline].
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.fc.SetWriteDeadline(t)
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
