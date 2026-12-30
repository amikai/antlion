package explore

import (
	"fmt"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/amikai/testkit/internal/lock"
	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/internal/streamctl"
)

// PacketFault defines a named UDP [wiretest.PacketAction] fault candidate for
// [T.HookPackets].
type PacketFault struct {
	name  string
	apply func(wiretest.PacketInfo) wiretest.PacketAction
}

// PacketDrop discards the UDP datagram (token: "drop").
func PacketDrop() PacketFault {
	return PacketFault{
		name: "drop",
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Drop()
		},
	}
}

// PacketHold holds the UDP datagram until released on the [wiretest.Net]
// (token: "hold").
func PacketHold() PacketFault {
	return PacketFault{
		name: "hold",
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Hold()
		},
	}
}

// PacketDelay overrides the UDP datagram's flight delay to d (token: "delay:<d>").
// It panics if d < 0.
func PacketDelay(d time.Duration) PacketFault {
	if d < 0 {
		panic("explore: negative PacketDelay")
	}
	return PacketFault{
		name: "delay:" + d.String(),
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Delay(d)
		},
	}
}

// PacketTruncate truncates the UDP datagram payload to maxBytes
// (token: "truncate:<n>"). It panics if maxBytes < 0.
func PacketTruncate(maxBytes int) PacketFault {
	if maxBytes < 0 {
		panic("explore: negative PacketTruncate length")
	}
	return PacketFault{
		name: fmt.Sprintf("truncate:%d", maxBytes),
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Truncate(maxBytes)
		},
	}
}

// PacketCorrupt XORs byteIndex with xorMask (token: "corrupt:<idx>:0x<xx>").
// It panics if byteIndex < 0.
func PacketCorrupt(byteIndex int, xorMask byte) PacketFault {
	if byteIndex < 0 {
		panic("explore: negative PacketCorrupt index")
	}
	return PacketFault{
		name: fmt.Sprintf("corrupt:%d:0x%02x", byteIndex, xorMask),
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Corrupt(byteIndex, xorMask)
		},
	}
}

// PacketDuplicate delivers an extra copy delayed by extraDelay
// (token: "dup:<d>"). It panics if extraDelay < 0.
func PacketDuplicate(extraDelay time.Duration) PacketFault {
	if extraDelay < 0 {
		panic("explore: negative PacketDuplicate delay")
	}
	return PacketFault{
		name: "dup:" + extraDelay.String(),
		apply: func(wiretest.PacketInfo) wiretest.PacketAction {
			return wiretest.PacketAction{}.Duplicate(extraDelay)
		},
	}
}

// PacketCustom defines a custom named UDP packet fault candidate.
func PacketCustom(name string, fn func(wiretest.PacketInfo) wiretest.PacketAction) PacketFault {
	if fn == nil {
		panic("explore: nil PacketCustom callback")
	}
	_ = validateCandidateActions([]string{name})
	return PacketFault{name: name, apply: fn}
}

type packetConfig struct {
	faults   []PacketFault
	names    []string
	byName   map[string]func(wiretest.PacketInfo) wiretest.PacketAction
	filter   func(wiretest.PacketInfo) bool
	classify func(wiretest.PacketInfo) (string, bool)
}

func newPacketConfig(opts []PacketOption) *packetConfig {
	cfg := &packetConfig{
		faults:   []PacketFault{PacketDrop()},
		classify: defaultPacketSite,
	}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(cfg)
		}
	}
	names := make([]string, len(cfg.faults))
	byName := make(map[string]func(wiretest.PacketInfo) wiretest.PacketAction, len(cfg.faults))
	for i, f := range cfg.faults {
		if f.apply == nil {
			panic("explore: PacketFault has nil callback")
		}
		names[i] = f.name
		byName[f.name] = f.apply
	}
	cfg.names = validateCandidateActions(names)
	cfg.byName = byName
	return cfg
}

func defaultPacketSite(info wiretest.PacketInfo) (string, bool) {
	from := normalizeAddrPort(info.From)
	to := normalizeAddrPort(info.To)
	return "udp:" + from.String() + "->" + to.String(), true
}

// PacketOption configures [T.HookPackets].
type PacketOption struct {
	apply func(*packetConfig)
}

// WithPacketFaults sets candidate UDP faults (default: [PacketDrop]).
func WithPacketFaults(faults ...PacketFault) PacketOption {
	if len(faults) == 0 {
		panic("explore: WithPacketFaults requires at least one PacketFault")
	}
	cloned := slices.Clone(faults)
	return PacketOption{apply: func(c *packetConfig) { c.faults = cloned }}
}

// WithPacketFilter restricts UDP fault exploration to datagrams matching pred.
func WithPacketFilter(pred func(wiretest.PacketInfo) bool) PacketOption {
	return PacketOption{apply: func(c *packetConfig) { c.filter = pred }}
}

// WithPacketSite overrides the site key for a UDP datagram. Returning ok=false
// or an empty site skips fault exploration for that datagram.
func WithPacketSite(classify func(wiretest.PacketInfo) (site string, ok bool)) PacketOption {
	if classify == nil {
		panic("explore: nil WithPacketSite classifier")
	}
	return PacketOption{apply: func(c *packetConfig) { c.classify = classify }}
}

// WithPacketServers normalizes ephemeral client ports against known server
// endpoints so retries across fresh client sockets share one site key:
// "udp:<clientIP>-><serverIP:port>" for requests and
// "udp:<serverIP:port>-><clientIP>" for replies.
func WithPacketServers(addrs ...net.Addr) PacketOption {
	servers := make(map[netip.AddrPort]struct{}, len(addrs))
	for _, a := range addrs {
		if a == nil {
			panic("explore: nil net.Addr in WithPacketServers")
		}
		ap, err := netip.ParseAddrPort(a.String())
		if err != nil {
			panic(fmt.Sprintf("explore: invalid server address %q in WithPacketServers: %v", a.String(), err))
		}
		servers[normalizeAddrPort(ap)] = struct{}{}
	}
	return PacketOption{apply: func(c *packetConfig) {
		c.classify = func(info wiretest.PacketInfo) (string, bool) {
			from := normalizeAddrPort(info.From)
			to := normalizeAddrPort(info.To)
			_, fromSrv := servers[from]
			_, toSrv := servers[to]
			switch {
			case toSrv && !fromSrv:
				return "udp:" + formatHostAddr(from.Addr()) + "->" + to.String(), true
			case fromSrv && !toSrv:
				return "udp:" + from.String() + "->" + formatHostAddr(to.Addr()), true
			default:
				return "udp:" + from.String() + "->" + to.String(), true
			}
		}
	}}
}

// AcceptFault defines a named TCP connection fault candidate for [T.HookAccept]
// and [T.HookListenerAccept].
type AcceptFault struct {
	name         string
	outboundDrop wiretest.DropAction
	closesConn   bool
	apply        func(wiretest.ConnInfo)
}

// AcceptReset immediately aborts the accepted server connection with TCP RST
// (token: "reset").
func AcceptReset() AcceptFault {
	return AcceptFault{
		name:       "reset",
		closesConn: true,
		apply: func(info wiretest.ConnInfo) {
			_ = info.Conn.Reset()
		},
	}
}

// AcceptClose immediately closes the accepted server connection cleanly
// (token: "close").
func AcceptClose() AcceptFault {
	return AcceptFault{
		name:       "close",
		closesConn: true,
		apply: func(info wiretest.ConnInfo) {
			_ = info.Conn.Close()
		},
	}
}

// AcceptDropOutbound drops the next non-empty outbound server write using action
// (token: "drop-out:<action>"). It panics if action is [wiretest.DropNone].
//
// Unwrapped [*wiretest.FaultConn] server connections support at most one armed
// outbound drop per connection lifetime. Wrap the listener with
// [T.WrapListener] when combining AcceptDropOutbound([wiretest.DropSilent])
// with subsequent [T.DropReplyConn] or [T.DropReplyAddr] drops on the same
// connection.
func AcceptDropOutbound(action wiretest.DropAction) AcceptFault {
	tok := dropActionToken(action)
	return AcceptFault{
		name:         "drop-out:" + tok,
		outboundDrop: action,
		apply: func(info wiretest.ConnInfo) {
			info.Conn.DropNext(wiretest.DirOutbound, action)
		},
	}
}

// AcceptDropInbound drops the next non-empty inbound server read using action
// (token: "drop-in:<action>"). It panics if action is [wiretest.DropNone].
func AcceptDropInbound(action wiretest.DropAction) AcceptFault {
	tok := dropActionToken(action)
	return AcceptFault{
		name: "drop-in:" + tok,
		apply: func(info wiretest.ConnInfo) {
			info.Conn.DropNext(wiretest.DirInbound, action)
		},
	}
}

// AcceptCutAfterBytes disconnects the accepted connection after n bytes in dir
// (token: "cut-<dir>:<n>:<close|reset>"). It panics if n <= 0.
func AcceptCutAfterBytes(dir wiretest.Direction, n int64, reset bool) AcceptFault {
	if n <= 0 {
		panic("explore: AcceptCutAfterBytes requires n > 0")
	}
	mode := "close"
	if reset {
		mode = "reset"
	}
	tok := fmt.Sprintf("cut-%s:%d:%s", directionToken(dir), n, mode)
	return AcceptFault{
		name: tok,
		apply: func(info wiretest.ConnInfo) {
			f := info.Conn.Fault()
			f.Direction = dir
			f.DisconnectAfterBytes = n
			f.ResetOnDisconnect = reset
			info.Conn.SetFault(f)
		},
	}
}

// AcceptStall stalls transfers on the accepted connection in dir
// (token: "stall-<dir>").
func AcceptStall(dir wiretest.Direction) AcceptFault {
	tok := "stall-" + directionToken(dir)
	return AcceptFault{
		name: tok,
		apply: func(info wiretest.ConnInfo) {
			info.Conn.Stall(dir, true)
		},
	}
}

// AcceptCustom defines a custom named TCP accept fault candidate.
func AcceptCustom(name string, fn func(wiretest.ConnInfo)) AcceptFault {
	if fn == nil {
		panic("explore: nil AcceptCustom callback")
	}
	_ = validateCandidateActions([]string{name})
	return AcceptFault{name: name, apply: fn}
}

func dropActionToken(a wiretest.DropAction) string {
	switch a {
	case wiretest.DropSilent:
		return "silent"
	case wiretest.DropClose:
		return "close"
	case wiretest.DropReset:
		return "reset"
	case wiretest.DropNone:
		panic("explore: DropNone is not a fault action")
	default:
		panic(fmt.Sprintf("explore: invalid DropAction(%d)", uint8(a)))
	}
}

func directionToken(d wiretest.Direction) string {
	switch d {
	case wiretest.DirBoth:
		return "both"
	case wiretest.DirInbound:
		return "in"
	case wiretest.DirOutbound:
		return "out"
	default:
		panic(fmt.Sprintf("explore: invalid Direction(%d)", uint8(d)))
	}
}

type acceptConfig struct {
	faults   []AcceptFault
	names    []string
	byName   map[string]AcceptFault
	filter   func(wiretest.ConnInfo) bool
	classify func(wiretest.ConnInfo) (string, bool)
}

func newAcceptConfig(opts []AcceptOption) *acceptConfig {
	cfg := &acceptConfig{
		faults: []AcceptFault{
			AcceptReset(),
			AcceptDropOutbound(wiretest.DropReset),
		},
		classify: defaultAcceptSite,
	}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(cfg)
		}
	}
	names := make([]string, len(cfg.faults))
	byName := make(map[string]AcceptFault, len(cfg.faults))
	for i, f := range cfg.faults {
		if f.apply == nil {
			panic("explore: AcceptFault has nil callback")
		}
		names[i] = f.name
		byName[f.name] = f
	}
	cfg.names = validateCandidateActions(names)
	cfg.byName = byName
	return cfg
}

func defaultAcceptSite(info wiretest.ConnInfo) (string, bool) {
	clientHost := stripPortOrRaw(addrString(info.ClientAddr))
	serverAddr := addrString(info.ServerAddr)
	return "tcp:" + clientHost + "->" + serverAddr, true
}

func addrString(a net.Addr) string {
	if a == nil {
		return ""
	}
	return a.String()
}

func formatHostAddr(addr netip.Addr) string {
	unmapped := addr.Unmap()
	if unmapped.Is6() {
		return "[" + unmapped.String() + "]"
	}
	return unmapped.String()
}

func stripPortOrRaw(raw string) string {
	if ap, err := netip.ParseAddrPort(raw); err == nil {
		return formatHostAddr(ap.Addr())
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		if ip, ipErr := netip.ParseAddr(host); ipErr == nil {
			return formatHostAddr(ip)
		}
		return host
	}
	return raw
}

// AcceptOption configures [T.HookAccept] and [T.HookListenerAccept].
type AcceptOption struct {
	apply func(*acceptConfig)
}

// WithAcceptFaults sets candidate TCP accept faults (default: [AcceptReset] and
// [AcceptDropOutbound]([wiretest.DropReset])).
func WithAcceptFaults(faults ...AcceptFault) AcceptOption {
	if len(faults) == 0 {
		panic("explore: WithAcceptFaults requires at least one AcceptFault")
	}
	cloned := slices.Clone(faults)
	return AcceptOption{apply: func(c *acceptConfig) { c.faults = cloned }}
}

// WithAcceptFilter restricts TCP accept fault exploration to connections
// matching pred.
func WithAcceptFilter(pred func(wiretest.ConnInfo) bool) AcceptOption {
	return AcceptOption{apply: func(c *acceptConfig) { c.filter = pred }}
}

// WithAcceptSite overrides the site key for an accepted TCP connection.
// Returning ok=false or an empty site skips fault exploration for that connection.
func WithAcceptSite(classify func(wiretest.ConnInfo) (site string, ok bool)) AcceptOption {
	if classify == nil {
		panic("explore: nil WithAcceptSite classifier")
	}
	return AcceptOption{apply: func(c *acceptConfig) { c.classify = classify }}
}

type netBinding struct {
	x      *T
	vnet   *wiretest.Net
	mu     lock.Mutex
	pktCfg *packetConfig
	accCfg *acceptConfig
}

type listenerBinding struct {
	x      *T
	ln     *wiretest.StreamListener
	mu     lock.Mutex
	accCfg *acceptConfig
}

func (x *T) ensureNetBinding(vnet *wiretest.Net) *netBinding {
	if vnet == nil {
		panic("explore: nil *wiretest.Net")
	}
	x.iter.netMu.Lock()
	b, exists := x.iter.nets[vnet]
	if !exists {
		b = &netBinding{x: x, vnet: vnet}
		x.iter.nets[vnet] = b
	}
	x.iter.netMu.Unlock()

	if !exists {
		vnet.SetOnPacket(b.onPacket)
		vnet.SetOnAccept(b.onAccept)
	}
	return b
}

func (x *T) ensureListenerBinding(ln *wiretest.StreamListener) *listenerBinding {
	if ln == nil {
		panic("explore: nil *wiretest.StreamListener")
	}
	x.iter.netMu.Lock()
	b, exists := x.iter.listeners[ln]
	if !exists {
		b = &listenerBinding{x: x, ln: ln}
		x.iter.listeners[ln] = b
	}
	x.iter.netMu.Unlock()

	if !exists {
		ln.SetOnAccept(b.onAccept)
	}
	return b
}

func (b *netBinding) onPacket(info wiretest.PacketInfo) wiretest.PacketAction {
	if b.x.iter.consumeArmedPacketDrop(info.To) {
		b.x.bumpProgress()
		return wiretest.PacketAction{}.Drop()
	}

	b.mu.Lock()
	cfg := b.pktCfg
	b.mu.Unlock()
	if cfg == nil {
		return wiretest.PacketAction{}
	}

	if cfg.filter != nil && !cfg.filter(info) {
		return wiretest.PacketAction{}
	}
	site, ok := cfg.classify(info)
	if !ok || site == "" {
		return wiretest.PacketAction{}
	}

	act := b.x.Point(site, cfg.names...)
	if act == "" {
		return wiretest.PacketAction{}
	}
	fn := cfg.byName[act]
	return fn(info)
}

func (b *netBinding) onAccept(info wiretest.ConnInfo) {
	b.x.iter.trackConn(info.ClientAddr, info.Conn)

	b.mu.Lock()
	cfg := b.accCfg
	b.mu.Unlock()
	if cfg != nil {
		evalAcceptFault(b.x, cfg, info)
	}
}

func (b *listenerBinding) onAccept(info wiretest.ConnInfo) {
	b.x.iter.trackConn(info.ClientAddr, info.Conn)

	b.mu.Lock()
	cfg := b.accCfg
	b.mu.Unlock()
	if cfg != nil {
		evalAcceptFault(b.x, cfg, info)
	}
}

func evalAcceptFault(x *T, cfg *acceptConfig, info wiretest.ConnInfo) {
	if cfg.filter != nil && !cfg.filter(info) {
		return
	}
	site, ok := cfg.classify(info)
	if !ok || site == "" {
		return
	}
	act := x.Point(site, cfg.names...)
	if act == "" {
		return
	}
	fault := cfg.byName[act]
	if fault.outboundDrop != wiretest.DropNone {
		x.armConnDrop(info.Conn, fault.outboundDrop)
		return
	}
	fault.apply(info)
	if fault.closesConn {
		x.iter.markConnClosed(info.Conn)
	}
}

// AttachNet installs x's unified SetOnPacket and SetOnAccept multiplexer on
// vnet without enabling automatic packet or accept faults. It tracks accepted
// [*wiretest.FaultConn] endpoints by client address so [T.DropReplyConn],
// [T.DropReplyAddr], [T.ConnFor], and [T.DropReplyPacket] work inside
// protocol-double SetOn* hooks.
func (x *T) AttachNet(vnet *wiretest.Net) {
	_ = x.ensureNetBinding(vnet)
}

// HookPackets enables systematic UDP packet fault exploration on vnet via
// [wiretest.Net.SetOnPacket], composing with [T.AttachNet], [T.HookAccept], and
// [T.DropReplyPacket] on the same [wiretest.Net].
func (x *T) HookPackets(vnet *wiretest.Net, opts ...PacketOption) {
	cfg := newPacketConfig(opts)
	b := x.ensureNetBinding(vnet)
	b.mu.Lock()
	b.pktCfg = cfg
	b.mu.Unlock()
}

// HookAccept enables systematic TCP connection fault exploration on vnet via
// [wiretest.Net.SetOnAccept], composing with [T.AttachNet], [T.HookPackets], and
// [T.DropReplyConn] on the same [wiretest.Net].
func (x *T) HookAccept(vnet *wiretest.Net, opts ...AcceptOption) {
	cfg := newAcceptConfig(opts)
	b := x.ensureNetBinding(vnet)
	b.mu.Lock()
	b.accCfg = cfg
	b.mu.Unlock()
}

// TrackListenerAccept installs SetOnAccept on ln solely to track accepted
// [*wiretest.FaultConn] connections in LIFO order for [T.DropReplyConn],
// [T.DropReplyAddr], and [T.ConnFor].
func (x *T) TrackListenerAccept(ln *wiretest.StreamListener) {
	_ = x.ensureListenerBinding(ln)
}

// HookListenerAccept tracks accepted connections on ln for [T.DropReplyConn]
// and explores systematic TCP accept faults via [wiretest.StreamListener.SetOnAccept].
func (x *T) HookListenerAccept(ln *wiretest.StreamListener, opts ...AcceptOption) {
	cfg := newAcceptConfig(opts)
	b := x.ensureListenerBinding(ln)
	b.mu.Lock()
	b.accCfg = cfg
	b.mu.Unlock()
}

// ConnFor returns the newest tracked server [wiretest.FaultControl] accepted
// for client, if any.
func (x *T) ConnFor(client netip.AddrPort) (wiretest.FaultControl, bool) {
	return x.iter.connForAddrPort(normalizeAddrPort(client))
}

// DropReplyConn arms fc.DropNext([wiretest.DirOutbound], action) on the live
// server [*wiretest.FaultConn] accepted for client. If [T.WrapConn] or
// [T.WrapListener] wraps that connection, any queued or migrated outbound reply
// drop is owned by the next non-empty [Conn.Write] attempt (without counting
// that write as a separate [Conn.Write] fault site) and is disarmed if that
// write fails before consuming the drop so later retries are not dropped.
// Unwrapped [*wiretest.FaultConn] connections support at most one armed
// outbound drop per connection lifetime. Wrap persistent connections with
// [T.WrapListener] or [T.WrapConn] when exploring [wiretest.DropSilent] retries
// or queuing multiple reply drops. DropReplyConn fails the iteration via
// [T.Fatalf] if action is [wiretest.DropNone], no connection is tracked for
// client, or a second drop is armed on an unwrapped connection. It panics if
// action is not a valid [wiretest.DropAction].
func (x *T) DropReplyConn(client netip.AddrPort, action wiretest.DropAction) {
	x.Helper()
	if action == wiretest.DropNone {
		x.Fatalf("explore: DropReplyConn requires a non-zero DropAction")
	}
	_ = dropActionToken(action)
	norm := normalizeAddrPort(client)
	fc, ok := x.iter.connForAddrPort(norm)
	if !ok {
		x.Fatalf("explore: DropReplyConn(%s): no tracked server FaultConn (call AttachNet, HookAccept, TrackListenerAccept, or WrapListener first)", norm)
	}
	x.armConnDrop(fc, action)
}

// DropReplyAddr parses clientAddr ("host:port", or a non-IP endpoint key such
// as "pipe" on a wrapped [wiretest.PipeListener]) and arms a one-shot outbound
// drop on the tracked server [*wiretest.FaultConn]. On wrapped connections, the
// queued or migrated drop is owned by the next non-empty [Conn.Write] attempt
// and disarmed if that write fails before consuming it. Unwrapped
// [*wiretest.FaultConn] connections support at most one armed outbound drop per
// connection lifetime. Wrap persistent connections with [T.WrapListener] or
// [T.WrapConn] when exploring [wiretest.DropSilent] retries or queuing multiple
// reply drops. It panics if action is not a valid [wiretest.DropAction].
func (x *T) DropReplyAddr(clientAddr string, action wiretest.DropAction) {
	x.Helper()
	if action == wiretest.DropNone {
		x.Fatalf("explore: DropReplyAddr requires a non-zero DropAction")
	}
	_ = dropActionToken(action)
	if ap, err := netip.ParseAddrPort(clientAddr); err == nil {
		x.DropReplyConn(ap, action)
		return
	}
	fc, ok := x.iter.connForRaw(clientAddr)
	if !ok {
		x.Fatalf("explore: DropReplyAddr(%q): no tracked server FaultConn (call AttachNet, HookAccept, TrackListenerAccept, or WrapListener first)", clientAddr)
	}
	x.armConnDrop(fc, action)
}

// DropReplyPacket arms a one-shot UDP drop on attached [wiretest.Net] instances
// for the next outbound datagram addressed to client without counting that
// reply as a separate [T.HookPackets] fault site. DropReplyPacket fails the
// iteration via [T.Fatalf] if no [wiretest.Net] has been attached via
// [T.AttachNet] or [T.HookPackets].
func (x *T) DropReplyPacket(client netip.AddrPort) {
	x.Helper()
	norm := normalizeAddrPort(client)
	x.iter.netMu.Lock()
	attached := len(x.iter.nets)
	if attached > 0 {
		x.iter.dropPacket[norm]++
	}
	x.iter.netMu.Unlock()

	if attached == 0 {
		x.Fatalf("explore: DropReplyPacket(%s): no attached *wiretest.Net (call AttachNet or HookPackets first)", norm)
	}
}

func normalizeAddrPort(ap netip.AddrPort) netip.AddrPort {
	if !ap.IsValid() {
		return ap
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

func (s *iterState) trackConn(clientAddr net.Addr, fc wiretest.FaultControl) {
	if fc == nil || clientAddr == nil {
		return
	}
	raw := clientAddr.String()
	ap, hasAP := netip.ParseAddrPort(raw)
	if hasAP == nil {
		ap = normalizeAddrPort(ap)
	}

	s.netMu.Lock()
	if s.closedFaultConns[fc] {
		s.netMu.Unlock()
		return
	}
	if hasAP == nil {
		s.connsByAddr[ap] = appendUniqueLIFO(s.connsByAddr[ap], fc)
	}
	if raw != "" {
		s.connsByRaw[raw] = appendUniqueLIFO(s.connsByRaw[raw], fc)
	}
	s.netMu.Unlock()
}

type connDropState struct {
	wrapCount       int
	unwrappedAction wiretest.DropAction
	queue           []wiretest.DropAction
}

func (s *iterState) ensureConnDropLocked(fc wiretest.FaultControl) *connDropState {
	st := s.connDrops[fc]
	if st == nil {
		st = &connDropState{}
		s.connDrops[fc] = st
	}
	return st
}

func (s *iterState) registerWrappedConn(fc wiretest.FaultControl, b streamctl.Backend) *connGate {
	if fc == nil {
		return nil
	}
	s.netMu.Lock()
	defer s.netMu.Unlock()

	st := s.ensureConnDropLocked(fc)
	st.wrapCount++
	if st.wrapCount == 1 && st.unwrappedAction != wiretest.DropNone {
		if b.TakeOutboundDrop(uint8(st.unwrappedAction)) {
			st.queue = append(st.queue, st.unwrappedAction)
		}
		st.unwrappedAction = wiretest.DropNone
	}

	gate := s.connGates[fc]
	if gate == nil {
		gate = newConnGate(s.closedFaultConns[fc])
		s.connGates[fc] = gate
	}
	return gate
}

func (s *iterState) untrackConnLocked(fc wiretest.FaultControl) {
	delete(s.connDrops, fc)
	for ap, list := range s.connsByAddr {
		next := removeConn(list, fc)
		if len(next) == 0 {
			delete(s.connsByAddr, ap)
		} else {
			s.connsByAddr[ap] = next
		}
	}
	for raw, list := range s.connsByRaw {
		next := removeConn(list, fc)
		if len(next) == 0 {
			delete(s.connsByRaw, raw)
		} else {
			s.connsByRaw[raw] = next
		}
	}
}

func (s *iterState) untrackConn(fc wiretest.FaultControl) {
	if fc == nil {
		return
	}
	s.netMu.Lock()
	s.untrackConnLocked(fc)
	s.netMu.Unlock()
}

func (s *iterState) markConnClosed(fc wiretest.FaultControl) {
	if fc == nil {
		return
	}
	s.netMu.Lock()
	s.closedFaultConns[fc] = true
	gate := s.connGates[fc]
	s.untrackConnLocked(fc)
	s.netMu.Unlock()
	if gate != nil {
		gate.markClosed()
	}
}

func (s *iterState) connForAddrPort(ap netip.AddrPort) (wiretest.FaultControl, bool) {
	s.netMu.Lock()
	list := s.connsByAddr[ap]
	var fc wiretest.FaultControl
	if len(list) > 0 {
		fc = list[len(list)-1]
	}
	s.netMu.Unlock()
	return fc, fc != nil
}

func (s *iterState) connForRaw(raw string) (wiretest.FaultControl, bool) {
	s.netMu.Lock()
	list := s.connsByRaw[raw]
	var fc wiretest.FaultControl
	if len(list) > 0 {
		fc = list[len(list)-1]
	}
	s.netMu.Unlock()
	return fc, fc != nil
}

func (x *T) armConnDrop(fc wiretest.FaultControl, action wiretest.DropAction) {
	x.Helper()
	if fc == nil || action == wiretest.DropNone {
		return
	}
	_ = dropActionToken(action)

	var overlap bool
	func() {
		x.iter.netMu.Lock()
		defer x.iter.netMu.Unlock()

		st := x.iter.ensureConnDropLocked(fc)
		if st.wrapCount > 0 {
			st.queue = append(st.queue, action)
		} else if st.unwrappedAction != wiretest.DropNone {
			overlap = true
		} else {
			fc.DropNext(wiretest.DirOutbound, action)
			st.unwrappedAction = action
		}
	}()

	if overlap {
		x.Fatalf("explore: second outbound reply drop armed on unwrapped FaultControl (unwrapped connections support at most one outbound drop per connection lifetime; wrap with T.WrapListener or T.WrapConn for persistent connections or multiple drops)")
	}
}

func (s *iterState) popQueuedConnDrop(fc wiretest.FaultControl) (wiretest.DropAction, bool) {
	if fc == nil {
		return wiretest.DropNone, false
	}
	s.netMu.Lock()
	var act wiretest.DropAction
	var ok bool
	if st := s.connDrops[fc]; st != nil && len(st.queue) > 0 {
		act = st.queue[0]
		ok = true
		if len(st.queue) == 1 {
			st.queue = nil
		} else {
			st.queue = st.queue[1:]
		}
	}
	s.netMu.Unlock()
	return act, ok
}

func (s *iterState) consumeArmedPacketDrop(to netip.AddrPort) bool {
	norm := normalizeAddrPort(to)
	s.netMu.Lock()
	n := s.dropPacket[norm]
	if n > 0 {
		if n == 1 {
			delete(s.dropPacket, norm)
		} else {
			s.dropPacket[norm] = n - 1
		}
	}
	s.netMu.Unlock()
	return n > 0
}

func appendUniqueLIFO(list []wiretest.FaultControl, fc wiretest.FaultControl) []wiretest.FaultControl {
	list = removeConn(list, fc)
	return append(list, fc)
}

func removeConn(list []wiretest.FaultControl, target wiretest.FaultControl) []wiretest.FaultControl {
	idx := slices.Index(list, target)
	if idx < 0 {
		return list
	}
	return slices.Delete(list, idx, idx+1)
}
