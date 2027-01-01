package explore

import (
	"fmt"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
)

// PacketFault defines a named UDP [wiretest.PacketAction] fault candidate for
// [T.HookPackets]. It is distinct from [wiretest.PacketFault], which configures
// seeded faults on [wiretest.WrapPacketConn].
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
	var unspecV4Ports map[uint16]struct{}
	var unspecAnyPorts map[uint16]struct{}
	for _, a := range addrs {
		if a == nil {
			panic("explore: nil net.Addr in WithPacketServers")
		}
		ap, err := netip.ParseAddrPort(a.String())
		if err != nil {
			panic(fmt.Sprintf("explore: invalid server address %q in WithPacketServers: %v", a.String(), err))
		}
		norm := normalizeAddrPort(ap)
		if norm.Addr().IsUnspecified() {
			if norm.Addr().Is4() {
				if unspecV4Ports == nil {
					unspecV4Ports = make(map[uint16]struct{})
				}
				unspecV4Ports[norm.Port()] = struct{}{}
			} else {
				if unspecAnyPorts == nil {
					unspecAnyPorts = make(map[uint16]struct{})
				}
				unspecAnyPorts[norm.Port()] = struct{}{}
			}
			continue
		}
		servers[norm] = struct{}{}
	}
	isServer := func(ap netip.AddrPort) bool {
		if !ap.IsValid() {
			return false
		}
		if _, ok := servers[ap]; ok {
			return true
		}
		if _, ok := unspecAnyPorts[ap.Port()]; ok {
			return true
		}
		if ap.Addr().Is4() {
			if _, ok := unspecV4Ports[ap.Port()]; ok {
				return true
			}
		}
		return false
	}
	return PacketOption{apply: func(c *packetConfig) {
		c.classify = func(info wiretest.PacketInfo) (string, bool) {
			from := normalizeAddrPort(info.From)
			to := normalizeAddrPort(info.To)
			fromSrv := isServer(from)
			toSrv := isServer(to)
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

// AcceptFault defines a named TCP connection fault candidate for [T.HookAccept].
type AcceptFault struct {
	name  string
	apply func(wiretest.ConnInfo)
}

// AcceptReset immediately aborts the accepted server connection with TCP RST
// (token: "reset").
func AcceptReset() AcceptFault {
	return AcceptFault{
		name: "reset",
		apply: func(info wiretest.ConnInfo) {
			_ = info.Conn.Reset()
		},
	}
}

// AcceptClose immediately closes the accepted server connection cleanly
// (token: "close").
func AcceptClose() AcceptFault {
	return AcceptFault{
		name: "close",
		apply: func(info wiretest.ConnInfo) {
			_ = info.Conn.Close()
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
			info.Conn.CutAfterBytes(dir, n, reset)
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
			AcceptClose(),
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
	unmapped := addr.WithZone("").Unmap()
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

func normalizeAddrPort(ap netip.AddrPort) netip.AddrPort {
	if !ap.IsValid() {
		return ap
	}
	return netip.AddrPortFrom(ap.Addr().WithZone("").Unmap(), ap.Port())
}

// AcceptOption configures [T.HookAccept].
type AcceptOption struct {
	apply func(*acceptConfig)
}

// WithAcceptFaults sets candidate TCP accept faults (default: [AcceptReset] and
// [AcceptClose]).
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
		removePkt := vnet.AddPacketHook(b.onPacket)
		removeConn := vnet.AddConnHook(wiretest.ConnHook{OnAccept: b.onAccept})
		x.Cleanup(func() {
			removePkt()
			removeConn()
		})
	}
	return b
}

func (b *netBinding) onPacket(info wiretest.PacketInfo) wiretest.PacketAction {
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
	return cfg.byName[act](info)
}

func (b *netBinding) onAccept(info wiretest.ConnInfo) {
	b.mu.Lock()
	cfg := b.accCfg
	b.mu.Unlock()
	if cfg == nil {
		return
	}
	if cfg.filter != nil && !cfg.filter(info) {
		return
	}
	site, ok := cfg.classify(info)
	if !ok || site == "" {
		return
	}
	act := b.x.Point(site, cfg.names...)
	if act == "" {
		return
	}
	cfg.byName[act].apply(info)
}

// HookPackets enables systematic UDP packet fault exploration on vnet. Pass
// [WithPacketServers] whenever clients open fresh ephemeral UDP sockets on
// retry so retries share one deterministic site key. HookPackets uses
// [wiretest.Net.AddPacketHook], so custom [wiretest.Net.AddPacketHook]
// callbacks that return an explicit action before HookPackets is registered
// will short-circuit exploration (use [wiretest.Net.AddPacketPolicy] to chain
// baseline policies instead). It panics if called more than once on the same
// vnet within one iteration.
func (x *T) HookPackets(vnet *wiretest.Net, opts ...PacketOption) {
	cfg := newPacketConfig(opts)
	b := x.ensureNetBinding(vnet)
	b.mu.Lock()
	if b.pktCfg != nil {
		b.mu.Unlock()
		panic("explore: HookPackets already registered on this *wiretest.Net")
	}
	b.pktCfg = cfg
	b.mu.Unlock()
}

// HookAccept enables systematic TCP connection fault exploration on vnet. Use
// [WithAcceptFilter] to target a specific listener address when multiple
// listeners share vnet. It panics if called more than once on the same vnet
// within one iteration.
func (x *T) HookAccept(vnet *wiretest.Net, opts ...AcceptOption) {
	cfg := newAcceptConfig(opts)
	b := x.ensureNetBinding(vnet)
	b.mu.Lock()
	if b.accCfg != nil {
		b.mu.Unlock()
		panic("explore: HookAccept already registered on this *wiretest.Net")
	}
	b.accCfg = cfg
	b.mu.Unlock()
}
