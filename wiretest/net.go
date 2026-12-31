package wiretest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest/internal/core"
)

const (
	firstEphemeralPort = 40000
	lastEphemeralPort  = 65535
)

var (
	ipv4Loopback = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	ipv6Loopback = netip.AddrFrom16([16]byte{15: 1})
	ipv4Bcast    = netip.AddrFrom4([4]byte{255, 255, 255, 255})

	errWriteToConnected = net.ErrWriteToConnected
	errWriteUnconnected = syscall.EDESTADDRREQ

	_ net.PacketConn = (*PacketEndpoint)(nil)
	_ net.Conn       = (*PacketEndpoint)(nil)
	_ net.Listener   = (*StreamListener)(nil)
)

type linkKey struct {
	from netip.AddrPort
	to   netip.AddrPort
}

func (sel linkKey) covers(target linkKey) bool {
	return selectorCovers(sel.from, target.from) && selectorCovers(sel.to, target.to)
}

func selectorCovers(sel, target netip.AddrPort) bool {
	if sel.Addr() != target.Addr() {
		if !sel.Addr().IsUnspecified() || sel.Addr().Is4() != target.Addr().Is4() {
			return false
		}
	}
	return sel.Port() == 0 || sel.Port() == target.Port()
}

type routedPacket struct {
	fromHost hostID
	toHost   hostID
	link     linkKey
	linkSeq  uint64
	isDup    bool
	from     netip.AddrPort
	data     []byte
	queueCap int
	origDel  time.Duration
}

type heldPacket struct {
	routedPacket
	delay time.Duration
}

type eventKind uint8

const (
	evPacketDeliver eventKind = iota + 1
	evBlackholeCheck
	evKeepAliveCheck
)

type scheduledEvent struct {
	kind     eventKind
	pkt      routedPacket
	stream   *activeStream
	fromCli  bool
	writeSeq uint64
	kaGen    uint64
}

type traceDispatch struct {
	ev      TraceEvent
	payload []byte
}

type packetPolicyEntry struct {
	id  uint64
	pol PacketPolicy
}

type packetHookFunc func(PacketInfo) PacketAction

func (f packetHookFunc) PreFanout(PacketInfo) (PacketAction, error) { return PacketAction{}, nil }
func (f packetHookFunc) PostFanout(info PacketInfo) (PacketAction, bool) {
	act := f(info)
	return act, act.isExplicit()
}

type connHookEntry struct {
	id   uint64
	hook ConnHook
}

type observerEntry struct {
	id  uint64
	obs Observer
}

type activeStream struct {
	seq                 uint64
	clientSeq           uint64
	ln                  *StreamListener
	cliHost             hostID
	srvHost             hostID
	dialedAP            netip.AddrPort
	cliAP               netip.AddrPort
	srvAP               netip.AddrPort
	cliAddr             net.Addr
	srvAddr             net.Addr
	srvConn             *StreamConn
	cliConn             *StreamConn
	dialC2SCfg          StreamConfig
	dialS2CCfg          StreamConfig
	accepted            bool
	cliCrashed          bool
	srvCrashed          bool
	cliToSrvBlocked     bool
	srvToCliBlocked     bool
	cliToSrvPartBlocked bool
	srvToCliPartBlocked bool
	dirty               bool
	synthEpochSeq       uint64
	cliUnackedSeq       uint64
	cliUnackedSince     time.Time
	srvUnackedSeq       uint64
	srvUnackedSince     time.Time
	cliBlackholeSeq     uint64
	srvBlackholeSeq     uint64
	cliKeepAliveGen     uint64
	srvKeepAliveGen     uint64
	cliKeepAliveOn      bool
	srvKeepAliveOn      bool
	cliKeepAliveCfg     net.KeepAliveConfig
	srvKeepAliveCfg     net.KeepAliveConfig
}

type pendingTCPDial struct {
	seq           uint64
	clientSeq     uint64
	cliHost       hostID
	srvHost       hostID
	cliAP         netip.AddrPort
	srvAP         netip.AddrPort
	ctxDone       <-chan struct{}
	blockedDone   <-chan struct{}
	ln            *StreamListener
	handshaking   bool
	blocked       bool
	blockedByPart bool
	blockWake     chan struct{}
	closeErr      error
	srvConn       *StreamConn
}

func (pd *pendingTCPDial) ended() bool {
	if pd.closeErr != nil || chanClosed(pd.ctxDone) {
		return true
	}
	return pd.blocked && chanClosed(pd.blockedDone)
}

type tcpDialQueue []*pendingTCPDial

func (q tcpDialQueue) refuseLocked(match func(*pendingTCPDial) bool) {
	for _, pd := range q {
		if pd.closeErr != nil || pd.blocked || !match(pd) {
			continue
		}
		pd.closeErr = syscall.ECONNREFUSED
		core.NotifyChan(&pd.blockWake)
	}
}

func (q tcpDialQueue) closeLocked(err error) {
	for _, pd := range q {
		if pd.ended() {
			continue
		}
		pd.closeErr = err
		core.NotifyChan(&pd.blockWake)
	}
}

func (q tcpDialQueue) remove(target *pendingTCPDial) tcpDialQueue {
	if idx := slices.Index(q, target); idx >= 0 {
		return slices.Delete(q, idx, idx+1)
	}
	return q
}

type hostPortKey struct {
	host hostID
	ip   netip.Addr
}

// Net is an in-memory IPv4 and IPv6 virtual network switch that routes TCP
// streams ([StreamListener], [StreamConn]) and UDP datagrams ([PacketEndpoint])
// across isolated [Host] namespaces.
//
// Topology methods change reachability at runtime: [Net.SetPartition],
// [Net.PartitionHalves], [Net.PartitionBridge], [Net.PartitionMajoritiesRing],
// and [Net.Isolate] blackhole traffic ([Net.Heal] and [Net.HealAll] restore
// it); [Net.Hold] queues datagrams and stream writes in flight until
// [Net.Release] or [Net.ReleaseAll] delivers them together; and
// [Net.RefuseDials], [Net.CloseConnections], and [Net.ResetConnections] reject
// or cut TCP streams. Address parameters act as selectors: a [*net.TCPAddr] or
// [*net.UDPAddr] with a non-zero port matches one endpoint, while a
// [*net.IPAddr] or port 0 matches all ports on that IP.
//
// [StreamConfig] and [PacketConfig] configure seeded link faults switch-wide or
// on one directed path ([Net.SetLinkStreamConfig], [Net.SetLinkPacketConfig]).
// [Net.AddPacketHook], [Net.AddPacketPolicy], and [Net.AddConnHook] intercept
// individual datagrams or TCP handshakes and accepts, and [Net.AddObserver]
// delivers [TraceEvent] records to [TraceBuffer] or custom [Observer] taps.
//
// Sending UDP to a partitioned, isolated, paused, or lossy path returns
// (len(p), nil) like an OS UDP socket dropping packets downstream; sending on a
// closed endpoint or to an incompatible address family returns an error
// immediately. [StreamListener.Accept] timeout errors report "tcp" and
// [PacketEndpoint] deadline errors report "udp" in [*net.OpError.Net] rather
// than family-specific names.
//
// When running inside [testing/synctest.Test], create [Net] and all of its
// hosts and endpoints inside the bubble callback and call [Net.Close] before
// returning; crossing a bubble boundary panics under [testing/synctest].
type Net struct {
	mu        lock.Mutex
	seed      uint64
	pktCfg    PacketConfig
	streamCfg StreamConfig
	resolver  *net.Resolver

	closeCtx    context.Context
	closeCancel context.CancelFunc
	closed      bool
	closedCh    chan struct{}
	partWake    chan struct{}

	events          core.EventHeap[scheduledEvent]
	inFlightPackets int
	sched           *core.Scheduler

	nextHostID  hostID
	hosts       map[hostID]*hostState
	ipToHost    map[netip.Addr]hostID
	subnetBcast map[netip.Addr]bool

	tcpPortOffsets map[hostPortKey]int
	udpPortOffsets map[hostPortKey]int
	tcpListeners   map[hostAddrPort]*StreamListener
	tcpClientPorts map[hostAddrPort]uint64
	dialTagSeq     uint64
	udpEndpoints   map[hostAddrPort]*PacketEndpoint
	streams        map[*StreamConn]*activeStream

	blockedDials tcpDialQueue

	partitions     map[linkKey]bool
	isolated       map[netip.AddrPort]bool
	holds          map[linkKey]bool
	refused        map[netip.AddrPort]bool
	held           []heldPacket
	linkPktCfgs    map[linkKey]PacketConfig
	linkStreamCfgs map[linkKey]StreamConfig

	linkRNGs map[linkKey]*packetFaultRNG
	pktSeq   map[linkKey]uint64
	maxDeliv map[linkKey]uint64
	traceSeq uint64
	connSeq  uint64

	nextHookID     uint64
	packetPolicies []packetPolicyEntry
	connHooks      []connHookEntry
	policyFactory  StreamPolicyFactory
	observers      []observerEntry

	pktStats    PacketStats
	streamStats StreamStats
}

// NewNet creates a virtual network switch seeded deterministically by seed.
func NewNet(seed uint64) *Net {
	ctx, cancel := context.WithCancel(context.Background())
	n := &Net{
		seed:           seed,
		closeCtx:       ctx,
		closeCancel:    cancel,
		closedCh:       make(chan struct{}),
		partWake:       make(chan struct{}),
		nextHostID:     defaultHostID,
		hosts:          map[hostID]*hostState{defaultHostID: {id: defaultHostID, groups: make(map[netip.Addr]bool)}},
		ipToHost:       make(map[netip.Addr]hostID),
		subnetBcast:    make(map[netip.Addr]bool),
		tcpPortOffsets: make(map[hostPortKey]int),
		udpPortOffsets: make(map[hostPortKey]int),
		tcpListeners:   make(map[hostAddrPort]*StreamListener),
		tcpClientPorts: make(map[hostAddrPort]uint64),
		udpEndpoints:   make(map[hostAddrPort]*PacketEndpoint),
		streams:        make(map[*StreamConn]*activeStream),
		partitions:     make(map[linkKey]bool),
		isolated:       make(map[netip.AddrPort]bool),
		holds:          make(map[linkKey]bool),
		refused:        make(map[netip.AddrPort]bool),
		linkPktCfgs:    make(map[linkKey]PacketConfig),
		linkStreamCfgs: make(map[linkKey]StreamConfig),
		linkRNGs:       make(map[linkKey]*packetFaultRNG),
		pktSeq:         make(map[linkKey]uint64),
		maxDeliv:       make(map[linkKey]uint64),
	}
	n.sched = core.NewScheduler(
		&n.mu,
		&n.closed,
		n.closedCh,
		func() (time.Time, bool) {
			ev, ok := n.events.Peek()
			if !ok {
				return time.Time{}, false
			}
			return ev.At, true
		},
		func(now time.Time) func() {
			post, aborts := n.flushDueLocked(now)
			if len(post) == 0 && len(aborts) == 0 {
				return nil
			}
			return func() {
				n.finishPostUnlock(post, aborts)
			}
		},
	)
	return n
}

func (n *Net) finishPostUnlock(post []traceDispatch, aborts []*StreamConn) {
	if len(aborts) > 0 {
		n.abortStreamLocalAfterUnlock(aborts)
	}
	if len(post) > 0 {
		n.dispatchTrace(post)
	}
}

// AddPacketPolicy appends a two-phase [PacketPolicy] and returns an idempotent
// remove function.
func (n *Net) AddPacketPolicy(p PacketPolicy) func() {
	if p == nil {
		panic("wiretest: nil PacketPolicy")
	}
	n.mu.Lock()
	n.nextHookID++
	id := n.nextHookID
	n.packetPolicies = append(n.packetPolicies, packetPolicyEntry{id: id, pol: p})
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.packetPolicies = slices.DeleteFunc(n.packetPolicies, func(e packetPolicyEntry) bool { return e.id == id })
		n.mu.Unlock()
	}
}

// AddPacketHook appends a Post-Fanout callback to the packet policy chain and
// returns an idempotent remove function. Returning a non-zero PacketAction
// short-circuits subsequent policies.
func (n *Net) AddPacketHook(fn func(PacketInfo) PacketAction) func() {
	if fn == nil {
		panic("wiretest: nil packet hook")
	}
	return n.AddPacketPolicy(packetHookFunc(fn))
}

// AddConnHook appends a [ConnHook] (OnHandshake / OnAccept) to n and returns
// an idempotent remove function.
func (n *Net) AddConnHook(h ConnHook) func() {
	n.mu.Lock()
	n.nextHookID++
	id := n.nextHookID
	n.connHooks = append(n.connHooks, connHookEntry{id: id, hook: h})
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.connHooks = slices.DeleteFunc(n.connHooks, func(e connHookEntry) bool { return e.id == id })
		n.mu.Unlock()
	}
}

// SetStreamPolicyFactory installs or clears the [StreamPolicyFactory] used for
// newly established TCP streams.
func (n *Net) SetStreamPolicyFactory(f StreamPolicyFactory) {
	n.mu.Lock()
	n.policyFactory = f
	n.mu.Unlock()
}

// AddObserver appends a read-only [Observer] tap and returns an idempotent
// remove function. When no observers are attached, zero trace allocations occur.
func (n *Net) AddObserver(obs Observer) func() {
	if obs == nil {
		panic("wiretest: nil Observer")
	}
	n.mu.Lock()
	n.nextHookID++
	id := n.nextHookID
	n.observers = append(n.observers, observerEntry{id: id, obs: obs})
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.observers = slices.DeleteFunc(n.observers, func(e observerEntry) bool { return e.id == id })
		n.mu.Unlock()
	}
}

// SetResolver installs a custom DNS resolver used for non-literal hostnames.
func (n *Net) SetResolver(r *net.Resolver) {
	n.mu.Lock()
	n.resolver = r
	n.mu.Unlock()
}

// Resolver returns the configured custom resolver, or nil.
func (n *Net) Resolver() *net.Resolver {
	n.mu.Lock()
	r := n.resolver
	n.mu.Unlock()
	return r
}

func (n *Net) recordTraceLocked(post *[]traceDispatch, ev TraceEvent, payload []byte) {
	if len(n.observers) == 0 {
		return
	}
	n.traceSeq++
	ev.Seq = n.traceSeq
	ev.PayloadLen = len(payload)
	*post = append(*post, traceDispatch{ev: ev, payload: payload})
}

func (n *Net) dispatchTrace(batch []traceDispatch) {
	if len(batch) == 0 {
		return
	}
	n.mu.Lock()
	if len(n.observers) == 0 {
		n.mu.Unlock()
		return
	}
	obs := make([]Observer, len(n.observers))
	for i, e := range n.observers {
		obs[i] = e.obs
	}
	n.mu.Unlock()
	for _, d := range batch {
		for _, o := range obs {
			o.OnEvent(d.ev, d.payload)
		}
	}
}

func (n *Net) snapshotPacketPoliciesLocked() []PacketPolicy {
	if len(n.packetPolicies) == 0 {
		return nil
	}
	out := make([]PacketPolicy, len(n.packetPolicies))
	for i, e := range n.packetPolicies {
		out[i] = e.pol
	}
	return out
}

func (n *Net) snapshotConnHooksLocked(ln *StreamListener) []ConnHook {
	var out []ConnHook
	for _, e := range n.connHooks {
		out = append(out, e.hook)
	}
	if ln != nil {
		ln.mu.Lock()
		for _, e := range ln.hooks {
			out = append(out, e.hook)
		}
		ln.mu.Unlock()
	}
	return out
}

func runHandshakeHooks(hooks []ConnHook, info ConnInfo) {
	for _, h := range hooks {
		if h.OnHandshake != nil {
			h.OnHandshake(info)
		}
	}
}

func runAcceptHooks(hooks []ConnHook, info ConnInfo) {
	for _, h := range hooks {
		if h.OnAccept != nil {
			h.OnAccept(info)
		}
	}
}

func (n *Net) ensureHostForIPLocked(ip netip.Addr) hostID {
	ip = ip.WithZone("").Unmap()
	if ip.IsLoopback() || ip.IsUnspecified() || !ip.IsValid() {
		return defaultHostID
	}
	if id, ok := n.ipToHost[ip]; ok {
		return id
	}
	n.nextHostID++
	id := n.nextHostID
	n.hosts[id] = &hostState{
		id:       id,
		prefixes: []netip.Prefix{netip.PrefixFrom(ip, ip.BitLen())},
		ips:      []netip.Addr{ip},
		groups:   make(map[netip.Addr]bool),
	}
	n.ipToHost[ip] = id
	return id
}

func (n *Net) resolveHostForAddrPortLocked(explicit hostID, ap netip.AddrPort) (hostID, error) {
	ip := ap.Addr().WithZone("").Unmap()
	if explicit != 0 {
		if ip.IsLoopback() || ip.IsUnspecified() {
			return explicit, nil
		}
		if owner, ok := n.ipToHost[ip]; ok && owner != explicit {
			return 0, syscall.EADDRNOTAVAIL
		}
		hs := n.hosts[explicit]
		if hs != nil && !hs.ownsIP(ip) {
			return 0, syscall.EADDRNOTAVAIL
		}
		return explicit, nil
	}
	return n.ensureHostForIPLocked(ip), nil
}

func parseVirtualHostPort(address string) (netip.AddrPort, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return netip.AddrPort{}, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return netip.AddrPort{}, fmt.Errorf("wiretest: invalid port %q", portStr)
	}
	if host == "" {
		return netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(port)), nil
	}
	if strings.EqualFold(host, "localhost") {
		return netip.AddrPortFrom(ipv4Loopback, uint16(port)), nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("wiretest: invalid IP %q: %w", host, err)
	}
	return netip.AddrPortFrom(ip.WithZone("").Unmap(), uint16(port)), nil
}

func parseVirtualNetworkFamily(network, kind string) (family string, err error) {
	switch network {
	case kind:
		return "", nil
	case kind + "4":
		return "4", nil
	case kind + "6":
		return "6", nil
	default:
		return "", net.UnknownNetworkError(network)
	}
}

func parseBindAddr(address, family string) (netip.AddrPort, bool, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return netip.AddrPort{}, false, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return netip.AddrPort{}, false, fmt.Errorf("wiretest: invalid port %q", portStr)
	}
	var ip netip.Addr
	switch {
	case host == "":
		switch family {
		case "4":
			ip = netip.IPv4Unspecified()
		case "6":
			return netip.AddrPortFrom(netip.IPv6Unspecified(), uint16(port)), true, nil
		default:
			return netip.AddrPortFrom(netip.IPv6Unspecified(), uint16(port)), false, nil
		}
	case strings.EqualFold(host, "localhost"):
		if family == "6" {
			ip = ipv6Loopback
		} else {
			ip = ipv4Loopback
		}
	default:
		parsed, perr := netip.ParseAddr(host)
		if perr != nil {
			return netip.AddrPort{}, false, fmt.Errorf("wiretest: invalid IP %q: %w", host, perr)
		}
		ip = parsed.WithZone("").Unmap()
	}
	return normalizeBindAddr(netip.AddrPortFrom(ip, uint16(port)), family)
}

func normalizeBindAddr(ap netip.AddrPort, family string) (netip.AddrPort, bool, error) {
	ip := ap.Addr().WithZone("").Unmap()
	switch family {
	case "4":
		if ip.IsUnspecified() {
			ip = netip.IPv4Unspecified()
		} else if !ip.Is4() {
			return netip.AddrPort{}, false, syscall.EAFNOSUPPORT
		}
		return netip.AddrPortFrom(ip, ap.Port()), false, nil
	case "6":
		if ip.IsUnspecified() {
			ip = netip.IPv6Unspecified()
		} else if !ip.Is6() {
			return netip.AddrPort{}, false, syscall.EAFNOSUPPORT
		}
		return netip.AddrPortFrom(ip, ap.Port()), true, nil
	default:
		return netip.AddrPortFrom(ip, ap.Port()), false, nil
	}
}

// Listen binds a virtual TCP [StreamListener] on address.
func (n *Net) Listen(network, address string) (*StreamListener, error) {
	return n.listenOnHost(0, network, address)
}

func (n *Net) listenOnHost(explicit hostID, network, address string) (*StreamListener, error) {
	fam, err := parseVirtualNetworkFamily(network, "tcp")
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	ap, v6Only, err := parseBindAddr(address, fam)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "listen", Net: network, Err: net.ErrClosed}
	}
	hid, err := n.resolveHostForAddrPortLocked(explicit, ap)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	if ap.Port() == 0 {
		port, err := n.allocTCPPortLocked(hid, ap.Addr(), v6Only)
		if err != nil {
			return nil, &net.OpError{Op: "listen", Net: network, Err: err}
		}
		ap = netip.AddrPortFrom(ap.Addr(), port)
	}
	key := hostAddrPort{host: hid, ap: ap}
	if hasOverlappingBindingLocked(n.tcpListeners, hid, ap, v6Only) || n.hasOverlappingTCPClientPortLocked(hid, ap, v6Only) {
		return nil, &net.OpError{Op: "listen", Net: network, Addr: tcpAddrFromAddrPort(ap), Err: syscall.EADDRINUSE}
	}
	cfg := n.streamCfg
	ln := &StreamListener{
		net:              n,
		host:             hid,
		ap:               ap,
		v6Only:           v6Only,
		tcpAddr:          tcpAddrFromAddrPort(ap),
		cfg:              cfg,
		backlog:          cfg.effectiveBacklog(),
		acceptWake:       make(chan struct{}),
		closedCh:         make(chan struct{}),
		acceptedByClient: make(map[netip.AddrPort]uint64),
	}
	n.tcpListeners[key] = ln
	for _, pd := range n.blockedDials {
		if pd.ln == nil && !pd.handshaking && pd.srvHost == hid && n.matchesListenerAddrLocked(ln, pd.srvAP) {
			pd.ln = ln
		}
	}
	return ln, nil
}

// MustListen is like [Net.Listen] but panics on error.
func (n *Net) MustListen(network, address string) *StreamListener {
	ln, err := n.Listen(network, address)
	if err != nil {
		panic(fmt.Sprintf("wiretest: MustListen(%q, %q): %v", network, address, err))
	}
	return ln
}

// ListenPacket binds a virtual UDP [PacketEndpoint] on address.
func (n *Net) ListenPacket(network, address string) (*PacketEndpoint, error) {
	return n.listenPacketOnHost(0, network, address)
}

func (n *Net) listenPacketOnHost(explicit hostID, network, address string) (*PacketEndpoint, error) {
	fam, err := parseVirtualNetworkFamily(network, "udp")
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	ap, v6Only, err := parseBindAddr(address, fam)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "listen", Net: network, Err: net.ErrClosed}
	}
	hid, err := n.resolveHostForAddrPortLocked(explicit, ap)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	if ap.Port() == 0 {
		port, err := n.allocUDPPortLocked(hid, ap.Addr(), v6Only)
		if err != nil {
			return nil, &net.OpError{Op: "listen", Net: network, Err: err}
		}
		ap = netip.AddrPortFrom(ap.Addr(), port)
	}
	key := hostAddrPort{host: hid, ap: ap}
	if hasOverlappingBindingLocked(n.udpEndpoints, hid, ap, v6Only) {
		return nil, &net.OpError{Op: "listen", Net: network, Addr: udpAddrFromAddrPort(ap), Err: syscall.EADDRINUSE}
	}
	ep := newPacketEndpoint(n, hid, ap, netip.AddrPort{}, false, fam, v6Only)
	n.udpEndpoints[key] = ep
	return ep, nil
}

// MustListenPacket is like [Net.ListenPacket] but panics on error.
func (n *Net) MustListenPacket(network, address string) *PacketEndpoint {
	ep, err := n.ListenPacket(network, address)
	if err != nil {
		panic(fmt.Sprintf("wiretest: MustListenPacket(%q, %q): %v", network, address, err))
	}
	return ep
}

// Dial connects to address on network using [context.Background].
func (n *Net) Dial(network, address string) (net.Conn, error) {
	return n.DialContext(context.Background(), network, address)
}

// DialContext connects to address on network using ctx.
func (n *Net) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return n.dialFromHostContext(ctx, 0, network, "", address)
}

// DialFromContext connects to remoteAddr from localAddr on network using ctx.
func (n *Net) DialFromContext(ctx context.Context, network, localAddr, remoteAddr string) (net.Conn, error) {
	return n.dialFromHostContext(ctx, 0, network, localAddr, remoteAddr)
}

func (n *Net) dialFromHostContext(ctx context.Context, explicitHost hostID, network, localAddr, remoteAddr string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	isTCP := false
	fam := ""
	switch {
	case strings.HasPrefix(network, "tcp"):
		var err error
		fam, err = parseVirtualNetworkFamily(network, "tcp")
		if err != nil {
			return nil, &net.OpError{Op: "dial", Net: network, Err: err}
		}
		isTCP = true
	case strings.HasPrefix(network, "udp"):
		var err error
		fam, err = parseVirtualNetworkFamily(network, "udp")
		if err != nil {
			return nil, &net.OpError{Op: "dial", Net: network, Err: err}
		}
	default:
		return nil, &net.OpError{Op: "dial", Net: network, Err: net.UnknownNetworkError(network)}
	}

	var localAP netip.AddrPort
	localAnyFamily := false
	if localAddr != "" {
		lhost, _, lerr := net.SplitHostPort(localAddr)
		if lerr == nil && (lhost == "" || strings.EqualFold(lhost, "localhost")) {
			localAnyFamily = true
		}
		var err error
		localAP, err = parseVirtualHostPort(localAddr)
		if err != nil {
			return nil, &net.OpError{Op: "dial", Net: network, Err: err}
		}
	}

	if !isTCP {
		if err := ctx.Err(); err != nil {
			return nil, &net.OpError{Op: "dial", Net: network, Err: err}
		}
	}
	targets, err := n.resolveDialTargets(ctx, explicitHost, fam, localAP, localAnyFamily, remoteAddr)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	if len(targets) == 0 {
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("wiretest: no dial targets resolved")}
	}

	var lastErr error
	for i, dst := range targets {
		dialCtx := ctx
		var cancel context.CancelFunc
		if isTCP {
			if pdl, ok := withPartialDeadline(time.Now(), ctx, len(targets)-i); ok {
				dialCtx, cancel = context.WithDeadline(ctx, pdl)
			}
		}
		dialLocalAP := localAP
		if localAnyFamily {
			dialLocalAP = netip.AddrPortFrom(netip.IPv4Unspecified(), localAP.Port())
		}
		var conn net.Conn
		if isTCP {
			conn, lastErr = n.dialTCP(dialCtx, ctx, explicitHost, dialLocalAP, dst)
		} else {
			conn, lastErr = n.dialUDP(explicitHost, fam, dialLocalAP, dst)
		}
		if cancel != nil {
			cancel()
		}
		if lastErr == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, lastErr
}

func withPartialDeadline(now time.Time, ctx context.Context, addrsRemaining int) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if !ok || addrsRemaining <= 1 {
		return time.Time{}, false
	}
	timeRemaining := deadline.Sub(now)
	if timeRemaining <= 0 {
		return deadline, true
	}
	timeout := timeRemaining / time.Duration(addrsRemaining)
	const saneMinimum = 2 * time.Second
	if timeout < saneMinimum {
		if timeRemaining < saneMinimum {
			timeout = timeRemaining
		} else {
			timeout = saneMinimum
		}
	}
	return now.Add(timeout), true
}

func (n *Net) resolveDialTargets(ctx context.Context, explicitHost hostID, fam string, localAP netip.AddrPort, localAnyFamily bool, remoteAddr string) ([]netip.AddrPort, error) {
	host, portStr, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("wiretest: invalid port %q", portStr)
	}

	var allowV4, allowV6 = true, true
	switch fam {
	case "4":
		allowV6 = false
	case "6":
		allowV4 = false
	}
	if !localAnyFamily && localAP.IsValid() {
		if localAP.Addr().Is4() {
			allowV6 = false
		} else {
			allowV4 = false
		}
	} else if explicitHost != 0 {
		n.mu.Lock()
		hs := n.hosts[explicitHost]
		if hs != nil && len(hs.ips) > 0 {
			allowV4 = allowV4 && hs.hasFamily(false)
			allowV6 = allowV6 && hs.hasFamily(true)
		}
		n.mu.Unlock()
	}

	filterTargets := func(ips []netip.Addr) []netip.AddrPort {
		var out []netip.AddrPort
		for _, ip := range ips {
			u := ip.WithZone("").Unmap()
			if (u.Is4() && !allowV4) || (u.Is6() && !allowV6) {
				continue
			}
			out = append(out, netip.AddrPortFrom(u, uint16(port)))
		}
		return out
	}

	if host == "" {
		if allowV4 {
			return []netip.AddrPort{netip.AddrPortFrom(ipv4Loopback, uint16(port))}, nil
		}
		if allowV6 {
			return []netip.AddrPort{netip.AddrPortFrom(ipv6Loopback, uint16(port))}, nil
		}
		return nil, syscall.EAFNOSUPPORT
	}
	if strings.EqualFold(host, "localhost") {
		return filterTargets([]netip.Addr{ipv4Loopback, ipv6Loopback}), nil
	}
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		out := filterTargets([]netip.Addr{ip})
		if len(out) == 0 {
			return nil, syscall.EAFNOSUPPORT
		}
		return out, nil
	}

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, net.ErrClosed
	}
	res := n.resolver
	closeCtx := n.closeCtx
	n.mu.Unlock()
	if res == nil {
		return nil, fmt.Errorf("wiretest: cannot resolve %q without Net.SetResolver", host)
	}

	lookupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	stop := context.AfterFunc(closeCtx, func() {
		defer close(done)
		cancel()
	})
	defer func() {
		if !stop() {
			<-done
		}
	}()

	lookupNet := "ip"
	if allowV4 && !allowV6 {
		lookupNet = "ip4"
	} else if allowV6 && !allowV4 {
		lookupNet = "ip6"
	}
	ips, err := res.LookupNetIP(lookupCtx, lookupNet, host)
	if err != nil {
		n.mu.Lock()
		closed := n.closed
		n.mu.Unlock()
		if closed {
			return nil, net.ErrClosed
		}
		return nil, err
	}
	n.mu.Lock()
	closed := n.closed
	n.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	return filterTargets(ips), nil
}

func (n *Net) chooseClientAddrLocked(explicit hostID, localAP, dstAP netip.AddrPort) (hostID, netip.AddrPort, error) {
	dstIP := dstAP.Addr().WithZone("").Unmap()
	is6 := dstIP.Is6()

	var cliHost hostID
	var srcIP netip.Addr
	if explicit != 0 {
		cliHost = explicit
		hs := n.hosts[explicit]
		if localAP.IsValid() && !localAP.Addr().IsUnspecified() {
			srcIP = localAP.Addr().WithZone("").Unmap()
		} else if dstIP.IsLoopback() {
			if is6 {
				srcIP = ipv6Loopback
			} else {
				srcIP = ipv4Loopback
			}
		} else if hs != nil {
			if ip, ok := hs.firstIP(is6); ok {
				srcIP = ip
			}
		}
		if !srcIP.IsValid() {
			if is6 {
				srcIP = ipv6Loopback
			} else {
				srcIP = ipv4Loopback
			}
		}
	} else if localAP.IsValid() && !localAP.Addr().IsUnspecified() {
		srcIP = localAP.Addr().WithZone("").Unmap()
		cliHost = n.ensureHostForIPLocked(srcIP)
	} else {
		cliHost = defaultHostID
		if is6 {
			srcIP = ipv6Loopback
		} else {
			srcIP = ipv4Loopback
		}
	}

	port := uint16(0)
	if localAP.IsValid() {
		port = localAP.Port()
	}
	return cliHost, netip.AddrPortFrom(srcIP, port), nil
}

func (n *Net) resolveDstHostLocked(cliHost hostID, dstAP netip.AddrPort) hostID {
	dstIP := dstAP.Addr().WithZone("").Unmap()
	if dstIP.IsLoopback() || dstIP.IsUnspecified() {
		if hs := n.hosts[cliHost]; hs != nil && !hs.explicit {
			return defaultHostID
		}
		return cliHost
	}
	if id, ok := n.ipToHost[dstIP]; ok {
		return id
	}
	return n.ensureHostForIPLocked(dstIP)
}

func (n *Net) matchesListenerAddrLocked(ln *StreamListener, dstAP netip.AddrPort) bool {
	if ln.ap.Port() != dstAP.Port() {
		return false
	}
	if ln.ap.Addr() == dstAP.Addr() {
		return true
	}
	if ln.ap.Addr().IsUnspecified() {
		if ln.ap.Addr().Is4() {
			return dstAP.Addr().Is4()
		}
		return dstAP.Addr().Is6() || !ln.v6Only
	}
	return false
}

type addrBinding interface {
	addrKeyed
	isV6Only() bool
}

func bindingsOverlap(apA netip.AddrPort, v6OnlyA bool, apB netip.AddrPort, v6OnlyB bool) bool {
	if apA.Port() != apB.Port() {
		return false
	}
	ipA, ipB := apA.Addr(), apB.Addr()
	if ipA == ipB {
		return true
	}
	v4WildA := ipA.IsUnspecified() && (ipA.Is4() || !v6OnlyA)
	v6WildA := ipA.IsUnspecified() && ipA.Is6()
	v4WildB := ipB.IsUnspecified() && (ipB.Is4() || !v6OnlyB)
	v6WildB := ipB.IsUnspecified() && ipB.Is6()
	if ipA.IsUnspecified() && ipB.IsUnspecified() {
		return (v4WildA && v4WildB) || (v6WildA && v6WildB)
	}
	if ipA.IsUnspecified() {
		return (ipB.Is4() && v4WildA) || (ipB.Is6() && v6WildA)
	}
	if ipB.IsUnspecified() {
		return (ipA.Is4() && v4WildB) || (ipA.Is6() && v6WildB)
	}
	return false
}

func hasOverlappingBindingLocked[V addrBinding](m map[hostAddrPort]V, hid hostID, ap netip.AddrPort, v6Only bool) bool {
	if _, exists := m[hostAddrPort{host: hid, ap: ap}]; exists {
		return true
	}
	ip := ap.Addr()
	port := ap.Port()
	if ip.IsUnspecified() {
		for k, v := range m {
			if k.host != hid || k.ap.Port() != port {
				continue
			}
			if bindingsOverlap(ap, v6Only, k.ap, v.isV6Only()) {
				return true
			}
		}
		return false
	}
	if ip.Is4() {
		if _, exists := m[hostAddrPort{host: hid, ap: netip.AddrPortFrom(netip.IPv4Unspecified(), port)}]; exists {
			return true
		}
	}
	if v, exists := m[hostAddrPort{host: hid, ap: netip.AddrPortFrom(netip.IPv6Unspecified(), port)}]; exists {
		if ip.Is6() || !v.isV6Only() {
			return true
		}
	}
	return false
}

func (n *Net) hasOverlappingTCPClientPortLocked(hid hostID, ap netip.AddrPort, v6Only bool) bool {
	if n.tcpClientPorts[hostAddrPort{host: hid, ap: ap}] != 0 {
		return true
	}
	if !ap.Addr().IsUnspecified() {
		return false
	}
	port := ap.Port()
	for k := range n.tcpClientPorts {
		if k.host != hid || k.ap.Port() != port {
			continue
		}
		if bindingsOverlap(ap, v6Only, k.ap, false) {
			return true
		}
	}
	return false
}

func (n *Net) lookupTCPListenerLocked(dstHost hostID, dstAP netip.AddrPort) *StreamListener {
	if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: dstAP}]; ln != nil {
		return ln
	}
	unspec := netip.IPv4Unspecified()
	if dstAP.Addr().Is6() {
		unspec = netip.IPv6Unspecified()
	}
	if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(unspec, dstAP.Port())}]; ln != nil {
		return ln
	}
	if dstAP.Addr().Is4() {
		if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(netip.IPv6Unspecified(), dstAP.Port())}]; ln != nil && !ln.v6Only {
			return ln
		}
	}
	return nil
}

func (n *Net) allocTCPPortLocked(hid hostID, ip netip.Addr, v6Only bool) (uint16, error) {
	span := lastEphemeralPort - firstEphemeralPort + 1
	kp := hostPortKey{host: hid, ip: ip}
	off := n.tcpPortOffsets[kp]
	for i := range span {
		p := uint16(firstEphemeralPort + (off+i)%span)
		ap := netip.AddrPortFrom(ip, p)
		if n.hasOverlappingTCPClientPortLocked(hid, ap, v6Only) {
			continue
		}
		if hasOverlappingBindingLocked(n.tcpListeners, hid, ap, v6Only) {
			continue
		}
		n.tcpPortOffsets[kp] = (off + i + 1) % span
		return p, nil
	}
	return 0, syscall.EADDRNOTAVAIL
}

func (n *Net) allocUDPPortLocked(hid hostID, ip netip.Addr, v6Only bool) (uint16, error) {
	span := lastEphemeralPort - firstEphemeralPort + 1
	kp := hostPortKey{host: hid, ip: ip}
	off := n.udpPortOffsets[kp]
	for i := range span {
		p := uint16(firstEphemeralPort + (off+i)%span)
		ap := netip.AddrPortFrom(ip, p)
		if hasOverlappingBindingLocked(n.udpEndpoints, hid, ap, v6Only) {
			continue
		}
		n.udpPortOffsets[kp] = (off + i + 1) % span
		return p, nil
	}
	return 0, syscall.EADDRNOTAVAIL
}

func (n *Net) dialUDP(explicitHost hostID, fam string, localAP, dstAP netip.AddrPort) (net.Conn, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "dial", Net: "udp", Addr: udpAddrFromAddrPort(dstAP), Err: net.ErrClosed}
	}
	cliHost, srcAP, err := n.chooseClientAddrLocked(explicitHost, localAP, dstAP)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: "udp", Addr: udpAddrFromAddrPort(dstAP), Err: err}
	}
	if srcAP.Port() == 0 {
		p, err := n.allocUDPPortLocked(cliHost, srcAP.Addr(), false)
		if err != nil {
			return nil, &net.OpError{Op: "dial", Net: "udp", Addr: udpAddrFromAddrPort(dstAP), Err: err}
		}
		srcAP = netip.AddrPortFrom(srcAP.Addr(), p)
	}
	key := hostAddrPort{host: cliHost, ap: srcAP}
	if hasOverlappingBindingLocked(n.udpEndpoints, cliHost, srcAP, false) {
		return nil, &net.OpError{Op: "dial", Net: "udp", Source: udpAddrFromAddrPort(srcAP), Addr: udpAddrFromAddrPort(dstAP), Err: syscall.EADDRINUSE}
	}
	ep := newPacketEndpoint(n, cliHost, srcAP, dstAP, true, fam, fam == "6")
	n.udpEndpoints[key] = ep
	return ep, nil
}

func (n *Net) hostCrashGenLocked(hid hostID) uint64 {
	if hs := n.hosts[hid]; hs != nil {
		return hs.crashGen
	}
	return 0
}

func (n *Net) releaseClientPortLocked(key hostAddrPort, tag uint64) {
	if tag != 0 && n.tcpClientPorts[key] == tag {
		delete(n.tcpClientPorts, key)
	}
}

func (n *Net) dialTCP(ctx, parentCtx context.Context, explicitHost hostID, localAP, dstAP netip.AddrPort) (net.Conn, error) {
	ctxDone := parentCtx.Done()
	blockedDone := ctx.Done()

	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: tcpAddrFromAddrPort(dstAP), Err: net.ErrClosed}
	}
	cliHost, srcAP, err := n.chooseClientAddrLocked(explicitHost, localAP, dstAP)
	if err != nil {
		n.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: tcpAddrFromAddrPort(dstAP), Err: err}
	}
	dialedAP := srcAP
	if srcAP.Port() == 0 {
		p, err := n.allocTCPPortLocked(cliHost, srcAP.Addr(), false)
		if err != nil {
			n.mu.Unlock()
			return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: tcpAddrFromAddrPort(dstAP), Err: err}
		}
		srcAP = netip.AddrPortFrom(srcAP.Addr(), p)
	}
	cliKey := hostAddrPort{host: cliHost, ap: srcAP}
	if n.hasOverlappingTCPClientPortLocked(cliHost, srcAP, false) || hasOverlappingBindingLocked(n.tcpListeners, cliHost, srcAP, false) {
		n.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Source: tcpAddrFromAddrPort(srcAP), Addr: tcpAddrFromAddrPort(dstAP), Err: syscall.EADDRINUSE}
	}
	n.dialTagSeq++
	portTag := (uint64(1) << 63) | n.dialTagSeq
	n.tcpClientPorts[cliKey] = portTag
	cliCrashGen := n.hostCrashGenLocked(cliHost)

	dstHost := n.resolveDstHostLocked(cliHost, dstAP)
	ln := n.lookupTCPListenerLocked(dstHost, dstAP)
	c2sCfg := n.effectiveStreamCfgForListenerLocked(ln, srcAP, dstAP)
	s2cCfg := n.effectiveStreamCfgForListenerLocked(ln, dstAP, srcAP)

	pd := &pendingTCPDial{
		cliHost:     cliHost,
		srvHost:     dstHost,
		cliAP:       srcAP,
		srvAP:       dstAP,
		ctxDone:     ctxDone,
		blockedDone: blockedDone,
		ln:          ln,
		blockWake:   make(chan struct{}),
	}

	failDial := func(fctx context.Context, err error) (net.Conn, error) {
		n.releaseClientPortLocked(cliKey, portTag)
		n.mu.Unlock()
		return nil, n.dialFailure(fctx, srcAP, dstAP, err)
	}

	for {
		if pd.closeErr != nil {
			return failDial(ctx, pd.closeErr)
		}
		if pd.blocked && chanClosed(blockedDone) {
			n.releaseClientPortLocked(cliKey, portTag)
			n.mu.Unlock()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {
				n.mu.Lock()
				n.recordTCPBlockedTimeoutLocked(pd)
				n.mu.Unlock()
			}
			return nil, n.dialFailure(ctx, srcAP, dstAP, nil)
		}
		if n.closed {
			return failDial(ctx, net.ErrClosed)
		}
		part := n.isBlockedByPartOrPauseLocked(cliHost, dstHost, srcAP, dstAP) || n.isBlockedByPartOrPauseLocked(dstHost, cliHost, dstAP, srcAP)
		held := !part && (n.isHeldLocked(srcAP, dstAP) || n.isHeldLocked(dstAP, srcAP))
		if !part && !held {
			pd.blocked = false
			if chanClosed(ctxDone) {
				return failDial(parentCtx, nil)
			}
			break
		}
		pd.blocked = true
		pd.blockedByPart = part
		if chanClosed(blockedDone) {
			n.releaseClientPortLocked(cliKey, portTag)
			n.mu.Unlock()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {
				n.mu.Lock()
				n.recordTCPBlockedTimeoutLocked(pd)
				n.mu.Unlock()
			}
			return nil, n.dialFailure(ctx, srcAP, dstAP, nil)
		}
		if chanClosed(ctxDone) {
			return failDial(parentCtx, nil)
		}
		n.blockedDials = append(n.blockedDials, pd)
		partWake := n.partWake
		blockWake := pd.blockWake
		n.mu.Unlock()
		select {
		case <-n.closedCh:
		case <-ctxDone:
		case <-blockedDone:
		case <-partWake:
		case <-blockWake:
		}
		n.mu.Lock()
		n.blockedDials = n.blockedDials.remove(pd)
		if pd.closeErr != nil {
			return failDial(ctx, pd.closeErr)
		}
	}

	if pd.closeErr != nil {
		return failDial(ctx, pd.closeErr)
	}
	if n.hostCrashGenLocked(cliHost) != cliCrashGen {
		return failDial(ctx, syscall.ECONNRESET)
	}
	if n.isRefusedLocked(srcAP, dstAP) {
		return failDial(ctx, syscall.ECONNREFUSED)
	}
	if pd.ln == nil {
		pd.ln = n.lookupTCPListenerLocked(dstHost, dstAP)
	}
	if pd.ln == nil || pd.ln.closed {
		return failDial(ctx, syscall.ECONNREFUSED)
	}

	delay := max(c2sCfg.HandshakeDelay, s2cCfg.HandshakeDelay)
	if delay > 0 {
		shareExpired, parentCanceled, blockedTimeout, herr := n.waitHandshakeDelayLocked(pd, delay)
		if shareExpired || parentCanceled || blockedTimeout || herr != nil {
			if parentCanceled {
				return failDial(parentCtx, nil)
			}
			if blockedTimeout {
				n.releaseClientPortLocked(cliKey, portTag)
				n.mu.Unlock()
				if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {
					n.mu.Lock()
					n.recordTCPBlockedTimeoutLocked(pd)
					n.mu.Unlock()
				}
				return nil, n.dialFailure(ctx, srcAP, dstAP, nil)
			}
			if shareExpired {
				return failDial(ctx, nil)
			}
			return failDial(ctx, herr)
		}
	}

	if n.closed {
		return failDial(ctx, net.ErrClosed)
	}
	if pd.closeErr != nil {
		return failDial(ctx, pd.closeErr)
	}
	if n.hostCrashGenLocked(cliHost) != cliCrashGen {
		return failDial(ctx, syscall.ECONNRESET)
	}
	if n.isRefusedLocked(srcAP, dstAP) || pd.ln == nil || pd.ln.closed {
		return failDial(ctx, syscall.ECONNREFUSED)
	}
	ln = pd.ln
	if len(ln.pending)+ln.handshaking >= ln.backlog {
		return failDial(ctx, syscall.ECONNREFUSED)
	}

	liveC2S := n.effectiveStreamCfgForListenerLocked(ln, srcAP, dstAP)
	liveS2C := n.effectiveStreamCfgForListenerLocked(ln, dstAP, srcAP)
	srvBuf := liveC2S.effectiveBufferSize()
	cliBuf := liveS2C.effectiveBufferSize()
	srvAddr := tcpAddrFromAddrPort(dstAP)
	cliAddr := tcpAddrFromAddrPort(srcAP)

	n.connSeq++
	seq := n.connSeq
	if n.tcpClientPorts[cliKey] == portTag {
		n.tcpClientPorts[cliKey] = seq
	}
	portTag = seq

	var srvConn, cliConn *StreamConn
	srvConn, cliConn = newAddressedPipePair(srvBuf, cliBuf, srvAddr, cliAddr, func() {
		n.removeStream(srvConn, cliHost, srcAP, seq)
	})
	ln.mu.Lock()
	ln.acceptedByClient[dialedAP]++
	clientSeq := ln.acceptedByClient[dialedAP]
	ln.mu.Unlock()

	st := &activeStream{
		seq:        seq,
		clientSeq:  clientSeq,
		ln:         ln,
		cliHost:    cliHost,
		srvHost:    dstHost,
		dialedAP:   dialedAP,
		cliAP:      srcAP,
		srvAP:      dstAP,
		cliAddr:    cliAddr,
		srvAddr:    srvAddr,
		srvConn:    srvConn,
		cliConn:    cliConn,
		dialC2SCfg: c2sCfg,
		dialS2CCfg: s2cCfg,
	}
	n.streams[srvConn] = st
	n.attachStreamHooksLocked(st)
	n.syncOneStreamLocked(st)

	c2sMeta, s2cMeta := n.streamLinkMetas(st)
	factory := n.policyFactory
	_, c2sOver := lookupLinkValue(n.linkStreamCfgs, st.cliAP, st.srvAP)
	_, s2cOver := lookupLinkValue(n.linkStreamCfgs, st.srvAP, st.cliAP)
	hasOverride := c2sOver || s2cOver

	pd.seq = seq
	pd.clientSeq = clientSeq
	pd.srvConn = srvConn
	ln.handshaking++

	info := ConnInfo{
		Seq:        seq,
		ClientSeq:  clientSeq,
		ClientAddr: tcpAddrFromAddrPort(srcAP),
		ServerAddr: tcpAddrFromAddrPort(dstAP),
		Conn:       srvConn,
	}
	hooks := n.snapshotConnHooksLocked(ln)
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceConnDialed,
		From:   srcAP,
		To:     dstAP,
		Reason: "dial",
	}, nil)
	n.mu.Unlock()

	var c2sDefault *defaultStreamPolicy
	func() {
		panicked := true
		defer func() {
			if !panicked {
				return
			}
			n.mu.Lock()
			ln.handshaking--
			delete(n.streams, srvConn)
			n.releaseClientPortLocked(cliKey, portTag)
			n.mu.Unlock()
			_ = srvConn.abortPeer(syscall.ECONNRESET, false)
			srvConn.gate.MarkClosed()
			_ = cliConn.Close()
		}()
		var c2sPol, s2cPol StreamOutboundPolicy
		if factory != nil {
			c2sPol = factory(c2sMeta)
			s2cPol = factory(s2cMeta)
		}
		if c2sPol == nil {
			c2sDefault = newDefaultStreamPolicy(c2sMeta, st.dialC2SCfg)
			c2sPol = c2sDefault
		}
		if s2cPol == nil {
			s2cPol = newDefaultStreamPolicy(s2cMeta, st.dialS2CCfg)
		}
		st.cliConn.setOutboundPolicy(c2sPol)
		st.srvConn.setOutboundPolicy(s2cPol)
		runHandshakeHooks(hooks, info)
		panicked = false
	}()

	n.mu.Lock()
	ln.handshaking--
	cliCrashed := n.hostCrashGenLocked(cliHost) != cliCrashGen
	if n.closed || ln.closed || pd.ended() || cliCrashed {
		cerr := pd.closeErr
		if n.closed {
			cerr = net.ErrClosed
		} else if cliCrashed {
			cerr = syscall.ECONNRESET
		} else if cerr == nil && !chanClosed(ctxDone) && !chanClosed(blockedDone) {
			cerr = syscall.ECONNREFUSED
		}
		delete(n.streams, srvConn)
		n.releaseClientPortLocked(cliKey, portTag)
		n.mu.Unlock()
		_ = srvConn.abortPeer(syscall.ECONNRESET, false)
		srvConn.gate.MarkClosed()
		_ = cliConn.Close()
		n.dispatchTrace(post)
		return nil, n.dialFailure(ctx, srcAP, dstAP, cerr)
	}
	n.streamStats.Dialed++
	ln.mu.Lock()
	ln.stats.Dialed++
	if c2sDefault != nil && !hasOverride {
		if c2sDefault.segmented {
			n.streamStats.SegmentedConns++
			ln.stats.SegmentedConns++
		}
		if c2sDefault.delayed {
			n.streamStats.DelayedConns++
			ln.stats.DelayedConns++
		}
	}
	ln.mu.Unlock()
	ln.pending = append(ln.pending, pd)
	core.NotifyChan(&ln.acceptWake)
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceConnEstablished,
		From:   srcAP,
		To:     dstAP,
		Reason: "handshake",
	}, nil)
	n.mu.Unlock()
	n.dispatchTrace(post)
	return cliConn, nil
}

func (n *Net) waitHandshakeDelayLocked(pd *pendingTCPDial, delay time.Duration) (shareExpired, parentCanceled, blockedTimeout bool, err error) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	delayDone := false
	pd.handshaking = true
	n.blockedDials = append(n.blockedDials, pd)
	defer func() {
		pd.handshaking = false
		n.blockedDials = n.blockedDials.remove(pd)
	}()

	for {
		if pd.closeErr != nil {
			return false, false, false, pd.closeErr
		}
		if pd.blocked && chanClosed(pd.blockedDone) {
			return false, false, true, nil
		}
		if !pd.blocked {
			if n.closed {
				return false, false, false, net.ErrClosed
			}
			if n.isRefusedLocked(pd.cliAP, pd.srvAP) || pd.ln == nil || pd.ln.closed {
				return false, false, false, syscall.ECONNREFUSED
			}
			if chanClosed(pd.ctxDone) {
				return false, true, false, nil
			}
		}
		part := n.isBlockedByPartOrPauseLocked(pd.cliHost, pd.srvHost, pd.cliAP, pd.srvAP) || n.isBlockedByPartOrPauseLocked(pd.srvHost, pd.cliHost, pd.srvAP, pd.cliAP)
		held := !part && (n.isHeldLocked(pd.cliAP, pd.srvAP) || n.isHeldLocked(pd.srvAP, pd.cliAP))
		if part || held {
			pd.blocked = true
			pd.blockedByPart = part
			if chanClosed(pd.blockedDone) {
				return false, false, true, nil
			}
			if chanClosed(pd.ctxDone) {
				return false, true, false, nil
			}
		} else {
			pd.blocked = false
			if n.closed {
				return false, false, false, net.ErrClosed
			}
			if n.isRefusedLocked(pd.cliAP, pd.srvAP) || pd.ln == nil || pd.ln.closed {
				return false, false, false, syscall.ECONNREFUSED
			}
			if chanClosed(pd.ctxDone) {
				return false, true, false, nil
			}
			if chanClosed(pd.blockedDone) {
				return true, false, false, nil
			}
			if delayDone {
				return false, false, false, nil
			}
		}
		if n.closed {
			return false, false, false, net.ErrClosed
		}

		var lnClosed <-chan struct{}
		if !pd.blocked && pd.ln != nil {
			lnClosed = pd.ln.closedCh
		}
		shareDone := pd.blockedDone
		waitTimer := timer.C
		if delayDone {
			waitTimer = nil
		}
		partWake := n.partWake
		blockWake := pd.blockWake
		n.mu.Unlock()
		select {
		case <-waitTimer:
			delayDone = true
		case <-n.closedCh:
		case <-pd.ctxDone:
		case <-shareDone:
		case <-lnClosed:
		case <-partWake:
		case <-blockWake:
		}
		n.mu.Lock()
	}
}

func (n *Net) streamLinkMetas(st *activeStream) (c2sMeta, s2cMeta StreamLinkMeta) {
	c2sMeta = StreamLinkMeta{
		From:             st.cliAP,
		To:               st.srvAP,
		DialedFrom:       st.dialedAP,
		Seed:             splitMix64(hashAddrPort(n.seed^0x4332535f4c494e4b, st.dialedAP)^hashAddrPort(0x9e3779b97f4a7c15, st.srvAP)) ^ splitMix64(st.clientSeq*0xbf58476d1ce4e5b9),
		IsClientToServer: true,
	}
	s2cMeta = StreamLinkMeta{
		From:             st.srvAP,
		To:               st.cliAP,
		DialedFrom:       st.dialedAP,
		Seed:             splitMix64(hashAddrPort(n.seed^0x5332435f4c494e4b, st.dialedAP)^hashAddrPort(0x517cc1b727220a95, st.srvAP)) ^ splitMix64(st.clientSeq*0x94d049bb133111eb),
		IsClientToServer: false,
	}
	return c2sMeta, s2cMeta
}

func (n *Net) attachStreamHooksLocked(st *activeStream) {
	st.cliConn.setWriteActivityHook(func(seq uint64, at time.Time) {
		n.onStreamWriteActivity(st, true, seq, at)
	})
	st.srvConn.setWriteActivityHook(func(seq uint64, at time.Time) {
		n.onStreamWriteActivity(st, false, seq, at)
	})
	st.cliConn.setKeepAliveHook(func(on bool, cfg net.KeepAliveConfig) {
		n.mu.Lock()
		n.scheduleKeepAliveLocked(st, true, on, cfg)
		n.mu.Unlock()
	})
	st.srvConn.setKeepAliveHook(func(on bool, cfg net.KeepAliveConfig) {
		n.mu.Lock()
		n.scheduleKeepAliveLocked(st, false, on, cfg)
		n.mu.Unlock()
	})
	discHook := func(fromCli bool) func(useReset bool) {
		return func(useReset bool) {
			var post []traceDispatch
			n.mu.Lock()
			n.streamStats.Disconnects++
			from, to := st.srvAP, st.cliAP
			if fromCli {
				from, to = st.cliAP, st.srvAP
			}
			if useReset {
				n.streamStats.Resets++
				n.recordTraceLocked(&post, TraceEvent{
					At:     time.Now(),
					Kind:   TraceConnReset,
					From:   from,
					To:     to,
					Reason: "disconnect",
				}, nil)
			} else {
				n.recordTraceLocked(&post, TraceEvent{
					At:     time.Now(),
					Kind:   TraceConnClosed,
					From:   from,
					To:     to,
					Reason: "disconnect",
				}, nil)
			}
			if st.ln != nil {
				st.ln.mu.Lock()
				st.ln.stats.Disconnects++
				if useReset {
					st.ln.stats.Resets++
				}
				st.ln.mu.Unlock()
			}
			n.mu.Unlock()
			n.dispatchTrace(post)
		}
	}
	st.cliConn.setDisconnectHook(discHook(true))
	st.srvConn.setDisconnectHook(discHook(false))
	st.cliConn.setResetHook(func() {
		var post []traceDispatch
		n.mu.Lock()
		n.recordTraceLocked(&post, TraceEvent{
			At:     time.Now(),
			Kind:   TraceConnReset,
			From:   st.cliAP,
			To:     st.srvAP,
			Reason: "reset",
		}, nil)
		n.mu.Unlock()
		n.dispatchTrace(post)
	})
	st.srvConn.setResetHook(func() {
		var post []traceDispatch
		n.mu.Lock()
		n.recordTraceLocked(&post, TraceEvent{
			At:     time.Now(),
			Kind:   TraceConnReset,
			From:   st.srvAP,
			To:     st.cliAP,
			Reason: "reset",
		}, nil)
		n.mu.Unlock()
		n.dispatchTrace(post)
	})
}

func (n *Net) dialFailure(ctx context.Context, srcAP, dstAP netip.AddrPort, err error) error {
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = os.ErrDeadlineExceeded
	}
	return &net.OpError{
		Op:     "dial",
		Net:    "tcp",
		Source: tcpAddrFromAddrPort(srcAP),
		Addr:   tcpAddrFromAddrPort(dstAP),
		Err:    err,
	}
}

func (n *Net) recordTCPBlockedTimeoutLocked(pd *pendingTCPDial) {
	if pd.blockedByPart {
		n.streamStats.Partitioned++
		if pd.ln != nil {
			pd.ln.mu.Lock()
			pd.ln.stats.Partitioned++
			pd.ln.mu.Unlock()
		}
	} else {
		n.streamStats.Held++
		if pd.ln != nil {
			pd.ln.mu.Lock()
			pd.ln.stats.Held++
			pd.ln.mu.Unlock()
		}
	}
}

func (n *Net) removeStream(srvConn *StreamConn, cliHost hostID, cliAP netip.AddrPort, seq uint64) {
	var post []traceDispatch
	n.mu.Lock()
	st := n.streams[srvConn]
	if st != nil {
		n.recordTraceLocked(&post, TraceEvent{
			At:     time.Now(),
			Kind:   TraceConnClosed,
			From:   st.cliAP,
			To:     st.srvAP,
			Reason: "closed",
		}, nil)
	}
	delete(n.streams, srvConn)
	n.releaseClientPortLocked(hostAddrPort{host: cliHost, ap: cliAP}, seq)
	n.mu.Unlock()
	n.dispatchTrace(post)
}

func (n *Net) effectiveStreamCfgForListenerLocked(ln *StreamListener, from, to netip.AddrPort) StreamConfig {
	if cfg, ok := lookupLinkValue(n.linkStreamCfgs, from, to); ok {
		return cfg
	}
	if ln != nil && !ln.closed {
		ln.mu.Lock()
		cfg := ln.cfg
		ln.mu.Unlock()
		return cfg
	}
	return n.streamCfg
}

func (n *Net) effectiveStreamCfgForHalfLocked(st *activeStream, fromCli bool) StreamConfig {
	if fromCli {
		return n.effectiveStreamCfgForListenerLocked(st.ln, st.cliAP, st.srvAP)
	}
	return n.effectiveStreamCfgForListenerLocked(st.ln, st.srvAP, st.cliAP)
}

const resolveGlobalQueueCap = 0

func (n *Net) packetConfigLocked(from, to netip.AddrPort) (cfg PacketConfig, isLink bool) {
	if lcfg, ok := lookupLinkValue(n.linkPktCfgs, from, to); ok {
		if lcfg.QueueCap == 0 {
			lcfg.QueueCap = n.pktCfg.QueueCap
		}
		return lcfg, true
	}
	c := n.pktCfg
	c.QueueCap = resolveGlobalQueueCap
	return c, false
}

func lookupLinkValue[V any](m map[linkKey]V, from, to netip.AddrPort) (V, bool) {
	if len(m) == 0 {
		var zero V
		return zero, false
	}
	fromUnspec := netip.IPv4Unspecified()
	if from.Addr().Is6() {
		fromUnspec = netip.IPv6Unspecified()
	}
	toUnspec := netip.IPv4Unspecified()
	if to.Addr().Is6() {
		toUnspec = netip.IPv6Unspecified()
	}
	fromCands := [4]netip.AddrPort{
		from,
		netip.AddrPortFrom(from.Addr(), 0),
		netip.AddrPortFrom(fromUnspec, from.Port()),
		netip.AddrPortFrom(fromUnspec, 0),
	}
	toCands := [4]netip.AddrPort{
		to,
		netip.AddrPortFrom(to.Addr(), 0),
		netip.AddrPortFrom(toUnspec, to.Port()),
		netip.AddrPortFrom(toUnspec, 0),
	}
	for _, f := range fromCands {
		for _, t := range toCands {
			if v, ok := m[linkKey{from: f, to: t}]; ok {
				return v, true
			}
		}
	}
	var zero V
	return zero, false
}

func (n *Net) isHostPausedLocked(hid hostID) bool {
	hs := n.hosts[hid]
	return hs != nil && hs.paused
}

func (n *Net) isHostIsolatedLocked(hid hostID) bool {
	hs := n.hosts[hid]
	return hs != nil && hs.isolated
}

func (n *Net) clearHostIsolationForSelectorLocked(sel netip.AddrPort) {
	for _, hs := range n.hosts {
		if !hs.isolated || len(hs.ips) == 0 {
			continue
		}
		for _, ip := range hs.ips {
			if selectorCovers(sel, netip.AddrPortFrom(ip, 0)) {
				hs.isolated = false
				break
			}
		}
	}
}

func matchesAddrSet(m map[netip.AddrPort]bool, ap netip.AddrPort) bool {
	if len(m) == 0 {
		return false
	}
	if m[ap] || m[netip.AddrPortFrom(ap.Addr(), 0)] {
		return true
	}
	unspec := netip.IPv4Unspecified()
	if ap.Addr().Is6() {
		unspec = netip.IPv6Unspecified()
	}
	return m[netip.AddrPortFrom(unspec, ap.Port())] || m[netip.AddrPortFrom(unspec, 0)]
}

func (n *Net) isPartitionedLocked(from, to netip.AddrPort) bool {
	if matchesAddrSet(n.isolated, from) || matchesAddrSet(n.isolated, to) {
		return true
	}
	blocked, _ := lookupLinkValue(n.partitions, from, to)
	return blocked
}

func (n *Net) isBlockedByPartOrPauseLocked(fromHost, toHost hostID, from, to netip.AddrPort) bool {
	if n.isHostPausedLocked(fromHost) || n.isHostPausedLocked(toHost) {
		return true
	}
	selfLoop := fromHost == toHost && from.Addr().IsLoopback() && (to.Addr().IsLoopback() || to.Addr().IsUnspecified())
	if !selfLoop && (n.isHostIsolatedLocked(fromHost) || n.isHostIsolatedLocked(toHost)) {
		return true
	}
	return n.isPartitionedLocked(from, to)
}

func (n *Net) isHeldLocked(from, to netip.AddrPort) bool {
	held, _ := lookupLinkValue(n.holds, from, to)
	return held
}

func (n *Net) isRefusedLocked(cliAP, srvAP netip.AddrPort) bool {
	return matchesAddrSet(n.refused, cliAP) || matchesAddrSet(n.refused, srvAP)
}

func (n *Net) setHostPaused(hid hostID, paused bool) {
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	hs := n.hosts[hid]
	if hs == nil {
		n.mu.Unlock()
		return
	}
	hs.paused = paused
	reason := "resume"
	if paused {
		reason = "pause"
	}
	var hostFrom netip.AddrPort
	if len(hs.ips) > 0 {
		hostFrom = netip.AddrPortFrom(hs.ips[0], 0)
	}
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceHostPaused,
		From:   hostFrom,
		Reason: reason,
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
}

func (n *Net) crashHost(hid hostID) {
	var (
		crashConns []*StreamConn
		backlog    []*StreamConn
		post       []traceDispatch
	)
	now := time.Now()
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	var crashFrom netip.AddrPort
	if hs := n.hosts[hid]; hs != nil {
		hs.paused = false
		hs.crashGen++
		if len(hs.ips) > 0 {
			crashFrom = netip.AddrPortFrom(hs.ips[0], 0)
		}
	}
	for _, ln := range valuesByAddr(n.tcpListeners) {
		if ln.host == hid {
			delete(n.tcpListeners, hostAddrPort{host: ln.host, ap: ln.ap})
			ln.closed = true
			close(ln.closedCh)
			for _, pd := range ln.pending {
				if pd.srvConn != nil {
					backlog = append(backlog, pd.srvConn)
					if st := n.streams[pd.srvConn]; st != nil {
						st.srvCrashed = true
						if st.cliHost == hid && !st.cliCrashed {
							st.cliCrashed = true
							backlog = append(backlog, st.cliConn)
						}
						n.recordTraceLocked(&post, TraceEvent{
							At:     now,
							Kind:   TraceConnReset,
							From:   st.cliAP,
							To:     st.srvAP,
							Reason: "crash",
						}, nil)
					}
				}
			}
			ln.pending = nil
		}
	}
	for _, ep := range valuesByAddr(n.udpEndpoints) {
		if ep.host == hid {
			delete(n.udpEndpoints, hostAddrPort{host: ep.host, ap: ep.ap})
			ep.closeLocked()
		}
	}
	for k := range n.tcpClientPorts {
		if k.host == hid {
			delete(n.tcpClientPorts, k)
		}
	}
	for _, st := range n.sortedStreamsLocked() {
		if !st.accepted && st.ln != nil && st.ln.host == hid {
			continue
		}
		var hit bool
		if st.cliHost == hid && !st.cliCrashed {
			st.cliCrashed = true
			crashConns = append(crashConns, st.cliConn)
			hit = true
		}
		if st.srvHost == hid && !st.srvCrashed {
			st.srvCrashed = true
			crashConns = append(crashConns, st.srvConn)
			hit = true
		}
		if hit {
			n.recordTraceLocked(&post, TraceEvent{
				At:     now,
				Kind:   TraceConnReset,
				From:   st.cliAP,
				To:     st.srvAP,
				Reason: "crash",
			}, nil)
		}
	}
	for _, pd := range n.blockedDials {
		if pd.cliHost == hid && pd.closeErr == nil {
			pd.closeErr = syscall.ECONNRESET
			core.NotifyChan(&pd.blockWake)
		}
	}
	n.syncActiveStreamsLocked()
	n.blockedDials.refuseLocked(func(pd *pendingTCPDial) bool {
		return pd.srvHost == hid
	})
	for _, pd := range n.blockedDials {
		if pd.ln != nil && pd.ln.host == hid && !pd.ended() {
			pd.ln = nil
		}
	}
	n.held = slices.DeleteFunc(n.held, func(hp heldPacket) bool {
		return hp.fromHost == hid || hp.toHost == hid
	})
	var keep []core.Event[scheduledEvent]
	for {
		ev, ok := n.events.Pop()
		if !ok {
			break
		}
		if ev.Item.kind == evPacketDeliver && (ev.Item.pkt.fromHost == hid || ev.Item.pkt.toHost == hid) {
			n.inFlightPackets--
			continue
		}
		if ev.Item.stream != nil && (ev.Item.stream.cliHost == hid || ev.Item.stream.srvHost == hid) {
			continue
		}
		keep = append(keep, ev)
	}
	for _, ev := range keep {
		n.events.Push(ev.At, ev.Item)
	}
	n.recordTraceLocked(&post, TraceEvent{
		At:     now,
		Kind:   TraceHostCrashed,
		From:   crashFrom,
		Reason: "crash",
	}, nil)
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()

	for _, sc := range backlog {
		_ = sc.abortPeer(syscall.ECONNRESET, false)
		sc.gate.MarkClosed()
	}
	for _, sc := range crashConns {
		_ = sc.abortPeer(syscall.ECONNRESET, false)
		sc.gate.MarkClosed()
	}
	n.dispatchTrace(post)
}

// SetPartition toggles a directed blackhole partition between from and to.
func (n *Net) SetPartition(from, to net.Addr, blocked bool) {
	lk := linkKey{
		from: mustAddrSelector("SetPartition", from),
		to:   mustAddrSelector("SetPartition", to),
	}
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	if blocked {
		n.partitions[lk] = true
	} else {
		delete(n.partitions, lk)
	}
	reason := "heal"
	if blocked {
		reason = "partition"
	}
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TracePartitionChanged,
		From:   lk.from,
		To:     lk.to,
		Reason: reason,
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
}

// Isolate blackholes all traffic to and from addr.
func (n *Net) Isolate(addr net.Addr) {
	sel := mustAddrSelector("Isolate", addr)
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.isolated[sel] = true
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TracePartitionChanged,
		From:   sel,
		Reason: "isolate",
	}, nil)
	n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.dispatchTrace(post)
}

// Rejoin removes the exact isolation rule on addr.
func (n *Net) Rejoin(addr net.Addr) {
	sel := mustAddrSelector("Rejoin", addr)
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	delete(n.isolated, sel)
	n.clearHostIsolationForSelectorLocked(sel)
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TracePartitionChanged,
		From:   sel,
		Reason: "rejoin",
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
}

// Hold stalls outbound datagrams and TCP writes along the directed link
// (from -> to) until Release or ReleaseAll.
func (n *Net) Hold(from, to net.Addr) {
	lk := linkKey{
		from: mustAddrSelector("Hold", from),
		to:   mustAddrSelector("Hold", to),
	}
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.holds[lk] = true
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceHoldChanged,
		From:   lk.from,
		To:     lk.to,
		Reason: "hold",
	}, nil)
	n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.dispatchTrace(post)
}

// Release lifts Hold rules covered by (from -> to) and schedules held UDP
// datagrams. Returns the number of packets released.
func (n *Net) Release(from, to net.Addr) int {
	sel := linkKey{
		from: mustAddrSelector("Release", from),
		to:   mustAddrSelector("Release", to),
	}
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	for lk := range n.holds {
		if sel.covers(lk) {
			delete(n.holds, lk)
		}
	}
	var toRelease []heldPacket
	var kept []heldPacket
	for _, hp := range n.held {
		if sel.covers(hp.link) && !n.isHeldLocked(hp.link.from, hp.link.to) {
			toRelease = append(toRelease, hp)
		} else {
			kept = append(kept, hp)
		}
	}
	n.held = kept
	released, aborts := n.scheduleReleasedLocked(time.Now(), toRelease, &post)
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceHoldChanged,
		From:   sel.from,
		To:     sel.to,
		Reason: "release",
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	if len(aborts) > 0 {
		n.abortStreamLocalAfterUnlock(aborts)
	}
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
	return released
}

// ReleaseAll lifts all Hold rules and schedules all held UDP datagrams.
func (n *Net) ReleaseAll() int {
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	clear(n.holds)
	toRelease := n.held
	n.held = nil
	released, aborts := n.scheduleReleasedLocked(time.Now(), toRelease, &post)
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TraceHoldChanged,
		Reason: "release-all",
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.finishPostUnlock(post, aborts)
	n.applyHealResets(healResets)
	return released
}

// Heal removes partition and isolation rules covering any selector in addrs.
func (n *Net) Heal(addrs ...net.Addr) {
	if len(addrs) == 0 {
		return
	}
	sels := mustAddrSelectors("Heal", addrs)
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	for lk := range n.partitions {
		for _, sel := range sels {
			if selectorCovers(sel, lk.from) || selectorCovers(sel, lk.to) {
				delete(n.partitions, lk)
				break
			}
		}
	}
	for iso := range n.isolated {
		for _, sel := range sels {
			if selectorCovers(sel, iso) {
				delete(n.isolated, iso)
				break
			}
		}
	}
	for _, sel := range sels {
		n.clearHostIsolationForSelectorLocked(sel)
		n.recordTraceLocked(&post, TraceEvent{
			At:     time.Now(),
			Kind:   TracePartitionChanged,
			From:   sel,
			Reason: "heal",
		}, nil)
	}
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
}

// HealAll removes all partition and isolation rules.
func (n *Net) HealAll() {
	var post []traceDispatch
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	clear(n.partitions)
	clear(n.isolated)
	for _, hs := range n.hosts {
		hs.isolated = false
	}
	n.recordTraceLocked(&post, TraceEvent{
		At:     time.Now(),
		Kind:   TracePartitionChanged,
		Reason: "heal-all",
	}, nil)
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace(post)
}

// RefuseDials refuses subsequent and unblocked pending TCP dials touching any
// selector in addrs with syscall.ECONNREFUSED.
func (n *Net) RefuseDials(addrs ...net.Addr) {
	if len(addrs) == 0 {
		return
	}
	sels := mustAddrSelectors("RefuseDials", addrs)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	for _, sel := range sels {
		n.refused[sel] = true
	}
	n.refusePendingDialsLocked()
	n.mu.Unlock()
}

// AllowDials removes refusal rules covered by any selector in addrs.
func (n *Net) AllowDials(addrs ...net.Addr) {
	if len(addrs) == 0 {
		return
	}
	sels := mustAddrSelectors("AllowDials", addrs)
	n.mu.Lock()
	for ap := range n.refused {
		if matchesAnySelector(sels, ap) {
			delete(n.refused, ap)
		}
	}
	n.mu.Unlock()
}

// CloseConnections closes accepted live TCP streams touching any selector in
// addrs. Passing no addrs is a no-op returning 0.
func (n *Net) CloseConnections(addrs ...net.Addr) int {
	return n.cutConnections("CloseConnections", false, addrs...)
}

// ResetConnections resets accepted live TCP streams touching any selector in
// addrs. Passing no addrs is a no-op returning 0.
func (n *Net) ResetConnections(addrs ...net.Addr) int {
	return n.cutConnections("ResetConnections", true, addrs...)
}

func (n *Net) cutConnections(method string, reset bool, addrs ...net.Addr) int {
	if len(addrs) == 0 {
		return 0
	}
	sels := mustAddrSelectors(method, addrs)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	type target struct {
		srv, cli           *StreamConn
		closeSrv, closeCli bool
	}
	var targets []target
	for _, st := range n.sortedStreamsLocked() {
		if !st.accepted {
			continue
		}
		closeSrv := matchesAnySelector(sels, st.srvAP)
		closeCli := matchesAnySelector(sels, st.cliAP)
		if closeSrv || closeCli {
			targets = append(targets, target{srv: st.srvConn, cli: st.cliConn, closeSrv: closeSrv, closeCli: closeCli})
		}
	}
	n.mu.Unlock()

	for _, t := range targets {
		if reset {
			if t.closeSrv {
				_ = t.srv.Reset()
			}
			if t.closeCli {
				_ = t.cli.Reset()
			}
		} else {
			if t.closeSrv {
				_ = t.srv.Close()
			}
			if t.closeCli {
				_ = t.cli.Close()
			}
		}
	}
	return len(targets)
}

func (n *Net) syncActiveStreamsLocked() (healResets []*activeStream) {
	for _, st := range n.sortedStreamsLocked() {
		if n.syncOneStreamLocked(st) {
			healResets = append(healResets, st)
		}
	}
	n.syncPendingDialsLocked()
	n.refusePendingDialsLocked()
	return healResets
}

func (n *Net) syncOneStreamLocked(st *activeStream) (healReset bool) {
	wasBlocked := st.cliToSrvBlocked || st.srvToCliBlocked
	wasPartBlocked := st.cliToSrvPartBlocked || st.srvToCliPartBlocked
	c2sPart := n.isBlockedByPartOrPauseLocked(st.cliHost, st.srvHost, st.cliAP, st.srvAP)
	s2cPart := n.isBlockedByPartOrPauseLocked(st.srvHost, st.cliHost, st.srvAP, st.cliAP)
	c2s := c2sPart || n.isHeldLocked(st.cliAP, st.srvAP)
	s2c := s2cPart || n.isHeldLocked(st.srvAP, st.cliAP)
	st.cliToSrvPartBlocked = c2sPart
	st.srvToCliPartBlocked = s2cPart
	st.cliToSrvBlocked = c2s
	st.srvToCliBlocked = s2c
	cliHadInflight := st.cliConn.setWriteBlocked(c2s, s2c)
	srvHadInflight := st.srvConn.setWriteBlocked(s2c, c2s)
	nowBlocked := c2s || s2c
	nowPartBlocked := c2sPart || s2cPart

	if !wasPartBlocked && nowPartBlocked {
		if (cliHadInflight && c2sPart) || (srvHadInflight && s2cPart) {
			st.dirty = true
		}
	}
	if wasPartBlocked && !nowPartBlocked && st.dirty {
		st.dirty = false
		if !st.cliCrashed && !st.srvCrashed {
			c2sCfg := n.effectiveStreamCfgForHalfLocked(st, true)
			s2cCfg := n.effectiveStreamCfgForHalfLocked(st, false)
			if c2sCfg.HealReset || s2cCfg.HealReset {
				healReset = true
			}
		}
	}
	if wasBlocked && !nowBlocked {
		st.cliUnackedSeq = 0
		st.cliUnackedSince = time.Time{}
		st.cliBlackholeSeq = 0
		st.srvUnackedSeq = 0
		st.srvUnackedSince = time.Time{}
		st.srvBlackholeSeq = 0
		st.cliKeepAliveGen++
		st.srvKeepAliveGen++
	} else if !wasBlocked && nowBlocked {
		now := time.Now()
		if cliHadInflight {
			if st.cliUnackedSeq == 0 {
				st.synthEpochSeq++
				st.cliUnackedSeq = (uint64(1) << 63) | st.synthEpochSeq
				st.cliUnackedSince = now
			}
		}
		if srvHadInflight {
			if st.srvUnackedSeq == 0 {
				st.synthEpochSeq++
				st.srvUnackedSeq = (uint64(1) << 63) | st.synthEpochSeq
				st.srvUnackedSince = now
			}
		}
		if st.cliUnackedSeq != 0 {
			n.armBlackholeCheckLocked(st, true)
		}
		if st.srvUnackedSeq != 0 {
			n.armBlackholeCheckLocked(st, false)
		}
		if st.cliKeepAliveOn {
			n.armKeepAliveLocked(st, true)
		}
		if st.srvKeepAliveOn {
			n.armKeepAliveLocked(st, false)
		}
	}
	return healReset
}

func (n *Net) applyHealResets(streams []*activeStream) {
	if len(streams) == 0 {
		return
	}
	var post []traceDispatch
	now := time.Now()
	n.mu.Lock()
	for _, st := range streams {
		n.recordTraceLocked(&post, TraceEvent{
			At:     now,
			Kind:   TraceConnReset,
			From:   st.cliAP,
			To:     st.srvAP,
			Reason: "heal-reset",
		}, nil)
	}
	n.mu.Unlock()
	for _, st := range streams {
		_ = st.cliConn.abortLocal(syscall.ECONNRESET)
		st.cliConn.gate.NotifyDeadline(true)
		st.cliConn.gate.NotifyDeadline(false)
		_ = st.srvConn.abortLocal(syscall.ECONNRESET)
		st.srvConn.gate.NotifyDeadline(true)
		st.srvConn.gate.NotifyDeadline(false)
	}
	n.dispatchTrace(post)
}

func (n *Net) syncPendingDialsLocked() {
	for _, pd := range n.blockedDials {
		if pd.ended() {
			continue
		}
		part := n.isBlockedByPartOrPauseLocked(pd.cliHost, pd.srvHost, pd.cliAP, pd.srvAP) || n.isBlockedByPartOrPauseLocked(pd.srvHost, pd.cliHost, pd.srvAP, pd.cliAP)
		held := !part && (n.isHeldLocked(pd.cliAP, pd.srvAP) || n.isHeldLocked(pd.srvAP, pd.cliAP))
		wasBlocked := pd.blocked
		pd.blocked = part || held
		if pd.blocked {
			pd.blockedByPart = part
		}
		if wasBlocked != pd.blocked {
			core.NotifyChan(&pd.blockWake)
		}
	}
}

func (n *Net) refusePendingDialsLocked() {
	match := func(pd *pendingTCPDial) bool {
		return n.isRefusedLocked(pd.cliAP, pd.srvAP)
	}
	n.blockedDials.refuseLocked(match)
}

func (n *Net) scheduleReleasedLocked(now time.Time, pkts []heldPacket, post *[]traceDispatch) (int, []*StreamConn) {
	if len(pkts) == 0 || n.closed {
		return 0, nil
	}
	released := 0
	preemptedAny := false
	for _, hp := range pkts {
		if n.isBlockedByPartOrPauseLocked(hp.fromHost, hp.toHost, hp.link.from, hp.link.to) {
			n.pktStats.Partitioned++
			n.recordTraceLocked(post, TraceEvent{
				At:     now,
				Kind:   TracePacketPartitioned,
				From:   hp.link.from,
				To:     hp.link.to,
				Reason: "partition",
			}, hp.data)
			continue
		}
		n.pktStats.Released++
		released++
		due := addDurationClamped(now, hp.delay)
		_, preempted := n.events.Push(due, scheduledEvent{kind: evPacketDeliver, pkt: hp.routedPacket})
		n.inFlightPackets++
		if preempted {
			preemptedAny = true
		}
		n.recordTraceLocked(post, TraceEvent{
			At:           now,
			Kind:         TracePacketReleased,
			From:         hp.link.from,
			To:           hp.link.to,
			SampledDelay: hp.delay,
			TotalDelay:   hp.delay,
			Reason:       "release",
		}, hp.data)
	}
	if released == 0 {
		return 0, nil
	}
	flushed, aborts := n.flushDueLocked(now)
	*post = append(*post, flushed...)
	n.sched.EnsureStartedLocked(n.events.Len() > 0, preemptedAny)
	return released, aborts
}

func (n *Net) flushDueLocked(now time.Time) (post []traceDispatch, aborts []*StreamConn) {
	n.events.DrainDue(now, func(ev core.Event[scheduledEvent]) {
		switch ev.Item.kind {
		case evPacketDeliver:
			n.inFlightPackets--
			n.deliverLocked(now, ev.Item.pkt, &post)
		case evBlackholeCheck:
			if sc := n.handleBlackholeCheckLocked(ev.Item, &post); sc != nil {
				aborts = append(aborts, sc)
			}
		case evKeepAliveCheck:
			if sc := n.handleKeepAliveCheckLocked(ev.Item, &post); sc != nil {
				aborts = append(aborts, sc)
			}
		}
	})
	return post, aborts
}

func (n *Net) deliverLocked(now time.Time, pkt routedPacket, post *[]traceDispatch) {
	if n.closed {
		return
	}
	ep := n.lookupUDPEndpointLocked(pkt.toHost, pkt.link.to)
	if ep == nil || ep.closed {
		return
	}
	if ep.connected && ep.remoteAP != pkt.from {
		return
	}
	if !pkt.isDup {
		prevMax := n.maxDeliv[pkt.link]
		if pkt.linkSeq < prevMax {
			n.pktStats.Reordered++
		} else {
			n.maxDeliv[pkt.link] = pkt.linkSeq
		}
	}
	qCap := pkt.queueCap
	if qCap <= 0 {
		qCap = n.pktCfg.QueueCap
	}
	if qCap <= 0 {
		qCap = DefaultPacketQueueCap
	}
	msg := datagram{data: pkt.data, from: udpAddrFromAddrPort(pkt.from)}
	if !ep.queue.TryPush(msg, qCap) {
		n.pktStats.QueueDropped++
		n.pktStats.Dropped++
		n.recordTraceLocked(post, TraceEvent{
			At:     now,
			Kind:   TracePacketQueueDropped,
			From:   pkt.link.from,
			To:     pkt.link.to,
			Reason: "queue-full",
		}, pkt.data)
		return
	}
	n.pktStats.Delivered++
	core.NotifyChan(&ep.readable)
	n.recordTraceLocked(post, TraceEvent{
		At:           now,
		Kind:         TracePacketDelivered,
		From:         pkt.link.from,
		To:           pkt.link.to,
		SampledDelay: pkt.origDel,
		TotalDelay:   pkt.origDel,
		Reason:       "deliver",
	}, pkt.data)
}

func (n *Net) lookupUDPEndpointLocked(dstHost hostID, dstAP netip.AddrPort) *PacketEndpoint {
	if ep := n.udpEndpoints[hostAddrPort{host: dstHost, ap: dstAP}]; ep != nil {
		return ep
	}
	unspec := netip.IPv4Unspecified()
	if dstAP.Addr().Is6() {
		unspec = netip.IPv6Unspecified()
	}
	if ep := n.udpEndpoints[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(unspec, dstAP.Port())}]; ep != nil {
		return ep
	}
	if dstAP.Addr().Is4() {
		if ep := n.udpEndpoints[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(netip.IPv6Unspecified(), dstAP.Port())}]; ep != nil && !ep.v6Only {
			return ep
		}
	}
	return nil
}

type udpTarget struct {
	host hostID
	ap   netip.AddrPort
}

func (n *Net) resolveTargetAddrLocked(ep *PacketEndpoint, is6 bool, preferredIP netip.Addr) netip.AddrPort {
	if !ep.ap.Addr().IsUnspecified() {
		return ep.ap
	}
	if preferredIP.IsValid() && preferredIP.Is6() == is6 {
		return netip.AddrPortFrom(preferredIP, ep.ap.Port())
	}
	if hs := n.hosts[ep.host]; hs != nil {
		if ip, ok := hs.firstIP(is6); ok {
			return netip.AddrPortFrom(ip, ep.ap.Port())
		}
	}
	return ep.ap
}

func (n *Net) expandUDPTargetsLocked(buf []udpTarget, srcHost hostID, dstAP netip.AddrPort) []udpTarget {
	dstIP := dstAP.Addr().WithZone("").Unmap()
	port := dstAP.Port()

	if dstIP == ipv4Bcast {
		out := buf[:0]
		for _, ep := range valuesByAddr(n.udpEndpoints) {
			if ep.host == srcHost || ep.closed || ep.ap.Port() != port || ep.ap.Addr().IsLoopback() || !ep.acceptsFamily(false) {
				continue
			}
			hs := n.hosts[ep.host]
			if ep.ap.Addr().IsUnspecified() && hs != nil && !hs.hasFamily(false) {
				continue
			}
			out = append(out, udpTarget{host: ep.host, ap: n.resolveTargetAddrLocked(ep, false, netip.Addr{})})
		}
		return out
	}
	if dstIP.IsMulticast() {
		is6 := dstIP.Is6()
		out := buf[:0]
		for _, ep := range valuesByAddr(n.udpEndpoints) {
			if ep.closed || ep.ap.Port() != port || ep.ap.Addr().IsLoopback() || !ep.acceptsFamily(is6) {
				continue
			}
			hs := n.hosts[ep.host]
			if hs == nil || !hs.groups[dstIP] {
				continue
			}
			if ep.ap.Addr().IsUnspecified() && !hs.hasFamily(is6) {
				continue
			}
			out = append(out, udpTarget{host: ep.host, ap: n.resolveTargetAddrLocked(ep, is6, netip.Addr{})})
		}
		return out
	}
	if dstIP.Is4() && !dstIP.IsLoopback() && n.subnetBcast[dstIP] {
		out := buf[:0]
		for _, ep := range valuesByAddr(n.udpEndpoints) {
			if ep.host == srcHost || ep.closed || ep.ap.Port() != port || ep.ap.Addr().IsLoopback() || !ep.acceptsFamily(false) {
				continue
			}
			hs := n.hosts[ep.host]
			if hs == nil {
				continue
			}
			epIP := ep.ap.Addr()
			for _, p := range hs.prefixes {
				if !p.Addr().Is4() || p.Bits() == 0 || p.Bits() >= 31 {
					continue
				}
				if subnetBroadcastAddr(p) != dstIP {
					continue
				}
				if epIP.IsUnspecified() || (epIP.Is4() && p.Contains(epIP)) {
					out = append(out, udpTarget{host: ep.host, ap: n.resolveTargetAddrLocked(ep, false, p.Addr())})
					break
				}
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	dstHost := n.resolveDstHostLocked(srcHost, dstAP)
	return append(buf[:0], udpTarget{host: dstHost, ap: dstAP})
}

func (n *Net) resolveWildcardSrcLocked(hid hostID, srcAP, dstAP netip.AddrPort) (netip.AddrPort, error) {
	if !srcAP.Addr().IsUnspecified() {
		return srcAP, nil
	}
	dstIP := dstAP.Addr().WithZone("").Unmap()
	is6 := dstIP.Is6()
	if dstIP.IsLoopback() {
		if is6 {
			return netip.AddrPortFrom(ipv6Loopback, srcAP.Port()), nil
		}
		return netip.AddrPortFrom(ipv4Loopback, srcAP.Port()), nil
	}
	if hs := n.hosts[hid]; hs != nil {
		if ip, ok := hs.firstIP(is6); ok {
			return netip.AddrPortFrom(ip, srcAP.Port()), nil
		}
		if len(hs.ips) > 0 {
			return netip.AddrPort{}, syscall.ENETUNREACH
		}
	}
	if is6 {
		return netip.AddrPortFrom(ipv6Loopback, srcAP.Port()), nil
	}
	return netip.AddrPortFrom(ipv4Loopback, srcAP.Port()), nil
}

func (n *Net) rngForLinkLocked(lk linkKey) *packetFaultRNG {
	rng := n.linkRNGs[lk]
	if rng == nil {
		rng = newPacketFaultRNG(n.seed, lk.from, lk.to)
		n.linkRNGs[lk] = rng
	}
	return rng
}

// PacketStats flushes due events and returns cumulative UDP counters.
func (n *Net) PacketStats() PacketStats {
	n.mu.Lock()
	var post []traceDispatch
	var aborts []*StreamConn
	if !n.closed {
		post, aborts = n.flushDueLocked(time.Now())
	}
	st := n.pktStats
	n.mu.Unlock()
	n.finishPostUnlock(post, aborts)
	return st
}

// StreamStats returns cumulative TCP counters.
func (n *Net) StreamStats() StreamStats {
	n.mu.Lock()
	st := n.streamStats
	n.mu.Unlock()
	return st
}

// InFlightPackets flushes due events and returns the count of scheduled UDP
// packets still in flight.
func (n *Net) InFlightPackets() int {
	n.mu.Lock()
	var post []traceDispatch
	var aborts []*StreamConn
	if !n.closed {
		post, aborts = n.flushDueLocked(time.Now())
	}
	count := n.inFlightPackets
	n.mu.Unlock()
	n.finishPostUnlock(post, aborts)
	return count
}

// HeldPackets returns the number of UDP packets currently held.
func (n *Net) HeldPackets() int {
	n.mu.Lock()
	c := len(n.held)
	n.mu.Unlock()
	return c
}

// Close shuts down the switch, closes all listeners, UDP endpoints, and active
// TCP connections, cancels in-flight DNS lookups, and stops background packet
// delivery. Close is idempotent.
func (n *Net) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		n.sched.Wait()
		return nil
	}
	n.closed = true
	close(n.closedCh)
	n.closeCancel()
	n.events.Clear()
	n.inFlightPackets = 0
	n.held = nil
	n.packetPolicies = nil
	n.connHooks = nil
	n.observers = nil
	clear(n.partitions)
	clear(n.isolated)
	clear(n.holds)
	clear(n.refused)
	listeners := valuesByAddr(n.tcpListeners)
	endpoints := valuesByAddr(n.udpEndpoints)
	streams := n.sortedStreamsLocked()
	for _, ln := range listeners {
		ln.closed = true
		close(ln.closedCh)
		ln.pending = nil
	}
	n.blockedDials.closeLocked(net.ErrClosed)
	for _, ep := range endpoints {
		ep.closeLocked()
	}
	clear(n.tcpListeners)
	clear(n.udpEndpoints)
	clear(n.streams)
	clear(n.tcpClientPorts)
	clear(n.linkRNGs)
	clear(n.pktSeq)
	clear(n.maxDeliv)
	n.sched.CloseLocked()
	n.mu.Unlock()

	for _, st := range streams {
		_ = st.srvConn.Close()
		_ = st.cliConn.Close()
	}
	n.sched.Wait()
	return nil
}

func (n *Net) sortedStreamsLocked() []*activeStream {
	m := n.streams
	out := make([]*activeStream, 0, len(m))
	for _, st := range m {
		out = append(out, st)
	}
	slices.SortFunc(out, func(a, b *activeStream) int {
		if c := a.cliAP.Addr().Compare(b.cliAP.Addr()); c != 0 {
			return c
		}
		if c := cmp.Compare(a.cliAP.Port(), b.cliAP.Port()); c != 0 {
			return c
		}
		if c := a.srvAP.Addr().Compare(b.srvAP.Addr()); c != 0 {
			return c
		}
		return cmp.Compare(a.srvAP.Port(), b.srvAP.Port())
	})
	return out
}

type addrKeyed interface {
	sortKey() (hostID, netip.AddrPort)
}

func valuesByAddr[V addrKeyed](m map[hostAddrPort]V) []V {
	out := make([]V, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b V) int {
		ah, aap := a.sortKey()
		bh, bap := b.sortKey()
		if c := aap.Addr().Compare(bap.Addr()); c != 0 {
			return c
		}
		if c := cmp.Compare(aap.Port(), bap.Port()); c != 0 {
			return c
		}
		return cmp.Compare(ah, bh)
	})
	return out
}

func hashAddrPort(seed uint64, ap netip.AddrPort) uint64 {
	var b [18]byte
	a16 := ap.Addr().As16()
	copy(b[:16], a16[:])
	binary.BigEndian.PutUint16(b[16:], ap.Port())
	h := seed
	h = splitMix64(h ^ binary.BigEndian.Uint64(b[:8]))
	h = splitMix64(h ^ binary.BigEndian.Uint64(b[8:16]))
	h = splitMix64(h ^ uint64(binary.BigEndian.Uint16(b[16:])))
	return h
}

func tcpAddrFromAddrPort(ap netip.AddrPort) *net.TCPAddr {
	return &net.TCPAddr{IP: netIPFromAddr(ap.Addr()), Port: int(ap.Port())}
}

func udpAddrFromAddrPort(ap netip.AddrPort) *net.UDPAddr {
	return &net.UDPAddr{IP: netIPFromAddr(ap.Addr()), Port: int(ap.Port())}
}

func mustAddrSelector(method string, addr net.Addr) netip.AddrPort {
	if addr == nil {
		panic(fmt.Sprintf("wiretest: %s received nil address", method))
	}
	switch v := addr.(type) {
	case *net.IPAddr:
		if v == nil {
			panic(fmt.Sprintf("wiretest: %s received invalid IPAddr <nil>", method))
		}
		ip, ok := netip.AddrFromSlice(v.IP)
		if !ok {
			panic(fmt.Sprintf("wiretest: %s received invalid IPAddr %v", method, addr))
		}
		return netip.AddrPortFrom(ip.WithZone("").Unmap(), 0)
	case *net.TCPAddr:
		if v == nil {
			panic(fmt.Sprintf("wiretest: %s received invalid TCPAddr <nil>", method))
		}
		ip, ok := netip.AddrFromSlice(v.IP)
		if !ok || v.Port < 0 || v.Port > 65535 {
			panic(fmt.Sprintf("wiretest: %s received invalid TCPAddr %v", method, addr))
		}
		return netip.AddrPortFrom(ip.WithZone("").Unmap(), uint16(v.Port))
	case *net.UDPAddr:
		if v == nil {
			panic(fmt.Sprintf("wiretest: %s received invalid UDPAddr <nil>", method))
		}
		ip, ok := netip.AddrFromSlice(v.IP)
		if !ok || v.Port < 0 || v.Port > 65535 {
			panic(fmt.Sprintf("wiretest: %s received invalid UDPAddr %v", method, addr))
		}
		return netip.AddrPortFrom(ip.WithZone("").Unmap(), uint16(v.Port))
	default:
		s := addr.String()
		if ap, err := netip.ParseAddrPort(s); err == nil {
			return netip.AddrPortFrom(ap.Addr().WithZone("").Unmap(), ap.Port())
		}
		if ip, err := netip.ParseAddr(s); err == nil {
			return netip.AddrPortFrom(ip.WithZone("").Unmap(), 0)
		}
		if strings.EqualFold(s, "localhost") {
			return netip.AddrPortFrom(ipv4Loopback, 0)
		}
		if ap, err := parseVirtualHostPort(s); err == nil {
			return ap
		}
		panic(fmt.Sprintf("wiretest: %s received invalid address %q", method, s))
	}
}

func mustAddrSelectors(method string, addrs []net.Addr) []netip.AddrPort {
	out := make([]netip.AddrPort, len(addrs))
	for i, a := range addrs {
		out[i] = mustAddrSelector(method, a)
	}
	return out
}

func matchesAnySelector(sels []netip.AddrPort, target netip.AddrPort) bool {
	for _, s := range sels {
		if selectorCovers(s, target) {
			return true
		}
	}
	return false
}

// PacketEndpoint is a UDP endpoint bound on a [Net].
type PacketEndpoint struct {
	net        *Net
	host       hostID
	ap         netip.AddrPort
	fam        string
	v6Only     bool
	localAddr  *net.UDPAddr
	remoteAP   netip.AddrPort
	remoteAddr *net.UDPAddr
	connected  bool

	closed        bool
	closedCh      chan struct{}
	queue         core.PacketQueue[datagram]
	readable      chan struct{}
	readWake      chan struct{}
	readDeadline  time.Time
	writeDeadline time.Time
}

func newPacketEndpoint(n *Net, hid hostID, localAP, remoteAP netip.AddrPort, connected bool, fam string, v6Only bool) *PacketEndpoint {
	ep := &PacketEndpoint{
		net:       n,
		host:      hid,
		ap:        localAP,
		fam:       fam,
		v6Only:    v6Only,
		localAddr: udpAddrFromAddrPort(localAP),
		remoteAP:  remoteAP,
		connected: connected,
		closedCh:  make(chan struct{}),
		readable:  make(chan struct{}),
		readWake:  make(chan struct{}),
	}
	if connected {
		ep.remoteAddr = udpAddrFromAddrPort(remoteAP)
	}
	ep.queue.Init(DefaultPacketQueueCap)
	return ep
}

func (e *PacketEndpoint) sortKey() (hostID, netip.AddrPort) { return e.host, e.ap }
func (e *PacketEndpoint) isV6Only() bool                    { return e.v6Only }

func (e *PacketEndpoint) acceptsFamily(is6 bool) bool {
	if e.fam == "4" {
		return !is6
	}
	if e.fam == "6" || e.v6Only {
		return is6
	}
	ip := e.ap.Addr()
	if ip.IsUnspecified() {
		if ip.Is4() {
			return !is6
		}
		return true
	}
	return ip.Is6() == is6
}

// LocalAddr returns the endpoint's bound local UDP address.
func (e *PacketEndpoint) LocalAddr() net.Addr { return cloneUDPAddr(e.localAddr) }

// RemoteAddr returns the connected peer's UDP address for endpoints created via
// Dial or DialContext, or nil for unconnected endpoints created via ListenPacket.
func (e *PacketEndpoint) RemoteAddr() net.Addr {
	if !e.connected {
		return nil
	}
	return cloneUDPAddr(e.remoteAddr)
}

// DialContext connects to address on network from this endpoint's owning [Host]
// and [Net].
func (e *PacketEndpoint) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	e.net.mu.Lock()
	closed := e.closed || e.net.closed
	e.net.mu.Unlock()
	if closed {
		return nil, &net.OpError{Op: "dial", Net: network, Source: cloneUDPAddr(e.localAddr), Err: net.ErrClosed}
	}
	return e.net.dialFromHostContext(ctx, e.host, network, "", address)
}

// Read reads the next delivered datagram payload into b.
func (e *PacketEndpoint) Read(b []byte) (int, error) {
	n, _, err := e.ReadFrom(b)
	return n, err
}

// Write sends b to the connected peer. On an unconnected endpoint created by
// ListenPacket, Write fails with [syscall.EDESTADDRREQ].
func (e *PacketEndpoint) Write(b []byte) (int, error) {
	if !e.connected {
		return 0, &net.OpError{Op: "write", Net: "udp", Source: cloneUDPAddr(e.localAddr), Err: errWriteUnconnected}
	}
	return e.writeTo(b, e.remoteAP)
}

// TryReadFrom dequeues one delivered datagram without blocking or checking deadlines.
func (e *PacketEndpoint) TryReadFrom(p []byte) (n int, addr net.Addr, ok bool) {
	e.net.mu.Lock()
	var post []traceDispatch
	var aborts []*StreamConn
	if !e.net.closed && !e.closed {
		post, aborts = e.net.flushDueLocked(time.Now())
	}
	var msg datagram
	if !e.closed {
		msg, ok = e.queue.Pop()
	}
	e.net.mu.Unlock()
	e.net.finishPostUnlock(post, aborts)
	if !ok {
		return 0, nil, false
	}
	return copy(p, msg.data), cloneUDPAddr(msg.from), true
}

func (e *PacketEndpoint) opErr(op string, addr net.Addr, err error) error {
	return &net.OpError{Op: op, Net: "udp", Source: cloneUDPAddr(e.localAddr), Addr: addr, Err: err}
}

// ReadFrom waits for and copies the next delivered datagram into p, returning
// the number of bytes copied and the sender's UDP address.
func (e *PacketEndpoint) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		e.net.mu.Lock()
		var post []traceDispatch
		var aborts []*StreamConn
		if !e.net.closed && !e.closed {
			post, aborts = e.net.flushDueLocked(time.Now())
		}
		if e.closed || e.net.closed {
			e.net.mu.Unlock()
			e.net.finishPostUnlock(post, aborts)
			return 0, nil, e.opErr("read", nil, net.ErrClosed)
		}
		if !e.readDeadline.IsZero() && !time.Now().Before(e.readDeadline) {
			e.net.mu.Unlock()
			e.net.finishPostUnlock(post, aborts)
			return 0, nil, e.opErr("read", nil, os.ErrDeadlineExceeded)
		}
		if msg, ok := e.queue.Pop(); ok {
			e.net.mu.Unlock()
			e.net.finishPostUnlock(post, aborts)
			return copy(p, msg.data), cloneUDPAddr(msg.from), nil
		}
		dl := e.readDeadline
		readable := e.readable
		readWake := e.readWake
		closedCh := e.closedCh
		netClosedCh := e.net.closedCh
		e.net.mu.Unlock()
		e.net.finishPostUnlock(post, aborts)
		core.WaitDeadline(dl, closedCh, netClosedCh, readable, readWake)
	}
}

// WriteTo sends p as a UDP datagram to addr (supporting unicast, broadcast, and
// multicast targets). On a connected endpoint created by Dial or DialContext,
// WriteTo fails with [net.ErrWriteToConnected].
func (e *PacketEndpoint) WriteTo(p []byte, addr net.Addr) (int, error) {
	if e.connected {
		return 0, &net.OpError{Op: "write", Net: "udp", Source: cloneUDPAddr(e.localAddr), Addr: addr, Err: errWriteToConnected}
	}
	if addr == nil {
		return 0, &net.OpError{Op: "write", Net: "udp", Source: cloneUDPAddr(e.localAddr), Err: errors.New("missing address")}
	}
	dstAP, err := parseVirtualHostPort(addr.String())
	if err != nil {
		e.net.mu.Lock()
		if e.closed || e.net.closed {
			e.net.mu.Unlock()
			return 0, e.opErr("write", addr, net.ErrClosed)
		}
		if !e.writeDeadline.IsZero() && !time.Now().Before(e.writeDeadline) {
			e.net.mu.Unlock()
			return 0, e.opErr("write", addr, os.ErrDeadlineExceeded)
		}
		e.net.mu.Unlock()
		return 0, net.InvalidAddrError(err.Error())
	}
	return e.writeTo(p, dstAP)
}

func applyPacketActionPayload(data []byte, act PacketAction) (out []byte, didTrunc, didCorrupt, modified bool) {
	out = data
	if act.hasReplace {
		if !bytes.Equal(out, act.replace) {
			if len(act.replace) < len(out) && bytes.HasPrefix(out, act.replace) {
				didTrunc = true
			} else {
				didCorrupt = true
			}
			modified = true
		}
		out = bytes.Clone(act.replace)
	}
	if act.hasTrunc && act.truncTo < len(out) {
		out = out[:act.truncTo]
		didTrunc = true
		modified = true
	}
	if act.hasCorrupt && act.corruptIdx < len(out) && act.corruptXOR != 0 {
		out[act.corruptIdx] ^= act.corruptXOR
		didCorrupt = true
		modified = true
	}
	return out, didTrunc, didCorrupt, modified
}

type preFanoutResult struct {
	act        PacketAction
	data       []byte
	didTrunc   bool
	didCorrupt bool
	modified   bool
}

func (e *PacketEndpoint) writeTo(p []byte, dstAP netip.AddrPort) (int, error) {
	data := bytes.Clone(p)
	n := e.net

	n.mu.Lock()
	if e.closed || n.closed {
		n.mu.Unlock()
		return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), net.ErrClosed)
	}
	if !e.writeDeadline.IsZero() && !time.Now().Before(e.writeDeadline) {
		n.mu.Unlock()
		return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), os.ErrDeadlineExceeded)
	}
	if !e.acceptsFamily(dstAP.Addr().Is6()) {
		n.mu.Unlock()
		return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), syscall.EAFNOSUPPORT)
	}
	policies := n.snapshotPacketPoliciesLocked()
	n.mu.Unlock()

	pre := preFanoutResult{data: bytes.Clone(data)}
	for _, pol := range policies {
		act, perr := pol.PreFanout(PacketInfo{
			From: e.ap,
			To:   dstAP,
			Data: bytes.Clone(pre.data),
		})
		if perr != nil {
			return 0, perr
		}
		if !act.isExplicit() {
			continue
		}
		pre.act = mergePacketAction(pre.act, act)
		var dt, dc, mod bool
		pre.data, dt, dc, mod = applyPacketActionPayload(pre.data, act)
		pre.didTrunc = pre.didTrunc || dt
		pre.didCorrupt = pre.didCorrupt || dc
		pre.modified = pre.modified || mod
		if pre.act.drop {
			break
		}
	}
	if pre.act.drop {
		var post []traceDispatch
		now := time.Now()
		n.mu.Lock()
		if e.closed || n.closed {
			n.mu.Unlock()
			return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), net.ErrClosed)
		}
		if !e.writeDeadline.IsZero() && !now.Before(e.writeDeadline) {
			n.mu.Unlock()
			return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), os.ErrDeadlineExceeded)
		}
		srcAP := e.ap
		if resolved, err := n.resolveWildcardSrcLocked(e.host, e.ap, dstAP); err == nil {
			srcAP = resolved
		}
		n.pktStats.Sent++
		n.pktStats.Dropped++
		n.recordTraceLocked(&post, TraceEvent{
			At:   now,
			Kind: TracePacketSent,
			From: srcAP,
			To:   dstAP,
		}, data)
		n.recordTraceLocked(&post, TraceEvent{
			At:     now,
			Kind:   TracePacketDropped,
			From:   srcAP,
			To:     dstAP,
			Reason: "drop",
		}, pre.data)
		n.mu.Unlock()
		n.dispatchTrace(post)
		return len(p), nil
	}

	var post []traceDispatch
	var aborts []*StreamConn
	var targetBuf [1]udpTarget
	n.mu.Lock()
	if e.closed || n.closed {
		n.mu.Unlock()
		return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), net.ErrClosed)
	}
	if !e.writeDeadline.IsZero() && !time.Now().Before(e.writeDeadline) {
		n.mu.Unlock()
		return 0, e.opErr("write", udpAddrFromAddrPort(dstAP), os.ErrDeadlineExceeded)
	}
	targets := n.expandUDPTargetsLocked(targetBuf[:0], e.host, dstAP)
	policies = n.snapshotPacketPoliciesLocked()
	n.mu.Unlock()

	for _, tgt := range targets {
		if err := e.sendToOneTarget(tgt, data, pre, policies, &post, &aborts); err != nil {
			n.finishPostUnlock(post, aborts)
			return 0, err
		}
	}
	n.finishPostUnlock(post, aborts)
	return len(p), nil
}

func (e *PacketEndpoint) sendToOneTarget(tgt udpTarget, origData []byte, pre preFanoutResult, policies []PacketPolicy, post *[]traceDispatch, aborts *[]*StreamConn) error {
	n := e.net

	n.mu.Lock()
	if e.closed || n.closed {
		n.mu.Unlock()
		return e.opErr("write", udpAddrFromAddrPort(tgt.ap), net.ErrClosed)
	}
	if !e.writeDeadline.IsZero() && !time.Now().Before(e.writeDeadline) {
		n.mu.Unlock()
		return e.opErr("write", udpAddrFromAddrPort(tgt.ap), os.ErrDeadlineExceeded)
	}
	srcAP, srcErr := n.resolveWildcardSrcLocked(e.host, e.ap, tgt.ap)
	if srcErr != nil {
		n.mu.Unlock()
		return e.opErr("write", udpAddrFromAddrPort(tgt.ap), srcErr)
	}
	lk := linkKey{from: srcAP, to: tgt.ap}
	if n.isBlockedByPartOrPauseLocked(e.host, tgt.host, srcAP, tgt.ap) {
		n.pktStats.Sent++
		n.pktStats.Partitioned++
		n.recordTraceLocked(post, TraceEvent{
			At:     time.Now(),
			Kind:   TracePacketPartitioned,
			From:   srcAP,
			To:     tgt.ap,
			Reason: "partition",
		}, origData)
		n.mu.Unlock()
		return nil
	}
	n.pktSeq[lk]++
	linkSeq := n.pktSeq[lk]
	n.mu.Unlock()

	act := pre.act
	outData := bytes.Clone(pre.data)
	didTrunc := pre.didTrunc
	didCorrupt := pre.didCorrupt
	modified := pre.modified
	if len(policies) > 0 {
		for _, pol := range policies {
			info := PacketInfo{
				From: srcAP,
				To:   tgt.ap,
				Seq:  linkSeq,
				Data: bytes.Clone(outData),
			}
			pa, stop := pol.PostFanout(info)
			if pa.isExplicit() {
				act = mergePacketAction(act, pa)
				var dt, dc, mod bool
				outData, dt, dc, mod = applyPacketActionPayload(outData, pa)
				didTrunc = didTrunc || dt
				didCorrupt = didCorrupt || dc
				modified = modified || mod
			}
			if stop || act.drop {
				break
			}
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if e.closed || n.closed {
		return e.opErr("write", udpAddrFromAddrPort(tgt.ap), net.ErrClosed)
	}
	now := time.Now()
	if !e.writeDeadline.IsZero() && !now.Before(e.writeDeadline) {
		return e.opErr("write", udpAddrFromAddrPort(tgt.ap), os.ErrDeadlineExceeded)
	}
	n.pktStats.Sent++
	if n.isBlockedByPartOrPauseLocked(e.host, tgt.host, srcAP, tgt.ap) {
		n.pktStats.Partitioned++
		n.recordTraceLocked(post, TraceEvent{
			At:     now,
			Kind:   TracePacketPartitioned,
			From:   srcAP,
			To:     tgt.ap,
			Reason: "partition",
		}, origData)
		return nil
	}

	cfg, isLink := n.packetConfigLocked(srcAP, tgt.ap)
	qCap := 0
	if isLink {
		qCap = cfg.QueueCap
	}
	rng := n.rngForLinkLocked(lk)

	n.recordTraceLocked(post, TraceEvent{
		At:   now,
		Kind: TracePacketSent,
		From: srcAP,
		To:   tgt.ap,
	}, origData)

	if act.drop {
		n.pktStats.Dropped++
		n.recordTraceLocked(post, TraceEvent{
			At:     now,
			Kind:   TracePacketDropped,
			From:   srcAP,
			To:     tgt.ap,
			Reason: "drop",
		}, outData)
		return nil
	}

	var delay time.Duration
	var dup bool
	var dupDelay time.Duration
	if act.isExplicit() {
		if didTrunc {
			n.pktStats.Truncated++
		}
		if didCorrupt {
			n.pktStats.Corrupted++
		}
		if modified {
			n.recordTraceLocked(post, TraceEvent{
				At:     now,
				Kind:   TracePacketModified,
				From:   srcAP,
				To:     tgt.ap,
				Reason: "modify",
			}, outData)
		}
		if act.hasDelay {
			delay = act.delay
		} else {
			delay = rng.drawDelay(cfg)
		}
		if act.hasDup {
			dup = true
			dupDelay = act.dupDelay
		}
	} else {
		var dropped bool
		outData, delay, dup, dupDelay, dropped = n.applyPacketConfigLocked(now, rng, cfg, srcAP, tgt.ap, outData, post)
		if dropped {
			return nil
		}
	}

	rp := routedPacket{
		fromHost: e.host,
		toHost:   tgt.host,
		link:     lk,
		linkSeq:  linkSeq,
		from:     srcAP,
		data:     outData,
		queueCap: qCap,
		origDel:  delay,
	}
	var dupPkt routedPacket
	if dup {
		dupPkt = rp
		dupPkt.isDup = true
		dupPkt.data = bytes.Clone(outData)
		dupPkt.origDel = addDurationDurClamped(delay, dupDelay)
		n.pktStats.Duplicated++
		n.recordTraceLocked(post, TraceEvent{
			At:           now,
			Kind:         TracePacketDuplicated,
			From:         srcAP,
			To:           tgt.ap,
			SampledDelay: dupPkt.origDel,
			Reason:       "duplicate",
		}, outData)
	}
	if act.hold || n.isHeldLocked(srcAP, tgt.ap) {
		n.held = append(n.held, heldPacket{routedPacket: rp, delay: delay})
		n.pktStats.Held++
		n.recordTraceLocked(post, TraceEvent{
			At:           now,
			Kind:         TracePacketHeld,
			From:         srcAP,
			To:           tgt.ap,
			SampledDelay: delay,
			Reason:       "hold",
		}, outData)
		if dup {
			n.held = append(n.held, heldPacket{routedPacket: dupPkt, delay: dupPkt.origDel})
			n.pktStats.Held++
		}
		return nil
	}

	_, preempted := n.events.Push(addDurationClamped(now, delay), scheduledEvent{kind: evPacketDeliver, pkt: rp})
	n.inFlightPackets++
	if dup {
		_, dupPre := n.events.Push(addDurationClamped(now, dupPkt.origDel), scheduledEvent{kind: evPacketDeliver, pkt: dupPkt})
		n.inFlightPackets++
		if dupPre {
			preempted = true
		}
	}
	flushed, flAborts := n.flushDueLocked(now)
	*post = append(*post, flushed...)
	*aborts = append(*aborts, flAborts...)
	n.sched.EnsureStartedLocked(n.events.Len() > 0, preempted)
	return nil
}

func (e *PacketEndpoint) closeLocked() {
	if !e.closed {
		e.closed = true
		e.queue.Clear()
		close(e.closedCh)
	}
}

// Close unbinds and closes the endpoint, discarding unread queued datagrams and
// unblocking pending ReadFrom calls with [net.ErrClosed].
func (e *PacketEndpoint) Close() error {
	e.net.mu.Lock()
	delete(e.net.udpEndpoints, hostAddrPort{host: e.host, ap: e.ap})
	e.closeLocked()
	e.net.mu.Unlock()
	return nil
}

func (e *PacketEndpoint) setClosedErr() error {
	return &net.OpError{Op: "set", Net: "udp", Addr: cloneUDPAddr(e.localAddr), Err: net.ErrClosed}
}

// SetDeadline sets both read and write deadlines on e.
func (e *PacketEndpoint) SetDeadline(t time.Time) error {
	e.net.mu.Lock()
	if e.closed || e.net.closed {
		e.net.mu.Unlock()
		return e.setClosedErr()
	}
	e.readDeadline, e.writeDeadline = t, t
	core.NotifyChan(&e.readWake)
	e.net.mu.Unlock()
	return nil
}

// SetReadDeadline sets the read deadline on e.
func (e *PacketEndpoint) SetReadDeadline(t time.Time) error {
	e.net.mu.Lock()
	if e.closed || e.net.closed {
		e.net.mu.Unlock()
		return e.setClosedErr()
	}
	e.readDeadline = t
	core.NotifyChan(&e.readWake)
	e.net.mu.Unlock()
	return nil
}

// SetWriteDeadline sets the write deadline on e.
func (e *PacketEndpoint) SetWriteDeadline(t time.Time) error {
	e.net.mu.Lock()
	if e.closed || e.net.closed {
		e.net.mu.Unlock()
		return e.setClosedErr()
	}
	e.writeDeadline = t
	e.net.mu.Unlock()
	return nil
}

// StreamListener is a TCP listener owned by a [Net].
type StreamListener struct {
	net     *Net
	host    hostID
	ap      netip.AddrPort
	v6Only  bool
	tcpAddr *net.TCPAddr

	pending        tcpDialQueue
	handshaking    int
	backlog        int
	acceptWake     chan struct{}
	acceptDeadline time.Time
	closed         bool
	closedCh       chan struct{}

	// Guarded by l.mu (acquired only after net.mu when both are held).
	mu               lock.Mutex
	cfg              StreamConfig
	hooks            []connHookEntry
	acceptedByClient map[netip.AddrPort]uint64
	stats            StreamStats
}

func (l *StreamListener) sortKey() (hostID, netip.AddrPort) { return l.host, l.ap }
func (l *StreamListener) isV6Only() bool                    { return l.v6Only }

func (l *StreamListener) setConfigLocked(cfg StreamConfig) {
	l.backlog = cfg.effectiveBacklog()
	l.mu.Lock()
	l.cfg = cfg
	l.mu.Unlock()
}

// SetConfig updates the listener's [StreamConfig] (including Backlog).
func (l *StreamListener) SetConfig(cfg StreamConfig) {
	validateStreamConfig(cfg)
	l.net.mu.Lock()
	l.setConfigLocked(cfg)
	l.net.mu.Unlock()
}

// Config returns the listener's current [StreamConfig].
func (l *StreamListener) Config() StreamConfig {
	l.mu.Lock()
	cfg := l.cfg
	l.mu.Unlock()
	return cfg
}

// AddConnHook appends a listener-scoped [ConnHook] and returns an idempotent
// remove function.
func (l *StreamListener) AddConnHook(h ConnHook) func() {
	l.net.mu.Lock()
	l.net.nextHookID++
	id := l.net.nextHookID
	l.net.mu.Unlock()
	l.mu.Lock()
	l.hooks = append(l.hooks, connHookEntry{id: id, hook: h})
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		l.hooks = slices.DeleteFunc(l.hooks, func(e connHookEntry) bool { return e.id == id })
		l.mu.Unlock()
	}
}

// Stats returns listener-attributed TCP counters.
func (l *StreamListener) Stats() StreamStats {
	l.mu.Lock()
	st := l.stats
	l.mu.Unlock()
	return st
}

// DialContext dials this listener on its owning [Net].
func (l *StreamListener) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	if network == "" || network == "pipe" {
		network = "tcp"
	}
	if _, err := parseVirtualNetworkFamily(network, "tcp"); err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	l.net.mu.Lock()
	closed := l.closed || l.net.closed
	l.net.mu.Unlock()
	if closed {
		return nil, &net.OpError{Op: "dial", Net: network, Addr: l.Addr(), Err: net.ErrClosed}
	}
	dst := l.ap
	if dst.Addr().IsUnspecified() {
		fam, _ := parseVirtualNetworkFamily(network, "tcp")
		useV6 := dst.Addr().Is6()
		if useV6 && !l.v6Only {
			if fam == "4" {
				useV6 = false
			} else if fam == "" {
				l.net.mu.Lock()
				hs := l.net.hosts[l.host]
				hasV4 := hs == nil || hs.hasFamily(false)
				l.net.mu.Unlock()
				if hasV4 {
					useV6 = false
				}
			}
		}
		if useV6 {
			dst = netip.AddrPortFrom(ipv6Loopback, dst.Port())
		} else {
			dst = netip.AddrPortFrom(ipv4Loopback, dst.Port())
		}
	}
	return l.net.dialFromHostContext(ctx, l.host, network, "", dst.String())
}

// Accept waits for and returns the next established connection from the
// listener's backlog in FIFO order, running any registered OnAccept hooks
// before returning.
func (l *StreamListener) Accept() (net.Conn, error) {
	for {
		var post []traceDispatch
		l.net.mu.Lock()
		if l.closed || l.net.closed {
			l.net.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.Addr(), Err: net.ErrClosed}
		}
		dl := l.acceptDeadline
		if !dl.IsZero() && !time.Now().Before(dl) {
			l.net.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.Addr(), Err: os.ErrDeadlineExceeded}
		}
		var claimed *pendingTCPDial
		if len(l.pending) > 0 {
			claimed = l.pending[0]
			l.pending = slices.Delete(l.pending, 0, 1)
		}
		if claimed != nil {
			st := l.net.streams[claimed.srvConn]
			info := ConnInfo{
				Seq:        claimed.seq,
				ClientSeq:  claimed.clientSeq,
				ClientAddr: tcpAddrFromAddrPort(claimed.cliAP),
				ServerAddr: tcpAddrFromAddrPort(claimed.srvAP),
				Conn:       claimed.srvConn,
			}
			hooks := l.net.snapshotConnHooksLocked(l)
			l.net.mu.Unlock()

			func() {
				panicked := true
				defer func() {
					if panicked {
						_ = claimed.srvConn.Close()
					}
				}()
				runAcceptHooks(hooks, info)
				panicked = false
			}()

			l.net.mu.Lock()
			if st != nil {
				st.accepted = true
			}
			l.net.streamStats.Accepted++
			l.mu.Lock()
			l.stats.Accepted++
			l.mu.Unlock()
			l.net.recordTraceLocked(&post, TraceEvent{
				At:     time.Now(),
				Kind:   TraceConnAccepted,
				From:   claimed.cliAP,
				To:     claimed.srvAP,
				Reason: "accept",
			}, nil)
			l.net.mu.Unlock()
			l.net.dispatchTrace(post)
			return claimed.srvConn, nil
		}
		wake := l.acceptWake
		closedCh := l.closedCh
		netClosedCh := l.net.closedCh
		l.net.mu.Unlock()
		core.WaitDeadline(dl, closedCh, netClosedCh, wake, nil)
	}
}

// Close closes the listener. Pending dials receive ECONNREFUSED, while
// already-established connections waiting in the backlog receive ECONNRESET.
func (l *StreamListener) Close() error {
	var backlog []*StreamConn
	l.net.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.closedCh)
		delete(l.net.tcpListeners, hostAddrPort{host: l.host, ap: l.ap})
		for _, pd := range l.net.blockedDials {
			if pd.ln != l || pd.ended() {
				continue
			}
			if !pd.blocked && pd.closeErr == nil {
				pd.closeErr = syscall.ECONNREFUSED
				core.NotifyChan(&pd.blockWake)
			}
			pd.ln = nil
		}
		for _, pd := range l.pending {
			if pd.srvConn != nil {
				backlog = append(backlog, pd.srvConn)
			}
		}
		l.pending = nil
	}
	l.net.mu.Unlock()

	for _, sc := range backlog {
		_ = sc.abortPeer(syscall.ECONNRESET, false)
		sc.gate.MarkClosed()
	}
	return nil
}

// SetDeadline sets the listener accept deadline.
func (l *StreamListener) SetDeadline(t time.Time) error {
	l.net.mu.Lock()
	if l.closed || l.net.closed {
		l.net.mu.Unlock()
		return net.ErrClosed
	}
	l.acceptDeadline = t
	core.NotifyChan(&l.acceptWake)
	l.net.mu.Unlock()
	return nil
}

// Addr returns the listener's bound TCP address.
func (l *StreamListener) Addr() net.Addr {
	return &net.TCPAddr{IP: append(net.IP(nil), l.tcpAddr.IP...), Port: l.tcpAddr.Port}
}
