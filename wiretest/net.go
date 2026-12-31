package wiretest

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
)

// DefaultPacketQueueCap is the per-endpoint UDP receive queue capacity in
// datagrams when [PacketConfig.QueueCap] is zero.
const DefaultPacketQueueCap = 128

const (
	firstEphemeralPort = 40000
	lastEphemeralPort  = 65535
)

var (
	ipv4Loopback = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	ipv6Loopback = netip.AddrFrom16([16]byte{15: 1})

	_ net.PacketConn = (*PacketEndpoint)(nil)
	_ net.Conn       = (*PacketEndpoint)(nil)
	_ net.Listener   = (*StreamListener)(nil)
)

// PacketConfig configures deterministic packet delay, reordering, loss,
// duplication, truncation, corruption, and receive-queue capacity on a [Net].
type PacketConfig struct {
	// MinDelay and MaxDelay bound the uniform random base flight delay of each
	// datagram, both inclusive. When MaxDelay is zero, every datagram's base
	// flight delay is MinDelay (before TailDelay). Datagrams with different
	// delays can arrive out of order.
	MinDelay time.Duration
	MaxDelay time.Duration

	// TailRate is the probability in [0, 1] of adding TailDelay to a datagram's
	// flight delay. Zero disables tail latency.
	TailRate float64

	// TailDelay is the extra fixed flight delay added when TailRate triggers.
	// Zero disables tail latency.
	TailDelay time.Duration

	// DropRate is the probability in [0, 1] of losing a datagram.
	DropRate float64

	// DupRate is the probability in [0, 1] of delivering a second copy. The copy
	// takes up to MaxDelay (or MinDelay, if larger) longer than the original.
	DupRate float64

	// TruncateRate is the probability in [0, 1] of cutting a datagram short.
	TruncateRate float64

	// CorruptRate is the probability in [0, 1] of flipping one random bit.
	CorruptRate float64

	// MaxTruncate caps the bytes that a truncated datagram keeps. Zero allows
	// any length from one byte to one less than the full payload. A one-byte
	// payload always truncates to zero bytes.
	MaxTruncate int

	// QueueCap is the receive queue capacity of each endpoint in datagrams. A
	// datagram that arrives at a full queue is dropped. Zero selects
	// [DefaultPacketQueueCap], or the switch-wide capacity in a config for
	// [Net.SetLinkPacketConfig].
	QueueCap int
}

func validatePacketConfig(cfg PacketConfig) {
	if cfg.MinDelay < 0 {
		panic("wiretest: negative MinDelay")
	}
	if cfg.MaxDelay < 0 {
		panic("wiretest: negative MaxDelay")
	}
	if cfg.MaxDelay > 0 && cfg.MaxDelay < cfg.MinDelay {
		panic("wiretest: MaxDelay < MinDelay")
	}
	if cfg.TailDelay < 0 {
		panic("wiretest: negative TailDelay")
	}
	checkFaultRate("TailRate", cfg.TailRate)
	checkFaultRate("DropRate", cfg.DropRate)
	checkFaultRate("DupRate", cfg.DupRate)
	checkFaultRate("TruncateRate", cfg.TruncateRate)
	checkFaultRate("CorruptRate", cfg.CorruptRate)
	if cfg.MaxTruncate < 0 {
		panic("wiretest: negative MaxTruncate")
	}
	if cfg.QueueCap < 0 {
		panic("wiretest: negative QueueCap")
	}
}

func checkFaultRate(name string, r float64) {
	if math.IsNaN(r) || r < 0 || r > 1 {
		panic(fmt.Sprintf("wiretest: %s must be in [0, 1]", name))
	}
}

// PacketStats records UDP routing and fault counters observed on a [Net].
type PacketStats struct {
	Sent         uint64
	Delivered    uint64
	Partitioned  uint64
	Held         uint64
	Released     uint64
	Dropped      uint64
	QueueDropped uint64
	Duplicated   uint64
	Reordered    uint64
	Truncated    uint64
	Corrupted    uint64
}

// PacketInfo describes a non-partitioned outbound UDP datagram passed to a
// [Net.SetOnPacket] hook. Seq is 1-based and increments independently per
// directed (From, To) link (even when no hook is installed or DropRate drops a
// datagram; only datagrams dropped by an active partition before the hook do
// not advance Seq). Data is a detached copy of the caller's send buffer.
type PacketInfo struct {
	From netip.AddrPort
	To   netip.AddrPort
	Seq  uint64
	Data []byte
}

// PacketAction describes the fault decision returned by a [Net.SetOnPacket]
// hook. Its zero value passes the datagram through to [PacketConfig] or
// [Net.SetLinkPacketConfig] unchanged.
//
// Any non-zero action skips probabilistic fault draws (DropRate, TruncateRate,
// CorruptRate, and DupRate) for that datagram while keeping delay settings
// unless [PacketAction.Delay] is set, and keeping receive-queue capacity
// enforcement at delivery time.
type PacketAction struct {
	drop       bool
	hold       bool
	hasDelay   bool
	delay      time.Duration
	hasTrunc   bool
	truncTo    int
	hasCorrupt bool
	corruptIdx int
	corruptXOR byte
	hasReplace bool
	replace    []byte
	hasDup     bool
	dupDelay   time.Duration
}

// Drop discards the datagram and increments [PacketStats.Dropped]. Drop
// overrides all other fields on the action and any active [Net.Hold] rule,
// while [Net.SetPartition] and [Net.Isolate] still take precedence.
func (a PacketAction) Drop() PacketAction {
	a.drop = true
	return a
}

// Hold buffers the datagram until [Net.Release] or [Net.ReleaseAll] releases
// it, incrementing [PacketStats.Held]. If a [Net.Hold] rule is also active for
// the link, the datagram remains held until that rule is cleared too.
func (a PacketAction) Hold() PacketAction {
	a.hold = true
	return a
}

// Delay overrides the datagram's flight delay to exactly d, skipping
// [PacketConfig.MinDelay], [PacketConfig.MaxDelay], [PacketConfig.TailRate],
// and [PacketConfig.TailDelay]. Zero is allowed. Delay panics if d is negative.
func (a PacketAction) Delay(d time.Duration) PacketAction {
	if d < 0 {
		panic("wiretest: negative packet Delay")
	}
	a.hasDelay = true
	a.delay = d
	return a
}

// Truncate caps the datagram payload length to maxBytes after any
// [PacketAction.Replace]. Zero is allowed. Truncate increments
// [PacketStats.Truncated] only when maxBytes is smaller than the payload
// length. Truncate panics if maxBytes is negative.
func (a PacketAction) Truncate(maxBytes int) PacketAction {
	if maxBytes < 0 {
		panic("wiretest: negative packet Truncate length")
	}
	a.hasTrunc = true
	a.truncTo = maxBytes
	return a
}

// Corrupt XORs the byte at byteIndex with xorMask after any
// [PacketAction.Replace] and [PacketAction.Truncate]. Only the last Corrupt
// call takes effect. Corrupt increments [PacketStats.Corrupted] only when
// byteIndex is in range and xorMask is non-zero (unless [PacketAction.Replace]
// already marked the datagram corrupted). Corrupt panics if byteIndex is
// negative.
func (a PacketAction) Corrupt(byteIndex int, xorMask byte) PacketAction {
	if byteIndex < 0 {
		panic("wiretest: negative packet Corrupt index")
	}
	a.hasCorrupt = true
	a.corruptIdx = byteIndex
	a.corruptXOR = xorMask
	return a
}

// Replace substitutes a defensive copy of data as the datagram payload before
// [PacketAction.Truncate] and [PacketAction.Corrupt]. A nil or empty slice
// produces an empty payload. Compared against the original payload, an
// identical replacement records neither fault stat, a strict prefix records
// [PacketStats.Truncated], and any other difference records
// [PacketStats.Corrupted].
func (a PacketAction) Replace(data []byte) PacketAction {
	a.hasReplace = true
	if len(data) == 0 {
		a.replace = []byte{}
	} else {
		a.replace = append([]byte(nil), data...)
	}
	return a
}

// Duplicate delivers a second copy of the post-action payload extraDelay after
// the original datagram's scheduled delivery time, clamped at math.MaxInt64
// against overflow, and increments [PacketStats.Duplicated]. Zero is allowed.
// If the datagram is held, both copies are held. Duplicate panics if extraDelay
// is negative.
func (a PacketAction) Duplicate(extraDelay time.Duration) PacketAction {
	if extraDelay < 0 {
		panic("wiretest: negative packet Duplicate delay")
	}
	a.hasDup = true
	a.dupDelay = extraDelay
	return a
}

func (a PacketAction) isExplicit() bool {
	return a.drop || a.hold || a.hasDelay || a.hasTrunc || a.hasCorrupt || a.hasReplace || a.hasDup
}

// StreamConfig configures ranges and probabilities used by [StreamListener] to
// draw deterministic per-connection [StreamFault] values.
type StreamConfig struct {
	// MinDelay and MaxDelay bound the uniform random draw of
	// [StreamFault.Delay], both inclusive. When MaxDelay is zero, the delay is
	// exactly MinDelay.
	MinDelay time.Duration
	MaxDelay time.Duration

	// MaxJitter is the inclusive upper bound of the uniform random draw of
	// [StreamFault.Jitter]. Zero disables jitter.
	MaxJitter time.Duration

	// TailRate is copied to [StreamFault.TailRate] for each accepted
	// connection. Zero disables tail latency.
	TailRate float64

	// TailDelay is copied to [StreamFault.TailDelay] for each accepted
	// connection, clamped if needed so Delay + Jitter + TailDelay does not
	// overflow [time.Duration]. Zero disables tail latency.
	TailDelay time.Duration

	// Bandwidth caps stream throughput in bytes per second when positive. Zero
	// disables bandwidth pacing, and negative values panic.
	Bandwidth int64

	// MinSegment and MaxSegment bound the uniform random draw of
	// [StreamFault.MaxSegment], both inclusive. When MaxSegment is zero, the
	// segment limit is exactly MinSegment. When both are zero, there is no limit.
	// When only MinSegment is zero, the draw starts at one byte.
	MinSegment int
	MaxSegment int

	// DisconnectRate is the probability in [0, 1] that a connection gets a
	// [StreamFault.DisconnectAfterBytes] cutoff. DisconnectRate alone, with both
	// byte bounds zero, disconnects after one byte.
	DisconnectRate float64

	// MinDisconnectByte and MaxDisconnectByte bound the uniform random draw of
	// the cutoff, both inclusive. A zero MinDisconnectByte means one byte. When
	// MaxDisconnectByte is zero, the cutoff is exactly MinDisconnectByte.
	MinDisconnectByte int64
	MaxDisconnectByte int64

	// ResetRate is the probability in [0, 1] that a connection with a cutoff
	// ends with a reset instead of a close. It has no effect on other
	// connections.
	ResetRate float64

	// ReadBufferSize is the initial read buffer size in bytes. Zero selects
	// [DefaultPipeBufferSize], and a negative size removes the limit. This
	// differs from [PipeListener.SetReadBufferSize], where zero blocks writes.
	ReadBufferSize int

	// HandshakeDelay delays each [Net] TCP dial (via [Net.Dial],
	// [Net.DialContext], [Net.DialFromContext], [Net.Dialer], or a [Net]-bound
	// [StreamListener.DialContext]) by a fixed duration on a bubble-local timer
	// before the dial appears to [StreamListener.Accept]. Zero disables the
	// delay, and negative values panic in [Net.SetStreamConfig],
	// [Net.SetLinkStreamConfig], [StreamListener.SetConfig], and
	// [NewStreamListener].
	//
	// During the delay, the dial keeps its client port reserved and remains
	// subject to ctx, multi-target partial deadlines, [Net.Close],
	// [StreamListener.Close], [Net.RefuseDials], [Net.SetPartition],
	// [Net.Isolate], and [Net.Hold] (including [StreamStats.Partitioned] and
	// [StreamStats.Held] timeout accounting). A blocker active at dial start
	// clears before the timer starts. A blocker applied mid-handshake keeps the
	// dial from completing until cleared without pausing or extending the
	// remaining timer duration.
	//
	// The delay is snapshotted alongside the rest of [StreamConfig] (from
	// [Net.SetLinkStreamConfig] or [StreamListener.Config]), so mid-handshake
	// config changes do not affect an in-progress handshake. Standalone
	// [NewStreamListener] listeners ignore HandshakeDelay, and it does not
	// increment [StreamStats.DelayedConns] (which counts [StreamFault] delays
	// drawn at Accept).
	HandshakeDelay time.Duration
}

func validateStreamConfig(cfg StreamConfig) {
	if cfg.MinDelay < 0 || cfg.MaxDelay < 0 {
		panic("wiretest: negative stream Delay")
	}
	if cfg.HandshakeDelay < 0 {
		panic("wiretest: negative stream HandshakeDelay")
	}
	if cfg.MaxDelay > 0 && cfg.MaxDelay < cfg.MinDelay {
		panic("wiretest: stream MaxDelay < MinDelay")
	}
	if cfg.MaxJitter < 0 {
		panic("wiretest: negative stream MaxJitter")
	}
	if cfg.TailDelay < 0 {
		panic("wiretest: negative stream TailDelay")
	}
	checkFaultRate("TailRate", cfg.TailRate)
	if cfg.Bandwidth < 0 {
		panic("wiretest: negative stream Bandwidth")
	}
	if cfg.MinSegment < 0 || cfg.MaxSegment < 0 {
		panic("wiretest: negative stream Segment")
	}
	if cfg.MaxSegment > 0 && cfg.MinSegment > cfg.MaxSegment {
		panic("wiretest: stream MinSegment > MaxSegment")
	}
	checkFaultRate("DisconnectRate", cfg.DisconnectRate)
	checkFaultRate("ResetRate", cfg.ResetRate)
	if cfg.MinDisconnectByte < 0 || cfg.MaxDisconnectByte < 0 {
		panic("wiretest: negative stream DisconnectByte")
	}
	if cfg.MaxDisconnectByte > 0 && cfg.MinDisconnectByte > cfg.MaxDisconnectByte {
		panic("wiretest: stream MinDisconnectByte > MaxDisconnectByte")
	}
}

// StreamStats records TCP connection and fault counters on a [Net] or
// [StreamListener]. Partitioned counts TCP dials that timed out while blocked
// by [Net.SetPartition] or [Net.Isolate]; Held counts TCP dials that timed out
// while stalled solely by [Net.Hold]. A dial to a host name counts once for each
// resolved address that timed out.
//
// SegmentedConns, DelayedConns, Disconnects, and Resets count the faults that
// [StreamListener.Accept] drew, at the time of Accept. When a
// [Net.SetOnAccept] or [StreamListener.SetOnAccept] hook modifies a
// connection's [StreamFault], these counters reflect [StreamConn.Fault] when
// the hook returns. Disconnects and Resets therefore include a connection that
// never transfers enough bytes to reach its cutoff.
type StreamStats struct {
	Accepted       uint64
	Dialed         uint64
	Partitioned    uint64
	Held           uint64
	SegmentedConns uint64
	DelayedConns   uint64
	Disconnects    uint64
	Resets         uint64
}

type linkKey struct {
	from netip.AddrPort
	to   netip.AddrPort
}

// routedPacket carries the same routing and fault decisions whether a
// datagram enters the delivery heap directly or waits for Release first.
type routedPacket struct {
	link     linkKey
	linkSeq  uint64
	isDup    bool
	from     *net.UDPAddr
	data     []byte
	queueCap int
}

type inFlightPacket struct {
	routedPacket
	deliverAt time.Time
	seq       uint64
}

type heldPacket struct {
	routedPacket
	delay time.Duration
}

type packetHeap []inFlightPacket

func (h packetHeap) Len() int { return len(h) }

func (h packetHeap) Less(i, j int) bool {
	if !h[i].deliverAt.Equal(h[j].deliverAt) {
		return h[i].deliverAt.Before(h[j].deliverAt)
	}
	return h[i].seq < h[j].seq
}

func (h packetHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *packetHeap) Push(x any) {
	*h = append(*h, x.(inFlightPacket))
}

func (h *packetHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = inFlightPacket{}
	*h = old[:n-1]
	return item
}

type activeStream struct {
	ln          *StreamListener
	dialedAP    netip.AddrPort
	cliAP       netip.AddrPort
	srvAP       netip.AddrPort
	cliToSrv    *pipeHalf
	srvToCli    *pipeHalf
	srvConn     *StreamConn
	cliConn     *StreamConn
	dialC2SCfg  StreamConfig
	dialS2CCfg  StreamConfig
	dialC2SOver bool
	dialS2COver bool
	accepted    bool
}

type pendingTCPDial struct {
	cliAP         netip.AddrPort
	srvAP         netip.AddrPort
	ctxDone       <-chan struct{}
	blockedDone   <-chan struct{} // Ends the dial while blocked is set; also bounds open HandshakeDelay waits without recording blocked-timeout stats.
	ln            *StreamListener
	handshaking   bool
	blocked       bool
	blockedByPart bool
	blockWake     chan struct{} // Closed when blocked becomes true.
	closeErr      error

	// Set when the dial joins a listener's accept queue.
	srvConn  *StreamConn
	accepted chan struct{}
	claimed  bool
}

// ended reports whether the dial already failed. An ended dial keeps its state,
// which decides whether its timeout counts as blocked. Under Net.mu only the
// Done channels are safe to use, because a Context can call back into Net.
func (d *pendingTCPDial) ended() bool {
	return d.closeErr != nil || chanClosed(d.ctxDone) || d.blocked && chanClosed(d.blockedDone)
}

type tcpDialQueue []*pendingTCPDial

func (q *tcpDialQueue) removeLocked(d *pendingTCPDial) {
	if i := slices.Index(*q, d); i >= 0 {
		*q = slices.Delete(*q, i, i+1)
	}
}

// Record the winner before waking dialers. A context that already ended
// keeps its error and timeout attribution. Later cancellation cannot
// override a listener or network close.
func (q *tcpDialQueue) closeLocked(err error) {
	for _, d := range *q {
		if !d.ended() {
			d.closeErr = err
		}
	}
	*q = nil
}

// refuseLocked refuses every dial whose path is open and returns the dials on a
// blocked path, which cannot see the refusal yet.
func (q tcpDialQueue) refuseLocked() tcpDialQueue {
	var blocked tcpDialQueue
	for _, d := range q {
		if d.ended() {
			continue
		}
		if d.blocked {
			blocked = append(blocked, d)
		} else {
			d.closeErr = syscall.ECONNREFUSED
		}
	}
	return blocked
}

func chanClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// ConnInfo describes a server connection passed to a [Net.SetOnAccept] or
// [StreamListener.SetOnAccept] hook before [StreamListener.Accept] returns.
type ConnInfo struct {
	// Seq is the 1-based sequence number of connections accepted by the
	// listener across all clients. A panicking hook still consumes a sequence
	// number even though stats and Faults skip that connection.
	Seq uint64

	// ClientSeq is the 1-based sequence number of connections accepted by the
	// listener from the client's dialed address (with port 0 for ephemeral
	// ports, matching [StreamListener.Accept]'s fault-seeding key). A panicking
	// hook still consumes a ClientSeq and advances the fault-draw index.
	ClientSeq uint64

	// ClientAddr is a copy of the remote client address.
	ClientAddr net.Addr

	// ServerAddr is a copy of the local listener address.
	ServerAddr net.Addr

	// Conn is the accepted server connection. Hooks inspect the drawn fault via
	// [StreamConn.Fault], replace or clear it via [StreamConn.SetFault], apply
	// live controls with [StreamConn.Fail], [StreamConn.Stall], or
	// [StreamConn.DropNext], or retain Conn for later fault injection.
	Conn *StreamConn
}

// Net is a deterministic in-memory virtual IPv4 and IPv6 switch for TCP and UDP
// endpoints, backed by bubble-local channels and timers for [testing/synctest].
// When used inside a [testing/synctest] bubble, create Net inside that bubble
// and call [Net.Close] before the bubble exits.
//
// For a given seed, each client draws the same UDP link faults and TCP
// [StreamFault] values even when clients dial concurrently, provided that they
// use distinct host IPs or fixed local ports. Concurrent dials with local port 0
// from one host IP, which include all [Net.Dial] and [Net.DialContext] calls,
// draw their faults in goroutine order. For TCP, the guarantee also needs a
// single goroutine that calls [StreamListener.Accept] on each listener. The
// order in which traffic from different clients arrives is not part of it.
type Net struct {
	mu           lock.Mutex
	seed         uint64
	pktCfg       PacketConfig
	streamCfg    StreamConfig
	onAccept     func(ConnInfo)
	resolver     *net.Resolver
	closeCtx     context.Context
	closeCancel  context.CancelFunc
	closed       bool
	closedCh     chan struct{}
	schedWake    chan struct{}
	partWake     chan struct{}
	schedStarted bool
	wg           sync.WaitGroup

	tcpPortOffsets map[netip.Addr]int
	udpPortOffsets map[netip.Addr]int

	tcpListeners   map[netip.AddrPort]*StreamListener
	tcpClientPorts map[netip.AddrPort]bool
	blockedDials   tcpDialQueue
	refusedDials   tcpDialQueue // Blocked dials from the queue of a closed listener.
	udpEndpoints   map[netip.AddrPort]*PacketEndpoint

	streams map[*StreamConn]*activeStream

	partitions     map[linkKey]bool
	isolated       map[netip.AddrPort]bool
	holds          map[linkKey]bool
	refused        map[netip.AddrPort]bool
	held           []heldPacket
	linkPktCfgs    map[linkKey]PacketConfig
	linkStreamCfgs map[linkKey]StreamConfig

	linkRNGs   map[linkKey]*rand.Rand
	linkSeq    map[linkKey]uint64
	pktSeq     map[linkKey]uint64
	maxDeliv   map[linkKey]uint64
	enqueueSeq uint64
	inflight   packetHeap
	onPacket   func(PacketInfo) PacketAction

	pktStats    PacketStats
	streamStats StreamStats
}

// NewNet returns an open [Net] seeded with seed and zero-fault default packet
// and stream configurations.
func NewNet(seed uint64) *Net {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &Net{
		seed:           seed,
		closeCtx:       closeCtx,
		closeCancel:    closeCancel,
		closedCh:       make(chan struct{}),
		schedWake:      make(chan struct{}),
		partWake:       make(chan struct{}),
		tcpPortOffsets: make(map[netip.Addr]int),
		udpPortOffsets: make(map[netip.Addr]int),
		tcpListeners:   make(map[netip.AddrPort]*StreamListener),
		tcpClientPorts: make(map[netip.AddrPort]bool),
		udpEndpoints:   make(map[netip.AddrPort]*PacketEndpoint),
		streams:        make(map[*StreamConn]*activeStream),
		partitions:     make(map[linkKey]bool),
		isolated:       make(map[netip.AddrPort]bool),
		holds:          make(map[linkKey]bool),
		refused:        make(map[netip.AddrPort]bool),
		linkPktCfgs:    make(map[linkKey]PacketConfig),
		linkStreamCfgs: make(map[linkKey]StreamConfig),
		linkRNGs:       make(map[linkKey]*rand.Rand),
		linkSeq:        make(map[linkKey]uint64),
		pktSeq:         make(map[linkKey]uint64),
		maxDeliv:       make(map[linkKey]uint64),
	}
}

// SetPacketConfig updates the UDP packet fault configuration applied to future
// packet sends. The global QueueCap applies at delivery time, including to
// packets already in flight, unless a link supplied an explicit capacity.
// It panics if cfg is invalid.
func (n *Net) SetPacketConfig(cfg PacketConfig) {
	validatePacketConfig(cfg)
	n.mu.Lock()
	n.pktCfg = cfg
	n.mu.Unlock()
}

// PacketConfig returns the active [PacketConfig].
func (n *Net) PacketConfig() PacketConfig {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pktCfg
}

// SetOnPacket installs or clears a per-packet fault hook invoked for each
// non-partitioned outbound UDP datagram sent on n. Passing nil clears the hook.
// SetOnPacket is a no-op on a closed [Net], and [Net.Close] clears the hook.
//
// The hook runs without holding n's mutex, so it may safely call other [Net]
// methods without deadlocking. Concurrent writes may invoke the hook
// concurrently. Inside a [testing/synctest] bubble, hooks must not block
// indefinitely unless another goroutine unblocks them.
//
// Mutating [PacketInfo.Data] inside the hook does not affect the caller's send
// buffer or the delivered payload. After the hook returns, endpoint or [Net]
// closure, write-deadline expiration, and partition rules are re-checked and
// take precedence: closure and deadline errors do not increment
// [PacketStats.Sent], and a partition increments [PacketStats.Partitioned].
func (n *Net) SetOnPacket(fn func(PacketInfo) PacketAction) {
	n.mu.Lock()
	if !n.closed {
		n.onPacket = fn
	}
	n.mu.Unlock()
}

// SetStreamConfig updates the default [StreamConfig] for future listeners,
// propagates cfg to all currently bound [StreamListener] endpoints on n, and
// updates continuous physical link parameters (delay, jitter, tail latency,
// bandwidth, and read buffer size) on active TCP streams without resetting
// one-shot per-connection segmentation or disconnect counters. It panics if cfg
// is invalid.
func (n *Net) SetStreamConfig(cfg StreamConfig) {
	validateStreamConfig(cfg)
	n.mu.Lock()
	n.streamCfg = cfg
	for _, ln := range valuesByAddr(n.tcpListeners) {
		ln.setConfigValidated(cfg)
	}
	for _, st := range n.sortedStreamsLocked() {
		if st.ln != nil && st.ln.isClosed() {
			st.ln.setConfigValidated(cfg)
		}
	}
	n.syncActiveStreamsLocked()
	n.mu.Unlock()
}

// StreamConfig returns the active default [StreamConfig].
func (n *Net) StreamConfig() StreamConfig {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.streamCfg
}

// SetOnAccept installs a default hook invoked by [StreamListener.Accept] for
// each accepted connection on listeners bound to n that do not set their own
// hook via [StreamListener.SetOnAccept]. The hook runs outside n's lock with
// the accepted [*StreamConn] initialized to the drawn [StreamFault]. Passing
// nil clears the hook. SetOnAccept is a no-op once n is closed. The hook must
// not wait for the matching [Net.DialContext] call to return, because that dial
// waits for the hook to finish.
func (n *Net) SetOnAccept(fn func(ConnInfo)) {
	n.mu.Lock()
	if !n.closed {
		n.onAccept = fn
	}
	n.mu.Unlock()
}

// SetLinkPacketConfig configures the UDP [PacketConfig] applied to future
// datagrams on the directed link (from, to), overriding [Net.SetPacketConfig] without
// changing the reverse direction. Pass a [*net.UDPAddr], [*net.TCPAddr], or
// host:port [net.Addr] to match one ip:port, or port 0 or [*net.IPAddr] to
// match all ports on that virtual IP. More specific selectors take precedence
// (ip:port to ip:port, then ip:port to ip:0, then ip:0 to ip:port, then ip:0 to
// ip:0). When cfg.QueueCap is zero, delivery falls back to the switch's global
// [PacketConfig.QueueCap]. SetLinkPacketConfig panics if from, to, or cfg is
// invalid.
func (n *Net) SetLinkPacketConfig(from, to net.Addr, cfg PacketConfig) {
	validatePacketConfig(cfg)
	lk := mustLinkKey("SetLinkPacketConfig", from, to)
	n.mu.Lock()
	if !n.closed {
		n.linkPktCfgs[lk] = cfg
	}
	n.mu.Unlock()
}

// ClearLinkPacketConfig removes a directional UDP [PacketConfig] override
// previously set for (from, to) by [Net.SetLinkPacketConfig]. It panics if from
// or to is nil or invalid.
func (n *Net) ClearLinkPacketConfig(from, to net.Addr) {
	lk := mustLinkKey("ClearLinkPacketConfig", from, to)
	n.mu.Lock()
	delete(n.linkPktCfgs, lk)
	n.mu.Unlock()
}

// SetLinkStreamConfig configures the directed TCP [StreamConfig] for traffic
// flowing from sender to receiver (from -> to), overriding
// [StreamListener.Config] and [Net.SetStreamConfig] without changing the
// reverse direction. Continuous physical parameters (MinDelay, MaxDelay,
// MaxJitter, TailRate, TailDelay, Bandwidth, and ReadBufferSize) take effect
// immediately on existing connections without resetting per-connection
// segmentation or disconnect counters; one-shot faults (MinSegment, MaxSegment,
// DisconnectRate, MinDisconnectByte, MaxDisconnectByte, ResetRate) apply to
// future accepted connections, and HandshakeDelay applies to future dials from
// from to to.
// Pass a [*net.TCPAddr], [*net.UDPAddr], or host:port [net.Addr] to match one
// ip:port, or port 0 or [*net.IPAddr] to match all ports on that virtual IP.
// More specific selectors take precedence (ip:port to ip:port, then ip:port to
// ip:0, then ip:0 to ip:port, then ip:0 to ip:0). SetLinkStreamConfig panics if
// from, to, or cfg is invalid.
func (n *Net) SetLinkStreamConfig(from, to net.Addr, cfg StreamConfig) {
	validateStreamConfig(cfg)
	lk := mustLinkKey("SetLinkStreamConfig", from, to)
	n.mu.Lock()
	if !n.closed {
		n.linkStreamCfgs[lk] = cfg
		n.syncActiveStreamsLocked()
	}
	n.mu.Unlock()
}

// ClearLinkStreamConfig removes a directed TCP [StreamConfig] override
// previously set for (from, to) by [Net.SetLinkStreamConfig]. Continuous
// physical parameters on existing connections immediately revert to the
// listener or switch defaults without resetting one-shot per-connection faults.
// It panics if from or to is nil or invalid.
func (n *Net) ClearLinkStreamConfig(from, to net.Addr) {
	lk := mustLinkKey("ClearLinkStreamConfig", from, to)
	n.mu.Lock()
	delete(n.linkStreamCfgs, lk)
	n.syncActiveStreamsLocked()
	n.mu.Unlock()
}

func lookupLinkValue[T any](m map[linkKey]T, from, to netip.AddrPort) (T, bool) {
	var zero T
	if len(m) == 0 {
		return zero, false
	}
	if v, ok := m[linkKey{from: from, to: to}]; ok {
		return v, true
	}
	fromHost := netip.AddrPortFrom(from.Addr(), 0)
	toHost := netip.AddrPortFrom(to.Addr(), 0)
	if v, ok := m[linkKey{from: from, to: toHost}]; ok {
		return v, true
	}
	if v, ok := m[linkKey{from: fromHost, to: to}]; ok {
		return v, true
	}
	if v, ok := m[linkKey{from: fromHost, to: toHost}]; ok {
		return v, true
	}
	return zero, false
}

func (n *Net) packetConfigLocked(from, to netip.AddrPort) PacketConfig {
	if cfg, ok := lookupLinkValue(n.linkPktCfgs, from, to); ok {
		return cfg
	}
	// Only an explicit link capacity travels with a packet. A zero capacity
	// tells deliverLocked to read the current switch-wide limit.
	cfg := n.pktCfg
	cfg.QueueCap = 0
	return cfg
}

// SetResolver configures an optional [*net.Resolver] used by [Net.Dial],
// [Net.DialContext], and [Net.DialFromContext] to resolve non-literal host
// names (other than "localhost") before dialing across n. Pass nil to disable
// name resolution. Lookups run without holding n's mutex so a DNS server hosted
// on n can serve queries over n's virtual UDP and TCP links.
func (n *Net) SetResolver(r *net.Resolver) {
	n.mu.Lock()
	n.resolver = r
	n.mu.Unlock()
}

// Resolver returns the [*net.Resolver] configured by [Net.SetResolver], or nil
// if none is set.
func (n *Net) Resolver() *net.Resolver {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.resolver
}

// Listen binds a TCP [StreamListener] at address on n. Supported network values
// are "tcp", "tcp4", and "tcp6". Passing port 0 or an empty port allocates the
// next free TCP port of that host IP, counting up from 40000. An empty host or
// "localhost" normalizes to 127.0.0.1, or ::1 for "tcp6"; unspecified IP
// literals preserve their address family (0.0.0.0 to 127.0.0.1, :: to ::1). If
// address is already in use by an open TCP listener or active TCP client,
// Listen returns a [*net.OpError] that wraps [syscall.EADDRINUSE].
func (n *Net) Listen(network, address string) (*StreamListener, error) {
	fam, ok := parseNetFamily(network, "tcp")
	if !ok {
		return nil, &net.OpError{Op: "listen", Net: network, Err: net.UnknownNetworkError(network)}
	}
	ip, port, err := parseVirtualHostPort(address, fam, true, false)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: "tcp", Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "listen", Net: "tcp", Err: net.ErrClosed}
	}
	if port == 0 {
		p, ok := n.allocTCPPortLocked(ip)
		if !ok {
			return nil, &net.OpError{Op: "listen", Net: "tcp", Err: syscall.EADDRINUSE}
		}
		port = p
	}
	ap := netip.AddrPortFrom(ip, uint16(port))
	tcpAddr := tcpAddrFromAddrPort(ap)
	if n.tcpPortInUseLocked(ap) {
		return nil, &net.OpError{Op: "listen", Net: "tcp", Addr: cloneTCPAddr(tcpAddr), Err: syscall.EADDRINUSE}
	}

	subSeed := hashAddrPort(n.seed^0x5443505f4c495354, ap)
	ln := newStreamListener(subSeed, n.streamCfg, n, ap, tcpAddr)
	n.tcpListeners[ap] = ln
	for _, bd := range n.blockedDials {
		if !bd.handshaking && bd.srvAP == ap && (bd.ln == nil || bd.ln.isClosed()) && !bd.ended() {
			bd.ln = ln
		}
	}
	return ln, nil
}

// MustListen calls [Net.Listen] and panics if binding fails.
func (n *Net) MustListen(network, address string) *StreamListener {
	ln, err := n.Listen(network, address)
	if err != nil {
		panic("wiretest: " + err.Error())
	}
	return ln
}

// ListenPacket binds an unconnected UDP [PacketEndpoint] at address on n.
// Supported network values are "udp", "udp4", and "udp6". Passing port 0 or an
// empty port allocates the next free UDP port of that host IP, counting up from
// 40000. An empty host or "localhost" normalizes to 127.0.0.1, or ::1 for
// "udp6"; unspecified IP literals preserve their address family (0.0.0.0 to
// 127.0.0.1, :: to ::1). If address is already in use by an open UDP endpoint,
// ListenPacket returns a [*net.OpError] that wraps [syscall.EADDRINUSE].
func (n *Net) ListenPacket(network, address string) (*PacketEndpoint, error) {
	fam, ok := parseNetFamily(network, "udp")
	if !ok {
		return nil, &net.OpError{Op: "listen", Net: network, Err: net.UnknownNetworkError(network)}
	}
	ip, port, err := parseVirtualHostPort(address, fam, true, false)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: "udp", Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "listen", Net: "udp", Err: net.ErrClosed}
	}
	return n.bindUDPLocked("listen", ip, port, netip.AddrPort{}, false)
}

// MustListenPacket calls [Net.ListenPacket] and panics if binding fails.
func (n *Net) MustListenPacket(network, address string) *PacketEndpoint {
	ep, err := n.ListenPacket(network, address)
	if err != nil {
		panic("wiretest: " + err.Error())
	}
	return ep
}

// Dial connects to address on network with [context.Background]. See
// [Net.DialFromContext] for how long a TCP dial waits.
func (n *Net) Dial(network, address string) (net.Conn, error) {
	return n.DialFromContext(context.Background(), network, "", address)
}

// DialContext connects to address on network with ctx and a loopback local
// address that matches the remote address family. See [Net.DialFromContext] for
// how long a TCP dial waits.
func (n *Net) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return n.DialFromContext(ctx, network, "", address)
}

// DialFromContext connects from localAddr to remoteAddr on network. Supported
// network values are "tcp", "tcp4", "tcp6", "udp", "udp4", and "udp6". When
// localAddr is empty or uses an empty or "localhost" host, the local loopback
// address matches the remote address family; an explicit IPv4 or IPv6 localAddr
// restricts name resolution and dialing to that family. When [Net.SetResolver]
// is configured and remoteAddr contains a non-literal host name other than
// "localhost", DialFromContext resolves the host name first and tries the
// resolved addresses in order. Like [net.Dialer], a TCP dial gives a partitioned
// or held address only a share of the time left before the ctx deadline, then
// tries the next one. Without a ctx deadline it waits on such an address until
// the path opens. An empty or zero local port allocates the next free port of
// the local host IP. Give concurrent clients distinct host IPs or fixed ports to
// keep their seeded faults reproducible.
//
// A TCP dial has no listen backlog: it waits for [StreamListener.Accept] to
// take the connection, and fails if ctx ends or the listener closes first. While
// [Net.SetPartition], [Net.Isolate], or [Net.Hold] blocks either direction of
// the path, Accept does not see the dial, and the dial does not see a closed
// listener.
func (n *Net) DialFromContext(ctx context.Context, network, localAddr, remoteAddr string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	if fam, ok := parseNetFamily(network, "tcp"); ok {
		targets, resolved, err := n.resolveDialTargets(ctx, "tcp", fam, localAddr, remoteAddr)
		if err != nil {
			return nil, err
		}
		if !resolved {
			return n.dialTCP(ctx, ctx, fam, localAddr, remoteAddr)
		}
		var firstErr error
		for i, target := range targets {
			blockedCtx, cancel := withPartialDeadline(ctx, len(targets)-i)
			conn, dialErr := n.dialTCP(ctx, blockedCtx, fam, localAddr, target)
			cancel()
			if dialErr == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = dialErr
			}
			if ctx.Err() != nil || errors.Is(dialErr, net.ErrClosed) {
				return nil, dialErr
			}
		}
		return nil, firstErr
	}
	if fam, ok := parseNetFamily(network, "udp"); ok {
		targets, resolved, err := n.resolveDialTargets(ctx, "udp", fam, localAddr, remoteAddr)
		if err != nil {
			return nil, err
		}
		if !resolved {
			return n.dialUDP(ctx, fam, localAddr, remoteAddr)
		}
		var firstErr error
		for _, target := range targets {
			conn, dialErr := n.dialUDP(ctx, fam, localAddr, target)
			if dialErr == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = dialErr
			}
			if ctx.Err() != nil || errors.Is(dialErr, net.ErrClosed) {
				return nil, dialErr
			}
		}
		return nil, firstErr
	}
	return nil, &net.OpError{Op: "dial", Net: network, Err: net.UnknownNetworkError(network)}
}

// withPartialDeadline gives one of the remaining addresses its share of the time
// left on ctx, with the same split as [net.Dialer].
func withPartialDeadline(ctx context.Context, remaining int) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok || remaining <= 1 {
		return ctx, func() {}
	}
	const saneMinimum = 2 * time.Second
	left := time.Until(deadline)
	share := max(left/time.Duration(remaining), saneMinimum)
	if share >= left {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, share)
}

func (n *Net) resolveDialTargets(ctx context.Context, proto string, fam addrFamily, localAddr, remoteAddr string) ([]string, bool, error) {
	if _, _, err := parseVirtualHostPort(remoteAddr, fam, false, false); err == nil {
		return nil, false, nil
	}
	host, portStr, err := net.SplitHostPort(remoteAddr)
	if err != nil || host == "" || strings.EqualFold(host, "localhost") {
		return nil, false, nil
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return nil, false, nil
	}
	if _, ipErr := netip.ParseAddr(host); ipErr == nil {
		return nil, false, nil
	}

	n.mu.Lock()
	closed := n.closed
	res := n.resolver
	n.mu.Unlock()
	if closed {
		return nil, false, &net.OpError{Op: "dial", Net: proto, Err: net.ErrClosed}
	}
	if res == nil {
		return nil, false, nil
	}

	effFam := fam
	if localAddr != "" {
		_, _, locFam, locErr := parseLocalDialAddr(localAddr, fam, false)
		if locErr != nil {
			return nil, false, &net.OpError{Op: "dial", Net: proto, Err: locErr}
		}
		effFam = locFam
	}
	lookupNet := "ip"
	switch effFam {
	case fam4:
		lookupNet = "ip4"
	case fam6:
		lookupNet = "ip6"
	}

	lookupCtx, cancelLookup := context.WithCancel(ctx)
	defer cancelLookup()
	done := make(chan struct{})
	stop := context.AfterFunc(n.closeCtx, func() {
		defer close(done)
		cancelLookup()
	})
	defer func() {
		if !stop() {
			<-done
		}
	}()

	ips, err := res.LookupNetIP(lookupCtx, lookupNet, host)
	if err != nil {
		if ctx.Err() == nil && n.closeCtx.Err() != nil {
			return nil, false, &net.OpError{Op: "dial", Net: proto, Err: net.ErrClosed}
		}
		return nil, false, &net.OpError{Op: "dial", Net: proto, Err: err}
	}
	if n.closeCtx.Err() != nil {
		return nil, false, &net.OpError{Op: "dial", Net: proto, Err: net.ErrClosed}
	}
	portText := strconv.Itoa(port)
	targets := make([]string, 0, len(ips))
	for _, ip := range ips {
		ip = ip.WithZone("").Unmap()
		if !ip.IsValid() {
			continue
		}
		if lookupNet == "ip4" && !ip.Is4() {
			continue
		}
		if lookupNet == "ip6" && !ip.Is6() {
			continue
		}
		targets = append(targets, net.JoinHostPort(ip.String(), portText))
	}
	if len(targets) == 0 {
		return nil, false, &net.OpError{
			Op:  "dial",
			Net: proto,
			Err: &net.DNSError{Err: "no suitable address found", Name: host, IsNotFound: true},
		}
	}
	return targets, true, nil
}

func resolveDialEndpoints(proto string, fam addrFamily, localAddr, remoteAddr string, addrFn func(netip.AddrPort) net.Addr) (netip.Addr, int, netip.AddrPort, error) {
	preferV6 := false
	if localAddr != "" {
		if _, _, locFam, locErr := parseLocalDialAddr(localAddr, fam, false); locErr == nil && locFam == fam6 {
			preferV6 = true
		}
	}
	remIP, remPort, err := parseVirtualHostPort(remoteAddr, fam, false, preferV6)
	if err != nil {
		return netip.Addr{}, 0, netip.AddrPort{}, &net.OpError{Op: "dial", Net: proto, Err: err}
	}
	remoteAP := netip.AddrPortFrom(remIP, uint16(remPort))
	if localAddr == "" {
		return defaultLoopbackFor(remIP), 0, remoteAP, nil
	}
	locIP, locPort, _, err := parseLocalDialAddr(localAddr, fam, remIP.Is6())
	if err != nil {
		return netip.Addr{}, 0, netip.AddrPort{}, &net.OpError{Op: "dial", Net: proto, Addr: addrFn(remoteAP), Err: err}
	}
	if locIP.Is6() != remIP.Is6() {
		return netip.Addr{}, 0, netip.AddrPort{}, &net.OpError{
			Op:   "dial",
			Net:  proto,
			Addr: addrFn(remoteAP),
			Err:  net.InvalidAddrError("mismatched local and remote address families"),
		}
	}
	return locIP, locPort, remoteAP, nil
}

func (n *Net) dialUDP(ctx context.Context, fam addrFamily, localAddr, remoteAddr string) (net.Conn, error) {
	locIP, locPort, remoteAP, err := resolveDialEndpoints("udp", fam, localAddr, remoteAddr, func(ap netip.AddrPort) net.Addr {
		return udpAddrFromAddrPort(ap)
	})
	if err != nil {
		return nil, err
	}
	remoteUDP := udpAddrFromAddrPort(remoteAP)

	if err := ctx.Err(); err != nil {
		return nil, &net.OpError{Op: "dial", Net: "udp", Addr: cloneUDPAddr(remoteUDP), Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "dial", Net: "udp", Addr: cloneUDPAddr(remoteUDP), Err: net.ErrClosed}
	}
	ep, err := n.bindUDPLocked("dial", locIP, locPort, remoteAP, true)
	if err != nil {
		return nil, err
	}
	return ep, nil
}

// dialTCP bounds waits on a partitioned or held path by blockedCtx, which is ctx
// or a child of it. blockedCtx also bounds open HandshakeDelay waits without
// recording Partitioned or Held stats. A dial that only waits for Accept keeps
// the whole of ctx: real TCP would already have connected through the listen
// backlog.
func (n *Net) dialTCP(ctx, blockedCtx context.Context, fam addrFamily, localAddr, remoteAddr string) (net.Conn, error) {
	locIP, locPort, remoteAP, err := resolveDialEndpoints("tcp", fam, localAddr, remoteAddr, func(ap netip.AddrPort) net.Addr {
		return tcpAddrFromAddrPort(ap)
	})
	if err != nil {
		return nil, err
	}
	remoteTCP := tcpAddrFromAddrPort(remoteAP)

	ctxDone, blockedDone := ctx.Done(), blockedCtx.Done()

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: cloneTCPAddr(remoteTCP), Err: net.ErrClosed}
	}
	if chanClosed(ctxDone) {
		n.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: cloneTCPAddr(remoteTCP), Err: ctx.Err()}
	}

	dialedAP := netip.AddrPortFrom(locIP, uint16(locPort))
	if locPort == 0 {
		p, ok := n.allocTCPPortLocked(locIP)
		if !ok {
			n.mu.Unlock()
			return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: cloneTCPAddr(remoteTCP), Err: syscall.EADDRINUSE}
		}
		locPort = p
	}
	localAP := netip.AddrPortFrom(locIP, uint16(locPort))
	localTCP := tcpAddrFromAddrPort(localAP)
	if n.tcpPortInUseLocked(localAP) {
		n.mu.Unlock()
		return nil, &net.OpError{
			Op:     "dial",
			Net:    "tcp",
			Source: cloneTCPAddr(localTCP),
			Addr:   cloneTCPAddr(remoteTCP),
			Err:    syscall.EADDRINUSE,
		}
	}
	n.tcpClientPorts[localAP] = true

	pd := &pendingTCPDial{
		cliAP:       localAP,
		srvAP:       remoteAP,
		ctxDone:     ctxDone,
		blockedDone: blockedDone,
		blockWake:   make(chan struct{}),
	}
	waiting := false
	for n.isBlockedLocked(localAP, remoteAP) || n.isBlockedLocked(remoteAP, localAP) {
		if !waiting {
			pd.ln = n.openTCPListenerLocked(remoteAP)
			pd.blocked = true
			pd.blockedByPart = n.isPartitionedLocked(localAP, remoteAP) || n.isPartitionedLocked(remoteAP, localAP)
			n.blockedDials = append(n.blockedDials, pd)
			waiting = true
		}
		if pd.ended() {
			break
		}
		wake := n.partWake
		n.mu.Unlock()
		select {
		case <-wake:
		case <-n.closedCh:
		case <-ctxDone:
		case <-blockedDone:
		}
		n.mu.Lock()
	}
	if waiting {
		n.blockedDials.removeLocked(pd)
	}
	if pd.ended() {
		delete(n.tcpClientPorts, localAP)
		n.mu.Unlock()
		return nil, &net.OpError{
			Op:     "dial",
			Net:    "tcp",
			Source: cloneTCPAddr(localTCP),
			Addr:   cloneTCPAddr(remoteTCP),
			Err:    n.dialFailure(ctx, blockedCtx, pd),
		}
	}

	ln := n.tcpListeners[remoteAP]
	if ln == nil || ln.isClosed() || n.isRefusedLocked(localAP, remoteAP) {
		delete(n.tcpClientPorts, localAP)
		n.mu.Unlock()
		return nil, &net.OpError{
			Op:     "dial",
			Net:    "tcp",
			Source: cloneTCPAddr(localTCP),
			Addr:   cloneTCPAddr(remoteTCP),
			Err:    syscall.ECONNREFUSED,
		}
	}

	// Snapshot dial-time link configs for HandshakeDelay and one-shot accept
	// fault draws; continuous physical params refresh live via
	// syncActiveStreamsLocked.
	baseDialCfg := ln.Config()
	dialC2SCfg, dialC2SOver := lookupLinkValue(n.linkStreamCfgs, localAP, remoteAP)
	if !dialC2SOver {
		dialC2SCfg = baseDialCfg
	}
	dialS2CCfg, dialS2COver := lookupLinkValue(n.linkStreamCfgs, remoteAP, localAP)
	if !dialS2COver {
		dialS2CCfg = baseDialCfg
	}
	if dialC2SCfg.HandshakeDelay > 0 {
		ok, shareExpired := n.waitHandshakeDelayLocked(ln, pd, dialC2SCfg.HandshakeDelay)
		if !ok {
			delete(n.tcpClientPorts, localAP)
			n.mu.Unlock()
			var dialErr error
			if shareExpired {
				dialErr = blockedCtx.Err()
				if dialErr == nil {
					dialErr = ctx.Err()
				}
			} else {
				dialErr = n.dialFailure(ctx, blockedCtx, pd)
			}
			return nil, &net.OpError{
				Op:     "dial",
				Net:    "tcp",
				Source: cloneTCPAddr(localTCP),
				Addr:   cloneTCPAddr(remoteTCP),
				Err:    dialErr,
			}
		}
	}
	curBaseCfg := ln.Config()
	c2sCfg, c2sOver := lookupLinkValue(n.linkStreamCfgs, localAP, remoteAP)
	if !c2sOver {
		c2sCfg = curBaseCfg
	}
	s2cCfg, s2cOver := lookupLinkValue(n.linkStreamCfgs, remoteAP, localAP)
	if !s2cOver {
		s2cCfg = curBaseCfg
	}
	c2sBuf := c2sCfg.ReadBufferSize
	if c2sBuf == 0 {
		c2sBuf = DefaultPipeBufferSize
	}
	s2cBuf := s2cCfg.ReadBufferSize
	if s2cBuf == 0 {
		s2cBuf = DefaultPipeBufferSize
	}
	var srvConn, cliConn *StreamConn
	srvConn, cliConn = newAddressedPipePair(s2cBuf, c2sBuf, remoteTCP, localTCP, func() {
		n.removeStream(srvConn, localAP)
	})
	st := &activeStream{
		ln:          ln,
		dialedAP:    dialedAP,
		cliAP:       localAP,
		srvAP:       remoteAP,
		cliToSrv:    cliConn.w,
		srvToCli:    srvConn.w,
		srvConn:     srvConn,
		cliConn:     cliConn,
		dialC2SCfg:  dialC2SCfg,
		dialS2CCfg:  dialS2CCfg,
		dialC2SOver: dialC2SOver,
		dialS2COver: dialS2COver,
	}
	n.streams[srvConn] = st
	toSrv := n.isBlockedLocked(localAP, remoteAP)
	toCli := n.isBlockedLocked(remoteAP, localAP)
	st.cliToSrv.setBlocked(toSrv, toCli)
	st.srvToCli.setBlocked(toCli, toSrv)
	st.cliToSrv.initLinkRNG(hashAddrPort(n.seed^0x4332535f4c494e4b, dialedAP))
	st.srvToCli.initLinkRNG(hashAddrPort(n.seed^0x5332435f4c494e4b, dialedAP))
	st.cliToSrv.setLinkPhys(linkPhysFromConfig(c2sCfg), true)
	st.srvToCli.setLinkPhys(linkPhysFromConfig(s2cCfg), true)

	pd.ln = ln
	pd.srvConn = srvConn
	pd.accepted = make(chan struct{})
	ln.pending = append(ln.pending, pd)
	notifyChan(&ln.acceptWake)

	// The state under the lock decides, because a rule, Accept, or Close can land
	// between a wake and the next turn of the loop.
	for !pd.claimed && !pd.ended() {
		lnClosed, shareDone := ln.pipe.closed, blockedDone
		if pd.blocked {
			// The client cannot see a refusal across a blocked path.
			lnClosed = nil
		} else {
			shareDone = nil
		}
		blockWake, partWake := pd.blockWake, n.partWake
		n.mu.Unlock()
		select {
		case <-pd.accepted:
			return cliConn, nil
		case <-blockWake:
		case <-partWake:
		case <-lnClosed:
		case <-n.closedCh:
		case <-ctxDone:
		case <-shareDone:
		}
		n.mu.Lock()
	}
	if pd.claimed {
		n.mu.Unlock()
		<-pd.accepted
		return cliConn, nil
	}
	ln.pending.removeLocked(pd)
	n.refusedDials.removeLocked(pd)
	n.mu.Unlock()

	_ = srvConn.Close()
	_ = cliConn.Close()
	return nil, &net.OpError{
		Op:     "dial",
		Net:    "tcp",
		Source: cloneTCPAddr(localTCP),
		Addr:   cloneTCPAddr(remoteTCP),
		Err:    n.dialFailure(ctx, blockedCtx, pd),
	}
}

// waitHandshakeDelayLocked waits for delay on a bubble-local timer before
// queueing pd on ln. The caller holds n.mu with pd unblocked, live, and not
// refused, and waitHandshakeDelayLocked returns with n.mu held. If ok is true,
// the dial may queue immediately without releasing n.mu.
func (n *Net) waitHandshakeDelayLocked(ln *StreamListener, pd *pendingTCPDial, delay time.Duration) (ok, shareExpired bool) {
	pd.ln = ln
	pd.handshaking = true
	pd.blocked = false
	pd.blockedByPart = false
	n.blockedDials = append(n.blockedDials, pd)
	n.mu.Unlock()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	timerC := timer.C
	delayDone := false

	n.mu.Lock()
	for !pd.ended() {
		if !pd.blocked && ln.isClosed() {
			pd.closeErr = syscall.ECONNREFUSED
			break
		}
		if !pd.blocked && chanClosed(pd.blockedDone) {
			break
		}
		if delayDone && !pd.blocked {
			break
		}
		lnClosed := ln.pipe.closed
		if pd.blocked {
			lnClosed = nil
		}
		var waitTimer <-chan time.Time
		if !delayDone {
			waitTimer = timerC
		}
		blockWake, partWake := pd.blockWake, n.partWake
		n.mu.Unlock()
		select {
		case <-waitTimer:
			delayDone = true
			timerC = nil
		case <-blockWake:
		case <-partWake:
		case <-lnClosed:
		case <-n.closedCh:
		case <-pd.ctxDone:
		case <-pd.blockedDone:
		}
		n.mu.Lock()
	}
	n.blockedDials.removeLocked(pd)
	pd.handshaking = false
	if pd.ended() {
		return false, false
	}
	if !pd.blocked && chanClosed(pd.blockedDone) {
		return false, true
	}
	if !delayDone || pd.blocked || ln.isClosed() || n.isRefusedLocked(pd.cliAP, pd.srvAP) {
		if ln.isClosed() || n.isRefusedLocked(pd.cliAP, pd.srvAP) {
			pd.closeErr = syscall.ECONNREFUSED
		}
		return false, false
	}
	return true, false
}

// Once removed from its queue, pd belongs to the dialer. Read Err outside
// Net.mu because a caller-supplied context can call back into n.
func (n *Net) dialFailure(ctx, blockedCtx context.Context, pd *pendingTCPDial) error {
	if pd.closeErr != nil {
		return pd.closeErr
	}
	var err error
	if pd.blocked {
		err = blockedCtx.Err()
	}
	if err == nil {
		// The end of ctx can reach blockedCtx late.
		err = ctx.Err()
	}
	if err == context.DeadlineExceeded && pd.blocked {
		n.mu.Lock()
		n.recordTCPBlockedTimeoutLocked(pd.ln, pd.blockedByPart)
		n.mu.Unlock()
	}
	return err
}

func (n *Net) openTCPListenerLocked(ap netip.AddrPort) *StreamListener {
	if ln := n.tcpListeners[ap]; ln != nil && !ln.isClosed() {
		return ln
	}
	return nil
}

func (n *Net) tcpPortInUseLocked(ap netip.AddrPort) bool {
	if n.openTCPListenerLocked(ap) != nil {
		return true
	}
	return n.tcpClientPorts[ap]
}

func (n *Net) allocTCPPortLocked(ip netip.Addr) (int, bool) {
	return allocEphemeralPort(n.tcpPortOffsets, ip, n.tcpPortInUseLocked)
}

func (n *Net) allocUDPPortLocked(ip netip.Addr) (int, bool) {
	return allocEphemeralPort(n.udpPortOffsets, ip, func(ap netip.AddrPort) bool {
		ep, ok := n.udpEndpoints[ap]
		return ok && !ep.closed
	})
}

func allocEphemeralPort(offsets map[netip.Addr]int, ip netip.Addr, inUse func(netip.AddrPort) bool) (int, bool) {
	const count = lastEphemeralPort - firstEphemeralPort + 1
	for range count {
		p := firstEphemeralPort + offsets[ip]
		offsets[ip] = (offsets[ip] + 1) % count
		if !inUse(netip.AddrPortFrom(ip, uint16(p))) {
			return p, true
		}
	}
	return 0, false
}

func (n *Net) bindUDPLocked(op string, ip netip.Addr, port int, remoteAP netip.AddrPort, connected bool) (*PacketEndpoint, error) {
	var remoteAddr *net.UDPAddr
	if connected {
		remoteAddr = udpAddrFromAddrPort(remoteAP)
	}
	if port == 0 {
		p, ok := n.allocUDPPortLocked(ip)
		if !ok {
			return nil, &net.OpError{Op: op, Net: "udp", Addr: cloneUDPAddrIfNonNil(remoteAddr), Err: syscall.EADDRINUSE}
		}
		port = p
	}
	ap := netip.AddrPortFrom(ip, uint16(port))
	localAddr := udpAddrFromAddrPort(ap)
	if existing, ok := n.udpEndpoints[ap]; ok && !existing.closed {
		if connected {
			return nil, &net.OpError{Op: op, Net: "udp", Source: cloneUDPAddr(localAddr), Addr: cloneUDPAddr(remoteAddr), Err: syscall.EADDRINUSE}
		}
		return nil, &net.OpError{Op: op, Net: "udp", Addr: cloneUDPAddr(localAddr), Err: syscall.EADDRINUSE}
	}
	ep := &PacketEndpoint{
		net:        n,
		ap:         ap,
		localAddr:  localAddr,
		remoteAP:   remoteAP,
		remoteAddr: remoteAddr,
		connected:  connected,
		closedCh:   make(chan struct{}),
		readable:   make(chan struct{}),
		readWake:   make(chan struct{}),
	}
	n.udpEndpoints[ap] = ep
	return ep, nil
}

func (n *Net) removeStream(srvConn *StreamConn, localAP netip.AddrPort) {
	n.mu.Lock()
	delete(n.streams, srvConn)
	delete(n.tcpClientPorts, localAP)
	n.mu.Unlock()
}

func (n *Net) recordTCPBlockedTimeoutLocked(ln *StreamListener, partitioned bool) {
	if partitioned {
		n.streamStats.Partitioned++
	} else {
		n.streamStats.Held++
	}
	if ln != nil {
		ln.mu.Lock()
		if partitioned {
			ln.stats.Partitioned++
		} else {
			ln.stats.Held++
		}
		ln.mu.Unlock()
	}
}

func (n *Net) unregisterListenerLocked(ln *StreamListener) {
	if n.tcpListeners[ln.ap] == ln {
		delete(n.tcpListeners, ln.ap)
	}
	n.refusedDials = append(n.refusedDials, ln.pending.refuseLocked()...)
	ln.pending = nil
	for _, bd := range n.blockedDials {
		if bd.ln == ln && !bd.ended() {
			if bd.handshaking {
				if !bd.blocked {
					bd.closeErr = syscall.ECONNREFUSED
				}
				bd.ln = nil
			} else {
				bd.ln = n.openTCPListenerLocked(bd.srvAP)
			}
		}
	}
}

// SetPartition blocks or unblocks directed UDP and TCP traffic from one
// endpoint or host to another without changing the reverse direction. Pass a
// [*net.UDPAddr], [*net.TCPAddr], or host:port [net.Addr] to match one ip:port.
// Pass port 0 or a [*net.IPAddr] to match all ports on that virtual IP.
//
// Unblocking removes only the rule set for exactly the same from and to.
// Unlike [Net.Release], a whole-host pair does not clear rules for single ports
// on those hosts; use [Net.Heal] or [Net.HealAll] for that.
//
// For UDP, a rule applies when [PacketEndpoint.WriteTo] or
// [PacketEndpoint.Write] sends a datagram, or when [Net.Release] or
// [Net.ReleaseAll] releases it. A datagram already in flight or queued at the
// destination still arrives.
//
// For TCP, a rule applies to a dial until [StreamListener.Accept] claims it, and
// to both halves of an established stream. There it hides delivered bytes that
// the application has not read yet, and any EOF, reset, or closed-peer error
// that no Read or Write has returned yet. A one-way rule hides bytes, EOF, and
// reset only in the blocked direction, while Write reports a peer's Close or
// CloseRead only while both directions are open. Once Read or Write returned
// such an error, it stays in force.
//
// SetPartition panics if from or to is nil or invalid.
func (n *Net) SetPartition(from, to net.Addr, blocked bool) {
	lk := mustLinkKey("SetPartition", from, to)
	n.mu.Lock()
	if blocked {
		n.partitions[lk] = true
	} else {
		delete(n.partitions, lk)
	}
	n.syncActiveStreamsLocked()
	if !blocked {
		notifyChan(&n.partWake)
	}
	n.mu.Unlock()
}

// Isolate blocks all inbound and outbound UDP and TCP traffic involving addr.
// Passing port 0 or [*net.IPAddr] isolates the entire virtual host IP. Call
// [Net.Rejoin] with the same address to undo it. See [Net.SetPartition] for what
// a rule does to traffic already on its way. Isolate panics if addr is nil or
// invalid.
func (n *Net) Isolate(addr net.Addr) {
	sel := mustAddrSelector("Isolate", addr)
	n.mu.Lock()
	n.isolated[sel] = true
	n.syncActiveStreamsLocked()
	n.mu.Unlock()
}

// Rejoin removes the [Net.Isolate] rule set for exactly addr, unblocks newly
// reachable TCP streams, and wakes blocked TCP dials. [Net.SetPartition] rules
// stay in force; use [Net.Heal] to clear those too. Rejoin panics if addr is nil
// or invalid.
func (n *Net) Rejoin(addr net.Addr) {
	sel := mustAddrSelector("Rejoin", addr)
	n.mu.Lock()
	delete(n.isolated, sel)
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
}

func mustAddrSelector(method string, addr net.Addr) netip.AddrPort {
	sel, ok := parseAddrSelector(addr)
	if !ok {
		panic(fmt.Sprintf("wiretest: %s requires valid address, got %v", method, addr))
	}
	return sel
}

func mustAddrSelectors(method string, addrs []net.Addr) []netip.AddrPort {
	sels := make([]netip.AddrPort, len(addrs))
	for i, addr := range addrs {
		sels[i] = mustAddrSelector(method, addr)
	}
	return sels
}

func matchesAnySelector(sels []netip.AddrPort, ap netip.AddrPort) bool {
	for _, sel := range sels {
		if selectorCovers(sel, ap) {
			return true
		}
	}
	return false
}

type streamCutter interface {
	Close() error
	Reset() error
}

// CloseConnections closes the matching endpoint of each accepted TCP stream
// touching any address in addrs and returns the number of affected streams.
// Pass a [*net.TCPAddr], [*net.UDPAddr], or host:port [net.Addr] to match one
// ip:port, or port 0 or [*net.IPAddr] to match all ports on that virtual IP.
// When both endpoints match (for example on loopback), both are closed and the
// stream is counted once. Unaccepted pending dials and connections claimed by
// [StreamListener.Accept] that have not finished accept finalization (including
// an active [Net.SetOnAccept] or [StreamListener.SetOnAccept] hook) are
// skipped. Closing an endpoint discards its unread buffered and inflight
// inbound bytes and wakes blocked local reads with [net.ErrClosed]. Only
// the matching endpoint is closed, so active [Net.SetPartition], [Net.Isolate],
// or [Net.Hold] rules still hide EOF until unblocked. To avoid a reconnect
// window, call [Net.RefuseDials] first, wait for any already-claimed
// connections to finish [StreamListener.Accept] or the matching dial, and then
// call CloseConnections. CloseConnections returns 0 when addrs is empty or n is
// closed, and panics if any address is nil or invalid without closing any
// connection.
func (n *Net) CloseConnections(addrs ...net.Addr) int {
	return n.cutConnections(false, addrs...)
}

// ResetConnections aborts the matching endpoint of each accepted TCP stream
// touching any address in addrs with a TCP reset and returns the number of
// affected streams. Address selection, loopback counting, skipping pending
// dials and claimed connections not yet finalized by [StreamListener.Accept],
// and partition/hold isolation match [Net.CloseConnections]; an already-closed
// [StreamConn] is not converted to a reset. To avoid a reconnect window, call [Net.RefuseDials] first, wait for
// any already-claimed connections to finish [StreamListener.Accept] or the
// matching dial, and then call ResetConnections. ResetConnections returns 0
// when addrs is empty or n is closed, and panics if any address is nil or
// invalid without resetting any connection.
func (n *Net) ResetConnections(addrs ...net.Addr) int {
	return n.cutConnections(true, addrs...)
}

func (n *Net) cutConnections(reset bool, addrs ...net.Addr) int {
	if len(addrs) == 0 {
		return 0
	}
	method := "CloseConnections"
	if reset {
		method = "ResetConnections"
	}
	sels := mustAddrSelectors(method, addrs)

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	var targets []streamCutter
	count := 0
	for _, st := range n.sortedStreamsLocked() {
		if !st.accepted {
			continue
		}
		matchSrv := matchesAnySelector(sels, st.srvAP)
		matchCli := matchesAnySelector(sels, st.cliAP)
		if !matchSrv && !matchCli {
			continue
		}
		count++
		if matchSrv {
			targets = append(targets, st.srvConn)
		}
		if matchCli {
			targets = append(targets, st.cliConn)
		}
	}
	n.mu.Unlock()

	for _, c := range targets {
		if reset {
			_ = c.Reset()
		} else {
			_ = c.Close()
		}
	}
	return count
}

// RefuseDials causes future TCP dials and unblocked dials waiting in a
// listener's accept queue whose local or remote address matches any address in
// addrs to fail with [syscall.ECONNREFUSED]. A dial already claimed by
// [StreamListener.Accept] (including one running a [Net.SetOnAccept] or
// [StreamListener.SetOnAccept] hook) is not refused. Pass a [*net.TCPAddr],
// [*net.UDPAddr], or host:port [net.Addr] to match one ip:port, or port 0 or
// [*net.IPAddr] to match all ports on that virtual IP. To avoid a reconnect
// window, call RefuseDials first, wait for any already-claimed connections to
// finish [StreamListener.Accept] or the matching dial, and then call
// [Net.CloseConnections] or [Net.ResetConnections].
// RefuseDials is orthogonal to [Net.SetPartition], [Net.Isolate], and
// [Net.Hold]: active blockers take precedence so blocked dials wait (and count
// as Partitioned or Held on timeout) until unblocked, and [Net.Heal],
// [Net.HealAll], [Net.Rejoin], [Net.Release], and [Net.ReleaseAll] leave
// refusal rules active. Calling RefuseDials with no addresses or on a closed
// [Net] is a no-op. RefuseDials panics if any address is nil or invalid without
// modifying rules.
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
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
}

// AllowDials removes [Net.RefuseDials] rules covered by any address in addrs.
// Passing port 0 or [*net.IPAddr] clears port-specific rules on that virtual
// IP; passing an ip:port address leaves host-wide rules on that IP active.
// Calling AllowDials before unblocking a blocked dial lets it succeed once the
// blocker clears. Calling AllowDials with no addresses or on a closed [Net] is a
// no-op. AllowDials panics if any address is nil or invalid without modifying
// rules.
func (n *Net) AllowDials(addrs ...net.Addr) {
	if len(addrs) == 0 {
		return
	}
	sels := mustAddrSelectors("AllowDials", addrs)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	for ap := range n.refused {
		if matchesAnySelector(sels, ap) {
			delete(n.refused, ap)
		}
	}
	n.mu.Unlock()
}

// Hold stalls UDP and TCP traffic on the directed link (from, to). Each
// address selects one endpoint, or all ports on a host for port 0 or
// [*net.IPAddr]. The reverse direction is unaffected. While a link is held and not
// partitioned, outbound UDP datagrams accumulate in FIFO order in the switch's
// hold buffer (counted in [PacketStats.Held] and [Net.HeldPackets]), pending
// TCP dials wait (recording [StreamStats.Held] if ctx expires while stalled
// solely by Hold), and active TCP streams buffer writes locally without
// delivering bytes, EOF, or reset signals to the peer. A Reset travels from the
// endpoint that calls it, so only a hold on that direction hides it, and once
// it arrives both Read and Write fail. Write reports a peer that called Close
// or CloseRead only while both directions are open. Call [Net.Release] or
// [Net.ReleaseAll] to flush held traffic in a burst; [Net.Heal] and
// [Net.HealAll] do not clear Hold rules. An active [Net.SetPartition] or
// [Net.Isolate] rule takes precedence over Hold and drops UDP datagrams. Hold
// panics if from or to is nil or invalid. Like a partition, Hold does not stop
// a UDP datagram that is already in flight.
func (n *Net) Hold(from, to net.Addr) {
	lk := mustLinkKey("Hold", from, to)
	n.mu.Lock()
	if !n.closed {
		n.holds[lk] = true
		n.syncActiveStreamsLocked()
	}
	n.mu.Unlock()
}

// Release clears any [Net.Hold] rules covered by (from, to), schedules all
// buffered UDP datagrams matching (from, to) that are no longer held for burst
// delivery, unblocks newly unstalled TCP streams, and wakes stalled TCP dials.
// Port 0 or [*net.IPAddr] covers every port on that host. A specific port
// cannot remove a host-wide hold. Each released datagram starts its full
// flight delay at release time. A datagram on a partitioned path is dropped and
// counted in [PacketStats.Partitioned]. Release returns the number of UDP
// datagrams scheduled for delivery. It panics if from or to is nil or invalid.
func (n *Net) Release(from, to net.Addr) int {
	lk := mustLinkKey("Release", from, to)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	for k := range n.holds {
		if lk.covers(k) {
			delete(n.holds, k)
		}
	}
	var releasing []heldPacket
	if len(n.held) > 0 {
		kept := n.held[:0]
		for _, hp := range n.held {
			if lk.covers(hp.link) && !n.isHeldLocked(hp.link.from, hp.link.to) {
				releasing = append(releasing, hp)
			} else {
				kept = append(kept, hp)
			}
		}
		clear(n.held[len(kept):])
		if len(kept) == 0 {
			n.held = nil
		} else {
			n.held = kept
		}
	}
	released := n.scheduleReleasedLocked(time.Now(), releasing)
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
	return released
}

// ReleaseAll clears all [Net.Hold] rules on n, schedules all buffered UDP
// datagrams for burst delivery (dropping any datagrams on currently partitioned
// paths), unblocks newly unstalled TCP streams, and wakes stalled TCP dials. It
// returns the number of UDP datagrams scheduled for delivery.
func (n *Net) ReleaseAll() int {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return 0
	}
	clear(n.holds)
	releasing := n.held
	n.held = nil
	released := n.scheduleReleasedLocked(time.Now(), releasing)
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
	return released
}

// Heal clears all [Net.Isolate] and directional [Net.SetPartition] rules
// touching any address in addrs, unblocks newly reachable TCP streams, and
// wakes blocked TCP dials while leaving [Net.Hold] rules and partitions on
// other endpoints intact. Passing port 0 or [*net.IPAddr] matches all rules for
// that virtual IP and its ports; passing an ip:port address matches
// endpoint-level rules targeting that ip:port (host-wide rules on that IP
// remain active until healed at the host level or with [Net.HealAll]). Calling
// Heal with no addresses heals zero addresses (a no-op); use [Net.HealAll] to
// clear all partitions and isolations across n. Heal panics if any address is
// nil or invalid.
func (n *Net) Heal(addrs ...net.Addr) {
	if len(addrs) == 0 {
		return
	}
	sels := make([]netip.AddrPort, len(addrs))
	for i, addr := range addrs {
		sels[i] = mustAddrSelector("Heal", addr)
	}
	matchesAny := func(ap netip.AddrPort) bool {
		for _, sel := range sels {
			if selectorCovers(sel, ap) {
				return true
			}
		}
		return false
	}

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	for ap := range n.isolated {
		if matchesAny(ap) {
			delete(n.isolated, ap)
		}
	}
	for k := range n.partitions {
		if matchesAny(k.from) || matchesAny(k.to) {
			delete(n.partitions, k)
		}
	}
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
}

// HealAll clears all directional [Net.SetPartition] and bidirectional
// [Net.Isolate] rules, unblocks newly reachable TCP streams, and wakes blocked
// TCP dials. Active [Net.Hold] rules and held packets remain in place until
// [Net.Release] or [Net.ReleaseAll].
func (n *Net) HealAll() {
	n.mu.Lock()
	clear(n.partitions)
	clear(n.isolated)
	n.syncActiveStreamsLocked()
	notifyChan(&n.partWake)
	n.mu.Unlock()
}

func (sel linkKey) covers(target linkKey) bool {
	return selectorCovers(sel.from, target.from) && selectorCovers(sel.to, target.to)
}

func selectorCovers(sel, target netip.AddrPort) bool {
	if sel.Addr() != target.Addr() {
		return false
	}
	return sel.Port() == 0 || sel.Port() == target.Port()
}

func (n *Net) holdPacketLocked(hp heldPacket) {
	n.held = append(n.held, hp)
	n.pktStats.Held++
}

func (n *Net) scheduleReleasedLocked(now time.Time, pkts []heldPacket) int {
	if len(pkts) == 0 || n.closed {
		return 0
	}
	prevHead := time.Time{}
	hadHead := len(n.inflight) > 0
	if hadHead {
		prevHead = n.inflight[0].deliverAt
	}
	released := 0
	for _, hp := range pkts {
		if n.isPartitionedLocked(hp.link.from, hp.link.to) {
			n.pktStats.Partitioned++
			continue
		}
		n.pktStats.Released++
		released++
		n.enqueueSeq++
		heap.Push(&n.inflight, inFlightPacket{
			deliverAt:    now.Add(hp.delay),
			seq:          n.enqueueSeq,
			routedPacket: hp.routedPacket,
		})
	}
	if released == 0 {
		return 0
	}
	n.flushDueLocked(now)
	if len(n.inflight) > 0 {
		if !n.schedStarted {
			n.schedStarted = true
			n.wg.Add(1)
			go n.runScheduler()
		} else if !hadHead || n.inflight[0].deliverAt.Before(prevHead) {
			notifyChan(&n.schedWake)
		}
	}
	return released
}

// sortedStreamsLocked returns the active streams ordered by client address.
// Waking or closing them in map order would change the order in which the
// blocked goroutines run from one run to the next.
func (n *Net) sortedStreamsLocked() []*activeStream {
	return slices.SortedFunc(maps.Values(n.streams), func(a, b *activeStream) int {
		return a.cliAP.Compare(b.cliAP)
	})
}

// valuesByAddr returns the values of m ordered by address key, for the same
// reason as [Net.sortedStreamsLocked].
func valuesByAddr[V any](m map[netip.AddrPort]V) []V {
	vals := make([]V, 0, len(m))
	for _, ap := range slices.SortedFunc(maps.Keys(m), netip.AddrPort.Compare) {
		vals = append(vals, m[ap])
	}
	return vals
}

func (n *Net) syncActiveStreamsLocked() {
	for _, st := range n.sortedStreamsLocked() {
		toSrv := n.isBlockedLocked(st.cliAP, st.srvAP)
		toCli := n.isBlockedLocked(st.srvAP, st.cliAP)
		st.cliToSrv.setBlocked(toSrv, toCli)
		st.srvToCli.setBlocked(toCli, toSrv)

		baseCfg := n.streamCfg
		if st.ln != nil {
			baseCfg = st.ln.Config()
		}
		c2sCfg, ok := lookupLinkValue(n.linkStreamCfgs, st.cliAP, st.srvAP)
		if !ok {
			c2sCfg = baseCfg
		}
		s2cCfg, ok := lookupLinkValue(n.linkStreamCfgs, st.srvAP, st.cliAP)
		if !ok {
			s2cCfg = baseCfg
		}
		st.cliToSrv.setLinkPhys(linkPhysFromConfig(c2sCfg), false)
		st.srvToCli.setLinkPhys(linkPhysFromConfig(s2cCfg), false)
	}
	n.syncPendingDialsLocked(n.blockedDials)
	listeners := valuesByAddr(n.tcpListeners)
	for _, ln := range listeners {
		n.syncPendingDialsLocked(ln.pending)
	}
	n.refusePendingDialsLocked(listeners)
	n.syncPendingDialsLocked(n.refusedDials)
	n.refusedDials = n.refusedDials.refuseLocked()
}

func (n *Net) refusePendingDialsLocked(listeners []*StreamListener) {
	if len(n.refused) == 0 {
		return
	}
	n.refuseMatchingDialsLocked(n.blockedDials)
	for _, ln := range listeners {
		n.refuseMatchingDialsLocked(ln.pending)
	}
}

func (n *Net) refuseMatchingDialsLocked(dials tcpDialQueue) {
	for _, pd := range dials {
		if !pd.ended() && !pd.blocked && n.isRefusedLocked(pd.cliAP, pd.srvAP) {
			pd.closeErr = syscall.ECONNREFUSED
		}
	}
}

func (n *Net) isRefusedLocked(cliAP, srvAP netip.AddrPort) bool {
	if len(n.refused) == 0 {
		return false
	}
	cliHost := netip.AddrPortFrom(cliAP.Addr(), 0)
	srvHost := netip.AddrPortFrom(srvAP.Addr(), 0)
	return n.refused[cliAP] || n.refused[cliHost] || n.refused[srvAP] || n.refused[srvHost]
}

func (n *Net) syncPendingDialsLocked(dials tcpDialQueue) {
	for _, pd := range dials {
		if pd.ended() {
			continue
		}
		part := n.isPartitionedLocked(pd.cliAP, pd.srvAP) || n.isPartitionedLocked(pd.srvAP, pd.cliAP)
		held := n.isHeldLocked(pd.cliAP, pd.srvAP) || n.isHeldLocked(pd.srvAP, pd.cliAP)
		if (part || held) && !pd.blocked {
			notifyChan(&pd.blockWake)
		}
		pd.blocked = part || held
		pd.blockedByPart = part
	}
}

func (n *Net) isPartitionedLocked(from, to netip.AddrPort) bool {
	if len(n.isolated) > 0 {
		fromHost := netip.AddrPortFrom(from.Addr(), 0)
		toHost := netip.AddrPortFrom(to.Addr(), 0)
		if n.isolated[from] || n.isolated[fromHost] || n.isolated[to] || n.isolated[toHost] {
			return true
		}
	}
	_, blocked := lookupLinkValue(n.partitions, from, to)
	return blocked
}

func (n *Net) isHeldLocked(from, to netip.AddrPort) bool {
	_, held := lookupLinkValue(n.holds, from, to)
	return held
}

func (n *Net) isBlockedLocked(from, to netip.AddrPort) bool {
	return n.isPartitionedLocked(from, to) || n.isHeldLocked(from, to)
}

// PacketStats returns a snapshot of UDP routing and fault counters on n.
func (n *Net) PacketStats() PacketStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.closed {
		n.flushDueLocked(time.Now())
	}
	return n.pktStats
}

// StreamStats returns a snapshot of TCP connection and fault counters on n.
func (n *Net) StreamStats() StreamStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.streamStats
}

// InFlightPackets returns the number of scheduled UDP datagrams currently in
// flight on n.
func (n *Net) InFlightPackets() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.closed {
		n.flushDueLocked(time.Now())
	}
	return len(n.inflight)
}

// HeldPackets returns the number of UDP datagrams currently buffered by active
// [Net.Hold] rules or [PacketAction.Hold] decisions on n.
func (n *Net) HeldPackets() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.held)
}

// Close shuts down n, discards held and in-flight UDP packets, and clears
// hold rules and per-link packet and stream configurations. It closes all
// bound UDP endpoints, TCP listeners, and active TCP connections, wakes blocked
// dials and reads, and waits for the scheduler to exit. Close is idempotent.
func (n *Net) Close() error {
	var lns []*StreamListener
	var streams []*activeStream

	n.mu.Lock()
	if !n.closed {
		n.closed = true
		n.onPacket = nil
		n.onAccept = nil
		n.inflight = nil
		n.held = nil
		clear(n.holds)
		clear(n.refused)
		clear(n.linkPktCfgs)
		clear(n.linkStreamCfgs)
		for _, ep := range valuesByAddr(n.udpEndpoints) {
			ep.closeLocked()
		}
		lns = valuesByAddr(n.tcpListeners)
		for _, ln := range lns {
			ln.pending.closeLocked(net.ErrClosed)
		}
		n.blockedDials.closeLocked(net.ErrClosed)
		n.refusedDials.closeLocked(net.ErrClosed)
		close(n.closedCh)
		clear(n.tcpListeners)
		streams = n.sortedStreamsLocked()
		clear(n.streams)
		clear(n.tcpClientPorts)
	}
	n.mu.Unlock()
	n.closeCancel()

	for _, ln := range lns {
		_ = ln.pipe.Close()
		ln.mu.Lock()
		ln.onAccept = nil
		ln.mu.Unlock()
	}
	for _, st := range streams {
		_ = st.srvConn.Close()
		_ = st.cliConn.Close()
	}
	n.wg.Wait()
	return nil
}

func (n *Net) runScheduler() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return
		}
		now := time.Now()
		n.flushDueLocked(now)
		if len(n.inflight) == 0 {
			wake := n.schedWake
			closedCh := n.closedCh
			n.mu.Unlock()
			select {
			case <-wake:
				continue
			case <-closedCh:
				return
			}
		}
		wait := n.inflight[0].deliverAt.Sub(now)
		wake := n.schedWake
		closedCh := n.closedCh
		n.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-wake:
			timer.Stop()
		case <-closedCh:
			timer.Stop()
			return
		}
	}
}

func (n *Net) flushDueLocked(now time.Time) {
	for len(n.inflight) > 0 && !n.inflight[0].deliverAt.After(now) {
		pkt := heap.Pop(&n.inflight).(inFlightPacket)
		n.deliverLocked(pkt)
	}
}

func (n *Net) deliverLocked(pkt inFlightPacket) {
	dst, ok := n.udpEndpoints[pkt.link.to]
	if !ok || dst.closed {
		return
	}
	if dst.connected && dst.remoteAP != pkt.link.from {
		return
	}
	qCap := pkt.queueCap
	if qCap <= 0 {
		qCap = n.pktCfg.QueueCap
	}
	if qCap <= 0 {
		qCap = DefaultPacketQueueCap
	}
	if len(dst.queue) >= qCap {
		n.pktStats.QueueDropped++
		n.pktStats.Dropped++
		return
	}
	if !pkt.isDup {
		if prevMax := n.maxDeliv[pkt.link]; pkt.linkSeq < prevMax {
			n.pktStats.Reordered++
		} else if pkt.linkSeq > prevMax {
			n.maxDeliv[pkt.link] = pkt.linkSeq
		}
	}
	dst.queue = append(dst.queue, datagram{
		data: pkt.data,
		from: pkt.from,
	})
	n.pktStats.Delivered++
	notifyChan(&dst.readable)
}

func (n *Net) rngForLinkLocked(lk linkKey) *rand.Rand {
	if rng, ok := n.linkRNGs[lk]; ok {
		return rng
	}
	hFrom := hashAddrPort(n.seed^0x5544505f46524f4d, lk.from)
	hTo := hashAddrPort(n.seed^0x5544505f44455354, lk.to)
	s1 := splitMix64(hFrom ^ (hTo << 1))
	s2 := splitMix64(hTo ^ (hFrom << 1) ^ 0x9e3779b97f4a7c15)
	rng := rand.New(rand.NewPCG(s1, s2))
	n.linkRNGs[lk] = rng
	return rng
}

func hashAddrPort(seed uint64, ap netip.AddrPort) uint64 {
	a16 := ap.Addr().As16()
	lo := binary.LittleEndian.Uint64(a16[:8])
	hi := binary.LittleEndian.Uint64(a16[8:])
	h := splitMix64(seed ^ lo)
	h = splitMix64(h ^ hi)
	h = splitMix64(h ^ uint64(ap.Port()))
	return h
}

func splitMix64(z uint64) uint64 {
	z += 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// PacketEndpoint is an in-memory UDP endpoint bound on a [Net] that implements
// [net.PacketConn] and [net.Conn].
type PacketEndpoint struct {
	net           *Net
	ap            netip.AddrPort
	localAddr     *net.UDPAddr
	remoteAP      netip.AddrPort
	remoteAddr    *net.UDPAddr
	connected     bool
	closed        bool
	closedCh      chan struct{}
	queue         []datagram
	readable      chan struct{}
	readWake      chan struct{}
	readDeadline  time.Time
	writeDeadline time.Time
}

// LocalAddr returns a cloned [*net.UDPAddr] for the bound endpoint.
func (e *PacketEndpoint) LocalAddr() net.Addr {
	return cloneUDPAddr(e.localAddr)
}

// RemoteAddr returns a cloned [*net.UDPAddr] when connected via [Net.Dial], or
// nil when bound via [Net.ListenPacket].
func (e *PacketEndpoint) RemoteAddr() net.Addr {
	if !e.connected {
		return nil
	}
	return cloneUDPAddr(e.remoteAddr)
}

// DialContext allocates an ephemeral local UDP port on the parent [Net] and
// returns a connected [PacketEndpoint] targeting address (or e's bound address
// when address is empty). It returns [net.ErrClosed] once e or its parent [Net]
// is closed.
func (e *PacketEndpoint) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	dialNet := "udp"
	switch network {
	case "":
	case "udp", "udp4", "udp6":
		dialNet = network
	default:
		return nil, &net.OpError{Op: "dial", Net: network, Err: net.UnknownNetworkError(network)}
	}
	e.net.mu.Lock()
	closed := e.closed || e.net.closed
	e.net.mu.Unlock()
	if closed {
		return nil, &net.OpError{Op: "dial", Net: dialNet, Err: net.ErrClosed}
	}
	target := e.localAddr.String()
	if address != "" {
		target = address
	}
	return e.net.DialContext(ctx, dialNet, target)
}

// Read receives the next delivered datagram into b.
func (e *PacketEndpoint) Read(b []byte) (int, error) {
	n, _, err := e.ReadFrom(b)
	return n, err
}

// Write sends b to the connected remote UDP address. If e is unconnected, Write
// returns a [*net.OpError] that wraps [syscall.EDESTADDRREQ].
func (e *PacketEndpoint) Write(b []byte) (int, error) {
	if !e.connected {
		return 0, &net.OpError{
			Op:     "write",
			Net:    "udp",
			Source: cloneUDPAddr(e.localAddr),
			Err:    syscall.EDESTADDRREQ,
		}
	}
	return e.writeTo(b, e.remoteAddr)
}

// TryReadFrom pops one delivered datagram from e's receive queue without
// blocking or consulting deadlines. It returns ok=false when the queue is empty
// or e is closed.
func (e *PacketEndpoint) TryReadFrom(p []byte) (n int, addr net.Addr, ok bool) {
	vn := e.net
	vn.mu.Lock()
	if !e.closed && !vn.closed {
		vn.flushDueLocked(time.Now())
	}
	if e.closed || vn.closed || len(e.queue) == 0 {
		vn.mu.Unlock()
		return 0, nil, false
	}
	msg := e.queue[0]
	e.queue[0] = datagram{}
	e.queue = e.queue[1:]
	if len(e.queue) == 0 {
		e.queue = nil
	}
	vn.mu.Unlock()
	return copy(p, msg.data), cloneUDPAddr(msg.from), true
}

// ReadFrom waits for and copies the next delivered datagram into p.
func (e *PacketEndpoint) ReadFrom(p []byte) (int, net.Addr, error) {
	vn := e.net
	for {
		vn.mu.Lock()
		if e.closed || vn.closed {
			vn.mu.Unlock()
			return 0, nil, &net.OpError{
				Op:     "read",
				Net:    "udp",
				Source: cloneUDPAddr(e.localAddr),
				Addr:   cloneUDPAddrIfNonNil(e.remoteAddr),
				Err:    net.ErrClosed,
			}
		}
		now := time.Now()
		if !e.readDeadline.IsZero() && !now.Before(e.readDeadline) {
			vn.mu.Unlock()
			return 0, nil, &net.OpError{
				Op:     "read",
				Net:    "udp",
				Source: cloneUDPAddr(e.localAddr),
				Addr:   cloneUDPAddrIfNonNil(e.remoteAddr),
				Err:    os.ErrDeadlineExceeded,
			}
		}
		vn.flushDueLocked(now)
		if len(e.queue) > 0 {
			msg := e.queue[0]
			e.queue[0] = datagram{}
			e.queue = e.queue[1:]
			if len(e.queue) == 0 {
				e.queue = nil
			}
			vn.mu.Unlock()
			return copy(p, msg.data), cloneUDPAddr(msg.from), nil
		}
		dl := e.readDeadline
		readable := e.readable
		wake := e.readWake
		closedCh := e.closedCh
		netClosed := vn.closedCh
		vn.mu.Unlock()

		waitDeadline(dl, closedCh, netClosed, readable, wake)
	}
}

// WriteTo schedules p for delivery to addr across the [Net] without blocking
// for link flight delay. Like [*net.UDPConn], a connected e accepts only
// [PacketEndpoint.Write]: WriteTo returns a [*net.OpError] that wraps
// [net.ErrWriteToConnected], even when addr is the connected remote address.
func (e *PacketEndpoint) WriteTo(p []byte, addr net.Addr) (int, error) {
	if e.connected {
		return 0, &net.OpError{
			Op:     "write",
			Net:    "udp",
			Source: cloneUDPAddr(e.localAddr),
			Addr:   addr,
			Err:    net.ErrWriteToConnected,
		}
	}
	return e.writeTo(p, addr)
}

func (e *PacketEndpoint) writeTo(p []byte, addr net.Addr) (int, error) {
	dstAP, ok := resolvePacketDestAddrPort(addr, e.ap.Addr().Is6())
	vn := e.net
	vn.mu.Lock()
	if e.closed || vn.closed {
		vn.mu.Unlock()
		return 0, &net.OpError{
			Op:     "write",
			Net:    "udp",
			Source: cloneUDPAddr(e.localAddr),
			Err:    net.ErrClosed,
		}
	}
	now := time.Now()
	if !e.writeDeadline.IsZero() && !now.Before(e.writeDeadline) {
		vn.mu.Unlock()
		return 0, &net.OpError{
			Op:     "write",
			Net:    "udp",
			Source: cloneUDPAddr(e.localAddr),
			Err:    os.ErrDeadlineExceeded,
		}
	}
	if !ok {
		vn.mu.Unlock()
		return 0, &net.OpError{
			Op:     "write",
			Net:    "udp",
			Source: cloneUDPAddr(e.localAddr),
			Err:    net.InvalidAddrError("invalid UDP destination address"),
		}
	}

	if vn.isPartitionedLocked(e.ap, dstAP) {
		vn.pktStats.Sent++
		vn.pktStats.Partitioned++
		vn.mu.Unlock()
		return len(p), nil
	}

	lk := linkKey{from: e.ap, to: dstAP}
	vn.pktSeq[lk]++
	seq := vn.pktSeq[lk]
	var action PacketAction
	if hook := vn.onPacket; hook != nil {
		info := PacketInfo{
			From: e.ap,
			To:   dstAP,
			Seq:  seq,
			Data: append([]byte(nil), p...),
		}
		vn.mu.Unlock()
		action = hook(info)
		vn.mu.Lock()
		if e.closed || vn.closed {
			vn.mu.Unlock()
			return 0, &net.OpError{
				Op:     "write",
				Net:    "udp",
				Source: cloneUDPAddr(e.localAddr),
				Err:    net.ErrClosed,
			}
		}
		now = time.Now()
		if !e.writeDeadline.IsZero() && !now.Before(e.writeDeadline) {
			vn.mu.Unlock()
			return 0, &net.OpError{
				Op:     "write",
				Net:    "udp",
				Source: cloneUDPAddr(e.localAddr),
				Err:    os.ErrDeadlineExceeded,
			}
		}
		if vn.isPartitionedLocked(e.ap, dstAP) {
			vn.pktStats.Sent++
			vn.pktStats.Partitioned++
			vn.mu.Unlock()
			return len(p), nil
		}
	}

	vn.pktStats.Sent++
	if action.drop {
		vn.pktStats.Dropped++
		vn.mu.Unlock()
		return len(p), nil
	}

	cfg := vn.packetConfigLocked(e.ap, dstAP)
	rng := vn.rngForLinkLocked(lk)
	explicit := action.isExplicit()

	if !explicit && cfg.DropRate > 0 && rng.Float64() < cfg.DropRate {
		vn.pktStats.Dropped++
		vn.mu.Unlock()
		return len(p), nil
	}

	payload := make([]byte, len(p))
	copy(payload, p)

	if explicit {
		var truncated, corrupted bool
		if action.hasReplace {
			payload = make([]byte, len(action.replace))
			copy(payload, action.replace)
			if !bytes.Equal(payload, p) {
				if len(payload) < len(p) && bytes.Equal(payload, p[:len(payload)]) {
					truncated = true
				} else {
					corrupted = true
				}
			}
		}
		if action.hasTrunc && action.truncTo < len(payload) {
			payload = payload[:action.truncTo]
			truncated = true
		}
		if action.hasCorrupt && action.corruptIdx < len(payload) && action.corruptXOR != 0 {
			payload[action.corruptIdx] ^= action.corruptXOR
			corrupted = true
		}
		if truncated {
			vn.pktStats.Truncated++
		}
		if corrupted {
			vn.pktStats.Corrupted++
		}
	} else {
		if cfg.TruncateRate > 0 && len(payload) > 0 && rng.Float64() < cfg.TruncateRate {
			if len(payload) == 1 {
				payload = payload[:0]
			} else {
				maxKeep := len(payload) - 1
				if cfg.MaxTruncate > 0 && cfg.MaxTruncate < maxKeep {
					maxKeep = cfg.MaxTruncate
				}
				keep := 1 + rng.IntN(maxKeep)
				payload = payload[:keep]
			}
			vn.pktStats.Truncated++
		}

		if cfg.CorruptRate > 0 && len(payload) > 0 && rng.Float64() < cfg.CorruptRate {
			byteIdx := rng.IntN(len(payload))
			bitIdx := uint(rng.IntN(8))
			payload[byteIdx] ^= byte(1 << bitIdx)
			vn.pktStats.Corrupted++
		}
	}

	var maxD time.Duration
	var delay time.Duration
	if action.hasDelay {
		delay = action.delay
	} else {
		minD := cfg.MinDelay
		maxD = max(cfg.MaxDelay, minD)
		delay = minD
		if span := maxD - minD; span > 0 {
			delay += drawDurationInclusive(rng, span)
		}
		if cfg.TailRate > 0 && cfg.TailDelay > 0 && rng.Float64() < cfg.TailRate {
			if delay > math.MaxInt64-cfg.TailDelay {
				delay = math.MaxInt64
			} else {
				delay += cfg.TailDelay
			}
		}
	}

	vn.linkSeq[lk]++
	pkt := routedPacket{
		link: lk, linkSeq: vn.linkSeq[lk], from: cloneUDPAddr(e.localAddr),
		data: payload, queueCap: cfg.QueueCap,
	}

	var hasDup bool
	var dup routedPacket
	var dupDelay time.Duration
	if explicit {
		if action.hasDup {
			hasDup = true
			dupDelay = delay
			if action.dupDelay > 0 {
				if dupDelay > math.MaxInt64-action.dupDelay {
					dupDelay = math.MaxInt64
				} else {
					dupDelay += action.dupDelay
				}
			}
		}
	} else if cfg.DupRate > 0 && rng.Float64() < cfg.DupRate {
		hasDup = true
		var extra time.Duration
		if maxD > 0 {
			extra = time.Duration(rng.Int64N(int64(maxD)) + 1)
		}
		dupDelay = delay
		if extra > 0 && dupDelay <= math.MaxInt64-extra {
			dupDelay += extra
		}
	}
	if hasDup {
		dup = pkt
		dup.isDup = true
		dup.from = cloneUDPAddr(e.localAddr)
		dup.data = append([]byte(nil), payload...)
		vn.pktStats.Duplicated++
	}

	if vn.isHeldLocked(e.ap, dstAP) || action.hold {
		vn.holdPacketLocked(heldPacket{routedPacket: pkt, delay: delay})
		if hasDup {
			vn.holdPacketLocked(heldPacket{routedPacket: dup, delay: dupDelay})
		}
		vn.mu.Unlock()
		return len(p), nil
	}

	prevHead := time.Time{}
	hadHead := len(vn.inflight) > 0
	if hadHead {
		prevHead = vn.inflight[0].deliverAt
	}

	vn.enqueueSeq++
	heap.Push(&vn.inflight, inFlightPacket{routedPacket: pkt, deliverAt: now.Add(delay), seq: vn.enqueueSeq})
	if hasDup {
		vn.enqueueSeq++
		heap.Push(&vn.inflight, inFlightPacket{routedPacket: dup, deliverAt: now.Add(dupDelay), seq: vn.enqueueSeq})
	}

	vn.flushDueLocked(now)
	if len(vn.inflight) > 0 {
		if !vn.schedStarted {
			vn.schedStarted = true
			vn.wg.Add(1)
			go vn.runScheduler()
		} else if !hadHead || vn.inflight[0].deliverAt.Before(prevHead) {
			notifyChan(&vn.schedWake)
		}
	}
	vn.mu.Unlock()
	return len(p), nil
}

// Close closes e, unregisters its UDP port on [Net], discards unread queued
// datagrams, and wakes pending reads with [net.ErrClosed]. Close is idempotent.
func (e *PacketEndpoint) Close() error {
	vn := e.net
	vn.mu.Lock()
	e.closeLocked()
	vn.mu.Unlock()
	return nil
}

func (e *PacketEndpoint) closeLocked() {
	if !e.closed {
		e.closed = true
		e.queue = nil
		close(e.closedCh)
		if e.net.udpEndpoints[e.ap] == e {
			delete(e.net.udpEndpoints, e.ap)
		}
	}
}

// SetDeadline sets both the read and write deadlines on e. After
// [PacketEndpoint.Close] or [Net.Close], it leaves deadlines unchanged and
// returns a [*net.OpError] wrapping [net.ErrClosed].
func (e *PacketEndpoint) SetDeadline(t time.Time) error {
	vn := e.net
	vn.mu.Lock()
	if e.closed || vn.closed {
		vn.mu.Unlock()
		return &net.OpError{Op: "set", Net: "udp", Source: nil, Addr: cloneUDPAddr(e.localAddr), Err: net.ErrClosed}
	}
	e.readDeadline = t
	e.writeDeadline = t
	notifyChan(&e.readWake)
	vn.mu.Unlock()
	return nil
}

// SetReadDeadline sets the deadline for pending and future reads on e. After
// [PacketEndpoint.Close] or [Net.Close], it leaves the deadline unchanged and
// returns a [*net.OpError] wrapping [net.ErrClosed].
func (e *PacketEndpoint) SetReadDeadline(t time.Time) error {
	vn := e.net
	vn.mu.Lock()
	if e.closed || vn.closed {
		vn.mu.Unlock()
		return &net.OpError{Op: "set", Net: "udp", Source: nil, Addr: cloneUDPAddr(e.localAddr), Err: net.ErrClosed}
	}
	e.readDeadline = t
	notifyChan(&e.readWake)
	vn.mu.Unlock()
	return nil
}

// SetWriteDeadline sets the deadline for future writes on e. After
// [PacketEndpoint.Close] or [Net.Close], it leaves the deadline unchanged and
// returns a [*net.OpError] wrapping [net.ErrClosed].
func (e *PacketEndpoint) SetWriteDeadline(t time.Time) error {
	vn := e.net
	vn.mu.Lock()
	if e.closed || vn.closed {
		vn.mu.Unlock()
		return &net.OpError{Op: "set", Net: "udp", Source: nil, Addr: cloneUDPAddr(e.localAddr), Err: net.ErrClosed}
	}
	e.writeDeadline = t
	vn.mu.Unlock()
	return nil
}

// StreamListener is an in-memory [net.Listener] that draws a deterministic
// [StreamFault] per accepted [*StreamConn].
type StreamListener struct {
	pipe    *PipeListener
	net     *Net
	ap      netip.AddrPort
	tcpAddr *net.TCPAddr
	seed    uint64

	pending        tcpDialQueue
	acceptWake     chan struct{}
	acceptDeadline time.Time

	mu               lock.Mutex
	cfg              StreamConfig
	onAccept         func(ConnInfo)
	acceptInFlight   int
	acceptedSeq      uint64
	acceptedByClient map[netip.AddrPort]uint64
	faults           []StreamFault
	stats            StreamStats
}

// NewStreamListener returns a standalone [StreamListener] not attached to a
// [Net]. Pair connections using [StreamListener.DialContext] and
// [StreamListener.Accept].
func NewStreamListener(seed uint64, cfg StreamConfig) *StreamListener {
	validateStreamConfig(cfg)
	return newStreamListener(seed, cfg, nil, netip.AddrPort{}, nil)
}

func newStreamListener(seed uint64, cfg StreamConfig, vn *Net, ap netip.AddrPort, tcpAddr *net.TCPAddr) *StreamListener {
	pipe := NewPipeListener()
	applyStreamBufferSize(pipe, cfg.ReadBufferSize)
	var acceptWake chan struct{}
	if vn != nil {
		acceptWake = make(chan struct{})
	}
	return &StreamListener{
		pipe:             pipe,
		net:              vn,
		ap:               ap,
		tcpAddr:          cloneTCPAddr(tcpAddr),
		seed:             seed,
		acceptWake:       acceptWake,
		cfg:              cfg,
		acceptedByClient: make(map[netip.AddrPort]uint64),
	}
}

func addAcceptedStreamStats(stats *StreamStats, fault StreamFault) {
	stats.Accepted++
	if fault.MaxSegment > 0 {
		stats.SegmentedConns++
	}
	if fault.Delay > 0 || fault.Jitter > 0 || (fault.TailRate > 0 && fault.TailDelay > 0) || fault.Bandwidth > 0 {
		stats.DelayedConns++
	}
	if fault.DisconnectAfterBytes > 0 {
		stats.Disconnects++
		if fault.ResetOnDisconnect {
			stats.Resets++
		}
	}
}

func (l *StreamListener) beginStandaloneAccept() bool {
	l.mu.Lock()
	if l.isClosed() {
		l.mu.Unlock()
		return false
	}
	l.acceptInFlight++
	l.mu.Unlock()
	return true
}

func (l *StreamListener) finishStandaloneAccept() {
	l.mu.Lock()
	l.acceptInFlight--
	if l.isClosed() && l.acceptInFlight == 0 {
		l.onAccept = nil
	}
	l.mu.Unlock()
}

func (l *StreamListener) recordAcceptedFaultLocked(fault StreamFault) {
	l.faults = append(l.faults, fault)
	l.stats.Dialed++
	addAcceptedStreamStats(&l.stats, fault)
}

func (l *StreamListener) prepareAcceptedMeta(client netip.AddrPort, netHook func(ConnInfo), standalone bool) (hook func(ConnInfo), seq, clientSeq, clientIdx uint64, baseCfg StreamConfig) {
	l.mu.Lock()
	l.acceptedSeq++
	seq = l.acceptedSeq
	clientIdx = l.acceptedByClient[client]
	l.acceptedByClient[client] = clientIdx + 1
	clientSeq = clientIdx + 1
	baseCfg = l.cfg
	hook = l.onAccept
	if hook == nil {
		hook = netHook
	}
	if standalone {
		l.acceptInFlight--
		if l.isClosed() && l.acceptInFlight == 0 {
			l.onAccept = nil
		}
	}
	l.mu.Unlock()
	return hook, seq, clientSeq, clientIdx, baseCfg
}

func (l *StreamListener) recordAcceptedFault(fault StreamFault) {
	l.mu.Lock()
	l.recordAcceptedFaultLocked(fault)
	l.mu.Unlock()
}

func runOnAcceptHook(hook func(ConnInfo), info ConnInfo, accepted chan struct{}) StreamFault {
	hookDone := false
	defer func() {
		if !hookDone {
			_ = info.Conn.Close()
			if accepted != nil {
				close(accepted)
			}
		}
	}()
	hook(info)
	hookDone = true
	return info.Conn.Fault()
}

func clampSummaryTiming(f *StreamFault) {
	if f.Jitter > 0 && f.Delay > math.MaxInt64-(f.Jitter-1) {
		f.Jitter = 0
	}
	if f.TailRate > 0 && f.TailDelay > 0 {
		maxBase := f.Delay
		if f.Jitter > 0 {
			maxBase += f.Jitter - 1
		}
		if maxBase == math.MaxInt64 {
			f.TailRate = 0
			f.TailDelay = 0
		} else if f.TailDelay > math.MaxInt64-maxBase {
			f.TailDelay = math.MaxInt64 - maxBase
		}
	}
}

func applyNetAcceptedFaults(n *Net, st *activeStream, seed, clientIdx uint64, baseCfg StreamConfig) StreamFault {
	// One-shot faults (MaxSegment, DisconnectAfterBytes, ResetOnDisconnect)
	// draw strictly from dial-time flags and snapshots so mid-handshake live
	// overrides never split a shared dial-time budget; continuous physical
	// parameters use live link configs independently on each half.
	oneC2SCfg, oneC2SOver := st.dialC2SCfg, st.dialC2SOver
	oneS2CCfg, oneS2COver := st.dialS2CCfg, st.dialS2COver
	liveC2SCfg, liveC2SOver := lookupLinkValue(n.linkStreamCfgs, st.cliAP, st.srvAP)
	if !liveC2SOver {
		liveC2SCfg = baseCfg
	}
	liveS2CCfg, liveS2COver := lookupLinkValue(n.linkStreamCfgs, st.srvAP, st.cliAP)
	if !liveS2COver {
		liveS2CCfg = baseCfg
	}

	if !oneC2SOver && !oneS2COver {
		fault := drawStreamFault(seed, clientIdx, oneC2SCfg)
		onePhys := linkPhysFromConfig(oneC2SCfg)
		c2sPhys := linkPhysFromConfig(liveC2SCfg)
		s2cPhys := linkPhysFromConfig(liveS2CCfg)
		var c2sLive, s2cLive drawnLinkPhys
		if c2sPhys == onePhys {
			st.cliToSrv.initLinkPhysFromDrawn(c2sPhys, fault.Delay, fault.Jitter, fault.TailDelay, fault.Seed)
			c2sLive = drawnLinkPhys{
				delay:     fault.Delay,
				jitter:    fault.Jitter,
				tailRate:  fault.TailRate,
				tailDelay: fault.TailDelay,
				bandwidth: fault.Bandwidth,
			}
		} else {
			st.cliToSrv.initLinkRNG(fault.Seed)
			c2sLive = st.cliToSrv.setLinkPhys(c2sPhys, true)
		}
		if s2cPhys == onePhys {
			st.srvToCli.initLinkPhysFromDrawn(s2cPhys, fault.Delay, fault.Jitter, fault.TailDelay, fault.Seed^0x5332435f4c494e4b)
			s2cLive = drawnLinkPhys{
				delay:     fault.Delay,
				jitter:    fault.Jitter,
				tailRate:  fault.TailRate,
				tailDelay: fault.TailDelay,
				bandwidth: fault.Bandwidth,
			}
		} else {
			st.srvToCli.initLinkRNG(fault.Seed ^ 0x5332435f4c494e4b)
			s2cLive = st.srvToCli.setLinkPhys(s2cPhys, true)
		}
		if c2sPhys != onePhys || s2cPhys != onePhys {
			fault.Delay = s2cLive.delay
			if fault.Delay == 0 {
				fault.Delay = c2sLive.delay
			}
			fault.Jitter = s2cLive.jitter
			if fault.Jitter == 0 {
				fault.Jitter = c2sLive.jitter
			}
			if s2cLive.tailRate > 0 && s2cLive.tailDelay > 0 {
				fault.TailRate = s2cLive.tailRate
				fault.TailDelay = s2cLive.tailDelay
			} else if c2sLive.tailRate > 0 && c2sLive.tailDelay > 0 {
				fault.TailRate = c2sLive.tailRate
				fault.TailDelay = c2sLive.tailDelay
			} else {
				fault.TailRate = 0
				fault.TailDelay = 0
			}
			fault.Bandwidth = s2cLive.bandwidth
			if fault.Bandwidth == 0 {
				fault.Bandwidth = c2sLive.bandwidth
			}
			clampSummaryTiming(&fault)
		}
		st.srvConn.initAcceptedFault(fault, true)
		return fault
	}

	// At least one directional link override was active at dial time: place
	// each direction's one-shot faults on its own pipeHalf independently of
	// whether the reverse direction is also configured.
	fC2S := drawStreamFault(splitMix64(seed^0x4332535f4f4e4553), clientIdx, oneC2SCfg)
	fS2C := drawStreamFault(splitMix64(seed^0x5332435f4f4e4553), clientIdx, oneS2CCfg)

	c2sPhys := linkPhysFromConfig(liveC2SCfg)
	if c2sPhys == linkPhysFromConfig(oneC2SCfg) {
		st.cliToSrv.initLinkPhysFromDrawn(c2sPhys, fC2S.Delay, fC2S.Jitter, fC2S.TailDelay, fC2S.Seed)
	} else {
		st.cliToSrv.initLinkRNG(fC2S.Seed)
		live := st.cliToSrv.setLinkPhys(c2sPhys, true)
		fC2S.Delay = live.delay
		fC2S.Jitter = live.jitter
		fC2S.TailRate = live.tailRate
		fC2S.TailDelay = live.tailDelay
		fC2S.Bandwidth = live.bandwidth
	}
	st.cliToSrv.setLinkOneShot(fC2S.MaxSegment, fC2S.DisconnectAfterBytes, fC2S.ResetOnDisconnect)

	s2cPhys := linkPhysFromConfig(liveS2CCfg)
	if s2cPhys == linkPhysFromConfig(oneS2CCfg) {
		st.srvToCli.initLinkPhysFromDrawn(s2cPhys, fS2C.Delay, fS2C.Jitter, fS2C.TailDelay, fS2C.Seed)
	} else {
		st.srvToCli.initLinkRNG(fS2C.Seed)
		live := st.srvToCli.setLinkPhys(s2cPhys, true)
		fS2C.Delay = live.delay
		fS2C.Jitter = live.jitter
		fS2C.TailRate = live.tailRate
		fS2C.TailDelay = live.tailDelay
		fS2C.Bandwidth = live.bandwidth
	}
	st.srvToCli.setLinkOneShot(fS2C.MaxSegment, fS2C.DisconnectAfterBytes, fS2C.ResetOnDisconnect)

	var summary StreamFault
	switch {
	case fS2C.active() && !fC2S.active():
		summary = fS2C
		summary.Direction = DirOutbound
	case fC2S.active() && !fS2C.active():
		summary = fC2S
		summary.Direction = DirInbound
	default:
		summary = fS2C
		if summary.Delay == 0 {
			summary.Delay = fC2S.Delay
		}
		if summary.Jitter == 0 {
			summary.Jitter = fC2S.Jitter
		}
		if summary.TailRate == 0 || summary.TailDelay == 0 {
			summary.TailRate = fC2S.TailRate
			summary.TailDelay = fC2S.TailDelay
		}
		if summary.Bandwidth == 0 {
			summary.Bandwidth = fC2S.Bandwidth
		}
		if summary.MaxSegment == 0 {
			summary.MaxSegment = fC2S.MaxSegment
		}
		if summary.DisconnectAfterBytes == 0 {
			summary.DisconnectAfterBytes = fC2S.DisconnectAfterBytes
			summary.ResetOnDisconnect = fC2S.ResetOnDisconnect
		} else if fC2S.ResetOnDisconnect {
			summary.ResetOnDisconnect = true
		}
		summary.Direction = DirBoth
		clampSummaryTiming(&summary)
	}
	// Store summary for Fault() inspection without double-applying endpoint
	// one-shot rules that already live on each pipeHalf.
	first, second := st.srvConn.lockHalves()
	st.srvConn.epFault = summary
	second.mu.Unlock()
	first.mu.Unlock()
	return summary
}

func (l *StreamListener) acceptFromNet() (net.Conn, error) {
	n := l.net
	for {
		n.mu.Lock()
		if n.closed || l.isClosed() {
			n.mu.Unlock()
			return nil, net.ErrClosed
		}
		dl := l.acceptDeadline
		if !dl.IsZero() && !time.Now().Before(dl) {
			n.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: cloneTCPAddr(l.tcpAddr), Err: os.ErrDeadlineExceeded}
		}
		for i, pd := range l.pending {
			if pd.ended() {
				continue
			}
			if !n.isBlockedLocked(pd.cliAP, pd.srvAP) && !n.isBlockedLocked(pd.srvAP, pd.cliAP) {
				l.pending = slices.Delete(l.pending, i, i+1)
				pd.claimed = true
				st := n.streams[pd.srvConn]
				var client netip.AddrPort
				if st != nil {
					client = st.dialedAP
				}
				hook, seq, clientSeq, clientIdx, baseCfg := l.prepareAcceptedMeta(client, n.onAccept, false)
				var fault StreamFault
				if st != nil {
					fault = applyNetAcceptedFaults(n, st, hashAddrPort(l.seed, client), clientIdx, baseCfg)
				} else {
					fault = drawStreamFault(hashAddrPort(l.seed, client), clientIdx, baseCfg)
					pd.srvConn.initAcceptedFault(fault, false)
				}
				if hook != nil {
					info := ConnInfo{
						Seq:        seq,
						ClientSeq:  clientSeq,
						ClientAddr: pd.srvConn.RemoteAddr(),
						ServerAddr: pd.srvConn.LocalAddr(),
						Conn:       pd.srvConn,
					}
					n.mu.Unlock()
					fault = runOnAcceptHook(hook, info, pd.accepted)
					n.mu.Lock()
				}
				l.recordAcceptedFault(fault)
				if st != nil {
					st.accepted = true
				}
				n.streamStats.Dialed++
				addAcceptedStreamStats(&n.streamStats, fault)
				close(pd.accepted)
				n.mu.Unlock()
				return pd.srvConn, nil
			}
		}
		acceptWake := l.acceptWake
		partWake := n.partWake
		lnClosed := l.pipe.closed
		netClosed := n.closedCh
		n.mu.Unlock()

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
		case <-acceptWake:
			if timer != nil {
				timer.Stop()
			}
		case <-partWake:
			if timer != nil {
				timer.Stop()
			}
		case <-lnClosed:
			if timer != nil {
				timer.Stop()
			}
			return nil, net.ErrClosed
		case <-netClosed:
			if timer != nil {
				timer.Stop()
			}
			return nil, net.ErrClosed
		case <-timerC:
		}
	}
}

func applyStreamBufferSize(pipe *PipeListener, readBufSize int) {
	if readBufSize == 0 {
		pipe.SetReadBufferSize(DefaultPipeBufferSize)
		return
	}
	pipe.SetReadBufferSize(readBufSize)
}

func (l *StreamListener) isClosed() bool {
	select {
	case <-l.pipe.closed:
		return true
	default:
		return false
	}
}

// SetConfig updates the [StreamConfig] for future connections. On a [Net],
// continuous physical link parameters (delay, jitter, tail latency, bandwidth,
// and read buffer size) also update live on active streams without resetting
// one-shot per-connection segmentation or disconnect counters. It panics if cfg
// is invalid.
func (l *StreamListener) SetConfig(cfg StreamConfig) {
	validateStreamConfig(cfg)
	if l.net != nil {
		l.net.mu.Lock()
		l.setConfigValidated(cfg)
		l.net.syncActiveStreamsLocked()
		l.net.mu.Unlock()
		return
	}
	l.setConfigValidated(cfg)
}

func (l *StreamListener) setConfigValidated(cfg StreamConfig) {
	l.mu.Lock()
	l.cfg = cfg
	applyStreamBufferSize(l.pipe, cfg.ReadBufferSize)
	l.mu.Unlock()
}

// Config returns the listener's active [StreamConfig].
func (l *StreamListener) Config() StreamConfig {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cfg
}

// SetOnAccept installs a hook invoked by [StreamListener.Accept] for each
// accepted connection on l, overriding [Net.SetOnAccept] on a [Net]-bound
// listener. The hook runs outside l's and n's locks with the accepted
// [*StreamConn] initialized to the drawn [StreamFault]. Passing nil clears the
// listener hook, falling back to [Net.SetOnAccept] if set. SetOnAccept is a
// no-op once l is closed. On a [Net]-bound listener, the hook must not wait for
// the matching dial call to return, because that dial waits for the hook to
// finish.
func (l *StreamListener) SetOnAccept(fn func(ConnInfo)) {
	l.mu.Lock()
	if !l.isClosed() {
		l.onAccept = fn
	}
	l.mu.Unlock()
}

// Stats returns a snapshot of connection and fault counters on l.
func (l *StreamListener) Stats() StreamStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

// Faults returns a copy of the [StreamFault] values recorded for accepted
// connections in recording order. When a [Net.SetOnAccept] or
// [StreamListener.SetOnAccept] hook is active, each entry records the
// snapshot of [StreamConn.Fault] taken after the hook returns; concurrent
// [StreamListener.Accept] calls can record entries in a different order from
// callback returns.
func (l *StreamListener) Faults() []StreamFault {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]StreamFault, len(l.faults))
	copy(out, l.faults)
	return out
}

// DialContext connects to l, or to address across l's parent [Net] when l is
// bound on a [Net] and address is non-empty. When l is bound on a [Net],
// supported network values are "", "pipe", "tcp", "tcp4", and "tcp6";
// DialContext routes through [Net.DialContext] so virtual addresses, name
// resolution, and partition rules apply, and it returns [net.ErrClosed] once l
// is closed. When l is standalone, DialContext pairs directly over the
// underlying [PipeListener].
func (l *StreamListener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if l.net != nil {
		if ctx == nil {
			panic("wiretest: nil Context")
		}
		dialNet := "tcp"
		switch network {
		case "", "pipe":
		case "tcp", "tcp4", "tcp6":
			dialNet = network
		default:
			return nil, &net.OpError{Op: "dial", Net: network, Err: net.UnknownNetworkError(network)}
		}
		if l.isClosed() {
			return nil, &net.OpError{Op: "dial", Net: dialNet, Err: net.ErrClosed}
		}
		target := l.tcpAddr.String()
		if address != "" {
			target = address
		}
		return l.net.DialContext(ctx, dialNet, target)
	}
	return l.pipe.DialContext(ctx, network, address)
}

// Accept waits for an inbound connection and returns the accepted
// [*StreamConn] initialized with a deterministic [StreamFault] drawn from the
// listener seed. On a [Net], the draw also uses the local address the client
// dialed from, with port 0 for an allocated port, and how many connections l
// already accepted from that address. On a standalone listener, the draw uses
// the number of connections accepted so far. Concurrent Accept calls can swap
// the faults of consecutive connections. If a [StreamListener.SetOnAccept] or
// [Net.SetOnAccept] hook applies, Accept calls the hook outside internal locks
// with the [*StreamConn] and records [StreamConn.Fault] when the hook returns
// (closing the connection and skipping stats if the hook panics).
func (l *StreamListener) Accept() (net.Conn, error) {
	if l.net != nil {
		return l.acceptFromNet()
	}
	if !l.beginStandaloneAccept() {
		return nil, net.ErrClosed
	}
	sc, accepted, err := l.pipe.acceptClaim()
	if err != nil {
		l.finishStandaloneAccept()
		return nil, err
	}
	hook, seq, clientSeq, clientIdx, baseCfg := l.prepareAcceptedMeta(netip.AddrPort{}, nil, true)
	fault := drawStreamFault(l.seed, clientIdx, baseCfg)
	sc.initAcceptedFault(fault, false)
	if hook != nil {
		info := ConnInfo{
			Seq:        seq,
			ClientSeq:  clientSeq,
			ClientAddr: sc.RemoteAddr(),
			ServerAddr: sc.LocalAddr(),
			Conn:       sc,
		}
		fault = runOnAcceptHook(hook, info, accepted)
	}
	l.recordAcceptedFault(fault)
	close(accepted)
	return sc, nil
}

// Close closes l and, when bound on a [Net], unregisters its TCP address so the
// port can be rebound. Close is idempotent.
func (l *StreamListener) Close() error {
	var err error
	if l.net != nil {
		l.net.mu.Lock()
		l.net.unregisterListenerLocked(l)
		err = l.pipe.Close()
		l.mu.Lock()
		l.onAccept = nil
		l.mu.Unlock()
		l.net.mu.Unlock()
		return err
	}
	err = l.pipe.Close()
	l.mu.Lock()
	if l.acceptInFlight == 0 {
		l.onAccept = nil
	}
	l.mu.Unlock()
	return err
}

// SetDeadline sets the deadline associated with the listener. A zero time value
// disables the deadline. For a standalone listener it forwards to the
// underlying [PipeListener]. After [StreamListener.Close] or [Net.Close], it
// returns [net.ErrClosed].
func (l *StreamListener) SetDeadline(t time.Time) error {
	if l.net == nil {
		return l.pipe.SetDeadline(t)
	}
	n := l.net
	n.mu.Lock()
	if n.closed || l.isClosed() {
		n.mu.Unlock()
		return net.ErrClosed
	}
	l.acceptDeadline = t
	notifyChan(&l.acceptWake)
	n.mu.Unlock()
	return nil
}

// Addr returns a cloned [*net.TCPAddr] when bound on a [Net], or the underlying
// pipe address for a standalone listener.
func (l *StreamListener) Addr() net.Addr {
	if l.tcpAddr != nil {
		return cloneTCPAddr(l.tcpAddr)
	}
	return l.pipe.Addr()
}

func drawDurationInclusive(rng *rand.Rand, maxVal time.Duration) time.Duration {
	if maxVal <= 0 {
		return 0
	}
	if maxVal == math.MaxInt64 {
		return time.Duration(rng.Uint64() & math.MaxInt64)
	}
	return time.Duration(rng.Int64N(int64(maxVal) + 1))
}

func drawStreamFault(seed, connSeq uint64, cfg StreamConfig) StreamFault {
	rng := rand.New(rand.NewPCG(seed, connSeq))

	minD := cfg.MinDelay
	maxD := max(cfg.MaxDelay, minD)
	delay := minD
	if span := maxD - minD; span > 0 {
		delay += drawDurationInclusive(rng, span)
	}

	var jitter time.Duration
	if cfg.MaxJitter > 0 {
		jitter = drawDurationInclusive(rng, cfg.MaxJitter)
		if jitter > 0 && delay > math.MaxInt64-(jitter-1) {
			jitter = 0
		}
	}

	tailDelay := cfg.TailDelay
	if cfg.TailRate > 0 && tailDelay > 0 {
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

	var maxSeg int
	if cfg.MaxSegment > 0 {
		minSeg := max(cfg.MinSegment, 1)
		if cfg.MaxSegment > minSeg {
			maxSeg = minSeg + rng.IntN(cfg.MaxSegment-minSeg+1)
		} else {
			maxSeg = minSeg
		}
	} else if cfg.MinSegment > 0 {
		maxSeg = cfg.MinSegment
	}

	var discBytes int64
	var resetOnDisc bool
	if cfg.DisconnectRate > 0 && rng.Float64() < cfg.DisconnectRate {
		minB := max(cfg.MinDisconnectByte, 1)
		maxB := max(cfg.MaxDisconnectByte, minB)
		if span := maxB - minB; span > 0 {
			discBytes = minB + rng.Int64N(span+1)
		} else {
			discBytes = minB
		}
		if cfg.ResetRate > 0 && rng.Float64() < cfg.ResetRate {
			resetOnDisc = true
		}
	}

	return StreamFault{
		Delay:                delay,
		Jitter:               jitter,
		TailRate:             cfg.TailRate,
		TailDelay:            tailDelay,
		Bandwidth:            cfg.Bandwidth,
		MaxSegment:           maxSeg,
		DisconnectAfterBytes: discBytes,
		ResetOnDisconnect:    resetOnDisc,
		Direction:            DirBoth,
		Seed:                 rng.Uint64(),
	}
}

type addrFamily uint8

const (
	famAny addrFamily = iota
	fam4
	fam6
)

func parseNetFamily(network, prefix string) (addrFamily, bool) {
	switch network {
	case prefix:
		return famAny, true
	case prefix + "4":
		return fam4, true
	case prefix + "6":
		return fam6, true
	default:
		return 0, false
	}
}

func defaultLoopbackFor(remIP netip.Addr) netip.Addr {
	if remIP.Is6() {
		return ipv6Loopback
	}
	return ipv4Loopback
}

func parseVirtualHostPort(address string, fam addrFamily, allowZeroPort, preferV6Default bool) (netip.Addr, int, error) {
	if address == "" {
		if !allowZeroPort {
			return netip.Addr{}, 0, net.InvalidAddrError("missing address")
		}
		address = ":0"
	}
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return netip.Addr{}, 0, err
	}
	var port int
	if portStr == "" {
		if !allowZeroPort {
			return netip.Addr{}, 0, net.InvalidAddrError("missing port")
		}
		port = 0
	} else {
		port, err = strconv.Atoi(portStr)
		if err != nil || port < 0 || port > 65535 || (!allowZeroPort && port == 0) {
			return netip.Addr{}, 0, net.InvalidAddrError("invalid port")
		}
	}

	useV6Default := fam == fam6 || (fam == famAny && preferV6Default)
	if host == "" || strings.EqualFold(host, "localhost") {
		if useV6Default {
			return ipv6Loopback, port, nil
		}
		return ipv4Loopback, port, nil
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, 0, err
	}
	ip = ip.WithZone("").Unmap()
	if fam == fam4 && ip.Is6() {
		return netip.Addr{}, 0, net.InvalidAddrError("non-IPv4 address")
	}
	if fam == fam6 && ip.Is4() {
		return netip.Addr{}, 0, net.InvalidAddrError("non-IPv6 address")
	}
	if ip.IsUnspecified() {
		return defaultLoopbackFor(ip), port, nil
	}
	return ip, port, nil
}

func parseLocalDialAddr(address string, fam addrFamily, preferV6Default bool) (netip.Addr, int, addrFamily, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return netip.Addr{}, 0, fam, err
	}
	var port int
	if portStr != "" {
		port, err = strconv.Atoi(portStr)
		if err != nil || port < 0 || port > 65535 {
			return netip.Addr{}, 0, fam, net.InvalidAddrError("invalid port")
		}
	}

	useV6Default := fam == fam6 || (fam == famAny && preferV6Default)
	if host == "" || strings.EqualFold(host, "localhost") {
		if useV6Default {
			return ipv6Loopback, port, fam, nil
		}
		return ipv4Loopback, port, fam, nil
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, 0, fam, err
	}
	ip = ip.WithZone("").Unmap()
	if fam == fam4 && ip.Is6() {
		return netip.Addr{}, 0, fam, net.InvalidAddrError("non-IPv4 address")
	}
	if fam == fam6 && ip.Is4() {
		return netip.Addr{}, 0, fam, net.InvalidAddrError("non-IPv6 address")
	}
	if ip.Is6() {
		if ip.IsUnspecified() {
			return ipv6Loopback, port, fam6, nil
		}
		return ip, port, fam6, nil
	}
	if ip.IsUnspecified() {
		return ipv4Loopback, port, fam4, nil
	}
	return ip, port, fam4, nil
}

func resolvePacketDestAddrPort(addr net.Addr, senderIs6 bool) (netip.AddrPort, bool) {
	if addr == nil {
		return netip.AddrPort{}, false
	}
	fam := fam4
	if senderIs6 {
		fam = fam6
	}
	if u, ok := addr.(*net.UDPAddr); ok {
		if u == nil || u.Port <= 0 || u.Port > 65535 {
			return netip.AddrPort{}, false
		}
		if len(u.IP) == 0 {
			if senderIs6 {
				return netip.AddrPortFrom(ipv6Loopback, uint16(u.Port)), true
			}
			return netip.AddrPortFrom(ipv4Loopback, uint16(u.Port)), true
		}
		ip, ok := netip.AddrFromSlice(u.IP)
		if !ok {
			return netip.AddrPort{}, false
		}
		ip = ip.WithZone("").Unmap()
		if ip.IsUnspecified() {
			if ip.Is6() != senderIs6 {
				return netip.AddrPort{}, false
			}
			if senderIs6 {
				return netip.AddrPortFrom(ipv6Loopback, uint16(u.Port)), true
			}
			return netip.AddrPortFrom(ipv4Loopback, uint16(u.Port)), true
		}
		if ip.Is6() != senderIs6 {
			return netip.AddrPort{}, false
		}
		return netip.AddrPortFrom(ip, uint16(u.Port)), true
	}
	ip, port, err := parseVirtualHostPort(addr.String(), fam, false, senderIs6)
	if err != nil {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(ip, uint16(port)), true
}

func mustLinkKey(method string, from, to net.Addr) linkKey {
	fromSel, ok1 := parseAddrSelector(from)
	toSel, ok2 := parseAddrSelector(to)
	if !ok1 || !ok2 {
		panic(fmt.Sprintf("wiretest: %s requires valid addresses, got (%v, %v)", method, from, to))
	}
	return linkKey{from: fromSel, to: toSel}
}

func parseAddrSelector(addr net.Addr) (netip.AddrPort, bool) {
	if addr == nil {
		return netip.AddrPort{}, false
	}
	switch a := addr.(type) {
	case *net.UDPAddr:
		if a == nil {
			return netip.AddrPort{}, false
		}
		return selectorFromIPPort(a.IP, a.Port)
	case *net.TCPAddr:
		if a == nil {
			return netip.AddrPort{}, false
		}
		return selectorFromIPPort(a.IP, a.Port)
	case *net.IPAddr:
		if a == nil {
			return netip.AddrPort{}, false
		}
		return selectorFromIPPort(a.IP, 0)
	case pipeAddr:
		return netip.AddrPort{}, false
	default:
		s := addr.String()
		if host, portStr, err := net.SplitHostPort(s); err == nil {
			port, err := strconv.Atoi(portStr)
			if err != nil || port < 0 || port > 65535 {
				return netip.AddrPort{}, false
			}
			if host == "" {
				if port == 0 {
					return netip.AddrPort{}, false
				}
				return netip.AddrPortFrom(ipv4Loopback, uint16(port)), true
			}
			if strings.EqualFold(host, "localhost") {
				return netip.AddrPortFrom(ipv4Loopback, uint16(port)), true
			}
			ip, err := netip.ParseAddr(host)
			if err != nil {
				return netip.AddrPort{}, false
			}
			ip = ip.WithZone("").Unmap()
			if ip.IsUnspecified() {
				if port == 0 {
					return netip.AddrPort{}, false
				}
				return netip.AddrPortFrom(defaultLoopbackFor(ip), uint16(port)), true
			}
			return netip.AddrPortFrom(ip, uint16(port)), true
		}
		if strings.EqualFold(s, "localhost") {
			return netip.AddrPortFrom(ipv4Loopback, 0), true
		}
		ip, err := netip.ParseAddr(s)
		if err != nil {
			return netip.AddrPort{}, false
		}
		ip = ip.WithZone("").Unmap()
		if ip.IsUnspecified() {
			return netip.AddrPort{}, false
		}
		return netip.AddrPortFrom(ip, 0), true
	}
}

func selectorFromIPPort(rawIP net.IP, port int) (netip.AddrPort, bool) {
	if port < 0 || port > 65535 {
		return netip.AddrPort{}, false
	}
	if len(rawIP) == 0 {
		if port == 0 {
			return netip.AddrPort{}, false
		}
		return netip.AddrPortFrom(ipv4Loopback, uint16(port)), true
	}
	ip, ok := netip.AddrFromSlice(rawIP)
	if !ok {
		return netip.AddrPort{}, false
	}
	ip = ip.WithZone("").Unmap()
	if ip.IsUnspecified() {
		if port == 0 {
			return netip.AddrPort{}, false
		}
		return netip.AddrPortFrom(defaultLoopbackFor(ip), uint16(port)), true
	}
	return netip.AddrPortFrom(ip, uint16(port)), true
}

func tcpAddrFromAddrPort(ap netip.AddrPort) *net.TCPAddr {
	return &net.TCPAddr{
		IP:   netIPFromAddr(ap.Addr()),
		Port: int(ap.Port()),
	}
}

func udpAddrFromAddrPort(ap netip.AddrPort) *net.UDPAddr {
	return &net.UDPAddr{
		IP:   netIPFromAddr(ap.Addr()),
		Port: int(ap.Port()),
	}
}

func netIPFromAddr(addr netip.Addr) net.IP {
	if addr.Is4() {
		a4 := addr.As4()
		return net.IPv4(a4[0], a4[1], a4[2], a4[3]).To4()
	}
	a16 := addr.As16()
	return append(net.IP(nil), a16[:]...)
}

func cloneUDPAddrIfNonNil(addr *net.UDPAddr) net.Addr {
	if addr == nil {
		return nil
	}
	return cloneUDPAddr(addr)
}
