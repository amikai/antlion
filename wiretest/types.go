package wiretest

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"time"

	"github.com/amikai/testkit/wiretest/internal/streamctl"
)

// ErrDisconnected is returned when a connection is torn down by an injected
// disconnect, CutAfterBytes limit, or DropClose/DropReset fault.
var ErrDisconnected = streamctl.ErrDisconnected

// DefaultPacketQueueCap is the per-endpoint UDP receive queue capacity in
// datagrams when [PacketConfig.QueueCap] is zero.
const DefaultPacketQueueCap = 128

// DefaultTCPBacklog is the default bounded accept queue depth for a
// [StreamListener] when [StreamConfig.Backlog] is zero.
const DefaultTCPBacklog = 128

// Direction selects which side of a connection a fault or cut applies to.
type Direction uint8

const (
	// DirBoth applies to both inbound reads and outbound writes.
	DirBoth Direction = iota
	// DirInbound applies only to inbound reads.
	DirInbound
	// DirOutbound applies only to outbound writes.
	DirOutbound
)

func (d Direction) includesRead() bool  { return d == DirBoth || d == DirInbound }
func (d Direction) includesWrite() bool { return d == DirBoth || d == DirOutbound }

func validateDirection(d Direction) {
	if d > DirOutbound {
		panic(fmt.Sprintf("wiretest: invalid Direction(%d)", uint8(d)))
	}
}

// DropAction controls what happens on the next non-empty Read or Write after
// [StreamConn.DropNext] (or wrap.Conn.DropNext).
type DropAction uint8

const (
	// DropNone clears any pending one-shot drop.
	DropNone DropAction = iota
	// DropSilent discards the transfer without closing the connection.
	DropSilent
	// DropClose disconnects cleanly (io.EOF on Read, ErrDisconnected on Write).
	DropClose
	// DropReset aborts the connection (ECONNRESET on Read, ErrDisconnected on Write).
	DropReset
)

func validateDropAction(a DropAction) {
	if a > DropReset {
		panic(fmt.Sprintf("wiretest: invalid DropAction(%d)", uint8(a)))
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

// StreamStats records TCP dial, accept, timeout, and fault counters.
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

// PacketInfo describes an outbound UDP datagram passed to a [PacketPolicy].
// During PreFanout, To is the destination address requested by WriteTo (which
// may be a broadcast or multicast address) and Seq is 0. During PostFanout, To
// is a concrete resolved endpoint and Seq is 1-based per directed (From, To)
// link. Data is a detached copy of the caller's send buffer.
type PacketInfo struct {
	From netip.AddrPort
	To   netip.AddrPort
	Seq  uint64
	Data []byte
}

// PacketAction describes the fault decision returned by a [PacketPolicy] hook.
// Its zero value passes the datagram through unchanged.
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

// Drop discards the datagram (overrides other fields and Hold rules).
func (a PacketAction) Drop() PacketAction {
	a.drop = true
	return a
}

// Hold stalls the datagram until released via [Net.Release] or [Net.ReleaseAll].
func (a PacketAction) Hold() PacketAction {
	a.hold = true
	return a
}

// Delay overrides the datagram's flight delay to d. Panics if d < 0.
func (a PacketAction) Delay(d time.Duration) PacketAction {
	if d < 0 {
		panic("wiretest: negative PacketAction.Delay")
	}
	a.hasDelay = true
	a.delay = d
	return a
}

// Truncate truncates the payload to at most maxBytes. Panics if maxBytes < 0.
func (a PacketAction) Truncate(maxBytes int) PacketAction {
	if maxBytes < 0 {
		panic("wiretest: negative PacketAction.Truncate")
	}
	a.hasTrunc = true
	a.truncTo = maxBytes
	return a
}

// Corrupt XORs payload byte byteIndex with xorMask. Panics if byteIndex < 0.
func (a PacketAction) Corrupt(byteIndex int, xorMask byte) PacketAction {
	if byteIndex < 0 {
		panic("wiretest: negative PacketAction.Corrupt index")
	}
	a.hasCorrupt = true
	a.corruptIdx = byteIndex
	a.corruptXOR = xorMask
	return a
}

// Replace substitutes a copy of data as the datagram payload.
func (a PacketAction) Replace(data []byte) PacketAction {
	a.hasReplace = true
	a.replace = append([]byte(nil), data...)
	return a
}

// Duplicate delivers an extra copy delayed by extraDelay. Panics if extraDelay < 0.
func (a PacketAction) Duplicate(extraDelay time.Duration) PacketAction {
	if extraDelay < 0 {
		panic("wiretest: negative PacketAction.Duplicate delay")
	}
	a.hasDup = true
	a.dupDelay = extraDelay
	return a
}

func (a PacketAction) isExplicit() bool {
	return a.drop || a.hold || a.hasDelay || a.hasTrunc || a.hasCorrupt || a.hasReplace || a.hasDup
}

func mergePacketAction(dst, src PacketAction) PacketAction {
	if src.drop {
		dst.drop = true
	}
	if src.hold {
		dst.hold = true
	}
	if src.hasDelay {
		dst.hasDelay = true
		dst.delay = src.delay
	}
	if src.hasTrunc {
		dst.hasTrunc = true
		dst.truncTo = src.truncTo
	}
	if src.hasCorrupt {
		dst.hasCorrupt = true
		dst.corruptIdx = src.corruptIdx
		dst.corruptXOR = src.corruptXOR
	}
	if src.hasReplace {
		dst.hasReplace = true
		dst.replace = src.replace
	}
	if src.hasDup {
		dst.hasDup = true
		dst.dupDelay = src.dupDelay
	}
	return dst
}

// PacketPolicy is the two-phase UDP policy seam invoked strictly outside
// Net.mu.
type PacketPolicy interface {
	// PreFanout runs once per WriteTo before broadcast/multicast fan-out.
	// Returning a non-nil err synchronously fails WriteTo with err (e.g.
	// syscall.EMSGSIZE).
	PreFanout(info PacketInfo) (PacketAction, error)
	// PostFanout runs once per resolved destination link (From -> To).
	// Returning stop == true short-circuits later policies in the chain.
	PostFanout(info PacketInfo) (action PacketAction, stop bool)
}

// ConnInfo describes a TCP connection passed to [ConnHook] callbacks or
// returned by [Net.ConnInfo].
type ConnInfo struct {
	Seq        uint64
	ClientSeq  uint64
	ClientAddr net.Addr
	ServerAddr net.Addr
	Conn       *StreamConn
}

// ConnHook is the TCP lifecycle hook seam invoked strictly outside Net.mu
// and StreamListener.mu.
type ConnHook struct {
	// OnHandshake runs when a handshake completes into the listener backlog,
	// before DialContext returns the client connection.
	OnHandshake func(ConnInfo)
	// OnAccept runs when Accept dequeues the connection, before Accept returns.
	OnAccept func(ConnInfo)
}

// ChunkPlan is returned by [StreamOutboundPolicy.PlanChunk] for one reserved
// outbound chunk.
type ChunkPlan struct {
	Size       int
	DeliverAt  time.Time
	Disconnect bool
	Reset      bool
}

// StreamOutboundPolicy is the per-direction outbound stream policy seam.
// It is invoked strictly outside core and Net locks, once per reserved chunk.
type StreamOutboundPolicy interface {
	PlanChunk(now time.Time, chunk []byte) ChunkPlan
}

// StreamReadSegmenter is an optional interface that a [StreamOutboundPolicy]
// may implement to cap the peer's per-Read chunk size to match outbound
// segmentation.
type StreamReadSegmenter interface {
	MaxReadSegment() int
}

// StreamLinkMeta identifies one directed stream half when creating an outbound
// policy via [Net.SetStreamPolicyFactory].
type StreamLinkMeta struct {
	From             netip.AddrPort
	To               netip.AddrPort
	DialedFrom       netip.AddrPort
	Seed             uint64
	IsClientToServer bool
}

// StreamPolicyFactory creates a [StreamOutboundPolicy] for each direction of a
// newly established TCP stream on [Net].
type StreamPolicyFactory func(meta StreamLinkMeta) StreamOutboundPolicy

// TraceKind identifies an event emitted to [Observer] callbacks.
type TraceKind uint8

const (
	TracePacketSent TraceKind = iota + 1
	TracePacketDelivered
	TracePacketDropped
	TracePacketQueueDropped
	TracePacketPartitioned
	TracePacketHeld
	TracePacketReleased
	TracePacketModified
	TracePacketDuplicated
	TraceConnDialed
	TraceConnEstablished
	TraceConnAccepted
	TraceConnReset
	TraceConnClosed
	TraceConnTimedOut
	TracePartitionChanged
	TraceHoldChanged
	TraceHostCrashed
	TraceHostPaused
)

// TraceEvent is the comparable event header delivered to [Observer.OnEvent].
// Seq is strictly monotonic and assigned under Net.mu before post-unlock
// batch dispatch.
type TraceEvent struct {
	Seq          uint64
	At           time.Time
	Kind         TraceKind
	From         netip.AddrPort
	To           netip.AddrPort
	PayloadLen   int
	SampledDelay time.Duration
	SerialDelay  time.Duration
	TotalDelay   time.Duration
	Reason       string
}

var _ = TraceEvent{} == TraceEvent{}

// Observer is the read-only observation tap invoked strictly outside
// Net.mu with a comparable TraceEvent header and a read-only borrowed payload
// slice (nil when not applicable). Copy payload if retaining past OnEvent.
type Observer interface {
	OnEvent(ev TraceEvent, payload []byte)
}

func cloneUDPAddr(addr *net.UDPAddr) *net.UDPAddr {
	if addr == nil {
		return nil
	}
	return &net.UDPAddr{
		IP:   append(net.IP(nil), addr.IP...),
		Port: addr.Port,
		Zone: addr.Zone,
	}
}

func netIPFromAddr(addr netip.Addr) net.IP {
	unmapped := addr.Unmap()
	if unmapped.Is4() {
		a4 := unmapped.As4()
		return net.IP(a4[:])
	}
	a16 := unmapped.As16()
	return net.IP(a16[:])
}

func normalizeBufferSize(size int) int {
	if size < 0 {
		return math.MaxInt
	}
	return size
}

func checkFaultRate(name string, r float64) {
	if math.IsNaN(r) || r < 0 || r > 1 {
		panic(fmt.Sprintf("wiretest: %s must be in [0, 1]", name))
	}
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func newPCG(seed, salt uint64) *rand.PCG {
	s1 := splitMix64(seed ^ salt)
	s2 := splitMix64(s1 ^ 0xd6e8feb86659fd93)
	return rand.NewPCG(s1, s2)
}

// rollProb draws a Bernoulli sample in [0, 1) using fixed 53-bit mantissa
// division over r.Uint64().
func rollProb(r *rand.PCG, p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	u := float64(r.Uint64()>>11) / (1 << 53)
	return u < p
}

// drawUint64Bound draws a uniform value in [0, bound) using unbiased
// rejection sampling over r.Uint64().
func drawUint64Bound(r *rand.PCG, bound uint64) uint64 {
	if bound <= 1 {
		return 0
	}
	limit := math.MaxUint64 - (math.MaxUint64 % bound)
	for {
		x := r.Uint64()
		if x < limit {
			return x % bound
		}
	}
}

func drawDurationInclusive(r *rand.PCG, minD, maxD time.Duration) time.Duration {
	if maxD <= minD {
		return minD
	}
	span := uint64(maxD - minD)
	if span == math.MaxUint64 {
		return minD + time.Duration(r.Uint64())
	}
	return minD + time.Duration(drawUint64Bound(r, span+1))
}

func drawIntInclusive(r *rand.PCG, minV, maxV int) int {
	if maxV <= minV {
		return minV
	}
	span := uint64(maxV - minV)
	return minV + int(drawUint64Bound(r, span+1))
}

func drawInt64Inclusive(r *rand.PCG, minV, maxV int64) int64 {
	if maxV <= minV {
		return minV
	}
	span := uint64(maxV) - uint64(minV)
	if span == math.MaxUint64 {
		return int64(uint64(minV) + r.Uint64())
	}
	return int64(uint64(minV) + drawUint64Bound(r, span+1))
}

func addDurationClamped(t time.Time, d time.Duration) time.Time {
	if d <= 0 {
		return t
	}
	maxT := time.Unix(1<<62-1, 999_999_999)
	if t.After(maxT.Add(-d)) {
		return maxT
	}
	return t.Add(d)
}

func serializationDuration(n int, bps int64) time.Duration {
	if n <= 0 || bps <= 0 {
		return 0
	}
	const maxDur = uint64(math.MaxInt64)
	if uint64(n) > maxDur/uint64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	num := uint64(n) * uint64(time.Second)
	d := num / uint64(bps)
	if num%uint64(bps) != 0 {
		d++
	}
	if d > maxDur {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}
