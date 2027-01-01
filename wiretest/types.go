package wiretest

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"time"

	"github.com/amikai/antlion/wiretest/internal/streamctl"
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
// [StreamConn.DropNext] or [FaultConn.DropNext].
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
	// Sent is the total number of outbound UDP datagrams accepted for routing.
	Sent uint64
	// Delivered is the number of datagrams enqueued into destination receive queues.
	Delivered uint64
	// Partitioned is the number of datagrams dropped by a partition, isolation, or host pause.
	Partitioned uint64
	// Held is the number of datagrams stalled in flight by a Hold rule or PacketAction.Hold.
	Held uint64
	// Released is the number of held datagrams scheduled for delivery by Release or ReleaseAll.
	Released uint64
	// Dropped is the total number of datagrams discarded by loss policies, hooks, or full queues.
	Dropped uint64
	// QueueDropped is the number of datagrams dropped because a receive queue was full (also counted in Dropped).
	QueueDropped uint64
	// Duplicated is the number of extra datagram copies created by DupRate or PacketAction.Duplicate.
	Duplicated uint64
	// Reordered is the number of non-duplicate datagrams delivered out of per-link send order.
	Reordered uint64
	// Truncated is the number of datagrams shortened by TruncateRate or PacketAction.
	Truncated uint64
	// Corrupted is the number of datagrams whose payload bytes were altered by CorruptRate or PacketAction.
	Corrupted uint64
}

// StreamStats records TCP dial, accept, timeout, and fault counters.
type StreamStats struct {
	// Accepted is the number of connections returned by StreamListener.Accept.
	Accepted uint64
	// Dialed is the number of connections that completed handshake into a listener backlog.
	Dialed uint64
	// Partitioned is the number of TCP dials that timed out while blocked by a partition, isolation, or host pause.
	Partitioned uint64
	// Held is the number of TCP dials that timed out while blocked solely by a Hold rule.
	Held uint64
	// SegmentedConns is the number of connections whose default client-to-server policy enabled segmentation.
	SegmentedConns uint64
	// DelayedConns is the number of connections whose default client-to-server policy enabled delay or bandwidth pacing.
	DelayedConns uint64
	// Disconnects is the number of connections torn down by an injected stream disconnect or drop-close/reset fault.
	Disconnects uint64
	// Resets is the subset of Disconnects that aborted the peer with syscall.ECONNRESET.
	Resets uint64
}

// PacketInfo describes an outbound UDP datagram passed to a [PacketPolicy].
// During PreFanout, To is the destination address requested by WriteTo (which
// may be a broadcast or multicast address) and Seq is 0. During PostFanout, To
// is a concrete resolved endpoint and Seq is 1-based per directed (From, To)
// link. Data is a detached copy of the caller's send buffer.
type PacketInfo struct {
	// From is the sender's resolved UDP address and port.
	From netip.AddrPort
	// To is the requested destination in PreFanout or the resolved target endpoint in PostFanout.
	To netip.AddrPort
	// Seq is 0 in PreFanout and a 1-based per-link datagram counter in PostFanout.
	Seq uint64
	// Data is a detached copy of the datagram payload as modified by earlier policies.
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

// PacketPolicy intercepts outbound UDP datagrams on a [Net] in two phases.
// Callbacks may safely call [Net] methods without deadlocking.
type PacketPolicy interface {
	// PreFanout runs once per WriteTo before broadcast or multicast fan-out.
	// Returning a non-nil err fails WriteTo synchronously with err (for example,
	// syscall.EMSGSIZE).
	PreFanout(info PacketInfo) (PacketAction, error)
	// PostFanout runs once per resolved destination link (From -> To).
	// Returning stop == true skips remaining policies in the chain for that copy.
	PostFanout(info PacketInfo) (action PacketAction, stop bool)
}

// ConnInfo describes a TCP connection passed to [ConnHook] callbacks or
// returned by [Net.ConnInfo].
type ConnInfo struct {
	// Seq is the 1-based switch-wide connection sequence number on Net.
	Seq uint64
	// ClientSeq is the 1-based connection count from the client address to this listener.
	ClientSeq uint64
	// ClientAddr is the client's TCP address.
	ClientAddr net.Addr
	// ServerAddr is the server listener's TCP address.
	ServerAddr net.Addr
	// Conn is the server-side StreamConn (or the queried endpoint in Net.ConnInfo).
	Conn *StreamConn
}

// ConnHook observes or configures TCP connections during handshake and accept.
// Callbacks may safely call [Net] and [StreamListener] methods without
// deadlocking.
type ConnHook struct {
	// OnHandshake runs when a handshake completes into the listener backlog,
	// before DialContext returns the client connection.
	OnHandshake func(ConnInfo)
	// OnAccept runs when Accept dequeues the connection, before Accept returns.
	OnAccept func(ConnInfo)
}

// ChunkPlan describes how an outbound [StreamConn] write chunk is delivered by
// a [StreamOutboundPolicy].
type ChunkPlan struct {
	// Size is the number of bytes from chunk to send in this segment (clamped to len(chunk)).
	Size int
	// DeliverAt is the timestamp at which the chunk becomes readable by the peer.
	DeliverAt time.Time
	// Disconnect tears down the connection after committing Size bytes.
	Disconnect bool
	// Reset aborts the peer with syscall.ECONNRESET instead of io.EOF when Disconnect is true.
	Reset bool
}

// StreamOutboundPolicy schedules per-chunk segmentation, delivery time, and
// disconnects for one direction of a TCP stream on [Net]. Callbacks may safely
// call [Net] and [StreamConn] methods without deadlocking.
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
	// From is the sender's resolved TCP address and port.
	From netip.AddrPort
	// To is the receiver's resolved TCP address and port.
	To netip.AddrPort
	// DialedFrom is the client address requested before ephemeral port allocation.
	DialedFrom netip.AddrPort
	// Seed is a deterministic per-direction seed derived from the Net seed and connection count.
	Seed uint64
	// IsClientToServer reports whether this half carries client-to-server writes.
	IsClientToServer bool
}

// StreamPolicyFactory creates a [StreamOutboundPolicy] for each direction of a
// newly established TCP stream on [Net]. Returning nil selects the built-in
// [StreamConfig] policy for that direction.
type StreamPolicyFactory func(meta StreamLinkMeta) StreamOutboundPolicy

// TraceKind identifies an event emitted to [Observer] callbacks.
type TraceKind uint8

const (
	// TracePacketSent records an outbound UDP datagram accepted for delivery or drop on a link.
	TracePacketSent TraceKind = iota + 1
	// TracePacketDelivered records a UDP datagram enqueued at its destination endpoint.
	TracePacketDelivered
	// TracePacketDropped records a UDP datagram discarded by a loss policy or PacketAction.Drop.
	TracePacketDropped
	// TracePacketQueueDropped records a UDP datagram dropped because the destination receive queue was full.
	TracePacketQueueDropped
	// TracePacketPartitioned records a UDP datagram blocked by a partition, isolation, or host pause.
	TracePacketPartitioned
	// TracePacketHeld records a UDP datagram captured in flight by a Hold rule or PacketAction.Hold.
	TracePacketHeld
	// TracePacketReleased records a held UDP datagram released for delivery.
	TracePacketReleased
	// TracePacketModified records a UDP datagram truncated, corrupted, or replaced before delivery.
	TracePacketModified
	// TracePacketDuplicated records an extra copy scheduled for a duplicated UDP datagram.
	TracePacketDuplicated
	// TraceConnDialed records a TCP dial entering handshake setup.
	TraceConnDialed
	// TraceConnEstablished records a TCP connection completing handshake into the listener backlog.
	TraceConnEstablished
	// TraceConnAccepted records a TCP connection dequeued by StreamListener.Accept.
	TraceConnAccepted
	// TraceConnReset records a TCP connection aborted with RST (reset, disconnect, host crash, or heal-reset).
	TraceConnReset
	// TraceConnDisconnected records a per-endpoint clean TCP disconnect without RST.
	TraceConnDisconnected
	// TraceConnClosed records terminal TCP stream removal after all four halves close.
	TraceConnClosed
	// TraceConnTimedOut records a TCP connection aborted locally by BlackholeTimeout or keep-alive failure.
	TraceConnTimedOut
	// TracePartitionChanged records a partition, isolation, rejoin, or heal topology update.
	TracePartitionChanged
	// TraceHoldChanged records a Hold, Release, or ReleaseAll topology update.
	TraceHoldChanged
	// TraceHostCrashed records a Host.Crash event.
	TraceHostCrashed
	// TraceHostPaused records a Host.Pause or Host.Resume event.
	TraceHostPaused
)

// String returns a short machine-readable label for k.
func (k TraceKind) String() string {
	switch k {
	case TracePacketSent:
		return "sent"
	case TracePacketDelivered:
		return "deliver"
	case TracePacketDropped:
		return "drop"
	case TracePacketQueueDropped:
		return "queue-drop"
	case TracePacketPartitioned:
		return "partition"
	case TracePacketHeld:
		return "hold"
	case TracePacketReleased:
		return "release"
	case TracePacketModified:
		return "modify"
	case TracePacketDuplicated:
		return "dup"
	case TraceConnDialed:
		return "dial"
	case TraceConnEstablished:
		return "established"
	case TraceConnAccepted:
		return "accept"
	case TraceConnDisconnected:
		return "disconnect"
	case TraceConnReset:
		return "rst"
	case TraceConnClosed:
		return "close"
	case TraceConnTimedOut:
		return "timeout"
	case TracePartitionChanged:
		return "partition-changed"
	case TraceHoldChanged:
		return "hold-changed"
	case TraceHostCrashed:
		return "host-crashed"
	case TraceHostPaused:
		return "host-paused"
	default:
		return fmt.Sprintf("kind-%d", k)
	}
}

// TraceEvent is a comparable event header delivered to [Observer.OnEvent].
type TraceEvent struct {
	// Seq is a strictly increasing 1-based sequence number across all events emitted by Net.
	Seq uint64
	// ConnSeq is the 1-based connection sequence number matching [ConnInfo.Seq] on TraceConn events, or 0 on packet and topology events.
	ConnSeq uint64
	// At is the virtual or wall-clock timestamp when the event occurred.
	At time.Time
	// Kind classifies the packet, connection, or topology event.
	Kind TraceKind
	// From is the source endpoint or selector associated with the event, when applicable.
	From netip.AddrPort
	// To is the destination endpoint or selector associated with the event, when applicable.
	To netip.AddrPort
	// PayloadLen is the byte length of the associated packet payload, or 0 for non-packet events.
	PayloadLen int
	// SampledDelay is the sampled propagation delay for packet events.
	SampledDelay time.Duration
	// TotalDelay is the total flight delay applied to released or delivered packets.
	TotalDelay time.Duration
	// Reason is a short machine-readable tag describing why the event occurred (for example, "drop" or "crash").
	Reason string
}

var _ = TraceEvent{} == TraceEvent{}

// Observer receives network trace events registered via [Net.AddObserver].
// Events are delivered strictly in ascending [TraceEvent.Seq] order. When
// another goroutine is already draining queued events, concurrent callers
// enqueue their events and return without waiting for that drain to finish.
// OnEvent may safely read [Net] state without deadlocking. The payload slice is
// read-only and borrowed only for the duration of OnEvent (nil for non-packet
// events); copy it if retaining bytes after OnEvent returns.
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
