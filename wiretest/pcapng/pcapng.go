// Package pcapng writes [wiretest.Net] trace events as Wireshark-compatible
// PCAPNG captures using only the Go standard library.
//
// # Core concepts
//
//   - [Writer] implements [wiretest.Observer]. Attach a [*Writer] created by
//     [NewWriter] to a virtual network with [wiretest.Net.AddObserver] and call
//     [Writer.Flush] after the scenario completes.
//   - UDP packet events ([wiretest.TracePacketSent],
//     [wiretest.TracePacketDelivered], [wiretest.TracePacketDropped], and
//     related packet kinds) are written as IPv4 or IPv6 UDP Enhanced Packet
//     Blocks carrying the observed payload bytes.
//   - TCP connection lifecycle events ([wiretest.TraceConnDialed],
//     [wiretest.TraceConnEstablished], [wiretest.TraceConnAccepted],
//     [wiretest.TraceConnClosed], [wiretest.TraceConnReset], and
//     [wiretest.TraceConnTimedOut]) are written as synthetic IPv4 or IPv6 TCP
//     frames with matching SYN, SYN+ACK, ACK, FIN, or RST flags.
//   - Every packet block records nanosecond timestamps from
//     [wiretest.TraceEvent.At] and an opt_comment annotation containing the
//     event kind, sequence number, flight delay, and reason tag. Topology-only
//     events (partition, hold, and host crash or pause updates) are omitted.
package pcapng

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
)

const (
	blockTypeSHB uint32 = 0x0A0D0D0A
	blockTypeIDB uint32 = 0x00000001
	blockTypeEPB uint32 = 0x00000006

	byteOrderMagic uint32 = 0x1A2B3C4D
	pcapngMajor    uint16 = 1
	pcapngMinor    uint16 = 0
	linkTypeRaw    uint16 = 101 // LINKTYPE_RAW (IPv4/IPv6)

	optEndOfOpt  uint16 = 0
	optComment   uint16 = 1
	optSHBUser   uint16 = 4
	optIFTsResol uint16 = 9

	ipProtoTCP  = 6
	ipProtoUDP  = 17
	ipv4HdrLen  = 20
	ipv6HdrLen  = 40
	udpHdrLen   = 8
	tcpHdrLen   = 20
	maxIPPacket = 65535

	tcpFlagFIN uint8 = 0x01
	tcpFlagSYN uint8 = 0x02
	tcpFlagRST uint8 = 0x04
	tcpFlagACK uint8 = 0x10

	sectionLenUnspecified uint64 = ^uint64(0)
	tsResolNanoseconds    byte   = 9
	snapLenUnlimited      uint32 = 0
	defaultInterfaceID    uint32 = 0
)

var _ wiretest.Observer = (*Writer)(nil)

// Writer implements [wiretest.Observer] and encodes observed events as PCAPNG
// Enhanced Packet Blocks with synthetic IP/UDP framing for packet events,
// synthetic IP/TCP framing with flags for connection lifecycle events,
// nanosecond virtual timestamps, and opt_comment annotations. Non-packet
// topology events (partition, hold, host crash/pause) are skipped.
//
// Writer is safe for concurrent use. Attach it to a [wiretest.Net] with
// [wiretest.Net.AddObserver] and call [Writer.Flush] when done.
type Writer struct {
	mu          lock.Mutex
	bw          *bufio.Writer
	wroteHeader bool
	err         error
	count       uint64
	pktBuf      []byte
	optBuf      []byte
}

// NewWriter returns a [Writer] writing PCAPNG blocks to w. Panics if w is nil.
func NewWriter(w io.Writer) *Writer {
	if w == nil {
		panic("wiretest/pcapng: NewWriter requires non-nil io.Writer")
	}
	return &Writer{bw: bufio.NewWriter(w)}
}

// OnEvent writes ev as an Enhanced Packet Block without retaining payload.
// Non-packet topology events are skipped.
func (w *Writer) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	if isTopologyEvent(ev.Kind) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	if err := w.ensureHeaderLocked(); err != nil {
		w.err = err
		return
	}
	if err := w.writeEPBLocked(ev, payload); err != nil {
		w.err = err
		return
	}
	w.count++
}

// Flush ensures the PCAPNG header has been emitted and flushes buffered bytes
// to the underlying writer. Returns the first write error encountered, if any.
func (w *Writer) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	if err := w.ensureHeaderLocked(); err != nil {
		w.err = err
		return err
	}
	if err := w.bw.Flush(); err != nil {
		w.err = err
		return err
	}
	return nil
}

// Err returns the first write error encountered by the writer, if any.
func (w *Writer) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Count returns the number of Enhanced Packet Blocks successfully written.
func (w *Writer) Count() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.count
}

func (w *Writer) ensureHeaderLocked() error {
	if w.wroteHeader {
		return nil
	}
	if err := w.writeSHBLocked(); err != nil {
		return err
	}
	if err := w.writeIDBLocked(); err != nil {
		return err
	}
	w.wroteHeader = true
	return nil
}

func (w *Writer) writeSHBLocked() error {
	w.optBuf = appendOption(w.optBuf[:0], optSHBUser, []byte("wiretest/pcapng"))
	w.optBuf = appendEndOpt(w.optBuf)

	totalLen := uint32(12 + 16 + len(w.optBuf))
	var hdr [24]byte
	binary.LittleEndian.PutUint32(hdr[0:4], blockTypeSHB)
	binary.LittleEndian.PutUint32(hdr[4:8], totalLen)
	binary.LittleEndian.PutUint32(hdr[8:12], byteOrderMagic)
	binary.LittleEndian.PutUint16(hdr[12:14], pcapngMajor)
	binary.LittleEndian.PutUint16(hdr[14:16], pcapngMinor)
	binary.LittleEndian.PutUint64(hdr[16:24], sectionLenUnspecified)

	return w.writeBlockLocked(hdr[:], nil, w.optBuf, totalLen)
}

func (w *Writer) writeIDBLocked() error {
	w.optBuf = appendOption(w.optBuf[:0], optIFTsResol, []byte{tsResolNanoseconds})
	w.optBuf = appendEndOpt(w.optBuf)

	totalLen := uint32(12 + 8 + len(w.optBuf))
	var hdr [16]byte
	binary.LittleEndian.PutUint32(hdr[0:4], blockTypeIDB)
	binary.LittleEndian.PutUint32(hdr[4:8], totalLen)
	binary.LittleEndian.PutUint16(hdr[8:10], linkTypeRaw)
	binary.LittleEndian.PutUint32(hdr[12:16], snapLenUnlimited)

	return w.writeBlockLocked(hdr[:], nil, w.optBuf, totalLen)
}

func (w *Writer) writeEPBLocked(ev wiretest.TraceEvent, payload []byte) error {
	var (
		pkt     []byte
		origLen uint32
	)
	if flags, isTCP := tcpFlagsForKind(ev.Kind); isTCP {
		pkt, origLen = buildIPTCP(w.pktBuf[:0], ev, flags, payload)
	} else {
		pkt, origLen = buildIPUDP(w.pktBuf[:0], ev, payload)
	}
	w.pktBuf = pkt

	comment := formatEventComment(ev)
	w.optBuf = appendOption(w.optBuf[:0], optComment, []byte(comment))
	w.optBuf = appendEndOpt(w.optBuf)

	paddedPktLen := pad4(len(pkt))
	totalLen := uint32(12 + 20 + paddedPktLen + len(w.optBuf))
	ts := eventTimestampNS(ev.At)

	var hdr [28]byte
	binary.LittleEndian.PutUint32(hdr[0:4], blockTypeEPB)
	binary.LittleEndian.PutUint32(hdr[4:8], totalLen)
	binary.LittleEndian.PutUint32(hdr[8:12], defaultInterfaceID)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(ts>>32))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(ts))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(pkt)))
	binary.LittleEndian.PutUint32(hdr[24:28], origLen)

	return w.writeBlockLocked(hdr[:], pkt, w.optBuf, totalLen)
}

func (w *Writer) writeBlockLocked(hdr, pkt, opts []byte, totalLen uint32) error {
	if _, err := w.bw.Write(hdr); err != nil {
		return err
	}
	if len(pkt) > 0 {
		if _, err := w.bw.Write(pkt); err != nil {
			return err
		}
		if pad := pad4(len(pkt)) - len(pkt); pad > 0 {
			var zeros [4]byte
			if _, err := w.bw.Write(zeros[:pad]); err != nil {
				return err
			}
		}
	}
	if len(opts) > 0 {
		if _, err := w.bw.Write(opts); err != nil {
			return err
		}
	}
	var tail [4]byte
	binary.LittleEndian.PutUint32(tail[:], totalLen)
	_, err := w.bw.Write(tail[:])
	return err
}

func isTopologyEvent(k wiretest.TraceKind) bool {
	switch k {
	case wiretest.TracePartitionChanged,
		wiretest.TraceHoldChanged,
		wiretest.TraceHostCrashed,
		wiretest.TraceHostPaused:
		return true
	default:
		return false
	}
}

func tcpFlagsForKind(k wiretest.TraceKind) (uint8, bool) {
	switch k {
	case wiretest.TraceConnDialed:
		return tcpFlagSYN, true
	case wiretest.TraceConnEstablished:
		return tcpFlagSYN | tcpFlagACK, true
	case wiretest.TraceConnAccepted:
		return tcpFlagACK, true
	case wiretest.TraceConnClosed:
		return tcpFlagFIN, true
	case wiretest.TraceConnReset, wiretest.TraceConnTimedOut:
		return tcpFlagRST, true
	default:
		return 0, false
	}
}

func eventTimestampNS(at time.Time) uint64 {
	if at.IsZero() {
		return 0
	}
	sec := at.Unix()
	if sec < 0 {
		return 0
	}
	nsec := uint64(at.Nanosecond())
	const maxSec = math.MaxUint64 / uint64(time.Second)
	uSec := uint64(sec)
	if uSec > maxSec {
		return math.MaxUint64
	}
	secNS := uSec * uint64(time.Second)
	if secNS > math.MaxUint64-nsec {
		return math.MaxUint64
	}
	return secNS + nsec
}

func clampedOrigLen(hdrLen, payloadLen, evPayloadLen int) uint32 {
	reported := payloadLen
	if evPayloadLen > reported {
		reported = evPayloadLen
	}
	if reported < 0 {
		reported = 0
	}
	total := uint64(hdrLen) + uint64(reported)
	if total > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(total)
}

func buildIPPacket(
	dst []byte,
	ev wiretest.TraceEvent,
	proto byte,
	transportHdrLen int,
	payload []byte,
	fillTransport func(seg []byte, src4, dst4 [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte),
) (pkt []byte, origLen uint32) {
	fromAddr := ev.From.Addr().Unmap()
	toAddr := ev.To.Addr().Unmap()

	useV6 := (fromAddr.IsValid() && fromAddr.Is6()) || (toAddr.IsValid() && toAddr.Is6())
	hdrLen := ipv4HdrLen + transportHdrLen
	maxPayload := maxIPPacket - hdrLen
	if useV6 {
		hdrLen = ipv6HdrLen + transportHdrLen
		maxPayload = maxIPPacket - transportHdrLen
	}

	origLen = clampedOrigLen(hdrLen, len(payload), ev.PayloadLen)

	if len(payload) > maxPayload {
		payload = payload[:maxPayload]
	}

	segLen := uint16(transportHdrLen + len(payload))
	pktLen := hdrLen + len(payload)
	if cap(dst) < pktLen {
		dst = make([]byte, pktLen)
	} else {
		dst = dst[:pktLen]
	}

	if useV6 {
		var src6, dst6 [16]byte
		if fromAddr.IsValid() {
			src6 = fromAddr.As16()
		} else {
			src6 = netip.IPv6Loopback().As16()
		}
		if toAddr.IsValid() {
			dst6 = toAddr.As16()
		} else {
			dst6 = netip.IPv6Loopback().As16()
		}
		binary.BigEndian.PutUint32(dst[0:4], 0x60000000)
		binary.BigEndian.PutUint16(dst[4:6], segLen)
		dst[6] = proto
		dst[7] = 64
		copy(dst[8:24], src6[:])
		copy(dst[24:40], dst6[:])

		fillTransport(dst[ipv6HdrLen:], [4]byte{}, [4]byte{}, src6, dst6, true, payload)
		return dst, origLen
	}

	src4 := [4]byte{127, 0, 0, 1}
	dst4 := [4]byte{127, 0, 0, 1}
	if fromAddr.IsValid() {
		src4 = fromAddr.As4()
	}
	if toAddr.IsValid() {
		dst4 = toAddr.As4()
	}
	dst[0] = 0x45
	dst[1] = 0
	binary.BigEndian.PutUint16(dst[2:4], uint16(pktLen))
	binary.BigEndian.PutUint16(dst[4:6], uint16(ev.Seq))
	binary.BigEndian.PutUint16(dst[6:8], 0)
	dst[8] = 64
	dst[9] = proto
	binary.BigEndian.PutUint16(dst[10:12], 0)
	copy(dst[12:16], src4[:])
	copy(dst[16:20], dst4[:])
	binary.BigEndian.PutUint16(dst[10:12], onesComplementChecksum(dst[:ipv4HdrLen]))

	fillTransport(dst[ipv4HdrLen:], src4, dst4, [16]byte{}, [16]byte{}, false, payload)
	return dst, origLen
}

func buildIPUDP(dst []byte, ev wiretest.TraceEvent, payload []byte) (pkt []byte, origLen uint32) {
	return buildIPPacket(dst, ev, ipProtoUDP, udpHdrLen, payload, func(udp []byte, _, _ [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte) {
		udpLen := uint16(udpHdrLen + len(payload))
		binary.BigEndian.PutUint16(udp[0:2], ev.From.Port())
		binary.BigEndian.PutUint16(udp[2:4], ev.To.Port())
		binary.BigEndian.PutUint16(udp[4:6], udpLen)
		binary.BigEndian.PutUint16(udp[6:8], 0) // optional in IPv4 (RFC 768)
		copy(udp[udpHdrLen:], payload)
		if useV6 {
			csum := transportV6Checksum(src6, dst6, ipProtoUDP, udp)
			if csum == 0 {
				csum = 0xFFFF
			}
			binary.BigEndian.PutUint16(udp[6:8], csum)
		}
	})
}

func buildIPTCP(dst []byte, ev wiretest.TraceEvent, flags uint8, payload []byte) (pkt []byte, origLen uint32) {
	return buildIPPacket(dst, ev, ipProtoTCP, tcpHdrLen, payload, func(tcp []byte, src4, dst4 [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte) {
		binary.BigEndian.PutUint16(tcp[0:2], ev.From.Port())
		binary.BigEndian.PutUint16(tcp[2:4], ev.To.Port())
		binary.BigEndian.PutUint32(tcp[4:8], uint32(ev.Seq))
		binary.BigEndian.PutUint32(tcp[8:12], 0)
		tcp[12] = (tcpHdrLen / 4) << 4
		tcp[13] = flags
		binary.BigEndian.PutUint16(tcp[14:16], 0xFFFF)
		binary.BigEndian.PutUint16(tcp[16:18], 0)
		binary.BigEndian.PutUint16(tcp[18:20], 0)
		copy(tcp[tcpHdrLen:], payload)
		var csum uint16
		if useV6 {
			csum = transportV6Checksum(src6, dst6, ipProtoTCP, tcp)
		} else {
			csum = tcpV4Checksum(src4, dst4, tcp)
		}
		binary.BigEndian.PutUint16(tcp[16:18], csum)
	})
}

func onesComplementSum(sum uint32, b []byte) uint32 {
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	return sum
}

func finishChecksum(sum uint32) uint16 {
	for sum>>16 != 0 {
		sum = (sum & 0xFFFF) + (sum >> 16)
	}
	return ^uint16(sum)
}

func onesComplementChecksum(b []byte) uint16 {
	return finishChecksum(onesComplementSum(0, b))
}

func tcpV4Checksum(src, dst [4]byte, tcp []byte) uint16 {
	var sum uint32
	sum = onesComplementSum(sum, src[:])
	sum = onesComplementSum(sum, dst[:])
	var pseudo [4]byte
	pseudo[1] = ipProtoTCP
	binary.BigEndian.PutUint16(pseudo[2:4], uint16(len(tcp)))
	sum = onesComplementSum(sum, pseudo[:])
	sum = onesComplementSum(sum, tcp)
	return finishChecksum(sum)
}

func transportV6Checksum(src, dst [16]byte, proto byte, seg []byte) uint16 {
	var sum uint32
	sum = onesComplementSum(sum, src[:])
	sum = onesComplementSum(sum, dst[:])
	var pseudo [8]byte
	binary.BigEndian.PutUint32(pseudo[0:4], uint32(len(seg)))
	pseudo[7] = proto
	sum = onesComplementSum(sum, pseudo[:])
	sum = onesComplementSum(sum, seg)
	return finishChecksum(sum)
}

func appendOption(dst []byte, code uint16, value []byte) []byte {
	if len(value) > math.MaxUint16 {
		value = value[:math.MaxUint16]
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint16(hdr[0:2], code)
	binary.LittleEndian.PutUint16(hdr[2:4], uint16(len(value)))
	dst = append(dst, hdr[:]...)
	dst = append(dst, value...)
	if pad := pad4(len(value)) - len(value); pad > 0 {
		var zeros [4]byte
		dst = append(dst, zeros[:pad]...)
	}
	return dst
}

func appendEndOpt(dst []byte) []byte {
	return append(dst, 0, 0, 0, 0)
}

func pad4(n int) int {
	return (n + 3) &^ 3
}

func formatEventComment(ev wiretest.TraceEvent) string {
	var b strings.Builder
	b.WriteString(traceKindLabel(ev.Kind))
	if ev.Seq != 0 {
		fmt.Fprintf(&b, " seq=%d", ev.Seq)
	}
	if ev.TotalDelay > 0 {
		fmt.Fprintf(&b, " delay=%s", ev.TotalDelay)
	}
	if ev.Reason != "" {
		fmt.Fprintf(&b, " reason=%s", ev.Reason)
	}
	return b.String()
}

func traceKindLabel(k wiretest.TraceKind) string {
	switch k {
	case wiretest.TracePacketSent:
		return "sent"
	case wiretest.TracePacketDelivered:
		return "deliver"
	case wiretest.TracePacketDropped:
		return "drop"
	case wiretest.TracePacketQueueDropped:
		return "queue-drop"
	case wiretest.TracePacketPartitioned:
		return "partition"
	case wiretest.TracePacketHeld:
		return "hold"
	case wiretest.TracePacketReleased:
		return "release"
	case wiretest.TracePacketModified:
		return "modify"
	case wiretest.TracePacketDuplicated:
		return "dup"
	case wiretest.TraceConnDialed:
		return "dial"
	case wiretest.TraceConnEstablished:
		return "established"
	case wiretest.TraceConnAccepted:
		return "accept"
	case wiretest.TraceConnReset:
		return "rst"
	case wiretest.TraceConnClosed:
		return "close"
	case wiretest.TraceConnTimedOut:
		return "timeout"
	case wiretest.TracePartitionChanged:
		return "partition-changed"
	case wiretest.TraceHoldChanged:
		return "hold-changed"
	case wiretest.TraceHostCrashed:
		return "host-crashed"
	case wiretest.TraceHostPaused:
		return "host-paused"
	default:
		return fmt.Sprintf("kind-%d", k)
	}
}
