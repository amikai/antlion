// Package pcapng exports [wiretest.Net] trace events as Wireshark-compatible
// PCAPNG captures using only the Go standard library.
//
// Create a [*Writer] with [NewWriter] for synthetic IP/UDP and IP/TCP framing,
// or with [NewRawIPWriter] to record raw IP packet payloads as LINKTYPE_RAW
// blocks. Attach it to a virtual network with [wiretest.Net.AddObserver], and
// call [Writer.Flush] after the scenario completes. See [Writer] for Enhanced
// Packet Block details.
package pcapng

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/netip"
	"slices"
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

	ipProtoTCP           = 6
	ipProtoUDP           = 17
	ipv4HdrLen           = 20
	ipv6HdrLen           = 40
	udpHdrLen            = 8
	tcpHdrLen            = 20
	maxIPPacket          = 65535
	maxRawIPPacket       = 262144 // Wireshark WTAP_MAX_PACKET_SIZE_STANDARD
	maxRecentClosedFlows = 64

	tcpFlagFIN uint8 = 0x01
	tcpFlagSYN uint8 = 0x02
	tcpFlagRST uint8 = 0x04
	tcpFlagACK uint8 = 0x10

	initialTCPSeq uint32 = 1

	sectionLenUnspecified uint64 = ^uint64(0)
	tsResolNanoseconds    byte   = 9
	snapLenUnlimited      uint32 = 0
	defaultInterfaceID    uint32 = 0
)

var _ wiretest.Observer = (*Writer)(nil)

// Writer implements [wiretest.Observer] and encodes observed [wiretest.Net]
// events as PCAPNG Enhanced Packet Blocks:
//
//   - With [NewWriter], UDP packet events ([wiretest.TracePacketSent],
//     [wiretest.TracePacketDelivered], [wiretest.TracePacketDropped], and
//     related packet kinds) are written as IPv4 or IPv6 UDP blocks carrying the
//     observed payload bytes.
//   - With [NewWriter], TCP connection lifecycle events
//     ([wiretest.TraceConnDialed], [wiretest.TraceConnEstablished],
//     [wiretest.TraceConnAccepted], [wiretest.TraceConnClosed],
//     [wiretest.TraceConnReset], and [wiretest.TraceConnTimedOut]) are written
//     as synthetic IPv4 or IPv6 TCP frames with matching SYN, SYN+ACK (swapped
//     from server to client), ACK, FIN+ACK, or RST flags and per-flow synthetic
//     sequence and acknowledgment tracking.
//   - With [NewRawIPWriter], non-empty packet event payloads are written
//     verbatim as LINKTYPE_RAW blocks without synthetic IP or UDP wrappers, and
//     TCP connection lifecycle events are skipped.
//   - Every block records nanosecond timestamps from [wiretest.TraceEvent.At]
//     and an opt_comment annotation containing the event kind, sequence number,
//     flight delay, sampled delay (when distinct), and reason tag.
//     Topology-only events (partition, hold, and host crash or pause updates)
//     are omitted.
//
// Writer is safe for concurrent use. Attach it to a [wiretest.Net] with
// [wiretest.Net.AddObserver] and call [Writer.Flush] when done.
type Writer struct {
	mu          lock.Mutex
	bw          *bufio.Writer
	rawIP       bool
	wroteHeader bool
	err         error
	count       uint64
	tcpFlows    map[tcpFlowKey]*tcpFlow
	closedFlows map[tcpFlowKey]tcpFlowState
	closedOrder []tcpFlowKey
	nextOrder   uint64
	pktBuf      []byte
	optBuf      []byte
}

type tcpFlowKey struct {
	a, b netip.AddrPort
}

type tcpFlowState struct {
	cli            netip.AddrPort
	srv            netip.AddrPort
	cliNorm        netip.AddrPort
	startSeq       uint64
	cliSeq         uint32
	srvSeq         uint32
	accepted       bool
	cliFIN         bool
	srvFIN         bool
	lastFINFromCli bool
}

type pendingTCPEvent struct {
	ev      wiretest.TraceEvent
	payload []byte
	order   uint64
}

type tcpFlow struct {
	tcpFlowState
	established bool
	pending     []pendingTCPEvent
}

type tcpSegment struct {
	from  netip.AddrPort
	to    netip.AddrPort
	flags uint8
	seq   uint32
	ack   uint32
}

// NewWriter returns a [Writer] writing PCAPNG blocks to w. Panics if w is nil.
func NewWriter(w io.Writer) *Writer {
	if w == nil {
		panic("wiretest/pcapng: NewWriter requires non-nil io.Writer")
	}
	return &Writer{bw: bufio.NewWriter(w)}
}

// NewRawIPWriter returns a [Writer] that writes non-empty packet event payloads
// verbatim as LINKTYPE_RAW Enhanced Packet Blocks without wrapping them in
// synthetic IP or UDP headers. Captured packet bytes are truncated at 262,144
// bytes, while each block's original length records max(len(payload),
// ev.PayloadLen) clamped to math.MaxUint32. Topology events, TCP connection
// lifecycle events, and empty payloads are skipped. Panics if w is nil.
func NewRawIPWriter(w io.Writer) *Writer {
	if w == nil {
		panic("wiretest/pcapng: NewRawIPWriter requires non-nil io.Writer")
	}
	return &Writer{bw: bufio.NewWriter(w), rawIP: true}
}

// OnEvent writes ev as an Enhanced Packet Block without retaining payload.
// Non-packet topology events are skipped, and writers created with
// [NewRawIPWriter] also skip TCP connection lifecycle events and empty
// payloads.
func (w *Writer) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	if w.rawIP {
		if !isPacketEvent(ev.Kind) || len(payload) == 0 {
			return
		}
	} else if isTopologyEvent(ev.Kind) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	if err := w.handleEventLocked(ev, payload); err != nil {
		w.err = err
		return
	}
}

// Flush ensures the PCAPNG header has been emitted, writes any deferred
// handshake events, and flushes buffered bytes to the underlying writer.
// Returns the first write error encountered, if any.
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
	if err := w.flushPendingLocked(); err != nil {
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

func (w *Writer) handleEventLocked(ev wiretest.TraceEvent, payload []byte) error {
	if w.rawIP {
		origLen := clampedOrigLen(0, len(payload), ev.PayloadLen)
		pkt := payload
		if len(pkt) > maxRawIPPacket {
			pkt = pkt[:maxRawIPPacket]
		}
		return w.writePacketEPBLocked(ev, pkt, origLen)
	}
	if isTCPEvent(ev.Kind) {
		return w.handleTCPEventLocked(ev, payload)
	}
	pkt, origLen := buildIPUDP(w.pktBuf[:0], ev, payload)
	w.pktBuf = pkt
	return w.writePacketEPBLocked(ev, pkt, origLen)
}

func (w *Writer) writeTCPSegmentLocked(ev wiretest.TraceEvent, seg tcpSegment, payload []byte) error {
	pkt, origLen := buildIPTCP(w.pktBuf[:0], ev, seg, payload)
	w.pktBuf = pkt
	return w.writePacketEPBLocked(ev, pkt, origLen)
}

func (w *Writer) writePacketEPBLocked(ev wiretest.TraceEvent, pkt []byte, origLen uint32) error {
	if err := w.ensureHeaderLocked(); err != nil {
		return err
	}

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

	if err := w.writeBlockLocked(hdr[:], pkt, w.optBuf, totalLen); err != nil {
		return err
	}
	w.count++
	return nil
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

func isPacketEvent(k wiretest.TraceKind) bool {
	switch k {
	case wiretest.TracePacketSent,
		wiretest.TracePacketDelivered,
		wiretest.TracePacketDropped,
		wiretest.TracePacketQueueDropped,
		wiretest.TracePacketPartitioned,
		wiretest.TracePacketHeld,
		wiretest.TracePacketReleased,
		wiretest.TracePacketModified,
		wiretest.TracePacketDuplicated:
		return true
	default:
		return false
	}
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

func normalizeAddrPort(ap netip.AddrPort) netip.AddrPort {
	if !ap.IsValid() {
		return ap
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

func makeTCPFlowKey(from, to netip.AddrPort) tcpFlowKey {
	a := normalizeAddrPort(from)
	b := normalizeAddrPort(to)
	if a.Compare(b) > 0 {
		a, b = b, a
	}
	return tcpFlowKey{a: a, b: b}
}

func isTCPEvent(k wiretest.TraceKind) bool {
	switch k {
	case wiretest.TraceConnDialed,
		wiretest.TraceConnEstablished,
		wiretest.TraceConnAccepted,
		wiretest.TraceConnClosed,
		wiretest.TraceConnReset,
		wiretest.TraceConnTimedOut:
		return true
	default:
		return false
	}
}

func clonePayload(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func (w *Writer) recordClosedFlowLocked(key tcpFlowKey, st tcpFlowState) {
	if w.closedFlows == nil {
		w.closedFlows = make(map[tcpFlowKey]tcpFlowState)
	}
	if _, exists := w.closedFlows[key]; !exists {
		if len(w.closedOrder) >= maxRecentClosedFlows {
			oldest := w.closedOrder[0]
			copy(w.closedOrder, w.closedOrder[1:])
			w.closedOrder = w.closedOrder[:len(w.closedOrder)-1]
			delete(w.closedFlows, oldest)
		}
		w.closedOrder = append(w.closedOrder, key)
	}
	w.closedFlows[key] = st
}

func (w *Writer) deleteClosedFlowLocked(key tcpFlowKey) {
	if _, exists := w.closedFlows[key]; !exists {
		return
	}
	delete(w.closedFlows, key)
	for i, k := range w.closedOrder {
		if k == key {
			copy(w.closedOrder[i:], w.closedOrder[i+1:])
			w.closedOrder = w.closedOrder[:len(w.closedOrder)-1]
			break
		}
	}
}

func sortPendingEvents(events []pendingTCPEvent) {
	slices.SortFunc(events, func(a, b pendingTCPEvent) int {
		if a.ev.Seq != 0 && b.ev.Seq != 0 && a.ev.Seq != b.ev.Seq {
			if a.ev.Seq < b.ev.Seq {
				return -1
			}
			return 1
		}
		if a.order < b.order {
			return -1
		}
		if a.order > b.order {
			return 1
		}
		return 0
	})
}

func (w *Writer) enqueuePendingLocked(f *tcpFlow, ev wiretest.TraceEvent, payload []byte) {
	w.nextOrder++
	f.pending = append(f.pending, pendingTCPEvent{
		ev:      ev,
		payload: clonePayload(payload),
		order:   w.nextOrder,
	})
}

func (w *Writer) drainPendingEventsLocked(key tcpFlowKey, events []pendingTCPEvent) error {
	if len(events) == 0 {
		return nil
	}
	sortPendingEvents(events)
	for _, p := range events {
		if err := w.handleEstablishedTCPEventLocked(key, p.ev, p.payload); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) flushPendingLocked() error {
	if len(w.tcpFlows) == 0 {
		return nil
	}
	type pendingFlow struct {
		key   tcpFlowKey
		flow  *tcpFlow
		order uint64
	}
	var pending []pendingFlow
	for k, f := range w.tcpFlows {
		if len(f.pending) > 0 {
			pending = append(pending, pendingFlow{key: k, flow: f, order: f.pending[0].order})
		}
	}
	if len(pending) == 0 {
		return nil
	}
	slices.SortFunc(pending, func(a, b pendingFlow) int {
		if a.order < b.order {
			return -1
		}
		if a.order > b.order {
			return 1
		}
		return 0
	})
	for _, entry := range pending {
		wasUnestablished := !entry.flow.established
		events := entry.flow.pending
		entry.flow.pending = nil
		entry.flow.established = true
		if err := w.drainPendingEventsLocked(entry.key, events); err != nil {
			return err
		}
		if wasUnestablished {
			delete(w.tcpFlows, entry.key)
		}
	}
	return nil
}

func closeSegment(st *tcpFlowState, ev wiretest.TraceEvent, fromNorm netip.AddrPort) tcpSegment {
	from, to := ev.From, ev.To
	isCli := fromNorm == st.cliNorm

	if st.cliFIN && st.srvFIN {
		if st.lastFINFromCli {
			return tcpSegment{from: st.srv, to: st.cli, flags: tcpFlagACK, seq: st.srvSeq, ack: st.cliSeq}
		}
		return tcpSegment{from: st.cli, to: st.srv, flags: tcpFlagACK, seq: st.cliSeq, ack: st.srvSeq}
	}

	if isCli && st.cliFIN && !st.srvFIN {
		isCli = false
		from, to = ev.To, ev.From
	} else if !isCli && st.srvFIN && !st.cliFIN {
		isCli = true
		from, to = ev.To, ev.From
	}

	if isCli {
		seg := tcpSegment{
			from:  from,
			to:    to,
			flags: tcpFlagFIN | tcpFlagACK,
			seq:   st.cliSeq,
			ack:   st.srvSeq,
		}
		st.cliSeq++
		st.cliFIN = true
		st.lastFINFromCli = true
		return seg
	}
	seg := tcpSegment{
		from:  from,
		to:    to,
		flags: tcpFlagFIN | tcpFlagACK,
		seq:   st.srvSeq,
		ack:   st.cliSeq,
	}
	st.srvSeq++
	st.srvFIN = true
	st.lastFINFromCli = false
	return seg
}

func splitPredatingEvents(events []pendingTCPEvent, seq uint64) (before, current []pendingTCPEvent) {
	if seq == 0 {
		return nil, events
	}
	for _, p := range events {
		if p.ev.Seq != 0 && p.ev.Seq < seq {
			before = append(before, p)
		} else {
			current = append(current, p)
		}
	}
	return before, current
}

func (w *Writer) emitOrphanEventsLocked(base tcpFlowState, events []pendingTCPEvent) error {
	if len(events) == 0 {
		return nil
	}
	sortPendingEvents(events)
	st := base
	for _, p := range events {
		fromNorm := normalizeAddrPort(p.ev.From)
		switch p.ev.Kind {
		case wiretest.TraceConnAccepted:
			st.accepted = true
			seg := tcpSegment{from: p.ev.From, to: p.ev.To, flags: tcpFlagACK, seq: st.cliSeq, ack: st.srvSeq}
			if err := w.writeTCPSegmentLocked(p.ev, seg, p.payload); err != nil {
				return err
			}
		case wiretest.TraceConnClosed:
			seg := closeSegment(&st, p.ev, fromNorm)
			if err := w.writeTCPSegmentLocked(p.ev, seg, p.payload); err != nil {
				return err
			}
		case wiretest.TraceConnReset, wiretest.TraceConnTimedOut:
			seq := st.srvSeq
			if fromNorm == st.cliNorm {
				seq = st.cliSeq
			}
			seg := tcpSegment{from: p.ev.From, to: p.ev.To, flags: tcpFlagRST, seq: seq, ack: 0}
			if err := w.writeTCPSegmentLocked(p.ev, seg, p.payload); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) handleEstablishedTCPEventLocked(key tcpFlowKey, ev wiretest.TraceEvent, payload []byte) error {
	fromNorm := normalizeAddrPort(ev.From)

	switch ev.Kind {
	case wiretest.TraceConnAccepted:
		if f := w.tcpFlows[key]; f != nil && f.established {
			if ev.Seq != 0 && f.startSeq != 0 && ev.Seq < f.startSeq {
				seg := tcpSegment{
					from:  ev.From,
					to:    ev.To,
					flags: tcpFlagACK,
					seq:   initialTCPSeq + 1,
					ack:   initialTCPSeq + 1,
				}
				return w.writeTCPSegmentLocked(ev, seg, payload)
			}
			f.accepted = true
			seg := tcpSegment{
				from:  ev.From,
				to:    ev.To,
				flags: tcpFlagACK,
				seq:   f.cliSeq,
				ack:   f.srvSeq,
			}
			return w.writeTCPSegmentLocked(ev, seg, payload)
		}
		if st, ok := w.closedFlows[key]; ok {
			st.accepted = true
			w.closedFlows[key] = st
			seg := tcpSegment{
				from:  ev.From,
				to:    ev.To,
				flags: tcpFlagACK,
				seq:   st.cliSeq,
				ack:   st.srvSeq,
			}
			return w.writeTCPSegmentLocked(ev, seg, payload)
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagACK,
			seq:   initialTCPSeq + 1,
			ack:   initialTCPSeq + 1,
		}
		return w.writeTCPSegmentLocked(ev, seg, payload)

	case wiretest.TraceConnClosed:
		if f := w.tcpFlows[key]; f != nil && f.established {
			if ev.Seq != 0 && f.startSeq != 0 && ev.Seq < f.startSeq {
				seg := tcpSegment{
					from:  ev.From,
					to:    ev.To,
					flags: tcpFlagFIN | tcpFlagACK,
					seq:   initialTCPSeq + 1,
					ack:   initialTCPSeq + 1,
				}
				return w.writeTCPSegmentLocked(ev, seg, payload)
			}
			seg := closeSegment(&f.tcpFlowState, ev, fromNorm)
			if ev.Reason == "closed" {
				delete(w.tcpFlows, key)
				w.recordClosedFlowLocked(key, f.tcpFlowState)
			}
			return w.writeTCPSegmentLocked(ev, seg, payload)
		}
		if st, ok := w.closedFlows[key]; ok {
			seg := closeSegment(&st, ev, fromNorm)
			w.closedFlows[key] = st
			return w.writeTCPSegmentLocked(ev, seg, payload)
		}
		st := tcpFlowState{
			cli:     ev.From,
			srv:     ev.To,
			cliNorm: fromNorm,
			cliSeq:  initialTCPSeq,
			srvSeq:  initialTCPSeq,
		}
		seg := closeSegment(&st, ev, fromNorm)
		w.recordClosedFlowLocked(key, st)
		return w.writeTCPSegmentLocked(ev, seg, payload)

	case wiretest.TraceConnReset, wiretest.TraceConnTimedOut:
		seq := initialTCPSeq
		if f := w.tcpFlows[key]; f != nil && f.established {
			if ev.Seq != 0 && f.startSeq != 0 && ev.Seq < f.startSeq {
				seq = initialTCPSeq + 1
			} else if fromNorm == f.cliNorm {
				seq = f.cliSeq
			} else {
				seq = f.srvSeq
			}
		} else if st, ok := w.closedFlows[key]; ok {
			if fromNorm == st.cliNorm {
				seq = st.cliSeq
			} else {
				seq = st.srvSeq
			}
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagRST,
			seq:   seq,
			ack:   0,
		}
		return w.writeTCPSegmentLocked(ev, seg, payload)

	default:
		return nil
	}
}

func (w *Writer) handleTCPEventLocked(ev wiretest.TraceEvent, payload []byte) error {
	fromNorm := normalizeAddrPort(ev.From)
	key := makeTCPFlowKey(ev.From, ev.To)

	switch ev.Kind {
	case wiretest.TraceConnDialed:
		w.deleteClosedFlowLocked(key)
		if f := w.tcpFlows[key]; f != nil {
			if !f.established && len(f.pending) > 0 {
				before, current := splitPredatingEvents(f.pending, ev.Seq)
				f.pending = nil
				if err := w.emitOrphanEventsLocked(f.tcpFlowState, before); err != nil {
					return err
				}
				if len(current) > 0 {
					f.tcpFlowState = tcpFlowState{
						cli:     ev.From,
						srv:     ev.To,
						cliNorm: fromNorm,
						cliSeq:  initialTCPSeq + 1,
						srvSeq:  initialTCPSeq,
					}
					f.established = false
					f.pending = current
				} else {
					delete(w.tcpFlows, key)
				}
			} else {
				delete(w.tcpFlows, key)
			}
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagSYN,
			seq:   initialTCPSeq,
			ack:   0,
		}
		return w.writeTCPSegmentLocked(ev, seg, payload)

	case wiretest.TraceConnEstablished:
		w.deleteClosedFlowLocked(key)
		if w.tcpFlows == nil {
			w.tcpFlows = make(map[tcpFlowKey]*tcpFlow)
		}
		var pending []pendingTCPEvent
		f := w.tcpFlows[key]
		if f != nil && !f.established && len(f.pending) > 0 {
			before, current := splitPredatingEvents(f.pending, ev.Seq)
			f.pending = nil
			if err := w.emitOrphanEventsLocked(f.tcpFlowState, before); err != nil {
				return err
			}
			pending = current
		}
		if f == nil || !f.established {
			f = &tcpFlow{
				tcpFlowState: tcpFlowState{
					cli:      ev.From,
					srv:      ev.To,
					cliNorm:  fromNorm,
					startSeq: ev.Seq,
					cliSeq:   initialTCPSeq + 1,
					srvSeq:   initialTCPSeq,
				},
				established: true,
			}
			w.tcpFlows[key] = f
		}
		seg := tcpSegment{
			from:  ev.To,
			to:    ev.From,
			flags: tcpFlagSYN | tcpFlagACK,
			seq:   f.srvSeq,
			ack:   f.cliSeq,
		}
		f.srvSeq++
		if err := w.writeTCPSegmentLocked(ev, seg, payload); err != nil {
			return err
		}
		return w.drainPendingEventsLocked(key, pending)

	case wiretest.TraceConnAccepted:
		if f := w.tcpFlows[key]; f != nil && f.established {
			return w.handleEstablishedTCPEventLocked(key, ev, payload)
		}
		if w.tcpFlows[key] == nil {
			if st, ok := w.closedFlows[key]; ok && !st.accepted {
				st.accepted = true
				w.closedFlows[key] = st
				seg := tcpSegment{
					from:  ev.From,
					to:    ev.To,
					flags: tcpFlagACK,
					seq:   st.cliSeq,
					ack:   st.srvSeq,
				}
				return w.writeTCPSegmentLocked(ev, seg, payload)
			}
		}
		if w.tcpFlows == nil {
			w.tcpFlows = make(map[tcpFlowKey]*tcpFlow)
		}
		f := w.tcpFlows[key]
		if f == nil {
			f = &tcpFlow{
				tcpFlowState: tcpFlowState{
					cli:     ev.From,
					srv:     ev.To,
					cliNorm: fromNorm,
					cliSeq:  initialTCPSeq + 1,
					srvSeq:  initialTCPSeq + 1,
				},
			}
			w.tcpFlows[key] = f
		}
		w.enqueuePendingLocked(f, ev, payload)
		return nil

	case wiretest.TraceConnClosed, wiretest.TraceConnReset, wiretest.TraceConnTimedOut:
		if f := w.tcpFlows[key]; f != nil && !f.established {
			if ev.Seq == 0 || len(f.pending) == 0 || f.pending[0].ev.Seq == 0 || ev.Seq >= f.pending[0].ev.Seq {
				w.enqueuePendingLocked(f, ev, payload)
				return nil
			}
		}
		return w.handleEstablishedTCPEventLocked(key, ev, payload)

	default:
		return nil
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
	from, to netip.AddrPort,
	ipID uint16,
	proto byte,
	transportHdrLen int,
	payload []byte,
	evPayloadLen int,
	fillTransport func(seg []byte, src4, dst4 [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte),
) (pkt []byte, origLen uint32) {
	fromAddr := from.Addr().Unmap()
	toAddr := to.Addr().Unmap()

	useV6 := (fromAddr.IsValid() && fromAddr.Is6()) || (toAddr.IsValid() && toAddr.Is6())
	hdrLen := ipv4HdrLen + transportHdrLen
	maxPayload := maxIPPacket - hdrLen
	if useV6 {
		hdrLen = ipv6HdrLen + transportHdrLen
		maxPayload = maxIPPacket - transportHdrLen
	}

	origLen = clampedOrigLen(hdrLen, len(payload), evPayloadLen)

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
	binary.BigEndian.PutUint16(dst[4:6], ipID)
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
	return buildIPPacket(dst, ev.From, ev.To, uint16(ev.Seq), ipProtoUDP, udpHdrLen, payload, ev.PayloadLen, func(udp []byte, _, _ [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte) {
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

func buildIPTCP(dst []byte, ev wiretest.TraceEvent, seg tcpSegment, payload []byte) (pkt []byte, origLen uint32) {
	return buildIPPacket(dst, seg.from, seg.to, uint16(ev.Seq), ipProtoTCP, tcpHdrLen, payload, ev.PayloadLen, func(tcp []byte, src4, dst4 [4]byte, src6, dst6 [16]byte, useV6 bool, payload []byte) {
		binary.BigEndian.PutUint16(tcp[0:2], seg.from.Port())
		binary.BigEndian.PutUint16(tcp[2:4], seg.to.Port())
		binary.BigEndian.PutUint32(tcp[4:8], seg.seq)
		binary.BigEndian.PutUint32(tcp[8:12], seg.ack)
		tcp[12] = (tcpHdrLen / 4) << 4
		tcp[13] = seg.flags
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
	if ev.SampledDelay > 0 && ev.SampledDelay != ev.TotalDelay {
		fmt.Fprintf(&b, " sampled_delay=%s", ev.SampledDelay)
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
