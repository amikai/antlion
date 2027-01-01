// Package pcapng exports [wiretest.Net] trace events as Wireshark-compatible
// PCAPNG captures using only the Go standard library.
//
// Scope:
//   - Only [wiretest.Net] observer events are recorded (point-to-point
//     [wiretest.NewPipePair], [wiretest.NewPacketPair], and [wiretest.WrapConn]
//     transports do not emit [wiretest.TraceEvent] records).
//   - UDP packet events carry actual datagram payloads. Each datagram lifecycle
//     stage (such as sent, modify, hold, release, and deliver) emits its own
//     Enhanced Packet Block tagged in opt_comment. Pass [WithFilter] (or filter
//     in Wireshark/tshark with frame.comment) to keep a single stage per packet.
//   - TCP connection lifecycle events emit 0-byte synthetic IP/TCP frames
//     (SYN, SYN+ACK, ACK, FIN+ACK, RST). Application TCP stream payloads and
//     pre-handshake dial failures are not emitted by [wiretest.Net].
//   - Topology events (partition, hold, host crash, and host pause) are omitted.
//
// Create a [*Writer] with [NewWriter] (passing [WithRawIP] for raw IP packet
// payloads), attach it via [wiretest.Net.AddObserver], and call [Writer.Flush]
// when done.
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
	optIFName    uint16 = 2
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
	maxRecentClosedFlows = 512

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

// Option configures a [*Writer] created by [NewWriter].
type Option struct {
	apply func(*writerConfig)
}

type writerConfig struct {
	rawIP   bool
	filter  func(wiretest.TraceEvent) bool
	comment string
	ifName  string
}

// WithRawIP configures [NewWriter] to write non-empty packet event payloads
// verbatim as LINKTYPE_RAW Enhanced Packet Blocks without synthetic IP or UDP
// wrappers. Captured packet bytes are truncated at 262,144 bytes, while each
// block's original length records max(len(payload), ev.PayloadLen) clamped to
// math.MaxUint32. TCP connection lifecycle events and empty payloads are
// skipped.
func WithRawIP() Option {
	return Option{apply: func(c *writerConfig) { c.rawIP = true }}
}

// WithFilter restricts recorded events to those for which fn returns true.
// Pass a filter such as ev.Kind != wiretest.TracePacketDelivered to avoid
// writing both sent and delivered blocks for each UDP datagram. Passing a nil
// fn clears any previously set filter.
func WithFilter(fn func(wiretest.TraceEvent) bool) Option {
	return Option{apply: func(c *writerConfig) { c.filter = fn }}
}

// WithComment attaches an opt_comment option to the PCAPNG Section Header
// Block (for example, to record a failing replay plan or test name).
func WithComment(text string) Option {
	return Option{apply: func(c *writerConfig) { c.comment = text }}
}

// WithInterfaceName attaches an if_name option to the PCAPNG Interface
// Description Block.
func WithInterfaceName(name string) Option {
	return Option{apply: func(c *writerConfig) { c.ifName = name }}
}

// Writer implements [wiretest.Observer] and encodes observed [wiretest.Net]
// events as PCAPNG Enhanced Packet Blocks:
//
//   - By default, UDP packet events ([wiretest.TracePacketSent],
//     [wiretest.TracePacketDelivered], [wiretest.TracePacketDropped], and
//     related packet kinds) are written as IPv4 or IPv6 UDP blocks carrying the
//     observed payload bytes.
//   - By default, TCP connection lifecycle events
//     ([wiretest.TraceConnDialed], [wiretest.TraceConnEstablished],
//     [wiretest.TraceConnAccepted], [wiretest.TraceConnDisconnected],
//     [wiretest.TraceConnClosed], [wiretest.TraceConnReset], and
//     [wiretest.TraceConnTimedOut]) are written synchronously as 0-byte
//     synthetic IPv4 or IPv6 TCP frames with SYN, SYN+ACK, ACK, FIN+ACK, or RST
//     flags and per-flow sequence and acknowledgment tracking keyed by
//     [wiretest.TraceEvent.ConnSeq] when non-zero (or by normalized endpoint
//     tuple when zero). Trailing [wiretest.TraceConnClosed] events after a flow
//     has emitted RST are suppressed while that flow remains in the bounded
//     512-flow recent-close history.
//   - With [WithRawIP], non-empty packet event payloads are written verbatim as
//     LINKTYPE_RAW blocks without synthetic IP or UDP wrappers, and TCP
//     connection lifecycle events are skipped.
//   - Every block records nanosecond timestamps from [wiretest.TraceEvent.At]
//     and an opt_comment annotation containing the event kind, sequence number,
//     flight delay, sampled delay (when distinct), and reason tag.
//     Topology-only and unknown events are omitted.
//
// Writer is safe for concurrent use across goroutines and [testing/synctest]
// bubble boundaries. Attach it to a [wiretest.Net] with
// [wiretest.Net.AddObserver] and call [Writer.Flush] when done.
type Writer struct {
	mu          lock.Mutex
	bw          *bufio.Writer
	rawIP       bool
	filter      func(wiretest.TraceEvent) bool
	comment     string
	ifName      string
	wroteHeader bool
	writing     bool
	pending     []pendingBlock
	waiters     []chan struct{}
	err         error
	count       uint64
	tcpFlows    map[tcpFlowKey]*tcpFlowState
	closedFlows map[tcpFlowKey]closedFlowEntry
	closedRing  []closedRingSlot
	closedPos   int
	closedGen   uint64
	pktBuf      []byte
	optBuf      []byte
}

type pendingBlock struct {
	data  []byte
	isEPB bool
}

type tcpFlowKey struct {
	connSeq uint64
	a, b    netip.AddrPort
}

type tcpFlowState struct {
	cli            netip.AddrPort
	srv            netip.AddrPort
	cliNorm        netip.AddrPort
	cliSeq         uint32
	srvSeq         uint32
	accepted       bool
	cliFIN         bool
	srvFIN         bool
	lastFINFromCli bool
	reset          bool
}

type closedFlowEntry struct {
	st  tcpFlowState
	gen uint64
}

type closedRingSlot struct {
	key tcpFlowKey
	gen uint64
}

type tcpSegment struct {
	from  netip.AddrPort
	to    netip.AddrPort
	flags uint8
	seq   uint32
	ack   uint32
}

// NewWriter returns a [Writer] writing PCAPNG blocks to w configured by opts.
// Panics if w is nil.
func NewWriter(w io.Writer, opts ...Option) *Writer {
	if w == nil {
		panic("wiretest/pcapng: NewWriter requires non-nil io.Writer")
	}
	var cfg writerConfig
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(&cfg)
		}
	}
	return &Writer{
		bw:      bufio.NewWriter(w),
		rawIP:   cfg.rawIP,
		filter:  cfg.filter,
		comment: cfg.comment,
		ifName:  cfg.ifName,
	}
}

// OnEvent writes ev as an Enhanced Packet Block without retaining payload.
// Topology and unknown events are skipped; writers configured with [WithRawIP]
// also skip TCP connection lifecycle events and empty payloads.
func (w *Writer) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	isTCP := false
	emit := true
	if w.rawIP {
		if !isPacketEvent(ev.Kind) || len(payload) == 0 {
			return
		}
		if w.filter != nil && !w.filter(ev) {
			return
		}
	} else if isPacketEvent(ev.Kind) {
		if w.filter != nil && !w.filter(ev) {
			return
		}
	} else if isTCPEvent(ev.Kind) {
		isTCP = true
		if w.filter != nil && !w.filter(ev) {
			emit = false
		}
	} else {
		return
	}

	w.mu.Lock()
	if w.err != nil {
		w.mu.Unlock()
		return
	}
	w.handleEventLocked(ev, payload, isTCP, emit)
	if w.writing || len(w.pending) == 0 {
		w.mu.Unlock()
		return
	}
	w.writing = true
	w.mu.Unlock()

	_ = w.drain(false)
}

// Flush ensures the PCAPNG header has been emitted and flushes buffered bytes
// to the underlying writer. Returns the first write error encountered, if any.
func (w *Writer) Flush() error {
	for {
		w.mu.Lock()
		if w.err != nil {
			err := w.err
			w.mu.Unlock()
			return err
		}
		if w.writing {
			ch := make(chan struct{})
			w.waiters = append(w.waiters, ch)
			w.mu.Unlock()
			<-ch
			continue
		}
		w.ensureHeaderLocked()
		w.writing = true
		w.mu.Unlock()
		return w.drain(true)
	}
}

func (w *Writer) finishWritingLocked() {
	w.writing = false
	for _, ch := range w.waiters {
		close(ch)
	}
	w.waiters = nil
}

func (w *Writer) drain(flush bool) error {
	finished := false
	defer func() {
		if !finished {
			w.mu.Lock()
			w.finishWritingLocked()
			w.mu.Unlock()
		}
	}()

	for {
		w.mu.Lock()
		if w.err != nil {
			err := w.err
			clear(w.pending)
			w.pending = nil
			w.finishWritingLocked()
			finished = true
			w.mu.Unlock()
			return err
		}
		if len(w.pending) == 0 {
			if !flush {
				w.finishWritingLocked()
				finished = true
				w.mu.Unlock()
				return nil
			}
			w.mu.Unlock()

			err := w.bw.Flush()
			w.mu.Lock()
			if err != nil && w.err == nil {
				w.err = err
			}
			retErr := w.err
			if retErr == nil && len(w.pending) > 0 {
				w.mu.Unlock()
				continue
			}
			w.finishWritingLocked()
			finished = true
			w.mu.Unlock()
			return retErr
		}
		blk := w.pending[0]
		w.pending[0] = pendingBlock{}
		w.pending = w.pending[1:]
		if len(w.pending) == 0 {
			w.pending = w.pending[:0]
		}
		w.mu.Unlock()

		_, err := w.bw.Write(blk.data)
		w.mu.Lock()
		if err != nil {
			if w.err == nil {
				w.err = err
			}
			clear(w.pending)
			w.pending = nil
			w.finishWritingLocked()
			finished = true
			w.mu.Unlock()
			return err
		}
		if blk.isEPB {
			w.count++
		}
		w.mu.Unlock()
	}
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

func (w *Writer) ensureHeaderLocked() {
	if w.wroteHeader {
		return
	}
	w.queueSHBLocked()
	w.queueIDBLocked()
	w.wroteHeader = true
}

func (w *Writer) queueSHBLocked() {
	w.optBuf = w.optBuf[:0]
	if w.comment != "" {
		w.optBuf = appendOption(w.optBuf, optComment, []byte(w.comment))
	}
	w.optBuf = appendOption(w.optBuf, optSHBUser, []byte("wiretest/pcapng"))
	w.optBuf = appendEndOpt(w.optBuf)

	totalLen := uint32(12 + 16 + len(w.optBuf))
	var hdr [24]byte
	binary.LittleEndian.PutUint32(hdr[0:4], blockTypeSHB)
	binary.LittleEndian.PutUint32(hdr[4:8], totalLen)
	binary.LittleEndian.PutUint32(hdr[8:12], byteOrderMagic)
	binary.LittleEndian.PutUint16(hdr[12:14], pcapngMajor)
	binary.LittleEndian.PutUint16(hdr[14:16], pcapngMinor)
	binary.LittleEndian.PutUint64(hdr[16:24], sectionLenUnspecified)

	w.queueBlockLocked(hdr[:], nil, w.optBuf, totalLen, false)
}

func (w *Writer) queueIDBLocked() {
	w.optBuf = w.optBuf[:0]
	if w.ifName != "" {
		w.optBuf = appendOption(w.optBuf, optIFName, []byte(w.ifName))
	}
	w.optBuf = appendOption(w.optBuf, optIFTsResol, []byte{tsResolNanoseconds})
	w.optBuf = appendEndOpt(w.optBuf)

	totalLen := uint32(12 + 8 + len(w.optBuf))
	var hdr [16]byte
	binary.LittleEndian.PutUint32(hdr[0:4], blockTypeIDB)
	binary.LittleEndian.PutUint32(hdr[4:8], totalLen)
	binary.LittleEndian.PutUint16(hdr[8:10], linkTypeRaw)
	binary.LittleEndian.PutUint32(hdr[12:16], snapLenUnlimited)

	w.queueBlockLocked(hdr[:], nil, w.optBuf, totalLen, false)
}

func (w *Writer) handleEventLocked(ev wiretest.TraceEvent, payload []byte, isTCP, emit bool) {
	if w.rawIP {
		origLen := clampedOrigLen(0, len(payload), ev.PayloadLen)
		pkt := payload
		if len(pkt) > maxRawIPPacket {
			pkt = pkt[:maxRawIPPacket]
		}
		w.queuePacketEPBLocked(ev, pkt, origLen)
		return
	}
	if isTCP {
		w.handleTCPEventLocked(ev, payload, emit)
		return
	}
	pkt, origLen := buildIPUDP(w.pktBuf[:0], ev, payload)
	w.pktBuf = pkt
	w.queuePacketEPBLocked(ev, pkt, origLen)
}

func (w *Writer) queueTCPSegmentLocked(ev wiretest.TraceEvent, seg tcpSegment, payload []byte, emit bool) {
	if !emit {
		return
	}
	pkt, origLen := buildIPTCP(w.pktBuf[:0], ev, seg, payload)
	w.pktBuf = pkt
	w.queuePacketEPBLocked(ev, pkt, origLen)
}

func (w *Writer) queuePacketEPBLocked(ev wiretest.TraceEvent, pkt []byte, origLen uint32) {
	w.ensureHeaderLocked()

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

	w.queueBlockLocked(hdr[:], pkt, w.optBuf, totalLen, true)
}

func (w *Writer) queueBlockLocked(hdr, pkt, opts []byte, totalLen uint32, isEPB bool) {
	block := make([]byte, 0, totalLen)
	block = append(block, hdr...)
	if len(pkt) > 0 {
		block = append(block, pkt...)
		if pad := pad4(len(pkt)) - len(pkt); pad > 0 {
			var zeros [4]byte
			block = append(block, zeros[:pad]...)
		}
	}
	if len(opts) > 0 {
		block = append(block, opts...)
	}
	var tail [4]byte
	binary.LittleEndian.PutUint32(tail[:], totalLen)
	block = append(block, tail[:]...)
	w.pending = append(w.pending, pendingBlock{data: block, isEPB: isEPB})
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

func isTCPEvent(k wiretest.TraceKind) bool {
	switch k {
	case wiretest.TraceConnDialed,
		wiretest.TraceConnEstablished,
		wiretest.TraceConnAccepted,
		wiretest.TraceConnDisconnected,
		wiretest.TraceConnClosed,
		wiretest.TraceConnReset,
		wiretest.TraceConnTimedOut:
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

func makeTCPFlowKey(ev wiretest.TraceEvent) tcpFlowKey {
	if ev.ConnSeq != 0 {
		return tcpFlowKey{connSeq: ev.ConnSeq}
	}
	a := normalizeAddrPort(ev.From)
	b := normalizeAddrPort(ev.To)
	if a.Compare(b) > 0 {
		a, b = b, a
	}
	return tcpFlowKey{a: a, b: b}
}

func (w *Writer) recordClosedFlowLocked(key tcpFlowKey, st tcpFlowState) {
	if w.closedFlows == nil {
		w.closedFlows = make(map[tcpFlowKey]closedFlowEntry)
		w.closedRing = make([]closedRingSlot, maxRecentClosedFlows)
	}
	slot := w.closedRing[w.closedPos]
	if slot.gen != 0 {
		if cur, ok := w.closedFlows[slot.key]; ok && cur.gen == slot.gen {
			delete(w.closedFlows, slot.key)
		}
	}
	w.closedGen++
	gen := w.closedGen
	w.closedRing[w.closedPos] = closedRingSlot{key: key, gen: gen}
	w.closedPos = (w.closedPos + 1) % len(w.closedRing)
	w.closedFlows[key] = closedFlowEntry{st: st, gen: gen}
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

func (w *Writer) handleTCPEventLocked(ev wiretest.TraceEvent, payload []byte, emit bool) {
	fromNorm := normalizeAddrPort(ev.From)
	key := makeTCPFlowKey(ev)

	switch ev.Kind {
	case wiretest.TraceConnDialed:
		if ev.ConnSeq == 0 {
			delete(w.tcpFlows, key)
			delete(w.closedFlows, key)
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagSYN,
			seq:   initialTCPSeq,
			ack:   0,
		}
		w.queueTCPSegmentLocked(ev, seg, payload, emit)

	case wiretest.TraceConnEstablished:
		if ev.ConnSeq == 0 {
			delete(w.closedFlows, key)
		}
		if w.tcpFlows == nil {
			w.tcpFlows = make(map[tcpFlowKey]*tcpFlowState)
		}
		f := &tcpFlowState{
			cli:     ev.From,
			srv:     ev.To,
			cliNorm: fromNorm,
			cliSeq:  initialTCPSeq + 1,
			srvSeq:  initialTCPSeq,
		}
		w.tcpFlows[key] = f
		seg := tcpSegment{
			from:  ev.To,
			to:    ev.From,
			flags: tcpFlagSYN | tcpFlagACK,
			seq:   f.srvSeq,
			ack:   f.cliSeq,
		}
		f.srvSeq++
		w.queueTCPSegmentLocked(ev, seg, payload, emit)

	case wiretest.TraceConnAccepted:
		if f := w.tcpFlows[key]; f != nil {
			f.accepted = true
			seg := tcpSegment{
				from:  ev.From,
				to:    ev.To,
				flags: tcpFlagACK,
				seq:   f.cliSeq,
				ack:   f.srvSeq,
			}
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		if entry, ok := w.closedFlows[key]; ok {
			entry.st.accepted = true
			w.closedFlows[key] = entry
			seg := tcpSegment{
				from:  ev.From,
				to:    ev.To,
				flags: tcpFlagACK,
				seq:   entry.st.cliSeq,
				ack:   entry.st.srvSeq,
			}
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagACK,
			seq:   initialTCPSeq + 1,
			ack:   initialTCPSeq + 1,
		}
		w.queueTCPSegmentLocked(ev, seg, payload, emit)

	case wiretest.TraceConnDisconnected:
		if f := w.tcpFlows[key]; f != nil {
			seg := closeSegment(f, ev, fromNorm)
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		if entry, ok := w.closedFlows[key]; ok {
			seg := closeSegment(&entry.st, ev, fromNorm)
			w.closedFlows[key] = entry
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		st := tcpFlowState{
			cli:     ev.From,
			srv:     ev.To,
			cliNorm: fromNorm,
			cliSeq:  initialTCPSeq + 1,
			srvSeq:  initialTCPSeq + 1,
		}
		seg := closeSegment(&st, ev, fromNorm)
		w.recordClosedFlowLocked(key, st)
		w.queueTCPSegmentLocked(ev, seg, payload, emit)

	case wiretest.TraceConnClosed:
		if f := w.tcpFlows[key]; f != nil {
			seg := closeSegment(f, ev, fromNorm)
			delete(w.tcpFlows, key)
			w.recordClosedFlowLocked(key, *f)
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		if entry, ok := w.closedFlows[key]; ok {
			if entry.st.reset {
				return
			}
			seg := closeSegment(&entry.st, ev, fromNorm)
			w.closedFlows[key] = entry
			w.queueTCPSegmentLocked(ev, seg, payload, emit)
			return
		}
		st := tcpFlowState{
			cli:     ev.From,
			srv:     ev.To,
			cliNorm: fromNorm,
			cliSeq:  initialTCPSeq + 1,
			srvSeq:  initialTCPSeq + 1,
		}
		seg := closeSegment(&st, ev, fromNorm)
		w.recordClosedFlowLocked(key, st)
		w.queueTCPSegmentLocked(ev, seg, payload, emit)

	case wiretest.TraceConnReset, wiretest.TraceConnTimedOut:
		seq := initialTCPSeq
		if f := w.tcpFlows[key]; f != nil {
			if fromNorm == f.cliNorm {
				seq = f.cliSeq
			} else {
				seq = f.srvSeq
			}
			f.reset = true
			delete(w.tcpFlows, key)
			w.recordClosedFlowLocked(key, *f)
		} else if entry, ok := w.closedFlows[key]; ok {
			if fromNorm == entry.st.cliNorm {
				seq = entry.st.cliSeq
			} else {
				seq = entry.st.srvSeq
			}
			entry.st.reset = true
			w.closedFlows[key] = entry
		} else {
			w.recordClosedFlowLocked(key, tcpFlowState{
				cli:     ev.From,
				srv:     ev.To,
				cliNorm: fromNorm,
				cliSeq:  initialTCPSeq + 1,
				srvSeq:  initialTCPSeq + 1,
				reset:   true,
			})
		}
		seg := tcpSegment{
			from:  ev.From,
			to:    ev.To,
			flags: tcpFlagRST,
			seq:   seq,
			ack:   0,
		}
		w.queueTCPSegmentLocked(ev, seg, payload, emit)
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
	b.WriteString(ev.Kind.String())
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
