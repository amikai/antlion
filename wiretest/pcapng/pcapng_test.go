package pcapng_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/pcapng"
)

type parsedBlock struct {
	typ  uint32
	body []byte
}

func parseBlocks(t *testing.T, raw []byte) []parsedBlock {
	t.Helper()
	var blocks []parsedBlock
	for off := 0; off < len(raw); {
		if off+12 > len(raw) {
			t.Fatalf("truncated block header at offset %d (len=%d)", off, len(raw))
		}
		typ := binary.LittleEndian.Uint32(raw[off : off+4])
		totalLen := int(binary.LittleEndian.Uint32(raw[off+4 : off+8]))
		if totalLen < 12 || totalLen%4 != 0 {
			t.Fatalf("invalid block totalLen=%d at offset %d", totalLen, off)
		}
		if off+totalLen > len(raw) {
			t.Fatalf("block extends past EOF: off=%d totalLen=%d len=%d", off, totalLen, len(raw))
		}
		endLen := int(binary.LittleEndian.Uint32(raw[off+totalLen-4 : off+totalLen]))
		if endLen != totalLen {
			t.Fatalf("mismatched trailing length: start=%d end=%d at offset %d", totalLen, endLen, off)
		}
		blocks = append(blocks, parsedBlock{
			typ:  typ,
			body: raw[off+8 : off+totalLen-4],
		})
		off += totalLen
	}
	return blocks
}

func parseOptions(t *testing.T, data []byte) map[uint16][]byte {
	t.Helper()
	opts := make(map[uint16][]byte)
	for off := 0; off < len(data); {
		if off+4 > len(data) {
			t.Fatalf("truncated option header at offset %d", off)
		}
		code := binary.LittleEndian.Uint16(data[off : off+2])
		length := int(binary.LittleEndian.Uint16(data[off+2 : off+4]))
		off += 4
		if code == 0 {
			break
		}
		padded := (length + 3) &^ 3
		if off+padded > len(data) {
			t.Fatalf("option %d extends past block body (length=%d padded=%d)", code, length, padded)
		}
		opts[code] = data[off : off+length]
		off += padded
	}
	return opts
}

func verifyIPv4Checksum(b []byte) bool {
	if len(b) < 20 {
		return false
	}
	var sum uint32
	for i := 0; i < 20; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	for sum>>16 != 0 {
		sum = (sum & 0xFFFF) + (sum >> 16)
	}
	return uint16(sum) == 0xFFFF
}

type scriptPolicy struct {
	step int
}

func (p *scriptPolicy) PreFanout(info wiretest.PacketInfo) (wiretest.PacketAction, error) {
	return wiretest.PacketAction{}, nil
}

func (p *scriptPolicy) PostFanout(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
	p.step++
	switch p.step {
	case 1:
		return wiretest.PacketAction{}, false
	case 2:
		return wiretest.PacketAction{}.Drop(), true
	case 3:
		return wiretest.PacketAction{}.Hold(), true
	case 4:
		return wiretest.PacketAction{}.Corrupt(0, 0xFF), true
	default:
		return wiretest.PacketAction{}, false
	}
}

func TestWriterCapturesWiretestNetEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(42)
		defer vnet.Close()

		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		detach := vnet.AddObserver(w)
		defer detach()

		vnet.AddPacketPolicy(&scriptPolicy{})

		srv := vnet.MustListenPacket("udp", "10.0.0.1:5000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:6000")
		defer srv.Close()
		defer cli.Close()

		t0 := time.Now()
		for _, msg := range []string{"ok-1", "drop-2", "hold-3", "corrupt-4"} {
			if _, err := cli.WriteTo([]byte(msg), srv.LocalAddr()); err != nil {
				t.Fatalf("WriteTo(%q): %v", msg, err)
			}
		}

		time.Sleep(5 * time.Millisecond)
		vnet.Release(cli.LocalAddr(), srv.LocalAddr())
		time.Sleep(5 * time.Millisecond)

		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := w.Err(); err != nil {
			t.Fatalf("Err: %v", err)
		}
		if w.Count() == 0 {
			t.Fatal("expected recorded EPB blocks")
		}

		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != int(w.Count())+2 {
			t.Fatalf("block count = %d, want %d (SHB + IDB + %d EPB)", len(blocks), w.Count()+2, w.Count())
		}

		shb := blocks[0]
		if shb.typ != 0x0A0D0D0A {
			t.Fatalf("SHB type = 0x%x, want 0x0a0d0d0a", shb.typ)
		}
		if got := binary.LittleEndian.Uint32(shb.body[0:4]); got != 0x1A2B3C4D {
			t.Fatalf("SHB byte-order magic = 0x%x, want 0x1a2b3c4d", got)
		}
		if maj, min := binary.LittleEndian.Uint16(shb.body[4:6]), binary.LittleEndian.Uint16(shb.body[6:8]); maj != 1 || min != 0 {
			t.Fatalf("SHB version = %d.%d, want 1.0", maj, min)
		}

		idb := blocks[1]
		if idb.typ != 0x00000001 {
			t.Fatalf("IDB type = 0x%x, want 0x1", idb.typ)
		}
		if lt := binary.LittleEndian.Uint16(idb.body[0:2]); lt != 101 {
			t.Fatalf("IDB LinkType = %d, want 101 (LINKTYPE_RAW)", lt)
		}
		idbOpts := parseOptions(t, idb.body[8:])
		if len(idbOpts[9]) != 1 || idbOpts[9][0] != 9 {
			t.Fatalf("IDB if_tsresol = %v, want [9]", idbOpts[9])
		}

		var comments []string
		var payloads []string
		var prevTS uint64
		for i, blk := range blocks[2:] {
			if blk.typ != 0x00000006 {
				t.Fatalf("block[%d] type = 0x%x, want EPB 0x6", i+2, blk.typ)
			}
			tsHi := binary.LittleEndian.Uint32(blk.body[4:8])
			tsLo := binary.LittleEndian.Uint32(blk.body[8:12])
			ts := uint64(tsHi)<<32 | uint64(tsLo)
			if i > 0 && ts < prevTS {
				t.Fatalf("timestamps went backwards: %d < %d", ts, prevTS)
			}
			if ts < uint64(t0.UnixNano()) {
				t.Fatalf("timestamp %d precedes test start %d", ts, t0.UnixNano())
			}
			prevTS = ts

			capLen := int(binary.LittleEndian.Uint32(blk.body[12:16]))
			origLen := int(binary.LittleEndian.Uint32(blk.body[16:20]))
			if capLen != origLen {
				t.Fatalf("capLen=%d != origLen=%d", capLen, origLen)
			}
			pkt := blk.body[20 : 20+capLen]
			if !verifyIPv4Checksum(pkt) {
				t.Fatalf("block[%d] has invalid IPv4 checksum", i+2)
			}
			if pkt[9] != 17 {
				t.Fatalf("block[%d] IP proto = %d, want 17 (UDP)", i+2, pkt[9])
			}
			udp := pkt[20:]
			payload := udp[8:]
			payloads = append(payloads, string(payload))

			padded := (capLen + 3) &^ 3
			opts := parseOptions(t, blk.body[20+padded:])
			comments = append(comments, string(opts[1]))
		}

		allComments := strings.Join(comments, "\n")
		for _, want := range []string{"sent", "drop", "hold", "release", "modify", "deliver"} {
			if !strings.Contains(allComments, want) {
				t.Errorf("comments missing %q:\n%s", want, allComments)
			}
		}

		foundCorrupted := false
		for _, p := range payloads {
			if p == string([]byte{'c' ^ 0xFF, 'o', 'r', 'r', 'u', 'p', 't', '-', '4'}) {
				foundCorrupted = true
				break
			}
		}
		if !foundCorrupted {
			t.Errorf("expected corrupted payload in captured EPBs, got %q", payloads)
		}
	})
}

func TestWriterIPv6AndErrors(t *testing.T) {
	errBoom := errors.New("disk full")
	w := pcapng.NewWriter(errWriter{err: errBoom})
	w.OnEvent(wiretest.TraceEvent{
		Seq:  1,
		At:   time.Unix(100, 500),
		Kind: wiretest.TracePacketSent,
		From: netip.MustParseAddrPort("[::1]:1234"),
		To:   netip.MustParseAddrPort("[::1]:5678"),
	}, []byte("hello"))
	if !errors.Is(w.Flush(), errBoom) {
		t.Fatalf("Flush() = %v, want %v", w.Flush(), errBoom)
	}
	if !errors.Is(w.Err(), errBoom) {
		t.Fatalf("Err() = %v, want %v", w.Err(), errBoom)
	}
	countAfterErr := w.Count()
	w.OnEvent(wiretest.TraceEvent{
		Seq:  2,
		At:   time.Unix(100, 600),
		Kind: wiretest.TracePacketSent,
		From: netip.MustParseAddrPort("[::1]:1234"),
		To:   netip.MustParseAddrPort("[::1]:5678"),
	}, []byte("ignored"))
	if w.Count() != countAfterErr {
		t.Fatalf("Count() advanced after error: %d -> %d", countAfterErr, w.Count())
	}

	var buf bytes.Buffer
	w6 := pcapng.NewWriter(&buf)
	w6.OnEvent(wiretest.TraceEvent{
		Seq:        7,
		At:         time.Unix(100, 999),
		Kind:       wiretest.TracePacketModified,
		From:       netip.MustParseAddrPort("[2001:db8::1]:1111"),
		To:         netip.MustParseAddrPort("[2001:db8::2]:2222"),
		PayloadLen: 5,
		TotalDelay: 3 * time.Millisecond,
		Reason:     "corrupt",
	}, []byte("hello"))
	if err := w6.Flush(); err != nil {
		t.Fatal(err)
	}
	blocks := parseBlocks(t, buf.Bytes())
	if len(blocks) != 3 {
		t.Fatalf("got %d blocks, want 3", len(blocks))
	}
	epb := blocks[2]
	capLen := int(binary.LittleEndian.Uint32(epb.body[12:16]))
	pkt := epb.body[20 : 20+capLen]
	if pkt[0]>>4 != 6 {
		t.Fatalf("IP version = %d, want 6", pkt[0]>>4)
	}
	if pkt[6] != 17 {
		t.Fatalf("IPv6 next header = %d, want 17 (UDP)", pkt[6])
	}
	if got := binary.BigEndian.Uint16(pkt[40:42]); got != 1111 {
		t.Fatalf("UDP src port = %d, want 1111", got)
	}
	if got := binary.BigEndian.Uint16(pkt[42:44]); got != 2222 {
		t.Fatalf("UDP dst port = %d, want 2222", got)
	}
	opts := parseOptions(t, epb.body[20+((capLen+3)&^3):])
	comment := string(opts[1])
	for _, want := range []string{"modify", "seq=7", "delay=3ms", "reason=corrupt"} {
		if !strings.Contains(comment, want) {
			t.Errorf("comment %q missing %q", comment, want)
		}
	}
}

type errWriter struct {
	err error
}

func (e errWriter) Write([]byte) (int, error) { return 0, e.err }

func verifyTCPv4Checksum(pkt []byte) bool {
	if len(pkt) < 40 {
		return false
	}
	tcp := pkt[20:]
	var sum uint32
	for _, seg := range [][]byte{pkt[12:16], pkt[16:20]} {
		for i := 0; i < len(seg); i += 2 {
			sum += uint32(binary.BigEndian.Uint16(seg[i : i+2]))
		}
	}
	sum += 6
	sum += uint32(len(tcp))
	for i := 0; i+1 < len(tcp); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(tcp[i : i+2]))
	}
	if len(tcp)%2 == 1 {
		sum += uint32(tcp[len(tcp)-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xFFFF) + (sum >> 16)
	}
	return uint16(sum) == 0xFFFF
}

func verifyTCPv6Checksum(pkt []byte) bool {
	if len(pkt) < 60 {
		return false
	}
	tcp := pkt[40:]
	var sum uint32
	for _, seg := range [][]byte{pkt[8:24], pkt[24:40]} {
		for i := 0; i < len(seg); i += 2 {
			sum += uint32(binary.BigEndian.Uint16(seg[i : i+2]))
		}
	}
	var pseudo [8]byte
	binary.BigEndian.PutUint32(pseudo[0:4], uint32(len(tcp)))
	pseudo[7] = 6
	for i := 0; i < len(pseudo); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(pseudo[i : i+2]))
	}
	for i := 0; i+1 < len(tcp); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(tcp[i : i+2]))
	}
	if len(tcp)%2 == 1 {
		sum += uint32(tcp[len(tcp)-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xFFFF) + (sum >> 16)
	}
	return uint16(sum) == 0xFFFF
}

func TestWriterTCPFramingAndFlags(t *testing.T) {
	const (
		flagFIN uint8 = 0x01
		flagSYN uint8 = 0x02
		flagRST uint8 = 0x04
		flagACK uint8 = 0x10
	)
	cases := []struct {
		name      string
		kind      wiretest.TraceKind
		wantFlags uint8
		wantLabel string
		wantSwap  bool
		wantSeq   uint32
		wantAck   uint32
	}{
		{name: "dial", kind: wiretest.TraceConnDialed, wantFlags: flagSYN, wantLabel: "dial", wantSeq: 1, wantAck: 0},
		{name: "established", kind: wiretest.TraceConnEstablished, wantFlags: flagSYN | flagACK, wantLabel: "established", wantSwap: true, wantSeq: 1, wantAck: 2},
		{name: "accept", kind: wiretest.TraceConnAccepted, wantFlags: flagACK, wantLabel: "accept", wantSeq: 2, wantAck: 2},
		{name: "disconnect", kind: wiretest.TraceConnDisconnected, wantFlags: flagFIN | flagACK, wantLabel: "disconnect", wantSeq: 2, wantAck: 2},
		{name: "close", kind: wiretest.TraceConnClosed, wantFlags: flagFIN | flagACK, wantLabel: "close", wantSwap: true, wantSeq: 2, wantAck: 3},
		{name: "reset", kind: wiretest.TraceConnReset, wantFlags: flagRST, wantLabel: "rst", wantSeq: 3, wantAck: 0},
		{name: "timeout", kind: wiretest.TraceConnTimedOut, wantFlags: flagRST, wantLabel: "timeout", wantSeq: 3, wantAck: 0},
	}

	for _, useV6 := range []bool{false, true} {
		from := netip.MustParseAddrPort("10.0.0.1:41000")
		to := netip.MustParseAddrPort("10.0.0.2:8080")
		if useV6 {
			from = netip.MustParseAddrPort("[2001:db8::1]:41000")
			to = netip.MustParseAddrPort("[2001:db8::2]:8080")
		}

		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		for i, tc := range cases {
			w.OnEvent(wiretest.TraceEvent{
				Seq:    uint64(i + 1),
				At:     time.Unix(1_700_000_000, int64(i*1000)),
				Kind:   tc.kind,
				From:   from,
				To:     to,
				Reason: tc.name,
			}, nil)
		}
		for _, kind := range []wiretest.TraceKind{
			wiretest.TracePartitionChanged,
			wiretest.TraceHoldChanged,
			wiretest.TraceHostCrashed,
			wiretest.TraceHostPaused,
		} {
			w.OnEvent(wiretest.TraceEvent{
				Seq:    100,
				At:     time.Unix(1_700_000_001, 0),
				Kind:   kind,
				From:   from,
				To:     to,
				Reason: "topo",
			}, nil)
		}

		if err := w.Flush(); err != nil {
			t.Fatalf("Flush (v6=%v): %v", useV6, err)
		}
		if got := w.Count(); got != uint64(len(cases)) {
			t.Fatalf("Count (v6=%v) = %d, want %d", useV6, got, len(cases))
		}

		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != len(cases)+2 {
			t.Fatalf("blocks (v6=%v) = %d, want %d", useV6, len(blocks), len(cases)+2)
		}

		for i, tc := range cases {
			epb := blocks[2+i]
			capLen := int(binary.LittleEndian.Uint32(epb.body[12:16]))
			origLen := int(binary.LittleEndian.Uint32(epb.body[16:20]))
			pkt := epb.body[20 : 20+capLen]

			wantFrom, wantTo := from, to
			if tc.wantSwap {
				wantFrom, wantTo = to, from
			}

			var tcp []byte
			if useV6 {
				if capLen != 60 || origLen != 60 {
					t.Fatalf("%s v6 len=(%d,%d), want (60,60)", tc.name, capLen, origLen)
				}
				if pkt[0]>>4 != 6 {
					t.Fatalf("%s v6 IP version = %d, want 6", tc.name, pkt[0]>>4)
				}
				if pkt[6] != 6 {
					t.Fatalf("%s v6 next header = %d, want 6 (TCP)", tc.name, pkt[6])
				}
				if got := netip.AddrFrom16([16]byte(pkt[8:24])); got != wantFrom.Addr() {
					t.Fatalf("%s v6 src IP = %v, want %v", tc.name, got, wantFrom.Addr())
				}
				if got := netip.AddrFrom16([16]byte(pkt[24:40])); got != wantTo.Addr() {
					t.Fatalf("%s v6 dst IP = %v, want %v", tc.name, got, wantTo.Addr())
				}
				if !verifyTCPv6Checksum(pkt) {
					t.Fatalf("%s v6 invalid TCP checksum", tc.name)
				}
				tcp = pkt[40:]
			} else {
				if capLen != 40 || origLen != 40 {
					t.Fatalf("%s v4 len=(%d,%d), want (40,40)", tc.name, capLen, origLen)
				}
				if !verifyIPv4Checksum(pkt) {
					t.Fatalf("%s v4 invalid IPv4 checksum", tc.name)
				}
				if pkt[9] != 6 {
					t.Fatalf("%s v4 IP proto = %d, want 6 (TCP)", tc.name, pkt[9])
				}
				if got := netip.AddrFrom4([4]byte(pkt[12:16])); got != wantFrom.Addr() {
					t.Fatalf("%s v4 src IP = %v, want %v", tc.name, got, wantFrom.Addr())
				}
				if got := netip.AddrFrom4([4]byte(pkt[16:20])); got != wantTo.Addr() {
					t.Fatalf("%s v4 dst IP = %v, want %v", tc.name, got, wantTo.Addr())
				}
				if !verifyTCPv4Checksum(pkt) {
					t.Fatalf("%s v4 invalid TCP checksum", tc.name)
				}
				tcp = pkt[20:]
			}

			if got := binary.BigEndian.Uint16(tcp[0:2]); got != wantFrom.Port() {
				t.Fatalf("%s src port = %d, want %d", tc.name, got, wantFrom.Port())
			}
			if got := binary.BigEndian.Uint16(tcp[2:4]); got != wantTo.Port() {
				t.Fatalf("%s dst port = %d, want %d", tc.name, got, wantTo.Port())
			}
			if got := binary.BigEndian.Uint32(tcp[4:8]); got != tc.wantSeq {
				t.Fatalf("%s TCP seq = %d, want %d", tc.name, got, tc.wantSeq)
			}
			if got := binary.BigEndian.Uint32(tcp[8:12]); got != tc.wantAck {
				t.Fatalf("%s TCP ack = %d, want %d", tc.name, got, tc.wantAck)
			}
			if tcp[12] != 0x50 {
				t.Fatalf("%s TCP data offset byte = 0x%02x, want 0x50", tc.name, tcp[12])
			}
			if tcp[13] != tc.wantFlags {
				t.Fatalf("%s TCP flags = 0x%02x, want 0x%02x", tc.name, tcp[13], tc.wantFlags)
			}

			opts := parseOptions(t, epb.body[20+((capLen+3)&^3):])
			if comment := string(opts[1]); !strings.Contains(comment, tc.wantLabel) {
				t.Errorf("%s comment %q missing %q", tc.name, comment, tc.wantLabel)
			}
		}
	}
}

func TestWriterTimestampsBeyond2262AndClamp(t *testing.T) {
	farFuture := time.Date(2300, time.June, 15, 12, 30, 45, 987654321, time.UTC)
	wantFarFuture := uint64(farFuture.Unix())*uint64(time.Second) + uint64(farFuture.Nanosecond())
	if farFuture.UnixNano() >= 0 {
		t.Fatalf("expected farFuture.UnixNano() to overflow int64, got %d", farFuture.UnixNano())
	}

	beyondUint64 := time.Date(2600, time.January, 1, 0, 0, 0, 0, time.UTC)
	beforeEpoch := time.Date(1969, time.December, 31, 23, 59, 59, 500, time.UTC)

	tests := []struct {
		name string
		at   time.Time
		want uint64
	}{
		{name: "zero", at: time.Time{}, want: 0},
		{name: "pre-epoch", at: beforeEpoch, want: 0},
		{name: "year-2300", at: farFuture, want: wantFarFuture},
		{name: "beyond-2554-clamps", at: beyondUint64, want: math.MaxUint64},
	}

	var buf bytes.Buffer
	w := pcapng.NewWriter(&buf)
	for i, tc := range tests {
		w.OnEvent(wiretest.TraceEvent{
			Seq:  uint64(i + 1),
			At:   tc.at,
			Kind: wiretest.TracePacketSent,
			From: netip.MustParseAddrPort("10.0.0.1:1000"),
			To:   netip.MustParseAddrPort("10.0.0.2:2000"),
		}, []byte("ts"))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	blocks := parseBlocks(t, buf.Bytes())
	if len(blocks) != len(tests)+2 {
		t.Fatalf("blocks = %d, want %d", len(blocks), len(tests)+2)
	}
	for i, tc := range tests {
		epb := blocks[2+i]
		tsHi := binary.LittleEndian.Uint32(epb.body[4:8])
		tsLo := binary.LittleEndian.Uint32(epb.body[8:12])
		got := uint64(tsHi)<<32 | uint64(tsLo)
		if got != tc.want {
			t.Errorf("%s timestamp = %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestWriterOrigLenClampedToMaxUint32(t *testing.T) {
	var buf bytes.Buffer
	w := pcapng.NewWriter(&buf)

	w.OnEvent(wiretest.TraceEvent{
		Seq:        1,
		At:         time.Unix(100, 0),
		Kind:       wiretest.TracePacketSent,
		From:       netip.MustParseAddrPort("10.0.0.1:1000"),
		To:         netip.MustParseAddrPort("10.0.0.2:2000"),
		PayloadLen: math.MaxInt,
	}, []byte("hi"))
	w.OnEvent(wiretest.TraceEvent{
		Seq:        2,
		At:         time.Unix(100, 1),
		Kind:       wiretest.TraceConnDialed,
		From:       netip.MustParseAddrPort("10.0.0.1:1000"),
		To:         netip.MustParseAddrPort("10.0.0.2:2000"),
		PayloadLen: int(math.MaxUint32),
	}, nil)

	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	blocks := parseBlocks(t, buf.Bytes())
	if len(blocks) != 4 {
		t.Fatalf("blocks = %d, want 4", len(blocks))
	}

	udpEPB := blocks[2]
	if capLen := binary.LittleEndian.Uint32(udpEPB.body[12:16]); capLen != 20+8+2 {
		t.Errorf("UDP capLen = %d, want %d", capLen, 20+8+2)
	}
	if origLen := binary.LittleEndian.Uint32(udpEPB.body[16:20]); origLen != math.MaxUint32 {
		t.Errorf("UDP origLen = %d, want math.MaxUint32 (%d)", origLen, uint32(math.MaxUint32))
	}

	tcpEPB := blocks[3]
	if capLen := binary.LittleEndian.Uint32(tcpEPB.body[12:16]); capLen != 20+20 {
		t.Errorf("TCP capLen = %d, want %d", capLen, 20+20)
	}
	if origLen := binary.LittleEndian.Uint32(tcpEPB.body[16:20]); origLen != math.MaxUint32 {
		t.Errorf("TCP origLen = %d, want math.MaxUint32 (%d)", origLen, uint32(math.MaxUint32))
	}
}

type tcpFrame struct {
	src     netip.AddrPort
	dst     netip.AddrPort
	flags   uint8
	seq     uint32
	ack     uint32
	comment string
}

func readTCPFrames(t *testing.T, raw []byte) []tcpFrame {
	t.Helper()
	var out []tcpFrame
	for _, blk := range parseBlocks(t, raw)[2:] {
		capLen := int(binary.LittleEndian.Uint32(blk.body[12:16]))
		pkt := blk.body[20 : 20+capLen]
		if pkt[9] != 6 {
			continue
		}
		if !verifyIPv4Checksum(pkt) || !verifyTCPv4Checksum(pkt) {
			t.Fatalf("invalid IPv4/TCP checksum")
		}
		tcp := pkt[20:]
		opts := parseOptions(t, blk.body[20+((capLen+3)&^3):])
		out = append(out, tcpFrame{
			src:     netip.AddrPortFrom(netip.AddrFrom4([4]byte(pkt[12:16])), binary.BigEndian.Uint16(tcp[0:2])),
			dst:     netip.AddrPortFrom(netip.AddrFrom4([4]byte(pkt[16:20])), binary.BigEndian.Uint16(tcp[2:4])),
			flags:   tcp[13],
			seq:     binary.BigEndian.Uint32(tcp[4:8]),
			ack:     binary.BigEndian.Uint32(tcp[8:12]),
			comment: string(opts[1]),
		})
	}
	return out
}

func assertTCPFrames(t *testing.T, got, want []tcpFrame) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("frames len=%d, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		g := got[i]
		g.comment = ""
		if g != want[i] {
			t.Errorf("frame[%d] = %+v (comment=%q), want %+v", i, g, got[i].comment, want[i])
		}
	}
}

func TestWriterCapturesWiretestNetTCPEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(7)
		defer vnet.Close()

		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		detach := vnet.AddObserver(w)
		defer detach()

		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		defer ln.Close()

		cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		srvConn, err := ln.Accept()
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
		srv := srvConn.(*wiretest.StreamConn)

		vnet.Isolate(ln.Addr())
		vnet.HealAll()

		if err := srv.Reset(); err != nil {
			t.Fatalf("srv.Reset: %v", err)
		}
		_ = cli.Close()
		_ = srv.Close()

		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != int(w.Count())+2 {
			t.Fatalf("blocks = %d, want %d", len(blocks), w.Count()+2)
		}

		wantCli := netip.MustParseAddrPort(cli.LocalAddr().String())
		wantSrv := netip.MustParseAddrPort(srv.LocalAddr().String())
		want := []tcpFrame{
			{src: wantCli, dst: wantSrv, flags: 0x02, seq: 1, ack: 0},
			{src: wantSrv, dst: wantCli, flags: 0x12, seq: 1, ack: 2},
			{src: wantCli, dst: wantSrv, flags: 0x10, seq: 2, ack: 2},
			{src: wantSrv, dst: wantCli, flags: 0x04, seq: 2, ack: 0},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})
}

func TestWriterTCPInterleavedUDPAndLifecycle(t *testing.T) {
	const (
		flagFIN uint8 = 0x01
		flagSYN uint8 = 0x02
		flagACK uint8 = 0x10
	)
	cli := netip.MustParseAddrPort("10.0.0.10:50000")
	srv := netip.MustParseAddrPort("10.0.0.20:8443")
	udpCli := netip.MustParseAddrPort("10.0.0.10:51000")
	udpSrv := netip.MustParseAddrPort("10.0.0.20:53")

	t.Run("interleaved-udp-does-not-perturb-tcp-seq", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		for s := uint64(2); s <= 10; s++ {
			w.OnEvent(wiretest.TraceEvent{Seq: s, Kind: wiretest.TracePacketSent, From: udpCli, To: udpSrv}, []byte("udp"))
		}
		w.OnEvent(wiretest.TraceEvent{Seq: 11, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 12, Kind: wiretest.TracePacketDelivered, From: udpCli, To: udpSrv}, []byte("udp"))
		w.OnEvent(wiretest.TraceEvent{Seq: 13, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 14, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("bidirectional-fin-client-disconnect-then-closed-and-redial", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, Kind: wiretest.TraceConnDisconnected, From: cli, To: srv, Reason: "disconnect"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 6, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 7, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 8, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: srv, dst: cli, flags: flagFIN | flagACK, seq: 2, ack: 3},
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("bidirectional-fin-server-disconnect-then-closed", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, Kind: wiretest.TraceConnDisconnected, From: srv, To: cli, Reason: "disconnect"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: srv, dst: cli, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 3},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("established-without-dial", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("established-followed-by-closed-clears-state", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, Kind: wiretest.TraceConnDisconnected, From: cli, To: srv, Reason: "disconnect"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		got := readTCPFrames(t, buf.Bytes())
		last := got[len(got)-1]
		last.comment = ""
		want := tcpFrame{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2}
		if last != want {
			t.Fatalf("last segment = %+v, want %+v", last, want)
		}
	})

	t.Run("closed-without-reason-still-moves-to-closed-flows", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, ConnSeq: 42, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, ConnSeq: 42, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, ConnSeq: 42, Kind: wiretest.TraceConnClosed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, ConnSeq: 42, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 3, ack: 2},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("closed-before-client-disconnect", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, ConnSeq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, ConnSeq: 1, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, ConnSeq: 1, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, ConnSeq: 1, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, ConnSeq: 1, Kind: wiretest.TraceConnDisconnected, From: cli, To: srv, Reason: "disconnect"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: srv, dst: cli, flags: flagFIN | flagACK, seq: 2, ack: 3},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("closed-before-server-disconnect", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, ConnSeq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, ConnSeq: 1, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, ConnSeq: 1, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, ConnSeq: 1, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, ConnSeq: 1, Kind: wiretest.TraceConnDisconnected, From: srv, To: cli, Reason: "disconnect"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: srv, dst: cli, flags: flagFIN | flagACK, seq: 2, ack: 3},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("both-disconnect-then-closed-emits-final-ack", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, ConnSeq: 1, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, ConnSeq: 1, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, ConnSeq: 1, Kind: wiretest.TraceConnAccepted, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, ConnSeq: 1, Kind: wiretest.TraceConnDisconnected, From: cli, To: srv, Reason: "disconnect"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 5, ConnSeq: 1, Kind: wiretest.TraceConnDisconnected, From: srv, To: cli, Reason: "disconnect"}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 6, ConnSeq: 1, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		want := []tcpFrame{
			{src: cli, dst: srv, flags: flagSYN, seq: 1, ack: 0},
			{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2},
			{src: cli, dst: srv, flags: flagACK, seq: 2, ack: 2},
			{src: cli, dst: srv, flags: flagFIN | flagACK, seq: 2, ack: 2},
			{src: srv, dst: cli, flags: flagFIN | flagACK, seq: 2, ack: 3},
			{src: cli, dst: srv, flags: flagACK, seq: 3, ack: 3},
		}
		assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
	})

	t.Run("repeated-established-overwrites-stale-flow-state", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TraceConnReset, From: srv, To: cli}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		got := readTCPFrames(t, buf.Bytes())
		last := got[len(got)-1]
		last.comment = ""
		want := tcpFrame{src: srv, dst: cli, flags: flagSYN | flagACK, seq: 1, ack: 2}
		if last != want {
			t.Fatalf("second Established = %+v, want %+v", last, want)
		}
	})

	t.Run("writer-attached-between-dial-and-accept-keeps-monotonic-seq", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})
}

type pauseObserver struct {
	kind    wiretest.TraceKind
	reason  string
	connSeq uint64
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (o *pauseObserver) OnEvent(ev wiretest.TraceEvent, _ []byte) {
	if ev.Kind == o.kind && (o.reason == "" || ev.Reason == o.reason) && (o.connSeq == 0 || ev.ConnSeq == o.connSeq) {
		var wait bool
		o.once.Do(func() {
			close(o.entered)
			wait = true
		})
		if wait {
			<-o.release
		}
	}
}

type flushPerEventObserver struct {
	pw *pcapng.Writer
}

func (o *flushPerEventObserver) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	prev := o.pw.Count()
	o.pw.OnEvent(ev, payload)
	if o.pw.Count() != prev {
		_ = o.pw.Flush()
	}
}

func TestWriterTCPConcurrentAcceptAndLateDisconnect(t *testing.T) {
	const (
		flagFIN uint8 = 0x01
		flagSYN uint8 = 0x02
		flagRST uint8 = 0x04
		flagACK uint8 = 0x10
	)

	t.Run("concurrent-accept-overtaking-established", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnEstablished,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dialDone := make(chan dialRes, 1)
			go func() {
				c, err := vnet.Dial("tcp", "10.0.0.1:8080")
				dialDone <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			srv, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept: %v", err)
			}
			close(pause.release)

			dr := <-dialDone
			if dr.err != nil {
				t.Fatalf("Dial: %v", dr.err)
			}
			cli := dr.conn
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("late-disconnect-after-closed-via-cut-after-bytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}

			cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirInbound, 1, false)
			if _, err := srv.Write([]byte{'x'}); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}
			if err := srv.Close(); err != nil {
				t.Fatalf("srv.Close: %v", err)
			}
			var one [1]byte
			if _, err := io.ReadFull(cli, one[:]); err != nil {
				t.Fatalf("cli ReadFull: %v", err)
			}
			_ = cli.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
				{src: srvAP, dst: cliAP, flags: flagFIN | flagACK, seq: 2, ack: 3},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("concurrent-accept-with-immediate-server-reset-before-established", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnEstablished,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dialDone := make(chan dialRes, 1)
			go func() {
				c, err := vnet.Dial("tcp", "10.0.0.1:8080")
				dialDone <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			srv, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept: %v", err)
			}
			if err := srv.(*wiretest.StreamConn).Reset(); err != nil {
				close(pause.release)
				t.Fatalf("srv.Reset: %v", err)
			}
			close(pause.release)

			dr := <-dialDone
			if dr.err != nil {
				t.Fatalf("Dial: %v", dr.err)
			}
			cli := dr.conn
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: srvAP, dst: cliAP, flags: flagRST, seq: 2, ack: 0},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("reset-inside-on-accept-while-established-paused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnEstablished,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()
			ln.AddConnHook(wiretest.ConnHook{
				OnAccept: func(info wiretest.ConnInfo) {
					_ = info.Conn.Reset()
				},
			})

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dialDone := make(chan dialRes, 1)
			go func() {
				c, err := vnet.Dial("tcp", "10.0.0.1:8080")
				dialDone <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			srv, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept: %v", err)
			}
			close(pause.release)

			dr := <-dialDone
			if dr.err != nil {
				t.Fatalf("Dial: %v", dr.err)
			}
			cli := dr.conn
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: srvAP, dst: cliAP, flags: flagRST, seq: 2, ack: 0},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("concurrent-accept-with-immediate-server-disconnect-before-established", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnEstablished,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dialDone := make(chan dialRes, 1)
			go func() {
				c, err := vnet.Dial("tcp", "10.0.0.1:8080")
				dialDone <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			srv, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept: %v", err)
			}
			srv.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 1, false)
			if _, err := srv.Write([]byte{'x'}); err != nil {
				close(pause.release)
				t.Fatalf("srv.Write: %v", err)
			}
			close(pause.release)

			dr := <-dialDone
			if dr.err != nil {
				t.Fatalf("Dial: %v", dr.err)
			}
			cli := dr.conn
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: srvAP, dst: cliAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 3},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("on-accept-close-before-redial-does-not-leak-ack-into-next-handshake", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			const fixedLocal = "10.0.0.2:41000"
			removeHook := ln.AddConnHook(wiretest.ConnHook{
				OnAccept: func(info wiretest.ConnInfo) {
					_ = info.Conn.Close()
				},
			})

			cli1, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial1: %v", err)
			}
			_ = cli1.Close()
			srv1, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept1: %v", err)
			}
			_ = srv1.Close()
			removeHook()

			cli2, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial2: %v", err)
			}
			srv2, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept2: %v", err)
			}
			_ = cli2.Close()
			_ = srv2.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli2.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv2.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 3, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("delayed-close-from-previous-conn-does-not-mutate-redialed-conn", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnClosed,
				reason:  "closed",
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			const fixedLocal = "10.0.0.2:41001"
			cli1, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial1: %v", err)
			}
			srv1, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept1: %v", err)
			}
			_ = cli1.Close()

			closeDone := make(chan struct{})
			go func() {
				_ = srv1.Close()
				close(closeDone)
			}()

			<-pause.entered
			cli2, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				close(pause.release)
				t.Fatalf("Dial2: %v", err)
			}
			srv2, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept2: %v", err)
			}
			_ = cli2.Close()
			_ = srv2.Close()

			close(pause.release)
			<-closeDone

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli2.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv2.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("canceled-dial-with-paused-callback-does-not-corrupt-redial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnDialed,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			const fixedLocal = "10.0.0.2:41002"
			ctx1, cancel1 := context.WithCancel(context.Background())
			removeHook := ln.AddConnHook(wiretest.ConnHook{
				OnHandshake: func(wiretest.ConnInfo) {
					cancel1()
				},
			})

			dial1Done := make(chan error, 1)
			go func() {
				c, err := vnet.DialFromContext(ctx1, "tcp", fixedLocal, "10.0.0.1:8080")
				if c != nil {
					_ = c.Close()
				}
				dial1Done <- err
			}()

			<-pause.entered
			removeHook()

			cli2, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				close(pause.release)
				t.Fatalf("Dial2: %v", err)
			}
			srv2, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept2: %v", err)
			}
			_ = cli2.Close()
			_ = srv2.Close()

			close(pause.release)
			if err := <-dial1Done; err == nil {
				t.Fatal("expected canceled dial1 error")
			}

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli2.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv2.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("reopened-listener-with-paused-dial-preserves-new-handshake-ack", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnDialed,
				connSeq: 2,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln1 := vnet.MustListen("tcp", "10.0.0.1:8080")
			const fixedLocal = "10.0.0.2:41003"

			cli1, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial1: %v", err)
			}
			_ = cli1.Close()
			_ = ln1.Close()

			ln2 := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln2.Close()

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dial2Done := make(chan dialRes, 1)
			go func() {
				c, err := vnet.DialFromContext(context.Background(), "tcp", fixedLocal, "10.0.0.1:8080")
				dial2Done <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			srv2, err := ln2.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept2: %v", err)
			}
			close(pause.release)

			dr := <-dial2Done
			if dr.err != nil {
				t.Fatalf("Dial2: %v", dr.err)
			}
			cli2 := dr.conn
			_ = cli2.Close()
			_ = srv2.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli2.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv2.LocalAddr().String())
			want := []tcpFrame{
				// Connection 1 (closed before Accept)
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
				// Connection 2 (reopened listener, new handshake ACK 2/2)
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("per-event-flush-with-concurrent-accept-and-udp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			pause := &pauseObserver{
				kind:    wiretest.TraceConnEstablished,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			defer vnet.AddObserver(pause)()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(&flushPerEventObserver{pw: w})()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()
			u1 := vnet.MustListenPacket("udp", "10.0.0.2:45000")
			u2 := vnet.MustListenPacket("udp", "10.0.0.1:9000")
			defer u1.Close()
			defer u2.Close()

			type dialRes struct {
				conn net.Conn
				err  error
			}
			dialDone := make(chan dialRes, 1)
			go func() {
				c, err := vnet.Dial("tcp", "10.0.0.1:8080")
				dialDone <- dialRes{conn: c, err: err}
			}()

			<-pause.entered
			if _, err := u1.WriteTo([]byte("interleaved"), u2.LocalAddr()); err != nil {
				close(pause.release)
				t.Fatalf("WriteTo: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				close(pause.release)
				t.Fatalf("Accept: %v", err)
			}
			close(pause.release)

			dr := <-dialDone
			if dr.err != nil {
				t.Fatalf("Dial: %v", dr.err)
			}
			cli := dr.conn
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			want := []tcpFrame{
				{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
				{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
				{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
			}
			assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
		})
	})

	t.Run("burst-100-concurrent-on-accept-closed-and-cut-conns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			var buf bytes.Buffer
			w := pcapng.NewWriter(&buf)
			defer vnet.AddObserver(w)()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()
			ln.AddConnHook(wiretest.ConnHook{
				OnAccept: func(info wiretest.ConnInfo) {
					if info.Seq%2 == 0 {
						_ = info.Conn.Close()
					}
				},
			})

			var wg sync.WaitGroup
			for i := range 100 {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
					if err != nil {
						t.Errorf("dial %d: %v", idx, err)
						return
					}
					if idx%2 == 1 {
						cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 1, false)
						_, _ = cli.Write([]byte{'z'})
					}
					_ = cli.Close()
				}(i)
			}
			for i := range 100 {
				srv, err := ln.Accept()
				if err != nil {
					t.Fatalf("accept %d: %v", i, err)
				}
				_ = srv.Close()
			}
			wg.Wait()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			frames := readTCPFrames(t, buf.Bytes())
			var syns, synAcks, acks int
			for _, f := range frames {
				switch f.flags {
				case flagSYN:
					syns++
				case flagSYN | flagACK:
					synAcks++
				case flagACK:
					acks++
				}
			}
			if syns != 100 || synAcks != 100 || acks != 100 {
				t.Fatalf("got SYN=%d SYN+ACK=%d ACK=%d, want 100 each", syns, synAcks, acks)
			}
		})
	})

	for _, clientReadsFirst := range []bool{true, false} {
		name := "both-endpoints-disconnect-server-reads-first"
		if clientReadsFirst {
			name = "both-endpoints-disconnect-client-reads-first"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()

				var buf bytes.Buffer
				w := pcapng.NewWriter(&buf)
				defer vnet.AddObserver(w)()

				ln := vnet.MustListen("tcp", "10.0.0.1:8080")
				defer ln.Close()

				cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				srv, err := ln.Accept()
				if err != nil {
					t.Fatalf("Accept: %v", err)
				}

				cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirInbound, 1, false)
				srv.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirInbound, 1, false)

				if _, err := cli.Write([]byte{'a'}); err != nil {
					t.Fatalf("cli.Write: %v", err)
				}
				if _, err := srv.Write([]byte{'b'}); err != nil {
					t.Fatalf("srv.Write: %v", err)
				}
				var b1, b2 [1]byte
				if clientReadsFirst {
					if _, err := io.ReadFull(cli, b1[:]); err != nil {
						t.Fatalf("cli ReadFull: %v", err)
					}
					if _, err := io.ReadFull(srv, b2[:]); err != nil {
						t.Fatalf("srv ReadFull: %v", err)
					}
				} else {
					if _, err := io.ReadFull(srv, b1[:]); err != nil {
						t.Fatalf("srv ReadFull: %v", err)
					}
					if _, err := io.ReadFull(cli, b2[:]); err != nil {
						t.Fatalf("cli ReadFull: %v", err)
					}
				}
				_ = cli.Close()
				_ = srv.Close()

				if err := w.Flush(); err != nil {
					t.Fatalf("Flush: %v", err)
				}

				cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
				srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
				var want []tcpFrame
				if clientReadsFirst {
					want = []tcpFrame{
						{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
						{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
						{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
						{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
						{src: srvAP, dst: cliAP, flags: flagFIN | flagACK, seq: 2, ack: 3},
						{src: cliAP, dst: srvAP, flags: flagACK, seq: 3, ack: 3},
					}
				} else {
					want = []tcpFrame{
						{src: cliAP, dst: srvAP, flags: flagSYN, seq: 1, ack: 0},
						{src: srvAP, dst: cliAP, flags: flagSYN | flagACK, seq: 1, ack: 2},
						{src: cliAP, dst: srvAP, flags: flagACK, seq: 2, ack: 2},
						{src: srvAP, dst: cliAP, flags: flagFIN | flagACK, seq: 2, ack: 2},
						{src: cliAP, dst: srvAP, flags: flagFIN | flagACK, seq: 2, ack: 3},
						{src: srvAP, dst: cliAP, flags: flagACK, seq: 3, ack: 3},
					}
				}
				assertTCPFrames(t, readTCPFrames(t, buf.Bytes()), want)
			})
		})
	}
}

func TestWithRawIP(t *testing.T) {
	t.Run("panics-on-nil-writer", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic on nil io.Writer")
			}
		}()
		_ = pcapng.NewWriter(nil, pcapng.WithRawIP())
	})

	t.Run("passthrough-and-truncation", func(t *testing.T) {
		rawIPv4 := []byte{
			0x45, 0x00, 0x00, 0x18, 0x00, 0x01, 0x00, 0x00, 0x40, 0x11,
			0x00, 0x00, 10, 0, 0, 1, 10, 0, 0, 2, 'p', 'i', 'n', 'g',
		}
		rawIPv6Large := make([]byte, 40+65535)
		binary.BigEndian.PutUint32(rawIPv6Large[0:4], 0x60000000)
		binary.BigEndian.PutUint16(rawIPv6Large[4:6], 65535)
		rawIPv6Large[6] = 17
		rawIPv6Large[7] = 64
		for i := 40; i < len(rawIPv6Large); i++ {
			rawIPv6Large[i] = byte(i)
		}
		oversized := make([]byte, 262144+100)
		oversized[0] = 0x60
		for i := 1; i < len(oversized); i++ {
			oversized[i] = byte(i % 251)
		}
		corrupted := append([]byte(nil), rawIPv4...)
		corrupted[0] ^= 0x10

		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf, pcapng.WithRawIP())
		w.OnEvent(wiretest.TraceEvent{Seq: 1, At: time.Unix(100, 1), Kind: wiretest.TracePacketSent}, rawIPv4)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, At: time.Unix(100, 2), Kind: wiretest.TracePacketDelivered}, rawIPv6Large)
		w.OnEvent(wiretest.TraceEvent{Seq: 3, At: time.Unix(100, 3), Kind: wiretest.TracePacketSent, PayloadLen: len(oversized)}, oversized)
		w.OnEvent(wiretest.TraceEvent{Seq: 4, At: time.Unix(100, 4), Kind: wiretest.TracePacketModified, Reason: "corrupt"}, corrupted)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if got := w.Count(); got != 4 {
			t.Fatalf("Count() = %d, want 4", got)
		}

		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != 6 {
			t.Fatalf("blocks = %d, want 6", len(blocks))
		}
		if lt := binary.LittleEndian.Uint16(blocks[1].body[0:2]); lt != 101 {
			t.Fatalf("IDB LinkType = %d, want 101", lt)
		}

		assertEPB := func(idx int, wantPkt []byte, wantOrigLen uint32, wantCommentSub string) {
			t.Helper()
			epb := blocks[2+idx]
			capLen := int(binary.LittleEndian.Uint32(epb.body[12:16]))
			origLen := binary.LittleEndian.Uint32(epb.body[16:20])
			if capLen != len(wantPkt) {
				t.Fatalf("epb[%d] capLen=%d, want %d", idx, capLen, len(wantPkt))
			}
			if origLen != wantOrigLen {
				t.Fatalf("epb[%d] origLen=%d, want %d", idx, origLen, wantOrigLen)
			}
			gotPkt := epb.body[20 : 20+capLen]
			if !bytes.Equal(gotPkt, wantPkt) {
				t.Fatalf("epb[%d] payload mismatch", idx)
			}
			opts := parseOptions(t, epb.body[20+((capLen+3)&^3):])
			if comment := string(opts[1]); !strings.Contains(comment, wantCommentSub) {
				t.Errorf("epb[%d] comment %q missing %q", idx, comment, wantCommentSub)
			}
		}

		assertEPB(0, rawIPv4, uint32(len(rawIPv4)), "sent seq=1")
		assertEPB(1, rawIPv6Large, uint32(len(rawIPv6Large)), "deliver seq=2")
		assertEPB(2, oversized[:262144], uint32(len(oversized)), "sent seq=3")
		assertEPB(3, corrupted, uint32(len(corrupted)), "modify seq=4 reason=corrupt")
	})

	t.Run("skips-non-packet-and-empty-events", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf, pcapng.WithRawIP())
		skipKinds := []wiretest.TraceKind{
			wiretest.TraceConnDialed,
			wiretest.TraceConnEstablished,
			wiretest.TraceConnAccepted,
			wiretest.TraceConnDisconnected,
			wiretest.TraceConnReset,
			wiretest.TraceConnClosed,
			wiretest.TraceConnTimedOut,
			wiretest.TracePartitionChanged,
			wiretest.TraceHoldChanged,
			wiretest.TraceHostCrashed,
			wiretest.TraceHostPaused,
		}
		for i, k := range skipKinds {
			w.OnEvent(wiretest.TraceEvent{Seq: uint64(i + 1), Kind: k}, []byte{0x45, 0x00})
		}
		w.OnEvent(wiretest.TraceEvent{Seq: 100, Kind: wiretest.TracePacketSent}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: 101, Kind: wiretest.TracePacketDelivered}, []byte{})
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if got := w.Count(); got != 0 {
			t.Fatalf("Count() = %d, want 0", got)
		}
		if blocks := parseBlocks(t, buf.Bytes()); len(blocks) != 2 {
			t.Fatalf("blocks = %d, want 2 (SHB + IDB only)", len(blocks))
		}
	})

	t.Run("does-not-retain-caller-payload", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf, pcapng.WithRawIP())

		first := []byte{0x45, 0x00, 0x00, 0x14, 'A', 'A', 'A', 'A', 0x40, 0x11, 0, 0, 10, 0, 0, 1, 10, 0, 0, 2}
		firstSnapshot := append([]byte(nil), first...)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TracePacketSent}, first)
		for i := range first {
			first[i] = 0xEE
		}

		copy(first, []byte{0x45, 0x00, 0x00, 0x14, 'B', 'B', 'B', 'B', 0x40, 0x11, 0, 0, 10, 0, 0, 1, 10, 0, 0, 2})
		secondSnapshot := append([]byte(nil), first...)
		w.OnEvent(wiretest.TraceEvent{Seq: 2, Kind: wiretest.TracePacketDelivered}, first)
		for i := range first {
			first[i] = 0xFF
		}

		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != 4 {
			t.Fatalf("blocks = %d, want 4", len(blocks))
		}
		for i, want := range [][]byte{firstSnapshot, secondSnapshot} {
			epb := blocks[2+i]
			capLen := int(binary.LittleEndian.Uint32(epb.body[12:16]))
			got := epb.body[20 : 20+capLen]
			if !bytes.Equal(got, want) {
				t.Fatalf("epb[%d] = %x, want %x", i, got, want)
			}
		}
	})
}

func TestWriterCrossBubbleAndOptions(t *testing.T) {
	t.Run("safe-across-synctest-bubble-boundary", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(
			&buf,
			pcapng.WithComment("plan: udp@1=drop"),
			pcapng.WithInterfaceName("vnet0"),
			pcapng.WithFilter(func(ev wiretest.TraceEvent) bool {
				return ev.Kind != wiretest.TracePacketDelivered
			}),
		)

		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			detach := vnet.AddObserver(w)
			defer detach()

			srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
			cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
			if _, err := cli.WriteTo([]byte("ping"), srv.LocalAddr()); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
		})

		if err := w.Flush(); err != nil {
			t.Fatalf("Flush outside bubble: %v", err)
		}
		if err := w.Err(); err != nil {
			t.Fatalf("Err outside bubble: %v", err)
		}
		if got := w.Count(); got != 1 {
			t.Fatalf("Count() = %d, want 1 (delivered filtered out)", got)
		}

		blocks := parseBlocks(t, buf.Bytes())
		if len(blocks) != 3 {
			t.Fatalf("blocks = %d, want 3 (SHB + IDB + 1 EPB)", len(blocks))
		}
		shbOpts := parseOptions(t, blocks[0].body[16:])
		if got := string(shbOpts[1]); got != "plan: udp@1=drop" {
			t.Fatalf("SHB opt_comment = %q, want %q", got, "plan: udp@1=drop")
		}
		idbOpts := parseOptions(t, blocks[1].body[8:])
		if got := string(idbOpts[2]); got != "vnet0" {
			t.Fatalf("IDB if_name = %q, want %q", got, "vnet0")
		}
	})

	t.Run("ignores-unknown-trace-kind", func(t *testing.T) {
		var buf bytes.Buffer
		w := pcapng.NewWriter(&buf)
		w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TraceKind(250)}, []byte("opaque"))
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if got := w.Count(); got != 0 {
			t.Fatalf("Count() = %d, want 0 for unknown TraceKind", got)
		}
		if blocks := parseBlocks(t, buf.Bytes()); len(blocks) != 2 {
			t.Fatalf("blocks = %d, want 2 (SHB + IDB only)", len(blocks))
		}
	})

	t.Run("reset-close-suppression-bounded-by-512-flow-history", func(t *testing.T) {
		srv := netip.MustParseAddrPort("10.0.0.1:8080")
		cli := netip.MustParseAddrPort("10.0.0.2:40000")

		// Within the 512-flow history window, closing flow 1 after RST emits no FIN.
		var within bytes.Buffer
		w1 := pcapng.NewWriter(&within)
		for i := range 512 {
			seq := uint64(i + 1)
			w1.OnEvent(wiretest.TraceEvent{Seq: seq, ConnSeq: seq, Kind: wiretest.TraceConnReset, From: srv, To: cli}, nil)
		}
		w1.OnEvent(wiretest.TraceEvent{Seq: 1000, ConnSeq: 1, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w1.Flush(); err != nil {
			t.Fatalf("Flush within 512: %v", err)
		}
		if got := w1.Count(); got != 512 {
			t.Fatalf("within 512 Count() = %d, want 512 (close suppressed)", got)
		}

		// After 513 distinct resets, flow 1 is evicted from the bounded 512-slot
		// history ring, so a late close is treated as an orphan close.
		var evicted bytes.Buffer
		w2 := pcapng.NewWriter(&evicted)
		for i := range 513 {
			seq := uint64(i + 1)
			w2.OnEvent(wiretest.TraceEvent{Seq: seq, ConnSeq: seq, Kind: wiretest.TraceConnReset, From: srv, To: cli}, nil)
		}
		w2.OnEvent(wiretest.TraceEvent{Seq: 1000, ConnSeq: 1, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
		if err := w2.Flush(); err != nil {
			t.Fatalf("Flush after 513: %v", err)
		}
		if got := w2.Count(); got != 514 {
			t.Fatalf("after 513 Count() = %d, want 514 (evicted flow emits orphan close)", got)
		}
	})
}

type gatedWriter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	buf     bytes.Buffer
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.Write(p)
}

func (g *gatedWriter) Bytes() []byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	return bytes.Clone(g.buf.Bytes())
}

func TestWriterCrossBubbleConcurrentFlushSubprocess(t *testing.T) {
	if os.Getenv("PCAPNG_CROSS_BUBBLE_HELPER") == "1" {
		entered := make(chan struct{})
		release := make(chan struct{})
		sink := &gatedWriter{entered: entered, release: release}
		w := pcapng.NewWriter(sink, pcapng.WithRawIP())
		payload := make([]byte, 8192)
		payload[0] = 0x45

		outsideDone := make(chan struct{})
		go func() {
			defer close(outsideDone)
			w.OnEvent(wiretest.TraceEvent{Seq: 1, Kind: wiretest.TracePacketSent}, payload)
		}()
		<-entered

		go func() {
			time.Sleep(10 * time.Millisecond)
			close(release)
		}()

		synctest.Test(t, func(t *testing.T) {
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush inside bubble: %v", err)
			}
		})
		<-outsideDone

		if got := w.Count(); got != 1 {
			t.Fatalf("Count() = %d, want 1", got)
		}
		if blocks := parseBlocks(t, sink.Bytes()); len(blocks) != 3 {
			t.Fatalf("blocks = %d, want 3 (SHB + IDB + 1 EPB)", len(blocks))
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestWriterCrossBubbleConcurrentFlushSubprocess$")
	cmd.Env = append(os.Environ(), "PCAPNG_CROSS_BUBBLE_HELPER=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("cross-bubble concurrent Flush subprocess failed: %v\n%s", err, out)
	}
}

func TestWriterSampledDelayComment(t *testing.T) {
	tests := []struct {
		name        string
		kind        wiretest.TraceKind
		totalDelay  time.Duration
		sampled     time.Duration
		wantSub     []string
		wantMissing []string
	}{
		{
			name:        "hold-only-sampled-delay",
			kind:        wiretest.TracePacketHeld,
			sampled:     5 * time.Millisecond,
			wantSub:     []string{"hold", "sampled_delay=5ms"},
			wantMissing: []string{" delay="},
		},
		{
			name:        "dup-only-sampled-delay",
			kind:        wiretest.TracePacketDuplicated,
			sampled:     3 * time.Millisecond,
			wantSub:     []string{"dup", "sampled_delay=3ms"},
			wantMissing: []string{" delay="},
		},
		{
			name:        "deliver-equal-delays-no-duplicate",
			kind:        wiretest.TracePacketDelivered,
			totalDelay:  4 * time.Millisecond,
			sampled:     4 * time.Millisecond,
			wantSub:     []string{"deliver", " delay=4ms"},
			wantMissing: []string{"sampled_delay="},
		},
		{
			name:        "release-equal-delays-no-duplicate",
			kind:        wiretest.TracePacketReleased,
			totalDelay:  6 * time.Millisecond,
			sampled:     6 * time.Millisecond,
			wantSub:     []string{"release", " delay=6ms"},
			wantMissing: []string{"sampled_delay="},
		},
		{
			name:       "different-total-and-sampled-delay",
			kind:       wiretest.TracePacketReleased,
			totalDelay: 12 * time.Millisecond,
			sampled:    4 * time.Millisecond,
			wantSub:    []string{"release", " delay=12ms", " sampled_delay=4ms"},
		},
	}

	var buf bytes.Buffer
	w := pcapng.NewWriter(&buf)
	for i, tc := range tests {
		w.OnEvent(wiretest.TraceEvent{
			Seq:          uint64(i + 1),
			Kind:         tc.kind,
			From:         netip.MustParseAddrPort("10.0.0.1:1000"),
			To:           netip.MustParseAddrPort("10.0.0.2:2000"),
			TotalDelay:   tc.totalDelay,
			SampledDelay: tc.sampled,
		}, []byte("x"))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	blocks := parseBlocks(t, buf.Bytes())
	if len(blocks) != len(tests)+2 {
		t.Fatalf("blocks = %d, want %d", len(blocks), len(tests)+2)
	}
	for i, tc := range tests {
		epb := blocks[2+i]
		capLen := int(binary.LittleEndian.Uint32(epb.body[12:16]))
		opts := parseOptions(t, epb.body[20+((capLen+3)&^3):])
		comment := string(opts[1])
		for _, sub := range tc.wantSub {
			if !strings.Contains(comment, sub) {
				t.Errorf("%s comment %q missing %q", tc.name, comment, sub)
			}
		}
		for _, miss := range tc.wantMissing {
			if strings.Contains(comment, miss) {
				t.Errorf("%s comment %q unexpectedly contains %q", tc.name, comment, miss)
			}
		}
	}
}
