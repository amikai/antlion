package pcapng_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"net/netip"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/pcapng"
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
	sum += 6 // IPPROTO_TCP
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
	pseudo[7] = 6 // IPPROTO_TCP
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
	}{
		{name: "dial", kind: wiretest.TraceConnDialed, wantFlags: flagSYN, wantLabel: "dial"},
		{name: "established", kind: wiretest.TraceConnEstablished, wantFlags: flagSYN | flagACK, wantLabel: "established"},
		{name: "accept", kind: wiretest.TraceConnAccepted, wantFlags: flagACK, wantLabel: "accept"},
		{name: "close", kind: wiretest.TraceConnClosed, wantFlags: flagFIN, wantLabel: "close"},
		{name: "reset", kind: wiretest.TraceConnReset, wantFlags: flagRST, wantLabel: "rst"},
		{name: "timeout", kind: wiretest.TraceConnTimedOut, wantFlags: flagRST, wantLabel: "timeout"},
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
		// Non-packet topology events should be skipped cleanly without emitting EPBs.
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
				if !verifyTCPv4Checksum(pkt) {
					t.Fatalf("%s v4 invalid TCP checksum", tc.name)
				}
				tcp = pkt[20:]
			}

			if got := binary.BigEndian.Uint16(tcp[0:2]); got != 41000 {
				t.Fatalf("%s src port = %d, want 41000", tc.name, got)
			}
			if got := binary.BigEndian.Uint16(tcp[2:4]); got != 8080 {
				t.Fatalf("%s dst port = %d, want 8080", tc.name, got)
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

	// Huge PayloadLen on both UDP and TCP should saturate origLen at math.MaxUint32
	// rather than wrapping uint32(origLen) modulo 2^32.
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

		accepted := make(chan *wiretest.StreamConn, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c.(*wiretest.StreamConn)
		}()

		cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		srv := <-accepted

		// Trigger topology events that must be skipped (no bogus UDP packets).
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
		if w.Count() == 0 {
			t.Fatal("expected TCP lifecycle EPBs")
		}

		seenFlags := map[uint8]bool{}
		for i, blk := range blocks[2:] {
			capLen := int(binary.LittleEndian.Uint32(blk.body[12:16]))
			pkt := blk.body[20 : 20+capLen]
			if pkt[9] != 6 {
				t.Fatalf("block[%d] IP proto = %d, want 6 (TCP)", i+2, pkt[9])
			}
			if !verifyIPv4Checksum(pkt) {
				t.Fatalf("block[%d] invalid IPv4 checksum", i+2)
			}
			if !verifyTCPv4Checksum(pkt) {
				t.Fatalf("block[%d] invalid TCP checksum", i+2)
			}
			seenFlags[pkt[20+13]] = true
		}

		for _, want := range []uint8{0x02, 0x12, 0x10, 0x04, 0x01} {
			if !seenFlags[want] {
				t.Errorf("missing expected TCP flags 0x%02x in captured flags %v", want, seenFlags)
			}
		}
	})
}
