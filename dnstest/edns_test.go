package dnstest

import (
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

func TestExtendedRCodeReachesClient(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	wire, err := (Message{
		Header:      Header{ID: 1, Opcode: OpcodeQuery},
		Questions:   []Question{{Name: "a.test.", Type: TypeA, Class: ClassIN}},
		Additionals: []Record{makeOPTRecord(1232)},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for _, rc := range []RCode{15, 16, 23, 255} {
		core := newServerCore()
		core.onQuery = func(ex *Exchange) { ex.SetRCode(rc) }
		reply := core.step(now, coreQuery{Wire: wire, Network: "udp"})
		resp, err := ParseMessage(reply.Wire)
		if err != nil {
			t.Fatalf("RCode %d: %v", rc, err)
		}
		if resp.Header.RCode != rc || core.queries[0].ResponseRCode != rc {
			t.Errorf("SetRCode(%d): client sees %d, recorded %d", rc, resp.Header.RCode, core.queries[0].ResponseRCode)
		}
	}
}

func TestExtendedRCodeCodec(t *testing.T) {
	t.Parallel()

	if _, err := (Message{Header: Header{RCode: 16}}).MarshalBinary(); err == nil {
		t.Error("RCode 16 without an OPT record was encoded")
	}

	// Marshaling sets only the extended RCODE byte and leaves the caller's record alone.
	msg := Message{Header: Header{RCode: 0x17}, Additionals: []Record{{Name: ".", Type: TypeOPT, Class: 1232, TTL: 0x8000}}}
	wire, err := msg.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if msg.Additionals[0].TTL != 0x8000 {
		t.Errorf("MarshalBinary changed the caller's OPT TTL to %#x", msg.Additionals[0].TTL)
	}
	got, err := ParseMessage(wire)
	if err != nil || got.Header.RCode != 0x17 || got.Additionals[0].TTL != 0x01008000 {
		t.Errorf("round trip = RCode %d, OPT TTL %#x, err %v", got.Header.RCode, got.Additionals[0].TTL, err)
	}

	// A 12-bit code that does not fit RCode survives in the OPT record.
	msg = Message{Header: Header{RCode: 3}, Additionals: []Record{{Name: ".", Type: TypeOPT, Class: 1232, TTL: 0xFF000000}}}
	if wire, err = msg.MarshalBinary(); err != nil {
		t.Fatal(err)
	}
	got, err = ParseMessage(wire)
	if err != nil || got.Header.RCode != 3 || got.Additionals[0].TTL != 0xFF000000 {
		t.Errorf("RCODE 4083 = RCode %d, OPT TTL %#x, err %v", got.Header.RCode, got.Additionals[0].TTL, err)
	}
}

func TestExtendedRCodeWithoutEDNSIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recordingDNSTB{TB: t}
		srvUDP, cliUDP := wiretest.NewPacketPair(53060, 53061)
		defer cliUDP.Close()
		srv := NewUnstartedServer(t)
		srv.t = rec
		srv.PacketConn = srvUDP
		srv.SetOnQuery(func(ex *Exchange) { ex.SetRCode(16) })
		srv.Start()
		defer srv.Close()

		if _, err := cliUDP.WriteTo(orderQueryWire(t, 1), srvUDP.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		rec.mu.Lock()
		defer rec.mu.Unlock()
		if len(rec.errors) != 1 || !strings.Contains(rec.errors[0], "OPT record") {
			t.Fatalf("reported errors = %q, want one about the missing OPT record", rec.errors)
		}
	})
}

func TestUnsupportedEDNSVersionGetsBadVers(t *testing.T) {
	t.Parallel()

	const badVers = 16
	core := newServerCore()
	core.addRecord(RecordA("a.test", "192.0.2.1", 60))
	var asked Question
	core.onQuery = func(ex *Exchange) { asked = ex.Question }

	question := Question{Name: "a.test.", Type: TypeA, Class: ClassIN}
	wire, err := (Message{
		Header:      Header{ID: 1, Opcode: OpcodeQuery},
		Questions:   []Question{question},
		Additionals: []Record{{Name: ".", Type: TypeOPT, Class: 1232, TTL: 1 << 16}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	reply := core.step(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC), coreQuery{Wire: wire, Network: "udp"})
	resp, err := ParseMessage(reply.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Header.RCode != badVers || len(resp.Answers) != 0 || core.queries[0].ResponseRCode != badVers {
		t.Fatalf("EDNS version 1: RCode %d with %d answers, recorded %d, want BADVERS", resp.Header.RCode, len(resp.Answers), core.queries[0].ResponseRCode)
	}
	if !resp.EDNS || uint8(resp.Additionals[0].TTL>>16) != 0 {
		t.Fatalf("BADVERS reply OPT = %+v, want version 0", resp.Additionals)
	}
	if asked != question {
		t.Fatalf("hook saw question %+v, want %+v", asked, question)
	}
}

func TestLargeEDNS0UDPResponseOverLoopback(t *testing.T) {
	srv := NewUDPServer(t)
	for i := range 60 {
		srv.AddRecord(RecordTXT("jumbo.example.com", 60, strings.Repeat("x", 220), "idx="+string(rune('A'+i%26))))
	}

	cli, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if uc, ok := cli.(*net.UDPConn); ok {
		_ = uc.SetReadBuffer(256 << 10)
	}

	qWire, err := (Message{
		Header:      Header{ID: 0x7777, Opcode: OpcodeQuery, RecursionDesired: true},
		Questions:   []Question{{Name: "jumbo.example.com.", Type: TypeTXT, Class: ClassIN}},
		Additionals: []Record{makeOPTRecord(16384)},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	dst, err := net.ResolveUDPAddr("udp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.WriteTo(qWire, dst); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}

	_ = cli.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 32768)
	n, _, err := cli.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom >12KB EDNS0 UDP reply: %v", err)
	}
	if n <= 12000 {
		t.Fatalf("UDP reply size = %d bytes, want > 12000", n)
	}
	resp, err := ParseMessage(buf[:n])
	if err != nil {
		t.Fatalf("ParseMessage(%d bytes): %v", n, err)
	}
	if resp.Header.Truncated || resp.Header.RCode != RCodeNoError || len(resp.Answers) != 60 {
		t.Fatalf("jumbo reply = (TC=%v, RCode=%d, Answers=%d), want (false, NOERROR, 60)",
			resp.Header.Truncated, resp.Header.RCode, len(resp.Answers))
	}
}

func TestHeaderFlagsADCDZRoundTripAndServerPolicy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		hdr      Header
		wantByte byte
	}{
		{"Z_only", Header{ID: 1, Zero: true}, 1 << 6},
		{"AD_only", Header{ID: 2, AuthenticatedData: true}, 1 << 5},
		{"CD_only", Header{ID: 3, CheckingDisabled: true}, 1 << 4},
		{"all_three", Header{ID: 4, Zero: true, AuthenticatedData: true, CheckingDisabled: true}, (1 << 6) | (1 << 5) | (1 << 4)},
	} {
		wire, err := (Message{Header: tc.hdr}).MarshalBinary()
		if err != nil {
			t.Fatalf("%s MarshalBinary: %v", tc.name, err)
		}
		if wire[3] != tc.wantByte {
			t.Fatalf("%s wire[3] = %#02x, want %#02x", tc.name, wire[3], tc.wantByte)
		}
		got, err := ParseMessage(wire)
		if err != nil {
			t.Fatalf("%s ParseMessage: %v", tc.name, err)
		}
		if got.Header != tc.hdr {
			t.Fatalf("%s round-trip header = %+v, want %+v", tc.name, got.Header, tc.hdr)
		}
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	core := newServerCore()
	core.addRecord(RecordA("dnssec.example.com", "192.0.2.1", 60))

	qWire, err := (Message{
		Header: Header{
			ID:                0x5150,
			Opcode:            OpcodeQuery,
			RecursionDesired:  true,
			Zero:              true,
			AuthenticatedData: true,
			CheckingDisabled:  true,
		},
		Questions: []Question{{Name: "dnssec.example.com.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	reply := core.step(now, coreQuery{Wire: qWire, Network: "udp"})
	resp, err := ParseMessage(reply.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Header.CheckingDisabled || resp.Header.AuthenticatedData || resp.Header.Zero {
		t.Fatalf("server default flags = (Z=%v, AD=%v, CD=%v), want (false, false, true)",
			resp.Header.Zero, resp.Header.AuthenticatedData, resp.Header.CheckingDisabled)
	}
}

func TestBadVersToNoErrorClearsExtendedRCodeBits(t *testing.T) {
	t.Parallel()

	badVersWire, err := (Message{
		Header:      Header{ID: 9, Response: true, RCode: rcodeBadVers},
		Additionals: []Record{{Name: ".", Type: TypeOPT, Class: 1232, TTL: 0x00008000}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseMessage(badVersWire)
	if err != nil || parsed.Header.RCode != rcodeBadVers {
		t.Fatalf("ParseMessage BADVERS = (%+v, %v)", parsed.Header, err)
	}

	parsed.Header.RCode = RCodeNoError
	clearedWire, err := parsed.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary after resetting RCode to NoError: %v", err)
	}
	reparsed, err := ParseMessage(clearedWire)
	if err != nil {
		t.Fatalf("ParseMessage cleared wire: %v", err)
	}
	if reparsed.Header.RCode != RCodeNoError || reparsed.Additionals[0].TTL != 0x00008000 {
		t.Fatalf("BADVERS -> NoError got RCode=%d, OPT TTL=%#x; want RCode=0, OPT TTL=0x8000",
			reparsed.Header.RCode, reparsed.Additionals[0].TTL)
	}

	// Exchange.SetRCode(RCodeNoError) also clears upper OPT TTL bits on a BADVERS response.
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	core := newServerCore()
	core.onQuery = func(ex *Exchange) {
		ex.SetRCode(rcodeBadVers)
		if _, mErr := ex.Response.MarshalBinary(); mErr != nil {
			t.Errorf("marshal BADVERS: %v", mErr)
		}
		ex.Response.Additionals[0].TTL |= 0xFF000000
		ex.SetRCode(RCodeNoError)
	}
	qWire, err := (Message{
		Header:      Header{ID: 10, Opcode: OpcodeQuery},
		Questions:   []Question{{Name: "a.test.", Type: TypeA, Class: ClassIN}},
		Additionals: []Record{{Name: ".", Type: TypeOPT, Class: 1232, TTL: 1 << 16}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	reply := core.step(now, coreQuery{Wire: qWire, Network: "udp"})
	gotResp, err := ParseMessage(reply.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if gotResp.Header.RCode != RCodeNoError || gotResp.Additionals[0].TTL&0xFF000000 != 0 {
		t.Fatalf("SetRCode(NoError) reply = (RCode=%d, TTL=%#x), want (0, 0)",
			gotResp.Header.RCode, gotResp.Additionals[0].TTL)
	}
}

func TestTypeOPTInAnswersOrAuthoritiesReturnsFormErr(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		msg  Message
	}{
		{
			name: "opt_in_answers",
			msg: Message{
				Header:    Header{ID: 1, Opcode: OpcodeQuery},
				Questions: []Question{{Name: "a.test.", Type: TypeA, Class: ClassIN}},
				Answers:   []Record{makeOPTRecord(1232)},
			},
		},
		{
			name: "opt_in_authorities",
			msg: Message{
				Header:      Header{ID: 2, Opcode: OpcodeQuery},
				Questions:   []Question{{Name: "a.test.", Type: TypeA, Class: ClassIN}},
				Authorities: []Record{makeOPTRecord(1232)},
			},
		},
	} {
		wire, err := tc.msg.MarshalBinary()
		if err != nil {
			t.Fatalf("%s MarshalBinary: %v", tc.name, err)
		}
		core := newServerCore()
		core.addRecord(RecordA("a.test", "192.0.2.1", 60))
		reply := core.step(now, coreQuery{Wire: wire, Network: "udp"})
		resp, err := ParseMessage(reply.Wire)
		if err != nil {
			t.Fatalf("%s ParseMessage: %v", tc.name, err)
		}
		if resp.Header.RCode != RCodeFormErr || len(resp.Answers) != 0 {
			t.Fatalf("%s got (RCode=%d, Answers=%d), want (FORMERR, 0)",
				tc.name, resp.Header.RCode, len(resp.Answers))
		}
	}
}

func TestOversizedOPTDataStrippedOnTruncation(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	core := newServerCore()
	core.udpLimit = 512
	core.addRecord(RecordTXT("pad.example.com", 60, strings.Repeat("a", 200)))
	core.onQuery = func(ex *Exchange) {
		for i := range ex.Response.Additionals {
			if ex.Response.Additionals[i].Type == TypeOPT {
				ex.Response.Additionals[i].TTL = 0x00008000
				ex.Response.Additionals[i].Data = make([]byte, 600)
			}
		}
	}

	qWire, err := (Message{
		Header:      Header{ID: 0x9001, Opcode: OpcodeQuery},
		Questions:   []Question{{Name: "pad.example.com.", Type: TypeTXT, Class: ClassIN}},
		Additionals: []Record{makeOPTRecord(512)},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	reply := core.step(now, coreQuery{Wire: qWire, Network: "udp"})
	if reply.Drop || !reply.Truncated || len(reply.Wire) > 512 {
		t.Fatalf("truncated reply = (Drop=%v, TC=%v, len=%d), want (false, true, <=512)",
			reply.Drop, reply.Truncated, len(reply.Wire))
	}
	resp, err := ParseMessage(reply.Wire)
	if err != nil {
		t.Fatalf("ParseMessage truncated reply: %v", err)
	}
	if !resp.Header.Truncated || !resp.EDNS || len(resp.Additionals) != 1 || len(resp.Additionals[0].Data) != 0 || resp.Additionals[0].TTL != 0x00008000 {
		t.Fatalf("truncated OPT record = %+v, want stripped Data with preserved OPT header", resp.Additionals)
	}

	// Small OPT.Data that already fits within maxBytes after dropping Answers is preserved.
	core.onQuery = func(ex *Exchange) {
		for i := range ex.Response.Additionals {
			if ex.Response.Additionals[i].Type == TypeOPT {
				ex.Response.Additionals[i].Data = []byte{0, 15, 0, 2, 0, 0}
			}
		}
	}
	core.udpLimit = 128
	replySmall := core.step(now, coreQuery{Wire: qWire, Network: "udp"})
	respSmall, err := ParseMessage(replySmall.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if !respSmall.Header.Truncated || len(respSmall.Additionals) != 1 || len(respSmall.Additionals[0].Data) != 6 {
		t.Fatalf("small OPT.Data on TC=1 should stay intact when <= maxBytes, got %+v", respSmall.Additionals)
	}
}
