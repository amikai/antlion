package dnstest

import (
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestExchangeDelayPrepopulatedFromServerSetDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvPC, cliPC := wiretest.NewPacketPair(15301, 15302)
		defer cliPC.Close()

		srv := NewUnstartedServer(t)
		srv.PacketConn = srvPC
		srv.AddRecord(RecordA("delay.example.", "192.0.2.1", 60))
		srv.SetDelay(100 * time.Millisecond)

		var sawInitial []time.Duration
		srv.SetOnQuery(func(ex *Exchange) {
			sawInitial = append(sawInitial, ex.Delay)
			switch ex.Query.Header.ID {
			case 1:
				// Clear server delay.
				ex.Delay = 0
			case 2:
				// Override server delay (must not add to 100ms).
				ex.Delay = 40 * time.Millisecond
			case 3:
				// Add to server delay.
				ex.Delay += 50 * time.Millisecond
			case 4:
				// Negative delay clamps to 0.
				ex.Delay = -time.Second
			}
		})
		srv.Start()
		defer srv.Close()

		cases := []struct {
			id   uint16
			want time.Duration
		}{
			{1, 0},
			{2, 40 * time.Millisecond},
			{3, 150 * time.Millisecond},
			{4, 0},
		}
		buf := make([]byte, 1500)
		for _, tc := range cases {
			qWire, err := (Message{
				Header:    Header{ID: tc.id, Opcode: OpcodeQuery},
				Questions: []Question{{Name: "delay.example.", Type: TypeA, Class: ClassIN}},
			}).MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			t0 := time.Now()
			if _, err := cliPC.Write(qWire); err != nil {
				t.Fatal(err)
			}
			if _, err := cliPC.Read(buf); err != nil {
				t.Fatal(err)
			}
			if got := time.Since(t0); got != tc.want {
				t.Fatalf("id=%d elapsed = %v, want %v", tc.id, got, tc.want)
			}
		}
		for i, d := range sawInitial {
			if d != 100*time.Millisecond {
				t.Fatalf("call %d saw initial ex.Delay = %v, want 100ms", i, d)
			}
		}
	})
}

func TestOnQueryMutationDoesNotCorruptRecordedQuery(t *testing.T) {
	t.Parallel()

	srv := NewUDPServer(t)
	srv.AddRecord(RecordA("orig.example.", "192.0.2.10", 60))
	srv.SetOnQuery(func(ex *Exchange) {
		ex.Query.Header.ID = 0x9999
		ex.Query.Questions[0].Name = "mutated.example."
		ex.Query.Additionals = append(ex.Query.Additionals, RecordA("extra.example.", "192.0.2.99", 60))
		ex.RemoteAddr = "mutated:0"
		ex.Network = "mutated"
	})

	conn, err := net.Dial("udp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	qWire, err := (Message{
		Header:    Header{ID: 0x1234, Opcode: OpcodeQuery},
		Questions: []Question{{Name: "orig.example.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(qWire); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1500)
	if _, err := conn.Read(buf); err != nil {
		t.Fatal(err)
	}

	qs := srv.Queries()
	if len(qs) != 1 {
		t.Fatalf("len(Queries) = %d, want 1", len(qs))
	}
	got := qs[0]
	if got.Message.Header.ID != 0x1234 {
		t.Fatalf("RecordedQuery.Message.Header.ID = %#x, want 0x1234", got.Message.Header.ID)
	}
	if len(got.Message.Questions) != 1 || got.Message.Questions[0].Name != "orig.example." {
		t.Fatalf("RecordedQuery.Message.Questions = %+v, want orig.example.", got.Message.Questions)
	}
	if len(got.Message.Additionals) != 0 {
		t.Fatalf("RecordedQuery.Message.Additionals = %+v, want empty", got.Message.Additionals)
	}
	if got.RemoteAddr == "mutated:0" || got.Network != "udp" {
		t.Fatalf("RecordedQuery metadata corrupted: RemoteAddr=%q Network=%q", got.RemoteAddr, got.Network)
	}
}

func TestParseMessageRejectsPointerIntoHeader(t *testing.T) {
	t.Parallel()

	for _, ptr := range []byte{0, 1, 4, 11} {
		// 12-byte header (with a 0 byte at offset ptr) + question pointing into header.
		wire := []byte{
			0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0,
			0xC0, ptr, 0, 1, 0, 1,
		}
		if msg, err := ParseMessage(wire); !errors.Is(err, ErrInvalidName) {
			t.Errorf("pointer to header offset %d: ParseMessage = (%+v, %v), want ErrInvalidName", ptr, msg.Questions, err)
		}
	}
}

func TestRecordAAAAAndSvcIPv6HintZoneAnd4In6(t *testing.T) {
	t.Parallel()

	// IPv4-mapped IPv6 must remain allowed.
	r := RecordAAAA("dual.example.", "::ffff:192.0.2.1", 60)
	if len(r.Data) != 16 {
		t.Fatalf("RecordAAAA 4-in-6 len = %d, want 16", len(r.Data))
	}
	p := SvcIPv6Hint("::ffff:192.0.2.1")
	if len(p.Value) != 16 {
		t.Fatalf("SvcIPv6Hint 4-in-6 len = %d, want 16", len(p.Value))
	}

	// IPv6 zone IDs must panic.
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if rec := recover(); rec == nil {
				t.Errorf("%s did not panic", name)
			}
		}()
		fn()
	}
	mustPanic("RecordAAAA with zone", func() {
		RecordAAAA("zone.example.", "fe80::1%eth0", 60)
	})
	mustPanic("SvcIPv6Hint with zone", func() {
		SvcIPv6Hint("fe80::1%eth0")
	})
}

func TestStartPanicsUDPOnlyWithTLSOrDoH(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		cfg  func(*Server)
	}{
		{"TLS", func(s *Server) { s.TLS = &tls.Config{} }},
		{"DoH", func(s *Server) { s.DoH = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srvPC, cliPC := wiretest.NewPacketPair(15311, 15312)
			defer srvPC.Close()
			defer cliPC.Close()

			srv := NewUnstartedServer(t)
			srv.PacketConn = srvPC
			tc.cfg(srv)
			defer func() {
				if rec := recover(); rec == nil {
					t.Fatalf("Start with PacketConn-only + %s did not panic", tc.name)
				}
			}()
			srv.Start()
		})
	}
}

func TestSendRawNilSendsZeroLengthFrameOrDatagram(t *testing.T) {
	t.Parallel()

	qWire, err := (Message{
		Header:    Header{ID: 0x0042, Opcode: OpcodeQuery},
		Questions: []Question{{Name: "zero.example.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("UDP", func(t *testing.T) {
		srv := NewUDPServer(t)
		srv.SetOnQuery(func(ex *Exchange) {
			ex.SendRaw(nil)
		})
		conn, err := net.Dial("udp", srv.Addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := conn.Write(qWire); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 64)
		n, err := conn.Read(buf)
		if err != nil || n != 0 {
			t.Fatalf("UDP SendRaw(nil) Read = (%d, %v), want (0, nil)", n, err)
		}
		qs := srv.Queries()
		if len(qs) != 1 || qs[0].Dropped {
			t.Fatalf("UDP RecordedQuery = %+v, want Dropped=false", qs)
		}
	})

	t.Run("TCP", func(t *testing.T) {
		srv := NewTCPServer(t)
		srv.AddRecord(RecordA("ok.example.", "192.0.2.7", 60))
		srv.SetOnQuery(func(ex *Exchange) {
			if ex.Query.Header.ID == 0x0042 {
				ex.SendRaw(nil)
			}
		})
		conn, err := net.Dial("tcp", srv.Addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if err := writeTCPFrame(conn, qWire); err != nil {
			t.Fatal(err)
		}
		var lenBuf [2]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			t.Fatalf("TCP SendRaw(nil) read length prefix: %v", err)
		}
		if got := binary.BigEndian.Uint16(lenBuf[:]); got != 0 {
			t.Fatalf("TCP SendRaw(nil) frame length = %d, want 0", got)
		}

		// Connection must remain open for a follow-up query.
		q2, _ := (Message{
			Header:    Header{ID: 0x0043, Opcode: OpcodeQuery},
			Questions: []Question{{Name: "ok.example.", Type: TypeA, Class: ClassIN}},
		}).MarshalBinary()
		if err := writeTCPFrame(conn, q2); err != nil {
			t.Fatal(err)
		}
		reply2, err := readTCPFrame(conn)
		if err != nil {
			t.Fatalf("follow-up TCP query failed: %v", err)
		}
		parsed2, err := ParseMessage(reply2)
		if err != nil || parsed2.Header.ID != 0x0043 || len(parsed2.Answers) != 1 {
			t.Fatalf("follow-up reply = (%+v, %v)", parsed2, err)
		}
		qs := srv.Queries()
		if len(qs) != 2 || qs[0].Dropped {
			t.Fatalf("TCP Queries = %+v, want qs[0].Dropped=false", qs)
		}
	})

	t.Run("DoT", func(t *testing.T) {
		srv := NewTLSServer(t)
		srv.SetOnQuery(func(ex *Exchange) {
			ex.SendRaw(nil)
		})
		conn, err := tls.Dial("tcp", srv.Addr, srv.ClientTLSConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if err := writeTCPFrame(conn, qWire); err != nil {
			t.Fatal(err)
		}
		var lenBuf [2]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			t.Fatalf("DoT SendRaw(nil) read length prefix: %v", err)
		}
		if got := binary.BigEndian.Uint16(lenBuf[:]); got != 0 {
			t.Fatalf("DoT SendRaw(nil) frame length = %d, want 0", got)
		}
		qs := srv.Queries()
		if len(qs) != 1 || qs[0].Dropped {
			t.Fatalf("DoT Queries = %+v, want Dropped=false", qs)
		}
	})
}
