package tacacstest

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type chunkErrReader struct {
	chunks []struct {
		data []byte
		err  error
	}
	idx int
}

func (r *chunkErrReader) Read(p []byte) (int, error) {
	if r.idx >= len(r.chunks) {
		return 0, io.EOF
	}
	c := r.chunks[r.idx]
	n := copy(p, c.data)
	if n < len(c.data) {
		r.chunks[r.idx].data = c.data[n:]
		return n, nil
	}
	r.idx++
	return n, c.err
}

func TestReadPacketFramePreservesErrorOnFullWindow(t *testing.T) {
	sentinel := errors.New("transport reset")
	hdr := Header{
		Version:   VersionByte(MajorVersion, 0),
		Type:      TypeAuthentication,
		SeqNo:     1,
		SessionID: 1,
		Length:    5000,
	}
	raw := append(hdr.Bytes(), make([]byte, 5000)...)

	t.Run("header_12_bytes_with_error", func(t *testing.T) {
		r := &chunkErrReader{chunks: []struct {
			data []byte
			err  error
		}{{data: raw[:12], err: sentinel}}}
		_, _, err := ReadPacketFrame(r, 0)
		if !errors.Is(err, ErrTruncatedPacket) || !errors.Is(err, sentinel) {
			t.Fatalf("got err = %v; want wrapped ErrTruncatedPacket + %v", err, sentinel)
		}
	})

	t.Run("body_window_4084_bytes_with_error", func(t *testing.T) {
		r := &chunkErrReader{chunks: []struct {
			data []byte
			err  error
		}{
			{data: raw[:12]},
			{data: raw[12 : 12+4084], err: sentinel},
		}}
		_, _, err := ReadPacketFrame(r, 0)
		if !errors.Is(err, ErrTruncatedPacket) || !errors.Is(err, sentinel) {
			t.Fatalf("got err = %v; want wrapped ErrTruncatedPacket + %v", err, sentinel)
		}
	})

	t.Run("complete_frame_with_eof_succeeds", func(t *testing.T) {
		r := &chunkErrReader{chunks: []struct {
			data []byte
			err  error
		}{
			{data: raw[:12]},
			{data: raw[12 : 12+4084]},
			{data: raw[12+4084:], err: io.EOF},
		}}
		gotHdr, gotFrame, err := ReadPacketFrame(r, 0)
		if err != nil || gotHdr.Length != 5000 || len(gotFrame) != len(raw) {
			t.Fatalf("got (%+v, len=%d, err=%v), want complete frame", gotHdr, len(gotFrame), err)
		}
	})
}

func TestMidSessionProtocolErrorsDoNotLeakSession(t *testing.T) {
	const secret = "testing123"

	sendPkt := func(t *testing.T, conn net.Conn, hdr Header, sec string, body []byte) {
		t.Helper()
		hdr.Length = uint32(len(body))
		wire := append(hdr.Bytes(), CryptBody(hdr, sec, body)...)
		if _, err := conn.Write(wire); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	readRep := func(t *testing.T, conn net.Conn, sec string) (Header, AuthenReply) {
		t.Helper()
		rh, frame, err := ReadPacketFrame(conn, MaxBodyLength)
		if err != nil {
			t.Fatalf("ReadPacketFrame: %v", err)
		}
		rep, err := ParseAuthenReply(CryptBody(rh, sec, frame[HeaderLength:]))
		if err != nil {
			t.Fatalf("ParseAuthenReply: %v", err)
		}
		return rh, rep
	}

	asciiStart, _ := (AuthenStart{Action: AuthenActionLogin, Type: AuthenTypeASCII, Service: AuthenServiceLogin, User: "alice"}).MarshalBinary()
	contPW, _ := (AuthenContinue{UserMsg: "pw"}).MarshalBinary()
	papStart, _ := (AuthenStart{Action: AuthenActionLogin, Type: AuthenTypePAP, Service: AuthenServiceLogin, User: "alice", Data: []byte("pw")}).MarshalBinary()

	t.Run("wrong_secret_rejectBody", func(t *testing.T) {
		srv := NewServer(t, secret)
		srv.SetUser("alice", "pw")
		srv.SetOnRequest(func(ex *Exchange) {
			if ex.Header.SeqNo == 3 {
				ex.SetCloseConn(false)
			}
		})
		conn, err := net.DialTimeout("tcp", srv.Addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		hdr := Header{Version: VersionByte(MajorVersion, 0), Type: TypeAuthentication, SeqNo: 1, Flags: FlagSingleConnect, SessionID: 1}
		sendPkt(t, conn, hdr, secret, asciiStart)
		_, _ = readRep(t, conn, secret)

		hdr.SeqNo = 3
		sendPkt(t, conn, hdr, "wrong-secret", contPW)
		rh, rep := readRep(t, conn, secret)
		if rh.SeqNo != 4 || rep.Status != AuthenStatusError {
			t.Fatalf("expected seq 4 ERROR, got hdr=%+v rep=%+v", rh, rep)
		}

		hdr.SeqNo = 1
		sendPkt(t, conn, hdr, secret, papStart)
		_, rep2 := readRep(t, conn, secret)
		if rep2.Status != AuthenStatusPass {
			t.Fatalf("reusing SessionID 1 after ERROR got %+v, want PASS", rep2)
		}
	})

	t.Run("unencrypted_disallowed", func(t *testing.T) {
		srv := NewServer(t, secret)
		srv.SetUser("alice", "pw")
		srv.SetOnRequest(func(ex *Exchange) {
			if ex.Header.SeqNo == 3 {
				ex.SetCloseConn(false)
			}
		})
		conn, err := net.DialTimeout("tcp", srv.Addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		hdr := Header{Version: VersionByte(MajorVersion, 0), Type: TypeAuthentication, SeqNo: 1, Flags: FlagSingleConnect, SessionID: 1}
		sendPkt(t, conn, hdr, secret, asciiStart)
		_, _ = readRep(t, conn, secret)

		hdr.SeqNo = 3
		hdr.Flags = FlagSingleConnect | FlagUnencrypted
		sendPkt(t, conn, hdr, secret, contPW)
		rh, rep := readRep(t, conn, secret)
		if rh.SeqNo != 4 || rep.Status != AuthenStatusError {
			t.Fatalf("expected seq 4 ERROR, got hdr=%+v rep=%+v", rh, rep)
		}

		hdr.SeqNo = 1
		hdr.Flags = FlagSingleConnect
		sendPkt(t, conn, hdr, secret, papStart)
		_, rep2 := readRep(t, conn, secret)
		if rep2.Status != AuthenStatusPass {
			t.Fatalf("reusing SessionID 1 after ErrUnencryptedDisallowed got %+v, want PASS", rep2)
		}
	})

	t.Run("tls_unencrypted_required", func(t *testing.T) {
		srv := NewTLSServer(t)
		srv.SetUser("alice", "pw")
		srv.SetOnRequest(func(ex *Exchange) {
			if ex.Header.SeqNo == 3 {
				ex.SetCloseConn(false)
			}
		})
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", srv.Addr, srv.ClientTLSConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		hdr := Header{Version: VersionByte(MajorVersion, 0), Type: TypeAuthentication, SeqNo: 1, Flags: FlagSingleConnect | FlagUnencrypted, SessionID: 1}
		sendPkt(t, conn, hdr, "", asciiStart)
		_, _ = readRep(t, conn, "")

		hdr.SeqNo = 3
		hdr.Flags = FlagSingleConnect
		sendPkt(t, conn, hdr, "", contPW)
		rh, rep := readRep(t, conn, "")
		if rh.SeqNo != 4 || rep.Status != AuthenStatusError {
			t.Fatalf("expected seq 4 ERROR, got hdr=%+v rep=%+v", rh, rep)
		}

		hdr.SeqNo = 1
		hdr.Flags = FlagSingleConnect | FlagUnencrypted
		sendPkt(t, conn, hdr, "", papStart)
		_, rep2 := readRep(t, conn, "")
		if rep2.Status != AuthenStatusPass {
			t.Fatalf("reusing SessionID 1 after ErrUnencryptedRequired got %+v, want PASS", rep2)
		}
	})
}

func TestRejectConcurrentSessionWithoutSingleConnect(t *testing.T) {
	const secret = "testing123"
	srv := NewUnstartedServer(t)
	srv.Secret = secret
	srv.DisableSingleConnect = true
	srv.SetUser("alice", "pw")
	srv.Start()

	conn, err := net.DialTimeout("tcp", srv.Addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	asciiStart, _ := (AuthenStart{Action: AuthenActionLogin, Type: AuthenTypeASCII, Service: AuthenServiceLogin, User: "alice"}).MarshalBinary()
	papStart, _ := (AuthenStart{Action: AuthenActionLogin, Type: AuthenTypePAP, Service: AuthenServiceLogin, User: "alice", Data: []byte("pw")}).MarshalBinary()

	hdr1 := Header{Version: VersionByte(MajorVersion, 0), Type: TypeAuthentication, SeqNo: 1, SessionID: 1, Length: uint32(len(asciiStart))}
	if _, err := conn.Write(append(hdr1.Bytes(), CryptBody(hdr1, secret, asciiStart)...)); err != nil {
		t.Fatal(err)
	}
	rh1, frame1, err := ReadPacketFrame(conn, MaxBodyLength)
	if err != nil {
		t.Fatal(err)
	}
	rep1, _ := ParseAuthenReply(CryptBody(rh1, secret, frame1[HeaderLength:]))
	if rep1.Status != AuthenStatusGetPass {
		t.Fatalf("session 1 reply = %+v, want GetPass", rep1)
	}

	// Send second concurrent session while session 1 is active without single-connect.
	hdr2 := Header{Version: VersionByte(MajorVersion, 1), Type: TypeAuthentication, SeqNo: 1, SessionID: 2, Length: uint32(len(papStart))}
	if _, err := conn.Write(append(hdr2.Bytes(), CryptBody(hdr2, secret, papStart)...)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadPacketFrame(conn, MaxBodyLength); err == nil {
		t.Fatal("expected server to reject concurrent session 2 without single-connect")
	}
}

func TestStartValidationPanicDoesNotLeakListener(t *testing.T) {
	srv := NewUnstartedServer(nil)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		srv.Start()
	}()
	if panicked == nil {
		t.Fatal("expected Start to panic on TLS 1.2 MinVersion")
	}
	if srv.Listener != nil || srv.Addr != "" {
		leaked := srv.Addr
		if srv.Listener != nil {
			_ = srv.Listener.Close()
		}
		t.Fatalf("Start leaked listener on panic: Listener!=nil Addr=%q", leaked)
	}
}

type badCountReader struct {
	ret int
}

func (r badCountReader) Read([]byte) (int, error) { return r.ret, nil }

func TestReadPacketFrameReaderProgressAndBoundsGuards(t *testing.T) {
	t.Run("zero_progress_returns_ErrNoProgress", func(t *testing.T) {
		_, _, err := ReadPacketFrame(badCountReader{ret: 0}, MaxBodyLength)
		if !errors.Is(err, io.ErrNoProgress) {
			t.Fatalf("err = %v, want io.ErrNoProgress", err)
		}
	})
	t.Run("negative_count_rejected", func(t *testing.T) {
		_, _, err := ReadPacketFrame(badCountReader{ret: -1}, MaxBodyLength)
		if err == nil {
			t.Fatal("expected error for negative read count")
		}
	})
	t.Run("overflow_count_rejected", func(t *testing.T) {
		_, _, err := ReadPacketFrame(badCountReader{ret: HeaderLength + 1}, MaxBodyLength)
		if err == nil {
			t.Fatal("expected error for read count exceeding buffer")
		}
	})
}
