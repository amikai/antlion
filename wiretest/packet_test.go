package wiretest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestNewPacketPairWithAddrsNilPanics(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 10001}
	for _, tc := range []struct {
		name     string
		srv, cli *net.UDPAddr
	}{
		{"nil srv", nil, addr},
		{"nil cli", addr, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("expected panic")
				}
				if msg, ok := r.(string); !ok || !strings.HasPrefix(msg, "wiretest:") {
					t.Fatalf("panic = %v, want wiretest: prefix", r)
				}
			}()
			NewPacketPair(WithUDPAddrs(tc.srv, tc.cli))
		})
	}
}

func TestPacketConnBackpressureAndRingWrapFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := NewPacketPair()
		defer srv.Close()
		defer cli.Close()

		encodeSeq := func(seq uint32) []byte {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], seq)
			return b[:]
		}

		for i := range uint32(DefaultPacketQueueCap) {
			if _, err := cli.Write(encodeSeq(i)); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
		}
		buf := make([]byte, 4)
		for i := range uint32(DefaultPacketQueueCap / 2) {
			if _, err := srv.Read(buf); err != nil {
				t.Fatalf("read %d: %v", i, err)
			}
			if got := binary.BigEndian.Uint32(buf); got != i {
				t.Fatalf("read %d = %d, want %d", i, got, i)
			}
		}
		for i := uint32(DefaultPacketQueueCap); i < uint32(DefaultPacketQueueCap+DefaultPacketQueueCap/2); i++ {
			if _, err := cli.Write(encodeSeq(i)); err != nil {
				t.Fatalf("wrap write %d: %v", i, err)
			}
		}

		nextSeq := uint32(DefaultPacketQueueCap + DefaultPacketQueueCap/2)
		writeDone := make(chan error, 1)
		go func() {
			_, err := cli.Write(encodeSeq(nextSeq))
			writeDone <- err
		}()
		synctest.Wait()
		select {
		case err := <-writeDone:
			t.Fatalf("write returned while queue full: %v", err)
		default:
		}

		if _, err := srv.Read(buf); err != nil {
			t.Fatalf("unblock read: %v", err)
		}
		if got := binary.BigEndian.Uint32(buf); got != uint32(DefaultPacketQueueCap/2) {
			t.Fatalf("unblock read = %d, want %d", got, DefaultPacketQueueCap/2)
		}
		if err := <-writeDone; err != nil {
			t.Fatalf("unblocked write: %v", err)
		}

		for want := uint32(DefaultPacketQueueCap/2) + 1; want <= nextSeq; want++ {
			if _, err := srv.Read(buf); err != nil {
				t.Fatalf("drain read %d: %v", want, err)
			}
			if got := binary.BigEndian.Uint32(buf); got != want {
				t.Fatalf("drain read = %d, want %d", got, want)
			}
		}
	})
}

func TestPacketConnCloseWakesBlockedReaderAndWriter(t *testing.T) {
	t.Run("peer close wakes full-queue writer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer cli.Close()

			for range DefaultPacketQueueCap {
				if _, err := cli.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
			}

			type writeRes struct {
				n   int
				err error
			}
			resCh := make(chan writeRes, 1)
			go func() {
				n, err := cli.Write([]byte("drop-me"))
				resCh <- writeRes{n, err}
			}()
			synctest.Wait()

			srv.Close()
			res := <-resCh
			if res.err != nil || res.n != len("drop-me") {
				t.Fatalf("blocked write on peer close = (%d, %v), want (%d, nil)", res.n, res.err, len("drop-me"))
			}

			if n, err := cli.Write([]byte("after")); err != nil || n != len("after") {
				t.Fatalf("write after peer close = (%d, %v), want (%d, nil)", n, err, len("after"))
			}
		})
	})

	t.Run("self close wakes blocked reader and writer with ErrClosed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer cli.Close()

			readErr := make(chan error, 1)
			go func() {
				_, _, err := srv.ReadFrom(make([]byte, 16))
				readErr <- err
			}()
			synctest.Wait()

			srv.Close()
			if err := <-readErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("blocked read after self close = %v, want net.ErrClosed", err)
			}
			if _, err := srv.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("write after self close = %v, want net.ErrClosed", err)
			}
		})

		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer srv.Close()

			for range DefaultPacketQueueCap {
				if _, err := cli.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
			}
			writeErr := make(chan error, 1)
			go func() {
				_, err := cli.Write([]byte("blocked"))
				writeErr <- err
			}()
			synctest.Wait()

			cli.Close()
			if err := <-writeErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("blocked write after self close = %v, want net.ErrClosed", err)
			}
		})
	})
}

func TestPacketConnDeadlinesAndClear(t *testing.T) {
	t.Run("write deadline expires while blocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer srv.Close()
			defer cli.Close()

			for range DefaultPacketQueueCap {
				if _, err := cli.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			if err := cli.SetWriteDeadline(start.Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			_, err := cli.Write([]byte("timeout"))
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("blocked write err = %v, want os.ErrDeadlineExceeded", err)
			}
			if got := time.Since(start); got != 2*time.Second {
				t.Fatalf("elapsed = %v, want 2s", got)
			}
		})
	})

	t.Run("SetDeadline zero clears active deadline during wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer srv.Close()
			defer cli.Close()

			if err := srv.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			readCh := make(chan string, 1)
			errCh := make(chan error, 1)
			go func() {
				buf := make([]byte, 32)
				n, err := srv.Read(buf)
				if err != nil {
					errCh <- err
					return
				}
				readCh <- string(buf[:n])
			}()
			synctest.Wait()

			if err := srv.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(5 * time.Second)
			if _, err := cli.Write([]byte("still-alive")); err != nil {
				t.Fatal(err)
			}

			select {
			case err := <-errCh:
				t.Fatalf("read failed after clearing deadline: %v", err)
			case got := <-readCh:
				if got != "still-alive" {
					t.Fatalf("read = %q, want %q", got, "still-alive")
				}
			}
		})
	})

	t.Run("past deadline beats queued data", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := NewPacketPair()
			defer srv.Close()
			defer cli.Close()

			if _, err := cli.Write([]byte("queued")); err != nil {
				t.Fatal(err)
			}
			if err := srv.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := srv.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("read with past deadline = %v, want os.ErrDeadlineExceeded", err)
			}
		})
	})
}

func TestPacketConnShortReadTruncationAndZoneCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvAddr := &net.UDPAddr{IP: net.ParseIP("fe80::1"), Port: 20015, Zone: "en0"}
		cliAddr := &net.UDPAddr{IP: net.ParseIP("fe80::2"), Port: 20016, Zone: "en1"}
		srv, cli := NewPacketPair(WithUDPAddrs(srvAddr, cliAddr))
		defer srv.Close()
		defer cli.Close()

		cliAddr.Port = 9999
		cliAddr.Zone = "mutated"

		if _, err := cli.Write([]byte("abcdefgh")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 3)
		n, from, err := srv.ReadFrom(buf)
		if err != nil {
			t.Fatalf("ReadFrom: %v", err)
		}
		if n != 3 || !bytes.Equal(buf, []byte("abc")) {
			t.Fatalf("ReadFrom = (%d, %q), want (3, %q)", n, buf, "abc")
		}
		udpFrom, ok := from.(*net.UDPAddr)
		if !ok || udpFrom.Zone != "en1" || udpFrom.Port != 20016 || !udpFrom.IP.Equal(net.ParseIP("fe80::2")) {
			t.Fatalf("from = %#v, want fe80::2%%en1:20016", from)
		}
	})
}

func TestPacketConnDialContextHermeticOpError(t *testing.T) {
	srv, cli := NewPacketPair()
	defer srv.Close()
	defer cli.Close()

	for _, tc := range []struct {
		network string
		wantNet string
	}{
		{"udp", "udp"},
		{"", "udp"},
		{"udp4", "udp4"},
	} {
		conn, err := srv.DialContext(t.Context(), tc.network, srv.LocalAddr().String())
		if conn != nil {
			_ = conn.Close()
			t.Fatalf("DialContext(%q) returned non-nil conn", tc.network)
		}
		if err == nil {
			t.Fatalf("DialContext(%q) succeeded, want hermetic *net.OpError", tc.network)
		}
		if errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("DialContext(%q) err = %v, must not wrap errors.ErrUnsupported", tc.network, err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("DialContext(%q) err = %T (%v), want *net.OpError", tc.network, err, err)
		}
		if opErr.Op != "dial" || opErr.Net != tc.wantNet {
			t.Fatalf("DialContext(%q) OpError = (Op=%q, Net=%q), want (dial, %q)", tc.network, opErr.Op, opErr.Net, tc.wantNet)
		}
		if msg := err.Error(); !strings.Contains(msg, "NewPacketPair") || !strings.Contains(msg, "ListenPacket") {
			t.Fatalf("DialContext(%q) message = %q, want guidance naming NewPacketPair and ListenPacket", tc.network, msg)
		}
	}

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic on nil Context")
		}
		if msg, ok := r.(string); !ok || !strings.HasPrefix(msg, "wiretest:") {
			t.Fatalf("panic = %v, want wiretest: prefix", r)
		}
	}()
	var nilCtx context.Context
	_, _ = srv.DialContext(nilCtx, "udp", srv.LocalAddr().String())
}

func TestPacketConnPostCloseSetDeadline(t *testing.T) {
	srv, cli := NewPacketPair()
	defer srv.Close()

	localAddr := cli.LocalAddr()
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cli.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetDeadline after peer Close = %v, want nil", err)
	}
	if err := cli.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("SetReadDeadline after peer Close = %v, want nil", err)
	}
	if err := cli.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("SetWriteDeadline after peer Close = %v, want nil", err)
	}

	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	for _, call := range []struct {
		name string
		err  error
	}{
		{"SetDeadline", cli.SetDeadline(time.Now().Add(time.Second))},
		{"SetReadDeadline", cli.SetReadDeadline(time.Time{})},
		{"SetWriteDeadline", cli.SetWriteDeadline(time.Time{})},
	} {
		var opErr *net.OpError
		if !errors.Is(call.err, net.ErrClosed) || !errors.As(call.err, &opErr) {
			t.Fatalf("%s after Close = %#v, want *net.OpError wrapping net.ErrClosed", call.name, call.err)
		}
		if opErr.Op != "set" || opErr.Net != "udp" || opErr.Source != nil || opErr.Addr.String() != localAddr.String() {
			t.Fatalf("%s OpError = {Op:%q Net:%q Source:%v Addr:%v}, want {Op:\"set\" Net:\"udp\" Source:nil Addr:%v}",
				call.name, opErr.Op, opErr.Net, opErr.Source, opErr.Addr, localAddr)
		}
	}
}
