package wiretest_test

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestBlackboxActiveAndCutTerminatedStreams(t *testing.T) {
	t.Run("Reset excludes stream from ActiveConnections and cut methods while preserving ConnInfo", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			if err := srv.(*wiretest.StreamConn).Reset(); err != nil {
				t.Fatalf("srv.Reset: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after srv.Reset = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after srv.Reset = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after srv.Reset = %d, want 0", n)
			}
			if _, ok := vnet.ConnInfo(cli); !ok {
				t.Fatal("ConnInfo(cli) = false after single-side Reset, want true until both close")
			}
			if _, ok := vnet.ConnInfo(srv); !ok {
				t.Fatal("ConnInfo(srv) = false after single-side Reset, want true until both close")
			}
		})
	})

	t.Run("SetLinger(0)+Close excludes stream from ActiveConnections and cut methods", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(2)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer cli.Close()

			if err := srv.(*wiretest.StreamConn).SetLinger(0); err != nil {
				t.Fatalf("SetLinger(0): %v", err)
			}
			if err := srv.Close(); err != nil {
				t.Fatalf("srv.Close: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after SetLinger(0)+Close = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after SetLinger(0)+Close = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after SetLinger(0)+Close = %d, want 0", n)
			}
		})
	})

	t.Run("CutAfterBytes Disconnect excludes stream from ActiveConnections and cut methods", func(t *testing.T) {
		for _, useReset := range []bool{false, true} {
			name := "FIN"
			if useReset {
				name = "RST"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(3)
					defer vnet.Close()
					ln := vnet.MustListen("tcp", "10.0.1.1:8080")

					srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
					defer srv.Close()
					defer cli.Close()

					cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 4, useReset)
					if _, err := cli.Write([]byte("1234")); err != nil {
						t.Fatalf("cli.Write: %v", err)
					}
					if got := vnet.ActiveConnections(); got != 0 {
						t.Fatalf("ActiveConnections after CutAfterBytes = %d, want 0", got)
					}
					if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
						t.Fatalf("CloseConnections after CutAfterBytes = %d, want 0", n)
					}
					if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
						t.Fatalf("ResetConnections after CutAfterBytes = %d, want 0", n)
					}
				})
			})
		}
	})

	t.Run("HealReset excludes stream from ActiveConnections and cut methods", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(4)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{HealReset: true})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("dirty")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			vnet.HealAll()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after HealReset = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after HealReset = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after HealReset = %d, want 0", n)
			}
			if _, ok := vnet.ConnInfo(cli); !ok {
				t.Fatal("ConnInfo(cli) = false after HealReset, want true until both close")
			}
		})
	})

	t.Run("BlackholeTimeout and KeepAlive abort exclude stream from ActiveConnections and cut methods", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(5)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 40 * time.Millisecond})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("probe")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after BlackholeTimeout = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after BlackholeTimeout = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after BlackholeTimeout = %d, want 0", n)
			}
			// Closing the aborted client handle must not resurrect the stream.
			_ = cli.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after BlackholeTimeout + cli.Close = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after BlackholeTimeout + cli.Close = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after BlackholeTimeout + cli.Close = %d, want 0", n)
			}
		})

		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(6)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			if err := cli.(*wiretest.StreamConn).SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     20 * time.Millisecond,
				Interval: 10 * time.Millisecond,
				Count:    2,
			}); err != nil {
				t.Fatalf("SetKeepAliveConfig: %v", err)
			}
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after KeepAlive abort = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after KeepAlive abort = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after KeepAlive abort = %d, want 0", n)
			}
			// Closing the aborted client handle must not resurrect the stream.
			_ = cli.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after KeepAlive abort + cli.Close = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("CloseConnections after KeepAlive abort + cli.Close = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("ResetConnections after KeepAlive abort + cli.Close = %d, want 0", n)
			}
		})
	})

	t.Run("Host.Crash excludes stream from CloseConnections and ResetConnections", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()
			h1 := vnet.NewHost("10.0.0.1")
			h2 := vnet.NewHost("10.0.0.2")
			ln := h2.MustListen("tcp", "10.0.0.2:8080")

			srvCh := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err == nil {
					srvCh <- c
				}
			}()
			cli, err := h1.Dial("tcp", "10.0.0.2:8080")
			if err != nil {
				t.Fatalf("h1.Dial: %v", err)
			}
			defer cli.Close()
			srv := <-srvCh
			defer srv.Close()

			h2.Crash()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after h2.Crash = %d, want 0", got)
			}
			if n := vnet.CloseConnections(h1.Addr(), h2.Addr()); n != 0 {
				t.Fatalf("CloseConnections after h2.Crash = %d, want 0", n)
			}
			if n := vnet.ResetConnections(h1.Addr(), h2.Addr()); n != 0 {
				t.Fatalf("ResetConnections after h2.Crash = %d, want 0", n)
			}
		})
	})

	t.Run("repeated CloseConnections and ResetConnections are idempotent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(8)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			srv1, cli1 := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv1.Close()
			defer cli1.Close()

			if n := vnet.CloseConnections(ipAddr("10.0.1.1")); n != 1 {
				t.Fatalf("first CloseConnections(srv) = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("ActiveConnections in CLOSE_WAIT = %d, want 1", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("second CloseConnections(srv) = %d, want 0", n)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1")); n != 1 {
				t.Fatalf("CloseConnections(cli) = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after both closed = %d, want 0", got)
			}
			if n := vnet.CloseConnections(ipAddr("10.0.0.1")); n != 0 {
				t.Fatalf("repeated CloseConnections(cli) = %d, want 0", n)
			}

			srv2, cli2 := acceptDialPair(t, vnet, ln, "10.0.0.2:41002", "10.0.1.1:8080")
			defer srv2.Close()
			defer cli2.Close()

			if n := vnet.ResetConnections(ipAddr("10.0.1.1")); n != 1 {
				t.Fatalf("first ResetConnections(srv) = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after ResetConnections = %d, want 0", got)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.1.1")); n != 0 {
				t.Fatalf("second ResetConnections(srv) = %d, want 0", n)
			}
			if n := vnet.ResetConnections(ipAddr("10.0.0.2")); n != 0 {
				t.Fatalf("ResetConnections(cli) after ResetConnections(srv) = %d, want 0", n)
			}
		})
	})
}

func TestBlackboxSingleStackHostListenFamilyEnforcement(t *testing.T) {
	t.Run("IPv4-only host resolves wildcard/localhost to IPv4 and rejects IPv6", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(10)
			defer vnet.Close()
			h4 := vnet.NewHost("10.0.0.1")

			lnWild := h4.MustListen("tcp", ":0")
			defer lnWild.Close()
			if ip := lnWild.Addr().(*net.TCPAddr).IP; ip.To4() == nil || !ip.IsUnspecified() {
				t.Fatalf("h4 Listen(:0) Addr = %v, want 0.0.0.0:<port>", lnWild.Addr())
			}

			lnLocal := h4.MustListen("tcp", "localhost:0")
			defer lnLocal.Close()
			if ip := lnLocal.Addr().(*net.TCPAddr).IP; ip.String() != "127.0.0.1" {
				t.Fatalf("h4 Listen(localhost:0) Addr = %v, want 127.0.0.1:<port>", lnLocal.Addr())
			}

			// Verify both are dialable from h4.
			go func() {
				if c, err := lnWild.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c1, err := h4.Dial("tcp", net.JoinHostPort("10.0.0.1", strconv.Itoa(lnWild.Addr().(*net.TCPAddr).Port)))
			if err != nil {
				t.Fatalf("h4.Dial wild listener: %v", err)
			}
			_ = c1.Close()

			go func() {
				if c, err := lnLocal.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c2, err := h4.Dial("tcp", lnLocal.Addr().String())
			if err != nil {
				t.Fatalf("h4.Dial localhost listener: %v", err)
			}
			_ = c2.Close()

			epWild := h4.MustListenPacket("udp", ":0")
			defer epWild.Close()
			if ip := epWild.LocalAddr().(*net.UDPAddr).IP; ip.To4() == nil || !ip.IsUnspecified() {
				t.Fatalf("h4 ListenPacket(:0) Addr = %v, want 0.0.0.0:<port>", epWild.LocalAddr())
			}

			epLocal := h4.MustListenPacket("udp", "localhost:0")
			defer epLocal.Close()
			if ip := epLocal.LocalAddr().(*net.UDPAddr).IP; ip.String() != "127.0.0.1" {
				t.Fatalf("h4 ListenPacket(localhost:0) Addr = %v, want 127.0.0.1:<port>", epLocal.LocalAddr())
			}

			for _, tc := range []struct {
				net  string
				addr string
			}{
				{"tcp", "[::1]:0"},
				{"tcp", "[::]:0"},
				{"tcp", "[2001:db8::1]:0"},
				{"tcp6", ":0"},
				{"tcp6", "localhost:0"},
				{"tcp6", "[::]:0"},
				{"tcp6", "[::1]:0"},
			} {
				var opErr *net.OpError
				if _, err := h4.Listen(tc.net, tc.addr); !errors.As(err, &opErr) || !errors.Is(err, syscall.EAFNOSUPPORT) {
					t.Errorf("h4.Listen(%q, %q) = %v, want *net.OpError(EAFNOSUPPORT)", tc.net, tc.addr, err)
				}
			}
			for _, tc := range []struct {
				net  string
				addr string
			}{
				{"udp", "[::1]:0"},
				{"udp", "[::]:0"},
				{"udp", "[2001:db8::1]:0"},
				{"udp6", ":0"},
				{"udp6", "localhost:0"},
				{"udp6", "[::]:0"},
				{"udp6", "[::1]:0"},
			} {
				var opErr *net.OpError
				if _, err := h4.ListenPacket(tc.net, tc.addr); !errors.As(err, &opErr) || !errors.Is(err, syscall.EAFNOSUPPORT) {
					t.Errorf("h4.ListenPacket(%q, %q) = %v, want *net.OpError(EAFNOSUPPORT)", tc.net, tc.addr, err)
				}
			}
		})
	})

	t.Run("IPv6-only host resolves wildcard/localhost to IPv6 and rejects IPv4", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(11)
			defer vnet.Close()
			h6 := vnet.NewHost("2001:db8::1")

			lnWild := h6.MustListen("tcp", ":0")
			defer lnWild.Close()
			if ip := lnWild.Addr().(*net.TCPAddr).IP; ip.To4() != nil || !ip.IsUnspecified() {
				t.Fatalf("h6 Listen(:0) Addr = %v, want [::]:<port>", lnWild.Addr())
			}

			lnLocal := h6.MustListen("tcp", "localhost:0")
			defer lnLocal.Close()
			if ip := lnLocal.Addr().(*net.TCPAddr).IP; ip.String() != "::1" {
				t.Fatalf("h6 Listen(localhost:0) Addr = %v, want [::1]:<port>", lnLocal.Addr())
			}

			go func() {
				if c, err := lnWild.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c1, err := lnWild.DialContext(t.Context(), "tcp", "")
			if err != nil {
				t.Fatalf("lnWild.DialContext: %v", err)
			}
			_ = c1.Close()

			go func() {
				if c, err := lnLocal.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c2, err := h6.Dial("tcp", lnLocal.Addr().String())
			if err != nil {
				t.Fatalf("h6.Dial localhost listener: %v", err)
			}
			_ = c2.Close()

			epWild := h6.MustListenPacket("udp", ":0")
			defer epWild.Close()
			if ip := epWild.LocalAddr().(*net.UDPAddr).IP; ip.To4() != nil || !ip.IsUnspecified() {
				t.Fatalf("h6 ListenPacket(:0) Addr = %v, want [::]:<port>", epWild.LocalAddr())
			}
			if _, err := epWild.WriteTo([]byte("x"), udpAddr(t, "127.0.0.1:9999")); !errors.Is(err, syscall.EAFNOSUPPORT) {
				t.Fatalf("h6 wildcard WriteTo IPv4 = %v, want EAFNOSUPPORT", err)
			}

			epLocal := h6.MustListenPacket("udp", "localhost:0")
			defer epLocal.Close()
			if ip := epLocal.LocalAddr().(*net.UDPAddr).IP; ip.String() != "::1" {
				t.Fatalf("h6 ListenPacket(localhost:0) Addr = %v, want [::1]:<port>", epLocal.LocalAddr())
			}

			for _, tc := range []struct {
				net  string
				addr string
			}{
				{"tcp", "127.0.0.1:0"},
				{"tcp", "0.0.0.0:0"},
				{"tcp", "10.0.0.1:0"},
				{"tcp4", ":0"},
				{"tcp4", "localhost:0"},
				{"tcp4", "0.0.0.0:0"},
				{"tcp4", "127.0.0.1:0"},
			} {
				var opErr *net.OpError
				if _, err := h6.Listen(tc.net, tc.addr); !errors.As(err, &opErr) || !errors.Is(err, syscall.EAFNOSUPPORT) {
					t.Errorf("h6.Listen(%q, %q) = %v, want *net.OpError(EAFNOSUPPORT)", tc.net, tc.addr, err)
				}
			}
			for _, tc := range []struct {
				net  string
				addr string
			}{
				{"udp", "127.0.0.1:0"},
				{"udp", "0.0.0.0:0"},
				{"udp", "10.0.0.1:0"},
				{"udp4", ":0"},
				{"udp4", "localhost:0"},
				{"udp4", "0.0.0.0:0"},
				{"udp4", "127.0.0.1:0"},
			} {
				var opErr *net.OpError
				if _, err := h6.ListenPacket(tc.net, tc.addr); !errors.As(err, &opErr) || !errors.Is(err, syscall.EAFNOSUPPORT) {
					t.Errorf("h6.ListenPacket(%q, %q) = %v, want *net.OpError(EAFNOSUPPORT)", tc.net, tc.addr, err)
				}
			}
		})
	})
}

func TestBlackboxFaultConnReadMaxSegmentAfterDropNextDisarm(t *testing.T) {
	for _, delay := range []time.Duration{0, 20 * time.Millisecond} {
		name := "Delay0"
		if delay > 0 {
			name = "Delay20ms"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, cli := wiretest.NewPipePair()
				defer srv.Close()
				defer cli.Close()

				fc := wiretest.WrapConn(cli, wiretest.StreamFault{
					MaxSegment: 4,
					Delay:      delay,
					Direction:  wiretest.DirInbound,
				})
				fc.DropNext(wiretest.DirInbound, wiretest.DropSilent)

				const payload = "0123456789abcdef"
				type readRes struct {
					data string
					err  error
				}
				firstCh := make(chan readRes, 1)
				go func() {
					buf := make([]byte, 16)
					n, err := fc.Read(buf)
					firstCh <- readRes{string(buf[:n]), err}
				}()
				synctest.Wait()

				// Disarm DropNext while Read is already blocked inside underlying f.c.Read.
				fc.DropNext(wiretest.DirInbound, wiretest.DropNone)
				if _, err := srv.Write([]byte(payload)); err != nil {
					t.Fatalf("srv.Write: %v", err)
				}
				if err := srv.CloseWrite(); err != nil {
					t.Fatalf("srv.CloseWrite: %v", err)
				}

				first := <-firstCh
				if first.err != nil {
					t.Fatalf("first Read err = %v, want nil", first.err)
				}
				if len(first.data) != 4 {
					t.Fatalf("first Read len = %d (%q), want 4 (MaxSegment)", len(first.data), first.data)
				}

				got := first.data
				buf := make([]byte, 16)
				for {
					n, err := fc.Read(buf)
					if n > 4 {
						t.Fatalf("subsequent Read len = %d (%q), exceeds MaxSegment=4", n, buf[:n])
					}
					got += string(buf[:n])
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatalf("subsequent Read err = %v", err)
					}
				}
				if got != payload {
					t.Fatalf("reassembled payload = %q, want %q", got, payload)
				}
			})
		})
	}
}

type dataWithErrPacketConn struct {
	payload []byte
	addr    net.Addr
	err     error
	reads   int
	closed  bool
}

func (c *dataWithErrPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	c.reads++
	if c.reads == 1 {
		n := copy(p, c.payload)
		return n, c.addr, c.err
	}
	return 0, nil, net.ErrClosed
}

func (c *dataWithErrPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (c *dataWithErrPacketConn) Close() error                              { c.closed = true; return nil }
func (c *dataWithErrPacketConn) LocalAddr() net.Addr                       { return c.addr }
func (c *dataWithErrPacketConn) SetDeadline(time.Time) error               { return nil }
func (c *dataWithErrPacketConn) SetReadDeadline(time.Time) error           { return nil }
func (c *dataWithErrPacketConn) SetWriteDeadline(time.Time) error          { return nil }

func TestBlackboxFaultPacketConnReadFromNonNilErrWithData(t *testing.T) {
	peer := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5555}
	sentinel := errors.New("trailing-err")

	t.Run("DropFirst drops packet and returns error without copying payload", func(t *testing.T) {
		pc := &dataWithErrPacketConn{payload: []byte("secret"), addr: peer, err: sentinel}
		fpc := wiretest.WrapPacketConn(pc, wiretest.PacketFault{
			DropFirst: 1,
			Direction: wiretest.DirInbound,
		})
		buf := []byte("XXXXXX")
		n, addr, err := fpc.ReadFrom(buf)
		if n != 0 || addr != nil || !errors.Is(err, sentinel) {
			t.Fatalf("ReadFrom = (%d, %v, %v), want (0, nil, sentinel)", n, addr, err)
		}
		if string(buf) != "XXXXXX" {
			t.Fatalf("caller buffer mutated on dropped packet: %q", buf)
		}
	})

	t.Run("TruncateAt and DisconnectAfter apply to data returned with non-nil err", func(t *testing.T) {
		pc := &dataWithErrPacketConn{payload: []byte("abcdef"), addr: peer, err: sentinel}
		fpc := wiretest.WrapPacketConn(pc, wiretest.PacketFault{
			TruncateAt:      3,
			DisconnectAfter: 1,
			Direction:       wiretest.DirInbound,
		})
		buf := make([]byte, 16)
		n, addr, err := fpc.ReadFrom(buf)
		if n != 3 || string(buf[:n]) != "abc" || addr != peer || !errors.Is(err, sentinel) {
			t.Fatalf("first ReadFrom = (%d, %q, %v, %v), want (3, \"abc\", peer, sentinel)", n, buf[:n], addr, err)
		}
		if !pc.closed {
			t.Fatal("DisconnectAfter did not close underlying PacketConn")
		}
		if _, _, err := fpc.ReadFrom(buf); !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("second ReadFrom err = %v, want ErrDisconnected", err)
		}
	})

	t.Run("Delay stages packet and error across deadline interruption", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pc := &dataWithErrPacketConn{payload: []byte("abcdef"), addr: peer, err: sentinel}
			fpc := wiretest.WrapPacketConn(pc, wiretest.PacketFault{
				Delay:      30 * time.Millisecond,
				TruncateAt: 4,
				Direction:  wiretest.DirInbound,
			})
			start := time.Now()
			if err := fpc.SetReadDeadline(start.Add(10 * time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			buf := make([]byte, 16)
			if n, _, err := fpc.ReadFrom(buf); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("interrupted ReadFrom = (%d, %v), want (0, ErrDeadlineExceeded)", n, err)
			}
			if err := fpc.SetReadDeadline(time.Time{}); err != nil {
				t.Fatalf("clear SetReadDeadline: %v", err)
			}
			n, addr, err := fpc.ReadFrom(buf)
			if n != 4 || string(buf[:n]) != "abcd" || addr != peer || !errors.Is(err, sentinel) {
				t.Fatalf("resumed ReadFrom = (%d, %q, %v, %v), want (4, \"abcd\", peer, sentinel)", n, buf[:n], addr, err)
			}
			if elapsed := time.Since(start); elapsed != 30*time.Millisecond {
				t.Fatalf("elapsed = %v, want 30ms", elapsed)
			}
		})
	})
}

func TestBlackboxStreamConnSetReadBufferSizeAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		if err := cli.Close(); err != nil {
			t.Fatalf("cli.Close: %v", err)
		}
		var opErr *net.OpError
		if err := cli.SetReadBufferSize(wiretest.BufferBytes(128)); !errors.As(err, &opErr) || !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetReadBufferSize after Close = %v, want *net.OpError(net.ErrClosed)", err)
		}

		srv2, cli2 := wiretest.NewPipePair()
		defer srv2.Close()
		if err := cli2.Reset(); err != nil {
			t.Fatalf("cli2.Reset: %v", err)
		}
		if err := cli2.SetReadBufferSize(wiretest.BufferBytes(128)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetReadBufferSize after Reset = %v, want net.ErrClosed", err)
		}

		srv3, cli3 := wiretest.NewPipePair()
		defer srv3.Close()
		defer cli3.Close()
		cli3.CutAfterBytes(wiretest.DirOutbound, 2, false)
		if _, err := cli3.Write([]byte("hi")); err != nil {
			t.Fatalf("cli3.Write: %v", err)
		}
		if err := cli3.SetReadBufferSize(wiretest.BufferBytes(128)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetReadBufferSize after Disconnect = %v, want net.ErrClosed", err)
		}

		vnet := wiretest.NewNet(15)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 20 * time.Millisecond})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		s4, c4 := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer s4.Close()
		defer c4.Close()
		vnet.SetPartition(c4.LocalAddr(), s4.LocalAddr(), true)
		_, _ = c4.Write([]byte("x"))
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if err := c4.(*wiretest.StreamConn).SetReadBufferSize(wiretest.BufferBytes(128)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetReadBufferSize after BlackholeTimeout = %v, want net.ErrClosed", err)
		}
	})
}

func TestBlackboxHostLeaveGroupValidation(t *testing.T) {
	vnet := wiretest.NewNet(16)
	h := vnet.NewHost("10.0.0.1")

	for _, bad := range []netip.Addr{
		netip.Addr{},
		netip.MustParseAddr("10.0.0.1"),
		netip.MustParseAddr("127.0.0.1"),
		netip.MustParseAddr("2001:db8::1"),
	} {
		if err := h.LeaveGroup(bad); err == nil {
			t.Errorf("LeaveGroup(%v) = nil, want error", bad)
		}
	}

	grp := netip.MustParseAddr("239.1.2.3")
	if err := h.JoinGroup(grp); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}
	if err := h.LeaveGroup(grp); err != nil {
		t.Fatalf("LeaveGroup on open Net: %v", err)
	}

	if err := vnet.Close(); err != nil {
		t.Fatalf("vnet.Close: %v", err)
	}
	if err := h.LeaveGroup(grp); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("LeaveGroup on closed Net = %v, want net.ErrClosed", err)
	}
}

func TestBlackboxValidateStreamConfigMinSegmentWithoutMaxSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(17)
		defer vnet.Close()
		fixed := wiretest.StreamConfig{MinSegment: 4, MaxSegment: 0}
		vnet.SetStreamConfig(fixed)
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		defer ln.Close()

		cli, err := vnet.DialStreamContext(t.Context(), "tcp", "10.0.1.1:8080")
		if err != nil {
			t.Fatalf("DialStreamContext: %v", err)
		}
		defer cli.Close()
		srv, err := ln.AcceptStream()
		if err != nil {
			t.Fatalf("AcceptStream: %v", err)
		}
		defer srv.Close()

		if _, err := cli.Write([]byte("abcdefgh")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		buf := make([]byte, 16)
		n, err := srv.Read(buf)
		if err != nil || n != 4 || string(buf[:n]) != "abcd" {
			t.Fatalf("first Read = (%q, %v), want (\"abcd\", nil)", string(buf[:n]), err)
		}
		n, err = srv.Read(buf)
		if err != nil || n != 4 || string(buf[:n]) != "efgh" {
			t.Fatalf("second Read = (%q, %v), want (\"efgh\", nil)", string(buf[:n]), err)
		}
	})
}

func TestBlackboxNewHostRejectsZonedIPv6AndNewPacketPairValidatesPorts(t *testing.T) {
	vnet := wiretest.NewNet(18)
	defer vnet.Close()

	for _, zoned := range []string{"fe80::1%eth0", "2001:db8::1%en0", "10.0.0.1%eth0"} {
		mustPanic(t, "NewHost("+zoned+")", func() {
			vnet.NewHost(zoned)
		})
	}

	for _, tc := range []struct {
		name         string
		srv, cliPort int
	}{
		{"negative srv", -1, 1000},
		{"negative cli", 1000, -1},
		{"overflow srv", 65536, 1000},
		{"overflow cli", 1000, 65536},
	} {
		mustPanic(t, "WithUDPAddrs "+tc.name, func() {
			wiretest.NewPacketPair(wiretest.WithUDPAddrs(
				&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: tc.srv},
				&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: tc.cliPort},
			))
		})
	}

	srv, cli := wiretest.NewPacketPair(wiretest.WithUDPAddrs(
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 0},
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 65535},
	))
	_ = srv.Close()
	_ = cli.Close()
}

type customNetAddr struct {
	network string
	text    string
}

func (a customNetAddr) Network() string { return a.network }
func (a customNetAddr) String() string  { return a.text }

func TestBlackboxPacketEndpointWriteToRejectsNonUDPNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(19)
		defer vnet.Close()

		src := vnet.MustListenPacket("udp", "127.0.0.1:41201")
		dst := vnet.MustListenPacket("udp", "127.0.0.1:41202")
		defer dst.Close()

		for _, bad := range []net.Addr{
			&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 41202},
			&net.IPAddr{IP: net.IPv4(127, 0, 0, 1)},
			customNetAddr{network: "tcp", text: "127.0.0.1:41202"},
			customNetAddr{network: "pipe", text: "127.0.0.1:41202"},
			customNetAddr{network: "", text: "127.0.0.1:41202"},
		} {
			var opErr *net.OpError
			if _, err := src.WriteTo([]byte("no"), bad); !errors.As(err, &opErr) || !errors.Is(err, syscall.EINVAL) {
				t.Errorf("WriteTo(%T %q) = %v, want *net.OpError(EINVAL)", bad, bad.Network(), err)
			}
		}

		// Custom net.Addr with udp/udp4 network still works.
		for _, netName := range []string{"udp", "udp4"} {
			n, err := src.WriteTo([]byte("ok"), customNetAddr{network: netName, text: dst.LocalAddr().String()})
			if err != nil || n != 2 {
				t.Fatalf("WriteTo(%q) = (%d, %v), want (2, nil)", netName, n, err)
			}
			var buf [8]byte
			rn, _, ok := dst.TryReadFrom(buf[:])
			if !ok || string(buf[:rn]) != "ok" {
				t.Fatalf("TryReadFrom(%q) = (%q, %v), want (\"ok\", true)", netName, buf[:rn], ok)
			}
		}

		// Deadline and closed checks still take precedence over invalid network.
		tcpTarget := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 41202}
		if err := src.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
			t.Fatalf("SetWriteDeadline: %v", err)
		}
		if _, err := src.WriteTo([]byte("late"), tcpTarget); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("expired deadline WriteTo(TCPAddr) = %v, want os.ErrDeadlineExceeded", err)
		}
		if err := src.Close(); err != nil {
			t.Fatalf("src.Close: %v", err)
		}
		if _, err := src.WriteTo([]byte("closed"), tcpTarget); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closed WriteTo(TCPAddr) = %v, want net.ErrClosed", err)
		}
	})
}
