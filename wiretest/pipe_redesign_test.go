package wiretest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestBufferSizeValueSemantics(t *testing.T) {
	if wiretest.UnlimitedBuffer.IsLimited() || wiretest.UnlimitedBuffer.Bytes() != 0 || wiretest.UnlimitedBuffer.String() != "unlimited" {
		t.Fatalf("UnlimitedBuffer = %#v (%q)", wiretest.UnlimitedBuffer, wiretest.UnlimitedBuffer.String())
	}
	if !wiretest.ZeroBuffer.IsLimited() || wiretest.ZeroBuffer.Bytes() != 0 || wiretest.ZeroBuffer.String() != "0B" {
		t.Fatalf("ZeroBuffer = %#v (%q)", wiretest.ZeroBuffer, wiretest.ZeroBuffer.String())
	}
	if wiretest.BufferBytes(0) != wiretest.ZeroBuffer {
		t.Fatalf("BufferBytes(0) = %#v, want ZeroBuffer", wiretest.BufferBytes(0))
	}
	b := wiretest.BufferBytes(4096)
	if !b.IsLimited() || b.Bytes() != 4096 || b.String() != "4096B" {
		t.Fatalf("BufferBytes(4096) = %#v (%q)", b, b.String())
	}
	mustPanic(t, "BufferBytes(-1)", func() {
		_ = wiretest.BufferBytes(-1)
	})
}

func TestStreamConfigZeroBufferBackpressureOnNet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{ReadBuffer: wiretest.ZeroBuffer})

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

		writeDone := make(chan error, 1)
		go func() {
			_, werr := cli.Write([]byte("blocked"))
			writeDone <- werr
		}()
		synctest.Wait()
		select {
		case err := <-writeDone:
			t.Fatalf("Write returned with ZeroBuffer before grow: %v", err)
		default:
		}

		if err := srv.SetReadBufferSize(wiretest.BufferBytes(16)); err != nil {
			t.Fatalf("SetReadBufferSize: %v", err)
		}
		if err := <-writeDone; err != nil {
			t.Fatalf("Write after grow: %v", err)
		}
		buf := make([]byte, 16)
		n, err := srv.Read(buf)
		if err != nil || string(buf[:n]) != "blocked" {
			t.Fatalf("Read = (%q, %v), want (\"blocked\", nil)", string(buf[:n]), err)
		}
	})
}

func TestNewPipePairOptionsAndWireConfig(t *testing.T) {
	t.Run("defaults_peer_and_option_order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair(
				wiretest.WithReadBuffer(wiretest.ZeroBuffer),
				wiretest.WithWireConfig(wiretest.WireConfig{
					MinDelay:   10 * time.Millisecond,
					MinSegment: 4,
				}),
			)
			defer srv.Close()
			defer cli.Close()

			if srv.Peer() != cli || cli.Peer() != srv {
				t.Fatal("Peer() did not return paired endpoint")
			}

			// WithReadBuffer(ZeroBuffer) must win over WithWireConfig's zero ReadBuffer.
			done := make(chan error, 1)
			go func() {
				_, err := cli.Write([]byte("abcdefgh"))
				done <- err
			}()
			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("Write did not block under WithReadBuffer(ZeroBuffer): %v", err)
			default:
			}

			if err := srv.SetReadBufferSize(wiretest.UnlimitedBuffer); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("Write after unlock: %v", err)
			}

			start := time.Now()
			buf := make([]byte, 16)
			n, err := srv.Read(buf)
			if err != nil || n != 4 || string(buf[:n]) != "abcd" {
				t.Fatalf("first Read = (%q, %v), want (\"abcd\", nil)", string(buf[:n]), err)
			}
			if elapsed := time.Since(start); elapsed != 10*time.Millisecond {
				t.Fatalf("elapsed = %v, want 10ms", elapsed)
			}
			n, err = srv.Read(buf)
			if err != nil || n != 4 || string(buf[:n]) != "efgh" {
				t.Fatalf("second Read = (%q, %v), want (\"efgh\", nil)", string(buf[:n]), err)
			}
		})
	})

	t.Run("dir_wire_config_and_custom_addrs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sAddr := &net.TCPAddr{IP: net.IPv4(10, 1, 2, 3).To4(), Port: 5432}
			cAddr := &net.TCPAddr{IP: net.IPv4(10, 1, 2, 4).To4(), Port: 55000}
			srv, cli := wiretest.NewPipePair(
				wiretest.WithAddrs(sAddr, cAddr),
				wiretest.WithDirWireConfig(
					wiretest.WireConfig{MinDelay: 25 * time.Millisecond},
					wiretest.WireConfig{MinDelay: 5 * time.Millisecond},
				),
				wiretest.WithSeed(7),
			)
			defer srv.Close()
			defer cli.Close()

			if srv.LocalAddr().String() != "10.1.2.3:5432" || cli.LocalAddr().String() != "10.1.2.4:55000" {
				t.Fatalf("addrs = srv:%v cli:%v", srv.LocalAddr(), cli.LocalAddr())
			}

			t0 := time.Now()
			if _, err := cli.Write([]byte("c2s")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 8)
			if _, err := srv.Read(buf); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(t0); d != 5*time.Millisecond {
				t.Fatalf("c2s delay = %v, want 5ms", d)
			}

			t1 := time.Now()
			if _, err := srv.Write([]byte("s2c")); err != nil {
				t.Fatal(err)
			}
			if _, err := cli.Read(buf); err != nil {
				t.Fatal(err)
			}
			if d := time.Since(t1); d != 25*time.Millisecond {
				t.Fatalf("s2c delay = %v, want 25ms", d)
			}
		})
	})

	t.Run("set_wire_config_pins_against_net_refresh_and_supports_outbound_policy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(9)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()

			cli, err := ln.DialStream()
			if err != nil {
				t.Fatalf("DialStream: %v", err)
			}
			defer cli.Close()
			srv, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("AcceptStream: %v", err)
			}
			defer srv.Close()

			// Configure client-to-server from the server side using DirInbound.
			srv.SetWireConfig(wiretest.DirInbound, wiretest.WireConfig{
				MinSegment: 3,
				ReadBuffer: wiretest.BufferBytes(64),
			})
			// Subsequent Net.SetStreamConfig must not overwrite pinned stream config.
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:   time.Second,
				ReadBuffer: wiretest.ZeroBuffer,
			})

			t0 := time.Now()
			if _, err := cli.Write([]byte("abcdef")); err != nil {
				t.Fatalf("Write: %v", err)
			}
			buf := make([]byte, 16)
			n, err := srv.Read(buf)
			if err != nil || string(buf[:n]) != "abc" {
				t.Fatalf("Read = (%q, %v), want (\"abc\", nil)", string(buf[:n]), err)
			}
			if time.Since(t0) != 0 {
				t.Fatalf("pinned config was overwritten by Net.SetStreamConfig delay: %v", time.Since(t0))
			}

			// Clear policy via SetOutboundPolicy(nil).
			cli.SetOutboundPolicy(nil)
			n, err = srv.Read(buf)
			if err != nil || string(buf[:n]) != "def" {
				t.Fatalf("drain = (%q, %v), want (\"def\", nil)", string(buf[:n]), err)
			}
			if _, err := cli.Write([]byte("123456")); err != nil {
				t.Fatal(err)
			}
			n, err = srv.Read(buf)
			if err != nil || string(buf[:n]) != "123456" {
				t.Fatalf("post-clear Read = (%q, %v), want (\"123456\", nil)", string(buf[:n]), err)
			}
		})
	})

	t.Run("option_validation_panics", func(t *testing.T) {
		var nilTCP *net.TCPAddr
		var nilUDP *net.UDPAddr
		var nilIP *net.IPAddr
		var nilUnix *net.UnixAddr
		valid := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 8080}

		mustPanic(t, "nil PipeOption", func() { wiretest.NewPipePair(nil) })
		mustPanic(t, "nil PipeListenerOption", func() { wiretest.NewPipeListener(nil) })
		mustPanic(t, "nil PacketOption", func() { wiretest.NewPacketPair(nil) })
		mustPanic(t, "WithAddrs nil", func() { wiretest.WithAddrs(nil, valid) })
		mustPanic(t, "WithAddrs typed-nil TCP", func() { wiretest.WithAddrs(nilTCP, valid) })
		mustPanic(t, "WithAddr typed-nil UDP", func() { wiretest.WithAddr(nilUDP) })
		mustPanic(t, "WithAddr typed-nil IP", func() { wiretest.WithAddr(nilIP) })
		mustPanic(t, "WithAddr typed-nil Unix", func() { wiretest.WithAddr(nilUnix) })
		mustPanic(t, "WithAddr bad port", func() { wiretest.WithAddr(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 70000}) })
		mustPanic(t, "WithAddr bad IP len", func() { wiretest.WithAddr(&net.TCPAddr{IP: net.IP{1, 2, 3}, Port: 80}) })
		mustPanic(t, "WithUDPAddrs bad IP len", func() {
			wiretest.WithUDPAddrs(&net.UDPAddr{IP: net.IP{1, 2, 3}, Port: 80}, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 81})
		})
		mustPanic(t, "WithPacketQueueCap(0)", func() { wiretest.WithPacketQueueCap(0) })
		mustPanic(t, "WithPacketQueueCap(-1)", func() { wiretest.WithPacketQueueCap(-1) })
	})
}

func TestPipeListenerTypedMethodsAddrsAndWireConfig(t *testing.T) {
	t.Run("unique_client_ports_and_skip_server_port", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewPipeListener(
				wiretest.WithAddr(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 40001}),
			)
			defer ln.Close()

			seen := make(map[string]bool)
			for range 3 {
				srvCh := make(chan *wiretest.StreamConn, 1)
				go func() {
					c, err := ln.AcceptStream()
					if err == nil {
						srvCh <- c
					}
				}()
				cli, err := ln.DialStream()
				if err != nil {
					t.Fatalf("DialStream: %v", err)
				}
				srv := <-srvCh
				if cli.LocalAddr().String() == srv.LocalAddr().String() {
					t.Fatalf("self-connect 4-tuple: %v", cli.LocalAddr())
				}
				if seen[cli.LocalAddr().String()] {
					t.Fatalf("duplicate client RemoteAddr: %v", cli.LocalAddr())
				}
				seen[cli.LocalAddr().String()] = true
				_ = cli.Close()
				_ = srv.Close()
			}
		})
	})

	t.Run("unspecified_bind_and_network_validation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewPipeListener(wiretest.WithAddr(&net.TCPAddr{IP: net.IPv6unspecified, Port: 8443}))
			defer ln.Close()
			if ln.Addr().String() != "[::]:8443" {
				t.Fatalf("Addr = %q, want [::]:8443", ln.Addr().String())
			}

			if _, err := ln.Dial("udp", ln.Addr().String()); err == nil || !strings.Contains(err.Error(), "unknown network") {
				t.Fatalf("Dial(udp) = %v, want unknown network error", err)
			}

			srvCh := make(chan *wiretest.StreamConn, 1)
			go func() {
				c, err := ln.AcceptStream()
				if err == nil {
					srvCh <- c
				}
			}()
			c6, err := ln.Dial("tcp6", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial(tcp6): %v", err)
			}
			s6 := <-srvCh
			if s6.LocalAddr().String() != "[::1]:8443" || !strings.HasPrefix(c6.LocalAddr().String(), "[::1]:") {
				t.Fatalf("v6 addrs = srv:%v cli:%v", s6.LocalAddr(), c6.LocalAddr())
			}
			_ = c6.Close()
			_ = s6.Close()

			go func() {
				c, err := ln.AcceptStream()
				if err == nil {
					srvCh <- c
				}
			}()
			c4, err := ln.Dial("tcp4", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial(tcp4): %v", err)
			}
			s4 := <-srvCh
			if s4.LocalAddr().String() != "127.0.0.1:8443" || !strings.HasPrefix(c4.LocalAddr().String(), "127.0.0.1:") {
				t.Fatalf("v4 addrs = srv:%v cli:%v", s4.LocalAddr(), c4.LocalAddr())
			}
			_ = c4.Close()
			_ = s4.Close()
		})
	})

	t.Run("unix_addr_and_dir_wire_config", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			uaddr := &net.UnixAddr{Name: "/tmp/wiretest.sock", Net: "unix"}
			s2c := wiretest.WireConfig{MinDelay: 15 * time.Millisecond}
			c2s := wiretest.WireConfig{MinSegment: 2}
			ln := wiretest.NewPipeListener(
				wiretest.WithAddr(uaddr),
				wiretest.WithDirWireConfig(s2c, c2s),
			)
			defer ln.Close()

			gotS2C, gotC2S := ln.DirWireConfig()
			if gotS2C != s2c || gotC2S != c2s {
				t.Fatalf("DirWireConfig = (%+v, %+v), want (%+v, %+v)", gotS2C, gotC2S, s2c, c2s)
			}
			if _, err := ln.Dial("udp", uaddr.String()); err == nil {
				t.Fatal("expected unknown network error for udp on unix PipeListener")
			}

			srvCh := make(chan *wiretest.StreamConn, 1)
			go func() {
				c, err := ln.AcceptStream()
				if err == nil {
					srvCh <- c
				}
			}()
			cli, err := ln.Dial("unix", uaddr.String())
			if err != nil {
				t.Fatalf("Dial(unix): %v", err)
			}
			srv := <-srvCh
			defer cli.Close()
			defer srv.Close()

			if _, err := cli.Write([]byte("abcd")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 8)
			n, err := srv.Read(buf)
			if err != nil || string(buf[:n]) != "ab" {
				t.Fatalf("c2s segmented Read = (%q, %v), want (\"ab\", nil)", string(buf[:n]), err)
			}

			// Verify accept deadline uses unix network name.
			_ = ln.SetDeadline(time.Now().Add(-time.Millisecond))
			_, err = ln.Accept()
			var opErr *net.OpError
			if !errors.As(err, &opErr) || opErr.Net != "unix" || !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("unix Accept deadline err = %v, want *net.OpError(unix, deadline)", err)
			}
		})
	})

	t.Run("peer_fail_faults_client_gate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewPipeListener()
			defer ln.Close()
			srvCh := make(chan *wiretest.StreamConn, 1)
			go func() {
				c, err := ln.AcceptStream()
				if err == nil {
					srvCh <- c
				}
			}()
			cli, err := ln.DialStreamContext(t.Context())
			if err != nil {
				t.Fatalf("DialStreamContext: %v", err)
			}
			defer cli.Close()
			srv := <-srvCh
			defer srv.Close()

			srv.Peer().Fail(wiretest.DirOutbound, os.ErrDeadlineExceeded)
			if _, err := cli.Write([]byte("hi")); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("cli.Write with Peer().Fail = %v, want os.ErrDeadlineExceeded", err)
			}
			srv.Peer().Fail(wiretest.DirOutbound, nil)
			if _, err := cli.Write([]byte("hi")); err != nil {
				t.Fatalf("cli.Write after clearing Fail = %v", err)
			}
			buf := make([]byte, 4)
			if n, err := io.ReadFull(srv, buf[:2]); err != nil || n != 2 || string(buf[:2]) != "hi" {
				t.Fatalf("srv.Read = (%q, %v), want (\"hi\", nil)", string(buf[:n]), err)
			}
		})
	})
}

func TestNetAndHostDialStreamContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		h := vnet.NewHost("10.0.0.10")
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		defer ln.Close()

		var nilCtx context.Context
		mustPanic(t, "Net.DialStreamContext(nil)", func() {
			_, _ = vnet.DialStreamContext(nilCtx, "tcp", "10.0.1.1:8080")
		})
		mustPanic(t, "Host.DialStreamContext(nil)", func() {
			_, _ = h.DialStreamContext(nilCtx, "tcp", "10.0.1.1:8080")
		})

		if _, err := vnet.DialStreamContext(t.Context(), "udp", "10.0.1.1:8080"); err == nil {
			t.Fatal("Net.DialStreamContext(udp) succeeded, want error")
		}
		if _, err := h.DialStreamContext(t.Context(), "udp", "10.0.1.1:8080"); err == nil {
			t.Fatal("Host.DialStreamContext(udp) succeeded, want error")
		}

		c1, err := vnet.DialStreamContext(t.Context(), "tcp", "10.0.1.1:8080")
		if err != nil {
			t.Fatalf("Net.DialStreamContext: %v", err)
		}
		defer c1.Close()
		s1, err := ln.AcceptStream()
		if err != nil {
			t.Fatalf("AcceptStream 1: %v", err)
		}
		defer s1.Close()

		c2, err := h.DialStreamContext(t.Context(), "tcp", "10.0.1.1:8080")
		if err != nil {
			t.Fatalf("Host.DialStreamContext: %v", err)
		}
		defer c2.Close()
		s2, err := ln.AcceptStream()
		if err != nil {
			t.Fatalf("AcceptStream 2: %v", err)
		}
		defer s2.Close()
		if !strings.HasPrefix(c2.LocalAddr().String(), "10.0.0.10:") {
			t.Fatalf("Host.DialStreamContext LocalAddr = %v, want 10.0.0.10:*", c2.LocalAddr())
		}
	})
}

func TestNewPacketPairDefaultsAndQueueCapOption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPacketPair()
		defer srv.Close()
		defer cli.Close()

		if srv.LocalAddr().String() != "127.0.0.1:10000" || cli.LocalAddr().String() != "127.0.0.1:40001" {
			t.Fatalf("default UDP addrs = srv:%v cli:%v", srv.LocalAddr(), cli.LocalAddr())
		}
		for i := range wiretest.DefaultPacketQueueCap {
			if _, err := cli.Write([]byte{byte(i)}); err != nil {
				t.Fatalf("Write %d: %v", i, err)
			}
		}
		blocked := make(chan error, 1)
		go func() {
			_, err := cli.Write([]byte{0xff})
			blocked <- err
		}()
		synctest.Wait()
		select {
		case err := <-blocked:
			t.Fatalf("Write past DefaultPacketQueueCap did not block: %v", err)
		default:
		}
		var b [4]byte
		if _, err := srv.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		if err := <-blocked; err != nil {
			t.Fatalf("unblocked Write: %v", err)
		}

		s2, c2 := wiretest.NewPacketPair(wiretest.WithPacketQueueCap(2))
		defer s2.Close()
		defer c2.Close()
		for range 2 {
			if _, err := c2.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
		}
		b2 := make(chan error, 1)
		go func() {
			_, err := c2.Write([]byte("y"))
			b2 <- err
		}()
		synctest.Wait()
		select {
		case err := <-b2:
			t.Fatalf("Write past WithPacketQueueCap(2) did not block: %v", err)
		default:
		}
		_ = s2.Close()
		if err := <-b2; err != nil {
			t.Fatalf("Write after peer close = %v, want nil", err)
		}
	})
}

func TestEagerZeroIPHostRelocationAndRejoin(t *testing.T) {
	t.Run("idle_relocation_for_explicit_NewHost_and_implicit_Listen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			h0 := vnet.NewHost()
			if len(h0.Addrs()) != 0 || h0.Addr().String() != "127.0.0.1" {
				t.Fatalf("h0 addrs=%v addr=%v, want empty and 127.0.0.1", h0.Addrs(), h0.Addr())
			}

			// Claiming 198.18.0.1 explicitly must relocate idle h0 without panicking.
			hClaim := vnet.NewHost("198.18.0.1")
			if hClaim.Addr().String() != "198.18.0.1" {
				t.Fatalf("hClaim.Addr() = %v, want 198.18.0.1", hClaim.Addr())
			}

			// Implicit Net listener on 198.18.0.2 must relocate idle h0 rather than hijacking it.
			lnImplicit := vnet.MustListen("tcp", "198.18.0.2:8080")
			defer lnImplicit.Close()

			// h0 can still dial hClaim using its relocated auto IP (not 198.18.0.1 or 198.18.0.2).
			lnClaim := hClaim.MustListen("tcp", "198.18.0.1:9090")
			defer lnClaim.Close()
			cli, err := h0.DialStreamContext(t.Context(), "tcp", "198.18.0.1:9090")
			if err != nil {
				t.Fatalf("h0.DialStreamContext: %v", err)
			}
			defer cli.Close()
			srv, err := lnClaim.AcceptStream()
			if err != nil {
				t.Fatalf("AcceptStream: %v", err)
			}
			defer srv.Close()

			cliIP := cli.LocalAddr().(*net.TCPAddr).IP.String()
			if cliIP == "198.18.0.1" || cliIP == "198.18.0.2" || cliIP == "127.0.0.1" {
				t.Fatalf("h0 dialed with unexpected source IP %q", cliIP)
			}

			// Now that h0 has an active stream on cliIP, NewHost(cliIP) must panic.
			mustPanic(t, "NewHost on active zero-IP auto addr", func() {
				vnet.NewHost(cliIP)
			})
		})
	})

	t.Run("isolate_auto_ip_cleared_by_rejoin", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(2)
			defer vnet.Close()

			h0 := vnet.NewHost()
			hSrv := vnet.NewHost("10.20.0.1")
			ln := hSrv.MustListen("tcp", "10.20.0.1:7000")
			defer ln.Close()

			c1, err := h0.DialStreamContext(t.Context(), "tcp", "10.20.0.1:7000")
			if err != nil {
				t.Fatalf("initial dial: %v", err)
			}
			s1, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("initial accept: %v", err)
			}

			// Exercise port-specific Net.Isolate(c1.LocalAddr()) (non-zero ephemeral port)
			// and confirm Host.Rejoin clears it completely.
			vnet.Isolate(c1.LocalAddr())
			if _, err := c1.Write([]byte("blocked")); err != nil {
				t.Fatalf("Write while isolated: %v", err)
			}
			_ = s1.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			var buf [16]byte
			if _, err := s1.Read(buf[:]); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read while autoIP port isolated = %v, want deadline exceeded", err)
			}

			// Host.Rejoin must clear port-specific and IP-wide isolation rules on h0's auto IP.
			h0.Rejoin()
			_ = s1.SetReadDeadline(time.Time{})
			n, err := s1.Read(buf[:])
			if err != nil || !bytes.Equal(buf[:n], []byte("blocked")) {
				t.Fatalf("Read after Rejoin = (%q, %v), want (\"blocked\", nil)", string(buf[:n]), err)
			}
			_ = c1.Close()
			_ = s1.Close()

			// New dial also succeeds (not blocked by stale n.isolated entry).
			c2, err := h0.DialStreamContext(t.Context(), "tcp", "10.20.0.1:7000")
			if err != nil {
				t.Fatalf("Dial after Rejoin = %v", err)
			}
			s2, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("Accept after Rejoin = %v", err)
			}
			if !errors.Is(c2.Reset(), nil) {
				t.Fatal("Reset failed")
			}
			if _, err := s2.Read(buf[:]); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("Read after Reset = %v, want ECONNRESET", err)
			}
			_ = s2.Close()
		})
	})

	t.Run("relocation_preserves_explicit_Net_Isolate_rule", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(3)
			defer vnet.Close()

			h0 := vnet.NewHost()
			// Pre-isolate 198.18.0.1 explicitly before creating the host that owns it.
			vnet.Isolate(&net.IPAddr{IP: net.IPv4(198, 18, 0, 1).To4()})
			h1 := vnet.NewHost("198.18.0.1")
			hSrv := vnet.NewHost("10.30.0.1")
			ln := hSrv.MustListen("tcp", "10.30.0.1:7001")
			defer ln.Close()

			// h1 must remain isolated by the explicit Net.Isolate(198.18.0.1) rule.
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if c, err := h1.DialStreamContext(ctx, "tcp", "10.30.0.1:7001"); !errors.Is(err, context.DeadlineExceeded) {
				if c != nil {
					_ = c.Close()
				}
				t.Fatalf("isolated h1 DialStreamContext = %v, want DeadlineExceeded", err)
			}

			// h0 was never isolated and must still reach hSrv after relocating.
			c0, err := h0.DialStreamContext(t.Context(), "tcp", "10.30.0.1:7001")
			if err != nil {
				t.Fatalf("un-isolated h0 DialStreamContext after relocation = %v", err)
			}
			s0, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("AcceptStream: %v", err)
			}
			_ = c0.Close()
			_ = s0.Close()
		})
	})
}
