package wiretest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestBlackboxV2ResetConnectionsOnCloseWait(t *testing.T) {
	t.Run("client closed then ResetConnections targeting client terminates stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(101)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()

			if err := cli.Close(); err != nil {
				t.Fatalf("cli.Close: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("ActiveConnections in CLOSE_WAIT = %d, want 1", got)
			}
			if n := vnet.ResetConnections(cli.LocalAddr()); n != 1 {
				t.Fatalf("first ResetConnections(cli) = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after ResetConnections = %d, want 0", got)
			}
			if n := vnet.ResetConnections(cli.LocalAddr()); n != 0 {
				t.Fatalf("second ResetConnections(cli) = %d, want 0", n)
			}
			if n := vnet.ResetConnections(srv.LocalAddr()); n != 0 {
				t.Fatalf("ResetConnections(srv) after reset = %d, want 0", n)
			}
			if n := vnet.CloseConnections(srv.LocalAddr()); n != 0 {
				t.Fatalf("CloseConnections(srv) after reset = %d, want 0", n)
			}
			buf := make([]byte, 8)
			if _, err := srv.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("srv.Read err = %v, want ECONNRESET", err)
			}
			if _, err := srv.Write([]byte("x")); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("srv.Write err = %v, want ECONNRESET", err)
			}
		})
	})

	t.Run("client closed both halves without Close then ResetConnections terminates stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(102)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			sc := cli.(*wiretest.StreamConn)
			if err := sc.CloseRead(); err != nil {
				t.Fatalf("CloseRead: %v", err)
			}
			if err := sc.CloseWrite(); err != nil {
				t.Fatalf("CloseWrite: %v", err)
			}
			if n := vnet.ResetConnections(cli.LocalAddr()); n != 1 {
				t.Fatalf("first ResetConnections(cli) = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections = %d, want 0", got)
			}
			if n := vnet.ResetConnections(cli.LocalAddr()); n != 0 {
				t.Fatalf("second ResetConnections(cli) = %d, want 0", n)
			}
			if _, err := srv.Read(make([]byte, 8)); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("srv.Read err = %v, want ECONNRESET", err)
			}
			if _, err := cli.Read(make([]byte, 8)); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("cli.Read err = %v, want net.ErrClosed", err)
			}
		})
	})
}

func TestBlackboxV2CutConnectionsConcurrentNoOvercount(t *testing.T) {
	t.Run("concurrent ResetConnections never double-counts", func(t *testing.T) {
		for iter := range 32 {
			vnet := wiretest.NewNet(uint64(200 + iter))
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")

			const workers = 8
			start := make(chan struct{})
			var total atomic.Int64
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					total.Add(int64(vnet.ResetConnections(ipAddr("10.0.1.1"))))
				}()
			}
			close(start)
			wg.Wait()

			if got := total.Load(); got != 1 {
				_ = srv.Close()
				_ = cli.Close()
				_ = vnet.Close()
				t.Fatalf("iter %d: total ResetConnections count = %d, want 1", iter, got)
			}
			_ = srv.Close()
			_ = cli.Close()
			_ = vnet.Close()
		}
	})

	t.Run("concurrent CloseConnections on same endpoint never double-counts", func(t *testing.T) {
		for iter := range 32 {
			vnet := wiretest.NewNet(uint64(300 + iter))
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")

			const workers = 8
			start := make(chan struct{})
			var total atomic.Int64
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					total.Add(int64(vnet.CloseConnections(ipAddr("10.0.1.1"))))
				}()
			}
			close(start)
			wg.Wait()

			if got := total.Load(); got != 1 {
				_ = srv.Close()
				_ = cli.Close()
				_ = vnet.Close()
				t.Fatalf("iter %d: total CloseConnections count = %d, want 1", iter, got)
			}
			_ = srv.Close()
			_ = cli.Close()
			_ = vnet.Close()
		}
	})

	t.Run("concurrent CloseConnections both sides and ResetConnections total 1", func(t *testing.T) {
		for iter := range 32 {
			vnet := wiretest.NewNet(uint64(400 + iter))
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")

			start := make(chan struct{})
			var total atomic.Int64
			var wg sync.WaitGroup
			for i := range 6 {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					<-start
					if id%2 == 0 {
						total.Add(int64(vnet.CloseConnections(ipAddr("10.0.1.1"), ipAddr("10.0.0.1"))))
					} else {
						total.Add(int64(vnet.ResetConnections(ipAddr("10.0.1.1"), ipAddr("10.0.0.1"))))
					}
				}(i)
			}
			close(start)
			wg.Wait()

			if got := total.Load(); got != 1 {
				_ = srv.Close()
				_ = cli.Close()
				_ = vnet.Close()
				t.Fatalf("iter %d: total concurrent cut count = %d, want 1", iter, got)
			}
			_ = srv.Close()
			_ = cli.Close()
			_ = vnet.Close()
		}
	})
}

func TestBlackboxV2UDPExplicitHostReplyAndZeroIPHosts(t *testing.T) {
	t.Run("explicit Host UDP server replies reach Net.Dial IPv4 and IPv6 clients", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(501)
			defer vnet.Close()

			srvHost := vnet.NewHost("10.0.0.1", "fd00::1")
			srv4 := srvHost.MustListenPacket("udp", "10.0.0.1:9000")
			srv6 := srvHost.MustListenPacket("udp6", "[fd00::1]:9001")
			srvWild := srvHost.MustListenPacket("udp", ":9002")
			defer srv4.Close()
			defer srv6.Close()
			defer srvWild.Close()

			// IPv4 Net.Dial -> explicit host concrete listener
			cli4, err := vnet.Dial("udp", "10.0.0.1:9000")
			if err != nil {
				t.Fatalf("Dial udp4: %v", err)
			}
			defer cli4.Close()
			if _, err := cli4.Write([]byte("ping4")); err != nil {
				t.Fatalf("cli4.Write: %v", err)
			}
			buf := make([]byte, 32)
			n, from, err := srv4.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "ping4" {
				t.Fatalf("srv4.ReadFrom = (%q, %v), want ping4", buf[:n], err)
			}
			if _, err := srv4.WriteTo([]byte("pong4"), from); err != nil {
				t.Fatalf("srv4.WriteTo: %v", err)
			}
			n, err = cli4.Read(buf)
			if err != nil || string(buf[:n]) != "pong4" {
				t.Fatalf("cli4.Read = (%q, %v), want pong4", buf[:n], err)
			}

			// IPv6 Net.Dial -> explicit host IPv6 listener
			cli6, err := vnet.Dial("udp", "[fd00::1]:9001")
			if err != nil {
				t.Fatalf("Dial udp6: %v", err)
			}
			defer cli6.Close()
			if _, err := cli6.Write([]byte("ping6")); err != nil {
				t.Fatalf("cli6.Write: %v", err)
			}
			n, from6, err := srv6.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "ping6" {
				t.Fatalf("srv6.ReadFrom = (%q, %v), want ping6", buf[:n], err)
			}
			if _, err := srv6.WriteTo([]byte("pong6"), from6); err != nil {
				t.Fatalf("srv6.WriteTo: %v", err)
			}
			n, err = cli6.Read(buf)
			if err != nil || string(buf[:n]) != "pong6" {
				t.Fatalf("cli6.Read = (%q, %v), want pong6", buf[:n], err)
			}

			// IPv4 Net.Dial -> explicit host wildcard listener
			cliW, err := vnet.Dial("udp", "10.0.0.1:9002")
			if err != nil {
				t.Fatalf("Dial wildcard: %v", err)
			}
			defer cliW.Close()
			if _, err := cliW.Write([]byte("pingW")); err != nil {
				t.Fatalf("cliW.Write: %v", err)
			}
			n, fromW, err := srvWild.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "pingW" {
				t.Fatalf("srvWild.ReadFrom = (%q, %v), want pingW", buf[:n], err)
			}
			if _, err := srvWild.WriteTo([]byte("pongW"), fromW); err != nil {
				t.Fatalf("srvWild.WriteTo: %v", err)
			}
			n, err = cliW.Read(buf)
			if err != nil || string(buf[:n]) != "pongW" {
				t.Fatalf("cliW.Read = (%q, %v), want pongW", buf[:n], err)
			}

			// Loopback isolation: unsolicited traffic from explicit host must NOT reach defaultHostID loopback.
			defLoop := vnet.MustListenPacket("udp", "127.0.0.1:7777")
			defer defLoop.Close()
			if _, err := srv4.WriteTo([]byte("unsolicited"), defLoop.LocalAddr()); err != nil {
				t.Fatalf("srv4 unsolicited WriteTo: %v", err)
			}
			if _, _, ok := defLoop.TryReadFrom(buf); ok {
				t.Fatal("explicit host unsolicited send to 127.0.0.1 leaked into default host loopback")
			}
		})
	})

	t.Run("distinct zero-IP hosts get unique addresses without 4-tuple collision and receive UDP replies", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(502)
			defer vnet.Close()

			srvHost := vnet.NewHost("10.0.0.1")
			udpSrv := srvHost.MustListenPacket("udp", "10.0.0.1:9000")
			tcpLn := srvHost.MustListen("tcp", "10.0.0.1:8080")
			defer udpSrv.Close()
			defer tcpLn.Close()

			hA := vnet.NewHost()
			hB := vnet.NewHost()

			// UDP: both zero-IP hosts dial the same explicit server.
			uA, err := hA.Dial("udp", "10.0.0.1:9000")
			if err != nil {
				t.Fatalf("hA.Dial udp: %v", err)
			}
			defer uA.Close()
			uB, err := hB.Dial("udp", "10.0.0.1:9000")
			if err != nil {
				t.Fatalf("hB.Dial udp: %v", err)
			}
			defer uB.Close()
			if uA.LocalAddr().String() == uB.LocalAddr().String() {
				t.Fatalf("distinct zero-IP hosts collided on UDP LocalAddr: %v", uA.LocalAddr())
			}

			if _, err := uA.Write([]byte("fromA")); err != nil {
				t.Fatalf("uA.Write: %v", err)
			}
			if _, err := uB.Write([]byte("fromB")); err != nil {
				t.Fatalf("uB.Write: %v", err)
			}

			buf := make([]byte, 32)
			n1, from1, err := udpSrv.ReadFrom(buf)
			if err != nil {
				t.Fatalf("udpSrv.ReadFrom 1: %v", err)
			}
			msg1 := string(buf[:n1])
			n2, from2, err := udpSrv.ReadFrom(buf)
			if err != nil {
				t.Fatalf("udpSrv.ReadFrom 2: %v", err)
			}
			msg2 := string(buf[:n2])
			if from1.String() == from2.String() {
				t.Fatalf("distinct zero-IP hosts collided on server from addr: %v", from1)
			}

			if _, err := udpSrv.WriteTo([]byte("reply:"+msg1), from1); err != nil {
				t.Fatalf("reply 1: %v", err)
			}
			if _, err := udpSrv.WriteTo([]byte("reply:"+msg2), from2); err != nil {
				t.Fatalf("reply 2: %v", err)
			}

			n, err := uA.Read(buf)
			if err != nil || string(buf[:n]) != "reply:fromA" {
				t.Fatalf("uA.Read = (%q, %v), want reply:fromA", buf[:n], err)
			}
			n, err = uB.Read(buf)
			if err != nil || string(buf[:n]) != "reply:fromB" {
				t.Fatalf("uB.Read = (%q, %v), want reply:fromB", buf[:n], err)
			}

			// TCP: both zero-IP hosts produce distinct server RemoteAddrs.
			accepted := make(chan net.Conn, 2)
			go func() {
				for range 2 {
					c, err := tcpLn.Accept()
					if err == nil {
						accepted <- c
					}
				}
			}()
			tA, err := hA.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("hA.Dial tcp: %v", err)
			}
			defer tA.Close()
			tB, err := hB.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("hB.Dial tcp: %v", err)
			}
			defer tB.Close()
			s1 := <-accepted
			s2 := <-accepted
			defer s1.Close()
			defer s2.Close()
			if s1.RemoteAddr().String() == s2.RemoteAddr().String() {
				t.Fatalf("distinct zero-IP hosts collided on TCP RemoteAddr: %v", s1.RemoteAddr())
			}

			// Zero-IP host isolation and Heal by client IP selector still work.
			hA.Isolate()
			if _, err := uA.Write([]byte("blocked")); err != nil {
				t.Fatalf("uA.Write while isolated: %v", err)
			}
			if _, _, ok := udpSrv.TryReadFrom(buf); ok {
				t.Fatal("isolated zero-IP host delivered UDP packet")
			}
			vnet.Heal(&net.IPAddr{IP: uA.LocalAddr().(*net.UDPAddr).IP})
			if _, err := uA.Write([]byte("healed")); err != nil {
				t.Fatalf("uA.Write after Heal: %v", err)
			}
			if n, _, ok := udpSrv.TryReadFrom(buf); !ok || string(buf[:n]) != "healed" {
				t.Fatalf("udpSrv after Heal = (%q, %v), want healed", buf[:n], ok)
			}
		})
	})
}

func TestBlackboxV2DualStackWildcardSelectors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(601)
		defer vnet.Close()

		srvHost := vnet.NewHost("10.0.0.1", "fd00::1")
		cliHost := vnet.NewHost("10.0.0.2", "fd00::2")

		ln := srvHost.MustListen("tcp", ":8080")
		defer ln.Close()
		if ln.Addr().String() != "[::]:8080" {
			t.Fatalf("dual-stack listener Addr = %v, want [::]:8080", ln.Addr())
		}

		// RefuseDials / AllowDials with dual-stack ln.Addr() affects IPv4 dials.
		vnet.RefuseDials(ln.Addr())
		if _, err := cliHost.Dial("tcp", "10.0.0.1:8080"); !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("IPv4 dial under RefuseDials([::]:8080) = %v, want ECONNREFUSED", err)
		}
		vnet.AllowDials(ln.Addr())

		// SetLinkStreamConfig with dual-stack ln.Addr() applies to IPv4 stream.
		vnet.SetLinkStreamConfig(cliHost.Addr(), ln.Addr(), wiretest.StreamConfig{
			MinDelay: 25 * time.Millisecond,
		})

		srvCh := make(chan net.Conn, 1)
		go func() {
			c, err := ln.Accept()
			if err == nil {
				srvCh <- c
			}
		}()
		cli, err := cliHost.Dial("tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("cliHost.Dial IPv4: %v", err)
		}
		defer cli.Close()
		srv := <-srvCh
		defer srv.Close()

		start := time.Now()
		if _, err := cli.Write([]byte("hi")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		buf := make([]byte, 8)
		if _, err := io.ReadFull(srv, buf[:2]); err != nil {
			t.Fatalf("srv.ReadFull: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 25*time.Millisecond {
			t.Fatalf("IPv4 delay with SetLinkStreamConfig(cli, [::]:8080) = %v, want 25ms", elapsed)
		}

		// ActiveConnections with dual-stack ln.Addr() matches IPv4 stream.
		if got := vnet.ActiveConnections(ln.Addr()); got != 1 {
			t.Fatalf("ActiveConnections([::]:8080) = %d, want 1", got)
		}

		// Isolate / Rejoin with dual-stack ln.Addr() blocks/restores IPv4 stream.
		vnet.Isolate(ln.Addr())
		if _, err := cli.Write([]byte("x")); err != nil {
			t.Fatalf("cli.Write isolated: %v", err)
		}
		_ = srv.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
		if _, err := srv.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("srv.Read while Isolate([::]:8080) = %v, want ErrDeadlineExceeded", err)
		}
		vnet.Rejoin(ln.Addr())
		_ = srv.SetReadDeadline(time.Time{})
		if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "x" {
			t.Fatalf("srv.Read after Rejoin = (%q, %v), want x", buf[:n], err)
		}

		// ResetConnections with dual-stack ln.Addr() matches IPv4 stream even after ln.Close().
		_ = ln.Close()
		if got := vnet.ActiveConnections(ln.Addr()); got != 1 {
			t.Fatalf("ActiveConnections([::]:8080) after ln.Close = %d, want 1", got)
		}
		if n := vnet.ResetConnections(ln.Addr()); n != 1 {
			t.Fatalf("ResetConnections([::]:8080) = %d, want 1", n)
		}
		if got := vnet.ActiveConnections(ln.Addr()); got != 0 {
			t.Fatalf("ActiveConnections after ResetConnections = %d, want 0", got)
		}

		// UDP dual-stack wildcard endpoint with Isolate, Hold/Release, SetLinkPacketConfig.
		ep := srvHost.MustListenPacket("udp", ":9000")
		defer ep.Close()
		if ep.LocalAddr().String() != "[::]:9000" {
			t.Fatalf("dual-stack UDP LocalAddr = %v, want [::]:9000", ep.LocalAddr())
		}
		cliUDP := cliHost.MustListenPacket("udp", "10.0.0.2:0")
		defer cliUDP.Close()

		vnet.SetLinkPacketConfig(cliHost.Addr(), ep.LocalAddr(), wiretest.PacketConfig{
			MinDelay: 20 * time.Millisecond,
		})
		sendStart := time.Now()
		if _, err := cliUDP.WriteTo([]byte("udp"), &net.UDPAddr{IP: net.ParseIP("10.0.0.1"), Port: 9000}); err != nil {
			t.Fatalf("cliUDP.WriteTo: %v", err)
		}
		n, _, err := ep.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "udp" {
			t.Fatalf("ep.ReadFrom = (%q, %v), want udp", buf[:n], err)
		}
		if elapsed := time.Since(sendStart); elapsed != 20*time.Millisecond {
			t.Fatalf("UDP delay with SetLinkPacketConfig(cli, [::]:9000) = %v, want 20ms", elapsed)
		}
		vnet.ClearLinkPacketConfig(cliHost.Addr(), ep.LocalAddr())

		vnet.Hold(cliHost.Addr(), ep.LocalAddr())
		if _, err := cliUDP.WriteTo([]byte("held"), &net.UDPAddr{IP: net.ParseIP("10.0.0.1"), Port: 9000}); err != nil {
			t.Fatalf("cliUDP.WriteTo held: %v", err)
		}
		if _, _, ok := ep.TryReadFrom(buf); ok {
			t.Fatal("UDP packet was not held by Hold(cli, [::]:9000)")
		}
		if got := vnet.Release(cliHost.Addr(), ep.LocalAddr()); got != 1 {
			t.Fatalf("Release(cli, [::]:9000) = %d, want 1", got)
		}
		if n, _, ok := ep.TryReadFrom(buf); !ok || string(buf[:n]) != "held" {
			t.Fatalf("ep.TryReadFrom after Release = (%q, %v), want held", buf[:n], ok)
		}

		vnet.Isolate(ep.LocalAddr())
		if _, err := cliUDP.WriteTo([]byte("iso"), &net.UDPAddr{IP: net.ParseIP("10.0.0.1"), Port: 9000}); err != nil {
			t.Fatalf("cliUDP.WriteTo isolated: %v", err)
		}
		if _, _, ok := ep.TryReadFrom(buf); ok {
			t.Fatal("UDP packet was not blocked by Isolate([::]:9000)")
		}
		vnet.Rejoin(ep.LocalAddr())
	})
}

func TestBlackboxV2LiveBlackholeTimeoutConfig(t *testing.T) {
	t.Run("SetLinkStreamConfig arms BlackholeTimeout on already-blocked stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(701)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("blocked-write")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}

			// Live update arms BlackholeTimeout on the already-blocked stream.
			vnet.SetLinkStreamConfig(cli.LocalAddr(), srv.LocalAddr(), wiretest.StreamConfig{
				BlackholeTimeout: 40 * time.Millisecond,
			})
			time.Sleep(45 * time.Millisecond)
			synctest.Wait()

			if _, err := cli.Read(make([]byte, 8)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("cli.Read after live BlackholeTimeout = %v, want ETIMEDOUT", err)
			}
		})
	})

	t.Run("SetStreamConfig triggers immediately when already past new BlackholeTimeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(702)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("old-write")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 40 * time.Millisecond})
			if _, err := cli.Read(make([]byte, 8)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("cli.Read after retroactive BlackholeTimeout = %v, want ETIMEDOUT", err)
			}
		})
	})

	t.Run("ClearLinkStreamConfig cancels pending BlackholeTimeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(703)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetLinkStreamConfig(cli.LocalAddr(), srv.LocalAddr(), wiretest.StreamConfig{
				BlackholeTimeout: 50 * time.Millisecond,
			})
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("probe")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()

			vnet.ClearLinkStreamConfig(cli.LocalAddr(), srv.LocalAddr())
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("ActiveConnections after clearing BlackholeTimeout = %d, want 1", got)
			}
			vnet.HealAll()
			buf := make([]byte, 16)
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "probe" {
				t.Fatalf("srv.Read after heal = (%q, %v), want probe", buf[:n], err)
			}
		})
	})
}

func TestBlackboxV2FaultConnWriteStallMidDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		fc := wiretest.WrapConn(cli, wiretest.StreamFault{
			Direction:  wiretest.DirOutbound,
			Delay:      50 * time.Millisecond,
			MaxSegment: 4,
			Seed:       42,
		})

		start := time.Now()
		writeDone := make(chan error, 1)
		go func() {
			_, err := fc.Write([]byte("abcd"))
			writeDone <- err
		}()
		synctest.Wait()

		// Stall mid-delay, then replace fault with a much larger delay and unstall.
		time.Sleep(25 * time.Millisecond)
		fc.Stall(wiretest.DirOutbound, true)
		time.Sleep(75 * time.Millisecond)
		fc.SetFault(wiretest.StreamFault{
			Direction:  wiretest.DirOutbound,
			Delay:      500 * time.Millisecond,
			MaxSegment: 1,
			Seed:       99,
		})
		fc.Stall(wiretest.DirOutbound, false)

		if err := <-writeDone; err != nil {
			t.Fatalf("fc.Write: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
			t.Fatalf("Write elapsed = %v, want 100ms (no second delay after stall)", elapsed)
		}
		buf := make([]byte, 8)
		n, err := srv.Read(buf)
		if err != nil || string(buf[:n]) != "abcd" {
			t.Fatalf("srv.Read = (%q, %v), want abcd", buf[:n], err)
		}
	})
}

func TestBlackboxV2FaultConnReadDelayDoesNotPolluteCallerSlice(t *testing.T) {
	t.Run("deadline during delay leaves caller slice untouched", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Direction: wiretest.DirInbound,
				Delay:     100 * time.Millisecond,
			})
			if _, err := srv.Write([]byte("secret-data")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}

			sentinel := bytes.Repeat([]byte{0xAA}, 16)
			buf := bytes.Clone(sentinel)
			if err := fc.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			n, err := fc.Read(buf)
			if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("fc.Read = (%d, %v), want (0, ErrDeadlineExceeded)", n, err)
			}
			if !bytes.Equal(buf, sentinel) {
				t.Fatalf("caller slice polluted during delayed Read timeout: got %x, want %x", buf, sentinel)
			}

			// Later Read after deadline cleared receives staged bytes.
			_ = fc.SetReadDeadline(time.Time{})
			n, err = fc.Read(buf)
			if err != nil || string(buf[:n]) != "secret-data" {
				t.Fatalf("second fc.Read = (%q, %v), want secret-data", buf[:n], err)
			}
		})
	})

	t.Run("DropNext armed during delay leaves caller slice untouched", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Direction: wiretest.DirInbound,
				Delay:     100 * time.Millisecond,
			})
			if _, err := srv.Write([]byte("drop-secret")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}

			sentinel := bytes.Repeat([]byte{0xBB}, 16)
			buf := bytes.Clone(sentinel)
			done := make(chan error, 1)
			go func() {
				_, err := fc.Read(buf)
				done <- err
			}()
			synctest.Wait()

			time.Sleep(25 * time.Millisecond)
			fc.DropNext(wiretest.DirInbound, wiretest.DropClose)
			if err := <-done; !errors.Is(err, io.EOF) {
				t.Fatalf("fc.Read err = %v, want io.EOF", err)
			}
			if !bytes.Equal(buf, sentinel) {
				t.Fatalf("caller slice polluted during delayed DropNext: got %x, want %x", buf, sentinel)
			}
		})
	})
}

type zeroNilWriteConn struct {
	net.Conn
}

func (zeroNilWriteConn) Write([]byte) (int, error) { return 0, nil }

func TestBlackboxV2FaultConnWriteZeroNilReturnsShortWrite(t *testing.T) {
	srv, cli := wiretest.NewPipePair()
	defer srv.Close()
	defer cli.Close()

	fc := wiretest.WrapConn(zeroNilWriteConn{Conn: cli}, wiretest.StreamFault{})
	n, err := fc.Write([]byte("hello"))
	if n != 0 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("fc.Write on (0, nil) underlying = (%d, %v), want (0, io.ErrShortWrite)", n, err)
	}
	if n, err := fc.Write(nil); n != 0 || err != nil {
		t.Fatalf("fc.Write(nil) = (%d, %v), want (0, nil)", n, err)
	}
}

type shortWritePacketConn struct {
	net.PacketConn
	writeCap int
}

func (s shortWritePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if len(p) > s.writeCap {
		p = p[:s.writeCap]
	}
	return s.PacketConn.WriteTo(p, addr)
}

func TestBlackboxV2FaultPacketConnShortWriteWithTruncateAt(t *testing.T) {
	a, b := wiretest.NewPacketPair(16, 16)
	defer a.Close()
	defer b.Close()

	fpc := wiretest.WrapPacketConn(shortWritePacketConn{PacketConn: a, writeCap: 2}, wiretest.PacketFault{
		Direction:  wiretest.DirOutbound,
		TruncateAt: 4,
	})
	n, err := fpc.WriteTo([]byte("0123456789"), b.LocalAddr())
	if err != nil || n != 2 {
		t.Fatalf("short underlying WriteTo with TruncateAt = (%d, %v), want (2, nil)", n, err)
	}

	// Full write of truncated payload still reports len(p).
	fpcFull := wiretest.WrapPacketConn(shortWritePacketConn{PacketConn: a, writeCap: 4}, wiretest.PacketFault{
		Direction:  wiretest.DirOutbound,
		TruncateAt: 4,
	})
	n, err = fpcFull.WriteTo([]byte("0123456789"), b.LocalAddr())
	if err != nil || n != 10 {
		t.Fatalf("full truncated WriteTo with TruncateAt = (%d, %v), want (10, nil)", n, err)
	}
}

func TestBlackboxV2FaultConnNetConnUnwrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(801)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		want, ok := vnet.ConnInfo(srv)
		if !ok {
			t.Fatal("ConnInfo(srv) = false, want true")
		}
		wrapped := wiretest.WrapConn(srv, wiretest.StreamFault{})
		if wrapped.NetConn() != srv {
			t.Fatalf("wrapped.NetConn() = %v, want %v", wrapped.NetConn(), srv)
		}
		got, ok := vnet.ConnInfo(wrapped)
		if !ok || got.Seq != want.Seq {
			t.Fatalf("ConnInfo(WrapConn(srv)) = (%+v, %v), want Seq=%d", got, ok, want.Seq)
		}
		nested := wiretest.WrapConn(wiretest.WrapConn(cli, wiretest.StreamFault{}), wiretest.StreamFault{})
		gotNested, ok := vnet.ConnInfo(nested)
		if !ok || gotNested.Seq != want.Seq {
			t.Fatalf("ConnInfo(nested WrapConn(cli)) = (%+v, %v), want Seq=%d", gotNested, ok, want.Seq)
		}
	})
}

func TestBlackboxV2ExplicitHostUDPReplyWithEphemeralSocket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(901)
		defer vnet.Close()

		hSrv := vnet.NewHost("10.0.0.1")
		srv := hSrv.MustListenPacket("udp", "10.0.0.1:5353")
		defer srv.Close()

		// Explicit host also binds an ephemeral :0 UDP socket (gets port 49152).
		up := hSrv.MustListenPacket("udp", ":0")
		defer up.Close()

		// Default-host client also gets ephemeral port 49152 (127.0.0.1:49152).
		cli := vnet.MustListenPacket("udp", ":0")
		defer cli.Close()

		if _, err := cli.WriteTo([]byte("query"), srv.LocalAddr()); err != nil {
			t.Fatalf("cli.WriteTo: %v", err)
		}
		buf := make([]byte, 64)
		n, raddr, err := srv.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "query" {
			t.Fatalf("srv.ReadFrom = (%q, %v), want query", buf[:n], err)
		}
		if _, err := srv.WriteTo([]byte("answer"), raddr); err != nil {
			t.Fatalf("srv.WriteTo: %v", err)
		}

		// Reply must reach default-host cli, not hSrv's own ephemeral socket up.
		if _, _, ok := up.TryReadFrom(buf); ok {
			t.Fatal("explicit-host ephemeral socket hijacked reply meant for default-host client")
		}
		n, _, ok := cli.TryReadFrom(buf)
		if !ok || string(buf[:n]) != "answer" {
			t.Fatalf("cli.TryReadFrom = (%q, %v), want answer", buf[:n], ok)
		}

		// After closing up, a same-host loopback client on hSrv with the same port reclaims loopbackPeers.
		_ = up.Close()
		localCli := hSrv.MustListenPacket("udp", raddr.String())
		defer localCli.Close()
		if _, err := localCli.WriteTo([]byte("local-q"), srv.LocalAddr()); err != nil {
			t.Fatalf("localCli.WriteTo: %v", err)
		}
		n, raddr2, err := srv.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "local-q" {
			t.Fatalf("srv.ReadFrom local = (%q, %v), want local-q", buf[:n], err)
		}
		if _, err := srv.WriteTo([]byte("local-a"), raddr2); err != nil {
			t.Fatalf("srv.WriteTo local: %v", err)
		}
		n, _, ok = localCli.TryReadFrom(buf)
		if !ok || string(buf[:n]) != "local-a" {
			t.Fatalf("localCli.TryReadFrom = (%q, %v), want local-a", buf[:n], ok)
		}
		if _, _, ok := cli.TryReadFrom(buf); ok {
			t.Fatal("default-host cli unexpectedly received reply meant for same-host loopback client")
		}
	})
}

func TestBlackboxV2BlockedIPv4DialStaysBlockedAfterDualStackListenerClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(902)
		defer vnet.Close()

		srvHost := vnet.NewHost("10.0.0.1", "fd00::1")
		cliHost := vnet.NewHost("10.0.0.2")
		ln := srvHost.MustListen("tcp", ":8080")

		vnet.Isolate(ln.Addr())

		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			c, err := cliHost.DialContext(ctx, "tcp", "10.0.0.1:8080")
			if c != nil {
				_ = c.Close()
			}
			errCh <- err
		}()
		synctest.Wait()

		// Close dual-stack listener while IPv4 dial is blocked by Isolate([::]:8080).
		_ = ln.Close()
		// Trigger syncPendingDialsLocked via an unrelated rule update.
		vnet.Hold(&net.TCPAddr{IP: net.ParseIP("10.0.9.1"), Port: 1}, &net.TCPAddr{IP: net.ParseIP("10.0.9.2"), Port: 2})
		vnet.Release(&net.TCPAddr{IP: net.ParseIP("10.0.9.1"), Port: 1}, &net.TCPAddr{IP: net.ParseIP("10.0.9.2"), Port: 2})
		synctest.Wait()

		select {
		case err := <-errCh:
			t.Fatalf("blocked IPv4 dial escaped Isolate([::]:8080) after ln.Close: %v", err)
		default:
		}

		// Healing [::]:8080 unblocks the detached dial, which now fails with ECONNREFUSED.
		vnet.Rejoin(ln.Addr())
		err := <-errCh
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("dial error after Rejoin = %v, want ECONNREFUSED", err)
		}
	})
}

func TestBlackboxV2DualStackRuleRemovalSymmetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(903)
		defer vnet.Close()

		srvHost := vnet.NewHost("10.0.0.1", "fd00::1")
		cliHost := vnet.NewHost("10.0.0.2")

		// 1. UDP Hold on IPv4 addr released via dual-stack endpoint LocalAddr ([::]:9000).
		ep := srvHost.MustListenPacket("udp", ":9000")
		defer ep.Close()
		cliUDP := cliHost.MustListenPacket("udp", "10.0.0.2:0")
		defer cliUDP.Close()

		ipv4Dst := &net.UDPAddr{IP: net.ParseIP("10.0.0.1"), Port: 9000}
		vnet.Hold(cliUDP.LocalAddr(), ipv4Dst)
		if _, err := cliUDP.WriteTo([]byte("held"), ipv4Dst); err != nil {
			t.Fatalf("cliUDP.WriteTo: %v", err)
		}
		if got := vnet.HeldPackets(); got != 1 {
			t.Fatalf("HeldPackets = %d, want 1", got)
		}
		if n := vnet.Release(cliUDP.LocalAddr(), ep.LocalAddr()); n != 1 {
			t.Fatalf("Release(cli, [::]:9000) = %d, want 1", n)
		}
		buf := make([]byte, 32)
		if n, _, ok := ep.TryReadFrom(buf); !ok || string(buf[:n]) != "held" {
			t.Fatalf("ep.TryReadFrom after dual-stack Release = (%q, %v), want held", buf[:n], ok)
		}

		// 2. TCP Isolate/SetPartition/RefuseDials on IPv4 addr cleared via Heal/AllowDials([::]:8080).
		ln := srvHost.MustListen("tcp", ":8080")
		defer ln.Close()
		ipv4TCP := &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 8080}

		vnet.RefuseDials(ipv4TCP)
		vnet.AllowDials(ln.Addr())
		vnet.Isolate(ipv4TCP)
		vnet.SetPartition(cliHost.Addr(), ipv4TCP, true)
		vnet.Heal(ln.Addr())

		srvCh := make(chan net.Conn, 1)
		go func() {
			c, err := ln.Accept()
			if err == nil {
				srvCh <- c
			}
		}()
		cli, err := cliHost.Dial("tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("IPv4 dial after AllowDials/Heal([::]:8080) failed: %v", err)
		}
		srv := <-srvCh
		_ = cli.Close()
		_ = srv.Close()
	})
}

func TestBlackboxV2CloseWaitResetConnectionsEmitsTraceConnReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(904)
		defer vnet.Close()

		tb := wiretest.NewTraceBuffer(64)
		vnet.AddObserver(tb)

		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()

		// Enter CLOSE_WAIT by closing only cli.
		if err := cli.Close(); err != nil {
			t.Fatalf("cli.Close: %v", err)
		}

		if got := vnet.ResetConnections(cli.LocalAddr()); got != 1 {
			t.Fatalf("ResetConnections(cli) in CLOSE_WAIT = %d, want 1", got)
		}

		var resets int
		for _, ev := range tb.Events() {
			if ev.Kind == wiretest.TraceConnReset {
				resets++
			}
		}
		if resets != 1 {
			t.Fatalf("TraceConnReset count for CLOSE_WAIT ResetConnections = %d, want 1", resets)
		}
	})
}
