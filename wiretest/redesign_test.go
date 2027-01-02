package wiretest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestDefaultPipeBufferSizeIsUnlimited(t *testing.T) {
	if wiretest.UnlimitedBuffer.IsLimited() {
		t.Fatalf("UnlimitedBuffer.IsLimited() = true, want false")
	}
	if wiretest.UnlimitedBuffer != (wiretest.BufferSize{}) {
		t.Fatalf("UnlimitedBuffer = %v, want zero value", wiretest.UnlimitedBuffer)
	}
}

func TestHostMultiIPIsolatedLoopbackWildcardBroadcastMulticast(t *testing.T) {
	t.Run("multi-IP CIDR prefixes and addrs", func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		h := vnet.NewHost("10.0.0.1/24", "fd00::1/64", "10.0.0.1/24")
		addrs := h.Addrs()
		if len(addrs) != 2 || addrs[0].String() != "10.0.0.1" || addrs[1].String() != "fd00::1" {
			t.Fatalf("h.Addrs() = %v, want [10.0.0.1 fd00::1]", addrs)
		}
		prefixes := h.Prefixes()
		if len(prefixes) != 2 || prefixes[0] != netip.MustParsePrefix("10.0.0.1/24") || prefixes[1] != netip.MustParsePrefix("fd00::1/64") {
			t.Fatalf("h.Prefixes() = %v", prefixes)
		}
		if h.Addr().String() != "10.0.0.1" {
			t.Fatalf("h.Addr() = %v, want 10.0.0.1", h.Addr())
		}
		expectWiretestPanic(t, func() { vnet.NewHost("10.0.0.1") })
	})

	t.Run("isolated loopback IPv4 IPv6 and wildcard port", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(2)
			defer vnet.Close()

			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")

			// Both hosts can bind identical loopback and wildcard ports without EADDRINUSE.
			ln1v4 := h1.MustListen("tcp", "127.0.0.1:9000")
			ln2v4 := h2.MustListen("tcp", "127.0.0.1:9000")
			ln1v6 := h1.MustListen("tcp6", "[::1]:9000")
			ln2v6 := h2.MustListen("tcp6", "[::1]:9000")
			ln1w := h1.MustListen("tcp", ":9100")
			ln2w := h2.MustListen("tcp", ":9100")
			defer ln1v4.Close()
			defer ln2v4.Close()
			defer ln1v6.Close()
			defer ln2v6.Close()
			defer ln1w.Close()
			defer ln2w.Close()

			serveTag := func(ln *wiretest.StreamListener, tag string) {
				go func() {
					for {
						c, err := ln.Accept()
						if err != nil {
							return
						}
						_, _ = io.WriteString(c, tag)
						_ = c.Close()
					}
				}()
			}
			serveTag(ln1v4, "h1-v4")
			serveTag(ln2v4, "h2-v4")
			serveTag(ln1v6, "h1-v6")
			serveTag(ln2v6, "h2-v6")
			serveTag(ln1w, "h1-wild")
			serveTag(ln2w, "h2-wild")

			for _, tc := range []struct {
				h    *wiretest.Host
				net  string
				addr string
				want string
			}{
				{h1, "tcp", "127.0.0.1:9000", "h1-v4"},
				{h2, "tcp", "127.0.0.1:9000", "h2-v4"},
				{h1, "tcp6", "[::1]:9000", "h1-v6"},
				{h2, "tcp6", "[::1]:9000", "h2-v6"},
				{h1, "tcp", "127.0.0.1:9100", "h1-wild"},
				{h2, "tcp", "127.0.0.1:9100", "h2-wild"},
				{h1, "tcp", "10.0.0.1:9100", "h1-wild"},
				{h2, "tcp", "10.0.0.2:9100", "h2-wild"},
			} {
				c, err := tc.h.Dial(tc.net, tc.addr)
				if err != nil {
					t.Fatalf("dial %s %s: %v", tc.net, tc.addr, err)
				}
				got, err := io.ReadAll(c)
				_ = c.Close()
				if err != nil || string(got) != tc.want {
					t.Fatalf("dial %s %s got (%q, %v), want %q", tc.net, tc.addr, got, err, tc.want)
				}
			}
		})
	})

	t.Run("subnet broadcast global broadcast and multicast", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(3)
			defer vnet.Close()

			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")
			h3 := vnet.NewHost("10.0.1.3/24")

			ep1 := h1.MustListenPacket("udp", "10.0.0.1:5000")
			ep2 := h2.MustListenPacket("udp", "10.0.0.2:5000")
			ep3 := h3.MustListenPacket("udp", "10.0.1.3:5000")
			defer ep1.Close()
			defer ep2.Close()
			defer ep3.Close()

			// Subnet broadcast 10.0.0.255 reaches h2 (same /24), not sender h1 and not h3 (10.0.1.0/24).
			if _, err := ep1.WriteTo([]byte("sub"), udpAddr(t, "10.0.0.255:5000")); err != nil {
				t.Fatalf("subnet broadcast WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep1); len(got) != 0 {
				t.Fatalf("sender ep1 got subnet broadcast: %v", got)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"sub"}) {
				t.Fatalf("ep2 got %v, want [sub]", got)
			}
			if got := recvAllNow(t, ep3); len(got) != 0 {
				t.Fatalf("other-subnet ep3 got subnet broadcast: %v", got)
			}

			// Global broadcast 255.255.255.255 reaches h2 and h3, not sender h1.
			if _, err := ep1.WriteTo([]byte("glob"), udpAddr(t, "255.255.255.255:5000")); err != nil {
				t.Fatalf("global broadcast WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep1); len(got) != 0 {
				t.Fatalf("sender ep1 got global broadcast: %v", got)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"glob"}) {
				t.Fatalf("ep2 got %v, want [glob]", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"glob"}) {
				t.Fatalf("ep3 got %v, want [glob]", got)
			}

			// Multicast JoinGroup / LeaveGroup.
			grp := netip.MustParseAddr("239.0.0.1")
			if err := h1.JoinGroup(netip.MustParseAddr("10.0.0.99")); err == nil {
				t.Fatal("JoinGroup accepted non-multicast address")
			}
			if err := h2.JoinGroup(grp); err != nil {
				t.Fatalf("h2.JoinGroup: %v", err)
			}
			if err := h3.JoinGroup(grp); err != nil {
				t.Fatalf("h3.JoinGroup: %v", err)
			}
			if _, err := ep1.WriteTo([]byte("m1"), udpAddr(t, "239.0.0.1:5000")); err != nil {
				t.Fatalf("multicast WriteTo 1: %v", err)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"m1"}) {
				t.Fatalf("ep2 multicast got %v, want [m1]", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"m1"}) {
				t.Fatalf("ep3 multicast got %v, want [m1]", got)
			}

			if err := h2.LeaveGroup(grp); err != nil {
				t.Fatalf("h2.LeaveGroup: %v", err)
			}
			if _, err := ep1.WriteTo([]byte("m2"), udpAddr(t, "239.0.0.1:5000")); err != nil {
				t.Fatalf("multicast WriteTo 2: %v", err)
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("ep2 after LeaveGroup got %v, want empty", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"m2"}) {
				t.Fatalf("ep3 multicast 2 got %v, want [m2]", got)
			}
		})
	})
}

func udpAddr(t *testing.T, s string) *net.UDPAddr {
	t.Helper()
	a, err := net.ResolveUDPAddr("udp", s)
	if err != nil {
		t.Fatalf("ResolveUDPAddr(%q): %v", s, err)
	}
	return a
}

func TestHostPauseResumeAndCrash(t *testing.T) {
	t.Run("Pause freezes NIC bidirectionally with non-blocking UDP WriteTo", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(4)
			defer vnet.Close()

			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")

			ep1 := h1.MustListenPacket("udp", "10.0.0.1:6000")
			ep2 := h2.MustListenPacket("udp", "10.0.0.2:6000")
			defer ep1.Close()
			defer ep2.Close()

			ln := h2.MustListen("tcp", "10.0.0.2:6001")
			defer ln.Close()
			cli, err := h1.Dial("tcp", "10.0.0.2:6001")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			h1.Pause()

			// UDP WriteTo remains non-blocking in both directions and drops while paused.
			start := time.Now()
			if _, err := ep1.WriteTo([]byte("out"), ep2.LocalAddr()); err != nil {
				t.Fatalf("paused ep1.WriteTo: %v", err)
			}
			if _, err := ep2.WriteTo([]byte("in"), ep1.LocalAddr()); err != nil {
				t.Fatalf("paused ep2.WriteTo: %v", err)
			}
			if time.Since(start) != 0 {
				t.Fatalf("paused UDP WriteTo blocked for %v", time.Since(start))
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("ep2 received packet from paused h1: %v", got)
			}
			if got := recvAllNow(t, ep1); len(got) != 0 {
				t.Fatalf("paused h1 received packet: %v", got)
			}

			// TCP delivery is blocked while paused and resumes after Resume.
			if _, werr := cli.Write([]byte("after-resume")); werr != nil {
				t.Fatalf("paused TCP Write: %v", werr)
			}
			readDone := make(chan string, 1)
			go func() {
				buf := make([]byte, len("after-resume"))
				if _, rerr := io.ReadFull(srv, buf); rerr != nil {
					t.Errorf("srv ReadFull: %v", rerr)
					return
				}
				readDone <- string(buf)
			}()
			synctest.Wait()
			select {
			case got := <-readDone:
				t.Fatalf("srv Read returned early while h1 paused: %q", got)
			default:
			}

			h1.Resume()
			if got := <-readDone; got != "after-resume" {
				t.Fatalf("srv ReadFull = %q, want after-resume", got)
			}

			if _, err := ep1.WriteTo([]byte("ok"), ep2.LocalAddr()); err != nil {
				t.Fatalf("resumed ep1.WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"ok"}) {
				t.Fatalf("resumed ep2 got %v, want [ok]", got)
			}
		})
	})

	t.Run("Crash resets conns discards queued packets unbinds listeners and allows immediate re-listen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(5)
			defer vnet.Close()
			vnet.SetPacketConfig(wiretest.PacketConfig{
				MinDelay: time.Second,
				MaxDelay: time.Second,
			})

			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")

			ep1 := h1.MustListenPacket("udp", "10.0.0.1:7000")
			ep2 := h2.MustListenPacket("udp", "10.0.0.2:7000")
			defer ep1.Close()

			if _, err := ep1.WriteTo([]byte("queued-in-flight"), ep2.LocalAddr()); err != nil {
				t.Fatalf("ep1.WriteTo: %v", err)
			}
			if got := vnet.InFlightPackets(); got != 1 {
				t.Fatalf("InFlightPackets = %d, want 1", got)
			}

			ln := h2.MustListen("tcp", "10.0.0.2:7001")
			cli, err := h1.Dial("tcp", "10.0.0.2:7001")
			if err != nil {
				t.Fatalf("Dial active: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept active: %v", err)
			}
			defer srv.Close()

			// Queue an unaccepted backlog connection too.
			backlogCli, err := h1.Dial("tcp", "10.0.0.2:7001")
			if err != nil {
				t.Fatalf("Dial backlog: %v", err)
			}
			defer backlogCli.Close()

			h2.Crash()

			// Queued in-flight packet to crashed host must be discarded.
			if got := vnet.InFlightPackets(); got != 0 {
				t.Fatalf("InFlightPackets after Crash = %d, want 0", got)
			}

			// Active and backlog connections must be reset.
			buf := make([]byte, 8)
			if _, err := cli.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cli Read after Crash = %v, want ECONNRESET", err)
			}
			if _, err := backlogCli.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("backlogCli Read after Crash = %v, want ECONNRESET", err)
			}

			// Immediate re-Listen succeeds with zero EADDRINUSE and zero lingering RefuseDials.
			ln2, err := h2.Listen("tcp", "10.0.0.2:7001")
			if err != nil {
				t.Fatalf("re-Listen after Crash: %v", err)
			}
			defer ln2.Close()
			ep2New, err := h2.ListenPacket("udp", "10.0.0.2:7000")
			if err != nil {
				t.Fatalf("re-ListenPacket after Crash: %v", err)
			}
			defer ep2New.Close()

			cli2, err := h1.Dial("tcp", "10.0.0.2:7001")
			if err != nil {
				t.Fatalf("Dial after re-Listen failed (lingering RefuseDials?): %v", err)
			}
			defer cli2.Close()
			srv2, err := ln2.Accept()
			if err != nil {
				t.Fatalf("Accept after re-Listen: %v", err)
			}
			defer srv2.Close()

			time.Sleep(2 * time.Second)
			synctest.Wait()
			if got := recvAllNow(t, ep2New); len(got) != 0 {
				t.Fatalf("restarted UDP endpoint received stale pre-crash packet: %v", got)
			}
		})
	})
}

func TestBoundedTCPAcceptBacklogAndHandshakeOrder(t *testing.T) {
	t.Run("Backlog 2 rejects 3rd unaccepted dial and allows sequential Dial then Accept", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(6)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			ln.SetConfig(wiretest.StreamConfig{Backlog: 2})

			// Sequential Dial without Accept goroutine must not deadlock.
			c1, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial 1: %v", err)
			}
			defer c1.Close()
			c2, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial 2: %v", err)
			}
			defer c2.Close()

			// 3rd unaccepted dial is rejected with ECONNREFUSED.
			if c3, err := vnet.Dial("tcp", "10.0.1.1:8080"); err == nil {
				_ = c3.Close()
				t.Fatal("Dial 3 succeeded despite full Backlog: 2")
			} else if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("Dial 3 err = %v, want ECONNREFUSED", err)
			}

			s1, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept 1: %v", err)
			}
			defer s1.Close()

			// Freeing one backlog slot lets the 3rd dial succeed.
			c3, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial 3 after Accept 1: %v", err)
			}
			defer c3.Close()
			s2, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept 2: %v", err)
			}
			defer s2.Close()
			s3, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept 3: %v", err)
			}
			defer s3.Close()
		})
	})

	t.Run("OnHandshake runs before client first Write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()

			var hookRan atomic.Bool
			ln.AddConnHook(wiretest.ConnHook{
				OnHandshake: func(info wiretest.ConnInfo) {
					hookRan.Store(true)
					info.Conn.CutAfterBytes(wiretest.DirInbound, 3, true)
				},
			})

			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			if !hookRan.Load() {
				t.Fatal("OnHandshake did not run before Dial returned")
			}
			if _, err := cli.Write([]byte("abcdef")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()
			buf := make([]byte, 8)
			n, err := srv.Read(buf)
			if n != 3 || err != nil || string(buf[:n]) != "abc" {
				t.Fatalf("srv.Read = (%q, %v), want (abc, nil)", buf[:n], err)
			}
			if _, err := srv.Read(buf); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("srv.Read 2 err = %v, want ErrDisconnected", err)
			}
		})
	})

	t.Run("ln.Close returns ECONNREFUSED for SYN_PENDING and ECONNRESET for backlog", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(8)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})

			// Established backlog connection (advance past HandshakeDelay).
			backlogCli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("backlog Dial: %v", err)
			}
			defer backlogCli.Close()

			// SYN_PENDING dial still waiting on HandshakeDelay.
			pendingErrCh := make(chan error, 1)
			go func() {
				c, derr := vnet.DialContext(context.Background(), "tcp", "10.0.1.1:8080")
				if c != nil {
					_ = c.Close()
				}
				pendingErrCh <- derr
			}()
			synctest.Wait()

			if err := ln.Close(); err != nil {
				t.Fatalf("ln.Close: %v", err)
			}
			if err := <-pendingErrCh; !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("SYN_PENDING dial err = %v, want ECONNREFUSED", err)
			}
			buf := make([]byte, 8)
			if _, err := backlogCli.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("backlog conn Read err = %v, want ECONNRESET", err)
			}
		})
	})
}

type twoPhasePolicy struct {
	preFn  func(wiretest.PacketInfo) (wiretest.PacketAction, error)
	postFn func(wiretest.PacketInfo) (wiretest.PacketAction, bool)
}

func (p twoPhasePolicy) PreFanout(info wiretest.PacketInfo) (wiretest.PacketAction, error) {
	if p.preFn != nil {
		return p.preFn(info)
	}
	return wiretest.PacketAction{}, nil
}

func (p twoPhasePolicy) PostFanout(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
	if p.postFn != nil {
		return p.postFn(info)
	}
	return wiretest.PacketAction{}, false
}

func TestS61TwoPhasePacketPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(9)
		defer vnet.Close()

		h1 := vnet.NewHost("10.0.0.1/24")
		h2 := vnet.NewHost("10.0.0.2/24")
		h3 := vnet.NewHost("10.0.0.3/24")
		ep1 := h1.MustListenPacket("udp", "10.0.0.1:9000")
		ep2 := h2.MustListenPacket("udp", "10.0.0.2:9000")
		ep3 := h3.MustListenPacket("udp", "10.0.0.3:9000")
		defer ep1.Close()
		defer ep2.Close()
		defer ep3.Close()

		var preCalls, post1Calls, post2Calls int
		rm1 := vnet.AddPacketPolicy(twoPhasePolicy{
			preFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, error) {
				preCalls++
				if info.Seq != 0 {
					t.Errorf("PreFanout Seq = %d, want 0", info.Seq)
				}
				if len(info.Data) > 10 {
					return wiretest.PacketAction{}, syscall.EMSGSIZE
				}
				return wiretest.PacketAction{}, nil
			},
			postFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
				post1Calls++
				if info.To == netip.MustParseAddrPort("10.0.0.2:9000") {
					return wiretest.PacketAction{}.Replace([]byte("short-circuit")), true
				}
				return wiretest.PacketAction{}, false
			},
		})
		rm2 := vnet.AddPacketPolicy(twoPhasePolicy{
			postFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
				post2Calls++
				return wiretest.PacketAction{}.Replace([]byte("pol2")), false
			},
		})
		defer rm1()
		defer rm2()

		// Oversized broadcast fails synchronously in PreFanout before fan-out.
		if _, err := ep1.WriteTo(bytes.Repeat([]byte("x"), 11), udpAddr(t, "10.0.0.255:9000")); !errors.Is(err, syscall.EMSGSIZE) {
			t.Fatalf("PreFanout WriteTo err = %v, want EMSGSIZE", err)
		}
		if preCalls != 1 || post1Calls != 0 || post2Calls != 0 {
			t.Fatalf("calls after PreFanout err = pre:%d post1:%d post2:%d, want 1/0/0", preCalls, post1Calls, post2Calls)
		}

		// Broadcast fans out to ep2 (stop=true short-circuits pol2) and ep3 (pol2 runs).
		if _, err := ep1.WriteTo([]byte("ok"), udpAddr(t, "10.0.0.255:9000")); err != nil {
			t.Fatalf("broadcast WriteTo: %v", err)
		}
		if post1Calls != 2 || post2Calls != 1 {
			t.Fatalf("calls after fanout = post1:%d post2:%d, want 2/1", post1Calls, post2Calls)
		}
		if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"short-circuit"}) {
			t.Fatalf("ep2 got %v, want [short-circuit]", got)
		}
		if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"pol2"}) {
			t.Fatalf("ep3 got %v, want [pol2]", got)
		}
	})
}

type chunkPolicy struct {
	mu    sync.Mutex
	calls int
	vnet  *wiretest.Net
}

func (p *chunkPolicy) PlanChunk(now time.Time, chunk []byte) wiretest.ChunkPlan {
	// Proves PlanChunk runs outside Net.mu and core locks.
	_ = p.vnet.StreamStats()
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	size := min(len(chunk), 4)
	return wiretest.ChunkPlan{Size: size, DeliverAt: now}
}

type captureObserver struct {
	mu       sync.Mutex
	events   []wiretest.TraceEvent
	payloads [][]byte
}

func (o *captureObserver) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.payloads = append(o.payloads, bytes.Clone(payload))
	o.mu.Unlock()
}

func TestS62S63S64AndTraceBufferConnInfo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(10)
		defer vnet.Close()

		obs := &captureObserver{}
		tb := wiretest.NewTraceBuffer(3)
		vnet.AddObserver(obs)
		vnet.AddObserver(tb)

		var hookOrder []string
		vnet.AddConnHook(wiretest.ConnHook{
			OnHandshake: func(wiretest.ConnInfo) { hookOrder = append(hookOrder, "net-hs") },
			OnAccept:    func(wiretest.ConnInfo) { hookOrder = append(hookOrder, "net-acc") },
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		defer ln.Close()
		ln.AddConnHook(wiretest.ConnHook{
			OnHandshake: func(wiretest.ConnInfo) { hookOrder = append(hookOrder, "ln-hs") },
			OnAccept:    func(wiretest.ConnInfo) { hookOrder = append(hookOrder, "ln-acc") },
		})

		var pols []*chunkPolicy
		var polMu sync.Mutex
		vnet.SetStreamPolicyFactory(func(meta wiretest.StreamLinkMeta) wiretest.StreamOutboundPolicy {
			if !meta.IsClientToServer {
				return nil
			}
			p := &chunkPolicy{vnet: vnet}
			polMu.Lock()
			pols = append(pols, p)
			polMu.Unlock()
			return p
		})

		cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer cli.Close()
		srv, err := ln.Accept()
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
		defer srv.Close()

		if want := []string{"net-hs", "ln-hs", "net-acc", "ln-acc"}; !slices.Equal(hookOrder, want) {
			t.Fatalf("hookOrder = %v, want %v", hookOrder, want)
		}

		info, ok := vnet.ConnInfo(srv)
		if !ok || info.Seq != 1 || info.ClientSeq != 1 || info.Conn != srv.(*wiretest.StreamConn) {
			t.Fatalf("ConnInfo(srv) = (%+v, %v)", info, ok)
		}
		cliInfo, ok := vnet.ConnInfo(cli)
		if !ok || cliInfo.Seq != 1 || cliInfo.ClientSeq != 1 {
			t.Fatalf("ConnInfo(cli) = (%+v, %v)", cliInfo, ok)
		}

		if _, err := cli.Write([]byte("0123456789")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		got := make([]byte, 10)
		if _, err := io.ReadFull(srv, got); err != nil || string(got) != "0123456789" {
			t.Fatalf("srv.ReadFull = (%q, %v)", got, err)
		}
		if len(pols) != 1 || pols[0].calls != 3 {
			t.Fatalf("custom StreamPolicyFactory calls = %d, want 3", pols[0].calls)
		}

		// Generate extra UDP trace events to force TraceBuffer ring wrap.
		ep1 := vnet.MustListenPacket("udp", "10.0.0.1:4000")
		ep2 := vnet.MustListenPacket("udp", "10.0.0.2:4000")
		defer ep1.Close()
		defer ep2.Close()
		for i := range 3 {
			if _, err := ep1.WriteTo([]byte{byte('a' + i)}, ep2.LocalAddr()); err != nil {
				t.Fatalf("ep1.WriteTo %d: %v", i, err)
			}
		}
		_ = recvAllNow(t, ep2)

		if len(obs.events) < 5 {
			t.Fatalf("expected >= 5 trace events, got %d", len(obs.events))
		}
		for i := 1; i < len(obs.events); i++ {
			if obs.events[i].Seq <= obs.events[i-1].Seq {
				t.Fatalf("TraceEvent Seq not strictly monotonic: %d -> %d", obs.events[i-1].Seq, obs.events[i].Seq)
			}
			if obs.events[i].At.Before(obs.events[i-1].At) {
				t.Fatalf("TraceEvent At went backwards: seq %d (%v) -> seq %d (%v)", obs.events[i-1].Seq, obs.events[i-1].At, obs.events[i].Seq, obs.events[i].At)
			}
			// TraceEvent must be comparable.
			_ = obs.events[i] == obs.events[i-1]
		}
		for _, ev := range obs.events {
			switch ev.Kind {
			case wiretest.TraceConnDialed,
				wiretest.TraceConnEstablished,
				wiretest.TraceConnAccepted,
				wiretest.TraceConnDisconnected,
				wiretest.TraceConnClosed,
				wiretest.TraceConnReset,
				wiretest.TraceConnTimedOut:
				if ev.ConnSeq != info.Seq {
					t.Fatalf("conn event %+v has ConnSeq=%d, want %d", ev, ev.ConnSeq, info.Seq)
				}
			default:
				if ev.ConnSeq != 0 {
					t.Fatalf("non-conn event %+v has ConnSeq=%d, want 0", ev, ev.ConnSeq)
				}
			}
		}
		buffered := tb.Events()
		if len(buffered) != 3 {
			t.Fatalf("len(TraceBuffer.Events()) = %d, want 3 (wrapped)", len(buffered))
		}
		lastAll := obs.events[len(obs.events)-3:]
		if !slices.Equal(buffered, lastAll) {
			t.Fatalf("TraceBuffer events = %+v, want last 3 %+v", buffered, lastAll)
		}
		tb.Reset()
		if len(tb.Events()) != 0 {
			t.Fatalf("TraceBuffer not empty after Reset")
		}
	})
}

func TestLayer1BUnlimitedBufferBurstLossIndependentPCGBlackholeAndHealReset(t *testing.T) {
	t.Run("ReadBuffer UnlimitedBuffer escape hatch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(11)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{ReadBuffer: wiretest.UnlimitedBuffer})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()

			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			big := bytes.Repeat([]byte("Z"), 512<<10)
			if n, err := cli.Write(big); n != len(big) || err != nil {
				t.Fatalf("unlimited Write = (%d, %v), want (%d, nil)", n, err, len(big))
			}
			got := make([]byte, len(big))
			if _, err := io.ReadFull(srv, got); err != nil || !bytes.Equal(got, big) {
				t.Fatalf("unlimited ReadFull mismatch or err = %v", err)
			}
		})
	})

	t.Run("GilbertElliottConfig deterministic burst loss", func(t *testing.T) {
		run := func(seed uint64) []bool {
			var received []bool
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(seed)
				defer vnet.Close()
				vnet.SetPacketConfig(wiretest.PacketConfig{
					BurstLoss: wiretest.GilbertElliottConfig{
						GoodToBad:    0.5,
						BadToGood:    0.25,
						GoodDropRate: 0.0,
						BadDropRate:  1.0,
					},
				})
				a := vnet.MustListenPacket("udp", "10.0.0.1:5000")
				b := vnet.MustListenPacket("udp", "10.0.0.2:5000")
				defer a.Close()
				defer b.Close()
				for i := range 30 {
					_, _ = a.WriteTo([]byte{byte(i)}, b.LocalAddr())
					var buf [4]byte
					_, _, ok := b.TryReadFrom(buf[:])
					received = append(received, ok)
				}
			})
			return received
		}
		r1 := run(2026)
		r2 := run(2026)
		if !slices.Equal(r1, r2) {
			t.Fatalf("burst loss not deterministic: %v != %v", r1, r2)
		}
		var dropped int
		for _, ok := range r1 {
			if !ok {
				dropped++
			}
		}
		if dropped == 0 || dropped == len(r1) {
			t.Fatalf("expected mix of dropped and delivered packets under Gilbert-Elliott, dropped=%d/%d", dropped, len(r1))
		}
	})

	t.Run("independent PCG streams do not perturb each other", func(t *testing.T) {
		runDelays := func(dropRate float64) []time.Duration {
			var delays []time.Duration
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(999)
				defer vnet.Close()
				obs := &captureObserver{}
				vnet.AddObserver(obs)
				vnet.SetPacketConfig(wiretest.PacketConfig{
					MinDelay: 1 * time.Millisecond,
					MaxDelay: 100 * time.Millisecond,
					DropRate: dropRate,
				})
				a := vnet.MustListenPacket("udp", "10.0.0.1:5001")
				b := vnet.MustListenPacket("udp", "10.0.0.2:5001")
				defer a.Close()
				defer b.Close()
				for i := range 10 {
					_, _ = a.WriteTo([]byte{byte(i)}, b.LocalAddr())
				}
				time.Sleep(200 * time.Millisecond)
				synctest.Wait()
				for _, ev := range obs.events {
					if ev.Kind == wiretest.TracePacketDelivered {
						delays = append(delays, ev.SampledDelay)
					}
				}
			})
			return delays
		}
		base := runDelays(0)
		if len(base) != 10 {
			t.Fatalf("base delivered = %d, want 10", len(base))
		}
		withLoss := runDelays(0.4)
		if len(withLoss) >= 10 {
			t.Fatalf("expected some drops with DropRate=0.4, got %d delivered", len(withLoss))
		}
		// Every surviving delay must appear in base's exact sequence (drawn from isolated delay PCG stream).
		idx := 0
		for _, d := range withLoss {
			for idx < len(base) && base[idx] != d {
				idx++
			}
			if idx >= len(base) {
				t.Fatalf("delay %v not found in order inside base %v (PCG stream perturbed by DropRate)", d, base)
			}
			idx++
		}
	})

	t.Run("blackhole ETIMEDOUT under full and one-way return-path partition", func(t *testing.T) {
		for _, oneWayReturnOnly := range []bool{false, true} {
			name := "full-partition"
			if oneWayReturnOnly {
				name = "one-way-return-path"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(12)
					defer vnet.Close()
					vnet.SetStreamConfig(wiretest.StreamConfig{
						BlackholeTimeout: 50 * time.Millisecond,
					})
					ln := vnet.MustListen("tcp", "10.0.1.1:8080")
					defer ln.Close()
					cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
					if err != nil {
						t.Fatalf("Dial: %v", err)
					}
					defer cli.Close()
					srv, err := ln.Accept()
					if err != nil {
						t.Fatalf("Accept: %v", err)
					}
					defer srv.Close()

					if oneWayReturnOnly {
						vnet.SetPartition(srv.LocalAddr(), cli.LocalAddr(), true)
					} else {
						vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
						vnet.SetPartition(srv.LocalAddr(), cli.LocalAddr(), true)
					}
					start := time.Now()
					if _, err := cli.Write([]byte("probe")); err != nil {
						t.Fatalf("cli.Write: %v", err)
					}
					buf := make([]byte, 8)
					if _, err := cli.Read(buf); !errors.Is(err, syscall.ETIMEDOUT) {
						t.Fatalf("cli.Read err = %v, want syscall.ETIMEDOUT", err)
					}
					if elapsed := time.Since(start); elapsed != 50*time.Millisecond {
						t.Fatalf("blackhole elapsed = %v, want 50ms", elapsed)
					}
				})
			})
		}
	})

	t.Run("HealReset resets dirty connection on partition heal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(13)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{HealReset: true})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("dirty")); err != nil {
				t.Fatalf("cli.Write while partitioned: %v", err)
			}
			vnet.HealAll()

			buf := make([]byte, 8)
			if _, err := cli.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cli.Read after HealReset = %v, want ECONNRESET", err)
			}
			if _, err := srv.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("srv.Read after HealReset = %v, want ECONNRESET", err)
			}
		})
	})
}

func TestRemediationRegressions(t *testing.T) {
	t.Run("InFlightPackets ignores queued blackhole and keepalive timers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(101)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 100 * time.Millisecond})

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			if err := cli.(*wiretest.StreamConn).SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     50 * time.Millisecond,
				Interval: 50 * time.Millisecond,
				Count:    2,
			}); err != nil {
				t.Fatalf("SetKeepAliveConfig: %v", err)
			}
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("probe")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			if got := vnet.InFlightPackets(); got != 0 {
				t.Fatalf("InFlightPackets with TCP timers queued = %d, want 0", got)
			}
		})
	})

	t.Run("SetStreamConfig and SetLinkStreamConfig preserve more-specific link overrides", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(102)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			vnet.SetLinkStreamConfig(cli.LocalAddr(), srv.LocalAddr(), wiretest.StreamConfig{
				MinDelay: 25 * time.Millisecond,
				MaxDelay: 25 * time.Millisecond,
			})
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: 5 * time.Millisecond,
				MaxDelay: 5 * time.Millisecond,
			})
			vnet.SetLinkStreamConfig(&net.IPAddr{IP: net.ParseIP("127.0.0.1")}, &net.IPAddr{IP: net.ParseIP("10.0.1.1")}, wiretest.StreamConfig{
				MinDelay: 10 * time.Millisecond,
				MaxDelay: 10 * time.Millisecond,
			})

			start := time.Now()
			if _, err := cli.Write([]byte("hi")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			buf := make([]byte, 2)
			if _, err := io.ReadFull(srv, buf); err != nil {
				t.Fatalf("srv.ReadFull: %v", err)
			}
			if elapsed := time.Since(start); elapsed != 25*time.Millisecond {
				t.Fatalf("specific link override delay = %v, want 25ms", elapsed)
			}
		})
	})

	t.Run("BlackholeTimeout wraps ETIMEDOUT persistently and fires under continuous writes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(103)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 50 * time.Millisecond})

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			start := time.Now()
			for i := range 3 {
				if _, err := cli.Write([]byte("x")); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
			}
			if elapsed := time.Since(start); elapsed != 60*time.Millisecond {
				t.Fatalf("elapsed = %v, want 60ms", elapsed)
			}

			var opErr *net.OpError
			if _, err := cli.Read(make([]byte, 4)); !errors.As(err, &opErr) || !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("subsequent Read err = %v, want *net.OpError wrapping ETIMEDOUT", err)
			}
			opErr = nil
			if _, err := cli.Write([]byte("y")); !errors.As(err, &opErr) || !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("subsequent Write err = %v, want *net.OpError wrapping ETIMEDOUT", err)
			}
		})
	})

	t.Run("SetKeepAlive false disarms queued keepalive timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(104)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			sc := cli.(*wiretest.StreamConn)
			if err := sc.SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     30 * time.Millisecond,
				Interval: 10 * time.Millisecond,
				Count:    2,
			}); err != nil {
				t.Fatalf("enable keepalive: %v", err)
			}
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if err := sc.SetKeepAlive(false); err != nil {
				t.Fatalf("disable keepalive: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			vnet.HealAll()
			if _, err := cli.Write([]byte("alive")); err != nil {
				t.Fatalf("cli.Write after disarmed keepalive = %v, want nil", err)
			}
			buf := make([]byte, 5)
			if _, err := io.ReadFull(srv, buf); err != nil || string(buf) != "alive" {
				t.Fatalf("srv.ReadFull = (%q, %v), want (alive, nil)", buf, err)
			}
		})
	})

	t.Run("StreamPolicyFactory runs outside Net.mu", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(105)
			defer vnet.Close()
			var called atomic.Bool
			vnet.SetStreamPolicyFactory(func(meta wiretest.StreamLinkMeta) wiretest.StreamOutboundPolicy {
				_ = vnet.StreamStats()
				called.Store(true)
				return nil
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()
			if !called.Load() {
				t.Fatal("StreamPolicyFactory was not called")
			}
		})
	})

	t.Run("wildcard UDP isolation concrete from overlapping bind and broadcast multicast filters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(106)
			defer vnet.Close()
			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")

			ep1 := h1.MustListenPacket("udp4", ":5555")
			ep2 := h2.MustListenPacket("udp4", "10.0.0.2:5555")
			defer ep1.Close()
			defer ep2.Close()

			if _, err := h1.ListenPacket("udp4", "10.0.0.1:5555"); !errors.Is(err, syscall.EADDRINUSE) {
				t.Fatalf("overlapping UDP bind err = %v, want EADDRINUSE", err)
			}
			ep1v6, err := h1.ListenPacket("udp6", "[::]:5555")
			if err != nil {
				t.Fatalf("distinct IPv6 wildcard UDP bind failed: %v", err)
			}
			defer ep1v6.Close()

			if _, err := ep1.WriteTo([]byte("hello"), ep2.LocalAddr()); err != nil {
				t.Fatalf("ep1.WriteTo: %v", err)
			}
			buf := make([]byte, 16)
			n, from, err := ep2.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "hello" {
				t.Fatalf("ep2.ReadFrom = (%q, %v)", buf[:n], err)
			}
			if from.String() != "10.0.0.1:5555" {
				t.Fatalf("wildcard reply from = %v, want 10.0.0.1:5555", from)
			}

			h1.Isolate()
			if _, err := ep1.WriteTo([]byte("blocked"), ep2.LocalAddr()); err != nil {
				t.Fatalf("isolated ep1.WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("ep2 received packet from isolated wildcard host: %v", got)
			}
			h1.Rejoin()

			loopEp := h2.MustListenPacket("udp4", "127.0.0.1:5555")
			defer loopEp.Close()
			if _, err := ep1.WriteTo([]byte("bcast"), udpAddr(t, "255.255.255.255:5555")); err != nil {
				t.Fatalf("broadcast WriteTo: %v", err)
			}
			if got := recvAllNow(t, loopEp); len(got) != 0 {
				t.Fatalf("loopback endpoint received global broadcast: %v", got)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"bcast"}) {
				t.Fatalf("ep2 broadcast got %v, want [bcast]", got)
			}

			grp4 := netip.MustParseAddr("239.1.1.1")
			if err := h2.JoinGroup(grp4); err != nil {
				t.Fatalf("h2.JoinGroup: %v", err)
			}
			ep2v6 := h2.MustListenPacket("udp6", "[::]:5555")
			defer ep2v6.Close()
			if _, err := ep1.WriteTo([]byte("mcast4"), udpAddr(t, "239.1.1.1:5555")); err != nil {
				t.Fatalf("multicast WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep2v6); len(got) != 0 {
				t.Fatalf("IPv6 endpoint received IPv4 multicast: %v", got)
			}
			if got := recvAllNow(t, loopEp); len(got) != 0 {
				t.Fatalf("loopback endpoint received multicast: %v", got)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"mcast4"}) {
				t.Fatalf("ep2 multicast got %v, want [mcast4]", got)
			}
		})
	})

	t.Run("OnHandshake panic frees backlog slot and does not inflate Dialed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(107)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			ln.SetConfig(wiretest.StreamConfig{Backlog: 1})

			var shouldPanic atomic.Bool
			shouldPanic.Store(true)
			ln.AddConnHook(wiretest.ConnHook{
				OnHandshake: func(wiretest.ConnInfo) {
					if shouldPanic.Load() {
						panic("handshake boom")
					}
				},
			})

			func() {
				defer func() {
					if r := recover(); r != "handshake boom" {
						t.Fatalf("recover() = %v, want handshake boom", r)
					}
				}()
				_, _ = vnet.Dial("tcp", "10.0.1.1:8080")
			}()

			if got := vnet.StreamStats().Dialed; got != 0 {
				t.Fatalf("StreamStats.Dialed after OnHandshake panic = %d, want 0", got)
			}
			if got := ln.Stats().Dialed; got != 0 {
				t.Fatalf("ln.Stats.Dialed after OnHandshake panic = %d, want 0", got)
			}

			shouldPanic.Store(false)
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial after OnHandshake panic failed (backlog leaked?): %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()
			if got := vnet.StreamStats().Dialed; got != 1 {
				t.Fatalf("StreamStats.Dialed after retry = %d, want 1", got)
			}
		})
	})
}

type customSegPolicy struct {
	seg int
}

func (p customSegPolicy) PlanChunk(now time.Time, chunk []byte) wiretest.ChunkPlan {
	size := len(chunk)
	if p.seg > 0 && size > p.seg {
		size = p.seg
	}
	return wiretest.ChunkPlan{Size: size, DeliverAt: now}
}

func (p customSegPolicy) MaxReadSegment() int { return p.seg }

func TestWave2Regressions(t *testing.T) {
	t.Run("AbortLocal beats Stall and DropSilent and rejects post-abort setters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(201)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 40 * time.Millisecond})

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cliRaw, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cliRaw.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			cli := cliRaw.(*wiretest.StreamConn)
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			if _, err := cli.Write([]byte("trigger")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}

			// Stall Read and Write while waiting for BlackholeTimeout AbortLocal.
			cli.Stall(wiretest.DirBoth, true)
			readErrCh := make(chan error, 1)
			writeErrCh := make(chan error, 1)
			go func() {
				_, rerr := cli.Read(make([]byte, 8))
				readErrCh <- rerr
			}()
			go func() {
				_, werr := cli.Write([]byte("stalled"))
				writeErrCh <- werr
			}()
			synctest.Wait()

			time.Sleep(45 * time.Millisecond)
			synctest.Wait()

			if rerr := <-readErrCh; !errors.Is(rerr, syscall.ETIMEDOUT) {
				t.Fatalf("stalled Read after AbortLocal = %v, want ETIMEDOUT", rerr)
			}
			if werr := <-writeErrCh; !errors.Is(werr, syscall.ETIMEDOUT) {
				t.Fatalf("stalled Write after AbortLocal = %v, want ETIMEDOUT", werr)
			}

			// Unstall and arm DropSilent: AbortLocal must still take precedence.
			cli.Stall(wiretest.DirBoth, false)
			cli.DropNext(wiretest.DirBoth, wiretest.DropSilent)
			if _, err := cli.Write([]byte("after-abort")); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("Write with DropSilent after AbortLocal = %v, want ETIMEDOUT", err)
			}
			if _, err := cli.Read(make([]byte, 8)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("Read with DropSilent after AbortLocal = %v, want ETIMEDOUT", err)
			}

			// Post-abort setters must reject with net.ErrClosed.
			for name, serr := range map[string]error{
				"SetLinger":          cli.SetLinger(0),
				"SetKeepAlive":       cli.SetKeepAlive(true),
				"SetKeepAlivePeriod": cli.SetKeepAlivePeriod(time.Second),
				"SetKeepAliveConfig": cli.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true}),
				"SetDeadline":        cli.SetDeadline(time.Now().Add(time.Second)),
			} {
				if !errors.Is(serr, net.ErrClosed) {
					t.Fatalf("%s after AbortLocal = %v, want net.ErrClosed", name, serr)
				}
			}
		})
	})

	t.Run("backlog closed before Accept still populates OnAccept ConnInfo", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(203)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()

			var gotAccept wiretest.ConnInfo
			ln.AddConnHook(wiretest.ConnHook{
				OnHandshake: func(info wiretest.ConnInfo) {
					// Close server half before Accept dequeues the backlog entry.
					_ = info.Conn.Close()
				},
				OnAccept: func(info wiretest.ConnInfo) {
					gotAccept = info
				},
			})

			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			// Closing cli completes 4-half closure and triggers removeStream before Accept.
			_ = cli.Close()

			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			if gotAccept.Conn != srv.(*wiretest.StreamConn) || gotAccept.Conn == nil {
				t.Fatalf("OnAccept ConnInfo.Conn = %v, want %v", gotAccept.Conn, srv)
			}
			if gotAccept.Seq != 1 || gotAccept.ClientSeq != 1 {
				t.Fatalf("OnAccept Seq/ClientSeq = (%d, %d), want (1, 1)", gotAccept.Seq, gotAccept.ClientSeq)
			}
			if gotAccept.ClientAddr == nil || gotAccept.ServerAddr == nil {
				t.Fatalf("OnAccept addrs = (%v, %v), want non-nil", gotAccept.ClientAddr, gotAccept.ServerAddr)
			}
		})
	})

	t.Run("Stall wakes on concurrent SetReadDeadline and SetWriteDeadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			cli.Stall(wiretest.DirBoth, true)
			readErr := make(chan error, 1)
			writeErr := make(chan error, 1)
			go func() {
				_, err := cli.Read(make([]byte, 4))
				readErr <- err
			}()
			go func() {
				_, err := cli.Write([]byte("hi"))
				writeErr <- err
			}()
			synctest.Wait()

			past := time.Now().Add(-time.Millisecond)
			if err := cli.SetReadDeadline(past); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			if err := cli.SetWriteDeadline(past); err != nil {
				t.Fatalf("SetWriteDeadline: %v", err)
			}
			if err := <-readErr; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("stalled Read err = %v, want ErrDeadlineExceeded", err)
			}
			if err := <-writeErr; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("stalled Write err = %v, want ErrDeadlineExceeded", err)
			}
		})
	})

	t.Run("lazy keepalive does not spin healthy synctest and times from block onset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(205)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			sc := cli.(*wiretest.StreamConn)
			if err := sc.SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     30 * time.Millisecond,
				Interval: 10 * time.Millisecond,
				Count:    2,
			}); err != nil {
				t.Fatalf("SetKeepAliveConfig: %v", err)
			}
			// Healthy connection must not arm or spin scheduler timers even across long sleeps.
			time.Sleep(time.Hour)
			synctest.Wait()

			// Now block: timeout (30 + 2*10 = 50ms) must be measured from block onset.
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			time.Sleep(40 * time.Millisecond)
			synctest.Wait()
			if err := cli.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			if _, err := cli.Read(make([]byte, 4)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read before keepalive expiry = %v, want ErrDeadlineExceeded", err)
			}
			_ = cli.SetReadDeadline(time.Time{})

			time.Sleep(15 * time.Millisecond)
			synctest.Wait()
			if _, err := cli.Read(make([]byte, 4)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("Read after keepalive expiry = %v, want ETIMEDOUT", err)
			}

			// Overflow guard: huge Interval * Count must not overflow to negative duration.
			srvSC := srv.(*wiretest.StreamConn)
			if err := srvSC.SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     time.Second,
				Interval: time.Duration(math.MaxInt64 / 2),
				Count:    10,
			}); err != nil {
				t.Fatalf("SetKeepAliveConfig overflow: %v", err)
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if err := srv.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
				t.Fatalf("srv SetReadDeadline after overflow guard = %v, want nil", err)
			}
		})
	})

	t.Run("Host Crash partition isolation port reuse mid-handshake blocked dial and Pause plus Crash", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(206)
			defer vnet.Close()
			h1 := vnet.NewHost("10.0.0.1/24")
			h2 := vnet.NewHost("10.0.0.2/24")

			// 1. Partition isolation: h2 crashes while partitioned from h1; h1 must not see ECONNRESET until heal.
			ln2 := h2.MustListen("tcp", "10.0.0.2:8001")
			cli1, err := h1.Dial("tcp", "10.0.0.2:8001")
			if err != nil {
				t.Fatalf("Dial 1: %v", err)
			}
			defer cli1.Close()
			srv1, err := ln2.Accept()
			if err != nil {
				t.Fatalf("Accept 1: %v", err)
			}
			defer srv1.Close()

			vnet.SetPartition(h1.Addr(), h2.Addr(), true)
			vnet.SetPartition(h2.Addr(), h1.Addr(), true)
			h2.Crash()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("ActiveConnections after h2.Crash = %d, want 0", got)
			}
			_ = cli1.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			if _, err := cli1.Read(make([]byte, 4)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("partitioned cli1.Read after h2.Crash = %v, want ErrDeadlineExceeded", err)
			}
			_ = cli1.SetReadDeadline(time.Time{})

			vnet.HealAll()
			if _, err := cli1.Read(make([]byte, 4)); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cli1.Read after HealAll = %v, want ECONNRESET", err)
			}

			// 2. Client port reuse after client host crash (old stream still held by surviving peer).
			ln2b := h2.MustListen("tcp", "10.0.0.2:8002")
			defer ln2b.Close()
			cliPort, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:44444", "10.0.0.2:8002")
			if err != nil {
				t.Fatalf("DialFromContext: %v", err)
			}
			srvPort, err := ln2b.Accept()
			if err != nil {
				t.Fatalf("Accept port reuse: %v", err)
			}
			h1.Crash()
			// Reusing 10.0.0.1:44444 must succeed immediately before srvPort closes.
			cliPort2, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:44444", "10.0.0.2:8002")
			if err != nil {
				t.Fatalf("re-DialFromContext after h1.Crash: %v", err)
			}
			defer cliPort2.Close()
			srvPort2, err := ln2b.Accept()
			if err != nil {
				t.Fatalf("Accept port reuse 2: %v", err)
			}
			defer srvPort2.Close()
			// Closing old stream must not free the new stream's client port reservation.
			_ = cliPort.Close()
			_ = srvPort.Close()
			if _, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:44444", "10.0.0.2:8002"); !errors.Is(err, syscall.EADDRINUSE) {
				t.Fatalf("duplicate client port after old stream close = %v, want EADDRINUSE", err)
			}

			// 3. Blocked dial from crashing client host aborts immediately even while partitioned.
			vnet.SetPartition(h1.Addr(), h2.Addr(), true)
			dialErr := make(chan error, 1)
			go func() {
				_, derr := h1.Dial("tcp", "10.0.0.2:8002")
				dialErr <- derr
			}()
			synctest.Wait()
			h1.Crash()
			if derr := <-dialErr; !errors.Is(derr, syscall.ECONNRESET) {
				t.Fatalf("blocked dial from crashed client = %v, want ECONNRESET", derr)
			}
			vnet.HealAll()

			// 4. Mid-handshake crash of client host fails dial instead of connecting.
			ln2c := h2.MustListen("tcp", "10.0.0.2:8003")
			defer ln2c.Close()
			ln2c.AddConnHook(wiretest.ConnHook{
				OnHandshake: func(wiretest.ConnInfo) {
					h1.Crash()
				},
			})
			if c, err := h1.Dial("tcp", "10.0.0.2:8003"); err == nil {
				_ = c.Close()
				t.Fatal("mid-handshake Dial from crashed client succeeded, want error")
			}

			// 5. Pause + Crash clears paused state so surviving peer immediately gets ECONNRESET and host can restart.
			ln2d := h2.MustListen("tcp", "10.0.0.2:8004")
			cliP, err := h1.Dial("tcp", "10.0.0.2:8004")
			if err != nil {
				t.Fatalf("Dial pause+crash: %v", err)
			}
			defer cliP.Close()
			srvP, err := ln2d.Accept()
			if err != nil {
				t.Fatalf("Accept pause+crash: %v", err)
			}
			defer srvP.Close()

			h2.Pause()
			h2.Crash()
			if _, err := cliP.Read(make([]byte, 4)); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cliP.Read after h2.Pause+Crash = %v, want ECONNRESET", err)
			}
			ln2dNew := h2.MustListen("tcp", "10.0.0.2:8004")
			defer ln2dNew.Close()
			cRestart, err := h1.Dial("tcp", "10.0.0.2:8004")
			if err != nil {
				t.Fatalf("Dial restarted h2 after Pause+Crash: %v", err)
			}
			_ = cRestart.Close()
			sRestart, err := ln2dNew.Accept()
			if err != nil {
				t.Fatalf("Accept restarted h2: %v", err)
			}
			_ = sRestart.Close()
		})
	})

	t.Run("tcp6 udp6 v6Only wildcard and ephemeral port overlap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(207)
			defer vnet.Close()
			h1 := vnet.NewHost("10.0.0.1/24", "fd00::1/64")
			h2 := vnet.NewHost("10.0.0.2/24", "fd00::2/64")

			ln6 := h2.MustListen("tcp6", "[::]:7100")
			defer ln6.Close()
			if ln6.Addr().String() != "[::]:7100" {
				t.Fatalf("tcp6 [::]:7100 Addr = %v, want [::]:7100", ln6.Addr())
			}
			// Non-loopback IPv6 dial reaches tcp6 [::]:7100.
			c6, err := h1.Dial("tcp6", "[fd00::2]:7100")
			if err != nil {
				t.Fatalf("Dial tcp6 non-loopback: %v", err)
			}
			_ = c6.Close()
			s6, err := ln6.Accept()
			if err != nil {
				t.Fatalf("Accept tcp6: %v", err)
			}
			_ = s6.Close()
			// IPv4 dial does NOT match v6Only tcp6 [::]:7100.
			if _, err := h1.Dial("tcp4", "10.0.0.2:7100"); !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("Dial tcp4 to v6Only listener = %v, want ECONNREFUSED", err)
			}

			// udp6 [::] accepts non-loopback IPv6 and coexists with udp4 on same port.
			ep6 := h2.MustListenPacket("udp6", "[::]:7101")
			defer ep6.Close()
			if ep6.LocalAddr().String() != "[::]:7101" {
				t.Fatalf("udp6 [::]:7101 Addr = %v, want [::]:7101", ep6.LocalAddr())
			}
			ep4 := h2.MustListenPacket("udp4", ":7101")
			defer ep4.Close()
			cli6 := h1.MustListenPacket("udp6", "[fd00::1]:0")
			defer cli6.Close()
			if _, err := cli6.WriteTo([]byte("v6ok"), udpAddr(t, "[fd00::2]:7101")); err != nil {
				t.Fatalf("cli6.WriteTo: %v", err)
			}
			if got := recvAllNow(t, ep6); !slices.Equal(got, []string{"v6ok"}) {
				t.Fatalf("ep6 got %v, want [v6ok]", got)
			}

			// Ephemeral :0 allocation skips ports occupied by concrete IP bindings on same host.
			lnConcrete := h1.MustListen("tcp", "10.0.0.1:40000")
			defer lnConcrete.Close()
			lnWild0 := h1.MustListen("tcp", ":0")
			defer lnWild0.Close()
			if lnWild0.Addr().(*net.TCPAddr).Port == 40000 {
				t.Fatalf("wildcard :0 listener collided with concrete 10.0.0.1:40000")
			}

			epConcrete := h1.MustListenPacket("udp", "10.0.0.1:40000")
			defer epConcrete.Close()
			epWild0 := h1.MustListenPacket("udp", ":0")
			defer epWild0.Close()
			if epWild0.LocalAddr().(*net.UDPAddr).Port == 40000 {
				t.Fatalf("wildcard UDP :0 collided with concrete 10.0.0.1:40000")
			}
		})
	})

	t.Run("wildcard UDP broadcast multicast respects Isolate Partition Hold and excludes /31", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(208)
			defer vnet.Close()
			h1 := vnet.NewHost("10.0.0.1/24")
			h2 := vnet.NewHost("10.0.0.2/24")
			h3 := vnet.NewHost("10.0.0.3/24")

			ep1 := h1.MustListenPacket("udp", ":6000")
			ep2 := h2.MustListenPacket("udp", ":6000") // dual-stack [::]:6000
			ep3 := h3.MustListenPacket("udp4", ":6000")
			defer ep1.Close()
			defer ep2.Close()
			defer ep3.Close()

			// Dual-stack [::]:6000 receives IPv4 broadcast.
			if _, err := ep1.WriteTo([]byte("all"), udpAddr(t, "10.0.0.255:6000")); err != nil {
				t.Fatalf("subnet bcast: %v", err)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"all"}) {
				t.Fatalf("dual-stack ep2 subnet bcast = %v, want [all]", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"all"}) {
				t.Fatalf("ep3 subnet bcast = %v, want [all]", got)
			}

			// Isolate h2 blocks broadcast to wildcard ep2 while ep3 still receives.
			h2.Isolate()
			if _, err := ep1.WriteTo([]byte("iso"), udpAddr(t, "255.255.255.255:6000")); err != nil {
				t.Fatalf("bcast while h2 isolated: %v", err)
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("isolated wildcard ep2 received broadcast: %v", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"iso"}) {
				t.Fatalf("ep3 bcast = %v, want [iso]", got)
			}
			h2.Rejoin()

			// SetPartition(h1 -> h2) blocks multicast to wildcard ep2.
			grp := netip.MustParseAddr("239.2.2.2")
			_ = h2.JoinGroup(grp)
			_ = h3.JoinGroup(grp)
			vnet.SetPartition(h1.Addr(), h2.Addr(), true)
			if _, err := ep1.WriteTo([]byte("part"), udpAddr(t, "239.2.2.2:6000")); err != nil {
				t.Fatalf("mcast while partitioned: %v", err)
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("partitioned wildcard ep2 received multicast: %v", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"part"}) {
				t.Fatalf("ep3 mcast = %v, want [part]", got)
			}
			vnet.HealAll()

			// Hold(h1 -> h2) holds broadcast to wildcard ep2 until Release.
			vnet.Hold(h1.Addr(), h2.Addr())
			if _, err := ep1.WriteTo([]byte("held"), udpAddr(t, "10.0.0.255:6000")); err != nil {
				t.Fatalf("bcast while held: %v", err)
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("held wildcard ep2 received broadcast early: %v", got)
			}
			if got := recvAllNow(t, ep3); !slices.Equal(got, []string{"held"}) {
				t.Fatalf("ep3 bcast = %v, want [held]", got)
			}
			if released := vnet.Release(h1.Addr(), h2.Addr()); released != 1 {
				t.Fatalf("Release = %d, want 1", released)
			}
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{"held"}) {
				t.Fatalf("ep2 after Release = %v, want [held]", got)
			}

			// /31 point-to-point subnet must NOT fan out as subnet broadcast.
			p1 := vnet.NewHost("10.1.0.0/31")
			p2 := vnet.NewHost("10.1.0.1/31")
			p3 := vnet.NewHost("10.1.0.2/31")
			pe1 := p1.MustListenPacket("udp4", "10.1.0.0:6001")
			pe2 := p2.MustListenPacket("udp4", "10.1.0.1:6001")
			pe3 := p3.MustListenPacket("udp4", "10.1.0.2:6001")
			defer pe1.Close()
			defer pe2.Close()
			defer pe3.Close()
			if _, err := pe1.WriteTo([]byte("p2p"), udpAddr(t, "10.1.0.1:6001")); err != nil {
				t.Fatalf("p2p WriteTo: %v", err)
			}
			if got := recvAllNow(t, pe2); !slices.Equal(got, []string{"p2p"}) {
				t.Fatalf("pe2 got %v, want [p2p]", got)
			}
			if got := recvAllNow(t, pe3); len(got) != 0 {
				t.Fatalf("pe3 unexpectedly got /31 unicast: %v", got)
			}
		})
	})

	t.Run("inflight frozen BlackholeTimeout and Hold vs Pause HealReset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// 1. In-flight bytes frozen by partition trigger BlackholeTimeout even with no writes after partition.
			vnet1 := wiretest.NewNet(2091)
			defer vnet1.Close()
			vnet1.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:         100 * time.Millisecond,
				BlackholeTimeout: 40 * time.Millisecond,
			})
			ln1 := vnet1.MustListen("tcp", "10.0.1.1:8080")
			defer ln1.Close()
			cli1, err := vnet1.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial 1: %v", err)
			}
			defer cli1.Close()
			srv1, err := ln1.Accept()
			if err != nil {
				t.Fatalf("Accept 1: %v", err)
			}
			defer srv1.Close()

			if _, err := cli1.Write([]byte("inflight")); err != nil {
				t.Fatalf("cli1.Write: %v", err)
			}
			// Partition while bytes are still in flight (100ms delay).
			vnet1.SetPartition(cli1.LocalAddr(), srv1.LocalAddr(), true)
			time.Sleep(45 * time.Millisecond)
			synctest.Wait()
			if _, err := cli1.Read(make([]byte, 4)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("cli1.Read after inflight BlackholeTimeout = %v, want ETIMEDOUT", err)
			}

			// 2. Hold + Write + Release must NOT trigger HealReset.
			vnet2 := wiretest.NewNet(2092)
			defer vnet2.Close()
			vnet2.SetStreamConfig(wiretest.StreamConfig{HealReset: true})
			ln2 := vnet2.MustListen("tcp", "10.0.1.1:8081")
			defer ln2.Close()
			cli2, err := vnet2.Dial("tcp", "10.0.1.1:8081")
			if err != nil {
				t.Fatalf("Dial 2: %v", err)
			}
			defer cli2.Close()
			srv2, err := ln2.Accept()
			if err != nil {
				t.Fatalf("Accept 2: %v", err)
			}
			defer srv2.Close()

			vnet2.Hold(cli2.LocalAddr(), srv2.LocalAddr())
			if _, err := cli2.Write([]byte("held-ok")); err != nil {
				t.Fatalf("cli2.Write while held: %v", err)
			}
			vnet2.ReleaseAll()
			buf := make([]byte, 7)
			if _, err := io.ReadFull(srv2, buf); err != nil || string(buf) != "held-ok" {
				t.Fatalf("srv2.ReadFull after Hold+Release = (%q, %v), want (held-ok, nil)", buf, err)
			}

			// 3. Pause + Write + HealAll + Resume DOES trigger HealReset.
			vnet3 := wiretest.NewNet(2093)
			defer vnet3.Close()
			vnet3.SetStreamConfig(wiretest.StreamConfig{HealReset: true})
			h1 := vnet3.NewHost("10.0.0.1/24")
			h2 := vnet3.NewHost("10.0.0.2/24")
			ln3 := h2.MustListen("tcp", "10.0.0.2:8082")
			defer ln3.Close()
			cli3, err := h1.Dial("tcp", "10.0.0.2:8082")
			if err != nil {
				t.Fatalf("Dial 3: %v", err)
			}
			defer cli3.Close()
			srv3, err := ln3.Accept()
			if err != nil {
				t.Fatalf("Accept 3: %v", err)
			}
			defer srv3.Close()

			h2.Pause()
			if _, err := cli3.Write([]byte("paused-dirty")); err != nil {
				t.Fatalf("cli3.Write while paused: %v", err)
			}
			vnet3.HealAll()
			h2.Resume()
			if _, err := cli3.Read(make([]byte, 4)); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cli3.Read after Pause+HealAll+Resume = %v, want ECONNRESET", err)
			}
			if _, err := srv3.Read(make([]byte, 4)); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("srv3.Read after Pause+HealAll+Resume = %v, want ECONNRESET", err)
			}
		})
	})

	t.Run("cross-family WriteTo and cross-host missing family ENETUNREACH", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(211)
			defer vnet.Close()
			h4 := vnet.NewHost("10.0.0.1/24")
			h6 := vnet.NewHost("fd00::2/64")

			ep4 := h4.MustListenPacket("udp4", ":6100")
			defer ep4.Close()
			var opErr *net.OpError
			if _, err := ep4.WriteTo([]byte("x"), udpAddr(t, "[fd00::2]:6100")); !errors.As(err, &opErr) || !errors.Is(err, syscall.EAFNOSUPPORT) {
				t.Fatalf("udp4 WriteTo IPv6 = %v, want *net.OpError(EAFNOSUPPORT)", err)
			}

			ep6 := h6.MustListenPacket("udp6", "[::]:6100")
			defer ep6.Close()
			if _, err := ep6.WriteTo([]byte("x"), udpAddr(t, "10.0.0.1:6100")); !errors.Is(err, syscall.EAFNOSUPPORT) {
				t.Fatalf("udp6 WriteTo IPv4 = %v, want EAFNOSUPPORT", err)
			}

			// Wildcard ":6101" on IPv4-only host resolves to 0.0.0.0:6101 and rejects IPv6 targets with EAFNOSUPPORT.
			epWild := h4.MustListenPacket("udp", ":6101")
			defer epWild.Close()
			if got := epWild.LocalAddr().String(); got != "0.0.0.0:6101" {
				t.Fatalf("IPv4-only wildcard UDP addr = %q, want 0.0.0.0:6101", got)
			}
			if _, err := epWild.WriteTo([]byte("x"), udpAddr(t, "[fd00::2]:6100")); !errors.Is(err, syscall.EAFNOSUPPORT) {
				t.Fatalf("IPv4-only wildcard WriteTo remote IPv6 = %v, want EAFNOSUPPORT", err)
			}
		})
	})

	t.Run("zero-IP Host Isolate loopback NewHost panic 4in6 prefix and bare single-IP reuse", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(212)
			defer vnet.Close()

			// Reject explicit loopback IPs in NewHost.
			for _, raw := range []string{"127.0.0.1", "127.0.0.2/8", "::1", "::1/128", "::ffff:127.0.0.1"} {
				expectWiretestPanic(t, func() { vnet.NewHost(raw) })
			}

			// ::ffff:10.0.0.1/64 maps to 10.0.0.1/0 (not /32).
			hMapped := vnet.NewHost("::ffff:10.0.0.1/64")
			if got := hMapped.Prefixes(); len(got) != 1 || got[0] != netip.MustParsePrefix("10.0.0.1/0") {
				t.Fatalf("::ffff:10.0.0.1/64 Prefixes = %v, want [10.0.0.1/0]", got)
			}

			// Prefix mismatch panics; bare single-IP NewHost is idempotent.
			_ = vnet.NewHost("10.2.0.1/24")
			expectWiretestPanic(t, func() { vnet.NewHost("10.2.0.1") })
			hBare1 := vnet.NewHost("10.2.0.2")
			hBare2 := vnet.NewHost("10.2.0.2")
			if hBare1.Addr().String() != hBare2.Addr().String() {
				t.Fatalf("idempotent bare NewHost mismatch: %v vs %v", hBare1.Addr(), hBare2.Addr())
			}

			// Zero-IP NewHost().Isolate() blocks cross-host traffic while allowing self-loopback.
			hZero := vnet.NewHost()
			hSrv := vnet.NewHost("10.3.0.1/24")
			lnRemote := hSrv.MustListen("tcp", "10.3.0.1:7200")
			defer lnRemote.Close()
			lnSelf := hZero.MustListen("tcp", "127.0.0.1:7201")
			defer lnSelf.Close()

			hZero.Isolate()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if c, err := hZero.DialContext(ctx, "tcp", "10.3.0.1:7200"); !errors.Is(err, context.DeadlineExceeded) {
				if c != nil {
					_ = c.Close()
				}
				t.Fatalf("isolated zero-IP host Dial remote = %v, want DeadlineExceeded", err)
			}
			// Self-loopback still works while isolated.
			cSelf, err := hZero.Dial("tcp", "127.0.0.1:7201")
			if err != nil {
				t.Fatalf("isolated zero-IP host self-loopback Dial = %v", err)
			}
			_ = cSelf.Close()
			sSelf, err := lnSelf.Accept()
			if err != nil {
				t.Fatalf("Accept self-loopback: %v", err)
			}
			_ = sSelf.Close()

			// Rejoin restores cross-host traffic.
			hZero.Rejoin()
			cRem, err := hZero.Dial("tcp", "10.3.0.1:7200")
			if err != nil {
				t.Fatalf("Dial after zero-IP Rejoin: %v", err)
			}
			_ = cRem.Close()
			sRem, err := lnRemote.Accept()
			if err != nil {
				t.Fatalf("Accept after Rejoin: %v", err)
			}
			_ = sRem.Close()

			// HealAll also clears zero-IP host isolation.
			hZero.Isolate()
			vnet.HealAll()
			cRem2, err := hZero.Dial("tcp", "10.3.0.1:7200")
			if err != nil {
				t.Fatalf("Dial after HealAll: %v", err)
			}
			_ = cRem2.Close()
			sRem2, _ := lnRemote.Accept()
			if sRem2 != nil {
				_ = sRem2.Close()
			}
		})
	})

	t.Run("PacketPolicy composition PreFanout drop stats and config TracePacketModified", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(213)
			defer vnet.Close()
			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			ep1 := vnet.MustListenPacket("udp4", "10.0.0.1:6200")
			ep2 := vnet.MustListenPacket("udp4", "10.0.0.2:6200")
			defer ep1.Close()
			defer ep2.Close()

			// Non-stopping PostFanout hooks compose Replace + Truncate + Corrupt + Delay progressively.
			var seenByPol2 string
			rm1 := vnet.AddPacketPolicy(twoPhasePolicy{
				postFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
					return wiretest.PacketAction{}.Replace([]byte("abcdef")).Truncate(4), false
				},
			})
			rm2 := vnet.AddPacketPolicy(twoPhasePolicy{
				postFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
					seenByPol2 = string(info.Data)
					return wiretest.PacketAction{}.Corrupt(0, 0x01).Delay(25 * time.Millisecond), false
				},
			})

			if _, err := ep1.WriteTo([]byte("orig"), ep2.LocalAddr()); err != nil {
				t.Fatalf("WriteTo compose: %v", err)
			}
			if seenByPol2 != "abcd" {
				t.Fatalf("pol2 saw %q, want %q", seenByPol2, "abcd")
			}
			if got := recvAllNow(t, ep2); len(got) != 0 {
				t.Fatalf("packet arrived before composed Delay: %v", got)
			}
			time.Sleep(25 * time.Millisecond)
			synctest.Wait()
			wantBytes := string([]byte{'a' ^ 0x01, 'b', 'c', 'd'})
			if got := recvAllNow(t, ep2); !slices.Equal(got, []string{wantBytes}) {
				t.Fatalf("ep2 got %q, want [%q]", got, wantBytes)
			}
			rm1()
			rm2()

			// PreFanout drop short-circuits and records Sent/Dropped stats + Sent/Dropped traces.
			tb.Reset()
			beforeStats := vnet.PacketStats()
			var postCalled bool
			rmDrop := vnet.AddPacketPolicy(twoPhasePolicy{
				preFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, error) {
					return wiretest.PacketAction{}.Drop(), nil
				},
				postFn: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
					postCalled = true
					return wiretest.PacketAction{}, false
				},
			})
			if _, err := ep1.WriteTo([]byte("dropme"), ep2.LocalAddr()); err != nil {
				t.Fatalf("WriteTo PreFanout drop: %v", err)
			}
			rmDrop()
			if postCalled {
				t.Fatal("PostFanout ran despite PreFanout Drop")
			}
			afterStats := vnet.PacketStats()
			if afterStats.Sent-beforeStats.Sent != 1 || afterStats.Dropped-beforeStats.Dropped != 1 {
				t.Fatalf("PreFanout drop stats delta Sent=%d Dropped=%d, want 1/1",
					afterStats.Sent-beforeStats.Sent, afterStats.Dropped-beforeStats.Dropped)
			}
			var sawSent, sawDropped bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TracePacketSent {
					sawSent = true
				}
				if ev.Kind == wiretest.TracePacketDropped {
					sawDropped = true
				}
			}
			if !sawSent || !sawDropped {
				t.Fatalf("PreFanout drop traces missing Sent=%v Dropped=%v", sawSent, sawDropped)
			}

			// PacketConfig TruncateRate/CorruptRate emits TracePacketModified.
			tb.Reset()
			vnet.SetPacketConfig(wiretest.PacketConfig{CorruptRate: 1})
			if _, err := ep1.WriteTo([]byte("corruptme"), ep2.LocalAddr()); err != nil {
				t.Fatalf("WriteTo CorruptRate: %v", err)
			}
			_ = recvAllNow(t, ep2)
			var sawModified bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TracePacketModified {
					sawModified = true
				}
			}
			if !sawModified {
				t.Fatal("CorruptRate=1 did not emit TracePacketModified")
			}
		})
	})

	t.Run("StreamReadSegmenter and CutAfterBytes inflight reset drain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(214)
			defer vnet.Close()
			vnet.SetStreamPolicyFactory(func(wiretest.StreamLinkMeta) wiretest.StreamOutboundPolicy {
				return customSegPolicy{seg: 3}
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			defer ln.Close()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			if _, err := cli.Write([]byte("abcdef")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			buf := make([]byte, 16)
			n, err := srv.Read(buf)
			if err != nil || n != 3 || string(buf[:n]) != "abc" {
				t.Fatalf("StreamReadSegmenter Read = (%d, %q, %v), want (3, abc, nil)", n, buf[:n], err)
			}
			n, err = srv.Read(buf)
			if err != nil || n != 3 || string(buf[:n]) != "def" {
				t.Fatalf("StreamReadSegmenter Read 2 = (%d, %q, %v), want (3, def, nil)", n, buf[:n], err)
			}

			// CutAfterBytes with reset=true on a delayed link preserves ErrDisconnected locally
			// and drains inflight partial bytes before ECONNRESET on the peer.
			vnet2 := wiretest.NewNet(2142)
			defer vnet2.Close()
			vnet2.SetStreamConfig(wiretest.StreamConfig{MinDelay: 10 * time.Millisecond})
			ln2 := vnet2.MustListen("tcp", "10.0.1.2:8080")
			defer ln2.Close()
			cli2, err := vnet2.Dial("tcp", "10.0.1.2:8080")
			if err != nil {
				t.Fatalf("Dial 2: %v", err)
			}
			defer cli2.Close()
			srv2, err := ln2.Accept()
			if err != nil {
				t.Fatalf("Accept 2: %v", err)
			}
			defer srv2.Close()

			cli2.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 4, true)
			nw, werr := cli2.Write([]byte("123456"))
			if nw != 4 || !errors.Is(werr, wiretest.ErrDisconnected) {
				t.Fatalf("cli2.Write = (%d, %v), want (4, ErrDisconnected)", nw, werr)
			}
			if _, err := cli2.Write([]byte("x")); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("subsequent cli2.Write = %v, want ErrDisconnected", err)
			}
			got, rerr := io.ReadAll(srv2)
			if string(got) != "1234" || !errors.Is(rerr, syscall.ECONNRESET) {
				t.Fatalf("srv2 ReadAll after CutAfterBytes(reset) = (%q, %v), want (1234, ECONNRESET)", got, rerr)
			}
		})
	})

	t.Run("trace ordering discHook direction and host trace From", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(220)
			defer vnet.Close()
			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			h1 := vnet.NewHost("10.0.0.1/24")
			h2 := vnet.NewHost("10.0.0.2/24")
			ln := h2.MustListen("tcp", "10.0.0.2:7300")
			defer ln.Close()

			cli, err := h1.Dial("tcp", "10.0.0.2:7300")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			// Verify TraceConnDialed appears before TraceConnEstablished.
			dialIdx, estIdx := -1, -1
			for i, ev := range tb.Events() {
				if ev.Kind == wiretest.TraceConnDialed && dialIdx < 0 {
					dialIdx = i
				}
				if ev.Kind == wiretest.TraceConnEstablished && estIdx < 0 {
					estIdx = i
				}
			}
			if dialIdx < 0 || estIdx < 0 || dialIdx >= estIdx {
				t.Fatalf("trace order dialIdx=%d estIdx=%d, want 0 <= dialIdx < estIdx", dialIdx, estIdx)
			}

			// Server clean CutAfterBytes emits TraceConnDisconnected with Reason="disconnect", From=srv, To=cli, and matching ConnSeq.
			srvInfo, ok := vnet.ConnInfo(srv)
			if !ok || srvInfo.Seq == 0 {
				t.Fatalf("ConnInfo(srv) = (%+v, %v), want non-zero Seq", srvInfo, ok)
			}
			tb.Reset()
			srv.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 2, false)
			_, _ = srv.Write([]byte("abcd"))
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())
			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			var foundCleanDisc bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TraceConnDisconnected && ev.Reason == "disconnect" && ev.From == srvAP && ev.To == cliAP && ev.ConnSeq == srvInfo.Seq {
					foundCleanDisc = true
				}
			}
			if !foundCleanDisc {
				t.Fatalf("missing server TraceConnDisconnected(disconnect, ConnSeq=%d) From=%v To=%v in %+v", srvInfo.Seq, srvAP, cliAP, tb.Events())
			}

			// Pause and Crash populate From with hs.ips[0]:0.
			tb.Reset()
			h2.Pause()
			h2.Crash()
			wantHostAP := netip.AddrPortFrom(netip.MustParseAddr("10.0.0.2"), 0)
			var sawPauseFrom, sawCrashFrom bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TraceHostPaused && ev.From == wantHostAP {
					sawPauseFrom = true
				}
				if ev.Kind == wiretest.TraceHostCrashed && ev.From == wantHostAP {
					sawCrashFrom = true
				}
			}
			if !sawPauseFrom || !sawCrashFrom {
				t.Fatalf("host trace From pause=%v crash=%v, want both true (%v)", sawPauseFrom, sawCrashFrom, wantHostAP)
			}
		})
	})

	t.Run("SetKeepAlivePeriod stdlib semantics and StreamListener Accept closed OpError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(223)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			sc := cli.(*wiretest.StreamConn)
			if err := sc.SetKeepAliveConfig(net.KeepAliveConfig{
				Enable:   true,
				Idle:     20 * time.Millisecond,
				Interval: 10 * time.Millisecond,
				Count:    2,
			}); err != nil {
				t.Fatalf("SetKeepAliveConfig: %v", err)
			}
			// Negative period returns nil and leaves Idle=20ms unchanged.
			if err := sc.SetKeepAlivePeriod(-5 * time.Millisecond); err != nil {
				t.Fatalf("SetKeepAlivePeriod(-5ms) = %v, want nil", err)
			}
			// Zero period resets Idle to default 15s.
			if err := sc.SetKeepAlivePeriod(0); err != nil {
				t.Fatalf("SetKeepAlivePeriod(0) = %v, want nil", err)
			}
			vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
			time.Sleep(time.Second)
			synctest.Wait()
			if err := cli.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline at 1s = %v, want nil (Idle should be 15s)", err)
			}
			if _, err := cli.Read(make([]byte, 4)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read at 1s = %v, want ErrDeadlineExceeded", err)
			}
			_ = cli.SetReadDeadline(time.Time{})
			time.Sleep(14*time.Second + 30*time.Millisecond)
			synctest.Wait()
			if _, err := cli.Read(make([]byte, 4)); !errors.Is(err, syscall.ETIMEDOUT) {
				t.Fatalf("Read after 15s+20ms keepalive = %v, want ETIMEDOUT", err)
			}

			// Closed conn checks State != LifeOpen before d < 0.
			_ = cli.Close()
			if err := sc.SetKeepAlivePeriod(-1); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("SetKeepAlivePeriod(-1) on closed conn = %v, want net.ErrClosed", err)
			}

			// StreamListener.Accept after Close wraps net.ErrClosed in *net.OpError with l.Addr().
			_ = ln.Close()
			_, aerr := ln.Accept()
			var opErr *net.OpError
			if !errors.As(aerr, &opErr) || opErr.Op != "accept" || !errors.Is(aerr, net.ErrClosed) || opErr.Addr.String() != ln.Addr().String() {
				t.Fatalf("closed Accept err = %#v, want *net.OpError{Op:accept, Addr:%v, Err:ErrClosed}", aerr, ln.Addr())
			}
		})
	})
}

type funcObserver func(ev wiretest.TraceEvent, payload []byte)

func (f funcObserver) OnEvent(ev wiretest.TraceEvent, payload []byte) { f(ev, payload) }

func TestTraceDispatchOrderCompactionPanicAndConnSeq(t *testing.T) {
	t.Run("reentrant-observer-preserves-ev1-across-observers-before-ev2", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			addr1 := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 1000}
			addr2 := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 2000}

			type delivery struct {
				obs int
				seq uint64
			}
			var mu sync.Mutex
			var got []delivery
			var triggered bool

			vnet.AddObserver(funcObserver(func(ev wiretest.TraceEvent, _ []byte) {
				mu.Lock()
				got = append(got, delivery{obs: 1, seq: ev.Seq})
				doNested := !triggered
				triggered = true
				mu.Unlock()
				if doNested {
					vnet.Hold(addr1, addr2)
				}
			}))
			vnet.AddObserver(funcObserver(func(ev wiretest.TraceEvent, _ []byte) {
				mu.Lock()
				got = append(got, delivery{obs: 2, seq: ev.Seq})
				mu.Unlock()
			}))

			vnet.Isolate(addr1)

			want := []delivery{
				{obs: 1, seq: 1},
				{obs: 2, seq: 1},
				{obs: 1, seq: 2},
				{obs: 2, seq: 2},
			}
			if !slices.Equal(got, want) {
				t.Fatalf("delivery order = %+v, want %+v", got, want)
			}
		})
	})

	t.Run("queue-compaction-delivers-all-events-in-strict-order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			addr := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 1000}
			entered := make(chan struct{})
			release := make(chan struct{})
			var pausedOnce sync.Once
			var seqs []uint64

			vnet.AddObserver(funcObserver(func(ev wiretest.TraceEvent, _ []byte) {
				seqs = append(seqs, ev.Seq)
				if ev.Seq == 1 {
					pausedOnce.Do(func() {
						close(entered)
						<-release
					})
				}
			}))

			firstDone := make(chan struct{})
			go func() {
				vnet.Isolate(addr)
				close(firstDone)
			}()

			<-entered
			for range 80 {
				vnet.Isolate(addr)
				vnet.Rejoin(addr)
			}
			close(release)
			<-firstDone

			const wantCount = 1 + 160
			if len(seqs) != wantCount {
				t.Fatalf("received %d events, want %d", len(seqs), wantCount)
			}
			for i, seq := range seqs {
				if seq != uint64(i+1) {
					t.Fatalf("seqs[%d] = %d, want %d", i, seq, i+1)
				}
			}
		})
	})

	t.Run("observer-panic-resets-draining-for-subsequent-events", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			addr1 := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 1000}
			addr2 := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 2000}

			var panickedOnce bool
			vnet.AddObserver(funcObserver(func(ev wiretest.TraceEvent, _ []byte) {
				if ev.Kind == wiretest.TraceHoldChanged && ev.Reason == "hold" && !panickedOnce {
					panickedOnce = true
					panic("boom")
				}
			}))
			tb := wiretest.NewTraceBuffer(16)
			vnet.AddObserver(tb)

			var caught any
			func() {
				defer func() { caught = recover() }()
				vnet.Hold(addr1, addr2)
			}()
			if caught != "boom" {
				t.Fatalf("recovered = %v, want boom", caught)
			}

			vnet.ReleaseAll()
			var sawReleaseAll bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TraceHoldChanged && ev.Reason == "release-all" {
					sawReleaseAll = true
				}
			}
			if !sawReleaseAll {
				t.Fatalf("missing TraceHoldChanged(release-all) after observer panic in %+v", tb.Events())
			}
		})
	})

	t.Run("conn-seq-populated-on-reset-closed-and-timed-out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			// Conn 1: Reset + Closed.
			cli1, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial1: %v", err)
			}
			srv1, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept1: %v", err)
			}
			info1, ok := vnet.ConnInfo(srv1)
			if !ok || info1.Seq == 0 {
				t.Fatalf("ConnInfo(srv1) = (%+v, %v)", info1, ok)
			}
			if err := srv1.(*wiretest.StreamConn).Reset(); err != nil {
				t.Fatalf("srv1.Reset: %v", err)
			}
			_ = cli1.Close()
			_ = srv1.Close()

			// Conn 2: BlackholeTimeout -> TraceConnTimedOut.
			vnet.SetStreamConfig(wiretest.StreamConfig{BlackholeTimeout: 10 * time.Millisecond})
			cli2, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial2: %v", err)
			}
			defer cli2.Close()
			srv2, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept2: %v", err)
			}
			defer srv2.Close()
			info2, ok := vnet.ConnInfo(srv2)
			if !ok || info2.Seq == info1.Seq {
				t.Fatalf("ConnInfo(srv2) = (%+v, %v)", info2, ok)
			}
			vnet.SetPartition(cli2.LocalAddr(), srv2.LocalAddr(), true)
			_, _ = cli2.Write([]byte("x"))
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()

			var sawReset1, sawClosed1, sawTimeout2 bool
			for _, ev := range tb.Events() {
				switch ev.Kind {
				case wiretest.TraceConnReset:
					if ev.ConnSeq == info1.Seq {
						sawReset1 = true
					}
				case wiretest.TraceConnClosed:
					if ev.ConnSeq == info1.Seq {
						sawClosed1 = true
					}
				case wiretest.TraceConnTimedOut:
					if ev.ConnSeq == info2.Seq {
						sawTimeout2 = true
					}
				}
			}
			if !sawReset1 || !sawClosed1 || !sawTimeout2 {
				t.Fatalf("ConnSeq checks: reset1=%v closed1=%v timeout2=%v in %+v", sawReset1, sawClosed1, sawTimeout2, tb.Events())
			}
		})
	})
}

type netConnWrapper struct {
	net.Conn
}

func (w *netConnWrapper) NetConn() net.Conn {
	return w.Conn
}

type nonComparableNetConnWrapper struct {
	net.Conn
	tag []byte
}

func (w nonComparableNetConnWrapper) NetConn() net.Conn {
	return w.Conn
}

func TestTraceKindStringAndConnInfoUnwrap(t *testing.T) {
	if got := wiretest.TracePacketSent.String(); got != "sent" {
		t.Fatalf("TracePacketSent.String() = %q, want sent", got)
	}
	if got := wiretest.TraceConnReset.String(); got != "rst" {
		t.Fatalf("TraceConnReset.String() = %q, want rst", got)
	}
	if got := wiretest.TraceKind(250).String(); got != "kind-250" {
		t.Fatalf("TraceKind(250).String() = %q, want kind-250", got)
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		defer ln.Close()

		cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer cli.Close()
		srv, err := ln.Accept()
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
		defer srv.Close()

		wrapped := &netConnWrapper{Conn: &netConnWrapper{Conn: cli}}
		info, ok := vnet.ConnInfo(wrapped)
		if !ok || info.Seq == 0 {
			t.Fatalf("ConnInfo(wrapped) = (%+v, %v), want active ConnInfo", info, ok)
		}

		// Nested non-comparable value wrappers (containing []byte) must not panic.
		valWrapped := nonComparableNetConnWrapper{
			Conn: nonComparableNetConnWrapper{Conn: cli, tag: []byte("inner")},
			tag:  []byte("outer"),
		}
		info2, ok2 := vnet.ConnInfo(valWrapped)
		if !ok2 || info2.Seq != info.Seq {
			t.Fatalf("ConnInfo(valWrapped) = (%+v, %v), want Seq=%d", info2, ok2, info.Seq)
		}
	})
}
