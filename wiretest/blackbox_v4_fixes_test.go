package wiretest_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

type v4FuncOutboundPolicy struct {
	plan func(now time.Time, chunk []byte) wiretest.ChunkPlan
}

func (f v4FuncOutboundPolicy) PlanChunk(now time.Time, chunk []byte) wiretest.ChunkPlan {
	return f.plan(now, chunk)
}

type v4DynSegmentPolicy struct {
	plan      func(now time.Time, chunk []byte) wiretest.ChunkPlan
	maxReadFn func() int
}

func (p *v4DynSegmentPolicy) PlanChunk(now time.Time, chunk []byte) wiretest.ChunkPlan {
	return p.plan(now, chunk)
}

func (p *v4DynSegmentPolicy) MaxReadSegment() int {
	return p.maxReadFn()
}

type v4FuncPacketPolicy struct {
	pre  func(wiretest.PacketInfo) (wiretest.PacketAction, error)
	post func(wiretest.PacketInfo) (wiretest.PacketAction, bool)
}

func (p v4FuncPacketPolicy) PreFanout(info wiretest.PacketInfo) (wiretest.PacketAction, error) {
	if p.pre != nil {
		return p.pre(info)
	}
	return wiretest.PacketAction{}, nil
}

func (p v4FuncPacketPolicy) PostFanout(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
	if p.post != nil {
		return p.post(info)
	}
	return wiretest.PacketAction{}, false
}

// Item 1: dialTCP re-evaluates effective StreamConfig after partition/hold waits
// and merges live continuous physical parameters after HandshakeDelay.
func TestDialTCPFreshStreamConfigAfterBlockWait(t *testing.T) {
	t.Run("SetStreamConfigWhileDialBlocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(602)
			defer vnet.Close()

			srv := vnet.NewHost("10.61.0.1")
			cli := vnet.NewHost("10.61.0.2")
			ln := srv.MustListen("tcp", "10.61.0.1:8080")
			defer ln.Close()

			vnet.SetPartition(cli.Addr(), srv.Addr(), true)
			connCh := make(chan *wiretest.StreamConn, 1)
			errCh := make(chan error, 1)
			go func() {
				c, err := cli.DialStreamContext(t.Context(), "tcp", "10.61.0.1:8080")
				if err != nil {
					errCh <- err
					return
				}
				connCh <- c
			}()
			synctest.Wait()

			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: 100 * time.Millisecond,
			})
			vnet.HealAll()

			var c *wiretest.StreamConn
			select {
			case err := <-errCh:
				t.Fatalf("dial failed: %v", err)
			case c = <-connCh:
			}
			defer c.Close()
			s, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("accept: %v", err)
			}
			defer s.Close()

			start := time.Now()
			if _, err := c.Write([]byte("ping")); err != nil {
				t.Fatalf("write: %v", err)
			}
			var buf [16]byte
			if _, err := s.Read(buf[:]); err != nil {
				t.Fatalf("read: %v", err)
			}
			if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
				t.Fatalf("elapsed = %v, want >= 100ms", elapsed)
			}
		})
	})

	t.Run("ListenerStartsWithConfigWhileDialBlocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(603)
			defer vnet.Close()

			srv := vnet.NewHost("10.62.0.1")
			cli := vnet.NewHost("10.62.0.2")

			vnet.SetPartition(cli.Addr(), srv.Addr(), true)
			connCh := make(chan *wiretest.StreamConn, 1)
			errCh := make(chan error, 1)
			go func() {
				c, err := cli.DialStreamContext(t.Context(), "tcp", "10.62.0.1:8080")
				if err != nil {
					errCh <- err
					return
				}
				connCh <- c
			}()
			synctest.Wait()

			ln := srv.MustListen("tcp", "10.62.0.1:8080")
			defer ln.Close()
			ln.SetConfig(wiretest.StreamConfig{
				HandshakeDelay: 150 * time.Millisecond,
				MinDelay:       100 * time.Millisecond,
			})

			healAt := time.Now()
			vnet.HealAll()

			var c *wiretest.StreamConn
			select {
			case err := <-errCh:
				t.Fatalf("dial failed: %v", err)
			case c = <-connCh:
			}
			defer c.Close()
			if hsElapsed := time.Since(healAt); hsElapsed < 150*time.Millisecond {
				t.Fatalf("handshake elapsed = %v, want >= 150ms", hsElapsed)
			}
			s, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("accept: %v", err)
			}
			defer s.Close()

			writeStart := time.Now()
			if _, err := c.Write([]byte("ping")); err != nil {
				t.Fatalf("write: %v", err)
			}
			var buf [16]byte
			if _, err := s.Read(buf[:]); err != nil {
				t.Fatalf("read: %v", err)
			}
			if dataElapsed := time.Since(writeStart); dataElapsed < 100*time.Millisecond {
				t.Fatalf("data elapsed = %v, want >= 100ms", dataElapsed)
			}
		})
	})

	t.Run("MidHandshakeDelayUpdatesPhysicalDelay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(6032)
			defer vnet.Close()

			srv := vnet.NewHost("10.62.2.1")
			cli := vnet.NewHost("10.62.2.2")
			ln := srv.MustListen("tcp", "10.62.2.1:8080")
			defer ln.Close()
			ln.SetConfig(wiretest.StreamConfig{
				HandshakeDelay: 100 * time.Millisecond,
				MinSegment:     2,
				MaxSegment:     2,
			})

			connCh := make(chan *wiretest.StreamConn, 1)
			errCh := make(chan error, 1)
			go func() {
				c, err := cli.DialStreamContext(t.Context(), "tcp", "10.62.2.1:8080")
				if err != nil {
					errCh <- err
					return
				}
				connCh <- c
			}()
			time.Sleep(30 * time.Millisecond)
			synctest.Wait()

			vnet.SetLinkStreamConfig(cli.Addr(), srv.Addr(), wiretest.StreamConfig{
				MinDelay:   200 * time.Millisecond,
				ReadBuffer: wiretest.BufferBytes(4),
			})

			var c *wiretest.StreamConn
			select {
			case err := <-errCh:
				t.Fatalf("dial failed: %v", err)
			case c = <-connCh:
			}
			defer c.Close()
			s, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("accept: %v", err)
			}
			defer s.Close()

			writeStart := time.Now()
			if _, err := c.Write([]byte("abcd")); err != nil {
				t.Fatalf("write: %v", err)
			}
			var buf [8]byte
			n, err := s.Read(buf[:])
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if dataElapsed := time.Since(writeStart); dataElapsed < 200*time.Millisecond {
				t.Fatalf("data elapsed = %v, want >= 200ms", dataElapsed)
			}
			if n != 2 || string(buf[:n]) != "ab" {
				t.Fatalf("first read = (%d, %q), want (2, \"ab\") preserving handshake-start MaxSegment=2", n, buf[:n])
			}

			// Verify ReadBuffer(4) merged from the mid-handshake config: "cd"
			// (2B) is already buffered; writing "ef" (2B) and letting it arrive
			// fills the 4B buffer so a 5th byte ("g") must block until s.Read.
			if _, err := c.Write([]byte("ef")); err != nil {
				t.Fatalf("write ef: %v", err)
			}
			time.Sleep(250 * time.Millisecond)
			synctest.Wait()

			blockedDone := make(chan error, 1)
			go func() {
				_, err := c.Write([]byte("g"))
				blockedDone <- err
			}()
			synctest.Wait()
			select {
			case err := <-blockedDone:
				t.Fatalf("5th byte wrote early with full ReadBuffer(4) (err=%v)", err)
			default:
			}
			n2, err := s.Read(buf[:])
			if err != nil || n2 != 2 || string(buf[:n2]) != "cd" {
				t.Fatalf("second read = (%d, %q, %v), want (2, \"cd\", nil)", n2, buf[:n2], err)
			}
			if err := <-blockedDone; err != nil {
				t.Fatalf("blocked write failed after read drained buffer: %v", err)
			}
		})
	})
}

// Item 2: IPv4 broadcast & multicast from an IPv4-only host's wildcard UDP
// socket must not fail with ENETUNREACH when zero-IP or default-host listeners
// bind ":port".
func TestIPv4BroadcastAndMulticastWildcardWithZeroIPAndDefaultHost(t *testing.T) {
	t.Run("broadcast_with_zero_ip_host", func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		senderHost := n.NewHost("10.0.0.1")
		zeroIPHost := n.NewHost()

		senderEP := senderHost.MustListenPacket("udp", ":9000")
		defer senderEP.Close()
		zeroEP := zeroIPHost.MustListenPacket("udp", ":9000")
		defer zeroEP.Close()

		dst := &net.UDPAddr{IP: net.IPv4(255, 255, 255, 255), Port: 9000}
		if _, err := senderEP.WriteTo([]byte("hello"), dst); err != nil {
			t.Fatalf("WriteTo broadcast failed: %v", err)
		}
		var buf [16]byte
		rn, from, ok := zeroEP.TryReadFrom(buf[:])
		if !ok || string(buf[:rn]) != "hello" {
			t.Fatalf("zeroEP.TryReadFrom = (%q, %v, %v), want (\"hello\", ..., true)", buf[:rn], from, ok)
		}
	})

	t.Run("broadcast_with_default_host_listener", func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		senderHost := n.NewHost("10.0.0.1")
		senderEP := senderHost.MustListenPacket("udp", ":9001")
		defer senderEP.Close()
		defEP := n.MustListenPacket("udp", ":9001")
		defer defEP.Close()

		dst := &net.UDPAddr{IP: net.IPv4(255, 255, 255, 255), Port: 9001}
		if _, err := senderEP.WriteTo([]byte("hello"), dst); err != nil {
			t.Fatalf("WriteTo broadcast failed: %v", err)
		}
		var buf [16]byte
		rn, from, ok := defEP.TryReadFrom(buf[:])
		if !ok || string(buf[:rn]) != "hello" {
			t.Fatalf("defEP.TryReadFrom = (%q, %v, %v), want (\"hello\", ..., true)", buf[:rn], from, ok)
		}
	})

	t.Run("multicast_with_zero_ip_host", func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		mcast := netip.MustParseAddr("224.0.0.251")
		senderHost := n.NewHost("10.0.0.1")
		zeroIPHost := n.NewHost()
		if err := zeroIPHost.JoinGroup(mcast); err != nil {
			t.Fatalf("JoinGroup: %v", err)
		}

		senderEP := senderHost.MustListenPacket("udp", ":5353")
		defer senderEP.Close()
		zeroEP := zeroIPHost.MustListenPacket("udp", ":5353")
		defer zeroEP.Close()

		dst := &net.UDPAddr{IP: net.IPv4(224, 0, 0, 251), Port: 5353}
		if _, err := senderEP.WriteTo([]byte("mdns"), dst); err != nil {
			t.Fatalf("WriteTo multicast failed: %v", err)
		}
		var buf [16]byte
		rn, from, ok := zeroEP.TryReadFrom(buf[:])
		if !ok || string(buf[:rn]) != "mdns" {
			t.Fatalf("zeroEP.TryReadFrom = (%q, %v, %v), want (\"mdns\", ..., true)", buf[:rn], from, ok)
		}
	})
}

// Item 3: Recovered panics in PlanChunk or MaxReadSegment must release
// StreamConn direction gates, writer lock, and write buffer reservations.
func TestStreamConnCallbackPanicReleasesLocks(t *testing.T) {
	t.Run("PlanChunkPanicReleasesGateWriterAndReservation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair(wiretest.WithReadBuffer(wiretest.BufferBytes(4)))
			defer srv.Close()
			defer cli.Close()

			var shouldPanic atomic.Bool
			shouldPanic.Store(true)
			cli.SetOutboundPolicy(v4FuncOutboundPolicy{
				plan: func(now time.Time, chunk []byte) wiretest.ChunkPlan {
					if shouldPanic.Swap(false) {
						panic("transient policy panic")
					}
					return wiretest.ChunkPlan{Size: len(chunk), DeliverAt: now}
				},
			})

			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				_, _ = cli.Write([]byte("1234"))
			}()
			if !panicked {
				t.Fatal("expected PlanChunk panic")
			}

			// All 4 bytes of finite buffer capacity must be released so a fresh
			// 4-byte Write succeeds immediately without blocking.
			if n, err := cli.Write([]byte("abcd")); err != nil || n != 4 {
				t.Fatalf("subsequent Write = (%d, %v), want (4, nil)", n, err)
			}
			var buf [4]byte
			if n, err := srv.Read(buf[:]); err != nil || string(buf[:n]) != "abcd" {
				t.Fatalf("srv.Read = (%q, %v), want (\"abcd\", nil)", buf[:n], err)
			}
		})
	})

	t.Run("MaxReadSegmentPanicReleasesInboundGate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			var shouldPanic atomic.Bool
			shouldPanic.Store(true)
			cli.SetOutboundPolicy(&v4DynSegmentPolicy{
				plan: func(now time.Time, chunk []byte) wiretest.ChunkPlan {
					return wiretest.ChunkPlan{Size: len(chunk), DeliverAt: now}
				},
				maxReadFn: func() int {
					if shouldPanic.Swap(false) {
						panic("transient segmenter panic")
					}
					return 4
				},
			})
			if _, err := cli.Write([]byte("abcdefgh")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}

			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				var buf [8]byte
				_, _ = srv.Read(buf[:])
			}()
			if !panicked {
				t.Fatal("expected MaxReadSegment panic")
			}

			var buf [8]byte
			n, err := srv.Read(buf[:])
			if err != nil || string(buf[:n]) != "abcd" {
				t.Fatalf("subsequent srv.Read = (%q, %v), want (\"abcd\", nil)", buf[:n], err)
			}
		})
	})
}

// Item 4: PartitionHalves, PartitionBridge, and PartitionMajoritiesRing must
// panic on cross-axis overlapping selectors (e.g., 10.0.0.1:0 vs 0.0.0.0:5000).
func TestPartitionHelpersCrossAxisOverlapPanics(t *testing.T) {
	cases := []struct {
		name string
		fn   func(n *wiretest.Net)
	}{
		{
			name: "PartitionHalves_v4",
			fn: func(n *wiretest.Net) {
				n.PartitionHalves(
					[]net.Addr{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 0}},
					[]net.Addr{&net.TCPAddr{IP: net.IPv4zero, Port: 5000}},
				)
			},
		},
		{
			name: "PartitionHalves_v4_reversed",
			fn: func(n *wiretest.Net) {
				n.PartitionHalves(
					[]net.Addr{&net.TCPAddr{IP: net.IPv4zero, Port: 5000}},
					[]net.Addr{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 0}},
				)
			},
		},
		{
			name: "PartitionHalves_v6",
			fn: func(n *wiretest.Net) {
				n.PartitionHalves(
					[]net.Addr{&net.TCPAddr{IP: net.ParseIP("fd00::1"), Port: 0}},
					[]net.Addr{&net.TCPAddr{IP: net.IPv6unspecified, Port: 5000}},
				)
			},
		},
		{
			name: "PartitionBridge_v4",
			fn: func(n *wiretest.Net) {
				n.PartitionBridge(
					&net.TCPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 0},
					[]net.Addr{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 0}},
					[]net.Addr{&net.TCPAddr{IP: net.IPv4zero, Port: 5000}},
				)
			},
		},
		{
			name: "PartitionBridge_v6_with_bridge",
			fn: func(n *wiretest.Net) {
				n.PartitionBridge(
					&net.TCPAddr{IP: net.IPv6unspecified, Port: 5000},
					[]net.Addr{&net.TCPAddr{IP: net.ParseIP("fd00::1"), Port: 0}},
					[]net.Addr{&net.TCPAddr{IP: net.ParseIP("fd00::2"), Port: 6000}},
				)
			},
		},
		{
			name: "PartitionMajoritiesRing_v4",
			fn: func(n *wiretest.Net) {
				n.PartitionMajoritiesRing(
					&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 0},
					&net.TCPAddr{IP: net.IPv4zero, Port: 5000},
					&net.TCPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 6000},
				)
			},
		},
		{
			name: "PartitionMajoritiesRing_v6",
			fn: func(n *wiretest.Net) {
				n.PartitionMajoritiesRing(
					&net.TCPAddr{IP: net.ParseIP("fd00::1"), Port: 0},
					&net.TCPAddr{IP: net.IPv6unspecified, Port: 5000},
					&net.TCPAddr{IP: net.ParseIP("fd00::2"), Port: 6000},
				)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := wiretest.NewNet(1)
			defer n.Close()
			var recovered any
			func() {
				defer func() {
					recovered = recover()
				}()
				tc.fn(n)
			}()
			if recovered == nil {
				t.Fatalf("%s did not panic on cross-axis overlapping selectors", tc.name)
			}
			if msg := fmt.Sprint(recovered); !strings.Contains(msg, "has overlapping addresses") {
				t.Fatalf("%s panic = %q, want substring %q", tc.name, msg, "has overlapping addresses")
			}
		})
	}

	t.Run("disjoint_selectors_allowed", func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()
		n.PartitionHalves(
			[]net.Addr{&net.TCPAddr{IP: net.IPv4zero, Port: 5000}},
			[]net.Addr{&net.TCPAddr{IP: net.IPv4zero, Port: 6000}},
		)
		n.PartitionHalves(
			[]net.Addr{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 0}},
			[]net.Addr{&net.TCPAddr{IP: net.IPv6unspecified, Port: 5000}},
		)
	})
}

// Item 5: StreamStats.SegmentedConns and DelayedConns count whenever c2s uses
// the built-in default policy with segmentation/delay, even with link overrides.
func TestStreamStatsCountsSegmentedAndDelayedWithLinkOverride(t *testing.T) {
	t.Run("LinkOverrideOnClientToServer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(604)
			defer vnet.Close()

			srv := vnet.NewHost("10.63.0.1")
			cli := vnet.NewHost("10.63.0.2")
			ln := srv.MustListen("tcp", "10.63.0.1:8080")
			defer ln.Close()

			vnet.SetLinkStreamConfig(cli.Addr(), srv.Addr(), wiretest.StreamConfig{
				MinDelay:   10 * time.Millisecond,
				MinSegment: 8,
			})

			c, err := cli.DialStreamContext(t.Context(), "tcp", "10.63.0.1:8080")
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			s, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("accept: %v", err)
			}
			_ = c.Close()
			_ = s.Close()

			if st := vnet.StreamStats(); st.DelayedConns != 1 || st.SegmentedConns != 1 {
				t.Fatalf("Net.StreamStats = %+v, want DelayedConns=1 SegmentedConns=1", st)
			}
			if st := ln.Stats(); st.DelayedConns != 1 || st.SegmentedConns != 1 {
				t.Fatalf("StreamListener.Stats = %+v, want DelayedConns=1 SegmentedConns=1", st)
			}
		})
	})

	t.Run("SwitchDefaultWithReverseOnlyLinkOverride", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(605)
			defer vnet.Close()

			srv := vnet.NewHost("10.64.0.1")
			cli := vnet.NewHost("10.64.0.2")
			ln := srv.MustListen("tcp", "10.64.0.1:8080")
			defer ln.Close()

			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:   10 * time.Millisecond,
				MinSegment: 8,
			})
			vnet.SetLinkStreamConfig(srv.Addr(), cli.Addr(), wiretest.StreamConfig{
				BlackholeTimeout: time.Second,
			})

			c, err := cli.DialStreamContext(t.Context(), "tcp", "10.64.0.1:8080")
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			s, err := ln.AcceptStream()
			if err != nil {
				t.Fatalf("accept: %v", err)
			}
			_ = c.Close()
			_ = s.Close()

			if st := vnet.StreamStats(); st.DelayedConns != 1 || st.SegmentedConns != 1 {
				t.Fatalf("Net.StreamStats = %+v, want DelayedConns=1 SegmentedConns=1", st)
			}
			if st := ln.Stats(); st.DelayedConns != 1 || st.SegmentedConns != 1 {
				t.Fatalf("StreamListener.Stats = %+v, want DelayedConns=1 SegmentedConns=1", st)
			}
		})
	})
}

// Item 6: HealReset triggers when a one-way partition is upgraded to
// bidirectional while the newly blocked direction has delayed bytes in flight.
func TestHealResetOneWayToBidirectionalUpgrade(t *testing.T) {
	t.Run("a_to_b_then_b_to_a_with_s2c_inflight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := wiretest.NewNet(1)
			defer n.Close()

			n.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:  100 * time.Millisecond,
				HealReset: true,
			})

			a := n.NewHost("10.0.0.1")
			b := n.NewHost("10.0.0.2")
			ln := b.MustListen("tcp", "10.0.0.2:8080")
			defer ln.Close()

			cli, err := a.Dial("tcp", "10.0.0.2:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			n.SetPartition(a.Addr(), b.Addr(), true)
			if _, err := srv.Write([]byte("inflight-b-to-a")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}
			n.SetPartition(b.Addr(), a.Addr(), true)
			n.HealAll()

			buf := make([]byte, 32)
			_, rerr := cli.Read(buf)
			if !errors.Is(rerr, syscall.ECONNRESET) {
				t.Fatalf("cli.Read err = %v, want ECONNRESET", rerr)
			}
		})
	})

	t.Run("b_to_a_then_a_to_b_with_c2s_inflight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := wiretest.NewNet(2)
			defer n.Close()

			n.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:  100 * time.Millisecond,
				HealReset: true,
			})

			a := n.NewHost("10.0.0.1")
			b := n.NewHost("10.0.0.2")
			ln := b.MustListen("tcp", "10.0.0.2:8080")
			defer ln.Close()

			cli, err := a.Dial("tcp", "10.0.0.2:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()

			n.SetPartition(b.Addr(), a.Addr(), true)
			if _, err := cli.Write([]byte("inflight-a-to-b")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			n.SetPartition(a.Addr(), b.Addr(), true)
			n.HealAll()

			buf := make([]byte, 32)
			_, rerr := srv.Read(buf)
			if !errors.Is(rerr, syscall.ECONNRESET) {
				t.Fatalf("srv.Read err = %v, want ECONNRESET", rerr)
			}
		})
	})
}

// Item 7: Subnet broadcast with zero listeners must not fall through to unicast
// or invoke PostFanout with the broadcast address.
func TestSubnetBroadcastZeroListenersNoUnicastFallthrough(t *testing.T) {
	vnet := wiretest.NewNet(606)
	defer vnet.Close()

	h1 := vnet.NewHost("10.65.0.1/24")
	p1 := h1.MustListenPacket("udp4", ":5000")
	defer p1.Close()

	var postTo []netip.AddrPort
	rm := vnet.AddPacketPolicy(v4FuncPacketPolicy{
		post: func(info wiretest.PacketInfo) (wiretest.PacketAction, bool) {
			postTo = append(postTo, info.To)
			return wiretest.PacketAction{}, false
		},
	})
	defer rm()

	if _, err := p1.WriteTo([]byte("limited"), &net.UDPAddr{IP: net.IPv4bcast, Port: 5000}); err != nil {
		t.Fatalf("limited broadcast WriteTo: %v", err)
	}
	if _, err := p1.WriteTo([]byte("subnet"), &net.UDPAddr{IP: net.ParseIP("10.65.0.255"), Port: 5000}); err != nil {
		t.Fatalf("subnet broadcast WriteTo: %v", err)
	}
	if len(postTo) != 0 {
		t.Fatalf("PostFanout called for broadcast with 0 listeners: %v", postTo)
	}
	if st := vnet.PacketStats(); st.Sent != 0 {
		t.Fatalf("PacketStats.Sent = %d, want 0", st.Sent)
	}
}

// Item 8: Net.NewHost panics on conflicting CIDR prefixes for the same IP in a
// single call, while deduplicating identical prefixes cleanly.
func TestNewHostConflictingPrefixesInSameCall(t *testing.T) {
	conflictCases := []struct {
		name  string
		addrs []string
	}{
		{"different_cidrs", []string{"10.60.0.1/24", "10.60.0.1/16"}},
		{"bare_and_cidr", []string{"10.60.0.1", "10.60.0.1/24"}},
		{"v4mapped_and_cidr", []string{"::ffff:10.60.0.1/112", "10.60.0.1/24"}},
	}
	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			vnet := wiretest.NewNet(601)
			defer vnet.Close()
			var recovered any
			func() {
				defer func() {
					recovered = recover()
				}()
				_ = vnet.NewHost(tc.addrs...)
			}()
			if recovered == nil {
				t.Fatalf("NewHost(%v) did not panic on conflicting prefixes", tc.addrs)
			}
			if msg := fmt.Sprint(recovered); !strings.Contains(msg, "conflicting prefixes") {
				t.Fatalf("NewHost(%v) panic = %q, want substring %q", tc.addrs, msg, "conflicting prefixes")
			}
		})
	}

	t.Run("identical_prefixes_deduplicated", func(t *testing.T) {
		vnet := wiretest.NewNet(601)
		defer vnet.Close()
		h1 := vnet.NewHost("10.60.0.1/24", "10.60.0.1/24")
		if len(h1.Prefixes()) != 1 || h1.Prefixes()[0] != netip.MustParsePrefix("10.60.0.1/24") {
			t.Fatalf("h1.Prefixes() = %v, want [10.60.0.1/24]", h1.Prefixes())
		}
		h2 := vnet.NewHost("10.60.0.2", "10.60.0.2/32")
		if len(h2.Prefixes()) != 1 || h2.Prefixes()[0] != netip.MustParsePrefix("10.60.0.2/32") {
			t.Fatalf("h2.Prefixes() = %v, want [10.60.0.2/32]", h2.Prefixes())
		}
	})
}

// Item 9 & Item 10: Trace consistency for duplicated+held and partitioned UDP packets.
func TestPacketTraceConsistency(t *testing.T) {
	t.Run("DuplicatedHeldEmitsSecondTracePacketHeld", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := wiretest.NewNet(609)
			defer n.Close()

			tb := wiretest.NewTraceBuffer(64)
			defer n.AddObserver(tb)()

			a := n.NewHost("10.0.0.1")
			b := n.NewHost("10.0.0.2")
			epA := a.MustListenPacket("udp", "10.0.0.1:7000")
			defer epA.Close()
			epB := b.MustListenPacket("udp", "10.0.0.2:7001")
			defer epB.Close()

			n.SetPacketConfig(wiretest.PacketConfig{DupRate: 1.0})
			n.Hold(a.Addr(), b.Addr())

			if _, err := epA.WriteTo([]byte("dup"), epB.LocalAddr()); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			released := n.ReleaseAll()
			if released != 2 {
				t.Fatalf("ReleaseAll = %d, want 2", released)
			}

			var heldEvs, relEvs int
			for _, ev := range tb.Events() {
				switch ev.Kind {
				case wiretest.TracePacketHeld:
					heldEvs++
				case wiretest.TracePacketReleased:
					relEvs++
				}
			}
			if st := n.PacketStats(); st.Held != 2 || heldEvs != 2 || relEvs != 2 {
				t.Fatalf("Held=%d TracePacketHeld=%d TracePacketReleased=%d, all want 2", st.Held, heldEvs, relEvs)
			}
		})
	})

	t.Run("PartitionedPrePostFanoutEmitsTracePacketSent", func(t *testing.T) {
		vnet := wiretest.NewNet(608)
		defer vnet.Close()
		tb := wiretest.NewTraceBuffer(32)
		defer vnet.AddObserver(tb)()

		a := vnet.MustListenPacket("udp", "10.67.0.1:9000")
		defer a.Close()
		b := vnet.MustListenPacket("udp", "10.67.0.2:9000")
		defer b.Close()

		vnet.SetPartition(a.LocalAddr(), b.LocalAddr(), true)
		tb.Reset()

		if _, err := a.WriteTo([]byte("part"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		var sentEvs, partEvs int
		for _, ev := range tb.Events() {
			switch ev.Kind {
			case wiretest.TracePacketSent:
				sentEvs++
			case wiretest.TracePacketPartitioned:
				partEvs++
			}
		}
		if st := vnet.PacketStats(); st.Sent != 1 || sentEvs != 1 || partEvs != 1 {
			t.Fatalf("Sent=%d TracePacketSent=%d TracePacketPartitioned=%d, all want 1", st.Sent, sentEvs, partEvs)
		}
	})

	t.Run("PartitionedDuringPostFanoutEmitsTracePacketSent", func(t *testing.T) {
		vnet := wiretest.NewNet(610)
		defer vnet.Close()
		tb := wiretest.NewTraceBuffer(32)
		defer vnet.AddObserver(tb)()

		a := vnet.MustListenPacket("udp", "10.67.1.1:9000")
		defer a.Close()
		b := vnet.MustListenPacket("udp", "10.67.1.2:9000")
		defer b.Close()

		rm := vnet.AddPacketPolicy(v4FuncPacketPolicy{
			post: func(wiretest.PacketInfo) (wiretest.PacketAction, bool) {
				vnet.SetPartition(a.LocalAddr(), b.LocalAddr(), true)
				return wiretest.PacketAction{}, false
			},
		})
		defer rm()
		tb.Reset()

		if _, err := a.WriteTo([]byte("part-post"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		var sentEvs, partEvs int
		for _, ev := range tb.Events() {
			switch ev.Kind {
			case wiretest.TracePacketSent:
				sentEvs++
			case wiretest.TracePacketPartitioned:
				partEvs++
			}
		}
		if st := vnet.PacketStats(); st.Sent != 1 || sentEvs != 1 || partEvs != 1 {
			t.Fatalf("Sent=%d TracePacketSent=%d TracePacketPartitioned=%d, all want 1", st.Sent, sentEvs, partEvs)
		}
	})
}

// Item 11: Net.Rejoin(0.0.0.0) and Net.Rejoin([::]) respect Rejoin's exact-match
// contract and must not lift Host.Isolate() on zero-IP or explicit-IP hosts.
func TestRejoinWildcardDoesNotLiftHostIsolate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		srvHost := n.NewHost("10.0.0.1")
		zeroHost := n.NewHost()
		explicitHost := n.NewHost("10.0.0.2")
		ln := srvHost.MustListen("tcp", "10.0.0.1:8080")
		defer ln.Close()

		zeroHost.Isolate()
		explicitHost.Isolate()

		n.Rejoin(&net.TCPAddr{IP: net.IPv4zero, Port: 0})
		n.Rejoin(&net.TCPAddr{IP: net.IPv6unspecified, Port: 0})

		ctx1, cancel1 := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel1()
		if c, err := zeroHost.DialContext(ctx1, "tcp", "10.0.0.1:8080"); err == nil {
			_ = c.Close()
			t.Fatal("Net.Rejoin(0.0.0.0/[::]) unexpectedly lifted Host.Isolate() on zero-IP host")
		}

		ctx2, cancel2 := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel2()
		if c, err := explicitHost.DialContext(ctx2, "tcp", "10.0.0.1:8080"); err == nil {
			_ = c.Close()
			t.Fatal("Net.Rejoin(0.0.0.0/[::]) unexpectedly lifted Host.Isolate() on explicit-IP host")
		}

		// Exact IP selector on explicitHost and Host.Rejoin on zeroHost must lift isolation.
		n.Rejoin(explicitHost.Addr())
		cExp, err := explicitHost.DialContext(t.Context(), "tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("explicitHost dial after exact Net.Rejoin failed: %v", err)
		}
		sExp, err := ln.Accept()
		if err != nil {
			t.Fatalf("accept explicitHost: %v", err)
		}
		_ = cExp.Close()
		_ = sExp.Close()

		zeroHost.Rejoin()
		cZero, err := zeroHost.DialContext(t.Context(), "tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("zeroHost dial after Host.Rejoin failed: %v", err)
		}
		sZero, err := ln.Accept()
		if err != nil {
			t.Fatalf("accept zeroHost: %v", err)
		}
		_ = cZero.Close()
		_ = sZero.Close()

		// Coverage-based Net.Heal(0.0.0.0:0) still heals covered isolated hosts.
		zeroHost.Isolate()
		n.Heal(&net.TCPAddr{IP: net.IPv4zero, Port: 0})
		cHeal, err := zeroHost.DialContext(t.Context(), "tcp", "10.0.0.1:8080")
		if err != nil {
			t.Fatalf("zeroHost dial after Net.Heal(0.0.0.0:0) failed: %v", err)
		}
		sHeal, err := ln.Accept()
		if err != nil {
			t.Fatalf("accept healed zeroHost: %v", err)
		}
		_ = cHeal.Close()
		_ = sHeal.Close()
	})
}

// Item 12: PacketEndpoint.WriteTo with &net.UDPAddr{IP: nil, Port: port} must
// return an error instead of routing to self.
func TestPacketEndpointWriteToNilUDPAddrIPRejected(t *testing.T) {
	vnet := wiretest.NewNet(607)
	defer vnet.Close()

	h1 := vnet.NewHost("10.66.0.1")
	p1 := h1.MustListenPacket("udp4", ":9000")
	defer p1.Close()

	for _, addr := range []net.Addr{
		&net.UDPAddr{IP: nil, Port: 9000},
		&net.UDPAddr{IP: net.IP{}, Port: 9000},
		(*net.UDPAddr)(nil),
	} {
		n, err := p1.WriteTo([]byte("oops"), addr)
		if n != 0 || !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("WriteTo(%#v) = (%d, %v), want (0, EINVAL)", addr, n, err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("WriteTo(%#v) err type = %T, want *net.OpError", addr, err)
		}
		var buf [16]byte
		if rn, from, ok := p1.TryReadFrom(buf[:]); ok {
			t.Fatalf("WriteTo(%#v) delivered %q from %v to self", addr, buf[:rn], from)
		}
	}

	if err := p1.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if _, err := p1.WriteTo([]byte("oops"), &net.UDPAddr{IP: nil, Port: 9000}); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expired deadline WriteTo err = %v, want os.ErrDeadlineExceeded", err)
	}

	if err := p1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := p1.WriteTo([]byte("oops"), &net.UDPAddr{IP: nil, Port: 9000}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed WriteTo err = %v, want net.ErrClosed", err)
	}
}

// Item 13: FaultConn.Reset() returns errors.ErrUnsupported even after Close()
// when the underlying conn does not support Reset or SetLinger.
func TestFaultConnResetAfterCloseOnUnsupportedConn(t *testing.T) {
	p1, p2 := net.Pipe()
	defer p1.Close()

	fc := wiretest.WrapConn(p2, wiretest.StreamFault{})
	if err := fc.Reset(); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Reset before Close = %v, want errors.ErrUnsupported", err)
	}
	if err := fc.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := fc.Reset(); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Reset after Close = %v, want errors.ErrUnsupported", err)
	}
}

// Item 14: PipeListener.Dial / DialContext rejects opposite address family on
// explicit IPv4 and IPv6 listeners with EAFNOSUPPORT.
func TestPipeListenerDialOppositeAddressFamilyRejected(t *testing.T) {
	t.Run("explicit_ipv4_rejects_tcp6", func(t *testing.T) {
		ln := wiretest.NewPipeListener(wiretest.WithAddr(&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 8080}))
		defer ln.Close()

		_, err := ln.Dial("tcp6", ln.Addr().String())
		if !errors.Is(err, syscall.EAFNOSUPPORT) {
			t.Fatalf("Dial(tcp6) on explicit IPv4 listener = %v, want EAFNOSUPPORT", err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("err type = %T, want *net.OpError", err)
		}

		// Matching families succeed.
		for _, network := range []string{"", "pipe", "tcp", "tcp4"} {
			srvCh := make(chan net.Conn, 1)
			go func() {
				c, _ := ln.Accept()
				srvCh <- c
			}()
			c, err := ln.DialContext(t.Context(), network, ln.Addr().String())
			if err != nil {
				t.Fatalf("DialContext(%q) failed: %v", network, err)
			}
			s := <-srvCh
			_ = c.Close()
			_ = s.Close()
		}
	})

	t.Run("explicit_ipv6_rejects_tcp4", func(t *testing.T) {
		ln := wiretest.NewPipeListener(wiretest.WithAddr(&net.TCPAddr{IP: net.ParseIP("fd00::1"), Port: 8443}))
		defer ln.Close()

		_, err := ln.DialContext(t.Context(), "tcp4", ln.Addr().String())
		if !errors.Is(err, syscall.EAFNOSUPPORT) {
			t.Fatalf("DialContext(tcp4) on explicit IPv6 listener = %v, want EAFNOSUPPORT", err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("err type = %T, want *net.OpError", err)
		}

		// Matching families succeed.
		for _, network := range []string{"", "pipe", "tcp", "tcp6"} {
			srvCh := make(chan net.Conn, 1)
			go func() {
				c, _ := ln.Accept()
				srvCh <- c
			}()
			c, err := ln.DialContext(t.Context(), network, ln.Addr().String())
			if err != nil {
				t.Fatalf("DialContext(%q) failed: %v", network, err)
			}
			s := <-srvCh
			_ = c.Close()
			_ = s.Close()
		}
	})

	t.Run("ipv4_wildcard_rejects_tcp6", func(t *testing.T) {
		ln := wiretest.NewPipeListener(wiretest.WithAddr(&net.TCPAddr{IP: net.IPv4zero, Port: 8080}))
		defer ln.Close()

		_, err := ln.Dial("tcp6", ln.Addr().String())
		if !errors.Is(err, syscall.EAFNOSUPPORT) {
			t.Fatalf("Dial(tcp6) on 0.0.0.0 listener = %v, want EAFNOSUPPORT", err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("err type = %T, want *net.OpError", err)
		}

		// Empty-IP and [::] listeners still support both tcp4 and tcp6.
		for _, addr := range []*net.TCPAddr{
			{Port: 8081},
			{IP: net.IPv6unspecified, Port: 8082},
		} {
			dual := wiretest.NewPipeListener(wiretest.WithAddr(addr))
			for _, network := range []string{"tcp4", "tcp6"} {
				srvCh := make(chan net.Conn, 1)
				go func() {
					c, _ := dual.Accept()
					srvCh <- c
				}()
				c, err := dual.DialContext(t.Context(), network, dual.Addr().String())
				if err != nil {
					dual.Close()
					t.Fatalf("DialContext(%q) on %v failed: %v", network, addr, err)
				}
				s := <-srvCh
				_ = c.Close()
				_ = s.Close()
			}
			_ = dual.Close()
		}
	})
}
