package wiretest_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestNetMultiClientUDPRoutingAndDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(42)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 5 * time.Millisecond,
		})

		srv := vnet.MustListenPacket("udp", "127.0.0.1:9000")
		cli1, err := vnet.Dial("udp", "127.0.0.1:9000")
		if err != nil {
			t.Fatalf("Dial cli1: %v", err)
		}
		defer cli1.Close()

		cli2, err := vnet.Dial("udp", "127.0.0.1:9000")
		if err != nil {
			t.Fatalf("Dial cli2: %v", err)
		}
		defer cli2.Close()

		rogue := vnet.MustListenPacket("udp", "127.0.0.1:9999")

		if srv.RemoteAddr() != nil {
			t.Fatalf("unconnected RemoteAddr = %v, want nil", srv.RemoteAddr())
		}
		if _, err := srv.Write([]byte("nope")); !errors.Is(err, syscall.EDESTADDRREQ) {
			t.Fatalf("unconnected Write err = %v, want EDESTADDRREQ", err)
		}
		if cli1.RemoteAddr().String() != "127.0.0.1:9000" {
			t.Fatalf("connected RemoteAddr = %v, want 127.0.0.1:9000", cli1.RemoteAddr())
		}
		if cli1.LocalAddr().String() == cli2.LocalAddr().String() {
			t.Fatalf("ephemeral UDP ports collided: %v", cli1.LocalAddr())
		}

		start := time.Now()
		if _, err := cli1.Write([]byte("from-cli1")); err != nil {
			t.Fatalf("cli1 Write: %v", err)
		}
		if _, err := cli2.Write([]byte("from-cli2")); err != nil {
			t.Fatalf("cli2 Write: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("Write advanced virtual clock by %v, want 0", elapsed)
		}

		buf := make([]byte, 64)
		got := make(map[string]net.Addr)
		for range 2 {
			n, from, err := srv.ReadFrom(buf)
			if err != nil {
				t.Fatalf("srv ReadFrom: %v", err)
			}
			got[string(buf[:n])] = from
		}
		if elapsed := time.Since(start); elapsed != 5*time.Millisecond {
			t.Fatalf("ReadFrom elapsed = %v, want 5ms", elapsed)
		}
		if got["from-cli1"].String() != cli1.LocalAddr().String() {
			t.Fatalf("cli1 source = %v, want %v", got["from-cli1"], cli1.LocalAddr())
		}
		if got["from-cli2"].String() != cli2.LocalAddr().String() {
			t.Fatalf("cli2 source = %v, want %v", got["from-cli2"], cli2.LocalAddr())
		}

		if _, err := rogue.WriteTo([]byte("spoof"), cli1.LocalAddr()); err != nil {
			t.Fatalf("rogue WriteTo: %v", err)
		}
		if _, err := srv.WriteTo([]byte("reply-1"), got["from-cli1"]); err != nil {
			t.Fatalf("srv WriteTo cli1: %v", err)
		}
		if _, err := srv.WriteTo([]byte("reply-2"), got["from-cli2"]); err != nil {
			t.Fatalf("srv WriteTo cli2: %v", err)
		}

		n1, err := cli1.Read(buf)
		if err != nil || string(buf[:n1]) != "reply-1" {
			t.Fatalf("cli1 Read = (%q, %v), want reply-1", buf[:n1], err)
		}
		n2, err := cli2.Read(buf)
		if err != nil || string(buf[:n2]) != "reply-2" {
			t.Fatalf("cli2 Read = (%q, %v), want reply-2", buf[:n2], err)
		}

		oldAddr := cli1.LocalAddr().String()
		if err := cli1.Close(); err != nil {
			t.Fatalf("cli1.Close: %v", err)
		}
		rebound, err := vnet.ListenPacket("udp", oldAddr)
		if err != nil {
			t.Fatalf("rebind closed UDP ephemeral %s: %v", oldAddr, err)
		}
		_ = rebound.Close()
	})
}

func TestNetConnectedUDPRejectsWriteTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srv := vnet.MustListenPacket("udp", "10.0.0.1:53")
		other := vnet.MustListenPacket("udp", "10.0.0.2:53")
		conn, err := vnet.Dial("udp", "10.0.0.1:53")
		if err != nil {
			t.Fatal(err)
		}
		cli := conn.(*wiretest.PacketEndpoint)

		for _, dst := range []net.Addr{other.LocalAddr(), srv.LocalAddr()} {
			n, err := cli.WriteTo([]byte("wrong"), dst)
			var opErr *net.OpError
			if n != 0 || !errors.Is(err, net.ErrWriteToConnected) || !errors.As(err, &opErr) || opErr.Op != "write" {
				t.Errorf("connected WriteTo(%v) = (%d, %v), want a write OpError wrapping net.ErrWriteToConnected", dst, n, err)
			}
		}
		if got := vnet.PacketStats().Sent; got != 0 {
			t.Errorf("rejected WriteTo calls sent %d datagrams", got)
		}

		if _, err := cli.Write([]byte("ping")); err != nil {
			t.Fatalf("connected Write: %v", err)
		}
		buf := make([]byte, 8)
		n, from, ok := srv.TryReadFrom(buf)
		if !ok || string(buf[:n]) != "ping" {
			t.Fatalf("server got (%q, %v), want ping", buf[:n], ok)
		}
		if _, err := srv.WriteTo([]byte("pong"), from); err != nil {
			t.Fatalf("unconnected WriteTo: %v", err)
		}
		if n, err := cli.Read(buf); err != nil || string(buf[:n]) != "pong" {
			t.Fatalf("client Read = (%q, %v), want pong", buf[:n], err)
		}
	})
}

func TestNetDelayedDeliveryWakesBlockedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(34)
		defer vnet.Close()
		const delay = 10 * time.Millisecond
		vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: delay, MaxDelay: delay, QueueCap: 1})
		a := vnet.MustListenPacket("udp", "127.0.0.1:10001")
		b := vnet.MustListenPacket("udp", "127.0.0.1:10002")
		// A missed wake will return at the deadline instead of delivery.
		start := time.Now()
		if err := b.SetReadDeadline(start.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			var buf [1]byte
			_, _, err := b.ReadFrom(buf[:])
			done <- err
		}()
		synctest.Wait()
		// Both packets are due in one flush. The blocked reader cannot
		// drain the first one until the scheduler releases Net.mu.
		for range 2 {
			if _, err := a.WriteTo([]byte{1}, b.LocalAddr()); err != nil {
				t.Fatal(err)
			}
		}
		if err := <-done; err != nil || time.Since(start) != delay {
			t.Fatalf("ReadFrom returned %v at %v, want success at %v", err, time.Since(start), delay)
		}
		stats := vnet.PacketStats()
		if vnet.InFlightPackets() != 0 || stats.Delivered != 1 || stats.QueueDropped != 1 {
			t.Fatalf("in flight=%d, stats=%+v, want one delivered and one queue drop", vnet.InFlightPackets(), stats)
		}
	})
}

func TestNetEarlierPacketPreemptsSchedulerTimer(t *testing.T) {
	for _, path := range []string{"WriteTo", "Release", "ReleaseAll"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(42)
				defer vnet.Close()
				sender := vnet.MustListenPacket("udp", "127.0.0.1:10001")
				receiver := vnet.MustListenPacket("udp", "127.0.0.1:10002")
				start := time.Now()
				if err := receiver.SetReadDeadline(start.Add(200 * time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				for _, ms := range []byte{100, 10} {
					delay := time.Duration(ms) * time.Millisecond
					vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: delay, MaxDelay: delay})
					if ms == 10 && path != "WriteTo" {
						vnet.Hold(sender.LocalAddr(), receiver.LocalAddr())
					}
					if _, err := sender.WriteTo([]byte{ms}, receiver.LocalAddr()); err != nil {
						t.Fatal(err)
					}
					if ms == 10 {
						switch path {
						case "Release":
							vnet.Release(sender.LocalAddr(), receiver.LocalAddr())
						case "ReleaseAll":
							vnet.ReleaseAll()
						}
					}
					// Let the scheduler arm its timer before inserting the earlier packet.
					synctest.Wait()
				}
				for _, ms := range []byte{10, 100} {
					var b [1]byte
					n, _, err := receiver.ReadFrom(b[:])
					elapsed := time.Since(start)
					if err != nil || n != 1 || b[0] != ms || elapsed != time.Duration(ms)*time.Millisecond {
						t.Fatalf("ReadFrom = (%d, %v, %v) at %v, want packet %d at %dms", n, b, err, elapsed, ms, ms)
					}
				}
			})
		})
	}
}

func TestNetGenuinePacketReordering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(20261218)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 2 * time.Millisecond,
			MaxDelay: 60 * time.Millisecond,
		})

		sender := vnet.MustListenPacket("udp", "127.0.0.1:10001")
		receiver := vnet.MustListenPacket("udp", "127.0.0.1:10002")

		const total = 32
		sendStart := time.Now()
		for i := range total {
			if _, err := sender.WriteTo([]byte{byte(i)}, receiver.LocalAddr()); err != nil {
				t.Fatalf("WriteTo[%d]: %v", i, err)
			}
		}
		if d := time.Since(sendStart); d != 0 {
			t.Fatalf("burst WriteTo advanced clock by %v, want 0", d)
		}
		if got := vnet.InFlightPackets(); got != total {
			t.Fatalf("InFlightPackets = %d, want %d", got, total)
		}

		var order []byte
		var prevTime time.Time
		buf := make([]byte, 8)
		for range total {
			n, _, err := receiver.ReadFrom(buf)
			if err != nil || n != 1 {
				t.Fatalf("ReadFrom = (%d, %v)", n, err)
			}
			now := time.Now()
			if now.Before(prevTime) {
				t.Fatalf("delivery timestamp went backwards: %v < %v", now, prevTime)
			}
			prevTime = now
			order = append(order, buf[0])
		}

		sawOutOfOrder := false
		for i := 1; i < len(order); i++ {
			if order[i] < order[i-1] {
				sawOutOfOrder = true
				break
			}
		}
		st := vnet.PacketStats()
		if !sawOutOfOrder || st.Reordered == 0 {
			t.Fatalf("expected packet reordering, got order=%v stats=%+v", order, st)
		}
		if st.Sent != total || st.Delivered != total {
			t.Fatalf("Sent/Delivered = (%d, %d), want (%d, %d)", st.Sent, st.Delivered, total, total)
		}
	})
}

func TestNetPacketDuplicationTruncationAndOneBitCorruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(777)
		defer vnet.Close()
		cfg := wiretest.PacketConfig{
			MinDelay:    5 * time.Millisecond,
			MaxDelay:    15 * time.Millisecond,
			DupRate:     1.0,
			CorruptRate: 1.0,
		}
		vnet.SetPacketConfig(cfg)
		if vnet.PacketConfig() != cfg {
			t.Fatalf("PacketConfig = %+v, want %+v", vnet.PacketConfig(), cfg)
		}

		a := vnet.MustListenPacket("udp", "127.0.0.1:11001")
		b := vnet.MustListenPacket("udp", "127.0.0.1:11002")

		orig := bytes.Repeat([]byte{0x5A}, 24)
		if _, err := a.WriteTo(orig, b.LocalAddr()); err != nil {
			t.Fatal(err)
		}

		buf1 := make([]byte, 64)
		n1, _, err := b.ReadFrom(buf1)
		if err != nil || n1 != len(orig) {
			t.Fatalf("first copy = (%d, %v)", n1, err)
		}
		t1 := time.Now()

		buf2 := make([]byte, 64)
		n2, _, err := b.ReadFrom(buf2)
		if err != nil || n2 != len(orig) {
			t.Fatalf("duplicate copy = (%d, %v)", n2, err)
		}
		t2 := time.Now()
		if !t2.After(t1) {
			t.Fatalf("duplicate arrived at %v, want > %v", t2, t1)
		}
		if !bytes.Equal(buf1[:n1], buf2[:n2]) {
			t.Fatalf("duplicate payload differs from primary")
		}

		bitDiffs := 0
		for i := range orig {
			bitDiffs += bits.OnesCount8(orig[i] ^ buf1[i])
		}
		if bitDiffs != 1 {
			t.Fatalf("1-bit corruption produced %d bit flips, want 1", bitDiffs)
		}

		vnet.SetPacketConfig(wiretest.PacketConfig{
			TruncateRate: 1.0,
			MaxTruncate:  6,
		})
		if _, err := a.WriteTo(orig, b.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		n3, _, err := b.ReadFrom(buf1)
		if err != nil || n3 < 1 || n3 > 6 {
			t.Fatalf("truncated len = %d (err=%v), want in [1, 6]", n3, err)
		}

		if _, err := a.WriteTo([]byte{0xFF}, b.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		n4, _, err := b.ReadFrom(buf1)
		if err != nil || n4 != 0 {
			t.Fatalf("1-byte truncated len = %d (err=%v), want 0", n4, err)
		}

		st := vnet.PacketStats()
		if st.Duplicated != 1 || st.Corrupted != 1 || st.Truncated != 2 {
			t.Fatalf("unexpected fault stats: %+v", st)
		}
	})
}

func TestNetAsymmetricUDPPartitionAndHealAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(99)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 5 * time.Millisecond,
		})

		a := vnet.MustListenPacket("udp", "127.0.0.1:12001")
		b := vnet.MustListenPacket("udp", "127.0.0.1:12002")

		vnet.SetPartition(a.LocalAddr(), b.LocalAddr(), true)

		if _, err := a.WriteTo([]byte("blocked"), b.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		if _, err := b.WriteTo([]byte("reverse-ok"), a.LocalAddr()); err != nil {
			t.Fatal(err)
		}

		buf := make([]byte, 32)
		n, _, err := a.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "reverse-ok" {
			t.Fatalf("reverse path B->A failed: (%q, %v)", buf[:n], err)
		}

		_ = b.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		if _, _, err := b.ReadFrom(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("blocked A->B ReadFrom err = %v, want os.ErrDeadlineExceeded", err)
		}
		_ = b.SetReadDeadline(time.Time{})

		vnet.HealAll()
		if _, err := a.WriteTo([]byte("healed"), b.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		n, _, err = b.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "healed" {
			t.Fatalf("healed A->B failed: (%q, %v)", buf[:n], err)
		}
		if got := vnet.PacketStats().Partitioned; got != 1 {
			t.Fatalf("Partitioned = %d, want 1", got)
		}
	})
}

func TestNetPacketQueueOverflowAndShortenedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(88)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			QueueCap: 2,
		})

		a := vnet.MustListenPacket("udp", "127.0.0.1:14001")
		b := vnet.MustListenPacket("udp", "127.0.0.1:14002")

		for i := range 4 {
			if _, err := a.WriteTo([]byte{byte(i)}, b.LocalAddr()); err != nil {
				t.Fatal(err)
			}
		}
		st := vnet.PacketStats()
		if st.Delivered != 2 || st.QueueDropped != 2 || st.Dropped != 2 {
			t.Fatalf("QueueCap=2 stats = %+v, want Delivered=2 QueueDropped=2 Dropped=2", st)
		}

		buf := make([]byte, 8)
		n, from, ok := b.TryReadFrom(buf)
		if !ok || n != 1 || buf[0] != 0 || from.String() != a.LocalAddr().String() {
			t.Fatalf("TryReadFrom[0] = (%d, %v, %v, %v)", n, buf[:n], from, ok)
		}
		n, _, err := b.ReadFrom(buf)
		if err != nil || n != 1 || buf[0] != 1 {
			t.Fatalf("ReadFrom[1] = (%v, %v)", buf[:n], err)
		}
		if _, _, ok := b.TryReadFrom(buf); ok {
			t.Fatal("TryReadFrom on empty queue returned ok=true")
		}

		start := time.Now()
		_ = b.SetReadDeadline(start.Add(time.Hour))
		errCh := make(chan error, 1)
		go func() {
			_, _, err := b.ReadFrom(buf)
			errCh <- err
		}()
		synctest.Wait()
		time.Sleep(15 * time.Millisecond)
		_ = b.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
		if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("shortened deadline err = %v, want os.ErrDeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed != 20*time.Millisecond {
			t.Fatalf("shortened deadline elapsed = %v, want 20ms", elapsed)
		}
	})
}

func TestNetZeroVirtualTimeCloseAndLazyScheduler(t *testing.T) {
	t.Run("zero-delay and TCP-only spawn no scheduler goroutine", func(t *testing.T) {
		vnet := wiretest.NewNet(101)
		defer vnet.Close()

		epA := vnet.MustListenPacket("udp", "127.0.0.1:0")
		epB := vnet.MustListenPacket("udp", "127.0.0.1:0")
		ln := vnet.MustListen("tcp", "127.0.0.1:0")

		before := runtime.NumGoroutine()
		if _, err := epA.WriteTo([]byte("instant"), epB.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 16)
		if n, _, err := epB.ReadFrom(buf); err != nil || string(buf[:n]) != "instant" {
			t.Fatalf("ReadFrom = (%q, %v)", buf[:n], err)
		}
		vnet.Hold(epA.LocalAddr(), epB.LocalAddr())
		if _, err := epA.WriteTo([]byte("held"), epB.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		if released := vnet.ReleaseAll(); released != 1 {
			t.Fatalf("released = %d, want 1", released)
		}
		after := runtime.NumGoroutine()
		if after != before {
			t.Fatalf("zero-delay Net spawned goroutines: before=%d after=%d", before, after)
		}
		_ = ln.Close()
	})

	t.Run("1h in-flight packet cancels in 0 virtual time on Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1234)
			vnet.SetPacketConfig(wiretest.PacketConfig{
				MinDelay: time.Hour,
				MaxDelay: time.Hour,
				QueueCap: 2,
			})

			a := vnet.MustListenPacket("udp", "127.0.0.1:13001")
			b := vnet.MustListenPacket("udp", "127.0.0.1:13002")

			_ = a.SetWriteDeadline(time.Now().Add(-time.Millisecond))
			if _, err := a.WriteTo([]byte("expired"), b.LocalAddr()); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("expired WriteTo err = %v, want os.ErrDeadlineExceeded", err)
			}
			_ = a.SetDeadline(time.Time{})

			if _, err := a.WriteTo([]byte("long-flight"), b.LocalAddr()); err != nil {
				t.Fatal(err)
			}
			if got := vnet.InFlightPackets(); got != 1 {
				t.Fatalf("InFlightPackets = %d, want 1", got)
			}

			readErr := make(chan error, 1)
			go func() {
				var buf [16]byte
				_, _, err := b.ReadFrom(buf[:])
				readErr <- err
			}()
			synctest.Wait()

			closeStart := time.Now()
			if err := vnet.Close(); err != nil {
				t.Fatalf("vnet.Close: %v", err)
			}
			if err := vnet.Close(); err != nil {
				t.Fatalf("second vnet.Close: %v", err)
			}
			if d := time.Since(closeStart); d != 0 {
				t.Fatalf("vnet.Close waited %v for 1h in-flight timer, want 0", d)
			}
			if err := <-readErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("woken ReadFrom err = %v, want net.ErrClosed", err)
			}
		})
	})
}

func TestNetStreamListenerSegmentationResetAndPropagation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(555)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "127.0.0.1:7001")
		cfg := wiretest.StreamConfig{
			MinDelay:          2 * time.Millisecond,
			MaxDelay:          6 * time.Millisecond,
			MaxJitter:         4 * time.Millisecond,
			MinSegment:        3,
			MaxSegment:        7,
			DisconnectRate:    1.0,
			MinDisconnectByte: 12,
			MaxDisconnectByte: 16,
			ResetRate:         1.0,
		}
		vnet.SetStreamConfig(cfg)
		if vnet.StreamConfig() != cfg || ln.Config() != cfg {
			t.Fatalf("SetStreamConfig did not propagate to bound listener: got %+v", ln.Config())
		}

		srvDone := make(chan error, 1)
		var srvLocal, srvRemote net.Addr
		go func() {
			srvConn, err := ln.Accept()
			if err != nil {
				srvDone <- err
				return
			}
			defer srvConn.Close()
			srvLocal = srvConn.LocalAddr()
			srvRemote = srvConn.RemoteAddr()
			_, err = io.Copy(io.Discard, srvConn)
			srvDone <- err
		}()

		cliConn, err := vnet.DialContext(t.Context(), "tcp", "127.0.0.1:7001")
		if err != nil {
			t.Fatalf("DialContext: %v", err)
		}
		defer cliConn.Close()

		cliTCP, ok := cliConn.LocalAddr().(*net.TCPAddr)
		if !ok || !cliTCP.IP.Equal(net.IPv4(127, 0, 0, 1)) || cliTCP.Port < 40000 {
			t.Fatalf("client LocalAddr = %T %v, want *net.TCPAddr 127.0.0.1:40000+", cliConn.LocalAddr(), cliConn.LocalAddr())
		}
		cliTCP.IP[0] = 99
		if cliConn.LocalAddr().(*net.TCPAddr).IP[0] != 127 {
			t.Fatal("PipeConn.LocalAddr returned uncloned IP slice")
		}

		payload := bytes.Repeat([]byte("abcdef0123456789"), 8)
		_, _ = cliConn.Write(payload)
		srvErr := <-srvDone
		if !errors.Is(srvErr, syscall.ECONNRESET) {
			t.Fatalf("server err after client ResetOnDisconnect = %v, want ECONNRESET", srvErr)
		}
		var opErr *net.OpError
		if !errors.As(srvErr, &opErr) || opErr.Net != "tcp" {
			t.Fatalf("server Read OpError = %+v, want Net=\"tcp\"", opErr)
		}
		if srvLocal.String() != "127.0.0.1:7001" || srvRemote.String() != cliConn.LocalAddr().String() {
			t.Fatalf("server addrs = (%v, %v), want (127.0.0.1:7001, %v)", srvLocal, srvRemote, cliConn.LocalAddr())
		}

		// Under directed link configs (c2s), cliConn triggered the disconnect itself.
		_, rerr := cliConn.Read(make([]byte, 16))
		if !errors.Is(rerr, wiretest.ErrDisconnected) {
			t.Fatalf("client Read after client-side Disconnect = %v, want ErrDisconnected", rerr)
		}

		st := ln.Stats()
		if st.Accepted != 1 || st.Dialed != 1 || st.SegmentedConns != 1 || st.DelayedConns != 1 || st.Disconnects != 1 || st.Resets != 1 {
			t.Fatalf("unexpected listener StreamStats: %+v", st)
		}
		if vnet.StreamStats() != st {
			t.Fatalf("Net.StreamStats = %+v, want %+v", vnet.StreamStats(), st)
		}
	})
}

func TestStreamListenerZeroFaultBypassesFaultConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(20261220)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "127.0.0.1:7010")

		acceptOne := func() (net.Conn, net.Conn) {
			srvCh := make(chan net.Conn, 1)
			errCh := make(chan error, 1)
			go func() {
				sc, err := ln.Accept()
				if err != nil {
					errCh <- err
					return
				}
				srvCh <- sc
			}()
			cc, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			select {
			case err := <-errCh:
				t.Fatalf("Accept: %v", err)
				return nil, nil
			case sc := <-srvCh:
				return sc, cc
			}
		}

		srvZero, cliZero := acceptOne()
		if _, ok := srvZero.(*wiretest.StreamConn); !ok {
			t.Fatalf("zero-fault Accept returned %T, want *wiretest.StreamConn", srvZero)
		}
		if _, err := cliZero.Write([]byte("0123456789")); err != nil {
			t.Fatalf("cliZero.Write: %v", err)
		}
		var buf [16]byte
		n, err := srvZero.Read(buf[:])
		if err != nil || string(buf[:n]) != "0123456789" {
			t.Fatalf("srvZero.Read = (%d, %q, %v), want (10, \"0123456789\", nil)", n, buf[:n], err)
		}
		if _, err := srvZero.Write([]byte("abcdefghij")); err != nil {
			t.Fatalf("srvZero.Write: %v", err)
		}
		n, err = cliZero.Read(buf[:])
		if err != nil || string(buf[:n]) != "abcdefghij" {
			t.Fatalf("cliZero.Read = (%d, %q, %v), want (10, \"abcdefghij\", nil)", n, buf[:n], err)
		}
		_ = srvZero.Close()
		_ = cliZero.Close()

		ln.SetConfig(wiretest.StreamConfig{MaxSegment: 4})
		srvSeg, cliSeg := acceptOne()
		if _, ok := srvSeg.(*wiretest.StreamConn); !ok {
			t.Fatalf("segmented Accept returned %T, want *wiretest.StreamConn", srvSeg)
		}
		if _, err := cliSeg.Write([]byte("0123456789")); err != nil {
			t.Fatalf("cliSeg.Write: %v", err)
		}
		var got bytes.Buffer
		reads := 0
		for got.Len() < 10 {
			n, err := srvSeg.Read(buf[:])
			if err != nil {
				t.Fatalf("srvSeg.Read: %v", err)
			}
			if n < 1 || n > 4 {
				t.Fatalf("srvSeg.Read chunk len = %d, want 1..4", n)
			}
			reads++
			got.Write(buf[:n])
		}
		if reads < 3 || got.String() != "0123456789" {
			t.Fatalf("srvSeg reads = %d (%q), want >=3 (\"0123456789\")", reads, got.String())
		}
		if _, err := srvSeg.Write([]byte("abcdefghij")); err != nil {
			t.Fatalf("srvSeg.Write: %v", err)
		}
		var reply [10]byte
		if _, err := io.ReadFull(cliSeg, reply[:]); err != nil || string(reply[:]) != "abcdefghij" {
			t.Fatalf("cliSeg ReadFull = (%q, %v), want (\"abcdefghij\", nil)", reply[:], err)
		}
		_ = srvSeg.Close()
		_ = cliSeg.Close()

		if st := ln.Stats(); st.Accepted != 2 || st.SegmentedConns != 1 {
			t.Fatalf("listener Stats = %+v, want Accepted=2 SegmentedConns=1", st)
		}
	})
}

func buildDNSReply(query []byte, truncated bool, ipv4 [4]byte) ([]byte, bool) {
	if len(query) < 12 {
		return nil, false
	}
	qdCount := binary.BigEndian.Uint16(query[4:6])
	if qdCount != 1 {
		return nil, false
	}
	pos := 12
	for pos < len(query) && query[pos] != 0 {
		labelLen := int(query[pos])
		if labelLen >= 64 || pos+1+labelLen >= len(query) {
			return nil, false
		}
		pos += 1 + labelLen
	}
	if pos+5 > len(query) {
		return nil, false
	}
	qEnd := pos + 5
	qType := binary.BigEndian.Uint16(query[pos+1 : pos+3])

	var resp []byte
	resp = append(resp, query[0], query[1])
	flags := uint16(0x8080) | (uint16(query[2]&0x01) << 8)
	if truncated {
		flags |= 0x0200
	}
	includeA := !truncated && qType == 1
	var anCount, nsCount, arCount uint16
	if includeA {
		anCount = 1
	}
	resp = binary.BigEndian.AppendUint16(resp, flags)
	resp = binary.BigEndian.AppendUint16(resp, qdCount)
	resp = binary.BigEndian.AppendUint16(resp, anCount)
	resp = binary.BigEndian.AppendUint16(resp, nsCount)
	resp = binary.BigEndian.AppendUint16(resp, arCount)
	resp = append(resp, query[12:qEnd]...)

	if includeA {
		resp = append(resp,
			0xc0, 0x0c,
			0x00, 0x01,
			0x00, 0x01,
			0x00, 0x00, 0x00, 0x3c,
			0x00, 0x04,
			ipv4[0], ipv4[1], ipv4[2], ipv4[3],
		)
	}
	return resp, true
}

func TestNetStdlibResolverDNSUDPToTCPFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(2026)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 2 * time.Millisecond,
			MaxDelay: 4 * time.Millisecond,
		})
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:   time.Millisecond,
			MaxDelay:   2 * time.Millisecond,
			MinSegment: 5,
			MaxSegment: 13,
		})

		udpSrv := vnet.MustListenPacket("udp", "127.0.0.1:5300")
		tcpLn := vnet.MustListen("tcp", "127.0.0.1:5300")

		var udpQueries atomic.Int32
		var tcpQueries atomic.Int32
		var srvWG sync.WaitGroup

		srvWG.Go(func() {
			buf := make([]byte, 512)
			for {
				n, from, err := udpSrv.ReadFrom(buf)
				if err != nil {
					return
				}
				udpQueries.Add(1)
				if resp, ok := buildDNSReply(buf[:n], true, [4]byte{192, 0, 2, 42}); ok {
					_, _ = udpSrv.WriteTo(resp, from)
				}
			}
		})

		srvWG.Go(func() {
			for {
				conn, err := tcpLn.Accept()
				if err != nil {
					return
				}
				srvWG.Go(func() {
					defer conn.Close()
					var lenBuf [2]byte
					for {
						if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
							return
						}
						msgLen := int(binary.BigEndian.Uint16(lenBuf[:]))
						req := make([]byte, msgLen)
						if _, err := io.ReadFull(conn, req); err != nil {
							return
						}
						tcpQueries.Add(1)
						resp, ok := buildDNSReply(req, false, [4]byte{192, 0, 2, 42})
						if !ok {
							return
						}
						var frame []byte
						frame = binary.BigEndian.AppendUint16(frame, uint16(len(resp)))
						frame = append(frame, resp...)
						if _, err := conn.Write(frame); err != nil {
							return
						}
					}
				})
			}
		})

		resolver := &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return vnet.DialContext(ctx, network, "127.0.0.1:5300")
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		addrs, err := resolver.LookupHost(ctx, "api.internal.test")
		if err != nil {
			t.Fatalf("LookupHost: %v", err)
		}
		if !slices.Contains(addrs, "192.0.2.42") {
			t.Fatalf("LookupHost = %v, want 192.0.2.42", addrs)
		}
		if udpQueries.Load() == 0 || tcpQueries.Load() == 0 {
			t.Fatalf("DNS queries: udp=%d tcp=%d, want both > 0", udpQueries.Load(), tcpQueries.Load())
		}
		if vnet.StreamStats().Accepted == 0 {
			t.Fatalf("expected TCP fallback connections, got %+v", vnet.StreamStats())
		}

		_ = vnet.Close()
		srvWG.Wait()
	})
}

func TestNetStdlibResolverAcrossSynctestBubbles(t *testing.T) {
	startDNS := func(t *testing.T, seed uint64, ipv4 [4]byte) (*net.Resolver, func()) {
		t.Helper()
		vnet := wiretest.NewNet(seed)
		udpSrv := vnet.MustListenPacket("udp", "127.0.0.1:5300")
		var srvWG sync.WaitGroup
		srvWG.Go(func() {
			buf := make([]byte, 512)
			for {
				n, from, err := udpSrv.ReadFrom(buf)
				if err != nil {
					return
				}
				if resp, ok := buildDNSReply(buf[:n], false, ipv4); ok {
					_, _ = udpSrv.WriteTo(resp, from)
				}
			}
		})
		resolver := &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return vnet.DialContext(ctx, network, "127.0.0.1:5300")
			},
		}
		cleanup := func() {
			_ = vnet.Close()
			srvWG.Wait()
		}
		return resolver, cleanup
	}

	assertResolve := func(t *testing.T, resolver *net.Resolver, want string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		addrs, err := resolver.LookupHost(ctx, "svc.internal.test")
		if err != nil {
			t.Fatalf("LookupHost: %v", err)
		}
		if !slices.Contains(addrs, want) {
			t.Fatalf("LookupHost = %v, want %s", addrs, want)
		}
	}

	synctest.Test(t, func(t *testing.T) {
		resolver, cleanup := startDNS(t, 9101, [4]byte{192, 0, 2, 71})
		defer cleanup()
		assertResolve(t, resolver, "192.0.2.71")
		time.Sleep(6 * time.Second)
		assertResolve(t, resolver, "192.0.2.71")
	})

	synctest.Test(t, func(t *testing.T) {
		resolver, cleanup := startDNS(t, 9102, [4]byte{192, 0, 2, 72})
		defer cleanup()
		assertResolve(t, resolver, "192.0.2.72")
	})

	resolver, cleanup := startDNS(t, 9103, [4]byte{192, 0, 2, 73})
	defer cleanup()
	assertResolve(t, resolver, "192.0.2.73")
}

func TestNetStdlibHTTPKeepAliveIsolateFailoverAndHeal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(9001)
		defer vnet.Close()

		primaryLn := vnet.MustListen("tcp", "127.0.0.1:8001")
		backupLn := vnet.MustListen("tcp", "127.0.0.1:8002")

		primarySrv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "primary")
			}),
		}
		backupSrv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "backup")
			}),
		}

		var srvWG sync.WaitGroup
		srvWG.Go(func() { _ = primarySrv.Serve(primaryLn) })
		srvWG.Go(func() { _ = backupSrv.Serve(backupLn) })

		tr := &http.Transport{
			DialContext:           vnet.DialContext,
			MaxIdleConnsPerHost:   4,
			ResponseHeaderTimeout: 150 * time.Millisecond,
		}
		client := &http.Client{
			Transport: tr,
			Timeout:   300 * time.Millisecond,
		}

		doGet := func(url string) (string, error) {
			resp, err := client.Get(url)
			if err != nil {
				return "", err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			return string(body), err
		}
		fetchWithFailover := func() (string, error) {
			if body, err := doGet("http://127.0.0.1:8001/health"); err == nil {
				return body, nil
			}
			return doGet("http://127.0.0.1:8002/health")
		}

		got1, err := fetchWithFailover()
		if err != nil || got1 != "primary" {
			t.Fatalf("initial fetch = (%q, %v), want primary", got1, err)
		}
		if primaryLn.Stats().Accepted != 1 {
			t.Fatalf("primary Accepted = %d, want 1", primaryLn.Stats().Accepted)
		}
		synctest.Wait()

		vnet.Isolate(primaryLn.Addr())
		startFailover := time.Now()
		got2, err := fetchWithFailover()
		if err != nil || got2 != "backup" {
			t.Fatalf("failover fetch = (%q, %v), want backup", got2, err)
		}
		if elapsed := time.Since(startFailover); elapsed < 150*time.Millisecond {
			t.Fatalf("blackholed pooled keep-alive failed too early (%v), expected ResponseHeaderTimeout", elapsed)
		}
		if primaryLn.Stats().Accepted != 1 {
			t.Fatalf("isolated primary accepted unexpected conn: %d", primaryLn.Stats().Accepted)
		}

		vnet.HealAll()
		got3, err := fetchWithFailover()
		if err != nil || got3 != "primary" {
			t.Fatalf("recovered fetch = (%q, %v), want primary", got3, err)
		}
		if primaryLn.Stats().Accepted != 2 {
			t.Fatalf("recovered primary Accepted = %d, want 2", primaryLn.Stats().Accepted)
		}

		tr.CloseIdleConnections()
		_ = primarySrv.Close()
		_ = backupSrv.Close()
		_ = vnet.Close()
		srvWG.Wait()
		synctest.Wait()
	})
}

func TestNetHostWildcardPartitionAndDialFromContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(314)
		defer vnet.Close()

		srvLn := vnet.MustListen("tcp", "10.0.0.10:8080")
		udpSrv := vnet.MustListenPacket("udp", "10.0.0.10:8080")

		var srvWG sync.WaitGroup
		srvWG.Go(func() {
			for {
				c, err := srvLn.Accept()
				if err != nil {
					return
				}
				srvWG.Go(func() {
					defer c.Close()
					_, _ = io.WriteString(c, c.RemoteAddr().String())
				})
			}
		})

		blockedHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
		vnet.SetPartition(blockedHost, srvLn.Addr(), true)

		dialCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := vnet.DialFromContext(dialCtx, "tcp", "10.0.0.1:0", "10.0.0.10:8080")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked host DialFromContext err = %v, want context.DeadlineExceeded", err)
		}
		if vnet.StreamStats().Partitioned != 1 || srvLn.Stats().Partitioned != 1 {
			t.Fatalf("Partitioned stats = (net=%d, ln=%d), want (1, 1)", vnet.StreamStats().Partitioned, srvLn.Stats().Partitioned)
		}

		allowedConn, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.2:0", "10.0.0.10:8080")
		if err != nil {
			t.Fatalf("allowed host DialFromContext: %v", err)
		}
		echoed, err := io.ReadAll(allowedConn)
		_ = allowedConn.Close()
		if err != nil || !strings.HasPrefix(string(echoed), "10.0.0.2:") {
			t.Fatalf("allowed host echoed = (%q, %v), want prefix 10.0.0.2:", echoed, err)
		}

		udp1 := vnet.MustListenPacket("udp", "10.0.0.1:0")
		udp2 := vnet.MustListenPacket("udp", "10.0.0.2:0")
		_, _ = udp1.WriteTo([]byte("from-1"), udpSrv.LocalAddr())
		_, _ = udp2.WriteTo([]byte("from-2"), udpSrv.LocalAddr())
		var buf [16]byte
		n, from, err := udpSrv.ReadFrom(buf[:])
		if err != nil || string(buf[:n]) != "from-2" || !strings.HasPrefix(from.String(), "10.0.0.2:") {
			t.Fatalf("UDP ReadFrom = (%q, %v, %v), want from-2 from 10.0.0.2", buf[:n], from, err)
		}
		if vnet.PacketStats().Partitioned != 1 {
			t.Fatalf("UDP Partitioned = %d, want 1", vnet.PacketStats().Partitioned)
		}

		dialRes := make(chan error, 1)
		go func() {
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:0", "10.0.0.10:8080")
			if err == nil {
				_, _ = io.ReadAll(c)
				_ = c.Close()
			}
			dialRes <- err
		}()
		synctest.Wait()
		time.Sleep(20 * time.Millisecond)
		vnet.SetPartition(blockedHost, srvLn.Addr(), false)
		if err := <-dialRes; err != nil {
			t.Fatalf("unblocked DialFromContext err = %v, want nil", err)
		}

		_ = vnet.Close()
		srvWG.Wait()
	})
}

func TestNetPartitionedTCPPeerCloseAndResetNoBusySpin(t *testing.T) {
	t.Run("peer Close while partitioned settles and surfaces EOF and EPIPE on heal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(601)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				ReadBufferSize: 16,
			})

			ln := vnet.MustListen("tcp", "127.0.0.1:9101")
			srvCh := make(chan net.Conn, 1)
			go func() {
				sc, err := ln.Accept()
				if err == nil {
					srvCh <- sc
				}
			}()

			cli, err := vnet.Dial("tcp", "127.0.0.1:9101")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv := <-srvCh

			vnet.Isolate(ln.Addr())

			readErrCh := make(chan error, 1)
			go func() {
				var buf [16]byte
				_, err := cli.Read(buf[:])
				readErrCh <- err
			}()

			writeErrCh := make(chan error, 1)
			go func() {
				_, err := cli.Write(bytes.Repeat([]byte("x"), 64))
				writeErrCh <- err
			}()
			synctest.Wait()

			if err := srv.Close(); err != nil {
				t.Fatalf("srv.Close: %v", err)
			}
			synctest.Wait()
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			select {
			case err := <-readErrCh:
				t.Fatalf("partitioned Read returned early before heal: %v", err)
			case err := <-writeErrCh:
				t.Fatalf("partitioned Write returned early before heal: %v", err)
			default:
			}

			healAt := time.Now()
			vnet.HealAll()
			if rerr := <-readErrCh; !errors.Is(rerr, io.EOF) {
				t.Fatalf("healed Read err = %v, want io.EOF", rerr)
			}
			if werr := <-writeErrCh; !errors.Is(werr, syscall.EPIPE) {
				t.Fatalf("healed Write err = %v, want syscall.EPIPE", werr)
			}
			if d := time.Since(healAt); d != 0 {
				t.Fatalf("heal wakeup took %v, want 0", d)
			}
		})
	})

	t.Run("peer Reset while partitioned settles and surfaces ECONNRESET on heal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(602)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "127.0.0.1:9102")
			srvCh := make(chan net.Conn, 1)
			go func() {
				sc, err := ln.Accept()
				if err == nil {
					srvCh <- sc
				}
			}()

			cli, err := vnet.Dial("tcp", "127.0.0.1:9102")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer cli.Close()
			srv := <-srvCh

			if _, err := srv.Write([]byte("in-flight-before-rst")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}

			vnet.Isolate(ln.Addr())

			readErrCh := make(chan error, 1)
			go func() {
				var buf [32]byte
				_, err := cli.Read(buf[:])
				readErrCh <- err
			}()
			synctest.Wait()

			resetter, ok := srv.(interface{ Reset() error })
			if !ok {
				t.Fatalf("server conn %T does not implement Reset()", srv)
			}
			if err := resetter.Reset(); err != nil {
				t.Fatalf("srv.Reset: %v", err)
			}
			synctest.Wait()
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			select {
			case err := <-readErrCh:
				t.Fatalf("partitioned Read observed RST before heal: %v", err)
			default:
			}

			vnet.HealAll()
			if rerr := <-readErrCh; !errors.Is(rerr, syscall.ECONNRESET) {
				t.Fatalf("healed Read after Reset = %v, want ECONNRESET", rerr)
			}
		})
	})

	for _, reset := range []bool{false, true} {
		t.Run(fmt.Sprintf("Write started after partitioned peer close is buffered/reset=%v", reset), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(603)
				defer vnet.Close()

				ln := vnet.MustListen("tcp", "127.0.0.1:9103")
				srvCh := make(chan net.Conn, 1)
				go func() {
					sc, err := ln.Accept()
					if err == nil {
						srvCh <- sc
					}
				}()

				cli, err := vnet.Dial("tcp", "127.0.0.1:9103")
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				defer cli.Close()
				srv := <-srvCh

				vnet.Isolate(ln.Addr())
				want := syscall.EPIPE
				if reset {
					want = syscall.ECONNRESET
					err = srv.(interface{ Reset() error }).Reset()
				} else {
					err = srv.Close()
				}
				if err != nil {
					t.Fatalf("peer teardown: %v", err)
				}

				if n, err := cli.Write([]byte("x")); n != 1 || err != nil {
					t.Fatalf("partitioned Write = (%d, %v), want (1, nil)", n, err)
				}
				vnet.HealAll()
				if _, err := cli.Write([]byte("x")); !errors.Is(err, want) {
					t.Fatalf("healed Write err = %v, want %v", err, want)
				}
			})
		})
	}
}

func TestNetTCPClientPortReusableAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(604)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "127.0.0.1:9104")

		for i := range 2 {
			srvCh := make(chan net.Conn, 1)
			go func() {
				sc, err := ln.Accept()
				if err == nil {
					srvCh <- sc
				}
			}()
			cli, err := vnet.DialFromContext(t.Context(), "tcp", "127.0.0.1:9200", "127.0.0.1:9104")
			if err != nil {
				t.Fatalf("dial %d from fixed local port: %v", i, err)
			}
			_ = cli.Close()
			_ = (<-srvCh).Close()
			synctest.Wait()
		}
	})
}

var (
	forwardDialOrder = []int{0, 1, 2, 3}
	reverseDialOrder = []int{3, 2, 1, 0}
)

func requireSameFaultsPerClient(t *testing.T, forward, reverse []string) {
	t.Helper()
	for i := range forward {
		if forward[i] != reverse[i] {
			t.Errorf("client %d outcome depends on dial order:\n forward: %s\n reverse: %s", i, forward[i], reverse[i])
		}
	}
	if len(slices.Compact(slices.Sorted(slices.Values(forward)))) == 1 {
		t.Errorf("every client got the same outcome %s, so the seed test proves nothing", forward[0])
	}
}

func TestNetSeedUDPFaultsIgnoreDialOrder(t *testing.T) {
	run := func(t *testing.T, order []int, localFormat string) []string {
		got := make([]string, len(order))
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()
			vnet.SetPacketConfig(wiretest.PacketConfig{
				MinDelay: time.Millisecond,
				MaxDelay: 20 * time.Millisecond,
				DropRate: 0.2,
				DupRate:  0.1,
				QueueCap: 1024,
			})
			sink := vnet.MustListenPacket("udp", "10.0.1.1:53")
			start := time.Now()
			for _, i := range order {
				cli, err := vnet.DialFromContext(t.Context(), "udp", fmt.Sprintf(localFormat, i+1), "10.0.1.1:53")
				if err != nil {
					t.Fatalf("dial client %d: %v", i, err)
				}
				for k := range 20 {
					if _, err := cli.Write([]byte{byte(i), byte(k)}); err != nil {
						t.Fatalf("client %d write %d: %v", i, k, err)
					}
				}
			}

			_ = sink.SetReadDeadline(start.Add(time.Second))
			var buf [2]byte
			for {
				_, _, err := sink.ReadFrom(buf[:])
				if errors.Is(err, os.ErrDeadlineExceeded) {
					return
				}
				if err != nil {
					t.Fatalf("sink ReadFrom: %v", err)
				}
				got[buf[0]] += fmt.Sprintf("%d@%v ", buf[1], time.Since(start))
			}
		})
		return got
	}
	for _, tc := range []struct{ name, localFormat string }{
		{"distinct hosts", "10.0.0.%d:0"},
		{"fixed ports on one host", "10.0.0.1:2000%d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireSameFaultsPerClient(t, run(t, forwardDialOrder, tc.localFormat), run(t, reverseDialOrder, tc.localFormat))
		})
	}
}

var cutoffStreamConfig = wiretest.StreamConfig{
	DisconnectRate:    1,
	MinDisconnectByte: 1,
	MaxDisconnectByte: 5000,
}

func TestNetSeedTCPFaultsIgnoreDialOrder(t *testing.T) {
	type addrs func(client int) (local, server string)
	run := func(t *testing.T, order []int, addrs addrs) []string {
		got := make([]string, len(order))
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()
			vnet.SetStreamConfig(cutoffStreamConfig)
			listeners := make(map[string]*wiretest.StreamListener)
			for _, i := range order {
				local, server := addrs(i)
				if listeners[server] == nil {
					listeners[server] = vnet.MustListen("tcp", server)
				}
				got[i] = fmt.Sprintf("%d bytes", bytesBeforeCutoff(t, vnet, listeners[server], local))
			}
		})
		return got
	}
	for _, tc := range []struct {
		name  string
		addrs addrs
	}{
		{"distinct hosts", func(i int) (string, string) {
			return fmt.Sprintf("10.0.0.%d:0", i+1), "10.0.1.1:80"
		}},
		{"fixed ports on one host", func(i int) (string, string) {
			return fmt.Sprintf("10.0.0.1:%d", 20001+i), "10.0.1.1:80"
		}},
		{"own listener per client", func(i int) (string, string) {
			return "10.0.0.1:0", fmt.Sprintf("10.0.1.%d:80", i+1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireSameFaultsPerClient(t, run(t, forwardDialOrder, tc.addrs), run(t, reverseDialOrder, tc.addrs))
		})
	}
}

func TestNetSeedTCPReconnectFromFixedPortDrawsNewFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(7)
		defer vnet.Close()
		vnet.SetStreamConfig(cutoffStreamConfig)
		ln := vnet.MustListen("tcp", "10.0.1.1:80")
		var cutoffs []int64
		for range 4 {
			cutoffs = append(cutoffs, bytesBeforeCutoff(t, vnet, ln, "10.0.0.1:20000"))
		}
		if len(slices.Compact(slices.Clone(cutoffs))) == 1 {
			t.Fatalf("every reconnect from one port was cut after the same byte count: %v", cutoffs)
		}
	})
}

func bytesBeforeCutoff(t *testing.T, vnet *wiretest.Net, ln *wiretest.StreamListener, localAddr string) int64 {
	t.Helper()
	read := make(chan int64, 1)
	go func() {
		srv, err := ln.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
			read <- -1
			return
		}
		n, _ := io.Copy(io.Discard, srv)
		_ = srv.Close()
		read <- n
	}()
	cli, err := vnet.DialFromContext(t.Context(), "tcp", localAddr, ln.Addr().String())
	if err != nil {
		t.Fatalf("dial from %s: %v", localAddr, err)
	}
	_, _ = cli.Write(make([]byte, 6000))
	_ = cli.Close()
	n := <-read
	synctest.Wait()
	return n
}

// Close must not wait for the scheduler while holding the Net lock. This uses
// real time because a mutex deadlock would hang a synctest bubble. It is a
// stress test, so the short delays aim Close at a scheduler timer wakeup.
func TestNetCloseDuringSchedulerWake(t *testing.T) {
	const delay = 20 * time.Microsecond
	for i := range 1000 {
		vnet := wiretest.NewNet(uint64(i))
		vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: delay, MaxDelay: delay})
		a := vnet.MustListenPacket("udp", "127.0.0.1:0")
		b := vnet.MustListenPacket("udp", "127.0.0.1:0")

		var wg sync.WaitGroup
		wg.Go(func() {
			for range 8 {
				_, _ = a.WriteTo([]byte("x"), b.LocalAddr())
			}
		})
		time.Sleep(time.Duration(i%60) * time.Microsecond)

		closed := make(chan struct{})
		go func() {
			_ = vnet.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Fatalf("iteration %d: Close deadlocked with the packet scheduler", i)
		}
		wg.Wait()
	}
}

func TestNetAddressErrorsRebindAndIPv6(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(707)
		defer vnet.Close()

		if _, err := vnet.Dial("tcp", "127.0.0.1:19999"); !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("unbound Dial err = %v, want ECONNREFUSED", err)
		}

		ln1 := vnet.MustListen("tcp", "0.0.0.0:5353")
		if ln1.Addr().String() != "0.0.0.0:5353" {
			t.Fatalf("0.0.0.0:5353 Addr = %v, want 0.0.0.0:5353", ln1.Addr())
		}
		if _, err := vnet.Listen("tcp", "localhost:5353"); !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("duplicate TCP Listen err = %v, want EADDRINUSE", err)
		}
		if _, err := vnet.Listen("tcp", "[::]:5353"); !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("dual-stack [::]:5353 overlapping 0.0.0.0:5353 err = %v, want EADDRINUSE", err)
		}
		ln1v6 := vnet.MustListen("tcp6", "[::]:5353")
		if ln1v6.Addr().String() != "[::]:5353" {
			t.Fatalf("tcp6 [::]:5353 Addr = %v, want [::]:5353", ln1v6.Addr())
		}
		if _, err := vnet.Listen("tcp6", "[::]:5353"); !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("duplicate IPv6 wildcard [::]:5353 err = %v, want EADDRINUSE", err)
		}
		_ = ln1v6.Close()
		_ = ln1.Close()
		if _, err := vnet.Dial("tcp", "127.0.0.1:5353"); !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("closed listener Dial err = %v, want ECONNREFUSED", err)
		}
		lnRebound := vnet.MustListen("tcp", ":5353")
		_ = lnRebound.Close()

		ep1 := vnet.MustListenPacket("udp", "localhost:5353")
		if _, err := vnet.ListenPacket("udp", "127.0.0.1:5353"); !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("duplicate UDP ListenPacket err = %v, want EADDRINUSE", err)
		}
		_ = ep1.Close()
		epRebound := vnet.MustListenPacket("udp", "127.0.0.1:5353")
		_ = epRebound.Close()

		ln6 := vnet.MustListen("tcp6", "[::]:5300")
		if ln6.Addr().String() != "[::]:5300" {
			t.Fatalf("tcp6 [::]:5300 Addr = %v, want [::]:5300", ln6.Addr())
		}
		ep6Srv := vnet.MustListenPacket("udp6", "[::1]:0")
		if !strings.HasPrefix(ep6Srv.LocalAddr().String(), "[::1]:") {
			t.Fatalf("udp6 [::1]:0 addr = %v, want [::1]:<port>", ep6Srv.LocalAddr())
		}

		tcpDone := make(chan string, 1)
		go func() {
			sc, err := ln6.Accept()
			if err != nil {
				tcpDone <- err.Error()
				return
			}
			defer sc.Close()
			b, _ := io.ReadAll(sc)
			tcpDone <- sc.RemoteAddr().String() + "|" + string(b)
		}()

		cli6, err := vnet.Dial("tcp6", ln6.Addr().String())
		if err != nil {
			t.Fatalf("Dial tcp6: %v", err)
		}
		_, _ = io.WriteString(cli6, "hello-v6")
		_ = cli6.Close()
		gotTCP6 := <-tcpDone
		if !strings.HasPrefix(gotTCP6, "[::1]:") || !strings.HasSuffix(gotTCP6, "|hello-v6") {
			t.Fatalf("tcp6 result = %q, want [::1]:<port>|hello-v6", gotTCP6)
		}

		udpCli6, err := vnet.Dial("udp6", ep6Srv.LocalAddr().String())
		if err != nil {
			t.Fatalf("Dial udp6: %v", err)
		}
		defer udpCli6.Close()
		if _, err := udpCli6.Write([]byte("ping-v6")); err != nil {
			t.Fatalf("udpCli6.Write: %v", err)
		}
		var buf [32]byte
		n, from6, err := ep6Srv.ReadFrom(buf[:])
		if err != nil || string(buf[:n]) != "ping-v6" || !strings.HasPrefix(from6.String(), "[::1]:") {
			t.Fatalf("ep6Srv.ReadFrom = (%q, %v, %v)", buf[:n], from6, err)
		}

		expectWiretestPanic(t, func() {
			vnet.SetPacketConfig(wiretest.PacketConfig{DropRate: math.NaN()})
		})
		expectWiretestPanic(t, func() {
			vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: 10 * time.Millisecond, MaxDelay: 5 * time.Millisecond})
		})
		expectWiretestPanic(t, func() {
			vnet.SetStreamConfig(wiretest.StreamConfig{MinSegment: 10, MaxSegment: 4})
		})
		expectWiretestPanic(t, func() {
			vnet.SetPartition(nil, ep6Srv.LocalAddr(), true)
		})
		expectWiretestPanic(t, func() {
			vnet.Isolate((*net.IPAddr)(nil))
		})
	})
}

func expectWiretestPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic, got nil")
		}
		msg := fmt.Sprint(r)
		if !strings.HasPrefix(msg, "wiretest:") {
			t.Fatalf("panic = %q, want prefix \"wiretest:\"", msg)
		}
	}()
	fn()
}

type netReplayResult struct {
	trace       []string
	pktStats    wiretest.PacketStats
	streamStats wiretest.StreamStats
}

func runNetDeterminismWorkload(t *testing.T, seed uint64, prog []byte) netReplayResult {
	t.Helper()
	var res netReplayResult

	synctest.Test(t, func(t *testing.T) {
		epoch := time.Now()
		ctrl := rand.New(rand.NewPCG(seed, 0xD57E))

		vnet := wiretest.NewNet(seed)
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay:     time.Duration(1+ctrl.IntN(4)) * time.Millisecond,
			MaxDelay:     time.Duration(8+ctrl.IntN(20)) * time.Millisecond,
			DropRate:     0.12,
			DupRate:      0.15,
			TruncateRate: 0.10,
			CorruptRate:  0.12,
			MaxTruncate:  10,
			QueueCap:     16,
		})
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:          time.Millisecond,
			MaxDelay:          5 * time.Millisecond,
			MaxJitter:         3 * time.Millisecond,
			MinSegment:        3,
			MaxSegment:        16,
			DisconnectRate:    0.30,
			MinDisconnectByte: 8,
			MaxDisconnectByte: 32,
			ResetRate:         0.50,
		})

		eps := []*wiretest.PacketEndpoint{
			vnet.MustListenPacket("udp", "127.0.0.1:15000"),
			vnet.MustListenPacket("udp", "127.0.0.1:15001"),
			vnet.MustListenPacket("udp", "10.0.0.1:15002"),
			vnet.MustListenPacket("udp", "10.0.0.2:15003"),
		}
		lns := []*wiretest.StreamListener{
			vnet.MustListen("tcp", "127.0.0.1:16000"),
			vnet.MustListen("tcp", "10.0.0.10:16001"),
		}
		clientIPs := []string{"127.0.0.1:0", "10.0.0.1:0", "10.0.0.2:0"}

		var srvWG sync.WaitGroup
		connDoneCh := make([]chan chan string, len(lns))
		for lnIdx, ln := range lns {
			ch := make(chan chan string, 1)
			connDoneCh[lnIdx] = ch
			srvWG.Go(func() {
				for {
					sc, err := ln.Accept()
					if err != nil {
						return
					}
					done := <-ch
					srvWG.Go(func() {
						defer sc.Close()
						_ = sc.SetDeadline(time.Now().Add(25 * time.Millisecond))
						var sbuf [24]byte
						total := 0
						for {
							n, rerr := sc.Read(sbuf[:])
							total += n
							if n > 0 {
								tag := fmt.Sprintf("L%d:", lnIdx)
								_, _ = sc.Write(append([]byte(tag), sbuf[:n]...))
							}
							if rerr != nil {
								done <- fmt.Sprintf("srv=%d:%s", total, netErrTag(rerr))
								return
							}
						}
					})
				}
			})
		}

		nextByte := func() byte {
			if len(prog) == 0 {
				return byte(ctrl.Uint32())
			}
			b := prog[0]
			prog = prog[1:]
			return b ^ byte(ctrl.Uint32())
		}

		steps := 12 + int(nextByte()%20)
		buf := make([]byte, 64)

		for step := range steps {
			switch nextByte() % 8 {
			case 0, 1:
				burst := 1 + int(nextByte()%3)
				for b := range burst {
					src := int(nextByte()) % len(eps)
					dst := (src + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					msg := fmt.Sprintf("u-%d-%d-%02x", step, b, nextByte())
					if _, err := eps[src].WriteTo([]byte(msg), eps[dst].LocalAddr()); err != nil {
						t.Fatalf("WriteTo: %v", err)
					}
				}

			case 2:
				rx := int(nextByte()) % len(eps)
				wait := time.Duration(2+int(nextByte()%12)) * time.Millisecond
				_ = eps[rx].SetReadDeadline(time.Now().Add(wait))
				n, from, err := eps[rx].ReadFrom(buf)
				if err != nil {
					res.trace = append(res.trace, fmt.Sprintf("t=%d|udp-rx=%d|err=%s",
						time.Since(epoch).Nanoseconds(), rx, netErrTag(err)))
				} else {
					res.trace = append(res.trace, fmt.Sprintf("t=%d|udp-rx=%d|from=%s|data=%x",
						time.Since(epoch).Nanoseconds(), rx, from.String(), buf[:n]))
				}

			case 3:
				lnIdx := int(nextByte()) % len(lns)
				ln := lns[lnIdx]
				cliLocal := clientIPs[int(nextByte())%len(clientIPs)]
				srvDone := make(chan string, 1)
				connDoneCh[lnIdx] <- srvDone

				dctx, cancel := context.WithTimeout(t.Context(), time.Duration(5+int(nextByte()%15))*time.Millisecond)
				cc, err := vnet.DialFromContext(dctx, "tcp", cliLocal, ln.Addr().String())
				cancel()
				if err != nil {
					<-connDoneCh[lnIdx]
					res.trace = append(res.trace, fmt.Sprintf("t=%d|tcp-dial=%s->%s|err=%s",
						time.Since(epoch).Nanoseconds(), cliLocal, ln.Addr(), netErrTag(err)))
					break
				}
				_ = cc.SetDeadline(time.Now().Add(25 * time.Millisecond))
				msg := fmt.Sprintf("tcp-step-%d-payload-%02x", step, nextByte())
				wn, werr := cc.Write([]byte(msg))
				if cw, ok := cc.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
				srvSummary := <-srvDone
				reply, rerr := io.ReadAll(cc)
				_ = cc.Close()
				synctest.Wait()
				res.trace = append(res.trace, fmt.Sprintf("t=%d|tcp=%s|wn=%d|werr=%s|reply=%q|rerr=%s|%s",
					time.Since(epoch).Nanoseconds(), ln.Addr(), wn, netErrTag(werr), string(reply), netErrTag(rerr), srvSummary))

			case 4:
				switch nextByte() % 4 {
				case 0:
					vnet.HealAll()
				case 1:
					i := int(nextByte()) % len(eps)
					j := (i + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					vnet.SetPartition(eps[i].LocalAddr(), eps[j].LocalAddr(), nextByte()&1 == 0)
				case 2:
					host := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
					target := lns[int(nextByte())%len(lns)].Addr()
					vnet.SetPartition(host, target, nextByte()&1 == 0)
				case 3:
					target := lns[int(nextByte())%len(lns)].Addr()
					if nextByte()&1 == 0 {
						vnet.Isolate(target)
					} else {
						vnet.Rejoin(target)
					}
				}

			case 5:
				time.Sleep(time.Duration(1+int(nextByte()%10)) * time.Millisecond)
				synctest.Wait()

			case 6:
				switch nextByte() % 4 {
				case 0:
					i := int(nextByte()) % len(eps)
					j := (i + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					minD := time.Duration(nextByte()%4) * time.Millisecond
					maxD := minD + time.Duration(nextByte()%10)*time.Millisecond
					vnet.SetLinkPacketConfig(eps[i].LocalAddr(), eps[j].LocalAddr(), wiretest.PacketConfig{
						MinDelay:    minD,
						MaxDelay:    maxD,
						DropRate:    0.20,
						DupRate:     0.25,
						CorruptRate: 0.10,
					})
				case 1:
					i := int(nextByte()) % len(eps)
					j := (i + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					vnet.ClearLinkPacketConfig(eps[i].LocalAddr(), eps[j].LocalAddr())
				case 2:
					host := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
					target := lns[int(nextByte())%len(lns)].Addr()
					vnet.SetLinkStreamConfig(host, target, wiretest.StreamConfig{
						MinDelay:          time.Duration(1+nextByte()%3) * time.Millisecond,
						MaxDelay:          time.Duration(4+nextByte()%4) * time.Millisecond,
						MinSegment:        2,
						MaxSegment:        12,
						DisconnectRate:    0.25,
						MinDisconnectByte: 6,
						MaxDisconnectByte: 24,
						ResetRate:         0.50,
					})
				case 3:
					host := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
					target := lns[int(nextByte())%len(lns)].Addr()
					vnet.ClearLinkStreamConfig(host, target)
				}

			case 7:
				switch nextByte() % 5 {
				case 0:
					i := int(nextByte()) % len(eps)
					j := (i + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					vnet.Hold(eps[i].LocalAddr(), eps[j].LocalAddr())
				case 1:
					host := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
					target := lns[int(nextByte())%len(lns)].Addr()
					vnet.Hold(host, target)
				case 2:
					i := int(nextByte()) % len(eps)
					j := (i + 1 + int(nextByte())%(len(eps)-1)) % len(eps)
					rel := vnet.Release(eps[i].LocalAddr(), eps[j].LocalAddr())
					res.trace = append(res.trace, fmt.Sprintf("t=%d|rel=%d|held=%d",
						time.Since(epoch).Nanoseconds(), rel, vnet.HeldPackets()))
				case 3:
					rel := vnet.ReleaseAll()
					res.trace = append(res.trace, fmt.Sprintf("t=%d|relall=%d",
						time.Since(epoch).Nanoseconds(), rel))
				case 4:
					if nextByte()&1 == 0 {
						vnet.Heal(eps[int(nextByte())%len(eps)].LocalAddr())
					} else {
						vnet.Heal(lns[int(nextByte())%len(lns)].Addr())
					}
				}
			}
		}

		vnet.HealAll()
		vnet.ReleaseAll()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		for i, ep := range eps {
			for {
				n, from, ok := ep.TryReadFrom(buf)
				if !ok {
					break
				}
				res.trace = append(res.trace, fmt.Sprintf("t=%d|drain=%d|from=%s|data=%x",
					time.Since(epoch).Nanoseconds(), i, from.String(), buf[:n]))
			}
		}

		res.pktStats = vnet.PacketStats()
		res.streamStats = vnet.StreamStats()
		_ = vnet.Close()
		srvWG.Wait()
		synctest.Wait()
	})

	return res
}

func netErrTag(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, context.DeadlineExceeded):
		return "ctx-deadline"
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "io-deadline"
	case errors.Is(err, syscall.ECONNRESET):
		return "ECONNRESET"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "ECONNREFUSED"
	case errors.Is(err, syscall.EPIPE):
		return "EPIPE"
	case errors.Is(err, io.ErrClosedPipe):
		return "ErrClosedPipe"
	case errors.Is(err, io.EOF):
		return "EOF"
	case errors.Is(err, net.ErrClosed):
		return "ErrClosed"
	default:
		return err.Error()
	}
}

func TestNetSeedReplayDeterminism(t *testing.T) {
	for i := range uint64(24) {
		seed := 0x9E3779B97F4A7C15*i + 20261220
		r1 := runNetDeterminismWorkload(t, seed, nil)
		r2 := runNetDeterminismWorkload(t, seed, nil)
		if r1.pktStats != r2.pktStats {
			t.Fatalf("seed %d PacketStats diverged: %+v vs %+v", seed, r1.pktStats, r2.pktStats)
		}
		if r1.streamStats != r2.streamStats {
			t.Fatalf("seed %d StreamStats diverged: %+v vs %+v", seed, r1.streamStats, r2.streamStats)
		}
		if !slices.Equal(r1.trace, r2.trace) {
			t.Fatalf("seed %d trace diverged:\nrun1=%v\nrun2=%v", seed, r1.trace, r2.trace)
		}
	}
}

func FuzzNetDeterminism(f *testing.F) {
	f.Add(uint64(1), []byte{0, 1, 2, 3, 4, 5, 6, 7})
	f.Add(uint64(42), []byte("udp-tcp-partition-heal-determinism"))
	f.Add(uint64(20261220), []byte{4, 3, 3, 0, 2, 4, 0, 3, 5, 1, 2})
	f.Add(uint64(math.MaxUint64), []byte{255, 128, 64, 32, 16, 8, 4, 2, 1})
	f.Add(uint64(20261224), []byte{6, 0, 7, 0, 0, 7, 2, 6, 2, 7, 1, 3, 7, 3, 4, 3, 7, 4, 2})

	f.Fuzz(func(t *testing.T, seed uint64, prog []byte) {
		if len(prog) > 256 {
			prog = prog[:256]
		}
		r1 := runNetDeterminismWorkload(t, seed, prog)
		r2 := runNetDeterminismWorkload(t, seed, prog)
		if r1.pktStats != r2.pktStats {
			t.Fatalf("seed %d PacketStats diverged:\nrun1=%+v\nrun2=%+v", seed, r1.pktStats, r2.pktStats)
		}
		if r1.streamStats != r2.streamStats {
			t.Fatalf("seed %d StreamStats diverged:\nrun1=%+v\nrun2=%+v", seed, r1.streamStats, r2.streamStats)
		}
		if !slices.Equal(r1.trace, r2.trace) {
			t.Fatalf("seed %d trace diverged:\nrun1=%v\nrun2=%v", seed, r1.trace, r2.trace)
		}
	})
}

func buildHostDNSReply(query []byte) ([]byte, bool) {
	if len(query) < 12 || binary.BigEndian.Uint16(query[4:6]) != 1 {
		return nil, false
	}
	pos := 12
	var labels []string
	for pos < len(query) && query[pos] != 0 {
		l := int(query[pos])
		if l >= 64 || pos+1+l >= len(query) {
			return nil, false
		}
		labels = append(labels, strings.ToLower(string(query[pos+1:pos+1+l])))
		pos += 1 + l
	}
	if pos+5 > len(query) {
		return nil, false
	}
	qEnd := pos + 5
	qType := binary.BigEndian.Uint16(query[pos+1 : pos+3])
	name := strings.Join(labels, ".")

	flags := uint16(0x8080) | (uint16(query[2]&0x01) << 8)
	var rdata []byte
	switch name {
	case "dual.internal.test":
		switch qType {
		case 1:
			rdata = []byte{10, 0, 0, 10}
		case 28:
			rdata = net.ParseIP("2001:db8::10").To16()
		}
	case "v4only.internal.test":
		if qType == 1 {
			rdata = []byte{10, 0, 0, 20}
		}
	case "v6only.internal.test":
		if qType == 28 {
			rdata = net.ParseIP("2001:db8::20").To16()
		}
	default:
		flags |= 0x0003
	}

	var anCount uint16
	if len(rdata) > 0 {
		anCount = 1
	}
	var resp []byte
	resp = append(resp, query[0], query[1])
	resp = binary.BigEndian.AppendUint16(resp, flags)
	resp = binary.BigEndian.AppendUint16(resp, 1)
	resp = binary.BigEndian.AppendUint16(resp, anCount)
	resp = binary.BigEndian.AppendUint16(resp, 0)
	resp = binary.BigEndian.AppendUint16(resp, 0)
	resp = append(resp, query[12:qEnd]...)
	if anCount == 1 {
		resp = append(resp, 0xc0, 0x0c)
		resp = binary.BigEndian.AppendUint16(resp, qType)
		resp = binary.BigEndian.AppendUint16(resp, 1)
		resp = binary.BigEndian.AppendUint32(resp, 60)
		resp = binary.BigEndian.AppendUint16(resp, uint16(len(rdata)))
		resp = append(resp, rdata...)
	}
	return resp, true
}

const dualHost = "dual.internal.test."

// resolveDualHost installs a resolver on vnet and returns the two addresses of
// dualHost in dial order. The resolver sorts them by the routes of the machine
// that runs the test, so the order is not fixed.
func resolveDualHost(t *testing.T, vnet *wiretest.Net) [2]netip.Addr {
	t.Helper()
	dns := vnet.MustListenPacket("udp", "10.9.9.9:53")
	go func() {
		buf := make([]byte, 512)
		for {
			n, from, err := dns.ReadFrom(buf)
			if err != nil {
				return
			}
			if reply, ok := buildHostDNSReply(buf[:n]); ok {
				_, _ = dns.WriteTo(reply, from)
			}
		}
	}()
	res := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return vnet.DialContext(ctx, network, "10.9.9.9:53")
	}}
	vnet.SetResolver(res)
	ips, err := res.LookupNetIP(t.Context(), "ip", dualHost)
	if err != nil || len(ips) != 2 {
		t.Fatalf("LookupNetIP = %v, %v, want two addresses", ips, err)
	}
	return [2]netip.Addr{ips[0].Unmap(), ips[1].Unmap()}
}

func isolateServer(n *wiretest.Net, _, srv net.Addr) { n.Isolate(srv) }

func holdServer(n *wiretest.Net, cli, srv net.Addr) { n.Hold(srv, cli) }

func TestNetDialTriesNextAddressWhenFirstIsBlocked(t *testing.T) {
	const dialTimeout = 10 * time.Second
	accepted := wiretest.StreamStats{Dialed: 1, Accepted: 1}
	partitioned, held := accepted, accepted
	partitioned.Partitioned = 1
	held.Held = 1
	for _, tc := range []struct {
		name           string
		blockAfter     time.Duration // Zero blocks the first address before the dial.
		block          func(n *wiretest.Net, cli, srv net.Addr)
		healAfter      time.Duration // Zero never heals.
		handshakeDelay time.Duration // Applied to the first listener so the dial stays pending.
		acceptAfter    time.Duration
		waitAccept     bool
		wantFirst      bool
		wantTook       time.Duration
		stats          wiretest.StreamStats
	}{
		{name: "isolated", block: isolateServer, wantTook: dialTimeout / 2, stats: partitioned},
		{name: "held", block: holdServer, wantTook: dialTimeout / 2, stats: held},
		// Slow Accept() does not block DialContext once the handshake enters the backlog.
		{name: "slow accept is not blocked", acceptAfter: 8 * time.Second, waitAccept: true, wantFirst: true, wantTook: 0, stats: accepted},
		{name: "isolated while pending", blockAfter: time.Second, block: isolateServer, handshakeDelay: 2 * time.Second, acceptAfter: 2 * time.Second, wantTook: dialTimeout / 2, stats: partitioned},
		{name: "held while pending", blockAfter: time.Second, block: holdServer, handshakeDelay: 2 * time.Second, acceptAfter: 2 * time.Second, wantTook: dialTimeout / 2, stats: held},
		// waitHandshakeDelayLocked honors the per-address partial deadline (5s)
		// when open, so a 7s/8s HandshakeDelay falls back to the second address at 5s.
		{name: "isolated after its share", blockAfter: 6 * time.Second, block: isolateServer, handshakeDelay: 7 * time.Second, acceptAfter: 7 * time.Second, waitAccept: true, wantTook: dialTimeout / 2, stats: accepted},
		{name: "healed while pending", blockAfter: time.Second, block: isolateServer, healAfter: 2 * time.Second, handshakeDelay: 8 * time.Second, acceptAfter: 8 * time.Second, waitAccept: true, wantTook: dialTimeout / 2, stats: accepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ips := resolveDualHost(t, vnet)
				want := ips[1]
				if tc.wantFirst {
					want = ips[0]
				}
				srv := &net.IPAddr{IP: ips[0].AsSlice()}
				cli := &net.IPAddr{IP: loopbackFor(ips[0])}
				if tc.block != nil && tc.blockAfter == 0 {
					tc.block(vnet, cli, srv)
				} else if tc.block != nil {
					time.AfterFunc(tc.blockAfter, func() { tc.block(vnet, cli, srv) })
				}
				if tc.healAfter != 0 {
					time.AfterFunc(tc.healAfter, vnet.HealAll)
				}
				acceptedCh := make(chan struct{}, 1)
				stopAccept := make(chan struct{})
				var acceptWG sync.WaitGroup
				defer func() {
					close(stopAccept)
					_ = vnet.Close()
					acceptWG.Wait()
				}()
				for i, ip := range ips {
					ln := vnet.MustListen("tcp", netip.AddrPortFrom(ip, 80).String())
					if i == 0 && tc.handshakeDelay > 0 {
						ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: tc.handshakeDelay})
					}
					acceptWG.Go(func() {
						if tc.acceptAfter > 0 {
							timer := time.NewTimer(tc.acceptAfter)
							select {
							case <-timer.C:
							case <-stopAccept:
								timer.Stop()
								return
							}
						}
						if c, err := ln.Accept(); err == nil {
							select {
							case acceptedCh <- struct{}{}:
							default:
							}
							defer c.Close()
							_, _ = io.Copy(io.Discard, c)
						}
					})
				}

				ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
				defer cancel()
				start := time.Now()
				conn, err := vnet.DialContext(ctx, "tcp", dualHost+":80")
				if err != nil {
					t.Fatalf("DialContext after %v: %v", time.Since(start), err)
				}
				defer conn.Close()
				if got := conn.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap(); got != want {
					t.Errorf("connected to %v, want %v", got, want)
				}
				if took := time.Since(start); took != tc.wantTook {
					t.Errorf("DialContext took %v, want %v", took, tc.wantTook)
				}
				if tc.waitAccept {
					<-acceptedCh
				}
				synctest.Wait()
				if got := vnet.StreamStats(); got != tc.stats {
					t.Errorf("StreamStats = %+v, want %+v", got, tc.stats)
				}
			})
		})
	}
}

// reentrantContext calls back into the Net from Done and Err, which deadlocks
// when Net calls either of them under its own lock.
type reentrantContext struct {
	context.Context
	vnet *wiretest.Net
}

func (c reentrantContext) Done() <-chan struct{} {
	_ = c.vnet.StreamStats()
	return c.Context.Done()
}

func (c reentrantContext) Err() error {
	_ = c.vnet.StreamStats()
	return c.Context.Err()
}

func TestNetDialHostNameWithReentrantContext(t *testing.T) {
	const dialTimeout = 10 * time.Second
	for _, tc := range []struct {
		name    string
		finish  func(vnet *wiretest.Net, second *wiretest.StreamListener, ctx context.Context, cancel func())
		wantErr error
		stats   wiretest.StreamStats
	}{
		{
			name: "accepted",
			finish: func(_ *wiretest.Net, second *wiretest.StreamListener, _ context.Context, _ func()) {
				_, _ = second.Accept()
			},
			stats: wiretest.StreamStats{Partitioned: 1, Dialed: 1, Accepted: 1},
		},
		{
			name: "isolated after a cancel",
			finish: func(vnet *wiretest.Net, second *wiretest.StreamListener, _ context.Context, cancel func()) {
				cancel()
				vnet.Isolate(second.Addr())
			},
			wantErr: context.Canceled,
			stats:   wiretest.StreamStats{Partitioned: 1},
		},
		{
			name: "isolated after a held timeout",
			finish: func(vnet *wiretest.Net, second *wiretest.StreamListener, ctx context.Context, _ func()) {
				vnet.Hold(second.Addr(), &net.IPAddr{IP: loopbackFor(second.Addr().(*net.TCPAddr).AddrPort().Addr().Unmap())})
				<-ctx.Done()
				vnet.Isolate(second.Addr())
			},
			wantErr: context.DeadlineExceeded,
			stats:   wiretest.StreamStats{Partitioned: 1, Held: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ips := resolveDualHost(t, vnet)
				first := vnet.MustListen("tcp", netip.AddrPortFrom(ips[0], 80).String())
				second := vnet.MustListen("tcp", netip.AddrPortFrom(ips[1], 80).String())
				if tc.wantErr != nil {
					second.SetConfig(wiretest.StreamConfig{HandshakeDelay: dialTimeout})
				}
				ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
				defer cancel()

				vnet.Isolate(first.Addr())
				done := make(chan error, 1)
				go func() {
					c, err := vnet.DialContext(reentrantContext{ctx, vnet}, "tcp", dualHost+":80")
					if err == nil {
						defer c.Close()
					}
					done <- err
				}()

				// The first address uses its half of the time, then the dial waits
				// for Accept on the second one.
				time.Sleep(dialTimeout/2 + time.Second)
				tc.finish(vnet, second, ctx, cancel)
				if err := <-done; !errors.Is(err, tc.wantErr) {
					t.Fatalf("DialContext err = %v, want %v", err, tc.wantErr)
				}
				if got := vnet.StreamStats(); got != tc.stats {
					t.Errorf("StreamStats = %+v, want %+v", got, tc.stats)
				}
			})
		})
	}
}

func loopbackFor(srv netip.Addr) net.IP {
	if srv.Is6() {
		return net.IPv6loopback
	}
	return net.IPv4(127, 0, 0, 1)
}

func TestNetVirtualHostnameResolutionAndEndpointDialers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(20261221)
		defer vnet.Close()

		if vnet.Resolver() != nil {
			t.Fatalf("initial Resolver() = %v, want nil", vnet.Resolver())
		}
		if _, err := vnet.Dial("tcp", "dual.internal.test:8080"); err == nil {
			t.Fatal("expected hostname Dial without SetResolver to fail")
		}

		dnsUDP := vnet.MustListenPacket("udp", "127.0.0.1:5300")
		var wg sync.WaitGroup
		wg.Go(func() {
			buf := make([]byte, 512)
			for {
				n, from, err := dnsUDP.ReadFrom(buf)
				if err != nil {
					return
				}
				if reply, ok := buildHostDNSReply(buf[:n]); ok {
					_, _ = dnsUDP.WriteTo(reply, from)
				}
			}
		})

		faultyDNS := wiretest.WrapPacketConn(dnsUDP, wiretest.PacketFault{})
		res := &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return faultyDNS.DialContext(ctx, network, "127.0.0.1:5300")
			},
		}
		vnet.SetResolver(res)
		if vnet.Resolver() != res {
			t.Fatal("Resolver() did not return configured resolver")
		}

		pairA, pairB := wiretest.NewPacketPair(54001, 54002)
		defer pairA.Close()
		defer pairB.Close()
		var pairOpErr *net.OpError
		if _, err := wiretest.WrapPacketConn(pairA, wiretest.PacketFault{}).DialContext(t.Context(), "udp", "127.0.0.1:5300"); !errors.As(err, &pairOpErr) || errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("FaultPacketConn on PacketPair DialContext err = %v, want non-ErrUnsupported *net.OpError", err)
		}

		serveEcho := func(ln *wiretest.StreamListener) {
			wg.Go(func() {
				for {
					sc, err := ln.Accept()
					if err != nil {
						return
					}
					wg.Go(func() {
						defer sc.Close()
						_, _ = io.WriteString(sc, sc.RemoteAddr().String())
					})
				}
			})
		}
		ln4 := vnet.MustListen("tcp", "10.0.0.10:8080")
		serveEcho(ln4)
		ln6 := vnet.MustListen("tcp6", "[2001:db8::20]:8080")
		serveEcho(ln6)

		// Dual AAAA+A record falls back past unbound [2001:db8::10]:8080 to IPv4 10.0.0.10:8080.
		c1, err := vnet.Dial("tcp", "dual.internal.test.:8080")
		if err != nil {
			t.Fatalf("Dial dual.internal.test.:8080 fallback: %v", err)
		}
		got1, _ := io.ReadAll(c1)
		_ = c1.Close()
		if len(got1) == 0 {
			t.Fatal("empty echo from dual.internal.test.:8080")
		}

		// Explicit localAddr filters candidate IPs by address family.
		c2, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:0", "dual.internal.test.:8080")
		if err != nil {
			t.Fatalf("DialFromContext 10.0.0.1:0 -> dual.internal.test.:8080: %v", err)
		}
		got2, _ := io.ReadAll(c2)
		_ = c2.Close()
		if !strings.HasPrefix(string(got2), "10.0.0.1:") {
			t.Fatalf("DialFromContext remote = %q, want prefix 10.0.0.1:", got2)
		}

		// Family-agnostic localAddr (":0", "localhost:0") and IPv6 wildcard ("[::]:0") reach IPv6-only hosts.
		for _, loc := range []string{":0", "localhost:0", "[::]:0"} {
			c6, err := vnet.DialFromContext(t.Context(), "tcp", loc, "v6only.internal.test.:8080")
			if err != nil {
				t.Fatalf("DialFromContext %q -> v6only.internal.test.:8080: %v", loc, err)
			}
			got6, _ := io.ReadAll(c6)
			_ = c6.Close()
			if !strings.HasPrefix(string(got6), "[::1]:") {
				t.Fatalf("DialFromContext %q remote = %q, want prefix [::1]:", loc, got6)
			}
		}
		if _, err := vnet.DialFromContext(t.Context(), "tcp", "0.0.0.0:0", "v6only.internal.test.:8080"); err == nil {
			t.Fatal("expected IPv4 wildcard localAddr 0.0.0.0:0 to reject IPv6-only host")
		}
		if _, err := vnet.DialFromContext(t.Context(), "tcp", "0.0.0.0:0", "[2001:db8::20]:8080"); err == nil {
			t.Fatal("expected IPv4 wildcard localAddr 0.0.0.0:0 to reject IPv6 literal remoteAddr")
		}
		if _, err := vnet.DialFromContext(t.Context(), "tcp", "[::]:0", "v4only.internal.test.:8080"); err == nil {
			t.Fatal("expected IPv6 wildcard localAddr [::]:0 to reject IPv4-only host")
		}
		if _, err := vnet.DialFromContext(t.Context(), "tcp", "[::]:0", "10.0.0.10:8080"); err == nil {
			t.Fatal("expected IPv6 wildcard localAddr [::]:0 to reject IPv4 literal remoteAddr")
		}

		// StreamListener.DialContext validates network, rejects closed listeners, and routes target addresses.
		for _, netName := range []string{"", "pipe", "tcp"} {
			c3, err := ln4.DialContext(t.Context(), netName, "dual.internal.test.:8080")
			if err != nil {
				t.Fatalf("StreamListener.DialContext(%q) hostname: %v", netName, err)
			}
			_, _ = io.ReadAll(c3)
			_ = c3.Close()
		}
		var unkNet net.UnknownNetworkError
		if _, err := ln4.DialContext(t.Context(), "udp", "10.0.0.20:9000"); !errors.As(err, &unkNet) || string(unkNet) != "udp" {
			t.Fatalf("StreamListener.DialContext(udp) err = %v, want UnknownNetworkError(udp)", err)
		}
		auxLn := vnet.MustListen("tcp", "10.0.0.99:8080")
		_ = auxLn.Close()
		if _, err := auxLn.DialContext(t.Context(), "tcp", "10.0.0.10:8080"); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closed StreamListener.DialContext to open peer err = %v, want net.ErrClosed", err)
		}

		// tcp6 rejects IPv4-only resolved hosts.
		if _, err := vnet.Dial("tcp6", "v4only.internal.test.:8080"); err == nil {
			t.Fatal("expected tcp6 Dial to IPv4-only host to fail")
		}

		// NXDOMAIN propagates DNS lookup error wrapped in *net.OpError.
		var dnsErr *net.DNSError
		if _, err := vnet.Dial("tcp", "missing.internal.test.:8080"); !errors.As(err, &dnsErr) {
			t.Fatalf("NXDOMAIN Dial err = %v, want *net.DNSError", err)
		}

		// UDP Dial by hostname and PacketEndpoint.DialContext (including closed endpoint guard).
		udpEcho := vnet.MustListenPacket("udp", "10.0.0.20:9000")
		uCli, err := dnsUDP.DialContext(t.Context(), "udp", "v4only.internal.test:9000")
		if err != nil {
			t.Fatalf("PacketEndpoint.DialContext UDP hostname: %v", err)
		}
		defer uCli.Close()
		if _, err := uCli.Write([]byte("hello-udp-dns")); err != nil {
			t.Fatal(err)
		}
		var ubuf [32]byte
		un, _, err := udpEcho.ReadFrom(ubuf[:])
		if err != nil || string(ubuf[:un]) != "hello-udp-dns" {
			t.Fatalf("udpEcho.ReadFrom = (%q, %v)", ubuf[:un], err)
		}
		auxUDP := vnet.MustListenPacket("udp", "10.0.0.99:9000")
		_ = auxUDP.Close()
		if _, err := auxUDP.DialContext(t.Context(), "udp", "10.0.0.20:9000"); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closed PacketEndpoint.DialContext on open Net err = %v, want net.ErrClosed", err)
		}

		vnet.SetResolver(nil)
		if vnet.Resolver() != nil {
			t.Fatal("SetResolver(nil) did not clear resolver")
		}

		_ = vnet.Close()
		wg.Wait()

		if _, err := dnsUDP.DialContext(t.Context(), "udp", "10.0.0.20:9000"); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closed PacketEndpoint.DialContext err = %v, want net.ErrClosed", err)
		}
	})
}

type reentrantAddr struct {
	network string
	text    string
	onStr   func()
}

func (a reentrantAddr) Network() string { return a.network }

func (a reentrantAddr) String() string {
	if a.onStr != nil {
		a.onStr()
	}
	return a.text
}

func TestNetWriteToReentrantAddrNoDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(11)
		defer vnet.Close()

		src := vnet.MustListenPacket("udp", "127.0.0.1:41101")
		dst := vnet.MustListenPacket("udp", "127.0.0.1:41102")

		statsCalled := false
		addr := reentrantAddr{
			network: "udp",
			text:    dst.LocalAddr().String(),
			onStr: func() {
				_ = vnet.PacketStats()
				statsCalled = true
			},
		}

		n, err := src.WriteTo([]byte("reentrant"), addr)
		if err != nil || n != len("reentrant") {
			t.Fatalf("WriteTo reentrant addr = (%d, %v), want (%d, nil)", n, err, len("reentrant"))
		}
		if !statsCalled {
			t.Fatal("reentrant addr String() was not called")
		}
		var buf [32]byte
		rn, _, ok := dst.TryReadFrom(buf[:])
		if !ok || string(buf[:rn]) != "reentrant" {
			t.Fatalf("dst.TryReadFrom = (%q, %v), want (\"reentrant\", true)", buf[:rn], ok)
		}

		badAddr := reentrantAddr{
			network: "udp",
			text:    "not-a-valid-addr",
			onStr: func() {
				_ = vnet.PacketStats()
			},
		}
		var invalidAddrErr net.InvalidAddrError
		if _, err := src.WriteTo([]byte("bad"), badAddr); !errors.As(err, &invalidAddrErr) {
			t.Fatalf("open WriteTo invalid addr err = %v, want net.InvalidAddrError", err)
		}
		if err := src.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
			t.Fatalf("SetWriteDeadline: %v", err)
		}
		if _, err := src.WriteTo([]byte("expired"), badAddr); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("expired deadline WriteTo invalid addr err = %v, want os.ErrDeadlineExceeded", err)
		}
		if err := src.Close(); err != nil {
			t.Fatalf("src.Close: %v", err)
		}
		if _, err := src.WriteTo([]byte("closed"), badAddr); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closed WriteTo invalid addr err = %v, want net.ErrClosed", err)
		}
	})
}

func TestNetDialUDPAddrInUseReturnsNilConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(12)
		defer vnet.Close()

		_ = vnet.MustListenPacket("udp", "127.0.0.1:41000")

		conn, err := vnet.DialFromContext(t.Context(), "udp", "127.0.0.1:41000", "127.0.0.1:41001")
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("DialFromContext err = %v, want EADDRINUSE", err)
		}
		if conn != nil {
			t.Fatalf("DialFromContext returned non-nil net.Conn (%T) on error", conn)
		}
	})
}

func TestNetDialResolveWakesOnNetClose(t *testing.T) {
	for _, proto := range []string{"tcp", "udp"} {
		t.Run(proto, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(13)
				entered := make(chan struct{})
				var once sync.Once
				vnet.SetResolver(&net.Resolver{
					PreferGo: true,
					Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
						once.Do(func() { close(entered) })
						<-ctx.Done()
						return nil, ctx.Err()
					},
				})

				type dialResult struct {
					conn net.Conn
					err  error
				}
				done := make(chan dialResult, 1)
				go func() {
					c, err := vnet.DialContext(context.Background(), proto, "slow.example:80")
					done <- dialResult{conn: c, err: err}
				}()

				<-entered
				synctest.Wait()

				closeStart := time.Now()
				if err := vnet.Close(); err != nil {
					t.Fatalf("vnet.Close: %v", err)
				}

				res := <-done
				if elapsed := time.Since(closeStart); elapsed != 0 {
					t.Fatalf("DialContext took %v after Net.Close, want 0", elapsed)
				}
				if res.conn != nil {
					_ = res.conn.Close()
					t.Fatalf("DialContext returned non-nil conn after Net.Close")
				}
				if !errors.Is(res.err, net.ErrClosed) {
					t.Fatalf("DialContext err = %v, want net.ErrClosed", res.err)
				}
			})
		})
	}
}

func TestStreamListenerAtomicAcceptAccounting(t *testing.T) {
	t.Run("concurrent Accept and Net.Close preserves stats invariants", func(t *testing.T) {
		for trial := range 64 {
			vnet := wiretest.NewNet(uint64(1000 + trial))
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:          time.Millisecond,
				MaxDelay:          2 * time.Millisecond,
				MaxJitter:         time.Millisecond,
				MinSegment:        2,
				MaxSegment:        8,
				DisconnectRate:    1,
				MinDisconnectByte: 8,
				MaxDisconnectByte: 16,
				ResetRate:         1,
			})
			ln := vnet.MustListen("tcp", "127.0.0.1:8080")

			const dialers = 4
			var wg sync.WaitGroup
			startGate := make(chan struct{})

			for range dialers {
				wg.Go(func() {
					<-startGate
					cc, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
					if err == nil {
						_ = cc.Close()
					}
				})
			}

			var acceptedCount atomic.Uint64
			for range dialers {
				wg.Go(func() {
					<-startGate
					sc, err := ln.Accept()
					if err != nil {
						if !errors.Is(err, net.ErrClosed) {
							t.Errorf("trial %d Accept err = %v, want net.ErrClosed", trial, err)
						}
						return
					}
					acceptedCount.Add(1)
					_ = sc.Close()
				})
			}

			wg.Go(func() {
				<-startGate
				runtime.Gosched()
				_ = vnet.Close()
			})

			close(startGate)
			wg.Wait()

			ns := vnet.StreamStats()
			ls := ln.Stats()
			gotAccepted := acceptedCount.Load()

			if ls.Accepted != gotAccepted || ls.Dialed < gotAccepted {
				t.Fatalf("trial %d listener stats = %+v, accepted returns = %d", trial, ls, gotAccepted)
			}
			if ns.Dialed < ns.Accepted {
				t.Fatalf("trial %d net Dialed < Accepted: %+v", trial, ns)
			}
			if ns.Accepted < ls.Accepted ||
				ns.Dialed < ls.Dialed ||
				ns.SegmentedConns < ls.SegmentedConns ||
				ns.DelayedConns < ls.DelayedConns ||
				ns.Disconnects < ls.Disconnects ||
				ns.Resets < ls.Resets ||
				ns.Partitioned < ls.Partitioned ||
				ns.Held < ls.Held {
				t.Fatalf("trial %d net stats < listener stats: net=%+v ln=%+v", trial, ns, ls)
			}
			if ns != ls {
				t.Fatalf("trial %d net stats != listener stats: net=%+v ln=%+v", trial, ns, ls)
			}
		}
	})
}

func TestNetIPv6LocalAddrShorthandAndMultiTargetUDPDial(t *testing.T) {
	t.Run("IPv6 localAddr dialing localhost and empty-host remoteAddr", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(2026)
			defer vnet.Close()

			ln4 := vnet.MustListen("tcp4", "127.0.0.1:8080")
			defer ln4.Close()
			ln6 := vnet.MustListen("tcp6", "[::1]:8080")
			defer ln6.Close()

			var wg sync.WaitGroup
			wg.Go(func() {
				for {
					sc, err := ln6.Accept()
					if err != nil {
						return
					}
					wg.Go(func() {
						defer sc.Close()
						_, _ = io.WriteString(sc, sc.RemoteAddr().String()+"->"+sc.LocalAddr().String())
					})
				}
			})

			for _, tc := range []struct {
				localAddr      string
				remoteAddr     string
				wantLocalPrefx string
			}{
				{"[::1]:0", "localhost:8080", "[::1]:"},
				{"[2001:db8::1]:5000", ":8080", "[2001:db8::1]:5000"},
			} {
				cc, err := vnet.DialFromContext(t.Context(), "tcp", tc.localAddr, tc.remoteAddr)
				if err != nil {
					t.Fatalf("DialFromContext(tcp, %q, %q): %v", tc.localAddr, tc.remoteAddr, err)
				}
				body, err := io.ReadAll(cc)
				_ = cc.Close()
				if err != nil {
					t.Fatalf("ReadAll(tcp, %q, %q): %v", tc.localAddr, tc.remoteAddr, err)
				}
				if !strings.HasPrefix(cc.LocalAddr().String(), tc.wantLocalPrefx) {
					t.Fatalf("LocalAddr = %q, want prefix %q", cc.LocalAddr().String(), tc.wantLocalPrefx)
				}
				if got := cc.RemoteAddr().String(); got != "[::1]:8080" {
					t.Fatalf("RemoteAddr = %q, want [::1]:8080 (body=%q)", got, body)
				}
			}

			ep4 := vnet.MustListenPacket("udp4", "127.0.0.1:8080")
			defer ep4.Close()
			ep6 := vnet.MustListenPacket("udp6", "[::1]:8080")
			defer ep6.Close()

			for _, tc := range []struct {
				localAddr      string
				remoteAddr     string
				payload        string
				wantLocalPrefx string
			}{
				{"[::1]:0", ":8080", "v6-empty-host", "[::1]:"},
				{"[2001:db8::1]:5001", "localhost:8080", "v6-localhost", "[2001:db8::1]:5001"},
			} {
				uc, err := vnet.DialFromContext(t.Context(), "udp", tc.localAddr, tc.remoteAddr)
				if err != nil {
					t.Fatalf("DialFromContext(udp, %q, %q): %v", tc.localAddr, tc.remoteAddr, err)
				}
				if !strings.HasPrefix(uc.LocalAddr().String(), tc.wantLocalPrefx) {
					_ = uc.Close()
					t.Fatalf("UDP LocalAddr = %q, want prefix %q", uc.LocalAddr().String(), tc.wantLocalPrefx)
				}
				if got := uc.RemoteAddr().String(); got != "[::1]:8080" {
					_ = uc.Close()
					t.Fatalf("UDP RemoteAddr = %q, want [::1]:8080", got)
				}
				if _, err := uc.Write([]byte(tc.payload)); err != nil {
					_ = uc.Close()
					t.Fatalf("UDP Write: %v", err)
				}
				_ = uc.Close()

				var buf [32]byte
				if _, _, ok := ep4.TryReadFrom(buf[:]); ok {
					t.Fatalf("IPv4 endpoint unexpectedly received packet for (%q -> %q)", tc.localAddr, tc.remoteAddr)
				}
				n, from, err := ep6.ReadFrom(buf[:])
				if err != nil || string(buf[:n]) != tc.payload || !strings.HasPrefix(from.String(), tc.wantLocalPrefx) {
					t.Fatalf("ep6.ReadFrom = (%q, %v, %v), want (%q, prefix %q, nil)", buf[:n], from, err, tc.payload, tc.wantLocalPrefx)
				}
			}

			_ = ln6.Close()
			wg.Wait()
		})
	})

	t.Run("multi-record DNS UDP dial fallback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(2027)
			defer vnet.Close()

			ips := resolveDualHost(t, vnet)
			occupiedFirst := vnet.MustListenPacket("udp", net.JoinHostPort(loopbackFor(ips[0]).String(), "41500"))
			defer occupiedFirst.Close()

			wantTarget := netip.AddrPortFrom(ips[1], 9000).String()
			srvSecond := vnet.MustListenPacket("udp", wantTarget)
			defer srvSecond.Close()

			conn, err := vnet.DialFromContext(t.Context(), "udp", ":41500", dualHost+":9000")
			if err != nil {
				t.Fatalf("DialFromContext UDP fallback failed: %v", err)
			}
			defer conn.Close()

			if got := conn.RemoteAddr().String(); got != wantTarget {
				t.Fatalf("RemoteAddr = %q, want second DNS target %q", got, wantTarget)
			}
			if _, err := conn.Write([]byte("udp-fallback")); err != nil {
				t.Fatalf("conn.Write: %v", err)
			}
			var buf [32]byte
			n, _, err := srvSecond.ReadFrom(buf[:])
			if err != nil || string(buf[:n]) != "udp-fallback" {
				t.Fatalf("srvSecond.ReadFrom = (%q, %v), want (\"udp-fallback\", nil)", buf[:n], err)
			}

			occupiedA := vnet.MustListenPacket("udp", net.JoinHostPort(loopbackFor(ips[0]).String(), "41501"))
			defer occupiedA.Close()
			occupiedB := vnet.MustListenPacket("udp", net.JoinHostPort(loopbackFor(ips[1]).String(), "41501"))
			defer occupiedB.Close()
			if c, err := vnet.DialFromContext(t.Context(), "udp", ":41501", dualHost+":9000"); !errors.Is(err, syscall.EADDRINUSE) {
				if c != nil {
					_ = c.Close()
				}
				t.Fatalf("DialFromContext when all targets fail = %v, want EADDRINUSE", err)
			}
		})
	})
}

func TestNetPacketTailLatency(t *testing.T) {
	t.Run("TailRate=1 adds fixed spike and DupRate builds on tail-delayed packet", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(101)
			defer vnet.Close()

			vnet.SetPacketConfig(wiretest.PacketConfig{
				MinDelay:  10 * time.Millisecond,
				MaxDelay:  10 * time.Millisecond,
				TailRate:  1,
				TailDelay: 100 * time.Millisecond,
				DupRate:   1,
			})
			a := vnet.MustListenPacket("udp", "127.0.0.1:42001")
			b := vnet.MustListenPacket("udp", "127.0.0.1:42002")

			start := time.Now()
			if _, err := a.WriteTo([]byte("spike"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			var buf [16]byte
			n1, _, err := b.ReadFrom(buf[:])
			if err != nil || string(buf[:n1]) != "spike" {
				t.Fatalf("first ReadFrom = (%q, %v), want spike", buf[:n1], err)
			}
			t1 := time.Since(start)
			if t1 != 110*time.Millisecond {
				t.Fatalf("primary arrival = %v, want 110ms", t1)
			}

			n2, _, err := b.ReadFrom(buf[:])
			if err != nil || string(buf[:n2]) != "spike" {
				t.Fatalf("dup ReadFrom = (%q, %v), want spike", buf[:n2], err)
			}
			t2 := time.Since(start)
			if t2 <= t1 || t2 > t1+10*time.Millisecond {
				t.Fatalf("duplicate arrival = %v, want in (%v, %v]", t2, t1, t1+10*time.Millisecond)
			}
		})
	})

	t.Run("zero-tail RNG compatibility", func(t *testing.T) {
		run := func(cfg wiretest.PacketConfig) []string {
			var trace []string
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(2026)
				defer vnet.Close()
				vnet.SetPacketConfig(cfg)
				a := vnet.MustListenPacket("udp", "127.0.0.1:42011")
				b := vnet.MustListenPacket("udp", "127.0.0.1:42012")

				start := time.Now()
				for i := range 24 {
					if _, err := a.WriteTo([]byte{byte(i)}, b.LocalAddr()); err != nil {
						t.Fatalf("WriteTo[%d]: %v", i, err)
					}
				}
				_ = b.SetReadDeadline(start.Add(time.Second))
				var buf [4]byte
				for {
					n, _, err := b.ReadFrom(buf[:])
					if errors.Is(err, os.ErrDeadlineExceeded) {
						break
					}
					if err != nil {
						t.Fatalf("ReadFrom: %v", err)
					}
					trace = append(trace, fmt.Sprintf("%d@%v", buf[:n][0], time.Since(start)))
				}
			})
			return trace
		}

		// Verify same-seed replay determinism and that TailRate=0 / TailDelay=0
		// do not perturb the base stream.
		baseCfg := wiretest.PacketConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 40 * time.Millisecond,
			DropRate: 0.15,
			DupRate:  0.2,
		}
		base := run(baseCfg)
		if len(base) == 0 {
			t.Fatal("baseline trace is empty")
		}
		if got := run(baseCfg); !slices.Equal(got, base) {
			t.Fatalf("baseline replay is not deterministic:\ngot:  %v\nwant: %v", got, base)
		}

		zeroRateCfg := baseCfg
		zeroRateCfg.TailRate = 0
		zeroRateCfg.TailDelay = 300 * time.Millisecond
		if got := run(zeroRateCfg); !slices.Equal(got, base) {
			t.Fatalf("TailRate=0 perturbed base trace:\ngot:  %v\nwant: %v", got, base)
		}

		zeroDelayCfg := baseCfg
		zeroDelayCfg.TailRate = 1
		zeroDelayCfg.TailDelay = 0
		if got := run(zeroDelayCfg); !slices.Equal(got, base) {
			t.Fatalf("TailDelay=0 perturbed base trace:\ngot:  %v\nwant: %v", got, base)
		}
	})

	t.Run("TailRate=0.25 bimodal replay determinism", func(t *testing.T) {
		run := func(seed uint64, tailRate float64) []time.Duration {
			var out []time.Duration
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(seed)
				defer vnet.Close()
				vnet.SetPacketConfig(wiretest.PacketConfig{
					MinDelay:  10 * time.Millisecond,
					MaxDelay:  10 * time.Millisecond,
					TailRate:  tailRate,
					TailDelay: 90 * time.Millisecond,
				})
				a := vnet.MustListenPacket("udp", "127.0.0.1:42021")
				b := vnet.MustListenPacket("udp", "127.0.0.1:42022")

				var buf [4]byte
				for i := range 40 {
					start := time.Now()
					if _, err := a.WriteTo([]byte{byte(i)}, b.LocalAddr()); err != nil {
						t.Fatalf("WriteTo[%d]: %v", i, err)
					}
					if _, _, err := b.ReadFrom(buf[:]); err != nil {
						t.Fatalf("ReadFrom[%d]: %v", i, err)
					}
					out = append(out, time.Since(start))
				}
			})
			return out
		}

		r1 := run(4242, 0.25)
		r2 := run(4242, 0.25)
		r50 := run(4242, 0.50)
		rOther := run(9999, 0.25)

		var baseHits, tailHits, extraAt50 int
		for i, d := range r1 {
			switch d {
			case 10 * time.Millisecond:
				baseHits++
				if r50[i] == 100*time.Millisecond {
					extraAt50++
				}
			case 100 * time.Millisecond:
				tailHits++
				if r50[i] != 100*time.Millisecond {
					t.Fatalf("packet[%d] spiked at 0.25 (%v) but not at 0.50 (%v)", i, d, r50[i])
				}
			default:
				t.Fatalf("packet[%d] delay = %v, want 10ms or 100ms", i, d)
			}
		}
		if baseHits == 0 || tailHits == 0 {
			t.Fatalf("expected bimodal packet latencies, got baseHits=%d tailHits=%d", baseHits, tailHits)
		}
		if extraAt50 == 0 {
			t.Fatalf("TailRate=0.50 produced no extra spikes over TailRate=0.25 on seed 4242")
		}
		if !slices.Equal(r1, r2) {
			t.Fatalf("same seed diverged: %v vs %v", r1, r2)
		}
		if slices.Equal(r1, rOther) {
			t.Fatalf("different seeds produced identical packet tail delays: %v", r1)
		}
	})

	t.Run("burst with zero base jitter reorders via tail spikes and preempts scheduler timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(4243)
			defer vnet.Close()
			vnet.SetPacketConfig(wiretest.PacketConfig{
				MinDelay:  10 * time.Millisecond,
				MaxDelay:  10 * time.Millisecond,
				TailRate:  0.25,
				TailDelay: 90 * time.Millisecond,
			})
			a := vnet.MustListenPacket("udp", "127.0.0.1:42031")
			b := vnet.MustListenPacket("udp", "127.0.0.1:42032")

			const total = 32
			start := time.Now()
			for i := range total {
				if _, err := a.WriteTo([]byte{byte(i)}, b.LocalAddr()); err != nil {
					t.Fatalf("WriteTo[%d]: %v", i, err)
				}
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("burst WriteTo advanced clock by %v, want 0", elapsed)
			}
			if got := vnet.InFlightPackets(); got != total {
				t.Fatalf("InFlightPackets = %d, want %d", got, total)
			}

			var order []byte
			var fastCount, tailCount int
			var buf [4]byte
			for range total {
				n, _, err := b.ReadFrom(buf[:])
				if err != nil || n != 1 {
					t.Fatalf("ReadFrom = (%d, %v)", n, err)
				}
				switch at := time.Since(start); at {
				case 10 * time.Millisecond:
					if tailCount > 0 {
						t.Fatalf("fast packet %d arrived at %v after tail packet", buf[0], at)
					}
					fastCount++
				case 100 * time.Millisecond:
					tailCount++
				default:
					t.Fatalf("packet %d arrived at %v, want 10ms or 100ms", buf[0], at)
				}
				order = append(order, buf[0])
			}

			if fastCount == 0 || tailCount == 0 {
				t.Fatalf("expected both fast and tail burst arrivals, got fast=%d tail=%d", fastCount, tailCount)
			}
			sawOutOfOrder := false
			for i := 1; i < len(order); i++ {
				if order[i] < order[i-1] {
					sawOutOfOrder = true
					break
				}
			}
			if st := vnet.PacketStats(); !sawOutOfOrder || st.Reordered == 0 {
				t.Fatalf("expected tail-induced reordering: sawOutOfOrder=%v stats=%+v order=%v", sawOutOfOrder, st, order)
			}
		})
	})
}

func TestNetStreamTailLatencyAndClamping(t *testing.T) {
	t.Run("TailRate and TailDelay alone activates StreamConn delay and counts DelayedConns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(303)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "127.0.0.1:43001")

			acceptPair := func() (net.Conn, net.Conn) {
				srvCh := make(chan net.Conn, 1)
				errCh := make(chan error, 1)
				go func() {
					sc, err := ln.Accept()
					if err != nil {
						errCh <- err
						return
					}
					srvCh <- sc
				}()
				cc, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
				if err != nil {
					t.Fatalf("DialContext: %v", err)
				}
				select {
				case err := <-errCh:
					t.Fatalf("Accept: %v", err)
					return nil, nil
				case sc := <-srvCh:
					return sc, cc
				}
			}

			for _, disabledCfg := range []wiretest.StreamConfig{
				{TailRate: 0, TailDelay: 50 * time.Millisecond},
				{TailRate: 1, TailDelay: 0},
			} {
				ln.SetConfig(disabledCfg)
				sc, cc := acceptPair()
				if _, ok := sc.(*wiretest.StreamConn); !ok {
					t.Fatalf("cfg %+v returned %T, want *wiretest.StreamConn", disabledCfg, sc)
				}
				_ = sc.Close()
				_ = cc.Close()
			}
			if st := ln.Stats(); st.Accepted != 2 || st.DelayedConns != 0 {
				t.Fatalf("disabled tail listener stats = %+v, want Accepted=2 DelayedConns=0", st)
			}
			if st := vnet.StreamStats(); st.Accepted != 2 || st.DelayedConns != 0 {
				t.Fatalf("disabled tail net stats = %+v, want Accepted=2 DelayedConns=0", st)
			}

			ln.SetConfig(wiretest.StreamConfig{
				TailRate:  0.25,
				TailDelay: 80 * time.Millisecond,
			})
			sc, cc := acceptPair()
			defer sc.Close()
			defer cc.Close()
			if _, ok := sc.(*wiretest.StreamConn); !ok {
				t.Fatalf("tail-only Accept returned %T, want *wiretest.StreamConn", sc)
			}
			if st := ln.Stats(); st.Accepted != 3 || st.DelayedConns != 1 {
				t.Fatalf("tail-only listener stats = %+v, want Accepted=3 DelayedConns=1", st)
			}
			if st := vnet.StreamStats(); st.Accepted != 3 || st.DelayedConns != 1 {
				t.Fatalf("tail-only net stats = %+v, want Accepted=3 DelayedConns=1", st)
			}

			var baseHits, tailHits int
			var buf [1]byte
			for i := range 40 {
				start := time.Now()
				if _, err := sc.Write([]byte{byte(i)}); err != nil {
					t.Fatalf("sc.Write[%d]: %v", i, err)
				}
				if _, err := io.ReadFull(cc, buf[:]); err != nil {
					t.Fatalf("cc.Read[%d]: %v", i, err)
				}
				d := time.Since(start)
				switch d {
				case 0:
					baseHits++
				case 80 * time.Millisecond:
					tailHits++
				default:
					t.Fatalf("stream chunk[%d] delay = %v, want 0 or 80ms", i, d)
				}
			}
			if baseHits == 0 || tailHits == 0 {
				t.Fatalf("expected bimodal stream delays, got baseHits=%d tailHits=%d", baseHits, tailHits)
			}
		})
	})

	t.Run("bimodal replay determinism across seeds", func(t *testing.T) {
		run := func(seed uint64, tailRate float64) []time.Duration {
			var out []time.Duration
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(seed)
				defer vnet.Close()
				vnet.SetStreamConfig(wiretest.StreamConfig{
					MinDelay:  5 * time.Millisecond,
					MaxDelay:  5 * time.Millisecond,
					TailRate:  tailRate,
					TailDelay: 50 * time.Millisecond,
				})
				ln := vnet.MustListen("tcp", "127.0.0.1:43002")
				srvCh := make(chan net.Conn, 1)
				go func() {
					sc, err := ln.Accept()
					if err == nil {
						srvCh <- sc
					}
				}()
				cc, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
				if err != nil {
					t.Fatalf("DialContext: %v", err)
				}
				defer cc.Close()
				sc := <-srvCh
				defer sc.Close()

				var buf [1]byte
				for range 32 {
					start := time.Now()
					if _, err := sc.Write([]byte("a")); err != nil {
						t.Fatalf("Write: %v", err)
					}
					if _, err := io.ReadFull(cc, buf[:]); err != nil {
						t.Fatalf("Read: %v", err)
					}
					out = append(out, time.Since(start))
				}
			})
			return out
		}

		r1 := run(7001, 0.25)
		r2 := run(7001, 0.25)
		r50 := run(7001, 0.50)
		rOther := run(7002, 0.25)
		extraAt50 := 0
		for i, d := range r1 {
			if d == 55*time.Millisecond && r50[i] != 55*time.Millisecond {
				t.Fatalf("chunk[%d] spiked at 0.25 (%v) but not at 0.50 (%v)", i, d, r50[i])
			}
			if d == 5*time.Millisecond && r50[i] == 55*time.Millisecond {
				extraAt50++
			}
		}
		if extraAt50 == 0 {
			t.Fatalf("TailRate=0.50 produced no extra stream spikes over TailRate=0.25 on seed 7001")
		}
		if !slices.Equal(r1, r2) {
			t.Fatalf("same seed stream tail diverged: %v vs %v", r1, r2)
		}
		if slices.Equal(r1, rOther) {
			t.Fatalf("different seeds produced identical stream tail delays: %v", r1)
		}
	})

	t.Run("large MinDelay and MaxJitter clamp TailDelay without panicking on Accept", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cfg  wiretest.StreamConfig
		}{
			{
				name: "MinDelay=MaxInt64 clamps TailDelay to 0",
				cfg: wiretest.StreamConfig{
					MinDelay:  time.Duration(math.MaxInt64),
					MaxDelay:  time.Duration(math.MaxInt64),
					TailRate:  1,
					TailDelay: 10 * time.Millisecond,
				},
			},
			{
				name: "MinDelay+MaxJitter near MaxInt64 clamps TailDelay safely",
				cfg: wiretest.StreamConfig{
					MinDelay:  time.Duration(math.MaxInt64 - 10),
					MaxDelay:  time.Duration(math.MaxInt64 - 10),
					MaxJitter: 6,
					TailRate:  1,
					TailDelay: 100,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(404)
					defer vnet.Close()
					vnet.SetStreamConfig(tc.cfg)
					ln := vnet.MustListen("tcp", "127.0.0.1:43003")

					srvCh := make(chan net.Conn, 1)
					errCh := make(chan error, 1)
					go func() {
						sc, err := ln.Accept()
						if err != nil {
							errCh <- err
							return
						}
						srvCh <- sc
					}()
					cc, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
					if err != nil {
						t.Fatalf("DialContext: %v", err)
					}
					defer cc.Close()
					var sc net.Conn
					select {
					case err := <-errCh:
						t.Fatalf("Accept: %v", err)
					case sc = <-srvCh:
						defer sc.Close()
					}
					if _, err := sc.Write([]byte("x")); err != nil {
						t.Fatalf("sc.Write with clamped max delay: %v", err)
					}
				})
			})
		}
	})
}

func TestNetTailConfigValidationPanics(t *testing.T) {
	vnet := wiretest.NewNet(505)
	defer vnet.Close()

	epA := vnet.MustListenPacket("udp", "127.0.0.1:44001")
	epB := vnet.MustListenPacket("udp", "127.0.0.1:44002")
	ln := vnet.MustListen("tcp", "127.0.0.1:44003")

	badPkt := []struct {
		name string
		cfg  wiretest.PacketConfig
	}{
		{"negative TailDelay", wiretest.PacketConfig{TailDelay: -1}},
		{"TailRate < 0", wiretest.PacketConfig{TailRate: -0.01}},
		{"TailRate > 1", wiretest.PacketConfig{TailRate: 1.01}},
		{"TailRate NaN", wiretest.PacketConfig{TailRate: math.NaN()}},
	}
	for _, tc := range badPkt {
		t.Run("PacketConfig/"+tc.name, func(t *testing.T) {
			expectWiretestPanic(t, func() { vnet.SetPacketConfig(tc.cfg) })
			expectWiretestPanic(t, func() { vnet.SetLinkPacketConfig(epA.LocalAddr(), epB.LocalAddr(), tc.cfg) })
		})
	}

	badStream := []struct {
		name string
		cfg  wiretest.StreamConfig
	}{
		{"negative HandshakeDelay", wiretest.StreamConfig{HandshakeDelay: -1}},
		{"negative TailDelay", wiretest.StreamConfig{TailDelay: -1}},
		{"TailRate < 0", wiretest.StreamConfig{TailRate: -0.01}},
		{"TailRate > 1", wiretest.StreamConfig{TailRate: 1.01}},
		{"TailRate NaN", wiretest.StreamConfig{TailRate: math.NaN()}},
	}
	for _, tc := range badStream {
		t.Run("StreamConfig/"+tc.name, func(t *testing.T) {
			expectWiretestPanic(t, func() { vnet.SetStreamConfig(tc.cfg) })
			expectWiretestPanic(t, func() { vnet.SetLinkStreamConfig(epA.LocalAddr(), ln.Addr(), tc.cfg) })
			expectWiretestPanic(t, func() { ln.SetConfig(tc.cfg) })
		})
	}
}

func TestStreamListenerSetDeadline(t *testing.T) {
	t.Run("NetPastDeadlineLeavesDialQueuedAndBlockedDialUntouched", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(901)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "127.0.0.1:45001")
			defer ln.Close()

			cli, err := vnet.DialContext(t.Context(), "tcp", "127.0.0.1:45001")
			if err != nil {
				t.Fatalf("DialContext into backlog: %v", err)
			}
			defer cli.Close()

			if err := ln.SetDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			_, err = ln.Accept()
			var opErr *net.OpError
			if !errors.Is(err, os.ErrDeadlineExceeded) || !errors.As(err, &opErr) || opErr.Op != "accept" || opErr.Net != "tcp" {
				t.Fatalf("Accept err = %#v, want *net.OpError{Op:\"accept\", Net:\"tcp\", Err:os.ErrDeadlineExceeded}", err)
			}
			if st := vnet.StreamStats(); st.Accepted != 0 || st.Dialed != 1 {
				t.Fatalf("StreamStats after accept timeout = %+v, want Accepted=0 Dialed=1", st)
			}

			vnet.Isolate(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 45001})
			if _, err := ln.Accept(); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Accept while isolated err = %v, want os.ErrDeadlineExceeded", err)
			}
			if st := vnet.StreamStats(); st.Partitioned != 0 || st.Held != 0 || st.Dialed != 1 || st.Accepted != 0 {
				t.Fatalf("StreamStats mutated on accept timeout: %+v", st)
			}
			vnet.HealAll()

			if err := ln.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept after heal and clear: %v", err)
			}
			_ = srv.Close()
		})
	})

	t.Run("NetFutureDeadlineShortenExtendClear", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(902)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "127.0.0.1:45002")
			defer ln.Close()

			start := time.Now()
			if err := ln.SetDeadline(start.Add(100 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			errCh := make(chan error, 1)
			go func() {
				_, err := ln.Accept()
				errCh <- err
			}()
			synctest.Wait()

			if err := ln.SetDeadline(start.Add(200 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(140 * time.Millisecond)
			synctest.Wait()
			select {
			case err := <-errCh:
				t.Fatalf("Accept returned early after extend: %v", err)
			default:
			}

			if err := ln.SetDeadline(start.Add(160 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Accept err = %v, want os.ErrDeadlineExceeded", err)
			}
			if got := time.Since(start); got != 160*time.Millisecond {
				t.Fatalf("elapsed = %v, want 160ms", got)
			}

			if err := ln.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			accCh := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					t.Error(err)
					return
				}
				accCh <- c
			}()
			synctest.Wait()
			if err := ln.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			select {
			case c := <-accCh:
				_ = c.Close()
				t.Fatal("Accept returned despite cleared deadline")
			default:
			}
			cli, err := vnet.DialContext(t.Context(), "tcp", "127.0.0.1:45002")
			if err != nil {
				t.Fatal(err)
			}
			srv := <-accCh
			_ = srv.Close()
			_ = cli.Close()
		})
	})

	t.Run("SetOnAcceptNotInvokedOnTimeoutAndReentrantSetDeadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(903)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "127.0.0.1:45003")
			defer ln.Close()

			var calls atomic.Int32
			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				calls.Add(1)
				if err := ln.SetDeadline(time.Now().Add(-time.Second)); err != nil {
					t.Errorf("reentrant SetDeadline: %v", err)
				}
			}})

			if err := ln.SetDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := ln.Accept(); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Accept err = %v, want os.ErrDeadlineExceeded", err)
			}
			if got := calls.Load(); got != 0 {
				t.Fatalf("onAccept called %d times on timeout, want 0", got)
			}

			if err := ln.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			cliCh := make(chan net.Conn, 1)
			go func() {
				c, err := vnet.DialContext(t.Context(), "tcp", "127.0.0.1:45003")
				if err != nil {
					t.Error(err)
					return
				}
				cliCh <- c
			}()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			cli := <-cliCh
			_ = srv.Close()
			_ = cli.Close()
			if got := calls.Load(); got != 1 {
				t.Fatalf("onAccept calls = %d, want 1", got)
			}
			if _, err := ln.Accept(); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("next Accept after reentrant past deadline = %v, want os.ErrDeadlineExceeded", err)
			}
		})
	})

	t.Run("PostCloseAndPostNetCloseSetDeadline", func(t *testing.T) {
		vnet1 := wiretest.NewNet(904)
		defer vnet1.Close()
		ln1 := vnet1.MustListen("tcp", "127.0.0.1:45004")
		if err := ln1.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ln1.SetDeadline(time.Now().Add(time.Second)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetDeadline after StreamListener.Close = %#v, want net.ErrClosed", err)
		}

		vnet2 := wiretest.NewNet(905)
		ln2 := vnet2.MustListen("tcp", "127.0.0.1:45005")
		if err := vnet2.Close(); err != nil {
			t.Fatal(err)
		}
		if err2 := ln2.SetDeadline(time.Now().Add(time.Second)); !errors.Is(err2, net.ErrClosed) {
			t.Fatalf("SetDeadline after Net.Close = %#v, want net.ErrClosed", err2)
		}
	})

	t.Run("ConcurrentRaceStress", func(t *testing.T) {
		vnet := wiretest.NewNet(906)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "127.0.0.1:45006")
		defer ln.Close()

		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = ln.SetDeadline(time.Now().Add(2 * time.Millisecond))
					_ = ln.SetDeadline(time.Time{})
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range 20 {
				_ = ln.SetDeadline(time.Now().Add(time.Millisecond))
				c, err := ln.Accept()
				if err == nil {
					_ = c.Close()
				} else if !errors.Is(err, os.ErrDeadlineExceeded) && !errors.Is(err, net.ErrClosed) {
					t.Errorf("unexpected Accept err: %v", err)
				}
			}
		}()
		time.Sleep(10 * time.Millisecond)
		close(stop)
		_ = ln.Close()
		wg.Wait()
	})
}

func TestNetBothEndpointsDisconnectCountsConnectionOnce(t *testing.T) {
	dialPair := func(t *testing.T, vnet *wiretest.Net, ln *wiretest.StreamListener) (*wiretest.StreamConn, *wiretest.StreamConn) {
		t.Helper()
		srvCh := make(chan *wiretest.StreamConn, 1)
		errCh := make(chan error, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				errCh <- err
				return
			}
			srvCh <- c.(*wiretest.StreamConn)
		}()
		rawCli, err := vnet.DialContext(t.Context(), "tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("DialContext: %v", err)
		}
		select {
		case err := <-errCh:
			t.Fatalf("Accept: %v", err)
			return nil, nil
		case srv := <-srvCh:
			return rawCli.(*wiretest.StreamConn), srv
		}
	}

	t.Run("BothCleanDisconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(701)
			defer vnet.Close()

			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			ln := vnet.MustListen("tcp", "127.0.0.1:0")
			defer ln.Close()

			cli, srv := dialPair(t, vnet, ln)
			defer cli.Close()
			defer srv.Close()

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())

			if _, err := cli.Write([]byte("abcd")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			if _, err := srv.Write([]byte("wxyz")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}

			cli.CutAfterBytes(wiretest.DirInbound, 2, false)
			srv.CutAfterBytes(wiretest.DirInbound, 2, false)

			var buf [4]byte
			if n, err := cli.Read(buf[:]); err != nil || n != 2 || string(buf[:n]) != "wx" {
				t.Fatalf("cli.Read = (%d, %q, %v), want (2, \"wx\", nil)", n, buf[:n], err)
			}
			if n, err := srv.Read(buf[:]); err != nil || n != 2 || string(buf[:n]) != "ab" {
				t.Fatalf("srv.Read = (%d, %q, %v), want (2, \"ab\", nil)", n, buf[:n], err)
			}

			st := ln.Stats()
			if st.Accepted != 1 || st.Disconnects != 1 || st.Resets != 0 {
				t.Fatalf("ln.Stats() = %+v, want Accepted=1 Disconnects=1 Resets=0", st)
			}
			if got := vnet.StreamStats(); got != st {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, st)
			}

			var sawCliToSrv, sawSrvToCli bool
			for _, ev := range tb.Events() {
				if ev.Kind != wiretest.TraceConnDisconnected {
					continue
				}
				if ev.From == cliAP && ev.To == srvAP {
					sawCliToSrv = true
				}
				if ev.From == srvAP && ev.To == cliAP {
					sawSrvToCli = true
				}
			}
			if !sawCliToSrv || !sawSrvToCli {
				t.Fatalf("TraceConnDisconnected events missing per-endpoint coverage: cli->srv=%v srv->cli=%v events=%+v", sawCliToSrv, sawSrvToCli, tb.Events())
			}
		})
	})

	t.Run("CleanThenResetDisconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(702)
			defer vnet.Close()

			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			ln := vnet.MustListen("tcp", "127.0.0.1:0")
			defer ln.Close()

			cli, srv := dialPair(t, vnet, ln)
			defer cli.Close()
			defer srv.Close()

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())

			if _, err := cli.Write([]byte("abcd")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			if _, err := srv.Write([]byte("wxyz")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}

			cli.CutAfterBytes(wiretest.DirInbound, 2, false)
			srv.CutAfterBytes(wiretest.DirInbound, 2, true)

			var buf [4]byte
			if n, err := cli.Read(buf[:]); err != nil || n != 2 || string(buf[:n]) != "wx" {
				t.Fatalf("cli.Read = (%d, %q, %v), want (2, \"wx\", nil)", n, buf[:n], err)
			}
			if n, err := srv.Read(buf[:]); err != nil || n != 2 || string(buf[:n]) != "ab" {
				t.Fatalf("srv.Read = (%d, %q, %v), want (2, \"ab\", nil)", n, buf[:n], err)
			}

			st := ln.Stats()
			if st.Accepted != 1 || st.Disconnects != 1 || st.Resets != 1 {
				t.Fatalf("ln.Stats() = %+v, want Accepted=1 Disconnects=1 Resets=1", st)
			}
			if got := vnet.StreamStats(); got != st {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, st)
			}

			var sawCliDisc, sawSrvReset bool
			for _, ev := range tb.Events() {
				if ev.Kind == wiretest.TraceConnDisconnected && ev.From == cliAP && ev.To == srvAP {
					sawCliDisc = true
				}
				if ev.Kind == wiretest.TraceConnReset && ev.From == srvAP && ev.To == cliAP {
					sawSrvReset = true
				}
			}
			if !sawCliDisc || !sawSrvReset {
				t.Fatalf("disconnect trace events missing: cliDisc=%v srvReset=%v events=%+v", sawCliDisc, sawSrvReset, tb.Events())
			}
		})
	})

	t.Run("BothResetDisconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(703)
			defer vnet.Close()

			tb := wiretest.NewTraceBuffer(64)
			vnet.AddObserver(tb)

			ln := vnet.MustListen("tcp", "127.0.0.1:0")
			defer ln.Close()

			cli, srv := dialPair(t, vnet, ln)
			defer cli.Close()
			defer srv.Close()

			cliAP := netip.MustParseAddrPort(cli.LocalAddr().String())
			srvAP := netip.MustParseAddrPort(srv.LocalAddr().String())

			cli.DropNext(wiretest.DirOutbound, wiretest.DropReset)
			srv.DropNext(wiretest.DirOutbound, wiretest.DropReset)

			if _, err := cli.Write([]byte("a")); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("cli.Write = %v, want ErrDisconnected", err)
			}
			if _, err := srv.Write([]byte("b")); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("srv.Write = %v, want ErrDisconnected", err)
			}

			st := ln.Stats()
			if st.Accepted != 1 || st.Disconnects != 1 || st.Resets != 1 {
				t.Fatalf("ln.Stats() = %+v, want Accepted=1 Disconnects=1 Resets=1", st)
			}
			if got := vnet.StreamStats(); got != st {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, st)
			}

			var sawCliReset, sawSrvReset bool
			for _, ev := range tb.Events() {
				if ev.Kind != wiretest.TraceConnReset {
					continue
				}
				if ev.From == cliAP && ev.To == srvAP {
					sawCliReset = true
				}
				if ev.From == srvAP && ev.To == cliAP {
					sawSrvReset = true
				}
			}
			if !sawCliReset || !sawSrvReset {
				t.Fatalf("TraceConnReset events missing per-endpoint coverage: cli->srv=%v srv->cli=%v events=%+v", sawCliReset, sawSrvReset, tb.Events())
			}
		})
	})
}
