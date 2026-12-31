package wiretest_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func recvAllNow(t *testing.T, ep *wiretest.PacketEndpoint) []string {
	t.Helper()
	var got []string
	buf := make([]byte, 128)
	for {
		n, _, ok := ep.TryReadFrom(buf)
		if !ok {
			return got
		}
		got = append(got, string(buf[:n]))
	}
}

type packetHookSlot struct {
	mu     sync.Mutex
	remove func()
}

func (s *packetHookSlot) Set(vnet *wiretest.Net, fn func(wiretest.PacketInfo) wiretest.PacketAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.remove != nil {
		s.remove()
		s.remove = nil
	}
	if fn != nil {
		s.remove = vnet.AddPacketHook(fn)
	}
}

func TestNetOnPacketDropBySeqAndLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		a := vnet.MustListenPacket("udp", "10.0.0.1:1001")
		b := vnet.MustListenPacket("udp", "10.0.0.2:1002")
		c := vnet.MustListenPacket("udp", "10.0.0.3:1003")
		defer a.Close()
		defer b.Close()
		defer c.Close()

		aAP := netip.MustParseAddrPort("10.0.0.1:1001")
		bAP := netip.MustParseAddrPort("10.0.0.2:1002")
		cAP := netip.MustParseAddrPort("10.0.0.3:1003")

		var seen []string
		vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			seen = append(seen, fmt.Sprintf("%s->%s#%d:%s", info.From, info.To, info.Seq, info.Data))
			if info.From == aAP && info.To == bAP && info.Seq == 3 {
				return wiretest.PacketAction{}.Drop()
			}
			return wiretest.PacketAction{}
		})

		for i := 1; i <= 4; i++ {
			if _, err := a.WriteTo([]byte(fmt.Sprintf("a%d", i)), b.LocalAddr()); err != nil {
				t.Fatalf("a WriteTo %d: %v", i, err)
			}
		}
		if _, err := c.WriteTo([]byte("c1"), b.LocalAddr()); err != nil {
			t.Fatalf("c WriteTo: %v", err)
		}

		wantSeen := []string{
			fmt.Sprintf("%s->%s#1:a1", aAP, bAP),
			fmt.Sprintf("%s->%s#2:a2", aAP, bAP),
			fmt.Sprintf("%s->%s#3:a3", aAP, bAP),
			fmt.Sprintf("%s->%s#4:a4", aAP, bAP),
			fmt.Sprintf("%s->%s#1:c1", cAP, bAP),
		}
		if len(seen) != len(wantSeen) {
			t.Fatalf("seen = %v, want %v", seen, wantSeen)
		}
		for i := range wantSeen {
			if seen[i] != wantSeen[i] {
				t.Fatalf("seen[%d] = %q, want %q", i, seen[i], wantSeen[i])
			}
		}

		got := recvAllNow(t, b)
		wantGot := []string{"a1", "a2", "a4", "c1"}
		if len(got) != len(wantGot) {
			t.Fatalf("received = %v, want %v", got, wantGot)
		}
		for i := range wantGot {
			if got[i] != wantGot[i] {
				t.Fatalf("received[%d] = %q, want %q", i, got[i], wantGot[i])
			}
		}

		stats := vnet.PacketStats()
		if stats.Sent != 5 || stats.Delivered != 4 || stats.Dropped != 1 {
			t.Fatalf("stats = %+v, want Sent=5 Delivered=4 Dropped=1", stats)
		}
	})
}

func TestNetOnPacketDelayAndReordering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(2)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay:  50 * time.Millisecond,
			TailRate:  1.0,
			TailDelay: 500 * time.Millisecond,
		})

		a := vnet.MustListenPacket("udp", "10.0.0.1:2001")
		b := vnet.MustListenPacket("udp", "10.0.0.2:2002")
		defer a.Close()
		defer b.Close()

		vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			switch info.Seq {
			case 1:
				return wiretest.PacketAction{}.Delay(80 * time.Millisecond)
			case 2:
				return wiretest.PacketAction{}.Delay(0)
			case 3:
				return wiretest.PacketAction{}.Delay(30 * time.Millisecond)
			default:
				return wiretest.PacketAction{}
			}
		})

		for _, msg := range []string{"p1", "p2", "p3"} {
			if _, err := a.WriteTo([]byte(msg), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo %s: %v", msg, err)
			}
		}

		// Delay(0) overrides MinDelay and TailDelay immediately.
		if got := recvAllNow(t, b); len(got) != 1 || got[0] != "p2" {
			t.Fatalf("at t=0 got %v, want [p2]", got)
		}

		time.Sleep(29 * time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 0 {
			t.Fatalf("at t=29ms got %v, want empty", got)
		}

		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 1 || got[0] != "p3" {
			t.Fatalf("at t=30ms got %v, want [p3]", got)
		}

		time.Sleep(49 * time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 0 {
			t.Fatalf("at t=79ms got %v, want empty", got)
		}

		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 1 || got[0] != "p1" {
			t.Fatalf("at t=80ms got %v, want [p1]", got)
		}

		stats := vnet.PacketStats()
		if stats.Reordered != 1 {
			t.Fatalf("Reordered = %d, want 1", stats.Reordered)
		}
	})
}

func TestNetOnPacketTruncateCorruptAndReplace(t *testing.T) {
	t.Run("truncate and corrupt ordering", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(3)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:3001")
			b := vnet.MustListenPacket("udp", "10.0.0.2:3002")
			defer a.Close()
			defer b.Close()

			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				switch info.Seq {
				case 1:
					return wiretest.PacketAction{}.Truncate(0)
				case 2:
					return wiretest.PacketAction{}.Truncate(3)
				case 3:
					return wiretest.PacketAction{}.Truncate(99)
				case 4:
					return wiretest.PacketAction{}.Corrupt(1, 0x0f).Corrupt(2, 0x01)
				case 5:
					return wiretest.PacketAction{}.Corrupt(10, 0xff)
				case 6:
					return wiretest.PacketAction{}.Corrupt(0, 0)
				case 7:
					// Corrupt index 3 is cut away by Truncate(2), so only Truncated increments.
					return wiretest.PacketAction{}.Truncate(2).Corrupt(3, 0xff)
				case 8:
					return wiretest.PacketAction{}.Truncate(2).Corrupt(1, 0x20)
				default:
					return wiretest.PacketAction{}
				}
			})

			for i := 0; i < 8; i++ {
				if _, err := a.WriteTo([]byte("abcde"), b.LocalAddr()); err != nil {
					t.Fatalf("WriteTo %d: %v", i+1, err)
				}
			}

			got := recvAllNow(t, b)
			want := []string{
				"",
				"abc",
				"abcde",
				string([]byte{'a', 'b', 'c' ^ 0x01, 'd', 'e'}),
				"abcde",
				"abcde",
				"ab",
				string([]byte{'a', 'b' ^ 0x20}),
			}
			if len(got) != len(want) {
				t.Fatalf("got %q, want %q", got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("pkt %d: got %x, want %x", i+1, got[i], want[i])
				}
			}

			stats := vnet.PacketStats()
			if stats.Truncated != 4 || stats.Corrupted != 2 {
				t.Fatalf("stats = %+v, want Truncated=4 Corrupted=2", stats)
			}
		})
	})

	t.Run("replace copies safely and avoids double counting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(4)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:3003")
			b := vnet.MustListenPacket("udp", "10.0.0.2:3004")
			defer a.Close()
			defer b.Close()

			src := []byte("hello")
			reusable := wiretest.PacketAction{}.Replace(src).Corrupt(0, 0x01)
			src[0] = 'X' // Must not affect reusable.

			empty := wiretest.PacketAction{}.Replace(nil)
			prefix := wiretest.PacketAction{}.Replace([]byte("ab"))
			nonPrefixShort := wiretest.PacketAction{}.Replace([]byte("xy"))
			same := wiretest.PacketAction{}.Replace([]byte("abcd"))

			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				switch info.Seq {
				case 1, 2:
					return reusable
				case 3:
					return empty
				case 4:
					return prefix
				case 5:
					return nonPrefixShort
				case 6:
					return same
				default:
					return wiretest.PacketAction{}
				}
			})

			for i := 0; i < 6; i++ {
				if _, err := a.WriteTo([]byte("abcd"), b.LocalAddr()); err != nil {
					t.Fatalf("WriteTo %d: %v", i+1, err)
				}
			}

			got := recvAllNow(t, b)
			want := []string{
				string([]byte{'h' ^ 0x01, 'e', 'l', 'l', 'o'}),
				string([]byte{'h' ^ 0x01, 'e', 'l', 'l', 'o'}),
				"",
				"ab",
				"xy",
				"abcd",
			}
			if len(got) != len(want) {
				t.Fatalf("got %q, want %q", got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("pkt %d: got %x, want %x", i+1, got[i], want[i])
				}
			}

			stats := vnet.PacketStats()
			// Seq 1,2: corrupted (once each, no double-count); Seq 3: empty prefix of "abcd" -> truncated;
			// Seq 4: "ab" prefix of "abcd" -> truncated; Seq 5: shorter non-prefix "xy" -> corrupted;
			// Seq 6: identical -> neither.
			if stats.Truncated != 2 || stats.Corrupted != 3 {
				t.Fatalf("stats = %+v, want Truncated=2 Corrupted=3", stats)
			}
		})
	})
}

func TestNetOnPacketDuplicateAndOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(5)
		defer vnet.Close()

		a := vnet.MustListenPacket("udp", "10.0.0.1:4001")
		b := vnet.MustListenPacket("udp", "10.0.0.2:4002")
		defer a.Close()
		defer b.Close()

		vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			switch info.Seq {
			case 1:
				return wiretest.PacketAction{}.Replace([]byte("dup0")).Duplicate(0)
			case 2:
				return wiretest.PacketAction{}.Corrupt(0, 0x20).Duplicate(25 * time.Millisecond)
			case 3:
				return wiretest.PacketAction{}.Delay(time.Duration(math.MaxInt64 - 5)).Duplicate(20)
			default:
				return wiretest.PacketAction{}
			}
		})

		if _, err := a.WriteTo([]byte("x"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo 1: %v", err)
		}
		if got := recvAllNow(t, b); len(got) != 2 || got[0] != "dup0" || got[1] != "dup0" {
			t.Fatalf("dup0 got %v, want [dup0 dup0]", got)
		}

		if _, err := a.WriteTo([]byte("abc"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo 2: %v", err)
		}
		wantCorrupt := string([]byte{'a' ^ 0x20, 'b', 'c'})
		if got := recvAllNow(t, b); len(got) != 1 || got[0] != wantCorrupt {
			t.Fatalf("at t=0 dup25 got %v, want [%s]", got, wantCorrupt)
		}
		time.Sleep(24 * time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 0 {
			t.Fatalf("at t=24ms got %v, want empty", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := recvAllNow(t, b); len(got) != 1 || got[0] != wantCorrupt {
			t.Fatalf("at t=25ms dup25 got %v, want [%s]", got, wantCorrupt)
		}

		// Overflow clamping must not wrap negative and deliver immediately.
		if _, err := a.WriteTo([]byte("far"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo 3: %v", err)
		}
		if got := recvAllNow(t, b); len(got) != 0 {
			t.Fatalf("clamped max delay delivered early: %v", got)
		}
		if inFlight := vnet.InFlightPackets(); inFlight != 2 {
			t.Fatalf("InFlightPackets = %d, want 2", inFlight)
		}

		stats := vnet.PacketStats()
		if stats.Duplicated != 3 {
			t.Fatalf("Duplicated = %d, want 3", stats.Duplicated)
		}
	})
}

func TestNetOnPacketHoldAndPrecedence(t *testing.T) {
	t.Run("per-packet hold and duplicate release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(6)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:5001")
			b := vnet.MustListenPacket("udp", "10.0.0.2:5002")
			defer a.Close()
			defer b.Close()

			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				switch info.Seq {
				case 1:
					return wiretest.PacketAction{}.Hold()
				case 2:
					return wiretest.PacketAction{}.Hold().Duplicate(0)
				case 3:
					return wiretest.PacketAction{}.Hold()
				default:
					return wiretest.PacketAction{}
				}
			})

			for _, msg := range []string{"h1", "h2"} {
				if _, err := a.WriteTo([]byte(msg), b.LocalAddr()); err != nil {
					t.Fatalf("WriteTo %s: %v", msg, err)
				}
			}
			if got := vnet.HeldPackets(); got != 3 {
				t.Fatalf("HeldPackets = %d, want 3", got)
			}
			if got := recvAllNow(t, b); len(got) != 0 {
				t.Fatalf("held packets delivered early: %v", got)
			}
			if n := vnet.Release(a.LocalAddr(), b.LocalAddr()); n != 3 {
				t.Fatalf("Release = %d, want 3", n)
			}
			got := recvAllNow(t, b)
			want := []string{"h1", "h2", "h2"}
			if len(got) != len(want) {
				t.Fatalf("got %v, want %v", got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("got[%d] = %q, want %q", i, got[i], want[i])
				}
			}

			// Partition before ReleaseAll counts as Partitioned.
			if _, err := a.WriteTo([]byte("h3"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo h3: %v", err)
			}
			vnet.SetPartition(a.LocalAddr(), b.LocalAddr(), true)
			if n := vnet.ReleaseAll(); n != 0 {
				t.Fatalf("ReleaseAll while partitioned = %d, want 0", n)
			}
			stats := vnet.PacketStats()
			if stats.Held != 4 || stats.Released != 3 || stats.Partitioned != 1 {
				t.Fatalf("stats = %+v, want Held=4 Released=3 Partitioned=1", stats)
			}
		})
	})

	t.Run("active Net.Hold overridden by Drop and kept until cleared", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:5003")
			b := vnet.MustListenPacket("udp", "10.0.0.2:5004")
			defer a.Close()
			defer b.Close()

			vnet.Hold(a.LocalAddr(), b.LocalAddr())
			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				if info.Seq == 1 {
					return wiretest.PacketAction{}.Drop()
				}
				return wiretest.PacketAction{}.Hold()
			})

			if _, err := a.WriteTo([]byte("dropme"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 1: %v", err)
			}
			if _, err := a.WriteTo([]byte("keepme"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 2: %v", err)
			}
			if got := vnet.HeldPackets(); got != 1 {
				t.Fatalf("HeldPackets = %d, want 1", got)
			}
			// Releasing a different target leaves active Hold in place.
			if n := vnet.Release(b.LocalAddr(), a.LocalAddr()); n != 0 {
				t.Fatalf("unrelated Release = %d, want 0", n)
			}
			if n := vnet.Release(a.LocalAddr(), b.LocalAddr()); n != 1 {
				t.Fatalf("Release = %d, want 1", n)
			}
			if got := recvAllNow(t, b); len(got) != 1 || got[0] != "keepme" {
				t.Fatalf("got %v, want [keepme]", got)
			}
			stats := vnet.PacketStats()
			if stats.Dropped != 1 || stats.Held != 1 || stats.Released != 1 {
				t.Fatalf("stats = %+v, want Dropped=1 Held=1 Released=1", stats)
			}
		})
	})

	t.Run("partition and isolate precedence", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(8)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:5005")
			b := vnet.MustListenPacket("udp", "10.0.0.2:5006")
			defer a.Close()
			defer b.Close()

			calls := 0
			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				calls++
				if calls == 1 {
					vnet.SetPartition(a.LocalAddr(), b.LocalAddr(), true)
					return wiretest.PacketAction{}.Delay(0)
				}
				vnet.Isolate(b.LocalAddr())
				return wiretest.PacketAction{}.Hold()
			})

			// Reentrant SetPartition inside hook wins.
			if _, err := a.WriteTo([]byte("p1"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 1: %v", err)
			}
			// Already partitioned: hook is skipped.
			if _, err := a.WriteTo([]byte("p2"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 2: %v", err)
			}
			if calls != 1 {
				t.Fatalf("calls = %d, want 1", calls)
			}

			vnet.Heal(a.LocalAddr())
			// Reentrant Isolate inside hook wins over Hold.
			if _, err := a.WriteTo([]byte("p3"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 3: %v", err)
			}
			// Already isolated: hook is skipped.
			if _, err := a.WriteTo([]byte("p4"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 4: %v", err)
			}
			if calls != 2 {
				t.Fatalf("calls = %d, want 2", calls)
			}

			stats := vnet.PacketStats()
			if stats.Sent != 4 || stats.Partitioned != 4 || stats.Delivered != 0 || stats.Held != 0 {
				t.Fatalf("stats = %+v, want Sent=4 Partitioned=4 Delivered=0 Held=0", stats)
			}
		})
	})
}

func TestNetOnPacketReentrancyAndMutationIsolation(t *testing.T) {
	t.Run("reentrant Net calls and close inside hook", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(9)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:6001")
			b := vnet.MustListenPacket("udp", "10.0.0.2:6002")
			defer a.Close()
			defer b.Close()

			callerBuf := []byte("orig")
			var hook packetHookSlot
			hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
				_ = vnet.PacketStats()
				vnet.SetPacketConfig(wiretest.PacketConfig{DropRate: 1.0})
				vnet.SetLinkPacketConfig(a.LocalAddr(), b.LocalAddr(), wiretest.PacketConfig{DropRate: 0})
				info.Data[0] = 'Z'
				hook.Set(vnet, nil)
				return wiretest.PacketAction{}
			})

			if _, err := a.WriteTo(callerBuf, b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo 1: %v", err)
			}
			if !bytes.Equal(callerBuf, []byte("orig")) {
				t.Fatalf("caller buffer mutated: %q", callerBuf)
			}
			if got := recvAllNow(t, b); len(got) != 1 || got[0] != "orig" {
				t.Fatalf("delivered = %v, want [orig]", got)
			}

			// Closing endpoint inside hook returns net.ErrClosed without incrementing Sent.
			before := vnet.PacketStats().Sent
			hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
				_ = a.Close()
				return wiretest.PacketAction{}
			})
			if _, err := a.WriteTo([]byte("x"), b.LocalAddr()); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("WriteTo after endpoint close err = %v, want net.ErrClosed", err)
			}
			if after := vnet.PacketStats().Sent; after != before {
				t.Fatalf("Sent incremented on closed endpoint: %d -> %d", before, after)
			}

			// Closing Net inside hook returns net.ErrClosed without incrementing Sent.
			hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
				_ = vnet.Close()
				return wiretest.PacketAction{}
			})
			if _, err := b.WriteTo([]byte("y"), b.LocalAddr()); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("WriteTo after Net close err = %v, want net.ErrClosed", err)
			}
			if after := vnet.PacketStats().Sent; after != before {
				t.Fatalf("Sent incremented on closed Net: %d -> %d", before, after)
			}
		})
	})

	t.Run("write deadline expiring during hook", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(10)
			defer vnet.Close()

			a := vnet.MustListenPacket("udp", "10.0.0.1:6003")
			b := vnet.MustListenPacket("udp", "10.0.0.2:6004")
			defer a.Close()
			defer b.Close()

			if err := a.SetWriteDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatalf("SetWriteDeadline: %v", err)
			}
			entered := make(chan struct{})
			proceed := make(chan struct{})
			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				close(entered)
				<-proceed
				return wiretest.PacketAction{}
			})

			errCh := make(chan error, 1)
			go func() {
				_, err := a.WriteTo([]byte("late"), b.LocalAddr())
				errCh <- err
			}()

			<-entered
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			close(proceed)

			if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("WriteTo err = %v, want os.ErrDeadlineExceeded", err)
			}
			if stats := vnet.PacketStats(); stats.Sent != 0 || stats.Delivered != 0 {
				t.Fatalf("stats = %+v, want Sent=0 Delivered=0", stats)
			}
		})
	})

	t.Run("concurrent writers swap and clear hook", func(t *testing.T) {
		vnet := wiretest.NewNet(11)
		defer vnet.Close()

		a := vnet.MustListenPacket("udp", "10.0.0.1:6005")
		b := vnet.MustListenPacket("udp", "10.0.0.2:6006")
		defer a.Close()
		defer b.Close()

		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 25; j++ {
					_, _ = a.WriteTo([]byte("msg"), b.LocalAddr())
				}
			}()
		}
		var hook packetHookSlot
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if j%2 == 0 {
					hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
						return wiretest.PacketAction{}.Drop()
					})
				} else {
					hook.Set(vnet, nil)
				}
			}
		}()
		wg.Wait()
	})
}

func TestNetOnPacketPanicsAndClosedNet(t *testing.T) {
	mustPanic(t, "Delay(-1)", func() { _ = wiretest.PacketAction{}.Delay(-1) })
	mustPanic(t, "Truncate(-1)", func() { _ = wiretest.PacketAction{}.Truncate(-1) })
	mustPanic(t, "Corrupt(-1, 1)", func() { _ = wiretest.PacketAction{}.Corrupt(-1, 1) })
	mustPanic(t, "Duplicate(-1)", func() { _ = wiretest.PacketAction{}.Duplicate(-1) })

	vnet := wiretest.NewNet(12)
	called := false
	vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		called = true
		return wiretest.PacketAction{}
	})
	if err := vnet.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		called = true
		return wiretest.PacketAction{}
	})
	if called {
		t.Fatal("hook invoked on closed Net")
	}
}

func TestNetOnPacketPacketConfigInteractionAndSeqContinuity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(13)
		defer vnet.Close()
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay:     10 * time.Millisecond,
			DropRate:     1.0,
			TruncateRate: 1.0,
			CorruptRate:  1.0,
			DupRate:      1.0,
			QueueCap:     1,
		})

		a := vnet.MustListenPacket("udp", "10.0.0.1:7001")
		b := vnet.MustListenPacket("udp", "10.0.0.2:7002")
		defer a.Close()
		defer b.Close()

		var seqs []uint64
		var hook packetHookSlot
		hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
			seqs = append(seqs, info.Seq)
			switch info.Seq {
			case 1:
				// Zero action preserves DropRate: 1.0.
				return wiretest.PacketAction{}
			case 2, 3:
				// Explicit Corrupt bypasses DropRate/TruncateRate/DupRate, keeps MinDelay and QueueCap.
				return wiretest.PacketAction{}.Corrupt(0, 0x01)
			default:
				return wiretest.PacketAction{}
			}
		})

		for i := 0; i < 3; i++ {
			if _, err := a.WriteTo([]byte("ok"), b.LocalAddr()); err != nil {
				t.Fatalf("WriteTo %d: %v", i+1, err)
			}
		}
		// Cleared hook: Seq still advances across probabilistic drop.
		hook.Set(vnet, nil)
		if _, err := a.WriteTo([]byte("drop4"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo 4: %v", err)
		}
		hook.Set(vnet, func(info wiretest.PacketInfo) wiretest.PacketAction {
			seqs = append(seqs, info.Seq)
			return wiretest.PacketAction{}.Drop()
		})
		if _, err := a.WriteTo([]byte("drop5"), b.LocalAddr()); err != nil {
			t.Fatalf("WriteTo 5: %v", err)
		}

		if got := recvAllNow(t, b); len(got) != 0 {
			t.Fatalf("expected MinDelay=10ms to still apply, got %v", got)
		}
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()

		got := recvAllNow(t, b)
		wantCorrupt := string([]byte{'o' ^ 0x01, 'k'})
		if len(got) != 1 || got[0] != wantCorrupt {
			t.Fatalf("got %v, want single %q (QueueCap=1)", got, wantCorrupt)
		}

		wantSeqs := []uint64{1, 2, 3, 5}
		if len(seqs) != len(wantSeqs) {
			t.Fatalf("seqs = %v, want %v", seqs, wantSeqs)
		}
		for i := range wantSeqs {
			if seqs[i] != wantSeqs[i] {
				t.Fatalf("seqs[%d] = %d, want %d", i, seqs[i], wantSeqs[i])
			}
		}

		stats := vnet.PacketStats()
		if stats.Sent != 5 || stats.Dropped != 4 || stats.QueueDropped != 1 || stats.Delivered != 1 || stats.Truncated != 0 || stats.Duplicated != 0 || stats.Corrupted != 2 {
			t.Fatalf("stats = %+v", stats)
		}
	})
}

func TestNetOnPacketDeterministicFaultPlan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type faultChoice struct {
			name   string
			action wiretest.PacketAction
			expect string
		}
		choices := []faultChoice{
			{name: "drop", action: wiretest.PacketAction{}.Drop(), expect: "dropped"},
			{name: "truncate", action: wiretest.PacketAction{}.Truncate(1), expect: "a"},
			{name: "corrupt", action: wiretest.PacketAction{}.Corrupt(0, 0x01), expect: string([]byte{'a' ^ 0x01, 'b'})},
			{name: "dup", action: wiretest.PacketAction{}.Duplicate(0), expect: "dup"},
		}
		runPlan := func(plan map[uint64]wiretest.PacketAction) []string {
			vnet := wiretest.NewNet(0)
			defer vnet.Close()
			a := vnet.MustListenPacket("udp", "10.0.0.1:8001")
			b := vnet.MustListenPacket("udp", "10.0.0.2:8002")
			defer a.Close()
			defer b.Close()
			vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
				return plan[info.Seq]
			})
			for seq := uint64(1); seq <= 3; seq++ {
				if _, err := a.WriteTo([]byte("ab"), b.LocalAddr()); err != nil {
					t.Fatalf("WriteTo %d: %v", seq, err)
				}
			}
			return recvAllNow(t, b)
		}

		// Enumerate single-fault plans.
		for seq := uint64(1); seq <= 3; seq++ {
			for _, c := range choices {
				plan := map[uint64]wiretest.PacketAction{seq: c.action}
				got := runPlan(plan)
				switch c.expect {
				case "dropped":
					if len(got) != 2 {
						t.Fatalf("single %s@%d: got %v, want 2 packets", c.name, seq, got)
					}
				case "dup":
					if len(got) != 4 {
						t.Fatalf("single %s@%d: got %v, want 4 packets", c.name, seq, got)
					}
				default:
					if len(got) != 3 || got[seq-1] != c.expect {
						t.Fatalf("single %s@%d: got %v, want pkt %d=%q", c.name, seq, got, seq, c.expect)
					}
				}
			}
		}

		// Enumerate a double-fault pair plan (drop + truncate).
		for s1 := uint64(1); s1 <= 3; s1++ {
			for s2 := s1 + 1; s2 <= 3; s2++ {
				got := runPlan(map[uint64]wiretest.PacketAction{
					s1: wiretest.PacketAction{}.Drop(),
					s2: wiretest.PacketAction{}.Truncate(1),
				})
				var want []string
				for seq := uint64(1); seq <= 3; seq++ {
					switch seq {
					case s1:
					case s2:
						want = append(want, "a")
					default:
						want = append(want, "ab")
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("pair drop@%d+trunc@%d: got %v, want %v", s1, s2, got, want)
				}
			}
		}
	})
}
