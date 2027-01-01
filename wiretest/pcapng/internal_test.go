package pcapng

import (
	"bytes"
	"context"
	"io"
	"net/netip"
	"testing"
	"testing/synctest"

	"github.com/amikai/antlion/wiretest"
)

func TestWriterCanceledHandshakesDoNotRetainTCPFlows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		var buf bytes.Buffer
		w := NewWriter(&buf)
		detach := vnet.AddObserver(w)
		defer detach()

		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		var cancelCurrent context.CancelFunc
		ln.AddConnHook(wiretest.ConnHook{
			OnHandshake: func(wiretest.ConnInfo) {
				if cancelCurrent != nil {
					cancelCurrent()
				}
			},
		})

		for i := range 100 {
			ctx, cancel := context.WithCancel(context.Background())
			cancelCurrent = cancel
			conn, err := vnet.DialContext(ctx, "tcp", "10.0.0.1:8080")
			cancel()
			if err == nil {
				_ = conn.Close()
				t.Fatalf("dial %d unexpectedly succeeded", i)
			}
		}

		_ = ln.Close()
		_ = vnet.Close()
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		w.mu.Lock()
		active := len(w.tcpFlows)
		w.mu.Unlock()
		if active != 0 {
			t.Fatalf("len(tcpFlows) = %d after 100 canceled dials, want 0", active)
		}
	})
}

func TestWriterTeardownOrdersLeaveNoActiveTCPFlows(t *testing.T) {
	t.Run("disconnect-then-closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			var buf bytes.Buffer
			w := NewWriter(&buf)
			detach := vnet.AddObserver(w)
			defer detach()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}

			cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirOutbound, 1, false)
			if _, err := cli.Write([]byte{'x'}); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			_ = cli.Close()
			_ = srv.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			w.mu.Lock()
			active := len(w.tcpFlows)
			w.mu.Unlock()
			if active != 0 {
				t.Fatalf("len(tcpFlows) = %d after disconnect-then-closed, want 0", active)
			}
		})
	})

	t.Run("closed-then-disconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			var buf bytes.Buffer
			w := NewWriter(&buf)
			detach := vnet.AddObserver(w)
			defer detach()

			ln := vnet.MustListen("tcp", "10.0.0.1:8080")
			defer ln.Close()

			cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}

			cli.(*wiretest.StreamConn).CutAfterBytes(wiretest.DirInbound, 1, false)
			if _, err := srv.Write([]byte{'x'}); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}
			if err := srv.Close(); err != nil {
				t.Fatalf("srv.Close: %v", err)
			}
			var one [1]byte
			if _, err := io.ReadFull(cli, one[:]); err != nil {
				t.Fatalf("cli ReadFull: %v", err)
			}
			_ = cli.Close()

			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			w.mu.Lock()
			active := len(w.tcpFlows)
			w.mu.Unlock()
			if active != 0 {
				t.Fatalf("len(tcpFlows) = %d after closed-then-disconnect, want 0", active)
			}
		})
	})
}

func TestWriterClosedFlowsCacheIsBounded(t *testing.T) {
	for _, useConnSeq := range []bool{false, true} {
		name := "tuple-key"
		if useConnSeq {
			name = "conn-seq-key"
		}
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf)
			srv := netip.MustParseAddrPort("10.0.0.1:8080")
			for i := range maxRecentClosedFlows * 3 {
				cli := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 1, 1}), uint16(10000+i))
				var connSeq uint64
				if useConnSeq {
					connSeq = uint64(i + 1)
				}
				w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 1), ConnSeq: connSeq, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
				w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 2), ConnSeq: connSeq, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
				w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 3), ConnSeq: connSeq, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			w.mu.Lock()
			active := len(w.tcpFlows)
			closedLen := len(w.closedFlows)
			ringLen := len(w.closedRing)
			w.mu.Unlock()
			if active != 0 {
				t.Fatalf("len(tcpFlows) = %d, want 0", active)
			}
			if closedLen > maxRecentClosedFlows {
				t.Fatalf("len(closedFlows) = %d, exceeds cap %d", closedLen, maxRecentClosedFlows)
			}
			if ringLen != maxRecentClosedFlows {
				t.Fatalf("len(closedRing) = %d, want %d", ringLen, maxRecentClosedFlows)
			}
		})
	}
}

func TestWriterOrphanAcceptAndDisconnectDoNotPopulateActiveFlows(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	cli := netip.MustParseAddrPort("10.0.0.2:40000")
	srv := netip.MustParseAddrPort("10.0.0.1:8080")

	w.OnEvent(wiretest.TraceEvent{Seq: 1, ConnSeq: 10, Kind: wiretest.TraceConnAccepted, From: cli, To: srv, Reason: "accept"}, nil)
	w.OnEvent(wiretest.TraceEvent{Seq: 2, ConnSeq: 11, Kind: wiretest.TraceConnDisconnected, From: cli, To: srv, Reason: "disconnect"}, nil)
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := w.Count(); got != 2 {
		t.Fatalf("Count() = %d, want 2", got)
	}

	w.mu.Lock()
	active := len(w.tcpFlows)
	_, closedHas11 := w.closedFlows[tcpFlowKey{connSeq: 11}]
	w.mu.Unlock()
	if active != 0 {
		t.Fatalf("len(tcpFlows) = %d, want 0", active)
	}
	if !closedHas11 {
		t.Fatal("expected orphan TraceConnDisconnected to be recorded in closedFlows")
	}
}

func TestWriterOnAcceptCloseDoesNotRetainActiveFlowsBeforeFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		var buf bytes.Buffer
		w := NewWriter(&buf)
		detach := vnet.AddObserver(w)
		defer detach()

		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		defer ln.Close()
		ln.AddConnHook(wiretest.ConnHook{
			OnAccept: func(info wiretest.ConnInfo) {
				_ = info.Conn.Close()
			},
		})

		for i := range 100 {
			cli, err := vnet.Dial("tcp", "10.0.0.1:8080")
			if err != nil {
				t.Fatalf("dial %d: %v", i, err)
			}
			_ = cli.Close()
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("accept %d: %v", i, err)
			}
			_ = srv.Close()
		}

		w.mu.Lock()
		active := len(w.tcpFlows)
		closedLen := len(w.closedFlows)
		w.mu.Unlock()
		if active != 0 {
			t.Fatalf("len(tcpFlows) = %d before Flush after 100 OnAccept-closed conns, want 0", active)
		}
		if closedLen != 100 {
			t.Fatalf("len(closedFlows) = %d, want 100 (bounded by %d)", closedLen, maxRecentClosedFlows)
		}
	})
}

func TestWriterResetAndTimeoutMoveActiveFlowsToClosedCache(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	srv := netip.MustParseAddrPort("10.0.0.1:8080")
	for i := range maxRecentClosedFlows * 2 {
		cli := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 2, 1}), uint16(10000+i))
		connSeq := uint64(i + 1)
		w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 1), ConnSeq: connSeq, Kind: wiretest.TraceConnDialed, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 2), ConnSeq: connSeq, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		kind := wiretest.TraceConnReset
		if i%2 == 1 {
			kind = wiretest.TraceConnTimedOut
		}
		w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*3 + 3), ConnSeq: connSeq, Kind: kind, From: srv, To: cli}, nil)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	w.mu.Lock()
	active := len(w.tcpFlows)
	closedLen := len(w.closedFlows)
	w.mu.Unlock()
	if active != 0 {
		t.Fatalf("len(tcpFlows) = %d after resets/timeouts, want 0", active)
	}
	if closedLen > maxRecentClosedFlows {
		t.Fatalf("len(closedFlows) = %d, exceeds cap %d", closedLen, maxRecentClosedFlows)
	}
}

func TestWriterFilterSuppressingCloseDoesNotLeakTCPFlows(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, WithFilter(func(ev wiretest.TraceEvent) bool {
		return ev.Kind == wiretest.TraceConnEstablished
	}))
	srv := netip.MustParseAddrPort("10.0.0.1:8080")
	const total = 10000
	for i := range total {
		cli := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 3, 1}), uint16(10000+(i%50000)))
		connSeq := uint64(i + 1)
		w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*2 + 1), ConnSeq: connSeq, Kind: wiretest.TraceConnEstablished, From: cli, To: srv}, nil)
		w.OnEvent(wiretest.TraceEvent{Seq: uint64(i*2 + 2), ConnSeq: connSeq, Kind: wiretest.TraceConnClosed, From: cli, To: srv, Reason: "closed"}, nil)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := w.Count(); got != total {
		t.Fatalf("Count() = %d, want %d", got, total)
	}

	w.mu.Lock()
	active := len(w.tcpFlows)
	closedLen := len(w.closedFlows)
	w.mu.Unlock()
	if active != 0 {
		t.Fatalf("len(tcpFlows) = %d after %d filtered establish/close pairs, want 0", active, total)
	}
	if closedLen > maxRecentClosedFlows {
		t.Fatalf("len(closedFlows) = %d, exceeds cap %d", closedLen, maxRecentClosedFlows)
	}
}
