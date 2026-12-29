package wiretest_test

import (
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

func acceptStandalonePair(t *testing.T, ln *wiretest.StreamListener) (net.Conn, net.Conn) {
	t.Helper()
	srvCh := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
			return
		}
		srvCh <- c
	}()
	cli, err := ln.DialContext(t.Context(), "", "")
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	return <-srvCh, cli
}

func TestStreamListenerStandaloneOnAccept(t *testing.T) {
	t.Run("fault rewrite stats and zero-fault bypass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewStreamListener(99, wiretest.StreamConfig{
				MinSegment:        2,
				MaxSegment:        2,
				MinDelay:          5 * time.Millisecond,
				MaxDelay:          5 * time.Millisecond,
				DisconnectRate:    1,
				MinDisconnectByte: 4,
				MaxDisconnectByte: 4,
				ResetRate:         1,
				Direction:         wiretest.DirOutbound,
			})
			defer ln.Close()

			var drawn1 wiretest.StreamFault
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				if info.Seq != info.ClientSeq {
					t.Errorf("standalone Seq=%d ClientSeq=%d, want equal", info.Seq, info.ClientSeq)
				}
				f := info.Conn.Fault()
				if f.MaxSegment != 2 || f.Delay != 5*time.Millisecond || f.DisconnectAfterBytes != 4 || !f.ResetOnDisconnect {
					t.Errorf("conn %d initial fault = %+v", info.Seq, f)
				}
				if info.Seq == 1 {
					drawn1 = f
					info.Conn.SetFault(wiretest.StreamFault{})
				}
			})

			s1, c1 := acceptStandalonePair(t, ln)
			assertWriteRead(t, s1, c1, "hello")
			s1.Close()
			c1.Close()

			s2, c2 := acceptStandalonePair(t, ln)
			assertOutboundDisconnectReset(t, s2, c2, "hello")
			s2.Close()
			c2.Close()

			assertNetAndListenerStats(t, nil, ln, wiretest.StreamStats{
				Accepted:       2,
				Dialed:         2,
				SegmentedConns: 1,
				DelayedConns:   1,
				Disconnects:    1,
				Resets:         1,
			})
			faults := ln.Faults()
			if len(faults) != 2 || faults[0] != (wiretest.StreamFault{}) || faults[1].MaxSegment != drawn1.MaxSegment || faults[1].DisconnectAfterBytes != 4 {
				t.Fatalf("ln.Faults() = %+v, want [zero, active]", faults)
			}

			ln.SetConfig(wiretest.StreamConfig{})
			ln.SetOnAccept(nil)
			s3, c3 := acceptStandalonePair(t, ln)
			if _, ok := s3.(*wiretest.PipeConn); !ok {
				t.Fatalf("s3 type = %T, want *wiretest.PipeConn", s3)
			}
			s3.Close()
			c3.Close()
		})
	})

	t.Run("preserves hook when listener closes right after standalone pipe handoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewStreamListener(101, wiretest.StreamConfig{})
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				info.Conn.SetFault(wiretest.StreamFault{
					MaxSegment: 4,
					Direction:  wiretest.DirInbound,
				})
			})

			type acceptRes struct {
				c   net.Conn
				err error
			}
			resCh := make(chan acceptRes, 2)
			for range 2 {
				go func() {
					c, err := ln.Accept()
					resCh <- acceptRes{c: c, err: err}
				}()
			}
			synctest.Wait()

			cli, err := ln.DialContext(t.Context(), "", "")
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			defer cli.Close()
			if err := ln.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			ln.SetOnAccept(func(wiretest.ConnInfo) {
				t.Error("post-Close hook must not run")
			})

			var srv net.Conn
			var closedCount int
			for range 2 {
				r := <-resCh
				switch {
				case r.err == nil:
					if srv != nil {
						_ = r.c.Close()
						t.Fatal("expected only one successful Accept")
					}
					srv = r.c
				case errors.Is(r.err, net.ErrClosed):
					closedCount++
				default:
					t.Fatalf("unexpected Accept err = %v", r.err)
				}
			}
			if srv == nil || closedCount != 1 {
				t.Fatalf("Accept results: srv=%v closedCount=%d, want non-nil srv and 1 ErrClosed", srv, closedCount)
			}
			defer srv.Close()

			if _, ok := srv.(*wiretest.FaultConn); !ok {
				t.Fatalf("srv type = %T, want *wiretest.FaultConn", srv)
			}
			if _, err := cli.Write([]byte("01234567")); err != nil {
				t.Fatalf("cli Write: %v", err)
			}
			buf := make([]byte, 16)
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "0123" {
				t.Fatalf("first srv Read = (%q, %v), want (%q, nil)", buf[:n], err, "0123")
			}

			assertNetAndListenerStats(t, nil, ln, wiretest.StreamStats{
				Accepted:       1,
				Dialed:         1,
				SegmentedConns: 1,
			})
			if faults := ln.Faults(); len(faults) != 1 || faults[0].MaxSegment != 4 {
				t.Fatalf("ln.Faults() = %+v, want [{MaxSegment:4}]", faults)
			}
		})
	})
}

func TestOnAcceptHookPanicCleansUpAndPreservesStats(t *testing.T) {
	t.Run("Net-bound listener", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(61)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			var thirdSeq, thirdClientSeq uint64
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				if info.Seq == 2 {
					panic("hook boom")
				}
				if info.Seq == 3 {
					thirdSeq, thirdClientSeq = info.Seq, info.ClientSeq
				}
			})

			s1, c1 := acceptDialPair(t, vnet, ln, "10.0.0.1:45010", "10.0.1.1:8080")
			s1.Close()
			c1.Close()

			panicCh := make(chan any, 1)
			go func() {
				defer func() { panicCh <- recover() }()
				_, _ = ln.Accept()
			}()

			cli, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:45010", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("DialFromContext: %v", err)
			}

			gotPanic := <-panicCh
			if gotPanic != "hook boom" {
				cli.Close()
				t.Fatalf("panic = %v, want %q", gotPanic, "hook boom")
			}

			buf := make([]byte, 8)
			if _, err := cli.Read(buf); !errors.Is(err, io.EOF) {
				cli.Close()
				t.Fatalf("cli Read err = %v, want io.EOF", err)
			}
			cli.Close()

			s3, c3 := acceptDialPair(t, vnet, ln, "10.0.0.1:45010", "10.0.1.1:8080")
			assertWriteRead(t, s3, c3, "ok")
			s3.Close()
			c3.Close()
			if thirdSeq != 3 || thirdClientSeq != 3 {
				t.Fatalf("post-panic seq=(%d, %d), want (3, 3)", thirdSeq, thirdClientSeq)
			}

			assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 2, Dialed: 2})
			if got := len(ln.Faults()); got != 2 {
				t.Fatalf("len(ln.Faults()) = %d, want 2", got)
			}
		})
	})

	t.Run("standalone listener", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewStreamListener(62, wiretest.StreamConfig{})
			defer ln.Close()

			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				if info.Seq == 2 {
					panic("standalone boom")
				}
			})

			s1, c1 := acceptStandalonePair(t, ln)
			s1.Close()
			c1.Close()

			panicCh := make(chan any, 1)
			go func() {
				defer func() { panicCh <- recover() }()
				_, _ = ln.Accept()
			}()
			c2, err := ln.DialContext(t.Context(), "", "")
			if err != nil {
				t.Fatalf("DialContext 2: %v", err)
			}
			defer c2.Close()

			if gotPanic := <-panicCh; gotPanic != "standalone boom" {
				t.Fatalf("panic = %v, want %q", gotPanic, "standalone boom")
			}
			buf := make([]byte, 8)
			if _, err := c2.Read(buf); !errors.Is(err, io.EOF) {
				t.Fatalf("c2 Read err = %v, want io.EOF", err)
			}

			assertNetAndListenerStats(t, nil, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1})
			if got := len(ln.Faults()); got != 1 {
				t.Fatalf("len(ln.Faults()) = %d, want 1", got)
			}
		})
	})
}

func TestOnAcceptClosedAndBypassAndStatsConsistency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(71)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var calls atomic.Int32
		vnet.SetOnAccept(func(wiretest.ConnInfo) {
			calls.Add(1)
		})
		s1, c1 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s1.(*wiretest.FaultConn); !ok {
			t.Fatalf("s1 type = %T, want *wiretest.FaultConn while hook set", s1)
		}
		s1.Close()
		c1.Close()

		vnet.SetOnAccept(nil)
		s2, c2 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s2.(*wiretest.PipeConn); !ok {
			t.Fatalf("s2 type = %T, want *wiretest.PipeConn after SetOnAccept(nil)", s2)
		}
		s2.Close()
		c2.Close()
		if got := calls.Load(); got != 1 {
			t.Fatalf("hook calls = %d, want 1", got)
		}

		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			info.Conn.SetFault(wiretest.StreamFault{
				MaxSegment:           3,
				Delay:                10 * time.Millisecond,
				DisconnectAfterBytes: 5,
				ResetOnDisconnect:    true,
			})
		})
		s3, c3 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		s3.Close()
		c3.Close()

		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
			Accepted:       3,
			Dialed:         3,
			SegmentedConns: 1,
			DelayedConns:   1,
			Disconnects:    1,
			Resets:         1,
		})
		faults := ln.Faults()
		if len(faults) != 3 {
			t.Fatalf("len(ln.Faults()) = %d, want 3", len(faults))
		}
		if faults[2].MaxSegment != 3 || faults[2].Delay != 10*time.Millisecond || faults[2].DisconnectAfterBytes != 5 || !faults[2].ResetOnDisconnect {
			t.Fatalf("faults[2] = %+v, want all four dimensions", faults[2])
		}

		_ = ln.Close()
		ln.SetOnAccept(func(wiretest.ConnInfo) {
			t.Error("hook called on closed listener")
		})
		_ = vnet.Close()
		vnet.SetOnAccept(func(wiretest.ConnInfo) {
			t.Error("hook called on closed net")
		})
	})
}
