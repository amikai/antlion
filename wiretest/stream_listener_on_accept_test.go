package wiretest_test

import (
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/amikai/testkit/wiretest"
)

func TestOnAcceptHookPanicCleansUpAndPreservesStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(61)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var thirdSeq, thirdClientSeq uint64
		ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			if info.Seq == 2 {
				panic("hook boom")
			}
			if info.Seq == 3 {
				thirdSeq, thirdClientSeq = info.Seq, info.ClientSeq
			}
		}})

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

		// Dialed counts the completed handshake before OnAccept runs (and panics).
		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 2, Dialed: 3})
	})
}

func TestOnAcceptClosedAndBypassAndStatsConsistency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(71)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var calls atomic.Int32
		removeNet := vnet.AddConnHook(wiretest.ConnHook{OnAccept: func(wiretest.ConnInfo) {
			calls.Add(1)
		}})
		s1, c1 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s1.(*wiretest.StreamConn); !ok {
			t.Fatalf("s1 type = %T, want *wiretest.StreamConn while hook set", s1)
		}
		s1.Close()
		c1.Close()

		removeNet()
		s2, c2 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s2.(*wiretest.StreamConn); !ok {
			t.Fatalf("s2 type = %T, want *wiretest.StreamConn after remove", s2)
		}
		s2.Close()
		c2.Close()
		if got := calls.Load(); got != 1 {
			t.Fatalf("hook calls = %d, want 1", got)
		}

		ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			info.Conn.SetMaxSegment(3)
			info.Conn.CutAfterBytes(wiretest.DirOutbound, 5, true)
		}})
		s3, c3 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		assertOutboundDisconnectReset(t, s3, c3, "hello!")
		s3.Close()
		c3.Close()

		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
			Accepted:    3,
			Dialed:      3,
			Disconnects: 1,
			Resets:      1,
		})

		_ = ln.Close()
		ln.AddConnHook(wiretest.ConnHook{OnAccept: func(wiretest.ConnInfo) {
			t.Error("hook called on closed listener")
		}})
		_ = vnet.Close()
		vnet.AddConnHook(wiretest.ConnHook{OnAccept: func(wiretest.ConnInfo) {
			t.Error("hook called on closed net")
		}})
	})
}
