package wiretest_test

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/explore"
)

func TestStreamConnCloseWriteWithInflightNoBusySpin(t *testing.T) {
	for _, mode := range []string{"CloseWrite", "Close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, cli := wiretest.NewPipePair()
				defer srv.Close()
				defer cli.Close()

				srv.SetFault(wiretest.StreamFault{
					Delay:     20 * time.Millisecond,
					Direction: wiretest.DirOutbound,
				})

				start := time.Now()
				if n, err := srv.Write([]byte("inflight-tail")); n != len("inflight-tail") || err != nil {
					t.Fatalf("srv.Write = (%d, %v)", n, err)
				}
				if time.Since(start) != 0 {
					t.Fatalf("async StreamConn.Write blocked for %v, want 0", time.Since(start))
				}
				if mode == "CloseWrite" {
					if err := srv.CloseWrite(); err != nil {
						t.Fatalf("srv.CloseWrite: %v", err)
					}
				} else {
					if err := srv.Close(); err != nil {
						t.Fatalf("srv.Close: %v", err)
					}
				}

				data, err := io.ReadAll(cli)
				if err != nil {
					t.Fatalf("cli.ReadAll err = %v, want nil", err)
				}
				if string(data) != "inflight-tail" {
					t.Fatalf("cli.ReadAll = %q, want %q", data, "inflight-tail")
				}
				if elapsed := time.Since(start); elapsed != 20*time.Millisecond {
					t.Fatalf("elapsed = %v, want 20ms", elapsed)
				}
			})
		})
	}

	t.Run("ResetAfterCloseWriteWakesInflightReaderImmediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			srv.SetFault(wiretest.StreamFault{
				Delay:     50 * time.Millisecond,
				Direction: wiretest.DirOutbound,
			})
			if _, err := srv.Write([]byte("pending")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}
			if err := srv.CloseWrite(); err != nil {
				t.Fatalf("srv.CloseWrite: %v", err)
			}

			readErrCh := make(chan error, 1)
			start := time.Now()
			go func() {
				_, err := cli.Read(make([]byte, 16))
				readErrCh <- err
			}()
			synctest.Wait()

			time.Sleep(5 * time.Millisecond)
			if err := srv.Reset(); err != nil {
				t.Fatalf("srv.Reset: %v", err)
			}
			err := <-readErrCh
			if !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cli.Read err = %v, want ECONNRESET", err)
			}
			if elapsed := time.Since(start); elapsed != 5*time.Millisecond {
				t.Fatalf("elapsed = %v, want 5ms (immediate wake on Reset)", elapsed)
			}
		})
	})
}

func TestStreamConnBandwidthAndTailDelayFIFO(t *testing.T) {
	t.Run("BandwidthPacingAndIdleGap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			srv.SetFault(wiretest.StreamFault{
				Bandwidth: 1000, // 1000 B/s => 1ms/byte
				Direction: wiretest.DirOutbound,
			})

			start := time.Now()
			if _, err := srv.Write(bytes.Repeat([]byte("a"), 1000)); err != nil {
				t.Fatalf("write 1: %v", err)
			}
			if _, err := srv.Write(bytes.Repeat([]byte("b"), 500)); err != nil {
				t.Fatalf("write 2: %v", err)
			}
			if time.Since(start) != 0 {
				t.Fatalf("writes blocked for %v, want 0", time.Since(start))
			}

			buf1 := make([]byte, 1000)
			if _, err := io.ReadFull(cli, buf1); err != nil {
				t.Fatalf("read 1: %v", err)
			}
			if got := time.Since(start); got != time.Second {
				t.Fatalf("chunk 1 arrival = %v, want 1s", got)
			}

			buf2 := make([]byte, 500)
			if _, err := io.ReadFull(cli, buf2); err != nil {
				t.Fatalf("read 2: %v", err)
			}
			if got := time.Since(start); got != 1500*time.Millisecond {
				t.Fatalf("chunk 2 arrival = %v, want 1.5s", got)
			}

			// Advance past txBusyUntil (idle gap) and send another 500B.
			time.Sleep(3500 * time.Millisecond) // now = 5s
			if _, err := srv.Write(bytes.Repeat([]byte("c"), 500)); err != nil {
				t.Fatalf("write 3: %v", err)
			}
			buf3 := make([]byte, 500)
			if _, err := io.ReadFull(cli, buf3); err != nil {
				t.Fatalf("read 3: %v", err)
			}
			if got := time.Since(start); got != 5500*time.Millisecond {
				t.Fatalf("chunk 3 arrival = %v, want 5.5s", got)
			}
		})
	})

	t.Run("TailDelayDoesNotReorderFIFO", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			// Chunk 1 gets TailDelay=500ms; Chunk 2 gets Delay=10ms (no tail).
			// Split txBusyUntil vs lastDeliverAt must hold Chunk 2 behind Chunk 1.
			srv.SetFault(wiretest.StreamFault{
				Delay:     10 * time.Millisecond,
				TailRate:  1.0,
				TailDelay: 500 * time.Millisecond,
				Bandwidth: 1000,
				Direction: wiretest.DirOutbound,
			})
			start := time.Now()
			if _, err := srv.Write([]byte("0123456789")); err != nil { // 10B => txDur=10ms, deliverAt=520ms
				t.Fatalf("write 1: %v", err)
			}
			srv.SetFault(wiretest.StreamFault{
				Delay:     10 * time.Millisecond,
				Bandwidth: 1000,
				Direction: wiretest.DirOutbound,
			})
			if _, err := srv.Write([]byte("abcde")); err != nil { // 5B => departAt=15ms, prop=10ms => clamped to 520ms
				t.Fatalf("write 2: %v", err)
			}

			got := make([]byte, 15)
			if _, err := io.ReadFull(cli, got); err != nil {
				t.Fatalf("ReadFull: %v", err)
			}
			if string(got) != "0123456789abcde" {
				t.Fatalf("got = %q, want strict FIFO %q", got, "0123456789abcde")
			}
			if elapsed := time.Since(start); elapsed != 520*time.Millisecond {
				t.Fatalf("elapsed = %v, want 520ms", elapsed)
			}
		})
	})

	t.Run("HugeBandwidthNoOverflowAndNegativePanics", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()

			srv.SetFault(wiretest.StreamFault{
				Bandwidth: math.MaxInt64 / 2,
				Direction: wiretest.DirOutbound,
			})
			if _, err := srv.Write([]byte("no-overflow")); err != nil {
				t.Fatalf("write: %v", err)
			}
			buf := make([]byte, len("no-overflow"))
			if _, err := io.ReadFull(cli, buf); err != nil || string(buf) != "no-overflow" {
				t.Fatalf("read = (%q, %v)", buf, err)
			}
		})

		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		expectWiretestPanic(t, func() { vnet.SetStreamConfig(wiretest.StreamConfig{Bandwidth: -1}) })
		expectWiretestPanic(t, func() { wiretest.WrapConn(newClosedPairConn(t), wiretest.StreamFault{Bandwidth: -1}) })
	})
}

func newClosedPairConn(t *testing.T) net.Conn {
	t.Helper()
	s, c := wiretest.NewPipePair()
	_ = s.Close()
	_ = c.Close()
	return s
}

func TestStreamConnDirBothSharedDisconnectBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		srv.SetFault(wiretest.StreamFault{
			DisconnectAfterBytes: 10,
			Direction:            wiretest.DirBoth,
		})

		if _, err := cli.Write([]byte("1234")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		buf := make([]byte, 4)
		if n, err := srv.Read(buf); n != 4 || err != nil {
			t.Fatalf("srv.Read = (%d, %v), want (4, nil)", n, err)
		}

		// Remaining DirBoth budget is 6 bytes (10 - 4).
		n, err := srv.Write([]byte("0123456789"))
		if n != 6 || !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("srv.Write = (%d, %v), want (6, ErrDisconnected)", n, err)
		}
		if _, err := srv.Read(buf); !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("post-disconnect srv.Read = %v, want ErrDisconnected", err)
		}
	})
}

func TestStreamConnPartitionedCloseReadAccountsInflightDeadBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:       50 * time.Millisecond,
			MaxDelay:       50 * time.Millisecond,
			ReadBufferSize: 8,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		// Fill cli->srv inflight to bufMax (8 bytes), then partition and close srv read.
		if n, err := cli.Write([]byte("12345678")); n != 8 || err != nil {
			t.Fatalf("cli.Write = (%d, %v), want (8, nil)", n, err)
		}
		vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), true)
		if err := srv.(*wiretest.StreamConn).CloseRead(); err != nil {
			t.Fatalf("srv.CloseRead: %v", err)
		}

		// While partitioned, deadBytes must include the 8 inflight bytes so a new
		// write hits backpressure instead of bypassing bufMax.
		if err := cli.SetWriteDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
			t.Fatalf("cli.SetWriteDeadline: %v", err)
		}
		if n, err := cli.Write([]byte("x")); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("partitioned cli.Write = (%d, %v), want (0, DeadlineExceeded)", n, err)
		}

		// After healing, cli immediately observes EPIPE.
		_ = cli.SetWriteDeadline(time.Time{})
		vnet.HealAll()
		if _, err := cli.Write([]byte("x")); !errors.Is(err, syscall.EPIPE) {
			t.Fatalf("healed cli.Write = %v, want EPIPE", err)
		}
	})
}

func TestStreamConnAsyncWriteNoSyncMutexDeadlockInSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:  50 * time.Millisecond,
			MaxDelay:  50 * time.Millisecond,
			Bandwidth: 1000,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		// Hold a standard sync.Mutex across StreamConn.Write while another
		// goroutine acquires the same mutex; async inflight queueing prevents
		// blocking inside Write and keeps the synctest bubble clock moving.
		var appMu sync.Mutex
		var observed int
		done := make(chan struct{})
		peerDone := make(chan struct{})
		go func() {
			defer close(done)
			appMu.Lock()
			_, err := srv.Write([]byte("locked-write-payload"))
			observed++
			appMu.Unlock()
			if err != nil {
				t.Errorf("srv.Write: %v", err)
			}
		}()
		go func() {
			defer close(peerDone)
			appMu.Lock()
			observed++
			appMu.Unlock()
		}()

		buf := make([]byte, len("locked-write-payload"))
		if _, err := io.ReadFull(cli, buf); err != nil {
			t.Fatalf("cli.ReadFull: %v", err)
		}
		<-done
		<-peerDone
		if observed != 2 {
			t.Fatalf("observed = %d, want 2", observed)
		}
		if string(buf) != "locked-write-payload" {
			t.Fatalf("got %q, want %q", buf, "locked-write-payload")
		}
	})
}

func TestNetDirectedSetLinkStreamConfigLiveUpdatePreservesOneShot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srvAddr := ln.Addr()
		cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}

		// One-shot disconnect after 10 bytes on srv -> cli.
		vnet.SetLinkStreamConfig(srvAddr, cliHost, wiretest.StreamConfig{
			MinDelay:          10 * time.Millisecond,
			MaxDelay:          10 * time.Millisecond,
			DisconnectRate:    1.0,
			MinDisconnectByte: 10,
			MaxDisconnectByte: 10,
		})
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		// Send 4 bytes (consumes 4 of 10 one-shot budget, takes 10ms).
		start := time.Now()
		if _, err := srv.Write([]byte("1234")); err != nil {
			t.Fatalf("srv.Write 1: %v", err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(cli, buf); err != nil {
			t.Fatalf("cli.Read 1: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 10*time.Millisecond {
			t.Fatalf("initial srv->cli elapsed = %v, want 10ms", elapsed)
		}

		// Reverse direction (cli -> srv) is unaffected (0ms).
		revStart := time.Now()
		if _, err := cli.Write([]byte("ping")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		if _, err := io.ReadFull(srv, buf); err != nil {
			t.Fatalf("srv.Read: %v", err)
		}
		if elapsed := time.Since(revStart); elapsed != 0 {
			t.Fatalf("reverse cli->srv elapsed = %v, want 0", elapsed)
		}

		// Mid-connection SetLinkStreamConfig updates delay live to 40ms WITHOUT
		// resetting the remaining 6-byte DisconnectAfterBytes budget!
		vnet.SetLinkStreamConfig(srvAddr, cliHost, wiretest.StreamConfig{
			MinDelay: 40 * time.Millisecond,
			MaxDelay: 40 * time.Millisecond,
		})
		liveStart := time.Now()
		n, err := srv.Write([]byte("567890EXTRA"))
		if n != 6 || !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("post-update srv.Write = (%d, %v), want (6, ErrDisconnected) preserving one-shot budget", n, err)
		}
		got, err := io.ReadAll(cli)
		if err != nil || string(got) != "567890" {
			t.Fatalf("post-update cli.ReadAll = (%q, %v), want (\"567890\", nil)", got, err)
		}
		if elapsed := time.Since(liveStart); elapsed != 40*time.Millisecond {
			t.Fatalf("live updated srv->cli elapsed = %v, want 40ms", elapsed)
		}
	})
}

func TestExploreWrapConnReusesStreamConnDirectly(t *testing.T) {
	explore.Explore(t, func(x *explore.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		wrapped := x.WrapConn(srv, "srv", explore.WithWriteFaults())
		if wrapped.FaultConn() != srv {
			t.Fatalf("WrapConn wrapped *StreamConn in %T instead of reusing *StreamConn directly", wrapped.FaultConn())
		}
	}, explore.WithMaxFaults(0))
}

type streamConnDecorator struct {
	*wiretest.StreamConn
}

func TestExploreWrapConnDecoratorFallbackNoPanic(t *testing.T) {
	explore.Explore(t, func(x *explore.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		dec := streamConnDecorator{StreamConn: srv}
		wrapped := x.WrapConn(dec, "dec", explore.WithWriteFaults())
		if _, err := wrapped.Write([]byte("hi")); err != nil {
			t.Fatalf("wrapped decorator Write: %v", err)
		}
		buf := make([]byte, 2)
		if _, err := io.ReadFull(cli, buf); err != nil || string(buf) != "hi" {
			t.Fatalf("cli ReadFull = (%q, %v), want (\"hi\", nil)", buf, err)
		}
	}, explore.WithMaxFaults(0))
}

func TestNetDirectedOneShotPlacementIndependentOfReverseConfig(t *testing.T) {
	for _, addReverseDelay := range []bool{false, true} {
		name := "c2s-only"
		if addReverseDelay {
			name = "c2s-with-reverse-delay"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
				vnet.SetLinkStreamConfig(cliHost, ln.Addr(), wiretest.StreamConfig{
					DisconnectRate:    1.0,
					MinDisconnectByte: 2,
					MaxDisconnectByte: 2,
				})
				if addReverseDelay {
					vnet.SetLinkStreamConfig(ln.Addr(), cliHost, wiretest.StreamConfig{
						MinDelay: time.Millisecond,
						MaxDelay: time.Millisecond,
					})
				}
				srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
				defer srv.Close()
				defer cli.Close()

				n, err := cli.Write([]byte("hello"))
				if n != 2 || !errors.Is(err, wiretest.ErrDisconnected) {
					t.Fatalf("cli.Write(\"hello\") = (%d, %v), want (2, ErrDisconnected)", n, err)
				}
				got, err := io.ReadAll(srv)
				if err != nil || string(got) != "he" {
					t.Fatalf("srv.ReadAll = (%q, %v), want (\"he\", nil)", got, err)
				}
			})
		})
	}
}

func TestStandaloneStreamListenerAcceptInitializesFaultBeforeReleasingDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewStreamListener(1, wiretest.StreamConfig{
			MinDelay: time.Hour,
			MaxDelay: time.Hour,
		})
		defer ln.Close()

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
		defer cli.Close()

		// Write immediately upon DialContext returning, before reading srvCh.
		start := time.Now()
		if _, err := cli.Write([]byte("delayed")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		srv := <-srvCh
		defer srv.Close()

		buf := make([]byte, 7)
		if _, err := io.ReadFull(srv, buf); err != nil {
			t.Fatalf("srv.ReadFull: %v", err)
		}
		if elapsed := time.Since(start); elapsed != time.Hour {
			t.Fatalf("elapsed = %v, want 1h (fault must be initialized before DialContext returns)", elapsed)
		}
	})
}

func TestNetPendingDialReverseDelayPreservesSharedDisconnectBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{
			DisconnectRate:    1.0,
			MinDisconnectByte: 10,
			MaxDisconnectByte: 10,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}

		cliCh := make(chan net.Conn, 1)
		go func() {
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if err != nil {
				t.Errorf("DialFromContext: %v", err)
				return
			}
			cliCh <- c
		}()
		synctest.Wait()

		// Add delay-only reverse override while the dial is pending.
		vnet.SetLinkStreamConfig(ln.Addr(), cliHost, wiretest.StreamConfig{
			MinDelay: time.Millisecond,
			MaxDelay: time.Millisecond,
		})

		srv, err := ln.Accept()
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
		defer srv.Close()
		cli := <-cliCh
		defer cli.Close()

		// Consume 4 inbound bytes; only 6 bytes remain in the shared DirBoth budget.
		if _, err := cli.Write([]byte("1234")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(srv, buf); err != nil {
			t.Fatalf("srv.ReadFull: %v", err)
		}

		n, err := srv.Write([]byte("0123456789"))
		if n != 6 || !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("srv.Write after 4 inbound bytes = (%d, %v), want (6, ErrDisconnected)", n, err)
		}
	})
}

func TestStreamConnDeferredResetConsistentAcrossHalves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		srv.SetFault(wiretest.StreamFault{
			MaxSegment:           1,
			Bandwidth:            1,
			DisconnectAfterBytes: 2,
			ResetOnDisconnect:    true,
			Direction:            wiretest.DirOutbound,
		})

		if n, err := srv.Write([]byte("ab")); n != 2 || err != nil {
			t.Fatalf("srv.Write(\"ab\") = (%d, %v), want (2, nil)", n, err)
		}

		// At t=0, RST has not arrived on the wire yet (arrives at t=2s):
		// peer Write must not fail early with ECONNRESET.
		if _, err := cli.Write([]byte("ok")); err != nil {
			t.Fatalf("cli.Write at t=0 = %v, want nil before RST arrives at 2s", err)
		}

		// At t=1s, peer Read receives "a".
		buf := make([]byte, 1)
		start := time.Now()
		if n, err := cli.Read(buf); n != 1 || err != nil || buf[0] != 'a' {
			t.Fatalf("cli.Read 1 = (%q, %v), want (\"a\", nil)", buf[:n], err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("cli.Read 1 elapsed = %v, want 1s", elapsed)
		}

		// At t=2s, RST arrives: both peer Read and peer Write observe ECONNRESET.
		if n, err := cli.Read(buf); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("cli.Read 2 = (%d, %v), want (0, ECONNRESET)", n, err)
		}
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Fatalf("cli.Read 2 elapsed = %v, want 2s", elapsed)
		}
		if _, err := cli.Write([]byte("x")); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("cli.Write after RST = %v, want ECONNRESET", err)
		}
	})
}

func TestStreamConnLocalFailECONNRESETDoesNotPoisonPeerHalf(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()
		defer cli.Close()

		srv.Fail(wiretest.DirInbound, syscall.ECONNRESET)
		if _, err := srv.Read(make([]byte, 4)); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("injected Read err = %v, want ECONNRESET", err)
		}
		srv.Fail(wiretest.DirInbound, nil)

		if _, err := srv.Write([]byte("alive")); err != nil {
			t.Fatalf("srv.Write after clearing local inbound Fail = %v, want nil", err)
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(cli, buf); err != nil || string(buf) != "alive" {
			t.Fatalf("cli.ReadFull = (%q, %v), want (\"alive\", nil)", buf, err)
		}

		// Symmetric check for DirOutbound.
		srv.Fail(wiretest.DirOutbound, syscall.ECONNRESET)
		if _, err := srv.Write([]byte("x")); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("injected Write err = %v, want ECONNRESET", err)
		}
		srv.Fail(wiretest.DirOutbound, nil)
		if _, err := cli.Write([]byte("back")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		buf4 := make([]byte, 4)
		if _, err := io.ReadFull(srv, buf4); err != nil || string(buf4) != "back" {
			t.Fatalf("srv.ReadFull after clearing local outbound Fail = (%q, %v), want (\"back\", nil)", buf4, err)
		}
	})
}

func TestNetSetStreamConfigUpdatesStreamsAfterListenerClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		if err := ln.Close(); err != nil {
			t.Fatalf("ln.Close: %v", err)
		}
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 5 * time.Millisecond,
		})

		start := time.Now()
		if _, err := srv.Write([]byte("ping")); err != nil {
			t.Fatalf("srv.Write: %v", err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(cli, buf); err != nil {
			t.Fatalf("cli.ReadFull: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Millisecond {
			t.Fatalf("post-listener-close delay = %v, want 5ms", elapsed)
		}
	})
}

func TestNetAsymmetricMaxInt64DelayAndTailSummarySetFaultValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}

		vnet.SetLinkStreamConfig(ln.Addr(), cliHost, wiretest.StreamConfig{
			MinDelay: math.MaxInt64,
			MaxDelay: math.MaxInt64,
		})
		vnet.SetLinkStreamConfig(cliHost, ln.Addr(), wiretest.StreamConfig{
			TailRate:  1.0,
			TailDelay: time.Millisecond,
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		sc := srv.(*wiretest.StreamConn)
		// Must not panic when re-applying Fault().
		sc.SetFault(sc.Fault())
	})
}

func TestStreamConnSetFaultSingleDirectionOverridesOppositeNetLinkFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}

		vnet.SetLinkStreamConfig(cliHost, ln.Addr(), wiretest.StreamConfig{
			MinDelay:          100 * time.Millisecond,
			MaxDelay:          100 * time.Millisecond,
			DisconnectRate:    1.0,
			MinDisconnectByte: 3,
			MaxDisconnectByte: 3,
		})
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			info.Conn.SetFault(wiretest.StreamFault{
				Delay:     5 * time.Millisecond,
				Direction: wiretest.DirOutbound,
			})
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		// Inbound client->server traffic must not retain the superseded link
		// delay or 3-byte disconnect cutoff.
		start := time.Now()
		if n, err := cli.Write([]byte("hello")); n != 5 || err != nil {
			t.Fatalf("cli.Write = (%d, %v), want (5, nil)", n, err)
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(srv, buf); err != nil || string(buf) != "hello" {
			t.Fatalf("srv.ReadFull = (%q, %v), want (\"hello\", nil)", buf, err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("inbound elapsed = %v, want 0", elapsed)
		}

		// Outbound server->client traffic still uses the explicit 5ms delay.
		outStart := time.Now()
		if _, err := srv.Write([]byte("reply")); err != nil {
			t.Fatalf("srv.Write: %v", err)
		}
		if _, err := io.ReadFull(cli, buf); err != nil || string(buf) != "reply" {
			t.Fatalf("cli.ReadFull = (%q, %v), want (\"reply\", nil)", buf, err)
		}
		if elapsed := time.Since(outStart); elapsed != 5*time.Millisecond {
			t.Fatalf("outbound elapsed = %v, want 5ms", elapsed)
		}
	})
}

func TestNetLivePhysicalUpdateAfterSetFaultDoesNotSumOrBlockHeal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay: 20 * time.Millisecond,
			MaxDelay: 20 * time.Millisecond,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			f := info.Conn.Fault()
			f.DisconnectAfterBytes = 100
			info.Conn.SetFault(f)
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		// Live update to 30ms must replace (not sum with) the 20ms SetFault delay.
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay: 30 * time.Millisecond,
			MaxDelay: 30 * time.Millisecond,
		})
		start := time.Now()
		if _, err := srv.Write([]byte("ping")); err != nil {
			t.Fatalf("srv.Write 1: %v", err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(cli, buf); err != nil {
			t.Fatalf("cli.ReadFull 1: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 30*time.Millisecond {
			t.Fatalf("after SetStreamConfig(30ms) elapsed = %v, want 30ms", elapsed)
		}

		// Live heal to 0ms must heal cleanly to 0ms while keeping one-shot budget.
		vnet.SetStreamConfig(wiretest.StreamConfig{})
		healStart := time.Now()
		if _, err := srv.Write([]byte("pong")); err != nil {
			t.Fatalf("srv.Write 2: %v", err)
		}
		if _, err := io.ReadFull(cli, buf); err != nil {
			t.Fatalf("cli.ReadFull 2: %v", err)
		}
		if elapsed := time.Since(healStart); elapsed != 0 {
			t.Fatalf("after SetStreamConfig(0) elapsed = %v, want 0", elapsed)
		}
	})
}

func TestNetPendingDialPhysicalChangeReflectedInFaultAndStats(t *testing.T) {
	t.Run("clear delay while pending reports zero delay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
			vnet.SetLinkStreamConfig(cliHost, ln.Addr(), wiretest.StreamConfig{
				MinDelay: time.Second,
				MaxDelay: time.Second,
			})

			cliCh := make(chan net.Conn, 1)
			go func() {
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if err != nil {
					t.Errorf("DialFromContext: %v", err)
					return
				}
				cliCh <- c
			}()
			synctest.Wait()

			vnet.ClearLinkStreamConfig(cliHost, ln.Addr())
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()
			cli := <-cliCh
			defer cli.Close()

			sc := srv.(*wiretest.StreamConn)
			if f := sc.Fault(); f.Delay != 0 {
				t.Fatalf("srv.Fault().Delay = %v, want 0", f.Delay)
			}
			if f := ln.Faults()[0]; f.Delay != 0 {
				t.Fatalf("ln.Faults()[0].Delay = %v, want 0", f.Delay)
			}
			if st := ln.Stats(); st.DelayedConns != 0 {
				t.Fatalf("ln.Stats().DelayedConns = %d, want 0", st.DelayedConns)
			}
		})
	})

	t.Run("add delay while pending reports live delay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			cliHost := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}

			cliCh := make(chan net.Conn, 1)
			go func() {
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if err != nil {
					t.Errorf("DialFromContext: %v", err)
					return
				}
				cliCh <- c
			}()
			synctest.Wait()

			vnet.SetLinkStreamConfig(ln.Addr(), cliHost, wiretest.StreamConfig{
				MinDelay: 50 * time.Millisecond,
				MaxDelay: 50 * time.Millisecond,
			})
			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			defer srv.Close()
			cli := <-cliCh
			defer cli.Close()

			sc := srv.(*wiretest.StreamConn)
			if f := sc.Fault(); f.Delay != 50*time.Millisecond {
				t.Fatalf("srv.Fault().Delay = %v, want 50ms", f.Delay)
			}
			if st := ln.Stats(); st.DelayedConns != 1 {
				t.Fatalf("ln.Stats().DelayedConns = %d, want 1", st.DelayedConns)
			}
		})
	})
}

func TestNetLivePhysicalUpdateDoesNotActivateExcludedSetFaultDirection(t *testing.T) {
	t.Run("DirOutbound stays inactive on inbound after live update", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				info.Conn.SetFault(wiretest.StreamFault{
					DisconnectAfterBytes: 4,
					MaxSegment:           2,
					Direction:            wiretest.DirOutbound,
				})
			})
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: time.Millisecond,
				MaxDelay: time.Millisecond,
			})

			if _, err := cli.Write([]byte("0123456789")); err != nil {
				t.Fatalf("cli.Write: %v", err)
			}
			_ = cli.(*wiretest.StreamConn).CloseWrite()
			got, err := io.ReadAll(srv)
			if err != nil || string(got) != "0123456789" {
				t.Fatalf("srv.ReadAll = (%q, %v), want (\"0123456789\", nil)", got, err)
			}
		})
	})

	t.Run("DirInbound stays inactive on outbound after live update", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				info.Conn.SetFault(wiretest.StreamFault{
					DisconnectAfterBytes: 4,
					MaxSegment:           2,
					Direction:            wiretest.DirInbound,
				})
			})
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: time.Millisecond,
				MaxDelay: time.Millisecond,
			})

			if n, err := srv.Write([]byte("0123456789")); n != 10 || err != nil {
				t.Fatalf("srv.Write = (%d, %v), want (10, nil)", n, err)
			}
			_ = srv.(*wiretest.StreamConn).CloseWrite()
			got, err := io.ReadAll(cli)
			if err != nil || string(got) != "0123456789" {
				t.Fatalf("cli.ReadAll = (%q, %v), want (\"0123456789\", nil)", got, err)
			}
		})
	})
}
