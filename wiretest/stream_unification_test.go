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
