package wiretest_test

import (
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

	"github.com/amikai/antlion/wiretest"
)

func newClosedPairConn(t *testing.T) net.Conn {
	t.Helper()
	s, c := wiretest.NewPipePair()
	_ = s.Close()
	_ = c.Close()
	return s
}

func TestStreamConnCloseWriteWithInflightNoBusySpin(t *testing.T) {
	for _, mode := range []string{"CloseWrite", "Close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				vnet.SetStreamConfig(wiretest.StreamConfig{
					MinDelay: 20 * time.Millisecond,
					MaxDelay: 20 * time.Millisecond,
				})
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
				defer srv.Close()
				defer cli.Close()

				start := time.Now()
				if n, err := srv.Write([]byte("inflight-tail")); n != len("inflight-tail") || err != nil {
					t.Fatalf("srv.Write = (%d, %v)", n, err)
				}
				if time.Since(start) != 0 {
					t.Fatalf("async StreamConn.Write blocked for %v, want 0", time.Since(start))
				}
				if mode == "CloseWrite" {
					if err := srv.(*wiretest.StreamConn).CloseWrite(); err != nil {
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
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: 50 * time.Millisecond,
				MaxDelay: 50 * time.Millisecond,
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			if _, err := srv.Write([]byte("pending")); err != nil {
				t.Fatalf("srv.Write: %v", err)
			}
			sc := srv.(*wiretest.StreamConn)
			if err := sc.CloseWrite(); err != nil {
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
			if err := sc.Reset(); err != nil {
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

func TestStreamConnBandwidthValidationAndHugeValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{
			Bandwidth: math.MaxInt64 / 2,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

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
}

func TestStreamConnPartitionedCloseReadAccountsInflightDeadBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:   50 * time.Millisecond,
			MaxDelay:   50 * time.Millisecond,
			ReadBuffer: wiretest.BufferBytes(8),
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
		// resetting the remaining 6-byte DisconnectAfterBytes budget.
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

func TestStreamConnDeferredResetConsistentAcrossHalves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		vnet.SetLinkStreamConfig(ln.Addr(), &net.IPAddr{IP: net.IPv4(10, 0, 0, 1)}, wiretest.StreamConfig{
			MinSegment:        1,
			MaxSegment:        1,
			Bandwidth:         1,
			DisconnectRate:    1.0,
			MinDisconnectByte: 2,
			MaxDisconnectByte: 2,
			ResetRate:         1.0,
		})
		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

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

		// At t=2s, "b" drains first (afterInflight RST never overtakes
		// inflight data), then both peer Read and peer Write observe ECONNRESET.
		if n, err := cli.Read(buf); n != 1 || err != nil || buf[0] != 'b' {
			t.Fatalf("cli.Read 2 = (%q, %v), want (\"b\", nil)", buf[:n], err)
		}
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Fatalf("cli.Read 2 elapsed = %v, want 2s", elapsed)
		}
		if n, err := cli.Read(buf); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("cli.Read 3 = (%d, %v), want (0, ECONNRESET)", n, err)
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

func TestStreamHiddenReadCloseBackpressure(t *testing.T) {
	for _, action := range []string{"open", "close", "reset"} {
		for _, scenario := range []string{"burst", "closeBeforeDue", "closeAfterDue", "hold", "release"} {
			t.Run(action+"/"+scenario, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					const delay = 50 * time.Millisecond
					vnet, srv, cli := dialNetPair(t, wiretest.StreamConfig{ReadBuffer: wiretest.BufferBytes(1), MinDelay: delay})
					vnet.SetPartition(srv.LocalAddr(), cli.LocalAddr(), true)
					forward := func(blocked bool) {
						vnet.SetPartition(cli.LocalAddr(), srv.LocalAddr(), blocked)
					}
					write := func(data string, want error) {
						t.Helper()
						if err := cli.SetWriteDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
							t.Fatal(err)
						}
						n, err := cli.Write([]byte(data))
						wantN := len(data)
						if want != nil {
							wantN = 0
						}
						if n != wantN || !errors.Is(err, want) {
							t.Fatalf("Write(%q) = (%d, %v), want (%d, %v)", data, n, err, wantN, want)
						}
					}
					if scenario == "release" {
						forward(true)
					}
					write("a", nil)
					if scenario == "closeAfterDue" {
						time.Sleep(delay)
					}
					switch action {
					case "close":
						_ = srv.CloseRead()
					case "reset":
						_ = srv.Reset()
					}
					switch scenario {
					case "burst":
						write("bc", nil)
						time.Sleep(delay)
					case "closeBeforeDue":
						time.Sleep(delay)
					case "hold":
						forward(true)
					case "release":
						time.Sleep(time.Second)
						forward(false)
						write("b", nil)
						time.Sleep(delay)
					}
					write("d", os.ErrDeadlineExceeded)
					vnet.HealAll()
					switch action {
					case "close":
						write("e", syscall.EPIPE)
					case "reset":
						write("e", syscall.ECONNRESET)
					}
				})
			})
		}
	}
}
