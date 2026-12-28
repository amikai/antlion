package wiretest_test

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

func TestNetHandshakeDelayBasicAndEntrypoints(t *testing.T) {
	t.Run("zero disabled even with MinDelay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: 50 * time.Millisecond,
				MaxDelay: 50 * time.Millisecond,
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			done := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err == nil {
					done <- c
				}
			}()
			start := time.Now()
			cli, err := vnet.Dial("tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			srv := <-done
			if got := time.Since(start); got != 0 {
				t.Fatalf("Dial elapsed = %v, want 0", got)
			}
			_ = cli.Close()
			_ = srv.Close()
		})
	})

	cases := []struct {
		name string
		cfg  func(vnet *wiretest.Net, ln *wiretest.StreamListener, cli, srv net.Addr)
		dial func(ctx context.Context, vnet *wiretest.Net, ln *wiretest.StreamListener) (net.Conn, error)
	}{
		{
			name: "SetStreamConfig/Dial",
			cfg: func(vnet *wiretest.Net, _ *wiretest.StreamListener, _, _ net.Addr) {
				vnet.SetStreamConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
			},
			dial: func(ctx context.Context, vnet *wiretest.Net, _ *wiretest.StreamListener) (net.Conn, error) {
				return vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			},
		},
		{
			name: "SetLinkStreamConfig/Dialer",
			cfg: func(vnet *wiretest.Net, _ *wiretest.StreamListener, cli, srv net.Addr) {
				vnet.SetLinkStreamConfig(cli, srv, wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
			},
			dial: func(ctx context.Context, vnet *wiretest.Net, _ *wiretest.StreamListener) (net.Conn, error) {
				return vnet.Dialer("10.0.0.1").DialContext(ctx, "tcp", "10.0.1.1:8080")
			},
		},
		{
			name: "StreamListener.SetConfig/StreamListener.DialContext",
			cfg: func(_ *wiretest.Net, ln *wiretest.StreamListener, _, _ net.Addr) {
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
			},
			dial: func(ctx context.Context, _ *wiretest.Net, ln *wiretest.StreamListener) (net.Conn, error) {
				return ln.DialContext(ctx, "tcp", "")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				cliIP := &net.IPAddr{IP: net.IPv4(10, 0, 0, 1)}
				srvIP := &net.IPAddr{IP: net.IPv4(10, 0, 1, 1)}
				tc.cfg(vnet, ln, cliIP, srvIP)

				accepted := make(chan net.Conn, 1)
				go func() {
					c, err := ln.Accept()
					if err == nil {
						accepted <- c
					}
				}()

				type dialRes struct {
					conn net.Conn
					err  error
				}
				dialed := make(chan dialRes, 1)
				start := time.Now()
				go func() {
					c, err := tc.dial(t.Context(), vnet, ln)
					dialed <- dialRes{c, err}
				}()

				time.Sleep(49 * time.Millisecond)
				synctest.Wait()
				select {
				case srv := <-accepted:
					_ = srv.Close()
					t.Fatalf("Accept returned early at %v", time.Since(start))
				case res := <-dialed:
					if res.conn != nil {
						_ = res.conn.Close()
					}
					t.Fatalf("Dial returned early at %v: %v", time.Since(start), res.err)
				default:
				}

				// Client port stays reserved during handshake when dialing from a fixed port.
				if tc.name == "SetStreamConfig/Dial" {
					if _, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080"); !errors.Is(err, syscall.EADDRINUSE) {
						t.Fatalf("duplicate dial during handshake = %v, want EADDRINUSE", err)
					}
				}

				time.Sleep(time.Millisecond)
				synctest.Wait()
				res := <-dialed
				if res.err != nil {
					t.Fatalf("Dial failed: %v", res.err)
				}
				srv := <-accepted
				if got := time.Since(start); got != 50*time.Millisecond {
					t.Fatalf("Dial elapsed = %v, want 50ms", got)
				}
				stats := vnet.StreamStats()
				if stats.DelayedConns != 0 {
					t.Fatalf("DelayedConns = %d, want 0", stats.DelayedConns)
				}
				if stats.Dialed != 1 || stats.Accepted != 1 {
					t.Fatalf("StreamStats = %+v, want Dialed=1 Accepted=1", stats)
				}
				_ = res.conn.Close()
				_ = srv.Close()
			})
		})
	}
}

func TestNetHandshakeDelaySnapshotsConfig(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(7)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		cliIP := &net.IPAddr{IP: net.IPv4(10, 0, 0, 1)}
		srvIP := &net.IPAddr{IP: net.IPv4(10, 0, 1, 1)}
		vnet.SetLinkStreamConfig(cliIP, srvIP, wiretest.StreamConfig{
			HandshakeDelay: 80 * time.Millisecond,
			MinSegment:     3,
			MaxSegment:     3,
		})

		accepted := make(chan net.Conn, 1)
		go func() {
			c, err := ln.Accept()
			if err == nil {
				accepted <- c
			}
		}()

		start := time.Now()
		dialed := make(chan error, 1)
		var cli net.Conn
		go func() {
			var err error
			cli, err = vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			dialed <- err
		}()

		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		vnet.ClearLinkStreamConfig(cliIP, srvIP)
		ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 5 * time.Millisecond})

		time.Sleep(59 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-dialed:
			t.Fatalf("Dial finished early at %v: %v", time.Since(start), err)
		default:
		}

		time.Sleep(time.Millisecond)
		synctest.Wait()
		if err := <-dialed; err != nil {
			t.Fatalf("Dial failed: %v", err)
		}
		if got := time.Since(start); got != 80*time.Millisecond {
			t.Fatalf("Dial elapsed = %v, want 80ms", got)
		}
		srv := <-accepted
		faults := ln.Faults()
		if len(faults) != 1 || faults[0].MaxSegment != 3 {
			t.Fatalf("drawn faults = %+v, want single fault with MaxSegment=3", faults)
		}
		_ = cli.Close()
		_ = srv.Close()
	})
}

func TestNetHandshakeDelayCancellationAndCloses(t *testing.T) {
	t.Run("ctx timeout frees port without blocked stats", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
			go func() {
				if c, err := ln.Accept(); err == nil {
					_ = c.Close()
				}
			}()

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err = %v, want DeadlineExceeded", err)
			}
			if got := time.Since(start); got != 30*time.Millisecond {
				t.Fatalf("elapsed = %v, want 30ms", got)
			}
			if st := vnet.StreamStats(); st.Partitioned != 0 || st.Held != 0 {
				t.Fatalf("StreamStats = %+v, want Partitioned=0 Held=0", st)
			}
			ln.SetConfig(wiretest.StreamConfig{})
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("port reuse dial failed: %v", err)
			}
			_ = c.Close()
		})
	})

	t.Run("ctx cancel frees port without blocked stats", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})

			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(25*time.Millisecond, cancel)
			start := time.Now()
			_, err := vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want Canceled", err)
			}
			if got := time.Since(start); got != 25*time.Millisecond {
				t.Fatalf("elapsed = %v, want 25ms", got)
			}
			if st := vnet.StreamStats(); st.Partitioned != 0 || st.Held != 0 {
				t.Fatalf("StreamStats = %+v, want Partitioned=0 Held=0", st)
			}
			ln.SetConfig(wiretest.StreamConfig{})
			go func() {
				if c, err := ln.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("port reuse dial failed: %v", err)
			}
			_ = c.Close()
		})
	})

	t.Run("multi-target partial deadline expires open handshake", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ips := resolveDualHost(t, vnet)
			srv1 := &net.IPAddr{IP: ips[0].AsSlice()}
			cli := &net.IPAddr{IP: loopbackFor(ips[0])}
			vnet.SetLinkStreamConfig(cli, srv1, wiretest.StreamConfig{HandshakeDelay: 10 * time.Second})
			for _, ip := range ips {
				ln := vnet.MustListen("tcp", netip.AddrPortFrom(ip, 80).String())
				go func() {
					if c, err := ln.Accept(); err == nil {
						defer c.Close()
						_, _ = io.Copy(io.Discard, c)
					}
				}()
			}

			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			start := time.Now()
			conn, err := vnet.DialContext(ctx, "tcp", dualHost+":80")
			if err != nil {
				t.Fatalf("DialContext after %v: %v", time.Since(start), err)
			}
			defer conn.Close()
			if got := conn.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap(); got != ips[1] {
				t.Fatalf("connected to %v, want %v", got, ips[1])
			}
			if got := time.Since(start); got != 3*time.Second {
				t.Fatalf("elapsed = %v, want 3s", got)
			}
			st := vnet.StreamStats()
			if st.Partitioned != 0 || st.Held != 0 || st.Dialed != 1 || st.Accepted != 1 {
				t.Fatalf("StreamStats = %+v, want Partitioned=0 Held=0 Dialed=1 Accepted=1", st)
			}
		})
	})

	t.Run("Net.Close wakes handshake with ErrClosed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
			time.AfterFunc(20*time.Millisecond, func() { _ = vnet.Close() })
			start := time.Now()
			_, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, net.ErrClosed) {
				t.Fatalf("err = %v, want net.ErrClosed", err)
			}
			if got := time.Since(start); got != 20*time.Millisecond {
				t.Fatalf("elapsed = %v, want 20ms", got)
			}
		})
	})

	t.Run("StreamListener.Close during open handshake refuses and frees port", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
			time.AfterFunc(20*time.Millisecond, func() { _ = ln.Close() })
			start := time.Now()
			_, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("err = %v, want ECONNREFUSED", err)
			}
			if got := time.Since(start); got != 20*time.Millisecond {
				t.Fatalf("elapsed = %v, want 20ms", got)
			}
			ln2 := vnet.MustListen("tcp", "10.0.1.1:8080")
			go func() {
				if c, err := ln2.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("port reuse dial failed: %v", err)
			}
			_ = c.Close()
		})
	})

	t.Run("RefuseDials during open handshake refuses and frees port", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
			srvIP := &net.IPAddr{IP: net.IPv4(10, 0, 1, 1)}
			time.AfterFunc(20*time.Millisecond, func() { vnet.RefuseDials(srvIP) })
			start := time.Now()
			_, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("err = %v, want ECONNREFUSED", err)
			}
			if got := time.Since(start); got != 20*time.Millisecond {
				t.Fatalf("elapsed = %v, want 20ms", got)
			}
			vnet.AllowDials(srvIP)
			ln.SetConfig(wiretest.StreamConfig{})
			go func() {
				if c, err := ln.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("port reuse dial failed: %v", err)
			}
			_ = c.Close()
		})
	})
}

func TestNetHandshakeDelayBlockersAndStats(t *testing.T) {
	cliAddr := &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 41001}
	srvAddr := &net.TCPAddr{IP: net.IPv4(10, 0, 1, 1), Port: 8080}

	blockers := []struct {
		name  string
		apply func(v *wiretest.Net)
		clear func(v *wiretest.Net)
		part  bool
	}{
		{
			name:  "SetPartition",
			apply: func(v *wiretest.Net) { v.SetPartition(cliAddr, srvAddr, true) },
			clear: func(v *wiretest.Net) { v.SetPartition(cliAddr, srvAddr, false) },
			part:  true,
		},
		{
			name:  "Isolate",
			apply: func(v *wiretest.Net) { v.Isolate(srvAddr) },
			clear: func(v *wiretest.Net) { v.Rejoin(srvAddr) },
			part:  true,
		},
		{
			name:  "Hold",
			apply: func(v *wiretest.Net) { v.Hold(cliAddr, srvAddr) },
			clear: func(v *wiretest.Net) { v.ReleaseAll() },
			part:  false,
		},
	}

	for _, b := range blockers {
		t.Run(b.name+"/active at start waits then runs full delay", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				go func() {
					if c, err := ln.Accept(); err == nil {
						_ = c.Close()
					}
				}()
				b.apply(vnet)
				time.AfterFunc(40*time.Millisecond, func() { b.clear(vnet) })
				start := time.Now()
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				_ = c.Close()
				if got := time.Since(start); got != 90*time.Millisecond {
					t.Fatalf("elapsed = %v, want 90ms", got)
				}
			})
		})

		t.Run(b.name+"/mid-handshake cleared after delay finishes on unblock", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				go func() {
					if c, err := ln.Accept(); err == nil {
						_ = c.Close()
					}
				}()
				time.AfterFunc(20*time.Millisecond, func() { b.apply(vnet) })
				time.AfterFunc(90*time.Millisecond, func() { b.clear(vnet) })
				start := time.Now()
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				_ = c.Close()
				if got := time.Since(start); got != 90*time.Millisecond {
					t.Fatalf("elapsed = %v, want 90ms", got)
				}
			})
		})

		t.Run(b.name+"/mid-handshake cleared before delay does not extend timer", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				go func() {
					if c, err := ln.Accept(); err == nil {
						_ = c.Close()
					}
				}()
				time.AfterFunc(10*time.Millisecond, func() { b.apply(vnet) })
				time.AfterFunc(30*time.Millisecond, func() { b.clear(vnet) })
				start := time.Now()
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				_ = c.Close()
				if got := time.Since(start); got != 50*time.Millisecond {
					t.Fatalf("elapsed = %v, want 50ms", got)
				}
			})
		})

		t.Run(b.name+"/mid-handshake timeout records stats on net and listener", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				time.AfterFunc(20*time.Millisecond, func() { b.apply(vnet) })
				ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
				defer cancel()
				_, err := vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				want := wiretest.StreamStats{Held: 1}
				if b.part {
					want = wiretest.StreamStats{Partitioned: 1}
				}
				if got := vnet.StreamStats(); got != want {
					t.Fatalf("Net.StreamStats = %+v, want %+v", got, want)
				}
				if got := ln.Stats(); got != want {
					t.Fatalf("StreamListener.Stats = %+v, want %+v", got, want)
				}
			})
		})

		t.Run(b.name+"/mid-handshake listener close ignored while blocked", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				time.AfterFunc(10*time.Millisecond, func() { b.apply(vnet) })
				time.AfterFunc(20*time.Millisecond, func() { _ = ln.Close() })
				time.AfterFunc(90*time.Millisecond, func() { b.clear(vnet) })
				start := time.Now()
				_, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if !errors.Is(err, syscall.ECONNREFUSED) {
					t.Fatalf("err = %v, want ECONNREFUSED", err)
				}
				if got := time.Since(start); got != 90*time.Millisecond {
					t.Fatalf("elapsed = %v, want 90ms", got)
				}
			})
		})

		t.Run(b.name+"/timeout after listener close counts only net", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 50 * time.Millisecond})
				time.AfterFunc(10*time.Millisecond, func() { b.apply(vnet) })
				time.AfterFunc(20*time.Millisecond, func() { _ = ln.Close() })
				ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
				defer cancel()
				_, err := vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				want := wiretest.StreamStats{Held: 1}
				if b.part {
					want = wiretest.StreamStats{Partitioned: 1}
				}
				if got := vnet.StreamStats(); got != want {
					t.Fatalf("Net.StreamStats = %+v, want %+v", got, want)
				}
				if got := ln.Stats(); got != (wiretest.StreamStats{}) {
					t.Fatalf("closed StreamListener.Stats = %+v, want zero", got)
				}
			})
		})

		t.Run(b.name+"/refuse then immediate unblock and allow refuses", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
				time.AfterFunc(10*time.Millisecond, func() { b.apply(vnet) })
				time.AfterFunc(20*time.Millisecond, func() { vnet.RefuseDials(srvAddr) })
				time.AfterFunc(30*time.Millisecond, func() {
					b.clear(vnet)
					vnet.AllowDials(srvAddr)
				})
				start := time.Now()
				_, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if !errors.Is(err, syscall.ECONNREFUSED) {
					t.Fatalf("err = %v, want ECONNREFUSED", err)
				}
				if got := time.Since(start); got != 30*time.Millisecond {
					t.Fatalf("elapsed = %v, want 30ms", got)
				}
			})
		})

		t.Run(b.name+"/mid-handshake reentrant context does not deadlock", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
				time.AfterFunc(10*time.Millisecond, func() { b.apply(vnet) })
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
				defer cancel()
				_, err := vnet.DialFromContext(reentrantContext{ctx, vnet}, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				want := wiretest.StreamStats{Held: 1}
				if b.part {
					want = wiretest.StreamStats{Partitioned: 1}
				}
				if got := vnet.StreamStats(); got != want {
					t.Fatalf("Net.StreamStats = %+v, want %+v", got, want)
				}
			})
		})
	}

	t.Run("port rebind during blocked handshake does not pollute replacement listener stats", func(t *testing.T) {
		t.Run("timeout path", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln1 := vnet.MustListen("tcp", srvAddr.String())
				ln1.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})

				ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
				defer cancel()
				errCh := make(chan error, 1)
				go func() {
					c, err := vnet.DialFromContext(ctx, "tcp", cliAddr.String(), srvAddr.String())
					if c != nil {
						_ = c.Close()
					}
					errCh <- err
				}()

				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				vnet.Isolate(srvAddr)
				_ = ln1.Close()
				ln2 := vnet.MustListen("tcp", srvAddr.String())

				err := <-errCh
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("err = %v, want DeadlineExceeded", err)
				}
				if got := vnet.StreamStats(); got.Partitioned != 1 || got.Held != 0 {
					t.Fatalf("Net.StreamStats = %+v, want Partitioned=1 Held=0", got)
				}
				if got := ln1.Stats(); got != (wiretest.StreamStats{}) {
					t.Fatalf("ln1.Stats = %+v, want zero", got)
				}
				if got := ln2.Stats(); got != (wiretest.StreamStats{}) {
					t.Fatalf("ln2.Stats = %+v, want zero", got)
				}
			})
		})

		t.Run("heal path", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				ln1 := vnet.MustListen("tcp", srvAddr.String())
				ln1.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})

				errCh := make(chan error, 1)
				go func() {
					c, err := vnet.DialFromContext(t.Context(), "tcp", cliAddr.String(), srvAddr.String())
					if c != nil {
						_ = c.Close()
					}
					errCh <- err
				}()

				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				vnet.Isolate(srvAddr)
				_ = ln1.Close()
				ln2 := vnet.MustListen("tcp", srvAddr.String())
				accepted := make(chan net.Conn, 1)
				go func() {
					if c, err := ln2.Accept(); err == nil {
						accepted <- c
					}
				}()
				synctest.Wait()

				vnet.Rejoin(srvAddr)
				err := <-errCh
				if !errors.Is(err, syscall.ECONNREFUSED) {
					t.Fatalf("err = %v, want ECONNREFUSED", err)
				}
				select {
				case c := <-accepted:
					_ = c.Close()
					t.Fatal("replacement listener accepted dial from closed listener")
				default:
				}
				if got := ln2.Stats(); got != (wiretest.StreamStats{}) {
					t.Fatalf("ln2.Stats = %+v, want zero", got)
				}
			})
		})
	})

	t.Run("listener close immediately followed by blocker refuses open handshake", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			apply func(v *wiretest.Net)
		}{
			{name: "Isolate", apply: func(v *wiretest.Net) { v.Isolate(srvAddr) }},
			{name: "Hold", apply: func(v *wiretest.Net) { v.Hold(cliAddr, srvAddr) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(1)
					defer vnet.Close()
					ln := vnet.MustListen("tcp", srvAddr.String())
					ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})

					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					start := time.Now()
					errCh := make(chan error, 1)
					go func() {
						c, err := vnet.DialFromContext(ctx, "tcp", cliAddr.String(), srvAddr.String())
						if c != nil {
							_ = c.Close()
						}
						errCh <- err
					}()

					time.Sleep(20 * time.Millisecond)
					synctest.Wait()
					_ = ln.Close()
					tc.apply(vnet)

					err := <-errCh
					if !errors.Is(err, syscall.ECONNREFUSED) {
						t.Fatalf("err = %v, want ECONNREFUSED", err)
					}
					if got := time.Since(start); got != 20*time.Millisecond {
						t.Fatalf("elapsed = %v, want 20ms", got)
					}
					if got := vnet.StreamStats(); got.Partitioned != 0 || got.Held != 0 {
						t.Fatalf("Net.StreamStats = %+v, want Partitioned=0 Held=0", got)
					}
					if got := ln.Stats(); got.Partitioned != 0 || got.Held != 0 {
						t.Fatalf("StreamListener.Stats = %+v, want Partitioned=0 Held=0", got)
					}
				})
			})
		}
	})
}

func TestNetHandshakeDelayStandaloneAndMaxDuration(t *testing.T) {
	t.Run("standalone NewStreamListener ignores HandshakeDelay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewStreamListener(1, wiretest.StreamConfig{HandshakeDelay: time.Hour})
			defer ln.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err == nil {
					accepted <- c
				}
			}()
			start := time.Now()
			cli, err := ln.DialContext(t.Context(), "pipe", "")
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			srv := <-accepted
			if got := time.Since(start); got != 0 {
				t.Fatalf("standalone elapsed = %v, want 0", got)
			}
			_ = cli.Close()
			_ = srv.Close()
		})
	})

	t.Run("MaxInt64 HandshakeDelay canceled by ctx", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: math.MaxInt64})
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(15*time.Millisecond, cancel)
			start := time.Now()
			_, err := vnet.DialFromContext(ctx, "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want Canceled", err)
			}
			if got := time.Since(start); got != 15*time.Millisecond {
				t.Fatalf("elapsed = %v, want 15ms", got)
			}
		})
	})
}
