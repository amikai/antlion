package wiretest_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

type uncomparableErr []string

func (e uncomparableErr) Error() string {
	if len(e) == 0 {
		return ""
	}
	return e[0]
}

type mockLingerConn struct {
	net.Conn
	lingerMu    sync.Mutex
	lingerCalls []int
	lingerErr   error
	closeCalls  atomic.Int32
	closeErr    error
}

func (c *mockLingerConn) SetLinger(sec int) error {
	c.lingerMu.Lock()
	c.lingerCalls = append(c.lingerCalls, sec)
	err := c.lingerErr
	c.lingerMu.Unlock()
	return err
}

func (c *mockLingerConn) Close() error {
	c.closeCalls.Add(1)
	if c.closeErr != nil {
		return c.closeErr
	}
	return c.Conn.Close()
}

type mockResetAndLingerConn struct {
	mockLingerConn
	resetCalls atomic.Int32
	resetErr   error
}

func (c *mockResetAndLingerConn) Reset() error {
	c.resetCalls.Add(1)
	return c.resetErr
}

func dialRealTCPPair(t *testing.T) (srv, cli *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	type acceptRes struct {
		c   *net.TCPConn
		err error
	}
	ch := make(chan acceptRes, 1)
	go func() {
		c, err := ln.AcceptTCP()
		ch <- acceptRes{c, err}
	}()

	cli, err = net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		_ = ln.Close()
		<-ch
		t.Fatalf("DialTCP: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	res := <-ch
	if res.err != nil {
		t.Fatalf("AcceptTCP: %v", res.err)
	}
	t.Cleanup(func() { _ = res.c.Close() })
	return res.c, cli
}

func TestFaultConnResetViaSetLinger(t *testing.T) {
	t.Run("SetLinger(0) then Close once with cached result", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			wantErr := errors.New("close failed")
			mc := &mockLingerConn{Conn: rawCli, closeErr: wantErr}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{})

			var wg sync.WaitGroup
			errs := make([]error, 8)
			for i := range errs {
				wg.Go(func() {
					if i%2 == 0 {
						errs[i] = fc.Reset()
					} else {
						errs[i] = fc.Close()
					}
				})
			}
			wg.Wait()

			if got := mc.closeCalls.Load(); got != 1 {
				t.Fatalf("Close calls = %d, want 1", got)
			}
			for i, err := range errs {
				if !errors.Is(err, wantErr) {
					t.Fatalf("errs[%d] = %v, want %v", i, err, wantErr)
				}
			}
			mc.lingerMu.Lock()
			lingerCalls := append([]int(nil), mc.lingerCalls...)
			mc.lingerMu.Unlock()
			if len(lingerCalls) > 1 || (len(lingerCalls) == 1 && lingerCalls[0] != 0) {
				t.Fatalf("SetLinger calls = %v, want [] or [0]", lingerCalls)
			}
		})
	})

	t.Run("SetLinger(0) nil with Close() ErrUnsupported does not double-close", func(t *testing.T) {
		for _, disconnect := range []bool{false, true} {
			name := "Reset"
			if disconnect {
				name = "DisconnectAfterBytes"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv, rawCli := wiretest.NewPipePair()
					defer srv.Close()
					mc := &mockLingerConn{Conn: rawCli, closeErr: errors.ErrUnsupported}
					fault := wiretest.StreamFault{}
					if disconnect {
						fault = wiretest.StreamFault{
							DisconnectAfterBytes: 1,
							ResetOnDisconnect:    true,
							Direction:            wiretest.DirOutbound,
						}
					}
					fc := wiretest.WrapConn(mc, fault)

					var err error
					if disconnect {
						if _, err = fc.Write([]byte("a")); err != nil {
							t.Fatalf("Write: %v", err)
						}
						if _, err := fc.Write([]byte("b")); !errors.Is(err, wiretest.ErrDisconnected) {
							t.Fatalf("Write after disconnect err = %v, want ErrDisconnected", err)
						}
						err = fc.Close()
					} else {
						err = fc.Reset()
					}
					if !errors.Is(err, errors.ErrUnsupported) {
						t.Fatalf("err = %v, want ErrUnsupported", err)
					}
					if got := mc.closeCalls.Load(); got != 1 {
						t.Fatalf("Close calls = %d, want 1", got)
					}
					if _, err := fc.Write([]byte("c")); !errors.Is(err, net.ErrClosed) {
						t.Fatalf("Write after close err = %v, want net.ErrClosed", err)
					}
					if err2 := fc.Close(); !errors.Is(err2, errors.ErrUnsupported) {
						t.Fatalf("second Close err = %v, want cached ErrUnsupported", err2)
					}
					if got := mc.closeCalls.Load(); got != 1 {
						t.Fatalf("Close calls after second Close = %d, want 1", got)
					}
				})
			})
		}
	})

	t.Run("SetLinger(0) ErrUnsupported leaves FaultConn open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			defer rawCli.Close()
			mc := &mockLingerConn{Conn: rawCli, lingerErr: errors.ErrUnsupported}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{})

			if err := fc.Reset(); !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("Reset err = %v, want ErrUnsupported", err)
			}
			if got := mc.closeCalls.Load(); got != 0 {
				t.Fatalf("Close calls = %d, want 0", got)
			}
			if _, err := fc.Write([]byte("still-open")); err != nil {
				t.Fatalf("Write after unsupported Reset: %v", err)
			}
			buf := make([]byte, 16)
			n, err := srv.Read(buf)
			if err != nil || string(buf[:n]) != "still-open" {
				t.Fatalf("srv.Read = (%q, %v), want (still-open, nil)", buf[:n], err)
			}
		})
	})

	t.Run("SetLinger(0) non-unsupported error still closes underlying conn", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			lingerErr := errors.New("linger boom")
			closeErr := errors.New("close boom")
			mc := &mockLingerConn{Conn: rawCli, lingerErr: lingerErr, closeErr: closeErr}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{})

			err := fc.Reset()
			if !errors.Is(err, lingerErr) || !errors.Is(err, closeErr) {
				t.Fatalf("Reset err = %v, want joined %v and %v", err, lingerErr, closeErr)
			}
			if got := mc.closeCalls.Load(); got != 1 {
				t.Fatalf("Close calls = %d, want 1", got)
			}
			if _, err := fc.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Write after Reset err = %v, want net.ErrClosed", err)
			}
			if err2 := fc.Close(); !errors.Is(err2, lingerErr) || !errors.Is(err2, closeErr) {
				t.Fatalf("Close err = %v, want cached joined error", err2)
			}
		})
	})

	t.Run("Reset() takes precedence over SetLinger(0)", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			mc := &mockResetAndLingerConn{
				mockLingerConn: mockLingerConn{Conn: rawCli},
			}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{})
			if err := fc.Reset(); err != nil {
				t.Fatalf("Reset: %v", err)
			}
			if got := mc.resetCalls.Load(); got != 1 {
				t.Fatalf("Reset calls = %d, want 1", got)
			}
			mc.lingerMu.Lock()
			lingerCount := len(mc.lingerCalls)
			mc.lingerMu.Unlock()
			if lingerCount != 0 {
				t.Fatalf("SetLinger calls = %d, want 0", lingerCount)
			}
		})
	})

	t.Run("DisconnectAfterBytes ResetOnDisconnect falls back when SetLinger unsupported", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			mc := &mockLingerConn{Conn: rawCli, lingerErr: errors.ErrUnsupported}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{
				DisconnectAfterBytes: 4,
				ResetOnDisconnect:    true,
				Direction:            wiretest.DirOutbound,
			})
			if _, err := fc.Write([]byte("abcd")); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if got := mc.closeCalls.Load(); got != 1 {
				t.Fatalf("Close calls = %d, want 1", got)
			}
			if _, err := fc.Write([]byte("e")); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("Write after disconnect err = %v, want ErrDisconnected", err)
			}
		})
	})

	t.Run("Reset after Close does not call SetLinger", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, rawCli := wiretest.NewPipePair()
			defer srv.Close()
			mc := &mockLingerConn{Conn: rawCli}
			fc := wiretest.WrapConn(mc, wiretest.StreamFault{})
			if err := fc.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := fc.Reset(); err != nil {
				t.Fatalf("Reset after Close: %v", err)
			}
			mc.lingerMu.Lock()
			defer mc.lingerMu.Unlock()
			if len(mc.lingerCalls) != 0 {
				t.Fatalf("SetLinger calls = %v, want none", mc.lingerCalls)
			}
		})
	})
}

type pausingLingerTCPConn struct {
	*net.TCPConn
	pauseOnce   sync.Once
	closePaused chan struct{}
	release     chan struct{}
}

func (c *pausingLingerTCPConn) Close() error {
	c.pauseOnce.Do(func() {
		close(c.closePaused)
		<-c.release
	})
	return c.TCPConn.Close()
}

func TestFaultConnSetLingerSerializedWithReset(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault wiretest.StreamFault
		drive func(t *testing.T, fc *wiretest.FaultConn)
	}{
		{
			name: "ExplicitReset",
			drive: func(t *testing.T, fc *wiretest.FaultConn) {
				if err := fc.Reset(); err != nil {
					t.Errorf("Reset: %v", err)
				}
			},
		},
		{
			name:  "InjectedDisconnectReset",
			fault: wiretest.StreamFault{DisconnectAfterBytes: 1, ResetOnDisconnect: true},
			drive: func(_ *testing.T, fc *wiretest.FaultConn) {
				_, _ = fc.Write([]byte("x"))
			},
		},
		{
			name: "InjectedDropReset",
			drive: func(_ *testing.T, fc *wiretest.FaultConn) {
				fc.DropNext(wiretest.DirOutbound, wiretest.DropReset)
				_, _ = fc.Write([]byte("x"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, cli := dialRealTCPPair(t)
			pausing := &pausingLingerTCPConn{
				TCPConn:     srv,
				closePaused: make(chan struct{}),
				release:     make(chan struct{}),
			}
			fc := wiretest.WrapConn(pausing, tc.fault)

			resetDone := make(chan struct{})
			go func() {
				defer close(resetDone)
				tc.drive(t, fc)
			}()

			select {
			case <-pausing.closePaused:
			case <-resetDone:
				t.Fatal("reset driver returned before reaching Close")
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for Close")
			}
			lingerErr := make(chan error, 1)
			go func() {
				lingerErr <- fc.SetLinger(-1)
			}()

			select {
			case err := <-lingerErr:
				close(pausing.release)
				<-resetDone
				t.Fatalf("SetLinger(-1) returned %v while fallback reset was between SetLinger(0) and Close", err)
			case <-time.After(25 * time.Millisecond):
			}

			close(pausing.release)
			<-resetDone
			if err := <-lingerErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("SetLinger(-1) after serialized reset = %v, want net.ErrClosed", err)
			}

			if err := cli.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 16)
			var err error
			for range 4 {
				_, err = cli.Read(buf)
				if err != nil {
					break
				}
			}
			if !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("peer Read err = %v, want ECONNRESET", err)
			}
		})
	}
}

type delayedCloseLingerConn struct {
	net.Conn
	pipe     *wiretest.StreamConn
	entered  chan struct{}
	closeDur time.Duration
}

func (c *delayedCloseLingerConn) SetLinger(sec int) error {
	return c.pipe.SetLinger(sec)
}

func (c *delayedCloseLingerConn) Close() error {
	close(c.entered)
	time.Sleep(c.closeDur)
	return c.pipe.Close()
}

func TestFaultConnSetLingerDelayedCloseSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		defer srv.Close()

		delayed := &delayedCloseLingerConn{
			Conn:     cli,
			pipe:     cli,
			entered:  make(chan struct{}),
			closeDur: 100 * time.Millisecond,
		}
		fc := wiretest.WrapConn(delayed, wiretest.StreamFault{})

		start := time.Now()
		resetErr := make(chan error, 1)
		go func() {
			resetErr <- fc.Reset()
		}()

		<-delayed.entered
		if err := fc.SetLinger(-1); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("SetLinger(-1) during delayed reset = %v, want net.ErrClosed", err)
		}
		if err := <-resetErr; err != nil {
			t.Fatalf("Reset: %v", err)
		}
		if got := time.Since(start); got != 100*time.Millisecond {
			t.Fatalf("elapsed = %v, want 100ms", got)
		}
		if n, err := srv.Read(make([]byte, 16)); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("peer Read = (%d, %v), want (0, ECONNRESET)", n, err)
		}
	})
}

func TestFaultConnRealTCPReset(t *testing.T) {
	t.Run("Reset sends TCP RST", func(t *testing.T) {
		srv, cli := dialRealTCPPair(t)
		fc := wiretest.WrapConn(srv, wiretest.StreamFault{})

		if _, err := fc.Write([]byte("unread")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := fc.Reset(); err != nil {
			t.Fatalf("Reset: %v", err)
		}
		if err := cli.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 16)
		// On loopback the kernel may deliver already-queued bytes before surfacing RST.
		var err error
		for range 4 {
			_, err = cli.Read(buf)
			if err != nil {
				break
			}
		}
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("peer Read err = %v, want ECONNRESET", err)
		}
	})

	t.Run("DisconnectAfterBytes ResetOnDisconnect sends TCP RST", func(t *testing.T) {
		srv, cli := dialRealTCPPair(t)
		fc := wiretest.WrapConn(srv, wiretest.StreamFault{
			DisconnectAfterBytes: 4,
			ResetOnDisconnect:    true,
			Direction:            wiretest.DirOutbound,
		})

		if _, err := fc.Write([]byte("ping")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := cli.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 16)
		var err error
		for range 4 {
			_, err = cli.Read(buf)
			if err != nil {
				break
			}
		}
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("peer Read err = %v, want ECONNRESET", err)
		}
	})

	t.Run("nested WrapConn forwards Reset to TCPConn", func(t *testing.T) {
		srv, cli := dialRealTCPPair(t)
		inner := wiretest.WrapConn(srv, wiretest.StreamFault{})
		outer := wiretest.WrapConn(inner, wiretest.StreamFault{})

		if err := outer.Reset(); err != nil {
			t.Fatalf("outer.Reset: %v", err)
		}
		if err := cli.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := cli.Read(make([]byte, 16)); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("peer Read err = %v, want ECONNRESET", err)
		}
	})
}

func TestFaultConnFailAndStallVirtual(t *testing.T) {
	t.Run("Fail isolates directions and recovers on nil", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			errWrite := errors.New("write boom")
			errRead := errors.New("read boom")

			fc.Fail(wiretest.DirOutbound, errWrite)
			if n, err := fc.Write([]byte("no")); n != 0 || !errors.Is(err, errWrite) {
				t.Fatalf("Write = (%d, %v), want (0, %v)", n, err, errWrite)
			}
			if _, err := srv.Write([]byte("ok-in")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 16)
			if n, err := fc.Read(buf); err != nil || string(buf[:n]) != "ok-in" {
				t.Fatalf("Read while write failed = (%q, %v), want (ok-in, nil)", buf[:n], err)
			}

			fc.Fail(wiretest.DirOutbound, nil)
			if _, err := fc.Write([]byte("ok-out")); err != nil {
				t.Fatalf("Write after clear: %v", err)
			}
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "ok-out" {
				t.Fatalf("srv.Read = (%q, %v), want (ok-out, nil)", buf[:n], err)
			}

			fc.Fail(wiretest.DirInbound, errRead)
			if n, err := fc.Read(buf); n != 0 || !errors.Is(err, errRead) {
				t.Fatalf("Read = (%d, %v), want (0, %v)", n, err, errRead)
			}
			if _, err := fc.Write([]byte("still-out")); err != nil {
				t.Fatalf("Write while read failed: %v", err)
			}
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "still-out" {
				t.Fatalf("srv.Read = (%q, %v), want (still-out, nil)", buf[:n], err)
			}

			// Replacing one non-nil uncomparable error with another of the same
			// concrete type must not panic.
			errU1 := uncomparableErr{"first"}
			errU2 := uncomparableErr{"second"}
			fc.Fail(wiretest.DirOutbound, errU1)
			fc.Fail(wiretest.DirOutbound, errU2)
			if _, err := fc.Write([]byte("u")); err == nil || err.Error() != "second" {
				t.Fatalf("Write after uncomparable Fail replacement = %v, want second", err)
			}
			fc.Fail(wiretest.DirOutbound, nil)

			// Stall(dir, false) must not clear an active Fail error.
			fc.Stall(wiretest.DirInbound, false)
			if n, err := fc.Read(buf); n != 0 || !errors.Is(err, errRead) {
				t.Fatalf("Read after Stall(false) = (%d, %v), want (0, %v)", n, err, errRead)
			}

			// Deadline and Close take precedence over Fail.
			if err := fc.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read with expired deadline = %v, want ErrDeadlineExceeded", err)
			}
			if err := fc.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Read(buf); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Read after Close = %v, want net.ErrClosed", err)
			}
		})
	})

	t.Run("Stall blocks one direction durably and wakes on unstall, Fail, deadline, half-close, Close, Reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			// Stall inbound; outbound keeps working.
			fc.Stall(wiretest.DirInbound, true)
			if _, err := srv.Write([]byte("held")); err != nil {
				t.Fatal(err)
			}
			readRes := make(chan string, 1)
			readErr := make(chan error, 1)
			go func() {
				buf := make([]byte, 16)
				n, err := fc.Read(buf)
				readRes <- string(buf[:n])
				readErr <- err
			}()
			synctest.Wait()

			if _, err := fc.Write([]byte("ping")); err != nil {
				t.Fatalf("Write while read stalled: %v", err)
			}
			buf := make([]byte, 16)
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "ping" {
				t.Fatalf("srv.Read = (%q, %v), want (ping, nil)", buf[:n], err)
			}
			select {
			case err := <-readErr:
				t.Fatalf("stalled Read returned early: %v", err)
			default:
			}

			start := time.Now()
			fc.Stall(wiretest.DirInbound, false)
			if err := <-readErr; err != nil {
				t.Fatalf("Read after unstall: %v", err)
			}
			if got := <-readRes; got != "held" {
				t.Fatalf("Read = %q, want held", got)
			}
			if got := time.Since(start); got != 0 {
				t.Fatalf("unstall wake took %v, want 0", got)
			}

			// Stall outbound woken by deadline.
			fc.Stall(wiretest.DirOutbound, true)
			start = time.Now()
			if err := fc.SetWriteDeadline(start.Add(75 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Write([]byte("late")); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("stalled Write err = %v, want ErrDeadlineExceeded", err)
			}
			if got := time.Since(start); got != 75*time.Millisecond {
				t.Fatalf("deadline elapsed = %v, want 75ms", got)
			}
			if err := fc.SetWriteDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}

			// Stall woken by Fail(err).
			errInjected := errors.New("switched to fail")
			wErr := make(chan error, 1)
			go func() {
				_, err := fc.Write([]byte("blocked"))
				wErr <- err
			}()
			synctest.Wait()
			fc.Fail(wiretest.DirOutbound, errInjected)
			if err := <-wErr; !errors.Is(err, errInjected) {
				t.Fatalf("stalled Write after Fail err = %v, want %v", err, errInjected)
			}

			// Stall woken by Fail(nil).
			fc.Stall(wiretest.DirOutbound, true)
			go func() {
				_, err := fc.Write([]byte("resumed"))
				wErr <- err
			}()
			synctest.Wait()
			fc.Fail(wiretest.DirOutbound, nil)
			if err := <-wErr; err != nil {
				t.Fatalf("stalled Write after Fail(nil): %v", err)
			}
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "resumed" {
				t.Fatalf("srv.Read = (%q, %v), want (resumed, nil)", buf[:n], err)
			}

			// Stall woken by CloseRead / CloseWrite.
			fc.Stall(wiretest.DirBoth, true)
			rErr := make(chan error, 1)
			go func() {
				_, err := fc.Read(buf)
				rErr <- err
			}()
			go func() {
				_, err := fc.Write([]byte("w"))
				wErr <- err
			}()
			synctest.Wait()
			if err := fc.CloseRead(); err != nil {
				t.Fatalf("CloseRead: %v", err)
			}
			if err := <-rErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Read after CloseRead err = %v, want net.ErrClosed", err)
			}
			if err := fc.CloseWrite(); err != nil {
				t.Fatalf("CloseWrite: %v", err)
			}
			if err := <-wErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Write after CloseWrite err = %v, want net.ErrClosed", err)
			}
		})
	})

	t.Run("Stall woken by Close and Reset, SetFault preserves live controls", func(t *testing.T) {
		for _, useReset := range []bool{false, true} {
			name := "Close"
			if useReset {
				name = "Reset"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv, cli := wiretest.NewPipePair()
					defer srv.Close()
					fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
					fc.Stall(wiretest.DirInbound, true)
					fc.SetFault(wiretest.StreamFault{Delay: time.Millisecond})

					rErr := make(chan error, 1)
					go func() {
						_, err := fc.Read(make([]byte, 8))
						rErr <- err
					}()
					synctest.Wait()

					if useReset {
						if err := fc.Reset(); err != nil {
							t.Fatal(err)
						}
					} else {
						if err := fc.Close(); err != nil {
							t.Fatal(err)
						}
					}
					if err := <-rErr; !errors.Is(err, net.ErrClosed) {
						t.Fatalf("Read err = %v, want net.ErrClosed", err)
					}
				})
			})
		}
	})

	t.Run("Stall and Fail during staged delay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     50 * time.Millisecond,
				Direction: wiretest.DirInbound,
			})
			if _, err := srv.Write([]byte("delayed")); err != nil {
				t.Fatal(err)
			}
			// Trigger read into pending, interrupted by deadline before delivery.
			if err := fc.SetReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read err = %v, want ErrDeadlineExceeded", err)
			}
			if err := fc.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			fc.Stall(wiretest.DirInbound, true)
			resCh := make(chan string, 1)
			go func() {
				buf := make([]byte, 16)
				n, err := fc.Read(buf)
				if err != nil {
					resCh <- "ERR:" + err.Error()
					return
				}
				resCh <- string(buf[:n])
			}()
			time.Sleep(100 * time.Millisecond)
			select {
			case got := <-resCh:
				t.Fatalf("Read drained pending while stalled: %q", got)
			default:
			}
			fc.Stall(wiretest.DirInbound, false)
			if got := <-resCh; got != "delayed" {
				t.Fatalf("Read after unstall = %q, want delayed", got)
			}

			// Now verify Fail takes precedence over staged pending bytes.
			if _, err := srv.Write([]byte("queued")); err != nil {
				t.Fatal(err)
			}
			if err := fc.SetReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("prime second staged Read err = %v, want ErrDeadlineExceeded", err)
			}
			if err := fc.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			errBoom := errors.New("fail staged")
			fc.Fail(wiretest.DirInbound, errBoom)
			if n, err := fc.Read(make([]byte, 16)); n != 0 || !errors.Is(err, errBoom) {
				t.Fatalf("Read with Fail on staged bytes = (%d, %v), want (0, %v)", n, err, errBoom)
			}
			fc.Fail(wiretest.DirInbound, nil)
			time.Sleep(50 * time.Millisecond)
			buf := make([]byte, 16)
			if n, err := fc.Read(buf); err != nil || string(buf[:n]) != "queued" {
				t.Fatalf("Read after clearing Fail = (%q, %v), want (queued, nil)", buf[:n], err)
			}
		})
	})

	t.Run("Fail after outbound delay skips underlying write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     50 * time.Millisecond,
				Direction: wiretest.DirOutbound,
			})
			errBoom := errors.New("write aborted")
			errCh := make(chan error, 1)
			go func() {
				_, err := fc.Write([]byte("skip-me"))
				errCh <- err
			}()
			time.Sleep(10 * time.Millisecond)
			fc.Fail(wiretest.DirOutbound, errBoom)
			if err := <-errCh; !errors.Is(err, errBoom) {
				t.Fatalf("Write err = %v, want %v", err, errBoom)
			}
			if err := srv.SetReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if _, err := srv.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("srv unexpectedly received data: %v", err)
			}
		})
	})
}

func TestFaultConnDropNextVirtual(t *testing.T) {
	t.Run("Outbound DropSilent keeps conn open and skips MaxSegment split", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(srv, wiretest.StreamFault{
				MaxSegment:           3,
				DisconnectAfterBytes: 10,
				Direction:            wiretest.DirOutbound,
			})
			fc.DropNext(wiretest.DirOutbound, wiretest.DropSilent)

			// 0-byte write must not consume armed drop.
			if n, err := fc.Write(nil); n != 0 || err != nil {
				t.Fatalf("Write(nil) = (%d, %v), want (0, nil)", n, err)
			}
			if n, err := fc.Write([]byte("dropped-reply")); n != len("dropped-reply") || err != nil {
				t.Fatalf("dropped Write = (%d, %v)", n, err)
			}
			if _, err := fc.Write([]byte("kept")); err != nil {
				t.Fatalf("second Write: %v", err)
			}
			buf := make([]byte, 32)
			n, err := cli.Read(buf)
			if err != nil || string(buf[:n]) != "kept" {
				t.Fatalf("cli.Read = (%q, %v), want (kept, nil)", buf[:n], err)
			}
		})
	})

	t.Run("Outbound DropClose and DropReset", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			action      wiretest.DropAction
			wantPeerErr error
		}{
			{"DropClose", wiretest.DropClose, io.EOF},
			{"DropReset", wiretest.DropReset, syscall.ECONNRESET},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv, cli := wiretest.NewPipePair()
					defer cli.Close()
					fc := wiretest.WrapConn(srv, wiretest.StreamFault{})

					if _, err := cli.Write([]byte("req")); err != nil {
						t.Fatal(err)
					}
					buf := make([]byte, 16)
					n, err := fc.Read(buf)
					if err != nil || string(buf[:n]) != "req" {
						t.Fatalf("fc.Read = (%q, %v), want (req, nil)", buf[:n], err)
					}

					fc.DropNext(wiretest.DirOutbound, tc.action)
					if n, err := fc.Write([]byte("reply")); n != 0 || !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("fc.Write = (%d, %v), want (0, ErrDisconnected)", n, err)
					}
					if n, err := cli.Read(buf); n != 0 || !errors.Is(err, tc.wantPeerErr) {
						t.Fatalf("cli.Read = (%d, %v), want (0, %v)", n, err, tc.wantPeerErr)
					}
					if _, err := fc.Write([]byte("after")); !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("Write after drop err = %v, want ErrDisconnected", err)
					}
				})
			})
		}
	})

	t.Run("Inbound DropSilent discards reply without mutating buffer and preserves EOF", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			fc.DropNext(wiretest.DirInbound, wiretest.DropSilent)
			if _, err := srv.Write([]byte("lost")); err != nil {
				t.Fatal(err)
			}
			// 0-byte read must not consume armed drop.
			if n, err := fc.Read(nil); n != 0 || err != nil {
				t.Fatalf("Read(nil) = (%d, %v), want (0, nil)", n, err)
			}
			go func() {
				time.Sleep(10 * time.Millisecond)
				_, _ = srv.Write([]byte("next"))
			}()
			buf := bytes.Repeat([]byte{'Z'}, 16)
			n, err := fc.Read(buf)
			if err != nil || string(buf[:n]) != "next" {
				t.Fatalf("fc.Read = (%q, %v), want (next, nil)", buf[:n], err)
			}

			// Verify DropSilent preserves simultaneous (n, io.EOF).
			fc.DropNext(wiretest.DirInbound, wiretest.DropSilent)
			if _, err := srv.Write([]byte("last")); err != nil {
				t.Fatal(err)
			}
			if err := srv.Close(); err != nil {
				t.Fatal(err)
			}
			buf = bytes.Repeat([]byte{'Z'}, 16)
			n, err = fc.Read(buf)
			if n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("fc.Read at EOF = (%d, %v), want (0, io.EOF)", n, err)
			}
			if !bytes.Equal(buf, bytes.Repeat([]byte{'Z'}, 16)) {
				t.Fatalf("caller buffer mutated on dropped read: %q", buf)
			}
		})
	})

	t.Run("Inbound DropClose and DropReset wait for reply, leave buf untouched", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			action  wiretest.DropAction
			wantErr error
		}{
			{"DropClose", wiretest.DropClose, io.EOF},
			{"DropReset", wiretest.DropReset, syscall.ECONNRESET},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv, cli := wiretest.NewPipePair()
					defer srv.Close()
					fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

					fc.DropNext(wiretest.DirInbound, tc.action)
					if _, err := fc.Write([]byte("req")); err != nil {
						t.Fatalf("Write req: %v", err)
					}
					buf := bytes.Repeat([]byte{'Q'}, 16)
					errCh := make(chan error, 1)
					go func() {
						n, err := fc.Read(buf)
						if n != 0 {
							errCh <- errors.New("expected 0 bytes")
							return
						}
						errCh <- err
					}()
					synctest.Wait()
					select {
					case err := <-errCh:
						t.Fatalf("Read returned before server replied: %v", err)
					default:
					}

					srvBuf := make([]byte, 16)
					sn, err := srv.Read(srvBuf)
					if err != nil || string(srvBuf[:sn]) != "req" {
						t.Fatalf("srv.Read = (%q, %v), want (req, nil)", srvBuf[:sn], err)
					}
					if _, err := srv.Write([]byte("reply")); err != nil {
						t.Fatalf("srv.Write: %v", err)
					}
					if err := <-errCh; !errors.Is(err, tc.wantErr) {
						t.Fatalf("fc.Read err = %v, want %v", err, tc.wantErr)
					}
					if !bytes.Equal(buf, bytes.Repeat([]byte{'Q'}, 16)) {
						t.Fatalf("caller buffer mutated: %q", buf)
					}
					if _, err := fc.Read(buf); !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("Read after drop err = %v, want ErrDisconnected", err)
					}
				})
			})
		}
	})

	t.Run("Inbound DropNext armed and disarmed while Read is blocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			buf := bytes.Repeat([]byte{'A'}, 16)
			resCh := make(chan error, 1)
			go func() {
				n, err := fc.Read(buf)
				if n != 0 {
					resCh <- errors.New("non-zero bytes")
					return
				}
				resCh <- err
			}()
			synctest.Wait()
			fc.DropNext(wiretest.DirInbound, wiretest.DropReset)
			if _, err := srv.Write([]byte("secret")); err != nil {
				t.Fatal(err)
			}
			if err := <-resCh; !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("Read err = %v, want ECONNRESET", err)
			}
			if bytes.Contains(buf, []byte("secret")) || !bytes.Equal(buf[:6], make([]byte, 6)) || !bytes.Equal(buf[6:], bytes.Repeat([]byte{'A'}, 10)) {
				t.Fatalf("buffer leaked or altered unexpectedly: %q", buf)
			}
		})

		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			fc.DropNext(wiretest.DirInbound, wiretest.DropClose)
			buf := make([]byte, 16)
			type readOut struct {
				data string
				err  error
			}
			outCh := make(chan readOut, 1)
			go func() {
				n, err := fc.Read(buf)
				outCh <- readOut{string(buf[:n]), err}
			}()
			synctest.Wait()
			fc.DropNext(wiretest.DirInbound, wiretest.DropNone)
			if _, err := srv.Write([]byte("keep")); err != nil {
				t.Fatal(err)
			}
			out := <-outCh
			if out.err != nil || out.data != "keep" {
				t.Fatalf("Read after disarm = (%q, %v), want (keep, nil)", out.data, out.err)
			}
		})

		// Mid-read disarm must still honor MaxSegment and DisconnectAfterBytes without losing bytes.
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				MaxSegment:           3,
				DisconnectAfterBytes: 5,
				Direction:            wiretest.DirInbound,
			})
			fc.DropNext(wiretest.DirInbound, wiretest.DropClose)
			buf := make([]byte, 16)
			type readOut struct {
				data string
				err  error
			}
			outCh := make(chan readOut, 1)
			go func() {
				n, err := fc.Read(buf)
				outCh <- readOut{string(buf[:n]), err}
			}()
			synctest.Wait()
			fc.DropNext(wiretest.DirInbound, wiretest.DropNone)
			if _, err := srv.Write([]byte("abcdef")); err != nil {
				t.Fatal(err)
			}
			out1 := <-outCh
			if out1.err != nil || out1.data != "abc" {
				t.Fatalf("first Read = (%q, %v), want (abc, nil)", out1.data, out1.err)
			}
			n2, err2 := fc.Read(buf)
			if err2 != nil || string(buf[:n2]) != "de" {
				t.Fatalf("second Read = (%q, %v), want (de, nil)", buf[:n2], err2)
			}
			if _, err := fc.Read(buf); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("third Read err = %v, want ErrDisconnected", err)
			}
		})

		// Mid-read disarm with inbound Delay must not mutate caller's buffer while bytes are staged.
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     50 * time.Millisecond,
				Direction: wiretest.DirInbound,
			})
			fc.DropNext(wiretest.DirInbound, wiretest.DropClose)
			buf := bytes.Repeat([]byte{'M'}, 16)
			if err := fc.SetReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			errCh := make(chan error, 1)
			go func() {
				_, err := fc.Read(buf)
				errCh <- err
			}()
			synctest.Wait()
			fc.DropNext(wiretest.DirInbound, wiretest.DropNone)
			if _, err := srv.Write([]byte("late")); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Read err = %v, want ErrDeadlineExceeded", err)
			}
			if !bytes.Equal(buf, bytes.Repeat([]byte{'M'}, 16)) {
				t.Fatalf("caller buffer mutated while bytes were staged: %q", buf)
			}
			if err := fc.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			n, err := fc.Read(buf)
			if err != nil || string(buf[:n]) != "late" {
				t.Fatalf("Read after delay = (%q, %v), want (late, nil)", buf[:n], err)
			}
		})
	})

	t.Run("Inbound DropNext consumes staged pending bytes immediately", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			action  wiretest.DropAction
			wantErr error
		}{
			{"DropClose", wiretest.DropClose, io.EOF},
			{"DropReset", wiretest.DropReset, syscall.ECONNRESET},
			{"DropSilent", wiretest.DropSilent, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv, cli := wiretest.NewPipePair()
					defer srv.Close()
					fc := wiretest.WrapConn(cli, wiretest.StreamFault{
						Delay:     time.Minute,
						Direction: wiretest.DirInbound,
					})
					if _, err := srv.Write([]byte("staged")); err != nil {
						t.Fatal(err)
					}
					if err := fc.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
						t.Fatal(err)
					}
					if _, err := fc.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
						t.Fatalf("prime staged Read err = %v, want ErrDeadlineExceeded", err)
					}
					if err := fc.SetReadDeadline(time.Time{}); err != nil {
						t.Fatal(err)
					}
					fc.DropNext(wiretest.DirInbound, tc.action)
					if tc.action == wiretest.DropSilent {
						fc.SetFault(wiretest.StreamFault{})
						if _, err := srv.Write([]byte("after")); err != nil {
							t.Fatal(err)
						}
						buf := make([]byte, 16)
						n, err := fc.Read(buf)
						if err != nil || string(buf[:n]) != "after" {
							t.Fatalf("Read = (%q, %v), want (after, nil)", buf[:n], err)
						}
						return
					}
					start := time.Now()
					if n, err := fc.Read(make([]byte, 16)); n != 0 || !errors.Is(err, tc.wantErr) {
						t.Fatalf("Read = (%d, %v), want (0, %v)", n, err, tc.wantErr)
					}
					if got := time.Since(start); got != 0 {
						t.Fatalf("drop waited %v, want 0", got)
					}
				})
			})
		}
	})

	t.Run("Inbound DropSilent preserves pendingErr on staged bytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     time.Minute,
				Direction: wiretest.DirInbound,
			})
			if _, err := srv.Write([]byte("staged-eof")); err != nil {
				t.Fatal(err)
			}
			_ = srv.Close()
			if err := fc.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Read(make([]byte, 16)); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("prime staged Read err = %v, want ErrDeadlineExceeded", err)
			}
			if err := fc.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			fc.DropNext(wiretest.DirInbound, wiretest.DropSilent)
			if n, err := fc.Read(make([]byte, 16)); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("Read = (%d, %v), want (0, io.EOF)", n, err)
			}
		})
	})

	t.Run("DropReset falls back to Close on net.Pipe", func(t *testing.T) {
		t.Run("Outbound", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, cli := net.Pipe()
				defer cli.Close()
				fc := wiretest.WrapConn(srv, wiretest.StreamFault{})
				fc.DropNext(wiretest.DirOutbound, wiretest.DropReset)
				if _, err := fc.Write([]byte("x")); !errors.Is(err, wiretest.ErrDisconnected) {
					t.Fatalf("Write err = %v, want ErrDisconnected", err)
				}
				if _, err := cli.Read(make([]byte, 8)); !errors.Is(err, io.EOF) {
					t.Fatalf("cli.Read err = %v, want io.EOF", err)
				}
			})
		})
		t.Run("Inbound", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, cli := net.Pipe()
				defer srv.Close()
				fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
				fc.DropNext(wiretest.DirInbound, wiretest.DropReset)
				go func() { _, _ = srv.Write([]byte("reply")) }()
				if n, err := fc.Read(make([]byte, 8)); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
					t.Fatalf("fc.Read = (%d, %v), want (0, ECONNRESET)", n, err)
				}
				if _, err := srv.Write([]byte("more")); !errors.Is(err, io.ErrClosedPipe) {
					t.Fatalf("srv.Write err = %v, want io.ErrClosedPipe", err)
				}
			})
		})
	})

	t.Run("DirBoth arms independently and invalid args panic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, cli := wiretest.NewPipePair()
			defer srv.Close()
			defer cli.Close()
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

			fc.DropNext(wiretest.DirBoth, wiretest.DropSilent)
			if _, err := fc.Write([]byte("drop-out")); err != nil {
				t.Fatal(err)
			}
			if _, err := fc.Write([]byte("ok-out")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 16)
			n, err := srv.Read(buf)
			if err != nil || string(buf[:n]) != "ok-out" {
				t.Fatalf("srv.Read = (%q, %v), want (ok-out, nil)", buf[:n], err)
			}
			if _, err := srv.Write([]byte("drop-in")); err != nil {
				t.Fatal(err)
			}
			go func() {
				time.Sleep(5 * time.Millisecond)
				_, _ = srv.Write([]byte("ok-in"))
			}()
			n, err = fc.Read(buf)
			if err != nil || string(buf[:n]) != "ok-in" {
				t.Fatalf("fc.Read = (%q, %v), want (ok-in, nil)", buf[:n], err)
			}

			mustPanic(t, "Fail invalid dir", func() { fc.Fail(wiretest.Direction(9), errors.New("x")) })
			mustPanic(t, "Stall invalid dir", func() { fc.Stall(wiretest.Direction(9), true) })
			mustPanic(t, "DropNext invalid dir", func() { fc.DropNext(wiretest.Direction(9), wiretest.DropClose) })
			mustPanic(t, "DropNext invalid action", func() { fc.DropNext(wiretest.DirInbound, wiretest.DropAction(9)) })
		})
	})
}

func TestFaultConnLiveControlsRealTCP(t *testing.T) {
	t.Run("Fail write and Stall read on loopback TCPConn", func(t *testing.T) {
		srv, cli := dialRealTCPPair(t)
		fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

		errWrite := errors.New("tcp write fail")
		fc.Fail(wiretest.DirOutbound, errWrite)
		if _, err := fc.Write([]byte("no")); !errors.Is(err, errWrite) {
			t.Fatalf("Write err = %v, want %v", err, errWrite)
		}
		if _, err := srv.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		fc.Stall(wiretest.DirInbound, true)
		readCh := make(chan string, 1)
		go func() {
			buf := make([]byte, 16)
			n, err := fc.Read(buf)
			if err != nil {
				readCh <- "ERR:" + err.Error()
				return
			}
			readCh <- string(buf[:n])
		}()
		// Writes recover while reads remain stalled.
		fc.Fail(wiretest.DirOutbound, nil)
		if _, err := fc.Write([]byte("ping")); err != nil {
			t.Fatalf("Write after clear: %v", err)
		}
		srvBuf := make([]byte, 16)
		if n, err := srv.Read(srvBuf); err != nil || string(srvBuf[:n]) != "ping" {
			t.Fatalf("srv.Read = (%q, %v), want (ping, nil)", srvBuf[:n], err)
		}
		select {
		case got := <-readCh:
			t.Fatalf("Read returned while stalled: %q", got)
		case <-time.After(30 * time.Millisecond):
		}
		fc.Stall(wiretest.DirInbound, false)
		if got := <-readCh; got != "hello" {
			t.Fatalf("Read after unstall = %q, want hello", got)
		}
	})

	t.Run("Client-side DropNext DropReset and DropClose on loopback TCPConn", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			action  wiretest.DropAction
			wantErr error
		}{
			{"DropClose", wiretest.DropClose, io.EOF},
			{"DropReset", wiretest.DropReset, syscall.ECONNRESET},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, cli := dialRealTCPPair(t)
				fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

				gotReq := make(chan string, 1)
				go func() {
					buf := make([]byte, 16)
					n, err := srv.Read(buf)
					if err != nil {
						gotReq <- "ERR:" + err.Error()
						return
					}
					gotReq <- string(buf[:n])
					_, _ = srv.Write([]byte("committed-reply"))
				}()

				fc.DropNext(wiretest.DirInbound, tc.action)
				if _, err := fc.Write([]byte("commit")); err != nil {
					t.Fatalf("Write: %v", err)
				}
				if err := fc.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
					t.Fatal(err)
				}
				buf := bytes.Repeat([]byte{'X'}, 32)
				if n, err := fc.Read(buf); n != 0 || !errors.Is(err, tc.wantErr) {
					t.Fatalf("fc.Read = (%d, %v), want (0, %v)", n, err, tc.wantErr)
				}
				if got := <-gotReq; got != "commit" {
					t.Fatalf("server got %q, want commit", got)
				}
				if !bytes.Equal(buf, bytes.Repeat([]byte{'X'}, 32)) {
					t.Fatalf("caller buffer mutated: %q", buf)
				}
			})
		}
	})

	t.Run("Server-side DropNext DropReset and DropClose on loopback TCPConn", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			action      wiretest.DropAction
			wantPeerErr error
		}{
			{"DropClose", wiretest.DropClose, io.EOF},
			{"DropReset", wiretest.DropReset, syscall.ECONNRESET},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, cli := dialRealTCPPair(t)
				fc := wiretest.WrapConn(srv, wiretest.StreamFault{})

				if _, err := cli.Write([]byte("commit")); err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, 16)
				n, err := fc.Read(buf)
				if err != nil || string(buf[:n]) != "commit" {
					t.Fatalf("fc.Read = (%q, %v), want (commit, nil)", buf[:n], err)
				}
				fc.DropNext(wiretest.DirOutbound, tc.action)
				if n, err := fc.Write([]byte("reply")); n != 0 || !errors.Is(err, wiretest.ErrDisconnected) {
					t.Fatalf("fc.Write = (%d, %v), want (0, ErrDisconnected)", n, err)
				}
				if err := cli.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if n, err := cli.Read(buf); n != 0 || !errors.Is(err, tc.wantPeerErr) {
					t.Fatalf("cli.Read = (%d, %v), want (0, %v)", n, err, tc.wantPeerErr)
				}
			})
		}
	})
}

func TestFaultConnLiveControlsRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, cli := wiretest.NewPipePair()
		fc := wiretest.WrapConn(cli, wiretest.StreamFault{})

		var wg sync.WaitGroup
		wg.Go(func() {
			defer srv.Close()
			buf := make([]byte, 32)
			for i := range 20 {
				_, _ = srv.Write([]byte("msg"))
				if i%4 == 0 {
					_, _ = srv.Read(buf)
				}
			}
		})
		wg.Go(func() {
			buf := make([]byte, 32)
			for range 40 {
				_, err := fc.Read(buf)
				if errors.Is(err, net.ErrClosed) || errors.Is(err, wiretest.ErrDisconnected) {
					return
				}
			}
		})
		wg.Go(func() {
			for range 40 {
				_, err := fc.Write([]byte("out"))
				if errors.Is(err, net.ErrClosed) || errors.Is(err, wiretest.ErrDisconnected) {
					return
				}
			}
		})
		wg.Go(func() {
			errInj := errors.New("inj")
			for i := range 30 {
				switch i % 6 {
				case 0:
					fc.Fail(wiretest.DirOutbound, errInj)
				case 1:
					fc.Fail(wiretest.DirOutbound, nil)
				case 2:
					fc.Stall(wiretest.DirInbound, true)
				case 3:
					fc.Stall(wiretest.DirInbound, false)
				case 4:
					fc.DropNext(wiretest.DirInbound, wiretest.DropSilent)
				case 5:
					fc.DropNext(wiretest.DirOutbound, wiretest.DropNone)
				}
				time.Sleep(time.Millisecond)
			}
			_ = fc.Close()
		})
		wg.Wait()
	})
}
