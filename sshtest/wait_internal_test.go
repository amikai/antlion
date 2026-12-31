package sshtest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/amikai/antlion/wiretest"
)

type spyInternalTB struct {
	testing.TB
	mu     sync.Mutex
	errors []string
}

func (s *spyInternalTB) Helper() {}

func (s *spyInternalTB) Errorf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errors = append(s.errors, fmt.Sprintf(format, args...))
}

func (s *spyInternalTB) reported() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.errors)
}

func TestWaitForCommandPrefersRecordedMatchOverCanceledContext(t *testing.T) {
	t.Parallel()

	t.Run("pre_canceled_context_returns_existing_match", func(t *testing.T) {
		srv := NewUnstartedServer(t)
		srv.record(Command{Seq: 1, Line: "show version"})

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		got, err := srv.WaitForCommand(ctx, func(c Command) bool {
			return c.Line == "show version"
		})
		if err != nil || got.Seq != 1 || got.Line != "show version" {
			t.Fatalf("WaitForCommand = (%+v, %v), want Seq=1 match", got, err)
		}
	})

	t.Run("simultaneous_record_and_cancel", func(t *testing.T) {
		for i := range 100 {
			srv := NewUnstartedServer(t)
			srv.record(Command{Seq: 1, Line: "first"})

			ctx, cancel := context.WithCancel(t.Context())
			got, err := srv.WaitForCommand(ctx, func(c Command) bool {
				if c.Line == "first" {
					srv.record(Command{Seq: 2, Line: "second"})
					cancel()
					return false
				}
				return c.Line == "second"
			})
			if err != nil || got.Line != "second" {
				t.Fatalf("attempt %d: WaitForCommand = (%+v, %v), want recorded match", i, got, err)
			}
		}
	})
}

type failingAcceptListener struct {
	addr    net.Addr
	trigger chan error
}

func (l *failingAcceptListener) Accept() (net.Conn, error) {
	err, ok := <-l.trigger
	if !ok {
		return nil, net.ErrClosed
	}
	return nil, err
}

func (l *failingAcceptListener) Close() error {
	return nil
}

func (l *failingAcceptListener) Addr() net.Addr {
	return l.addr
}

func TestWaitForCommandWakesOnExternalListenerCloseAndAcceptError(t *testing.T) {
	t.Parallel()

	t.Run("external_listener_close_SuppressesReportError_and_drains_commands", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			spy := &spyInternalTB{TB: t}
			ln := wiretest.NewPipeListener()
			srv := NewUnstartedServer(spy)
			srv.Listener = ln
			srv.Start()

			srv.record(Command{Seq: 1, Line: "already-recorded"})

			waitErr := make(chan error, 1)
			go func() {
				_, err := srv.WaitForCommand(t.Context(), func(c Command) bool {
					return c.Line == "never"
				})
				waitErr <- err
			}()
			synctest.Wait()

			_ = ln.Close()
			synctest.Wait()

			if err := <-waitErr; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("WaitForCommand after external ln.Close() = %v, want net.ErrClosed", err)
			}

			got, err := srv.WaitForCommand(t.Context(), func(c Command) bool {
				return c.Line == "already-recorded"
			})
			if err != nil || got.Line != "already-recorded" {
				t.Fatalf("WaitForCommand failed to drain recorded match after serveErr: (%+v, %v)", got, err)
			}

			if errs := spy.reported(); len(errs) != 0 {
				t.Fatalf("unexpected reportError on external net.ErrClosed: %v", errs)
			}
		})
	})

	t.Run("accept_error_reported_and_returned_from_WaitForCommand", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			spy := &spyInternalTB{TB: t}
			sentinel := errors.New("synthetic accept failure")
			ln := &failingAcceptListener{
				addr:    &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 2222},
				trigger: make(chan error, 1),
			}
			srv := NewUnstartedServer(spy)
			srv.Listener = ln
			srv.Start()

			waitErr := make(chan error, 1)
			go func() {
				_, err := srv.WaitForCommand(t.Context(), func(Command) bool { return false })
				waitErr <- err
			}()
			synctest.Wait()

			ln.trigger <- sentinel
			synctest.Wait()

			if err := <-waitErr; !errors.Is(err, sentinel) {
				t.Fatalf("WaitForCommand = %v, want sentinel %v", err, sentinel)
			}
			errs := spy.reported()
			if len(errs) != 1 || !strings.Contains(errs[0], sentinel.Error()) {
				t.Fatalf("reported errors = %v, want single accept error", errs)
			}
		})
	})
}

type stickyErrSSHChannel struct {
	*formalSSHChannel
	stickyErr error
	errCalls  int
}

func (c *stickyErrSSHChannel) Read(p []byte) (int, error) {
	if len(c.chunks) > 0 {
		return c.formalSSHChannel.Read(p)
	}
	c.errCalls++
	if c.errCalls > 16 {
		panic("runShell spun on sticky non-EOF Read error")
	}
	return 0, c.stickyErr
}

func TestRunShellExitsCleanlyOnStickyChannelReadError(t *testing.T) {
	t.Parallel()

	modes, _ := formalHierarchy()
	srv, se, _, baseCh := newFormalSession(t, modes, map[string]string{"show": "ok"}, "show\r\n")
	stickyCh := &stickyErrSSHChannel{
		formalSSHChannel: baseCh,
		stickyErr:        errors.New("transport reset without EOF"),
	}
	se.ch = stickyCh

	se.runShell()

	if stickyCh.errCalls != 2 {
		t.Fatalf("sticky Read error calls = %d, want 2", stickyCh.errCalls)
	}
	if len(stickyCh.exitStatuses) != 0 {
		t.Fatalf("exitStatuses = %v, want none on read error", stickyCh.exitStatuses)
	}
	cmds := srv.Commands()
	if len(cmds) != 1 || cmds[0].Line != "show" {
		t.Fatalf("Commands() = %+v, want [show]", cmds)
	}
	if got, want := stickyCh.out.String(), "r1>show\r\nok\r\nr1>"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}
