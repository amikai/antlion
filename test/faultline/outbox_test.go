// Package faultline_test shows a testkit server running as a process of
// [faultline], a deterministic simulation framework that adds what wiretest
// leaves out: processes that crash and restart, and disks that lose unsynced
// writes. testkit supplies the protocol peer.
//
// A failing seed prints a command that replays it. The replay is best effort
// with the normal compiler. For an exact replay, build with faultline's wrapper,
// which go.mod leaves out because only a replay needs it:
//
//	go get -tool github.com/hmdsefi/faultline/runner/toolexec/cmd/faultline-toolexec@v0.2.0
//	go test -toolexec="$(go tool -n faultline-toolexec)" ./faultline
//
// [faultline]: https://github.com/hmdsefi/faultline
package faultline_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/mail"
	"net/smtp"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/faultline"
	"github.com/hmdsefi/faultline/kernel/fault"
	"github.com/hmdsefi/faultline/shims/fsx"

	"github.com/amikai/testkit/smtptest"
)

const mailSuffix = ".eml"

// outbox is the code under test: it stores mail on disk before accepting it
// and removes it once the SMTP server has taken it. A mail may be delivered
// twice, but an accepted mail must never be lost. The two fields switch on bugs
// that break this promise.
type outbox struct {
	skipSyncDir bool // accept a mail before its file name is durable
	removeFirst bool // remove a mail before delivering it
}

// accept returns nil once the mail survives a crash.
func (o outbox) accept(fsys fsx.FS, id string) error {
	f, err := fsys.OpenFile(id+".tmp", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "Message-ID: <%s>\r\nSubject: hello\r\n\r\nhi\r\n", id)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := fsys.Rename(id+".tmp", id+mailSuffix); err != nil {
		return err
	}
	if o.skipSyncDir {
		return nil
	}
	return fsys.SyncDir(".")
}

// deliverAll sends every stored mail once. A failed mail stays for the next call.
func (o outbox) deliverAll(p *faultline.Process) error {
	entries, err := p.FS.ReadDir(".")
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, mailSuffix) {
			continue
		}
		data, err := fsx.ReadFile(p.FS, name)
		if err != nil {
			return err
		}
		if o.removeFirst {
			if err := p.FS.Remove(name); err != nil {
				return err
			}
		}
		if err := send(p, data); err != nil {
			p.Logf("%s not delivered: %v", name, err)
			continue
		}
		if !o.removeFirst {
			if err := p.FS.Remove(name); err != nil {
				return err
			}
		}
	}
	return nil
}

func send(p *faultline.Process, data []byte) error {
	conn, err := p.Net.DialTimeout("tcp", "mail:25", time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	c, err := smtp.NewClient(conn, "mail")
	if err != nil {
		return err
	}
	if err := c.Mail("app@example.com"); err != nil {
		return err
	}
	if err := c.Rcpt("user@example.com"); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	return w.Close()
}

const (
	runFor    = 40 * time.Second // virtual time; the last quarter has no faults
	acceptFor = 25 * time.Second
)

// result is what one simulated run did.
type result struct {
	boots      int
	accepted   int
	refused    int // RCPT commands answered with 451
	duplicates int
	lost       []string
}

// outboxWorld runs o against a testkit SMTP server while the outbox process
// crashes and loses its network. check sees the result after a quiet period
// that is long enough to deliver every mail still stored.
func outboxWorld(o outbox, check func(result) error) func(*faultline.World) {
	return func(w *faultline.World) {
		var (
			mu       sync.Mutex // guards the variables below
			res      result
			accepted []string
			began    time.Time
			server   *smtptest.Server
		)

		// The fault planner picks servers only. The mail server is added as a
		// client so that it never crashes, because it keeps its mail in memory.
		w.AddClientProcess("mail", func(ctx context.Context, p *faultline.Process) error {
			ln, err := p.Net.Listen("tcp", ":25")
			if err != nil {
				return err
			}
			srv := smtptest.NewUnstartedServer(nil)
			srv.Listener = ln
			rcpts := 0
			srv.SetOnExchange(func(e *smtptest.Exchange) {
				if e.Stage != smtptest.StageCommand || e.Verb != "RCPT" {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if rcpts++; rcpts%4 == 0 {
					res.refused++
					e.Respond(451, "4.7.1 Greylisted, try again later")
				}
			})
			srv.Start()
			defer srv.Close()
			mu.Lock()
			server = srv
			mu.Unlock()
			// The end of the run closes ln, which srv would log as an error if
			// it were still open.
			select {
			case <-ctx.Done():
			case <-time.After(runFor - time.Second):
			}
			return nil
		})

		w.AddProcess("outbox", func(ctx context.Context, p *faultline.Process) error {
			mu.Lock()
			res.boots++
			if began.IsZero() {
				began = time.Now()
			}
			stop := began.Add(acceptFor)
			mu.Unlock()

			for n := 0; ctx.Err() == nil; n++ {
				if time.Now().Before(stop) {
					id := fmt.Sprintf("%d.%d@example.com", p.Incarnation(), n)
					if err := o.accept(p.FS, id); err != nil {
						return err
					}
					mu.Lock()
					accepted = append(accepted, id)
					mu.Unlock()
				}
				if err := o.deliverAll(p); err != nil {
					return err
				}
				time.Sleep(200 * time.Millisecond)
			}
			return nil
		})

		w.Plan(&fault.Random{MaxDown: 1, Rules: []fault.Rule{
			{Kind: fault.KindCrash, Every: 3 * time.Second, MinFor: 200 * time.Millisecond, MaxFor: 2 * time.Second},
			{Kind: fault.KindIsolate, Every: 5 * time.Second, MinFor: 200 * time.Millisecond, MaxFor: 3 * time.Second},
		}})

		w.Final("accepted mail is delivered", func() error {
			mu.Lock()
			defer mu.Unlock()
			delivered := map[string]int{}
			for _, m := range server.Messages() {
				msg, err := mail.ReadMessage(bytes.NewReader(m.Data))
				if err != nil {
					return err
				}
				delivered[strings.Trim(msg.Header.Get("Message-ID"), "<>")]++
			}
			res.accepted = len(accepted)
			for _, id := range accepted {
				switch n := delivered[id]; {
				case n == 0:
					res.lost = append(res.lost, id)
				case n > 1:
					res.duplicates++
				}
			}
			return check(res)
		})
	}
}

func options() faultline.Options {
	return faultline.Options{Mode: faultline.ModeGoroutine, Seeds: 30, Duration: runFor, FailOnLeak: true}
}

func TestOutboxDeliversAcceptedMail(t *testing.T) {
	var total result
	faultline.Run(t, options(), outboxWorld(outbox{}, func(r result) error {
		total.boots += r.boots
		total.accepted += r.accepted
		total.refused += r.refused
		total.duplicates += r.duplicates
		if len(r.lost) > 0 {
			return fmt.Errorf("%d of %d accepted mails lost, the first: %s", len(r.lost), r.accepted, r.lost[0])
		}
		return nil
	}))
	t.Logf("%d boots, %d mails accepted, %d refused with 451, %d delivered more than once",
		total.boots, total.accepted, total.refused, total.duplicates)
}

// TestOutboxBugsLoseMail checks that the simulation above can fail: each bug
// must lose mail on at least one seed.
func TestOutboxBugsLoseMail(t *testing.T) {
	for _, tt := range []struct {
		name string
		bug  outbox
	}{
		{"accept_without_syncdir", outbox{skipSyncDir: true}},
		{"remove_before_delivery", outbox{removeFirst: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runs, lost := 0, 0
			faultline.Run(t, options(), outboxWorld(tt.bug, func(r result) error {
				if len(r.lost) > 0 {
					runs++
					lost += len(r.lost)
				}
				return nil
			}))
			t.Logf("%d mails lost in %d runs", lost, runs)
			if runs == 0 {
				t.Error("no seed lost mail, so the simulation does not catch this bug")
			}
		})
	}
}
