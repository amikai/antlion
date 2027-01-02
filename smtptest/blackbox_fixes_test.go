package smtptest_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/smtptest"
	"github.com/amikai/antlion/wiretest"
)

func TestBareCRFollowedByNonLFClosesImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewPipeListener()
		srv := smtptest.NewUnstartedServer(t)
		srv.Listener = ln
		srv.Start()
		defer srv.Close()

		conn, err := ln.DialContext(t.Context(), "tcp", srv.Addr)
		if err != nil {
			t.Fatal(err)
		}
		w := newWire(t, conn)
		w.expect(220)

		// Send bare CR followed by 'X' with NO LF ever sent; server must
		// immediately reply 500 and close without waiting for '\n'.
		w.send("NOOP\rX")
		w.expect(500)
		w.expectClosed()
	})
}

func TestBareCRInDataFollowedByNonLFClosesImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewPipeListener()
		srv := smtptest.NewUnstartedServer(t)
		srv.Listener = ln
		srv.Start()
		defer srv.Close()

		conn, err := ln.DialContext(t.Context(), "tcp", srv.Addr)
		if err != nil {
			t.Fatal(err)
		}
		w := newWire(t, conn)
		w.expect(220)
		w.cmd("EHLO client.test", 250)
		w.cmd("MAIL FROM:<a@example.com>", 250)
		w.cmd("RCPT TO:<b@example.com>", 250)
		w.cmd("DATA", 354)

		w.send("hello\rworld")
		w.expect(554)
		w.expectClosed()
	})
}

func TestSplitCRLFStillWorksAcrossTCPChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewPipeListener()
		srv := smtptest.NewUnstartedServer(t)
		srv.Listener = ln
		srv.Start()
		defer srv.Close()

		conn, err := ln.DialContext(t.Context(), "tcp", srv.Addr)
		if err != nil {
			t.Fatal(err)
		}
		w := newWire(t, conn)
		w.expect(220)

		// Send CR alone, wait so server processes it and blocks for next byte,
		// then send LF.
		w.send("NOOP\r")
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		w.send("\n")
		w.expect(250)

		w.cmd("QUIT", 221)
		w.expectClosed()
	})
}
