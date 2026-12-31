package syslogtest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestWaitForPreCanceledContextAndSimultaneousBroadcast(t *testing.T) {
	t.Run("PreCanceledContextReturnsRecordedMessage", func(t *testing.T) {
		srv := NewUnstartedServer(t)
		srv.mu.Lock()
		srv.core.msgs = append(srv.core.msgs, Message{Seq: 1, Msg: "already-here"})
		srv.mu.Unlock()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		got, err := srv.WaitFor(ctx, func(m Message) bool { return m.Msg == "already-here" })
		if err != nil || got.Seq != 1 {
			t.Fatalf("WaitFor with pre-canceled ctx = (%+v, %v), want Seq=1 nil", got, err)
		}

		if _, err := srv.WaitFor(ctx, func(m Message) bool { return m.Seq == 99 }); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitFor unmatched with pre-canceled ctx err = %v, want context.Canceled", err)
		}
	})

	t.Run("SimultaneousCancellationAndBroadcast", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := NewUnstartedServer(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var got Message
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				got, err = srv.WaitFor(ctx, func(m Message) bool { return m.Seq == 1 })
			}()
			synctest.Wait()

			srv.mu.Lock()
			cancel()
			srv.core.msgs = append(srv.core.msgs, Message{Seq: 1, Msg: "won-race"})
			srv.broadcastLocked()
			srv.mu.Unlock()

			<-done
			if err != nil || got.Seq != 1 || got.Msg != "won-race" {
				t.Fatalf("WaitFor = (%+v, %v), want recorded message", got, err)
			}
		})
	})

	t.Run("NonLoopbackWiretestTLSSAN", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			srv := NewUnstartedServer(t)
			srv.Listener = vnet.MustListen("tcp", "10.0.0.1:6514")
			srv.TLS = &tls.Config{}
			srv.Start()
			defer srv.Close()

			if srv.Certificate().VerifyHostname("10.0.0.1") != nil {
				t.Fatal("generated certificate missing 10.0.0.1 IP SAN")
			}
			raw, err := vnet.DialContext(t.Context(), "tcp", srv.Addr)
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()

			tc := tls.Client(raw, &tls.Config{
				RootCAs:    srv.CertPool(),
				ServerName: "10.0.0.1",
			})
			payload := `<14>1 2026-12-02T19:40:00Z host app - SAN1 - ok`
			if _, err := fmt.Fprintf(tc, "%d %s", len(payload), payload); err != nil {
				t.Fatalf("write over verified non-loopback TLS failed: %v", err)
			}
			_ = tc.Close()

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			msg, err := srv.WaitFor(ctx, func(m Message) bool { return m.MsgID == "SAN1" })
			if err != nil || msg.Msg != "ok" {
				t.Fatalf("WaitFor over non-loopback TLS = (%+v, %v)", msg, err)
			}
		})
	})
}
