package websocket_test

import (
	"context"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// DialContext documents: "The context will be used in the request and in the
// Dialer." After TCP connect succeeds, it applies only ctx.Deadline() to the
// connection and never watches ctx.Done() while writing the upgrade request or
// reading the response. Canceling a WithCancel context has no effect until
// HandshakeTimeout expires (45s on DefaultDialer, or never when zero).
func TestGorillaWSBug_DialContextIgnoresCancel(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in gorilla/websocket v1.5.4-0.20250319132907-e064f32e3674, https://github.com/gorilla/websocket/issues/1063: DialContext ignores context cancellation while it waits for the handshake response")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer func() { _ = vnet.Close() }()

		ln := vnet.MustListen("tcp", "10.0.1.1:80")
		accepted := make(chan net.Conn, 1)
		go func() {
			if c, err := ln.Accept(); err == nil {
				accepted <- c
			}
		}()

		d := websocket.Dialer{
			NetDialContext:   vnet.NewHost("10.0.0.1").DialContext,
			HandshakeTimeout: 10 * time.Second,
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			_, _, err := d.DialContext(ctx, "ws://10.0.1.1:80/", nil)
			done <- err
		}()

		srvConn := <-accepted
		defer func() { _ = srvConn.Close() }()
		cancel()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			_ = srvConn.Close()
			err := <-done
			t.Fatalf("DialContext ignored cancellation for >1s after TCP connect (err=%v)", err)
		}
	})
}
