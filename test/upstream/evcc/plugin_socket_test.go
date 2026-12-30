package evcc_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcc-io/evcc/plugin"
)

// TestSocketPluginIgnoresInsecureTLS proves that plugin/socket.go configures
// p.Client.Transport = transport.Insecure() when insecure: true, but p.run()
// never passes HTTPClient: p.Client to websocket.Dial, so connecting to a
// self-signed wss:// server always fails with x509 certificate verification error.
func TestSocketPluginIgnoresInsecureTLS(t *testing.T) {
	skipUpstreamBug(t, "plugin/socket ignores insecure: true because HTTPClient is omitted from websocket.DialOptions")

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		_ = c.Write(r.Context(), websocket.MessageText, []byte("42"))
		<-r.Context().Done()
	}))
	defer srv.Close()

	wssURL := "wss" + strings.TrimPrefix(srv.URL, "https")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	p, err := plugin.NewSocketPluginFromConfig(ctx, map[string]any{
		"uri":      wssURL,
		"insecure": true,
		"timeout":  "1s",
	})
	if err != nil {
		t.Fatalf("NewSocketPluginFromConfig(insecure: true) failed against self-signed wss:// server: %v", err)
	}

	g, err := p.(plugin.StringGetter).StringGetter()
	if err != nil {
		t.Fatalf("StringGetter: %v", err)
	}
	got, err := g()
	if err != nil || got != "42" {
		t.Fatalf("expected '42', got %q (err=%v)", got, err)
	}
}

// TestSocketPluginLeaksConnOnTimeout proves that when NewSocketPluginFromConfig
// returns api.ErrTimeout (no initial message within timeout), its background
// run(ctx, errC) goroutine is never stopped and keeps the WebSocket connection
// open on the server until the parent context is cancelled.
func TestSocketPluginLeaksConnOnTimeout(t *testing.T) {
	skipUpstreamBug(t, "plugin/socket leaks connection and reconnect goroutine when init fails or times out")

	var openConns atomic.Int32
	connected := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		openConns.Add(1)
		defer openConns.Add(-1)
		defer c.CloseNow()
		select {
		case connected <- struct{}{}:
		default:
		}
		// Keep connection open without sending any payload; wait for client to close.
		_, _, _ = c.Read(r.Context())
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	// Long-lived parent context (as in evcc's site/device manager).
	parentCtx, parentCancel := context.WithCancel(t.Context())
	defer parentCancel()

	_, err := plugin.NewSocketPluginFromConfig(parentCtx, map[string]any{
		"uri":     wsURL,
		"timeout": "50ms",
	})
	if err == nil {
		t.Fatalf("expected timeout error from NewSocketPluginFromConfig")
	}

	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatalf("server never saw connection")
	}

	// Give any cleanup goroutine ample time to close the connection.
	time.Sleep(150 * time.Millisecond)

	if n := openConns.Load(); n != 0 {
		t.Fatalf("after NewSocketPluginFromConfig failed (%v), %d WebSocket connection(s) and background run() goroutine remain leaked until parent ctx cancels", err, n)
	}
}
