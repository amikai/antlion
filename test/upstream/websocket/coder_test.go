package websocket_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

// For a deadline in the past, NetConn.SetReadDeadline sets readExpired to 0
// and starts a 1ns timer instead of marking the deadline expired immediately.
// A Read called right after can acquire readMu before the timer fires, so the
// timer treats it as an active read and closes the WebSocket connection instead
// of returning a timeout error.
func TestCoderWSBug_ReadAfterPastDeadlineClosesConn(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in coder/websocket v1.8.17, https://github.com/coder/websocket/issues/633: NetConn Read right after SetReadDeadline with a past time closes the connection instead of timing out")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		time.Sleep(50 * time.Millisecond)
		_ = c.Write(r.Context(), websocket.MessageBinary, []byte("hello"))
		time.Sleep(100 * time.Millisecond)
	}))
	defer srv.Close()

	for range 20 {
		ctx := t.Context()
		c, _, err := websocket.Dial(ctx, srv.URL, nil)
		require.NoError(t, err)
		nc := websocket.NetConn(ctx, c, websocket.MessageBinary)
		buf := make([]byte, 16)

		require.NoError(t, nc.SetReadDeadline(time.Now().Add(-time.Second)))
		_, firstErr := nc.Read(buf)
		require.NoError(t, nc.SetReadDeadline(time.Time{}))
		n, secondErr := nc.Read(buf)
		c.CloseNow()

		require.NoError(t, secondErr, "connection was closed by past deadline instead of remaining usable (firstErr=%v)", firstErr)
		require.Equal(t, []byte("hello"), buf[:n])
		require.True(t, errors.Is(firstErr, context.DeadlineExceeded), "expected timeout on first Read, got %v", firstErr)
	}
}
