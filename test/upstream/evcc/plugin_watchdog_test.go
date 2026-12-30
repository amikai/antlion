package evcc_test

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evcc-io/evcc/plugin"
)

// TestWatchdogIgnoresContextCancellation proves that plugin/watchdog.go creates
// its background watchdog goroutine with context.Background() instead of o.ctx,
// so cancelling the plugin's context never stops periodic writes to the target.
func TestWatchdogIgnoresContextCancellation(t *testing.T) {
	skipUpstreamBug(t, "plugin/watchdog uses context.Background() instead of plugin ctx and keeps writing after cancellation")

	var writes atomic.Int32
	srv := http.NewServeMux()
	srv.HandleFunc("/set", func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	ts := newLocalHTTPServer(t, srv)
	defer ts.Close()

	ctx, cancel := context.WithCancel(t.Context())
	p, err := plugin.NewWatchDogFromConfig(ctx, map[string]any{
		"timeout": "100ms",
		"reset":   []string{"0"},
		"set": map[string]any{
			"source": "http",
			"uri":    ts.URL + "/set?v={{.v}}",
		},
	})
	if err != nil {
		t.Fatalf("NewWatchDogFromConfig: %v", err)
	}

	set, err := p.(plugin.IntSetter).IntSetter("v")
	if err != nil {
		t.Fatalf("IntSetter: %v", err)
	}

	// Trigger non-reset value -> starts watchdog ticking every 50ms.
	if err := set(1); err != nil {
		t.Fatalf("set(1): %v", err)
	}

	// Cancel the plugin's context (simulating device teardown/reload).
	cancel()
	time.Sleep(30 * time.Millisecond)
	afterCancel := writes.Load()

	// Wait 250ms: if watchdog respected ctx, 0 additional writes should occur.
	time.Sleep(250 * time.Millisecond)
	later := writes.Load()

	// Clean up by writing reset value so the leaked goroutine doesn't linger.
	_ = set(0)

	if later > afterCancel {
		t.Fatalf("watchdog kept writing after its context was cancelled: writes grew from %d to %d", afterCancel, later)
	}
}
