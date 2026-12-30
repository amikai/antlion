package evcc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/evcc-io/evcc/charger/ocpp"
)

var ocppOnce sync.Once

func startOCPPTestServer(t *testing.T) int {
	t.Helper()
	ocppOnce.Do(func() {
		ocpp.NewServer(ocpp.Config{Port: 0}, "")
		if _, err := ocpp.Instance(); err != nil {
			panic(err)
		}
	})
	return ocpp.Port()
}

// TestOCPPForwarderFlushWriteFailureDropsRelayedCall proves that when a charger
// sends a billing-critical relayed Call (e.g. Authorize / StartTransaction) while
// the upstream sidecar is dialing (buffered in pendingMsgs, evcc handler bypassed),
// and the upstream drops the connection during the buffer flush (conn.Write fails),
// dialUpstreamSidecar returns without calling drainPendingWithErrors. The charger
// never receives a CallResult or CallError and hangs indefinitely.
func TestOCPPForwarderFlushWriteFailureDropsRelayedCall(t *testing.T) {
	skipUpstreamBug(t, "charger/ocpp forwarder drops buffered relayed Call without CallError on upstream flush write failure")

	port := startOCPPTestServer(t)

	// Connect charger FIRST (no rules yet), then apply the rule so ApplyForwarderRules
	// goes straight to runUpstreamSidecar (not validateUpstream), and hold the
	// WebSocket handshake until the charger has buffered its Authorize Call in pendingMsgs.
	dialEntered := make(chan struct{})
	dialProceed := make(chan struct{})
	var dials atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := dials.Add(1)
		if n == 1 {
			close(dialEntered)
			<-dialProceed
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"ocpp1.6"}})
		if err != nil {
			return
		}
		// Close TCP immediately without reading: subsequent flushed writes hit EPIPE/ECONNRESET.
		c.CloseNow()
	}))
	defer upstream.Close()

	const chargerID = "repro-flush-drop"

	chargerURL := fmt.Sprintf("ws://127.0.0.1:%d/%s", port, chargerID)
	chargerConn, _, err := websocket.Dial(t.Context(), chargerURL, &websocket.DialOptions{
		Subprotocols: []string{"ocpp1.6"},
	})
	if err != nil {
		t.Fatalf("charger dial evcc: %v", err)
	}
	defer chargerConn.CloseNow()

	// Wait until evcc's onChargerConnect has recorded connectedChargers[chargerID].
	time.Sleep(50 * time.Millisecond)

	// Apply rule while charger is connected -> opens pendingMsgs[chargerID] and dials sidecar.
	ocpp.ApplyForwarderRules([]ocpp.ForwarderRule{
		{
			StationID:   chargerID,
			UpstreamURL: "ws" + strings.TrimPrefix(upstream.URL, "http"),
			Mode:        ocpp.ForwarderModeAuthorize,
		},
	})
	defer ocpp.ApplyForwarderRules(nil)

	select {
	case <-dialEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("sidecar never dialed upstream")
	}

	// Send large frames + relayed Authorize while sidecar is still in dialUpstream().
	// onChargerMessage buffers them in pendingMsgs[chargerID] and returns true (bypassing evcc!).
	bigPad := strings.Repeat("x", 128*1024)
	for i := range 32 {
		frame := fmt.Sprintf(`[2,"dt-%d","DataTransfer",{"vendorId":"v","data":"%s"}]`, i, bigPad)
		if err := chargerConn.Write(t.Context(), websocket.MessageText, []byte(frame)); err != nil {
			t.Fatalf("charger write pad %d: %v", i, err)
		}
	}
	authFrame := `[2,"auth-lost-1","Authorize",{"idTag":"TAG123"}]`
	if err := chargerConn.Write(t.Context(), websocket.MessageText, []byte(authFrame)); err != nil {
		t.Fatalf("charger write Authorize: %v", err)
	}

	// Allow evcc to buffer all frames in pendingMsgs, then let upstream Accept + CloseNow.
	time.Sleep(100 * time.Millisecond)
	close(dialProceed)

	// Wait for any response (CallResult or CallError) to "auth-lost-1".
	// Expected: evcc MUST send a CallError for "auth-lost-1" (and the buffered DataTransfer calls)
	// because upstream failed during flush after evcc bypassed its own handler.
	// Actual bug: dialUpstreamSidecar (forwarder.go:488-501) returns on writeErr without calling
	// drainPendingWithErrors, permanently stranding the charger waiting for a reply.
	readCtx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	for {
		_, msg, err := chargerConn.Read(readCtx)
		if err != nil {
			t.Fatalf("charger never received CallResult or CallError for relayed Authorize (id=auth-lost-1): %v", err)
		}
		var parts []json.RawMessage
		if json.Unmarshal(msg, &parts) == nil && len(parts) >= 2 {
			var id string
			if json.Unmarshal(parts[1], &id) == nil && id == "auth-lost-1" {
				t.Logf("received response for auth-lost-1: %s", msg)
				return
			}
		}
	}
}

// TestOCPPForwarderStalledUpstreamFreezesChargerReadLoop proves that onChargerMessage
// writes to the upstream sidecar with context.Background() (no timeout) synchronously
// inside the charger's WebSocket read handler. When the upstream stops reading (blackhole/stall),
// evcc's charger read loop freezes indefinitely and stops answering even non-relayed Heartbeats.
func TestOCPPForwarderStalledUpstreamFreezesChargerReadLoop(t *testing.T) {
	skipUpstreamBug(t, "charger/ocpp forwarder blocks charger read loop indefinitely when upstream stops reading")

	port := startOCPPTestServer(t)

	upstreamReady := make(chan struct{})
	upstreamRelease := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"ocpp1.6"}})
		if err != nil {
			return
		}
		defer c.CloseNow()
		select {
		case <-upstreamReady:
		default:
			close(upstreamReady)
		}
		// Never read from c: simulates a stalled/blackholed upstream TCP peer.
		<-upstreamRelease
	}))
	defer func() {
		close(upstreamRelease)
		upstream.Close()
	}()

	const chargerID = "repro-stalled-upstream"
	ocpp.ApplyForwarderRules([]ocpp.ForwarderRule{
		{
			StationID:   chargerID,
			UpstreamURL: "ws" + strings.TrimPrefix(upstream.URL, "http"),
			Mode:        ocpp.ForwarderModeAuthorize,
		},
	})
	defer ocpp.ApplyForwarderRules(nil)

	chargerURL := fmt.Sprintf("ws://127.0.0.1:%d/%s", port, chargerID)
	chargerConn, _, err := websocket.Dial(t.Context(), chargerURL, &websocket.DialOptions{
		Subprotocols: []string{"ocpp1.6"},
	})
	if err != nil {
		t.Fatalf("charger dial evcc: %v", err)
	}
	defer chargerConn.CloseNow()

	select {
	case <-upstreamReady:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream sidecar never connected")
	}
	time.Sleep(50 * time.Millisecond)

	// Send spec-valid non-relayed MeterValues frames until evcc's synchronous
	// sc.conn.Write(context.Background(), ...) blocks on the full kernel TCP send buffer
	// to the stalled upstream. Heartbeat is answered directly by evcc (not relayed), so
	// a healthy charger read loop must always answer Heartbeat promptly!
	samples := strings.Repeat(`{"value":"100","measurand":"Power.Active.Import","unit":"W"},`, 2000)
	samples += `{"value":"100","measurand":"Power.Active.Import","unit":"W"}`
	go func() {
		for i := range 64 {
			frame := fmt.Sprintf(`[2,"mv-%d","MeterValues",{"connectorId":1,"meterValue":[{"timestamp":"2026-12-30T00:00:00Z","sampledValue":[%s]}]}]`, i, samples)
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			err := chargerConn.Write(ctx, websocket.MessageText, []byte(frame))
			cancel()
			if err != nil {
				return
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		_ = chargerConn.Write(ctx, websocket.MessageText, []byte(`[2,"hb-probe","Heartbeat",{}]`))
		cancel()
	}()

	hbAnswered := make(chan struct{})
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		for {
			_, msg, err := chargerConn.Read(ctx)
			if err != nil {
				return
			}
			if strings.Contains(string(msg), `"hb-probe"`) {
				close(hbAnswered)
				return
			}
		}
	}()

	select {
	case <-hbAnswered:
		t.Log("Heartbeat answered despite stalled upstream")
	case <-time.After(2 * time.Second):
		t.Fatalf("evcc charger WebSocket read loop froze indefinitely due to stalled upstream in onChargerMessage sc.conn.Write(context.Background())")
	}
}
