package shifu_test

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/amikai/testkit/wiretest"
	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifubase"
	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
)

// TestPushTelemetrySwallowsHTTPErrorsLeaksConnsAndDropsMultiSinkBody runs inside
// a testing/synctest bubble over wiretest.Net (replacing http.DefaultClient.Transport)
// to reproduce three bugs in pkg/deviceshifu/deviceshifubase/pushtelemetry.go:
//  1. HTTP 500/503 responses from both HTTP and Shifu telemetry backends are
//     silently ignored (returns nil error).
//  2. pushToHTTPTelemetryCollectionService discards the *http.Response without
//     closing resp.Body (pushtelemetry.go:84), preventing HTTP/1.1 connection
//     reuse and leaking open connections on every push (verified via
//     wiretest.Net.ActiveConnections).
//  3. When a TelemetryServiceSpec has multiple sinks (HTTP + MQTT), the first
//     sink drains message.Body and the second sink silently pushes empty RawData.
func TestPushTelemetrySwallowsHTTPErrorsLeaksConnsAndDropsMultiSinkBody(t *testing.T) {
	skipUpstreamBug(t, "deviceshifubase PushTelemetryCollectionService swallows HTTP 500, drains Body before second sink, and discards resp.Body")

	synctest.Test(t, func(t *testing.T) {
		wn := wiretest.NewNet(42)
		defer wn.Close()

		const srvAddr = "10.0.0.2:8080"
		ln, err := wn.Listen("tcp", srvAddr)
		if err != nil {
			t.Fatalf("wn.Listen: %v", err)
		}
		defer ln.Close()

		var (
			mu             sync.Mutex
			returnStatus   = http.StatusInternalServerError
			receivedBodies = make(map[string][]byte)
		)

		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				mu.Lock()
				st := returnStatus
				receivedBodies[r.URL.Path] = append([]byte(nil), b...)
				mu.Unlock()
				w.WriteHeader(st)
				// Write a 64 KiB response body (realistic JSON ack / metrics payload)
				// that cannot be passively drained without reading resp.Body.
				_, _ = w.Write([]byte(strings.Repeat("x", 64*1024)))
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()

		// Swap http.DefaultClient.Transport to route through wiretest.Net.
		origTransport := http.DefaultClient.Transport
		tr := &http.Transport{
			DialContext: wn.DialContext,
		}
		http.DefaultClient.Transport = tr
		defer func() {
			tr.CloseIdleConnections()
			http.DefaultClient.Transport = origTransport
		}()

		// --- Sub-check 1: HTTP 500 from HTTP & Shifu telemetry sinks returns nil ---
		httpSpec := &v1alpha1.TelemetryServiceSpec{
			TelemetryServiceEndpoint: strPtr("http://" + srvAddr + "/ingest"),
			ServiceSettings: &v1alpha1.ServiceSettings{
				HTTPSetting: &v1alpha1.HTTPSetting{},
			},
		}
		err = deviceshifubase.PushTelemetryCollectionService(httpSpec, &v1alpha1.EdgeDeviceSpec{}, &http.Response{
			Header: make(http.Header),
			Body:   io.NopCloser(strings.NewReader("reading-1")),
		})
		if err == nil {
			t.Errorf("Bug(swallowed-500-http): PushTelemetryCollectionService returned nil on HTTP 500 Internal Server Error (pushtelemetry.go:84)")
		}

		mqttSpec := &v1alpha1.TelemetryServiceSpec{
			TelemetryServiceEndpoint: strPtr("http://" + srvAddr),
			ServiceSettings: &v1alpha1.ServiceSettings{
				MQTTSetting: &v1alpha1.MQTTSetting{
					MQTTServerAddress: strPtr("10.0.0.9:1883"),
					MQTTTopic:         strPtr("t/1"),
				},
			},
		}
		err = deviceshifubase.PushTelemetryCollectionService(mqttSpec, &v1alpha1.EdgeDeviceSpec{}, &http.Response{
			Header: make(http.Header),
			Body:   io.NopCloser(strings.NewReader("reading-2")),
		})
		if err == nil {
			t.Errorf("Bug(swallowed-500-shifu): PushTelemetryCollectionService(MQTT) returned nil on HTTP 500 Internal Server Error (pushtelemetry.go:122)")
		}

		// --- Sub-check 2: Multi-sink TelemetryServiceSpec drains message.Body on first sink ---
		mu.Lock()
		returnStatus = http.StatusOK
		mu.Unlock()

		multiSpec := &v1alpha1.TelemetryServiceSpec{
			TelemetryServiceEndpoint: strPtr("http://" + srvAddr),
			ServiceSettings: &v1alpha1.ServiceSettings{
				HTTPSetting: &v1alpha1.HTTPSetting{},
				MQTTSetting: &v1alpha1.MQTTSetting{
					MQTTServerAddress: strPtr("10.0.0.9:1883"),
					MQTTTopic:         strPtr("t/multi"),
				},
			},
		}
		_ = deviceshifubase.PushTelemetryCollectionService(multiSpec, &v1alpha1.EdgeDeviceSpec{}, &http.Response{
			Header: make(http.Header),
			Body:   io.NopCloser(strings.NewReader("temperature=42.0")),
		})

		mu.Lock()
		mqttRawReq := receivedBodies[v1alpha1.TelemetryServiceURIMQTT]
		mu.Unlock()
		var parsed v1alpha1.TelemetryRequest
		if err := json.Unmarshal(mqttRawReq, &parsed); err != nil {
			t.Fatalf("unmarshal mqtt telemetry request: %v (raw=%q)", err, string(mqttRawReq))
		}
		if string(parsed.RawData) != "temperature=42.0" {
			t.Errorf("Bug(multi-sink-empty-body): second sink received RawData=%q, want %q: "+
				"pushtelemetry.go:31 drains message.Body in HTTP sink before MQTT sink reads it",
				string(parsed.RawData), "temperature=42.0")
		}

		// --- Sub-check 3: Unclosed resp.Body prevents HTTP/1.1 connection reuse on every push ---
		tr.CloseIdleConnections()
		synctest.Wait()
		beforeAccepted := wn.StreamStats().Accepted
		const pushes = 5
		for i := 0; i < pushes; i++ {
			_ = deviceshifubase.PushTelemetryCollectionService(httpSpec, &v1alpha1.EdgeDeviceSpec{}, &http.Response{
				Header: make(http.Header),
				Body:   io.NopCloser(strings.NewReader("tick")),
			})
		}
		synctest.Wait()
		afterAccepted := wn.StreamStats().Accepted
		if newConns := afterAccepted - beforeAccepted; newConns > 1 {
			t.Errorf("Bug(no-conn-reuse/body-leak): %d sequential HTTP telemetry pushes opened %d new TCP connections "+
				"(accepted before=%d, after=%d) instead of reusing 1 keep-alive connection: "+
				"pushtelemetry.go:84 discards *http.Response without reading/closing resp.Body",
				pushes, newConns, beforeAccepted, afterAccepted)
		}
	})
}

// TestPushTelemetryTimeoutOnBlackholeBehavesProperly verifies (as a positive
// control inside testing/synctest + wiretest.Net) that a blackholed telemetry
// endpoint DOES time out at DeviceTelemetryTimeoutInMS (3000ms virtual time,
// ~0ms wall-clock).
func TestPushTelemetryTimeoutOnBlackholeBehavesProperly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wn := wiretest.NewNet(99)
		defer wn.Close()

		const srvAddr = "10.0.0.2:8080"
		ln, err := wn.Listen("tcp", srvAddr)
		if err != nil {
			t.Fatalf("wn.Listen: %v", err)
		}
		defer ln.Close()

		// Isolate srvAddr (blackhole partition).
		wn.Isolate(ln.Addr())

		origTransport := http.DefaultClient.Transport
		tr := &http.Transport{DialContext: wn.DialContext}
		http.DefaultClient.Transport = tr
		defer func() {
			tr.CloseIdleConnections()
			http.DefaultClient.Transport = origTransport
		}()

		httpSpec := &v1alpha1.TelemetryServiceSpec{
			TelemetryServiceEndpoint: strPtr("http://" + srvAddr + "/ingest"),
			ServiceSettings: &v1alpha1.ServiceSettings{
				HTTPSetting: &v1alpha1.HTTPSetting{},
			},
		}
		err = deviceshifubase.PushTelemetryCollectionService(httpSpec, &v1alpha1.EdgeDeviceSpec{}, &http.Response{
			Header: make(http.Header),
			Body:   io.NopCloser(strings.NewReader("reading")),
		})
		if err == nil {
			t.Fatalf("expected timeout error on blackholed telemetry endpoint, got nil")
		}
	})
}
