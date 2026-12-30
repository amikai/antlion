package shifu_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
	telemetrymqtt "github.com/edgenesis/shifu/pkg/telemetryservice/mqtt"
)

// TestTelemetryMQTTPublishDropsQoS1WithoutWaiting reproduces the bug in
// pkg/telemetryservice/mqtt/telemetryservicemqtt.go:43-51 where
// BindMQTTServicehandler publishes with QoS 1 without calling token.Wait(),
// immediately checks token.Error() (still nil), returns HTTP 200 OK, and runs
// defer (*client).Disconnect(0) with 0ms quiesce.
//
// Here a fake MQTT 3.1.1 broker completes CONNECT->CONNACK, receives any
// PUBLISH packet, and intentionally withholds PUBACK (gray-failure / stalled
// broker). A QoS 1 publish without PUBACK MUST NOT return HTTP 200 OK.
func TestTelemetryMQTTPublishDropsQoS1WithoutWaiting(t *testing.T) {
	skipUpstreamBug(t, "telemetryservicemqtt skips token.Wait() on QoS 1 Publish and disconnects with quiesce=0")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var publishPacketsReceived atomic.Int32
	var disconnectBeforePubAck atomic.Bool
	brokerDone := make(chan struct{})

	go func() {
		defer close(brokerDone)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

		// Read MQTT CONNECT packet (fixed header + remaining length + payload).
		hdr := make([]byte, 2)
		if _, err := io.ReadFull(conn, hdr); err != nil {
			return
		}
		remLen := int(hdr[1])
		payload := make([]byte, remLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return
		}

		// Reply CONNACK (packet type 0x20, remaining length 2, flags 0, return code 0 = accepted).
		if _, err := conn.Write([]byte{0x20, 0x02, 0x00, 0x00}); err != nil {
			return
		}

		// Simulate a stalled/slow broker: wait 150ms before draining the next packet,
		// and NEVER send PUBACK for any QoS 1 PUBLISH.
		time.Sleep(150 * time.Millisecond)

		buf := make([]byte, 256)
		for {
			n, rerr := conn.Read(buf)
			if n > 0 {
				// MQTT PUBLISH packet has high nibble 0x3 (0x30..0x3f).
				if buf[0]&0xf0 == 0x30 {
					publishPacketsReceived.Add(1)
				}
			}
			if rerr != nil {
				disconnectBeforePubAck.Store(true)
				return
			}
		}
	}()

	reqPayload := v1alpha1.TelemetryRequest{
		RawData: []byte("critical-temperature-reading=99.5"),
		MQTTSetting: &v1alpha1.MQTTSetting{
			MQTTServerAddress: strPtr(ln.Addr().String()),
			MQTTTopic:         strPtr("factory/sensor/temp"),
		},
	}
	body, err := json.Marshal(reqPayload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/mqtt", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	start := time.Now()
	telemetrymqtt.BindMQTTServicehandler(rec, req)
	elapsed := time.Since(start)

	<-brokerDone

	if rec.Code == http.StatusOK {
		t.Fatalf("BindMQTTServicehandler returned HTTP 200 OK in %v even though broker NEVER sent QoS 1 PUBACK "+
			"(publishPacketsReceived=%d, clientDisconnectedBeforePubAck=%v); "+
			"telemetryservicemqtt.go:45-51 skips token.Wait() and calls defer Disconnect(0)",
			elapsed, publishPacketsReceived.Load(), disconnectBeforePubAck.Load())
	}
}
