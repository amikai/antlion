package shifu_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifubase"
	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifusocket"
	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestDeviceShifuSocketStickyDeadlineAndNullPadding reproduces two bugs in
// pkg/deviceshifu/deviceshifusocket/deviceshifusocket.go:95-128:
//  1. A request with timeout > 0 calls (*connection).SetDeadline(...) on the
//     shared persistent TCP socket and NEVER clears it with SetDeadline(time.Time{}).
//     Once that deadline expires, every later request with timeout=0 permanently
//     fails with i/o timeout even though the device TCP connection is healthy.
//  2. encodeMessage(message, ...) encodes the entire BufferLength slice instead
//     of message[:n], appending trailing NUL bytes to every shorter reply.
func TestDeviceShifuSocketStickyDeadlineAndNullPadding(t *testing.T) {
	skipUpstreamBug(t, "deviceshifusocket leaves sticky SetDeadline on persistent conn and encodes full buffer instead of message[:n]")

	// 1. Healthy TCP device that replies "OK" (2 bytes) to every command.
	devLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock device: %v", err)
	}
	defer devLn.Close()

	go func() {
		conn, err := devLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 64)
		for {
			n, err := conn.Read(buf)
			if err != nil || n == 0 {
				return
			}
			if _, err := conn.Write([]byte("OK")); err != nil {
				return
			}
		}
	}()

	proto := v1alpha1.ProtocolSocket
	enc := v1alpha1.UTF8
	ed := &v1alpha1.EdgeDevice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sock-dev",
			Namespace: "default",
		},
		Spec: v1alpha1.EdgeDeviceSpec{
			Protocol: &proto,
			Address:  strPtr(devLn.Addr().String()),
			ProtocolSettings: &v1alpha1.ProtocolSettings{
				SocketSetting: &v1alpha1.SocketSetting{
					NetworkType:  strPtr("tcp"),
					Encoding:     &enc,
					BufferLength: i64Ptr(16),
				},
			},
		},
	}

	kcPath, closeK8s := startFakeK8sEdgeDeviceServer(t, ed)
	defer closeK8s()

	cfgDir := writeConfigMapDir(t, map[string]string{
		"driverProperties": "driverSku: mock\ndriverImage: mock\n",
		"instructions":     "instructions:\n  cmd:\n",
		"telemetries":      "telemetrySettings:\n  telemetryUpdateIntervalInMilliseconds: 60000\n",
	})

	ds, err := deviceshifusocket.New(&deviceshifubase.DeviceShifuMetaData{
		Name:           "sock-dev",
		Namespace:      "default",
		ConfigFilePath: cfgDir,
		KubeConfigPath: kcPath,
	})
	if err != nil {
		t.Fatalf("deviceshifusocket.New: %v", err)
	}

	stopCh := make(chan struct{})
	defer close(stopCh)
	if err := ds.Start(stopCh); err != nil {
		t.Fatalf("ds.Start: %v", err)
	}
	defer func() { _ = ds.Stop() }()

	// Wait for HTTP server on :8080 to be ready.
	var ready bool
	for i := 0; i < 30; i++ {
		resp, err := http.Get("http://127.0.0.1:8080/health")
		if err == nil {
			_ = resp.Body.Close()
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("deviceshifusocket HTTP server on :8080 did not become ready")
	}

	postCmd := func(reqBody deviceshifusocket.RequestBody) (int, []byte) {
		raw, _ := json.Marshal(reqBody)
		resp, err := http.Post("http://127.0.0.1:8080/cmd", "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("POST /cmd: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}

	// Request 1: timeout = 1s on a healthy device replying "OK".
	code1, body1 := postCmd(deviceshifusocket.RequestBody{Command: "ping", Timeout: 1})
	if code1 != http.StatusOK {
		t.Fatalf("request 1 failed unexpectedly: status=%d body=%q", code1, string(body1))
	}
	var ret1 deviceshifusocket.ReturnBody
	if err := json.Unmarshal(body1, &ret1); err != nil {
		t.Fatalf("unmarshal response 1: %v (raw=%q)", err, string(body1))
	}

	// Check Bug 2: trailing NUL padding from encoding full BufferLength instead of message[:n].
	if ret1.Message != "OK" {
		t.Errorf("Bug(null-padding): expected message %q (len 2), got %q (len %d): "+
			"deviceshifusocket.go:128 encodes full message buffer instead of message[:n]",
			"OK", ret1.Message, len(ret1.Message))
	}

	// Wait 1.1s so Request 1's 1-second deadline expires.
	time.Sleep(1100 * time.Millisecond)

	// Request 2: timeout = 0 (no timeout) on the SAME healthy TCP connection.
	code2, body2 := postCmd(deviceshifusocket.RequestBody{Command: "ping", Timeout: 0})
	if code2 != http.StatusOK {
		t.Errorf("Bug(sticky-deadline): request 2 with timeout=0 failed on healthy device: status=%d body=%q: "+
			"deviceshifusocket.go:97 calls SetDeadline without clearing it afterwards",
			code2, string(body2))
	}
}
