package shifu_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifutcp"
)

// TestDeviceShifuTCPProxyDeadlocksOnHalfClose reproduces
// pkg/deviceshifu/deviceshifutcp/deviceshifutcp.go:57-83.
//
// When the backend device writes its response and closes its TCP connection
// (FIN), handleTCPConnection's forward_to_client io.Copy exits, but
// handleTCPConnection neither closes conn nor propagates CloseWrite, and instead
// blocks forever on the second <-done waiting for client_to_forward. The client
// never receives EOF and hangs until timeout.
func TestDeviceShifuTCPProxyDeadlocksOnHalfClose(t *testing.T) {
	skipUpstreamBug(t, "deviceshifutcp waits for both io.Copy directions without half-close or closing peer")

	// 1. Backend device writes "sensor-banner\n" and closes its connection.
	backendLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen backend: %v", err)
	}
	defer backendLn.Close()

	go func() {
		for {
			c, err := backendLn.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("sensor-banner\n"))
			_ = c.Close()
		}
	}()

	// 2. Inject wiretest.PipeListener as the public ConnectionMetaData.NetListener.
	pipeLn := wiretest.NewPipeListener()
	defer pipeLn.Close()

	cm := &deviceshifutcp.ConnectionMetaData{
		ForwardAddress: backendLn.Addr().String(),
		NetListener:    pipeLn,
	}
	stopCh := make(chan struct{})
	defer close(stopCh)
	go func() {
		_ = cm.Start(stopCh)
	}()

	// 3. Client connects to the proxy and reads until EOF (with a 500ms safety deadline).
	clientConn, err := pipeLn.DialContext(context.Background(), "tcp", "")
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer clientConn.Close()
	_ = clientConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))

	data, readErr := io.ReadAll(clientConn)
	if readErr != nil {
		var netErr net.Error
		if errors.As(readErr, &netErr) && netErr.Timeout() {
			t.Fatalf("client hung waiting for EOF after backend closed (received %q, then timed out with %v): "+
				"deviceshifutcp.go:68-82 waits for both io.Copy directions without closing conn or propagating half-close",
				string(data), readErr)
		}
		t.Fatalf("unexpected read error: %v (received %q)", readErr, string(data))
	}
	if string(data) != "sensor-banner\n" {
		t.Fatalf("unexpected data %q", string(data))
	}
}

// TestDeviceShifuTCPProxyLeaksClientConnOnDialFailure reproduces
// pkg/deviceshifu/deviceshifutcp/deviceshifutcp.go:59-63 where a failed
// net.Dial to ForwardAddress returns immediately without calling conn.Close(),
// leaving the client socket open forever.
func TestDeviceShifuTCPProxyLeaksClientConnOnDialFailure(t *testing.T) {
	skipUpstreamBug(t, "deviceshifutcp returns on net.Dial error without closing accepted client conn")

	// Grab and immediately close a port so dials get ECONNREFUSED.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dead port: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	pipeLn := wiretest.NewPipeListener()
	defer pipeLn.Close()

	cm := &deviceshifutcp.ConnectionMetaData{
		ForwardAddress: deadAddr,
		NetListener:    pipeLn,
	}
	stopCh := make(chan struct{})
	defer close(stopCh)
	go func() {
		_ = cm.Start(stopCh)
	}()

	clientConn, err := pipeLn.DialContext(context.Background(), "tcp", "")
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer clientConn.Close()
	_ = clientConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))

	buf := make([]byte, 16)
	_, readErr := clientConn.Read(buf)
	var netErr net.Error
	if errors.As(readErr, &netErr) && netErr.Timeout() {
		t.Fatalf("client connection stayed open and timed out (%v) even though backend dial to %s failed: "+
			"deviceshifutcp.go:60-63 returns on net.Dial error without closing conn",
			readErr, deadAddr)
	}
	if !errors.Is(readErr, io.EOF) {
		t.Fatalf("expected EOF/close when backend dial fails, got: %v", readErr)
	}
}
