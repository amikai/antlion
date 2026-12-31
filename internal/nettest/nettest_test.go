package nettest_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/internal/nettest"
)

type stubAddr string

func (a stubAddr) Network() string { return "custom" }
func (a stubAddr) String() string  { return string(a) }

func TestListenLoopbackUDPHandles16KiBDatagram(t *testing.T) {
	t.Parallel()

	srv := nettest.ListenLoopbackUDP("nettest")
	defer srv.Close()
	cli := nettest.ListenLoopbackUDP("nettest")
	defer cli.Close()

	payload := make([]byte, 16384)
	for i := range payload {
		payload[i] = byte(i*31 + 7)
	}

	if err := cli.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := srv.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}

	n, err := cli.WriteTo(payload, srv.LocalAddr())
	if err != nil {
		t.Fatalf("WriteTo 16384B datagram: %v", err)
	}
	if n != len(payload) {
		t.Fatalf("WriteTo wrote %d bytes; want %d", n, len(payload))
	}

	buf := make([]byte, 32768)
	rn, from, err := srv.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom 16384B datagram: %v", err)
	}
	if from == nil {
		t.Fatal("ReadFrom returned nil source address")
	}
	if !bytes.Equal(buf[:rn], payload) {
		t.Fatalf("ReadFrom payload mismatch (got %d bytes, want %d)", rn, len(payload))
	}
}

func TestListenLoopbackDualSharesAddrAndHandles16KiBDatagram(t *testing.T) {
	t.Parallel()

	pc, ln := nettest.ListenLoopbackDual("nettest")
	defer pc.Close()
	defer ln.Close()

	if pc.LocalAddr().String() != ln.Addr().String() {
		t.Fatalf("dual addresses differ: udp=%q tcp=%q", pc.LocalAddr(), ln.Addr())
	}

	payload := make([]byte, 16384)
	for i := range payload {
		payload[i] = byte(255 - (i % 251))
	}

	cli := nettest.ListenLoopbackUDP("nettest")
	defer cli.Close()
	if err := cli.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := pc.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}

	if _, err := cli.WriteTo(payload, pc.LocalAddr()); err != nil {
		t.Fatalf("dual UDP WriteTo 16384B: %v", err)
	}
	buf := make([]byte, 32768)
	rn, _, err := pc.ReadFrom(buf)
	if err != nil {
		t.Fatalf("dual UDP ReadFrom 16384B: %v", err)
	}
	if !bytes.Equal(buf[:rn], payload) {
		t.Fatalf("dual UDP payload mismatch (got %d bytes)", rn)
	}

	accepted := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			accepted <- err
			return
		}
		defer c.Close()
		_, err = c.Write([]byte("ok"))
		accepted <- err
	}()

	tcpConn, err := net.DialTimeout("tcp", nettest.DialableAddr(ln.Addr()), 5*time.Second)
	if err != nil {
		t.Fatalf("Dial dual TCP listener: %v", err)
	}
	defer tcpConn.Close()
	got, err := io.ReadAll(tcpConn)
	if err != nil {
		t.Fatalf("ReadAll dual TCP: %v", err)
	}
	if string(got) != "ok" {
		t.Fatalf("dual TCP body = %q; want %q", got, "ok")
	}
	if err := <-accepted; err != nil {
		t.Fatalf("dual TCP accept/write: %v", err)
	}
}

func TestAllowMaxDatagramNonUDPAndNilSafe(t *testing.T) {
	t.Parallel()

	if nettest.AllowMaxDatagram(nil) != nil {
		t.Fatal("AllowMaxDatagram(nil) != nil")
	}
	var typedNil *net.UDPConn
	if got := nettest.AllowMaxDatagram(typedNil); got != typedNil {
		t.Fatalf("AllowMaxDatagram(typedNil) = %v; want typedNil", got)
	}
}

func TestAddrToAddrPortAndDialableAddr(t *testing.T) {
	t.Parallel()

	var typedNilUDP *net.UDPAddr
	var typedNilTCP *net.TCPAddr
	for _, bad := range []net.Addr{
		nil,
		typedNilUDP,
		typedNilTCP,
		&net.UDPAddr{},
		&net.TCPAddr{},
		stubAddr(""),
		stubAddr("not-an-addr"),
	} {
		if ap, ok := nettest.AddrToAddrPort(bad); ok || ap.IsValid() {
			t.Fatalf("AddrToAddrPort(%#v) = (%v, %v); want invalid", bad, ap, ok)
		}
	}

	if got := nettest.DialableAddr(nil); got != "" {
		t.Fatalf("DialableAddr(nil) = %q; want empty", got)
	}
	if got := nettest.DialableAddr(typedNilUDP); got != "" {
		t.Fatalf("DialableAddr(typedNilUDP) = %q; want empty", got)
	}
	if got := nettest.DialableAddr(typedNilTCP); got != "" {
		t.Fatalf("DialableAddr(typedNilTCP) = %q; want empty", got)
	}

	v4InV6 := &net.TCPAddr{IP: net.ParseIP("::ffff:127.0.0.2"), Port: 8080}
	ap, ok := nettest.AddrToAddrPort(v4InV6)
	if !ok || !ap.Addr().Is4() || ap.String() != "127.0.0.2:8080" {
		t.Fatalf("AddrToAddrPort(v4-in-v6) = (%v, %v); want 127.0.0.2:8080", ap, ok)
	}

	apStub, ok := nettest.AddrToAddrPort(stubAddr("[::ffff:192.0.2.10]:514"))
	if !ok || !apStub.Addr().Is4() || apStub.String() != "192.0.2.10:514" {
		t.Fatalf("AddrToAddrPort(stub v4-in-v6) = (%v, %v); want 192.0.2.10:514", apStub, ok)
	}

	if got := nettest.DialableAddr(&net.UDPAddr{IP: net.IPv4zero, Port: 5140}); got != "127.0.0.1:5140" {
		t.Fatalf("DialableAddr(0.0.0.0:5140) = %q; want 127.0.0.1:5140", got)
	}
	if got := nettest.DialableAddr(&net.TCPAddr{IP: net.IPv6unspecified, Port: 5141}); got != "[::1]:5141" {
		t.Fatalf("DialableAddr([::]:5141) = %q; want [::1]:5141", got)
	}
	if got := nettest.DialableAddr(stubAddr("[::ffff:0.0.0.0]:5142")); got != "127.0.0.1:5142" {
		t.Fatalf("DialableAddr([::ffff:0.0.0.0]:5142) = %q; want 127.0.0.1:5142", got)
	}
	if got := nettest.DialableAddr(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 2), Port: 5143}); got != "127.0.0.2:5143" {
		t.Fatalf("DialableAddr(127.0.0.2:5143) = %q; want 127.0.0.2:5143", got)
	}
	if got := nettest.DialableAddr(stubAddr("/tmp/antlion.sock")); got != "/tmp/antlion.sock" {
		t.Fatalf("DialableAddr(unix) = %q; want /tmp/antlion.sock", got)
	}
}

func TestSleepContextUnderSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !nettest.SleepContext(t.Context(), 0) {
			t.Fatal("SleepContext(active, 0) = false; want true")
		}
		if !nettest.SleepContext(t.Context(), -5*time.Millisecond) {
			t.Fatal("SleepContext(active, -5ms) = false; want true")
		}

		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if nettest.SleepContext(canceled, 0) {
			t.Fatal("SleepContext(canceled, 0) = true; want false")
		}
		if nettest.SleepContext(canceled, 10*time.Millisecond) {
			t.Fatal("SleepContext(canceled, 10ms) = true; want false")
		}

		start := time.Now()
		if !nettest.SleepContext(t.Context(), 75*time.Millisecond) {
			t.Fatal("SleepContext(active, 75ms) = false; want true")
		}
		if got := time.Since(start); got != 75*time.Millisecond {
			t.Fatalf("SleepContext elapsed = %v; want 75ms", got)
		}

		midStart := time.Now()
		midCtx, midCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer midCancel()
		if nettest.SleepContext(midCtx, 100*time.Millisecond) {
			t.Fatal("SleepContext(timeout 20ms, 100ms) = true; want false")
		}
		if got := time.Since(midStart); got != 20*time.Millisecond {
			t.Fatalf("SleepContext canceled elapsed = %v; want 20ms", got)
		}
	})
}

func TestResponseDelayClampsAndSaturates(t *testing.T) {
	t.Parallel()

	maxDur := time.Duration(math.MaxInt64)
	minDur := time.Duration(math.MinInt64)
	cases := []struct {
		base, extra, want time.Duration
	}{
		{0, 0, 0},
		{-10 * time.Millisecond, -20 * time.Millisecond, 0},
		{minDur, 15 * time.Millisecond, 15 * time.Millisecond},
		{25 * time.Millisecond, -5 * time.Millisecond, 25 * time.Millisecond},
		{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond},
		{maxDur - 5, 5, maxDur},
		{maxDur - 5, 6, maxDur},
		{maxDur, maxDur, maxDur},
	}
	for _, tc := range cases {
		if got := nettest.ResponseDelay(tc.base, tc.extra); got != tc.want {
			t.Fatalf("ResponseDelay(%v, %v) = %v; want %v", tc.base, tc.extra, got, tc.want)
		}
	}
}

type pipeListener struct {
	addr        net.Addr
	ch          chan net.Conn
	closed      chan struct{}
	once        sync.Once
	unsupported bool
}

func newPipeListener(addr string, unsupported bool) *pipeListener {
	return &pipeListener{
		addr:        stubAddr(addr),
		ch:          make(chan net.Conn),
		closed:      make(chan struct{}),
		unsupported: unsupported,
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return l.addr }

func (l *pipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	if l.unsupported {
		return nil, fmt.Errorf("fallback to os dialer: %w", errors.ErrUnsupported)
	}
	c1, c2 := net.Pipe()
	select {
	case l.ch <- c2:
		return c1, nil
	case <-l.closed:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = c1.Close()
		_ = c2.Close()
		return nil, ctx.Err()
	}
}

func TestNewHTTPTransportIgnoresAmbientProxy(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	ln := nettest.ListenLoopbackTCP("nettest")
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("direct"))
		}),
	}
	defer srv.Close()
	go func() { _ = srv.Serve(ln) }()

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS13}
	tr := nettest.NewHTTPTransport(ln, tlsCfg, true)
	defer tr.CloseIdleConnections()

	if tr.Proxy != nil {
		t.Fatal("tr.Proxy != nil; want unconditional nil")
	}
	if tr.TLSClientConfig != tlsCfg {
		t.Fatal("tr.TLSClientConfig was not set")
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("tr.ForceAttemptHTTP2 = false; want true")
	}

	client := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + nettest.DialableAddr(ln.Addr()) + "/ping")
	if err != nil {
		t.Fatalf("GET with unreachable HTTP_PROXY failed: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "direct" {
		t.Fatalf("response body = %q; want %q", body, "direct")
	}
}

func TestNewHTTPTransportContextDialerAndUnsupportedFallback(t *testing.T) {
	t.Parallel()

	t.Run("virtual_dialer", func(t *testing.T) {
		pln := newPipeListener("virtual.test:80", false)
		defer pln.Close()
		vSrv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("in-memory"))
			}),
		}
		defer vSrv.Close()
		go func() { _ = vSrv.Serve(pln) }()

		vTr := nettest.NewHTTPTransport(pln, nil, false)
		defer vTr.CloseIdleConnections()
		vClient := &http.Client{Transport: vTr, Timeout: 5 * time.Second}
		resp, err := vClient.Get("http://virtual.test/hello")
		if err != nil {
			t.Fatalf("virtual DialContext GET failed: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(body) != "in-memory" {
			t.Fatalf("virtual body = %q; want %q", body, "in-memory")
		}
	})

	t.Run("unsupported_fallback", func(t *testing.T) {
		realLn := nettest.ListenLoopbackTCP("nettest")
		defer realLn.Close()
		rSrv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("os-fallback"))
			}),
		}
		defer rSrv.Close()
		go func() { _ = rSrv.Serve(realLn) }()

		unsupportedLn := newPipeListener(realLn.Addr().String(), true)
		defer unsupportedLn.Close()
		fTr := nettest.NewHTTPTransport(unsupportedLn, nil, false)
		defer fTr.CloseIdleConnections()
		fClient := &http.Client{Transport: fTr, Timeout: 5 * time.Second}
		fResp, err := fClient.Get("http://" + nettest.DialableAddr(realLn.Addr()) + "/fallback")
		if err != nil {
			t.Fatalf("ErrUnsupported fallback GET failed: %v", err)
		}
		fBody, _ := io.ReadAll(fResp.Body)
		_ = fResp.Body.Close()
		if string(fBody) != "os-fallback" {
			t.Fatalf("fallback body = %q; want %q", fBody, "os-fallback")
		}
	})
}
