package connect_test

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// skipUpstreamBug takes the link of the upstream issue.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in connectrpc/connect-go v2.2.0, " + issue + ": " + symptom)
	}
}

const (
	serverAddr   = "10.0.1.1:80"
	redirectAddr = "10.0.1.2:80"
)

// serve runs one procedure on a virtual address until the test ends.
func serve(t *testing.T, vnet *wiretest.Net, method connect.Method) {
	server := connect.NewServer()
	server.Register(method)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server, connecthttp.WithWebSocket(), connecthttp.WithReadMaxBytes(0))
	httpServer := &http.Server{Handler: mux}
	go func() { _ = httpServer.Serve(vnet.MustListen("tcp", serverAddr)) }()
	t.Cleanup(func() { _ = httpServer.Close() })
}

func newClient(t *testing.T, vnet *wiretest.Net, addr string, opts ...connecthttp.Option) *connect.Client {
	transport := &http.Transport{
		DialContext: vnet.NewHost("10.0.0.1").DialContext,
	}
	t.Cleanup(transport.CloseIdleConnections)
	return connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: transport}, "http://"+addr, opts...))
}

// ClientStream.Send: "If the server has already ended the RPC, Send returns
// io.EOF; check for it with errors.Is, then call Receive to get the server's
// response or error."
//
// Over WebSocket nothing reads the connection between two calls of Receive,
// so Send doesn't see the server's end of stream message. It returns nil until
// the server gives up waiting for the close handshake after 5 seconds. A
// refused upload goes on for that long at full speed. Over HTTP/2 the next
// Send already returns io.EOF.
func TestWebSocketSendAfterServerEndedRPC(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/connectrpc/connect-go/issues/1145", "over WebSocket, Send keeps returning nil for 5s after the server has refused the RPC")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })
		spec := connect.Spec{Procedure: "/test.v1.Files/Upload", StreamType: connect.StreamTypeClient}
		serve(t, vnet, connect.Method{Spec: spec, Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return connect.NewError(connect.CodePermissionDenied, "no uploads")
		}})

		stream, err := newClient(t, vnet, serverAddr, connecthttp.WithWebSocket()).CallClientStream(t.Context(), spec)
		require.NoError(t, err)
		defer stream.Close()

		require.NoError(t, stream.SendHeaders())
		// The network has no delay. The server's error has arrived long before
		// the first Send.
		time.Sleep(time.Second)

		sent := 0
		for err = nil; err == nil && sent < 100; {
			if err = stream.Send(&wrapperspb.BytesValue{Value: []byte("chunk")}); err == nil {
				sent++
			}
			time.Sleep(100 * time.Millisecond)
		}
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, connect.CodePermissionDenied, connect.CodeOf(stream.Receive(&wrapperspb.BytesValue{})))
		assert.LessOrEqual(t, sent, 1, "messages sent after the server ended the RPC")
	})
}

// http.Request.GetBody: "GetBody defines an optional func to return a new copy
// of Body. It is used for client requests when a redirect requires reading the
// body more than once."
//
// connect-go rewinds and returns the one body that it has. A server that
// redirects before it has read the request leaves the transport still sending
// the first body, so both requests read from the same offset. Each gets only
// some of the chunks, and the redirected call fails.
func TestUnaryCallFollowsEarlyRedirect(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/connectrpc/connect-go/issues/1146", "a unary call fails when a 307 arrives before its request body has been sent")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })
		// Without a delay, the first body has sometimes been sent before the
		// client handles the redirect, and the call succeeds.
		vnet.SetStreamConfig(wiretest.StreamConfig{MinDelay: time.Millisecond})
		want := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
		spec := connect.Spec{Procedure: "/test.v1.Files/Put", StreamType: connect.StreamTypeUnary}
		serve(t, vnet, connect.Method{Spec: spec, Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var got wrapperspb.BytesValue
			if err := stream.Receive(&got); err != nil {
				return err
			}
			assert.True(t, bytes.Equal(want, got.GetValue()), "the redirected request has another body")
			return stream.Send(&wrapperspb.BytesValue{})
		}})
		listener := vnet.MustListen("tcp", redirectAddr)
		go redirectEarly(listener, "http://"+serverAddr+spec.Procedure)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		err := newClient(t, vnet, redirectAddr).CallUnary(ctx, spec, &wrapperspb.BytesValue{Value: want}, &wrapperspb.BytesValue{})
		assert.NoError(t, err)
	})
}

// redirectEarly answers one request as soon as it has the headers, and then
// reads the body, as net/http does for a handler that ignores it.
func redirectEarly(listener net.Listener, location string) {
	conn, err := listener.Accept()
	if err != nil {
		return
	}
	defer conn.Close()
	request, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return
	}
	_, _ = io.WriteString(conn, "HTTP/1.1 307 Temporary Redirect\r\nLocation: "+location+"\r\nContent-Length: 5\r\n\r\nmoved")
	_, _ = io.Copy(io.Discard, request.Body)
}
