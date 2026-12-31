package opcua_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/monitor"
	"github.com/gopcua/opcua/server"
	"github.com/stretchr/testify/require"
)

func skipOPCUABug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in gopcua/opcua v0.9.6, " + issue + ": " + symptom)
	}
}

func startServer(t *testing.T) (*server.Server, string, context.CancelFunc) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())

	srv := server.New(server.EndPoint("127.0.0.1", port))
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, srv.Start(ctx))
	return srv, fmt.Sprintf("opc.tcp://127.0.0.1:%d", port), cancel
}

// monitor.Subscription documents: "Nodes can be added and removed
// concurrently." RemoveNodeIDs iterates s.itemLookup without holding s.mu while
// AddMonitorItems and RemoveMonitorItems mutate it under s.mu.
func TestOPCUABug_MonitorSubscriptionConcurrentAddRemove(t *testing.T) {
	skipOPCUABug(t, "https://github.com/gopcua/opcua/issues/1042", "concurrent map iteration and map write when nodes are added and removed concurrently")

	srv, endpoint, srvCancel := startServer(t)
	defer func() {
		srvCancel()
		_ = srv.Close()
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := opcua.NewClient(endpoint, opcua.AutoReconnect(false))
	require.NoError(t, err)
	require.NoError(t, c.Connect(ctx))
	defer func() { _ = c.Close(ctx) }()

	m, err := monitor.NewNodeMonitor(c)
	require.NoError(t, err)
	ch := make(chan *monitor.DataChangeMessage, 64)
	sub, err := m.ChanSubscribe(ctx, &opcua.SubscriptionParameters{Interval: 100 * time.Millisecond}, ch)
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe(ctx) }()

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 20 {
			_ = sub.AddNodes(ctx, "i=2258")
		}
	})
	wg.Go(func() {
		for range 20 {
			_ = sub.RemoveNodes(ctx, "i=2258")
		}
	})
	wg.Wait()
}

// DialTimeout documents that it sets the timeout for establishing the UACP
// connection, but uacp.Dialer.Dial applies it only to the TCP connect and
// passes the original ctx to conn.Handshake. If the server accepts TCP and
// never replies to HEL, Dial and auto-reconnect block forever.
func TestOPCUABug_DialTimeoutIgnoresHandshake(t *testing.T) {
	skipOPCUABug(t, "https://github.com/gopcua/opcua/issues/1043", "DialTimeout does not cover the HEL/ACK handshake, so auto-reconnect can hang forever")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	srvConnCh := make(chan net.Conn, 1)
	go func() {
		if c, aerr := ln.Accept(); aerr == nil {
			srvConnCh <- c
		}
	}()

	c, err := opcua.NewClient("opc.tcp://"+ln.Addr().String(),
		opcua.DialTimeout(100*time.Millisecond),
		opcua.AutoReconnect(false),
	)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- c.Dial(context.Background()) }()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(500 * time.Millisecond):
		select {
		case sc := <-srvConnCh:
			_ = sc.Close()
		default:
		}
		<-done
		t.Fatal("Client.Dial ignored DialTimeout(100ms) during stalled UACP HEL/ACK handshake")
	}
}

// Server.Close documents that it gracefully shuts down by closing all open
// connections, but channelBroker.Close only sends CloseSecureChannelRequest
// without closing the underlying TCP connections. Against a connected client
// with AutoReconnect(false), Close waits for its hardcoded 10s timeout and
// leaves the connection open.
func TestOPCUABug_ServerCloseWaits10sLeavesConnOpen(t *testing.T) {
	skipOPCUABug(t, "https://github.com/gopcua/opcua/issues/1044", "server.Close takes 10s with a connected client and leaves the connection open")

	srv, endpoint, srvCancel := startServer(t)
	defer srvCancel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := opcua.NewClient(endpoint, opcua.AutoReconnect(false))
	require.NoError(t, err)
	require.NoError(t, c.Connect(ctx))
	defer func() { _ = c.Close(context.Background()) }()

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- srv.Close() }()

	select {
	case err := <-done:
		require.NoError(t, err)
		require.Less(t, time.Since(start), 2*time.Second, "server.Close took too long waiting on a client connection it never closed")
	case <-time.After(2 * time.Second):
		_ = c.Close(context.Background())
		<-done
		t.Fatal("server.Close hung past 2s (would wait 10s) because it never closes client TCP connections")
	}
}
