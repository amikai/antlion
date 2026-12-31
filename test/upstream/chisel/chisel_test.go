// Package chisel_test shows open bugs in jpillora/chisel. A real client and a
// real server talk over loopback TCP, and wiretest breaks the client's
// connection to the server.
package chisel_test

import (
	"context"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	chclient "github.com/jpillora/chisel/client"
	chserver "github.com/jpillora/chisel/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, status, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in jpillora/chisel v1.13.1, " + status + ": " + symptom)
	}
}

// freePort returns a port that nothing listens on. chisel does not accept port 0.
func freePort(t *testing.T, network string) string {
	t.Helper()
	var addr net.Addr
	if network == "udp" {
		c, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		defer c.Close()
		addr = c.LocalAddr()
	} else {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer l.Close()
		addr = l.Addr()
	}
	_, port, err := net.SplitHostPort(addr.String())
	require.NoError(t, err)
	return port
}

// startEcho starts the service that the tunnel leads to.
func startEcho(t *testing.T, network string) string {
	t.Helper()
	if network == "udp" {
		c, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		go func() {
			buf := make([]byte, 1500)
			for {
				n, from, err := c.ReadFrom(buf)
				if err != nil {
					return
				}
				_, _ = c.WriteTo(buf[:n], from)
			}
		}()
		return c.LocalAddr().String()
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	return l.Addr().String()
}

// echo sends one message through the tunnel and waits for it to come back.
func echo(network, addr string, timeout time.Duration) error {
	c, err := net.Dial(network, addr)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if _, err := c.Write([]byte("ping")); err != nil {
		return err
	}
	_, err = io.ReadFull(c, make([]byte, 4))
	return err
}

func startServer(t *testing.T, cfg *chserver.Config) (*chserver.Server, string) {
	t.Helper()
	s, err := chserver.NewServer(cfg)
	require.NoError(t, err)
	port := freePort(t, "tcp")
	require.NoError(t, s.Start("127.0.0.1", port))
	t.Cleanup(func() { _ = s.Close() })
	return s, "http://127.0.0.1:" + port
}

// startClient starts a client with the retry settings of the chisel command,
// but with shorter waits. The channel gets the result of Wait.
func startClient(t *testing.T, cfg *chclient.Config) (*chclient.Client, <-chan error) {
	t.Helper()
	cfg.MaxRetryCount = -1 // unlimited, the default of the command
	cfg.MinRetryInterval = 100 * time.Millisecond
	cfg.MaxRetryInterval = 100 * time.Millisecond
	c, err := chclient.NewClient(cfg)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context()))
	exited := make(chan error, 1)
	go func() { exited <- c.Wait() }()
	return c, exited
}

func dialTCP(ctx context.Context, network, addr string) (*wiretest.FaultConn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return wiretest.WrapConn(c, wiretest.StreamFault{}), nil
}

// README, Features: "Client auto-reconnects with exponential backoff". The help
// of --max-retry-count: "Maximum number of times to retry before exiting.
// Defaults to unlimited."
//
// While there is no connection, the UDP listener gets no SSH connection, takes
// that as a fatal error and stops the whole client, with every other remote. The
// TCP case is the control.
func TestClientSurvivesLostConnection(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/jpillora/chisel/issues/637", "a client with a UDP remote exits when the connection to the server is lost")
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			_, url := startServer(t, &chserver.Config{})
			port := freePort(t, network)
			links := make(chan *wiretest.FaultConn, 100)
			c, exited := startClient(t, &chclient.Config{
				Server:  url,
				Remotes: []string{"127.0.0.1:" + port + ":" + startEcho(t, network) + "/" + network},
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					link, err := dialTCP(ctx, network, addr)
					if err != nil {
						return nil, err
					}
					links <- link
					return link, nil
				},
			})
			require.True(t, c.Ready(t.Context()))
			require.NoError(t, echo(network, "127.0.0.1:"+port, 5*time.Second))

			require.NoError(t, (<-links).Reset())

			deadline := time.After(10 * time.Second)
			for {
				select {
				case err := <-exited:
					require.Fail(t, "the client exited instead of reconnecting", "Wait returned: %v", err)
				case <-deadline:
					require.Fail(t, "the tunnel does not work 10s after one lost connection")
				case <-time.After(200 * time.Millisecond):
				}
				if len(links) > 0 && echo(network, "127.0.0.1:"+port, time.Second) == nil {
					return
				}
			}
		})
	}
}

// README, "Tuning with environment variables": SSH_WAIT, 35s, "how long new
// tunnels wait for an active connection".
//
// This holds before the first connection only. After a connection was lost, a
// new tunnel does not wait at all: the client closes the local connection.
func TestNewTunnelWaitsForReconnect(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/jpillora/chisel/issues/638", "local connections made while the client reconnects are closed at once")
	_, url := startServer(t, &chserver.Config{})
	port := freePort(t, "tcp")
	links := make(chan *wiretest.FaultConn, 100)
	outage := make(chan struct{})
	redialing := make(chan struct{}, 100)
	var dials atomic.Int64
	c, _ := startClient(t, &chclient.Config{
		Server:  url,
		Remotes: []string{"127.0.0.1:" + port + ":" + startEcho(t, "tcp")},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if dials.Add(1) > 1 {
				redialing <- struct{}{}
				select {
				case <-outage:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			link, err := dialTCP(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			links <- link
			return link, nil
		},
	})
	require.True(t, c.Ready(t.Context()))
	require.NoError(t, echo("tcp", "127.0.0.1:"+port, 5*time.Second))

	require.NoError(t, (<-links).Reset())
	<-redialing
	time.AfterFunc(time.Second, func() { close(outage) })
	assert.NoError(t, echo("tcp", "127.0.0.1:"+port, 10*time.Second),
		"a connection made one second before the client reconnects")
}

// silentAfterUpgrade lets the WebSocket upgrade through. From the client's
// second write on, which starts the SSH handshake, nothing arrives any more.
type silentAfterUpgrade struct {
	*wiretest.FaultConn
	writes atomic.Int64
}

func (c *silentAfterUpgrade) Write(b []byte) (int, error) {
	if c.writes.Add(1) == 2 {
		c.Stall(wiretest.DirInbound, true)
	}
	return c.FaultConn.Write(b)
}

// README, "Tuning with environment variables": SSH_TIMEOUT, client, 30s, "ssh
// handshake timeout".
//
// The value goes to ssh.ClientConfig.Timeout, which only ssh.Dial reads. chisel
// calls ssh.NewClientConn, so the handshake has no timeout, and the keepalive
// starts only after it. The client never tries again.
func TestSSHHandshakeTimeout(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/jpillora/chisel/issues/639", "a server that goes silent in the SSH handshake blocks the client for good")
	t.Setenv("CHISEL_SSH_TIMEOUT", "1s")
	_, url := startServer(t, &chserver.Config{})
	var dials atomic.Int64
	silent := make(chan net.Conn, 1)
	c, _ := startClient(t, &chclient.Config{
		Server:    url,
		KeepAlive: time.Second,
		Remotes:   []string{"127.0.0.1:" + freePort(t, "tcp") + ":127.0.0.1:1"},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			link, err := dialTCP(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if dials.Add(1) > 1 {
				return link, nil // only the first connection goes silent
			}
			first := &silentAfterUpgrade{FaultConn: link}
			silent <- first
			return first, nil
		},
	})
	defer (<-silent).Close()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	assert.True(t, c.Ready(ctx), "no connection 10s after the first one went silent, with a handshake timeout of 1s")
	assert.Greater(t, dials.Load(), int64(1), "the client did not dial again")
}

// README, "Tuning with environment variables": WS_TIMEOUT, client, 45s,
// "websocket handshake timeout".
//
// It covers an HTTP CONNECT proxy, which is the control here. The dialer of a
// SOCKS proxy gets no context and no deadline, so a proxy that accepts the
// connection and stays silent blocks the client for good.
func TestSilentProxyTimeout(t *testing.T) {
	skipUpstreamBug(t, "not reported yet", "a silent SOCKS proxy blocks the client for good")
	for _, scheme := range []string{"http", "socks"} {
		t.Run(scheme, func(t *testing.T) {
			t.Setenv("CHISEL_WS_TIMEOUT", "1s")
			proxy, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			accepted := make(chan net.Conn, 100)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					c, err := proxy.Accept()
					if err != nil {
						return
					}
					accepted <- c
				}
			}()
			_, _ = startClient(t, &chclient.Config{
				Server:  "http://127.0.0.1:1",
				Proxy:   scheme + "://" + proxy.Addr().String(),
				Remotes: []string{"127.0.0.1:" + freePort(t, "tcp") + ":127.0.0.1:1"},
			})
			defer func() {
				_ = proxy.Close()
				<-done
			}()
			defer (<-accepted).Close()

			select {
			case c := <-accepted:
				_ = c.Close()
			case <-time.After(10 * time.Second):
				assert.Fail(t, "no second attempt after 10s, with a handshake timeout of 1s")
			}
		})
	}
}

// StartContext: "is responsible for kicking off the http server, and can be
// closed by cancelling the provided context". The docs do not say what happens
// to the clients that are connected.
//
// Harm: a program that embeds the server cannot stop it. After Close and Wait
// the tunnels go on, and the ports of the reverse remotes stay open.
func TestServerCloseEndsTunnels(t *testing.T) {
	skipUpstreamBug(t, "not reported yet", "reverse remotes keep listening and serving after the server was closed")
	s, url := startServer(t, &chserver.Config{Reverse: true})
	port := freePort(t, "tcp")
	c, _ := startClient(t, &chclient.Config{
		Server:  url,
		Remotes: []string{"R:127.0.0.1:" + port + ":" + startEcho(t, "tcp")},
	})
	require.True(t, c.Ready(t.Context()))
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.NoError(ct, echo("tcp", "127.0.0.1:"+port, time.Second))
	}, 10*time.Second, 50*time.Millisecond)

	require.NoError(t, s.Close())
	require.NoError(t, s.Wait())

	assert.Eventually(t, func() bool {
		return echo("tcp", "127.0.0.1:"+port, time.Second) != nil
	}, 5*time.Second, 50*time.Millisecond, "the tunnel still works 5s after the server was closed")
}
