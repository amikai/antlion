package rpcx_test

import (
	"context"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/smallnest/rpcx/client"
	"github.com/smallnest/rpcx/server"
	"github.com/stretchr/testify/require"
)

const (
	addr1 = "10.0.1.1:7000"
	addr2 = "10.0.1.2:7000"
)

type (
	Args  struct{ N int }
	Reply struct{ N int }
	// Service answers with the number it was sent, after a delay.
	Service time.Duration
)

func (s Service) Echo(_ context.Context, args *Args, reply *Reply) error {
	time.Sleep(time.Duration(s))
	reply.N = args.N
	return nil
}

func serve(t *testing.T, vnet *wiretest.Net, addr string, delay time.Duration) *server.Server {
	t.Helper()
	srv := server.NewServer()
	require.NoError(t, srv.RegisterName("Service", Service(delay), ""))
	ln := vnet.MustListen("tcp", addr)
	go srv.ServeListener("wire", ln)
	return srv
}

// newClient returns a client for the servers at addrs, used in turn.
func newClient(t *testing.T, vnet *wiretest.Net, mode client.FailMode, addrs ...string) client.XClient {
	t.Helper()
	client.ConnFactories["wire"] = func(_ *client.Client, _, addr string) (net.Conn, error) {
		return vnet.DialFromContext(context.Background(), "tcp", "10.0.0.1:0", addr)
	}
	t.Cleanup(func() { delete(client.ConnFactories, "wire") })
	var servers []*client.KVPair
	for _, addr := range addrs {
		servers = append(servers, &client.KVPair{Key: "wire@" + addr})
	}
	discovery, err := client.NewMultipleServersDiscovery(servers)
	require.NoError(t, err)
	return client.NewXClient("Service", mode, client.RoundRobin, discovery, client.DefaultOption)
}

// All calls to one server share a connection. A call whose context has already
// ended also ends the first call on that connection, if it is still running: it
// fails with "context canceled" although nobody cancelled it, and its reply is
// lost.
func TestRpcxCancelledCallLeavesOthersAlone(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in smallnest/rpcx v1.9.4, https://github.com/smallnest/rpcx/issues/947: a call with a cancelled context cancels another caller's call")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srv := serve(t, vnet, addr1, 10*time.Second)
		defer srv.Close()
		xc := newClient(t, vnet, client.Failover, addr1)
		defer xc.Close()
		defer time.Sleep(time.Minute) // let the server finish even if an assertion fails early

		first := make(chan error, 1)
		go func() { first <- xc.Call(context.Background(), "Echo", &Args{N: 1}, &Reply{}) }()
		time.Sleep(time.Second) // the server is working on the first call now

		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, xc.Call(cancelled, "Echo", &Args{N: 2}, &Reply{}), context.Canceled)
		err := <-first
		require.NoError(t, err)
	})
}

// The documentation of Failbackup is: "Failbackup select another server if the
// first server doesn't respond in specified time and use the fast response."
// When the other server cannot be reached, Call returns at once with no error
// and an empty reply, without waiting for the first server.
func TestRpcxFailbackupWithUnreachableBackup(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in smallnest/rpcx v1.9.4, https://github.com/smallnest/rpcx/issues/948: Failbackup reports success with an empty reply when the second server is down")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srv := serve(t, vnet, addr1, 100*time.Millisecond) // slower than BackupLatency
		defer srv.Close()
		xc := newClient(t, vnet, client.Failbackup, addr1, addr2) // nothing listens on addr2
		defer xc.Close()

		defer time.Sleep(time.Second) // let the server finish
		succeeded := 0
		for range 4 {
			var reply Reply
			if err := xc.Call(t.Context(), "Echo", &Args{N: 7}, &reply); err == nil {
				succeeded++
				require.Equal(t, 7, reply.N, "Call reported success")
			}
		}
		require.Positive(t, succeeded, "expected at least one successful call to the reachable server")
	})
}

// The documentation of Broadcast is: "Broadcast sends requests to all servers
// and Success only when all servers return OK." It leaves out the servers that
// it cannot connect to and reports success.
func TestRpcxBroadcastWithUnreachableServer(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in smallnest/rpcx v1.9.4, not reported yet: Broadcast reports success although a server is down")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srv := serve(t, vnet, addr1, 0)
		defer srv.Close()
		xc := newClient(t, vnet, client.Failfast, addr1, addr2) // nothing listens on addr2
		defer xc.Close()

		require.Error(t, xc.Broadcast(t.Context(), "Echo", &Args{N: 7}, &Reply{}))
	})
}
