package examples_test

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/amikai/testkit/wiretest"
	"github.com/go-redsync/redsync/v4"
	redsyncredis "github.com/go-redsync/redsync/v4/redis"
	"github.com/go-redsync/redsync/v4/redis/goredis/v9"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedsyncQuorumSlowNodeAndPartition(t *testing.T) {
	nodes := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	backends := make([]*miniredis.Miniredis, len(nodes))
	for i := range backends {
		// miniredis.RunT opens an OS listener that must live outside synctest.
		backends[i] = miniredis.RunT(t)
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })

		for i, node := range nodes {
			redsyncServeMiniredis(t, vnet.MustListen("tcp", node+":6379"), backends[i].Server())
		}

		alice := redsyncNewMutex(t, vnet, "10.0.1.1", nodes)
		bob := redsyncNewMutex(t, vnet, "10.0.1.2", nodes)
		carol := redsyncNewMutex(t, vnet, "10.0.1.3", nodes)

		node1 := &net.IPAddr{IP: net.ParseIP(nodes[0])}
		node2 := &net.IPAddr{IP: net.ParseIP(nodes[1])}
		node3 := &net.IPAddr{IP: net.ParseIP(nodes[2])}

		vnet.Isolate(node1)
		require.NoError(t, alice.TryLock())
		vnet.Rejoin(node1)

		require.Error(t, bob.TryLock())
		unlocked, err := alice.Unlock()
		require.NoError(t, err)
		require.True(t, unlocked)

		vnet.Isolate(node3)
		require.NoError(t, carol.TryLock())
		unlocked, err = carol.Unlock()
		require.NoError(t, err)
		require.True(t, unlocked)

		vnet.Isolate(node2)
		assert.Error(t, carol.TryLock())

		vnet.HealAll()
		require.NoError(t, carol.TryLock())
		unlocked, err = carol.Unlock()
		require.NoError(t, err)
		require.True(t, unlocked)
	})
}

func redsyncNewMutex(t *testing.T, vnet *wiretest.Net, host string, nodes []string) *redsync.Mutex {
	t.Helper()
	dialer := vnet.Dialer(host)
	pools := make([]redsyncredis.Pool, 0, len(nodes))
	for i, node := range nodes {
		delay := time.Millisecond
		if i == 0 {
			delay = 50 * time.Millisecond
		}
		vnet.SetLinkStreamConfig(dialer.Addr(), &net.IPAddr{IP: net.ParseIP(node)}, wiretest.StreamConfig{
			MinDelay:       delay,
			MaxDelay:       delay,
			HandshakeDelay: 2 * delay,
		})
		client := redis.NewClient(&redis.Options{
			Addr:            node + ":6379",
			Protocol:        2,
			DisableIdentity: true,
			Dialer:          dialer.DialContext,
		})
		t.Cleanup(func() { _ = client.Close() })
		pools = append(pools, goredis.NewPool(client))
	}
	return redsync.New(pools...).NewMutex("job", redsync.WithExpiry(time.Minute))
}

func redsyncServeMiniredis(t *testing.T, ln net.Listener, srv *server.Server) {
	t.Helper()
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				br := bufio.NewReader(conn)
				peer := server.NewPeer(bufio.NewWriter(conn))
				for {
					cmd, err := redsyncReadRESP(br)
					if err != nil {
						return
					}
					srv.Dispatch(peer, cmd)
					peer.Flush()
				}
			}()
		}
	}()
}

func redsyncReadRESP(br *bufio.Reader) ([]string, error) {
	readInt := func() (int, error) {
		line, err := br.ReadString('\n')
		if err != nil {
			return 0, err
		}
		return strconv.Atoi(strings.TrimSpace(line[1:]))
	}
	n, err := readInt()
	if err != nil {
		return nil, err
	}
	cmd := make([]string, n)
	for i := range cmd {
		size, err := readInt()
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+len("\r\n"))
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		cmd[i] = string(buf[:size])
	}
	return cmd, nil
}
