package examples_test

import (
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/pion/logging"
	"github.com/pion/turn/v5"
	"github.com/stretchr/testify/require"
)

type turnRelayGenerator struct {
	vnet *wiretest.Net
}

func (turnRelayGenerator) Validate() error { return nil }

func (g turnRelayGenerator) AllocatePacketConn(turn.AllocateListenerConfig) (net.PacketConn, net.Addr, error) {
	conn, err := g.vnet.ListenPacket("udp4", "10.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	return conn, conn.LocalAddr(), nil
}

func (turnRelayGenerator) AllocateListener(turn.AllocateListenerConfig) (net.Listener, net.Addr, error) {
	return nil, nil, errors.ErrUnsupported
}

func (turnRelayGenerator) AllocateConn(turn.AllocateConnConfig) (net.Conn, error) {
	return nil, errors.ErrUnsupported
}

func turnStartServer(t *testing.T, vnet *wiretest.Net) {
	t.Helper()
	server, err := turn.NewServer(turn.ServerConfig{
		Realm: "test",
		AuthHandler: func(ra *turn.RequestAttributes) (string, []byte, bool) {
			return ra.Username, turn.GenerateAuthKey(ra.Username, ra.Realm, "password"), true
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            vnet.MustListenPacket("udp4", "10.0.0.1:3478"),
			RelayAddressGenerator: turnRelayGenerator{vnet: vnet},
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
}

func turnAllocate(t *testing.T, vnet *wiretest.Net) net.PacketConn {
	t.Helper()
	logs := logging.NewDefaultLoggerFactory()
	logs.DefaultLogLevel = logging.LogLevelDisabled
	client, err := turn.NewClient(&turn.ClientConfig{
		TURNServerAddr: "10.0.0.1:3478",
		Username:       "user",
		Password:       "password",
		Conn:           vnet.MustListenPacket("udp4", "10.0.0.2:5000"),
		LoggerFactory:  logs,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	require.NoError(t, client.Listen())
	relay, err := client.Allocate()
	require.NoError(t, err)
	t.Cleanup(func() { _ = relay.Close() })
	return relay
}

func turnExchange(relay, peer net.PacketConn) error {
	if _, err := relay.WriteTo([]byte("ping"), peer.LocalAddr()); err != nil {
		return err
	}
	buf := make([]byte, 64)
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	_, from, err := peer.ReadFrom(buf)
	if err != nil {
		return err
	}
	if _, err := peer.WriteTo([]byte("pong"), from); err != nil {
		return err
	}
	_ = relay.SetReadDeadline(time.Now().Add(time.Second))
	_, _, err = relay.ReadFrom(buf)
	return err
}

func TestTURNRelayOutageAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		turnStartServer(t, vnet)
		relay := turnAllocate(t, vnet)
		peer := vnet.MustListenPacket("udp4", "10.0.0.3:6000")
		require.NoError(t, turnExchange(relay, peer))

		time.Sleep(time.Minute)

		clientHost := &net.IPAddr{IP: net.IPv4(10, 0, 0, 2)}
		vnet.Isolate(clientHost)
		require.Error(t, turnExchange(relay, peer))
		time.Sleep(15 * time.Second)
		vnet.Rejoin(clientHost)

		require.NoError(t, turnExchange(relay, peer))
		time.Sleep(time.Minute)
		require.NoError(t, turnExchange(relay, peer))
	})
}
