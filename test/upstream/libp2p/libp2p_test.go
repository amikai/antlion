// Package libp2p_test holds tests for bugs in libp2p/go-libp2p.
package libp2p_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/discovery"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/sec"
	"github.com/libp2p/go-libp2p/core/transport"
	"github.com/libp2p/go-libp2p/p2p/discovery/backoff"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	basichost "github.com/libp2p/go-libp2p/p2p/host/basic"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	"github.com/libp2p/go-libp2p/p2p/net/upgrader"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in libp2p/go-libp2p v0.55.0, not reported yet: " + symptom)
	}
}

// virtualTCP is libp2p's TCP transport on a virtual network.
type virtualTCP struct {
	*tcp.TcpTransport
	vnet     *wiretest.Net
	upgrader transport.Upgrader
}

func (v *virtualTCP) Listen(addr ma.Multiaddr) (transport.Listener, error) {
	network, address, err := manet.DialArgs(addr)
	if err != nil {
		return nil, err
	}
	ln, err := v.vnet.Listen(network, address)
	if err != nil {
		return nil, err
	}
	mln, err := manet.WrapNetListener(ln)
	if err != nil {
		return nil, err
	}
	return v.upgrader.UpgradeListener(v, mln), nil
}

// dialerFrom dials on the virtual network from one IP address.
type dialerFrom struct {
	vnet *wiretest.Net
	ip   string
}

func (d dialerFrom) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.vnet.DialFromContext(ctx, network, d.ip+":0", address)
}

// node is a libp2p host with the stock swarm, noise, yamux and relay client.
type node struct {
	*basichost.BasicHost
	ip  string
	bus event.Bus
}

func newNode(t *testing.T, vnet *wiretest.Net, ip string) *node {
	t.Helper()
	key, _, err := crypto.GenerateKeyPair(crypto.Ed25519, 0)
	require.NoError(t, err)
	id, err := peer.IDFromPrivateKey(key)
	require.NoError(t, err)
	store, err := pstoremem.NewPeerstore()
	require.NoError(t, err)
	require.NoError(t, store.AddPrivKey(id, key))
	require.NoError(t, store.AddPubKey(id, key.GetPublic()))

	bus := eventbus.NewBus()
	sw, err := swarm.NewSwarm(id, store, bus)
	require.NoError(t, err)
	muxers := []upgrader.StreamMuxer{{ID: yamux.ID, Muxer: yamux.DefaultTransport}}
	secure, err := noise.New(noise.ID, key, muxers)
	require.NoError(t, err)
	up, err := upgrader.New([]sec.SecureTransport{secure}, muxers, nil, nil, nil)
	require.NoError(t, err)
	stock, err := tcp.NewTCPTransport(up, nil, nil, tcp.WithDialerForAddr(func(ma.Multiaddr) (tcp.ContextDialer, error) {
		return dialerFrom{vnet, ip}, nil
	}))
	require.NoError(t, err)
	require.NoError(t, sw.AddTransport(&virtualTCP{TcpTransport: stock, vnet: vnet, upgrader: up}))
	require.NoError(t, sw.Listen(ma.StringCast("/ip4/"+ip+"/tcp/4001")))

	h, err := basichost.NewHost(sw, &basichost.HostOpts{EventBus: bus})
	require.NoError(t, err)
	require.NoError(t, client.AddTransport(h, up))
	h.Start()
	return &node{BasicHost: h, ip: ip, bus: bus}
}

func (n *node) info() peer.AddrInfo {
	return peer.AddrInfo{ID: n.ID(), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/" + n.ip + "/tcp/4001")}}
}

// through returns the address of target through relay n.
func (n *node) through(target peer.ID) peer.AddrInfo {
	addr := fmt.Sprintf("/ip4/%s/tcp/4001/p2p/%s/p2p-circuit", n.ip, n.ID())
	return peer.AddrInfo{ID: target, Addrs: []ma.Multiaddr{ma.StringCast(addr)}}
}

// relayedConn allows a connection through a relay that limits its duration.
func relayedConn(ctx context.Context) context.Context {
	return network.WithAllowLimitedConn(ctx, "test")
}

// Two relays can reach the target. The first one hangs, and a connection
// attempt through it ends with its context after 5s. The attempt through the
// healthy second relay must work, but it waits for the first one.
//
// The relay client allows one dial for each target at a time, and "different
// relay, retry" in its source says that another relay may be tried next.
// But the dial through the hung relay ignores its context: only the
// client's own DialTimeout of a minute or a dead connection to the relay ends
// it. The swarm gives each address a timeout of 5s or 15s, which according to its
// source "includes the time between dialing the raw network connection, protocol
// selection as well the handshake, if applicable".
func TestHungRelayBlocksDialThroughOtherRelay(t *testing.T) {
	skipUpstreamBug(t, "a relay that hangs blocks dials to the same peer through every other relay")

	for _, tc := range []struct {
		name string
		fail func(vnet *wiretest.Net, dialer, relay *node)
	}{
		{"first relay closes", func(_ *wiretest.Net, _, relay *node) { relay.Close() }},
		{"first relay hangs", func(vnet *wiretest.Net, dialer, relay *node) {
			vnet.Hold(&net.IPAddr{IP: net.ParseIP(relay.ip)}, &net.IPAddr{IP: net.ParseIP(dialer.ip)})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				relays := make([]*node, 2)
				for i := range relays {
					relays[i] = newNode(t, vnet, fmt.Sprintf("8.8.8.%d", i+1))
					defer relays[i].Close()
					service, err := relay.New(relays[i])
					require.NoError(t, err)
					defer service.Close()
				}
				target := newNode(t, vnet, "8.8.4.1")
				defer target.Close()
				dialer := newNode(t, vnet, "8.8.4.2")
				defer dialer.Close()
				for _, r := range relays {
					_, err := client.Reserve(t.Context(), target, r.info())
					require.NoError(t, err)
					require.NoError(t, dialer.Connect(t.Context(), r.info()))
				}

				tc.fail(vnet, dialer, relays[0])
				ctx, cancel := context.WithTimeout(relayedConn(t.Context()), 5*time.Second)
				err := dialer.Connect(ctx, relays[0].through(target.ID()))
				cancel()
				require.Error(t, err, "the first relay is down")

				dialer.Peerstore().ClearAddrs(target.ID())
				ctx, cancel = context.WithTimeout(relayedConn(t.Context()), 10*time.Second)
				defer cancel()
				assert.NoError(t, dialer.Connect(ctx, relays[1].through(target.ID())), "dial through the healthy relay")
			})
		})
	}
}

// relayedNode is a private node with AutoRelay and seven possible relays.
type relayedNode struct {
	*node
	hosts        map[peer.ID]*node
	services     map[peer.ID]*relay.Relay
	reachability event.Emitter
}

func newRelayedNode(t *testing.T, vnet *wiretest.Net, reservationTTL time.Duration) *relayedNode {
	t.Helper()
	n := &relayedNode{hosts: map[peer.ID]*node{}, services: map[peer.ID]*relay.Relay{}}
	var infos []peer.AddrInfo
	for i := range 7 {
		h := newNode(t, vnet, fmt.Sprintf("8.8.8.%d", i+1))
		resources := relay.DefaultResources()
		resources.ReservationTTL = reservationTTL
		service, err := relay.New(h, relay.WithResources(resources))
		require.NoError(t, err)
		n.hosts[h.ID()], n.services[h.ID()] = h, service
		infos = append(infos, h.info())
	}

	n.node = newNode(t, vnet, "8.8.4.1")
	auto, err := autorelay.NewAutoRelay(n.node, autorelay.WithPeerSource(func(_ context.Context, num int) <-chan peer.AddrInfo {
		found := make(chan peer.AddrInfo, len(infos))
		for _, info := range infos[:min(num, len(infos))] {
			found <- info
		}
		close(found)
		return found
	}))
	require.NoError(t, err)
	auto.Start()
	t.Cleanup(func() {
		auto.Close()
		n.Close()
		for id, h := range n.hosts {
			n.services[id].Close()
			h.Close()
		}
	})
	n.reachability, err = n.bus.Emitter(new(event.EvtLocalReachabilityChanged), eventbus.Stateful)
	require.NoError(t, err)
	n.setReachability(t, network.ReachabilityPrivate)
	time.Sleep(10 * time.Second)
	require.Len(t, n.relays(t), 2, "AutoRelay uses two relays by default")
	return n
}

// setReachability does what AutoNAT does when its view changes.
func (n *relayedNode) setReachability(t *testing.T, r network.Reachability) {
	t.Helper()
	require.NoError(t, n.reachability.Emit(event.EvtLocalReachabilityChanged{Reachability: r}))
}

// relays returns the relays in the addresses that the node advertises.
func (n *relayedNode) relays(t *testing.T) []peer.ID {
	t.Helper()
	var ids []peer.ID
	for _, addr := range n.Addrs() {
		before, _, relayed := strings.Cut(addr.String(), "/p2p-circuit")
		if !relayed {
			continue
		}
		info, err := peer.AddrInfoFromString(before)
		require.NoError(t, err)
		if !slices.Contains(ids, info.ID) {
			ids = append(ids, info.ID)
		}
	}
	return ids
}

// The two relays of a node stop their relay service but keep their
// connections, which is what a node with EnableRelayService does when it is no
// longer publicly reachable. The node drops them when it cannot renew its
// reservations. It knows other relays, but it does not ask them, and nobody can
// reach it until its candidates expire after up to 30 minutes.
//
// PeerSource is documented as called when AutoRelay "is not connected to the
// desired number of relays or we get disconnected from one of the relays",
// and WithMaxCandidateAge describes the candidates as there "to quickly
// establish a new relay connection if our existing connection breaks".
func TestAutoRelayReplacesRelayAfterFailedRefresh(t *testing.T) {
	skipUpstreamBug(t, "AutoRelay does not look for another relay after it failed to renew a reservation")

	const ttl = 10 * time.Minute
	for _, tc := range []struct {
		name string
		stop func(n *relayedNode, id peer.ID)
	}{
		{"relay host closes", func(n *relayedNode, id peer.ID) { n.hosts[id].Close() }},
		{"relay service closes", func(n *relayedNode, id peer.ID) { n.services[id].Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				t.Cleanup(func() { vnet.Close() })
				n := newRelayedNode(t, vnet, ttl)
				lost := n.relays(t)
				for _, id := range lost {
					tc.stop(n, id)
				}

				time.Sleep(ttl + 5*time.Minute)
				relays := n.relays(t)
				assert.Len(t, relays, 2, "relays in use 5 minutes after the old reservations ended")
				for _, id := range lost {
					assert.NotContains(t, relays, id)
				}
			})
		})
	}
}

// A private node becomes public for a moment and then private again. Its relays
// went away in between. The node still advertises them and does not look for new
// ones, so nobody can reach it until it tries to renew the reservations,
// which takes almost an hour with the default settings of a relay.
//
// The documentation of BasicHost.Addrs says that, for a host that is not publicly
// reachable, "it'll only have the relay addresses and private addresses".
func TestAutoRelayForgetsLostRelaysWhilePublic(t *testing.T) {
	skipUpstreamBug(t, "AutoRelay advertises relays that it lost while the node was public")

	for _, public := range []bool{false, true} {
		t.Run(fmt.Sprintf("public in between=%v", public), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				t.Cleanup(func() { vnet.Close() })
				n := newRelayedNode(t, vnet, relay.DefaultResources().ReservationTTL)

				lost := n.relays(t)
				if public {
					n.setReachability(t, network.ReachabilityPublic)
					time.Sleep(time.Second)
				}
				for _, id := range lost {
					n.hosts[id].Close()
				}
				time.Sleep(time.Second)
				if public {
					n.setReachability(t, network.ReachabilityPrivate)
				}

				time.Sleep(10 * time.Minute)
				relays := n.relays(t)
				assert.Len(t, relays, 2)
				for _, id := range relays {
					assert.Equal(t, network.Connected, n.Network().Connectedness(id), "connection to an advertised relay")
				}
			})
		})
	}
}

// Ping is documented as "pings the remote peer until the context is canceled".
// The other side closes every ping stream after 30s, so from then on all
// results are errors, although the connection is fine.
func TestPingLongerThan30Seconds(t *testing.T) {
	skipUpstreamBug(t, "Ping returns only errors after 30s on a healthy connection")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		server := newNode(t, vnet, "8.8.8.1")
		defer server.Close()
		ping.NewPingService(server)
		client := newNode(t, vnet, "8.8.4.1")
		defer client.Close()
		require.NoError(t, client.Connect(t.Context(), server.info()))

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		results := ping.Ping(ctx, client, server.ID())
		for time.Since(start) < time.Minute {
			result := <-results
			if !assert.NoError(t, result.Error, "ping after %v", time.Since(start)) {
				break
			}
			time.Sleep(time.Second)
		}

		again := <-ping.Ping(ctx, client, server.ID())
		assert.NoError(t, again.Error, "control: a new ping on the same connection")
	})
}

// fixedDiscovery finds the same peers every time.
type fixedDiscovery []peer.AddrInfo

func (d fixedDiscovery) Advertise(context.Context, string, ...discovery.Option) (time.Duration, error) {
	return time.Hour, nil
}

func (d fixedDiscovery) FindPeers(context.Context, string, ...discovery.Option) (<-chan peer.AddrInfo, error) {
	found := make(chan peer.AddrInfo, len(d))
	for _, info := range d {
		found <- info
	}
	close(found)
	return found, nil
}

// Limit is an optional "upper bound on the peer count for discovery". Without
// it, FindPeers of a BackoffDiscovery reports no peers when it searches, but all
// of them when it answers from its cache.
func TestBackoffDiscoveryWithoutLimit(t *testing.T) {
	skipUpstreamBug(t, "BackoffDiscovery.FindPeers without a limit finds no peers")

	for _, tc := range []struct {
		name string
		opts []discovery.Option
	}{
		{"limit", []discovery.Option{discovery.Limit(10)}},
		{"no limit", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			known := fixedDiscovery{{ID: "a"}, {ID: "b"}, {ID: "c"}}
			d, err := backoff.NewBackoffDiscovery(known, backoff.NewFixedBackoff(time.Hour))
			require.NoError(t, err)
			for _, source := range []string{"search", "cache"} {
				found, err := d.FindPeers(t.Context(), "ns", tc.opts...)
				require.NoError(t, err)
				count := 0
				for range found {
					count++
				}
				assert.Equal(t, len(known), count, source)
			}
		})
	}
}
