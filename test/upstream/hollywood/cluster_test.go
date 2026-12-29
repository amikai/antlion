//go:build unix

package hollywood_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anthdm/hollywood/actor"
	"github.com/anthdm/hollywood/cluster"
	"github.com/stretchr/testify/require"
)

type player struct{}

func (player) Receive(*actor.Context) {}

func startNode(t *testing.T, id string, bootstrap ...cluster.MemberAddr) *cluster.Cluster {
	t.Helper()
	provider := cluster.NewSelfManagedConfig()
	for _, member := range bootstrap {
		provider = provider.WithBootstrapMember(member)
	}
	node, err := cluster.New(cluster.NewConfig().
		WithID(id).
		WithEngine(newEngine(t)).
		WithProvider(cluster.NewSelfManagedProvider(provider)))
	require.NoError(t, err)
	node.RegisterKind("player", func() actor.Receiver { return player{} }, cluster.NewKindConfig())
	node.Start()
	t.Cleanup(node.Stop)
	return node
}

// startCluster returns nodes that all know each other.
func startCluster(t *testing.T, ids ...string) []*cluster.Cluster {
	t.Helper()
	// The mDNS package that the provider starts ends the process without IPv6.
	conn, err := net.ListenUDP("udp6", nil)
	if err != nil {
		t.Skip("the self managed provider needs IPv6: ", err)
	}
	conn.Close()

	nodes := []*cluster.Cluster{startNode(t, ids[0])}
	for _, id := range ids[1:] {
		nodes = append(nodes, startNode(t, id, cluster.MemberAddr{ListenAddr: nodes[0].Address(), ID: ids[0]}))
	}
	require.Eventually(t, func() bool { return complete(nodes) }, 10*time.Second, 50*time.Millisecond, "the cluster did not form")
	return nodes
}

// complete reports whether every node has all nodes in its member list.
func complete(nodes []*cluster.Cluster) bool {
	for _, node := range nodes {
		known := map[string]bool{}
		for _, member := range node.Members() {
			known[member.ID] = true
		}
		for _, other := range nodes {
			if !known[other.ID()] {
				return false
			}
		}
	}
	return true
}

// on places an actor on the member with the given ID.
func on(member string) cluster.ActivationConfig {
	return cluster.NewActivationConfig().WithSelectMemberFunc(func(d cluster.ActivationDetails) *cluster.Member {
		for _, m := range d.Members {
			if m.ID == member {
				return m
			}
		}
		return nil
	})
}

// openFDs returns the file descriptors currently open in this process.
func openFDs() []int {
	entries, err := os.ReadDir("/dev/fd")
	if err == nil {
		fds := make([]int, 0, len(entries))
		for _, entry := range entries {
			if fd, err := strconv.Atoi(entry.Name()); err == nil {
				fds = append(fds, fd)
			}
		}
		return fds
	}
	fds := make([]int, 4096)
	for i := range fds {
		fds[i] = i
	}
	return fds
}

func peerMatchesLoopbackPort(peer syscall.Sockaddr, port int) bool {
	switch sa := peer.(type) {
	case *syscall.SockaddrInet4:
		return sa.Port == port && net.IP(sa.Addr[:]).IsLoopback()
	case *syscall.SockaddrInet6:
		return sa.Port == port && net.IP(sa.Addr[:]).IsLoopback()
	default:
		return false
	}
}

// cutConnections breaks the open connections to addr once, as a firewall or a
// short network failure does. New connections work.
func cutConnections(t *testing.T, addr string) {
	t.Helper()
	_, portText, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	cut := 0
	for _, fd := range openFDs() {
		peer, err := syscall.Getpeername(fd)
		if err != nil || !peerMatchesLoopbackPort(peer, port) {
			continue
		}
		if err := syscall.Shutdown(fd, syscall.SHUT_RDWR); err != nil {
			if errors.Is(err, syscall.ENOTCONN) || errors.Is(err, syscall.EBADF) {
				continue
			}
			require.NoError(t, err)
		}
		cut++
	}
	require.NotZero(t, cut, "no connection to %s", addr)
}

// One broken connection removes a healthy member from the member list of the
// others, and nothing adds it again: the handshake is sent only at the start,
// and the pings that the member keeps sending are ignored. The removed member
// still lists everyone. The docs promise "cluster support for writing
// distributed self discovering actors" and call cluster.MemberLeaveEvent "a
// member left the cluster", but do not cover this case. The harm is that the
// cluster stays split until a restart, and that an actor that still runs on the
// removed member can be activated a second time.
func TestHollywoodClusterMemberIsLostAfterOneBrokenConnection(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in anthdm/hollywood v1.0.5, https://github.com/anthdm/hollywood/issues/217: a member never returns to the member list after one broken connection")
	}
	nodes := startCluster(t, "A", "B", "C")
	cutConnections(t, nodes[1].Address())
	// Let the broken connection propagate without requiring healthy B to be
	// evicted, so an upstream fix that reconnects in place still passes.
	time.Sleep(2 * time.Second)
	require.Eventually(t, func() bool { return complete(nodes) }, 15*time.Second, 100*time.Millisecond,
		"B runs and can be reached, but the others do not list it")
}

// Two members that activate an actor on each other at the same moment block
// each other until the request timeout: each agent waits for the answer of the
// other and handles no message meanwhile. Both calls return nil, but the
// requests are handled afterwards, so both actors run without any member
// knowing about them.
func TestHollywoodClusterActivationsOnEachOtherFail(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in anthdm/hollywood v1.0.5, https://github.com/anthdm/hollywood/issues/218: two members that activate actors on each other both get nil, and the actors run unlisted")
	}
	nodes := startCluster(t, "A", "B")
	a, b := nodes[0], nodes[1]
	require.NotNil(t, a.Activate("player", on("B").WithID("control-1")))
	require.NotNil(t, b.Activate("player", on("A").WithID("control-2")))

	// The two calls have to overlap, which they do nearly every time.
	for i := range 5 {
		var onA, onB *actor.PID
		var wg sync.WaitGroup
		wg.Go(func() { onB = a.Activate("player", on("B").WithID(fmt.Sprint("b", i))) })
		wg.Go(func() { onA = b.Activate("player", on("A").WithID(fmt.Sprint("a", i))) })
		wg.Wait()
		time.Sleep(200 * time.Millisecond)
		require.NotNil(t, onB, "A could not activate an actor on B, which runs it all the same: %v",
			b.Engine().Registry.GetPID("player", fmt.Sprint("b", i)))
		require.NotNil(t, onA, "B could not activate an actor on A, which runs it all the same: %v",
			a.Engine().Registry.GetPID("player", fmt.Sprint("a", i)))
	}
}

// Two members that activate the same ID at the same moment both succeed, each
// with an actor of its own, and the members keep different PIDs for that ID.
// The docs do not say what happens. The source has the rule "Make sure actors
// are unique across the whole cluster", which holds only one after the other.
func TestHollywoodClusterActivatesOneIDTwice(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in anthdm/hollywood v1.0.5, not reported yet: two members that activate one ID at the same moment get two actors")
	}
	nodes := startCluster(t, "A", "B")
	a, b := nodes[0], nodes[1]
	require.NotNil(t, a.Activate("player", on("A").WithID("control")))
	require.Eventually(t, func() bool { return b.GetActiveByID("player/control") != nil }, 5*time.Second, 10*time.Millisecond)
	require.Nil(t, b.Activate("player", on("B").WithID("control")), "the ID is taken")

	for i := range 20 {
		id := fmt.Sprint("same-", i)
		var first, second *actor.PID
		var wg sync.WaitGroup
		wg.Go(func() { first = a.Activate("player", on("A").WithID(id)) })
		wg.Go(func() { second = b.Activate("player", on("B").WithID(id)) })
		wg.Wait()
		require.True(t, first != nil || second != nil, "neither member activated %s", id)
		if first != nil && second != nil {
			require.Equal(t, first.String(), second.String(), "one ID, two actors")
		}
	}
}
