package ergo_test

import (
	"fmt"
	"net"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"ergo.services/actor/leader"
	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/net/handshake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// member is one replica of the election. It records what the actor tells it.
type member struct {
	leader.Actor

	peers  []gen.ProcessID
	mu     *sync.Mutex
	leads  *bool
	follow *gen.PID
}

// join tells a member to join its peers, as the README of the actor shows it.
// Joining makes all members known to each other. With Options.Bootstrap alone a
// member knows only those that led or campaigned.
type join struct{}

func (m *member) Init(...any) (leader.Options, error) {
	// All timeouts and MinClusterSize (3) keep their defaults.
	return leader.Options{ClusterID: "test"}, m.Send(m.PID(), join{})
}

func (m *member) HandleMessage(gen.PID, any) error {
	for _, peer := range m.peers {
		m.Join(peer)
	}
	return nil
}

func (m *member) HandleBecomeLeader() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	*m.leads, *m.follow = true, m.PID()
	return nil
}

func (m *member) HandleBecomeFollower(leader gen.PID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	*m.leads, *m.follow = false, leader
	return nil
}

// cluster is a set of nodes that reach each other through links, which can be
// cut. Ergo opens its own sockets, so this runs over loopback.
type cluster struct {
	names  []gen.Atom
	mu     sync.Mutex
	leads  []bool
	follow []gen.PID
	links  map[[2]int]*link // from the node that dials to the one that accepts
}

func startCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{leads: make([]bool, size), follow: make([]gen.PID, size), links: map[[2]int]*link{}}
	var nodes []gen.Node
	var ports []uint16
	for i := range size {
		c.names = append(c.names, gen.Atom(fmt.Sprintf("n%d-%d@localhost", i, time.Now().UnixNano())))
		ports = append(ports, freePort(t))
		options := gen.NodeOptions{}
		options.Log.Level = gen.LogLevelDisabled
		options.Network.Cookie = "secret"
		// More connections would go to the acceptor directly, past the link.
		options.Network.Handshake = handshake.Create(handshake.Options{PoolSize: 1})
		options.Network.Acceptors = []gen.AcceptorOptions{{Host: "127.0.0.1", Port: ports[i], PortRange: 1}}
		node, err := ergo.StartNode(c.names[i], options)
		require.NoError(t, err)
		t.Cleanup(node.StopForce)
		require.NoError(t, node.Network().RegisterTypes(leader.NetworkTypes()))
		require.NoError(t, node.Network().RegisterErrors(leader.ErrorTypes()))
		nodes = append(nodes, node)
	}
	for i, node := range nodes {
		var peers []gen.ProcessID
		for j := range nodes {
			if i == j {
				continue
			}
			l := newLink(t, fmt.Sprintf("127.0.0.1:%d", ports[j]))
			c.links[[2]int{i, j}] = l
			route := gen.NetworkRoute{Route: gen.Route{Host: "127.0.0.1", Port: l.port()}}
			require.NoError(t, node.Network().AddRoute("^"+string(c.names[j])+"$", route, 100))
			peers = append(peers, gen.ProcessID{Name: "leader", Node: c.names[j]})
		}
		_, err := node.SpawnRegister("leader", func() gen.ProcessBehavior {
			return &member{peers: peers, mu: &c.mu, leads: &c.leads[i], follow: &c.follow[i]}
		}, gen.ProcessOptions{})
		require.NoError(t, err)
	}
	c.requireOneLeader(t, "at the start")
	time.Sleep(time.Second) // every node learns all peers
	return c
}

// split cuts all links between group and the rest. A silent link stays open and
// carries nothing, as when a cable is pulled. Otherwise its connections break.
func (c *cluster) split(group []int, silent bool) {
	for ends, l := range c.links {
		if slices.Contains(group, ends[0]) != slices.Contains(group, ends[1]) {
			l.cut(silent)
		}
	}
}

func (c *cluster) heal() {
	for _, l := range c.links {
		l.heal()
	}
}

func (c *cluster) leaders() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []int
	for i, leads := range c.leads {
		if leads {
			found = append(found, i)
		}
	}
	return found
}

// followers returns n nodes that do not lead.
func (c *cluster) followers(n int) []int {
	leaders := c.leaders()
	var found []int
	for i := range c.names {
		if !slices.Contains(leaders, i) && len(found) < n {
			found = append(found, i)
		}
	}
	return found
}

// agreedLocked reports whether one node leads and all nodes follow it.
// Caller must hold c.mu.
func (c *cluster) agreedLocked() bool {
	leaderIdx := -1
	for i, leads := range c.leads {
		if leads {
			if leaderIdx != -1 {
				return false
			}
			leaderIdx = i
		}
	}
	if leaderIdx == -1 {
		return false
	}
	for _, pid := range c.follow {
		if pid.Node != c.names[leaderIdx] {
			return false
		}
	}
	return true
}

func (c *cluster) requireOneLeader(t *testing.T, when string) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		c.mu.Lock()
		defer c.mu.Unlock()
		assert.True(ct, c.agreedLocked(), "%s: no single leader for all nodes after 10 seconds: leads %v, follows %v", when, c.leads, c.follow)
	}, 10*time.Second, 50*time.Millisecond)
}

// link forwards connections to a node.
type link struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	open   chan struct{} // closed while data may pass
	down   bool          // new connections are refused
	conns  []net.Conn
}

func newLink(t *testing.T, target string) *link {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l := &link{ln: ln, target: target, open: make(chan struct{})}
	close(l.open)
	t.Cleanup(l.close)
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			l.forward(client)
		}
	}()
	return l
}

func (l *link) port() uint16 { return uint16(l.ln.Addr().(*net.TCPAddr).Port) }

func (l *link) forward(client net.Conn) {
	l.mu.Lock()
	down := l.down
	l.mu.Unlock()
	if down {
		client.Close()
		return
	}
	server, err := net.Dial("tcp", l.target)
	if err != nil {
		client.Close()
		return
	}
	l.mu.Lock()
	if l.down {
		l.mu.Unlock()
		client.Close()
		server.Close()
		return
	}
	l.conns = append(l.conns, client, server)
	l.mu.Unlock()
	go l.copy(server, client)
	go l.copy(client, server)
}

func (l *link) copy(dst, src net.Conn) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		l.mu.Lock()
		open := l.open
		l.mu.Unlock()
		<-open
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (l *link) cut(silent bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = true
	if silent {
		select {
		case <-l.open:
			l.open = make(chan struct{})
		default:
		}
		return
	}
	for _, conn := range l.conns {
		conn.Close()
	}
	l.conns = nil
}

func (l *link) heal() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = false
	select {
	case <-l.open:
	default:
		close(l.open)
	}
}

func (l *link) close() {
	_ = l.ln.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = true
	for _, conn := range l.conns {
		conn.Close()
	}
	l.conns = nil
	select {
	case <-l.open:
	default:
		close(l.open)
	}
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return uint16(ln.Addr().(*net.TCPAddr).Port)
}

// A partition that lasts longer than Options.GhostTTL (5 seconds by default)
// is never repaired. Each side forgets the nodes of the other side, and nothing
// is sent to a forgotten node again. This is the five-node example of
// docs/extra-library/actors/leader.md, which says:
//
//	When connectivity returns they converge back into one cluster with one
//	leader.
func TestErgoLeaderClusterStaysSplitAfterPartition(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in ergo-services/actor leader v0.3.0, https://github.com/ergo-services/ergo/issues/270: nodes that were cut off for more than 5 seconds never join the election again")
	}
	c := startCluster(t, 5)
	minority := c.followers(2)

	c.split(minority, false)
	time.Sleep(2 * time.Second)
	c.heal()
	c.requireOneLeader(t, "after a partition of 2 seconds")

	c.split(minority, false)
	time.Sleep(8 * time.Second)
	c.heal()
	c.requireOneLeader(t, "after a partition of 8 seconds")
}

// In a partition the smaller side also elects a leader once GhostTTL has
// passed, because it then counts a majority of the nodes that are left. The
// docs say:
//
//	A connectivity partition of a converged cluster does not do this. A lost
//	connection keeps the peer in the view [...] so the quorum denominator does
//	not shrink. Two disjoint groups cannot both be a majority of the same set,
//	so at most one side elects.
//
// Three nodes are enough for the default MinClusterSize, so this needs seven.
func TestErgoLeaderPartitionElectsTwoLeaders(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in ergo-services/actor leader v0.3.0, https://github.com/ergo-services/ergo/issues/270: 5 seconds after a partition both sides have a leader")
	}
	c := startCluster(t, 7)
	c.split(c.followers(3), false)
	for start := time.Now(); time.Since(start) < 10*time.Second; time.Sleep(50 * time.Millisecond) {
		require.LessOrEqual(t, len(c.leaders()), 1, "leaders %v seconds after the partition", time.Since(start).Seconds())
	}
}

// A leader whose packets get lost, without its connections breaking, keeps
// leading while the others elect a new leader: it takes a message that it could
// write to a connection as proof that the peer is there. It stops only when
// Ergo gives the connection up, after 45 seconds by default. The docs say:
//
//	If A had ended up in the minority instead, [...] it would have stepped down
//	on its own within one election timeout - without needing to hear from the
//	majority side.
//
// An election timeout is at most 300 milliseconds here.
func TestErgoLeaderKeepsLeadingWithoutQuorum(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in ergo-services/actor leader v0.3.0, https://github.com/ergo-services/ergo/issues/271: a cut-off leader keeps leading next to the new one while its connections look open")
	}
	for _, silent := range []bool{false, true} {
		t.Run(fmt.Sprintf("silent=%v", silent), func(t *testing.T) {
			c := startCluster(t, 5)
			leaders := c.leaders()
			require.Len(t, leaders, 1)
			followers := c.followers(1)
			require.Len(t, followers, 1)
			old := leaders[0]
			c.split([]int{old, followers[0]}, silent)
			time.Sleep(3 * time.Second) // ten election timeouts
			leaders = c.leaders()
			require.NotContains(t, leaders, old, "the old leader reaches 2 of 5 nodes, leaders are now %v", leaders)
			require.Len(t, leaders, 1)
		})
	}
}
