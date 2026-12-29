package serf_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/hashicorp/memberlist"
	"github.com/hashicorp/serf/serf"
	"github.com/stretchr/testify/require"
)

const memberPort = 7946

// transport connects a Memberlist to a virtual network.
type transport struct {
	dialer   *wiretest.Dialer
	ip       string
	packets  net.PacketConn
	streams  net.Listener
	packetCh chan *memberlist.Packet
	streamCh chan net.Conn
	done     chan struct{}
}

func newTransport(vnet *wiretest.Net, ip string) *transport {
	addr := fmt.Sprintf("%s:%d", ip, memberPort)
	tr := &transport{
		dialer:   vnet.Dialer(ip),
		ip:       ip,
		packets:  vnet.MustListenPacket("udp", addr),
		streams:  vnet.MustListen("tcp", addr),
		packetCh: make(chan *memberlist.Packet),
		streamCh: make(chan net.Conn),
		done:     make(chan struct{}),
	}
	go tr.readPackets()
	go tr.acceptStreams()
	return tr
}

func (tr *transport) readPackets() {
	for {
		buf := make([]byte, 65536)
		n, from, err := tr.packets.ReadFrom(buf)
		if err != nil {
			return
		}
		select {
		case tr.packetCh <- &memberlist.Packet{Buf: buf[:n], From: from, Timestamp: time.Now()}:
		case <-tr.done:
			return
		}
	}
}

func (tr *transport) acceptStreams() {
	for {
		conn, err := tr.streams.Accept()
		if err != nil {
			return
		}
		select {
		case tr.streamCh <- conn:
		case <-tr.done:
			conn.Close()
			return
		}
	}
}

func (tr *transport) FinalAdvertiseAddr(string, int) (net.IP, int, error) {
	return net.ParseIP(tr.ip).To4(), memberPort, nil
}

func (tr *transport) WriteTo(b []byte, addr string) (time.Time, error) {
	to, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return time.Time{}, err
	}
	_, err = tr.packets.WriteTo(b, to)
	return time.Now(), err
}

func (tr *transport) DialTimeout(addr string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return tr.dialer.DialContext(ctx, "tcp", addr)
}

func (tr *transport) PacketCh() <-chan *memberlist.Packet { return tr.packetCh }
func (tr *transport) StreamCh() <-chan net.Conn           { return tr.streamCh }

func (tr *transport) Shutdown() error {
	close(tr.done)
	tr.packets.Close()
	return tr.streams.Close()
}

// newMember starts a member with the default configuration at 10.0.0.<host>.
func newMember(t *testing.T, vnet *wiretest.Net, host int, name string) *serf.Serf {
	t.Helper()
	cfg := serf.DefaultConfig()
	cfg.NodeName = name
	cfg.Logger = log.New(io.Discard, "", 0)
	cfg.MemberlistConfig.Logger = cfg.Logger
	cfg.MemberlistConfig.Transport = newTransport(vnet, fmt.Sprintf("10.0.0.%d", host))
	member, err := serf.Create(cfg)
	require.NoError(t, err)
	return member
}

// stop ends the members and the goroutines that they leave running for a while.
func stop(members ...*serf.Serf) {
	for _, m := range members {
		_ = m.Shutdown()
	}
	time.Sleep(5 * time.Minute)
}

// The documentation of force-leave is: "Note that if the member is still
// actually alive, it will eventually rejoin the cluster." With -prune that is
// not so. The live member refutes the leave, but the others erase it from their
// member lists anyway and never add it back, while memberlist below still counts
// it as alive.
func TestSerfPrunedLiveMemberRejoins(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/serf v0.11.0, not reported yet: a live member stays missing after force-leave -prune")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		a := newMember(t, vnet, 1, "a")
		b := newMember(t, vnet, 2, "b")
		c := newMember(t, vnet, 3, "c")
		defer stop(a, b, c)
		for _, m := range []*serf.Serf{b, c} {
			_, err := m.Join([]string{"10.0.0.1:7946"}, false)
			require.NoError(t, err)
		}
		time.Sleep(time.Minute)
		require.Len(t, a.Members(), 3)

		require.NoError(t, a.RemoveFailedNodePrune("c"))
		time.Sleep(10 * time.Minute)
		require.Equal(t, serf.SerfAlive, c.State())
		require.Equal(t, 3, a.Memberlist().NumMembers())
		require.Len(t, a.Members(), 3)
	})
}

// The documentation of EnableNameConflictResolution is: "If there is a simple
// majority of votes, that node stays while the other node will leave the cluster
// and exit." When two members have the same name and there is no third member to
// vote, neither has a majority, and both exit.
func TestSerfNameConflictWithoutVotes(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/serf v0.11.0, not reported yet: a name conflict between the only two members shuts both down")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		running := newMember(t, vnet, 1, "same")
		joining := newMember(t, vnet, 2, "same")
		defer stop(running, joining)
		_, _ = joining.Join([]string{"10.0.0.1:7946"}, false)
		time.Sleep(time.Minute)
		require.False(t, running.State() == serf.SerfShutdown && joining.State() == serf.SerfShutdown,
			"both members shut down")
	})
}
