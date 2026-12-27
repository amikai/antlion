package memberlist_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/hashicorp/memberlist"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const memberPort = 7946

// transport connects a Memberlist to a virtual network.
type transport struct {
	vnet     *wiretest.Net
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
		vnet:     vnet,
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
	return tr.vnet.DialFromContext(ctx, "tcp", tr.ip+":0", addr)
}

func (tr *transport) PacketCh() <-chan *memberlist.Packet { return tr.packetCh }
func (tr *transport) StreamCh() <-chan net.Conn           { return tr.streamCh }

func (tr *transport) Shutdown() error {
	close(tr.done)
	tr.packets.Close()
	return tr.streams.Close()
}

// delegate records the user messages that a member receives and gossips the
// messages of queue.
type delegate struct {
	queue *memberlist.TransmitLimitedQueue // may be nil

	mu       sync.Mutex
	received [][]byte
}

func (d *delegate) NotifyMsg(msg []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.received = append(d.received, bytes.Clone(msg))
}

func (d *delegate) messages() [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.received
}

func (d *delegate) GetBroadcasts(overhead, limit int) [][]byte {
	if d.queue == nil {
		return nil
	}
	return d.queue.GetBroadcasts(overhead, limit)
}

func (d *delegate) NodeMeta(int) []byte           { return nil }
func (d *delegate) LocalState(bool) []byte        { return nil }
func (d *delegate) MergeRemoteState([]byte, bool) {}

// newMember starts member number i on 10.0.0.i. The configuration is
// DefaultLANConfig with the changes of configure, which may be nil.
func newMember(t *testing.T, vnet *wiretest.Net, i int, configure func(*memberlist.Config)) *memberlist.Memberlist {
	t.Helper()
	cfg := memberlist.DefaultLANConfig()
	cfg.Name = fmt.Sprintf("member%d", i)
	cfg.Transport = newTransport(vnet, fmt.Sprintf("10.0.0.%d", i))
	cfg.Logger = log.New(io.Discard, "", 0)
	if configure != nil {
		configure(cfg)
	}
	m, err := memberlist.Create(cfg)
	require.NoError(t, err)
	return m
}

// joinAll joins members into one cluster and waits until all know each other.
// Gossip can miss a member by chance, so it leaves time for a few of the full
// syncs that run every 30 seconds. It returns between two ticks of the members'
// timers, which fire on whole seconds.
func joinAll(t *testing.T, members ...*memberlist.Memberlist) {
	t.Helper()
	for _, m := range members[1:] {
		_, err := m.Join([]string{members[0].LocalNode().Address()})
		require.NoError(t, err)
	}
	time.Sleep(3*time.Minute + 500*time.Millisecond)
	for _, m := range members {
		require.Equal(t, len(members), m.NumMembers())
	}
}

// shutdownAll stops members and waits for the timers that Shutdown leaves
// running, so that the synctest bubble can end.
func shutdownAll(members ...*memberlist.Memberlist) {
	for _, m := range members {
		m.Shutdown()
	}
	time.Sleep(5 * time.Minute)
}

// Config.TCPTimeout is documented as "the timeout for establishing a stream
// connection with a remote node for a full state sync, and for stream read and
// write operations". SendReliable uses it only to dial. It sets no deadline on
// the connection, so a peer that accepts and then stops reading, such as a
// frozen process, blocks the caller for as long as the connection lives.
// SendReliable takes no context, so the caller cannot end it either.
func TestMemberlistSendReliableTimeout(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/memberlist v0.7.0, not reported yet: SendReliable ignores TCPTimeout and blocks forever on a peer that stops reading")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		sender := newMember(t, vnet, 1, func(cfg *memberlist.Config) { cfg.EnableCompression = false })
		defer shutdownAll(sender)

		// The frozen peer accepts the connection and never reads.
		ln := vnet.MustListen("tcp", fmt.Sprintf("10.0.0.2:%d", memberPort))
		accepted := make(chan net.Conn, 1)
		go func() {
			if conn, err := ln.Accept(); err == nil {
				accepted <- conn
			}
		}()
		frozen := &memberlist.Node{Name: "frozen", Addr: net.IPv4(10, 0, 0, 2), Port: memberPort}

		sent := make(chan error, 1)
		go func() { sent <- sender.SendReliable(frozen, make([]byte, 1<<20)) }()
		conn := <-accepted
		defer conn.Close() // ends a blocked SendReliable

		// TCPTimeout is 10 seconds. Allow it once for the dial and once for the write.
		select {
		case err := <-sent:
			assert.Error(t, err)
		case <-time.After(time.Hour):
			t.Error("SendReliable is still blocked after an hour, want an error after TCPTimeout (10s)")
		}
	})
}

// SendReliable is documented with: "Delivery is guaranteed if no error is
// returned, and there is no limit on the size of the message." The receiver
// drops a message over 20 MiB, and the sender gets no error.
func TestMemberlistSendReliableLargeMessage(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/memberlist v0.7.0, not reported yet: SendReliable returns no error for a message over 20 MiB, which the receiver drops")
	}
	const limit = 20 << 20
	for _, tt := range []struct {
		name string
		size int
	}{
		{"at the limit", limit},
		{"one byte over the limit", limit + 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				inbox := &delegate{}
				sender := newMember(t, vnet, 1, nil)
				receiver := newMember(t, vnet, 2, func(cfg *memberlist.Config) { cfg.Delegate = inbox })
				defer shutdownAll(sender, receiver)
				joinAll(t, sender, receiver)

				err := sender.SendReliable(receiver.LocalNode(), make([]byte, tt.size))
				time.Sleep(time.Minute)
				if err == nil {
					assert.Len(t, inbox.messages(), 1, "SendReliable returned no error, so the message must arrive")
				}
			})
		})
	}
}

// The same sentence, "Delivery is guaranteed if no error is returned", does not
// hold on a connection that breaks. The receiver sends no acknowledgement, so
// SendReliable succeeds as soon as the local side has taken the bytes. Here the
// connection is reset before the receiver has read the whole message.
func TestMemberlistSendReliableReset(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/memberlist v0.7.0, not reported yet: SendReliable returns no error when the connection breaks before the message arrives")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		inbox := &delegate{}
		sender := newMember(t, vnet, 1, nil)
		receiver := newMember(t, vnet, 2, func(cfg *memberlist.Config) { cfg.Delegate = inbox })
		defer shutdownAll(sender, receiver)
		joinAll(t, sender, receiver)

		vnet.SetStreamConfig(wiretest.StreamConfig{DisconnectRate: 1, MinDisconnectByte: 10, ResetRate: 1})
		err := sender.SendReliable(receiver.LocalNode(), []byte("a message that must not get lost"))
		time.Sleep(time.Minute)
		if err == nil {
			assert.Len(t, inbox.messages(), 1, "SendReliable returned no error, so the message must arrive")
		}
	})
}

// broadcast is a user message for the gossip queue.
type broadcast []byte

func (b broadcast) Message() []byte                       { return b }
func (b broadcast) Invalidates(memberlist.Broadcast) bool { return false }
func (b broadcast) Finished()                             {}
func (b broadcast) UniqueBroadcast()                      {}

// A compound packet holds its number of messages in one byte. Pings and acks
// carry queued broadcasts, and sendMsg puts all of them into one compound packet
// without looking at their number. With 256 messages or more the count wraps
// around, the receiver cannot decode the packet, and the ping or ack is lost
// together with every broadcast in it. The queue counts them as transmitted.
//
// The gossip timer had the same bug, and
// https://github.com/hashicorp/memberlist/pull/239 fixed it only there. The test
// turns that timer off, which GossipInterval documents ("If this is set to zero,
// non-piggyback gossip is disabled"), so that all broadcasts go out with pings
// and acks. UDPBufferSize must be raised to fit so many messages, as its comment
// allows. The bug is limited to such a setup: with the timer on, the timer sent
// the same broadcasts and none was lost.
func TestMemberlistPiggybackManyBroadcasts(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/memberlist v0.7.0, not reported yet: a ping or ack that carries more than 254 broadcasts is corrupt, and all of them are lost")
	}
	for _, count := range []int{254, 255} { // the ping or ack itself is one more message
		t.Run(fmt.Sprintf("%d broadcasts", count), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				configure := func(d *delegate) func(*memberlist.Config) {
					return func(cfg *memberlist.Config) {
						cfg.Delegate = d
						cfg.GossipInterval = 0
						cfg.UDPBufferSize = 60000
					}
				}
				outbox := &delegate{queue: &memberlist.TransmitLimitedQueue{
					NumNodes:       func() int { return 2 },
					RetransmitMult: 4,
				}}
				inbox := &delegate{}
				sender := newMember(t, vnet, 1, configure(outbox))
				receiver := newMember(t, vnet, 2, configure(inbox))
				defer shutdownAll(sender, receiver)
				joinAll(t, sender, receiver)

				for i := range count {
					outbox.queue.QueueBroadcast(broadcast(fmt.Sprintf("broadcast %d", i)))
				}
				time.Sleep(time.Minute)

				require.Zero(t, outbox.queue.NumQueued(), "all broadcasts must be sent by now")
				got := map[string]bool{}
				for _, msg := range inbox.messages() {
					got[string(msg)] = true
				}
				assert.Len(t, got, count, "different broadcasts received on a network without loss")
			})
		})
	}
}

// GetHealthScore "gives this instance's idea of how well it is meeting the soft
// real-time requirements of the protocol", and "zero means 'totally healthy'".
// When a probe fails, the prober asks other members to probe the same node. They
// answer with a nack if they fail too, which proves that the prober itself is
// fine. But a member sends its nack ProbeTimeout after the request, and the
// prober has only ProbeInterval - ProbeTimeout left to wait for it. That is too
// short with DefaultLANConfig (500ms of 1s, so any latency is too much) and with
// DefaultWANConfig (3s of 5s). The nacks always come too late.
//
// So one dead member makes the healthy ones believe that they are unhealthy
// themselves. Until the scores recover, a probe that fails waits longer before it
// gives up, up to four times here. Probes that succeed are not slower.
func TestMemberlistNackTooLate(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/memberlist v0.7.0, not reported yet: nacks arrive after the probe has ended, so healthy members lower their own health when another one dies")
	}
	for _, tt := range []struct {
		name     string
		defaults *memberlist.Config
	}{
		{"LAN", memberlist.DefaultLANConfig()},
		{"WAN", memberlist.DefaultWANConfig()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: time.Millisecond})
				var members []*memberlist.Memberlist
				for i := range 6 {
					members = append(members, newMember(t, vnet, i+1, func(cfg *memberlist.Config) {
						cfg.ProbeInterval = tt.defaults.ProbeInterval
						cfg.ProbeTimeout = tt.defaults.ProbeTimeout
						cfg.SuspicionMult = tt.defaults.SuspicionMult
					}))
				}
				defer shutdownAll(members...)
				joinAll(t, members...)

				dead, healthy := members[5], members[:5]
				require.NoError(t, dead.Shutdown())
				worst := make([]int, len(healthy))
				for range 600 {
					time.Sleep(500 * time.Millisecond)
					for i, m := range healthy {
						worst[i] = max(worst[i], m.GetHealthScore())
					}
				}
				for i, m := range healthy {
					require.Equal(t, len(healthy), m.NumMembers(), "member %d must notice the dead one", i+1)
				}
				assert.Equal(t, make([]int, len(healthy)), worst,
					"worst health score of each healthy member, on a network without loss")
			})
		})
	}
}
