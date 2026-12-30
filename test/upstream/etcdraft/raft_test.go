package etcdraft_test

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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const tick = 100 * time.Millisecond

var quiet = &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}

// newStorage returns a storage that starts at index 1 with the given voters.
func newStorage(t *testing.T, voters ...uint64) *raft.MemoryStorage {
	t.Helper()
	s := raft.NewMemoryStorage()
	require.NoError(t, s.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{
		Index: new(uint64(1)), Term: new(uint64(1)),
		ConfState: &pb.ConfState{Voters: voters},
	}}))
	require.NoError(t, s.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}))
	return s
}

func newConfig(id uint64, s raft.Storage) *raft.Config {
	return &raft.Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1, Storage: s, Applied: 1,
		MaxSizePerMsg: 4096, MaxInflightMsgs: 256, Logger: quiet,
	}
}

// panicOf returns what f panics with, or nil.
func panicOf(f func()) (p any) {
	defer func() { p = recover() }()
	f()
	return nil
}

// Config.MaxSizePerMsg: "Note: math.MaxUint64 for unlimited, 0 for at most one
// entry per message." With 0, MaxCommittedSizePerReady becomes 0 as well. Raft
// then panics at the first committed entry or, when Config.Applied is set, never
// hands out a committed entry. etcd's raft v3.5 accepts 0.
func TestMaxSizePerMsgZero(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in etcd-io/raft v3.7.0, https://github.com/etcd-io/raft/issues/573: MaxSizePerMsg 0 panics or stops applying entries")
	}
	for _, applied := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("Applied=%d", applied), func(t *testing.T) {
			s := newStorage(t, 1)
			c := newConfig(1, s)
			c.MaxSizePerMsg, c.Applied = 0, applied
			rn, err := raft.NewRawNode(c)
			require.NoError(t, err)
			require.NoError(t, rn.Campaign())

			assert.Nil(t, panicOf(func() {
				for rn.HasReady() {
					rd := rn.Ready()
					require.NoError(t, s.Append(rd.Entries))
					rn.Advance(rd)
				}
			}))
			status := rn.BasicStatus()
			assert.Equal(t, status.GetCommit(), status.Applied, "committed entries are applied")
		})
	}
}

// Config.AsyncStorageWrites: "if the MsgStorageAppend carries no response
// messages, durability is not required", and "Messages to different targets can
// be processed in any order." A message that only moves the commit index has no
// responses, so a power loss may undo it after the entry was applied.
// Config.Applied is "the last applied index", to be "set when restarting raft",
// but raft panics when it is above the commit index that is on disk.
// https://github.com/etcd-io/raft/pull/300 discusses the same gap for MustSync.
func TestRestartAfterLostCommitIndex(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in etcd-io/raft v3.7.0, https://github.com/etcd-io/raft/issues/574: a node cannot restart when the commit index was not durable")
	}
	s := newStorage(t, 1)
	c := newConfig(1, s)
	c.AsyncStorageWrites = true
	rn, err := raft.NewRawNode(c)
	require.NoError(t, err)
	require.NoError(t, rn.Campaign())

	applied := uint64(1)
	for rn.HasReady() {
		for _, m := range rn.Ready().Messages {
			switch {
			case m.GetTo() == raft.LocalApplyThread:
				applied = m.GetEntries()[len(m.GetEntries())-1].GetIndex()
			case len(m.GetResponses()) == 0:
				continue // not synced, so the power loss below undoes it
			default:
				if m.Term != nil {
					require.NoError(t, s.SetHardState(&pb.HardState{Term: m.Term, Vote: m.Vote, Commit: m.Commit}))
				}
				require.NoError(t, s.Append(m.GetEntries()))
			}
			for _, resp := range m.GetResponses() {
				require.NoError(t, rn.Step(resp))
			}
		}
	}
	require.EqualValues(t, 2, applied)

	// Power loss. The state machine is durable up to index 2, and so is the log.
	c.Applied = applied
	assert.Nil(t, panicOf(func() { _, err = raft.NewRawNode(c) }))
	assert.NoError(t, err)
}

// peer runs one raft node on a virtual network, one message per datagram.
type peer struct {
	raft.Node
	storage *raft.MemoryStorage
	conn    net.PacketConn
	stop    chan struct{}
}

func addrOf(id uint64) *net.UDPAddr {
	return &net.UDPAddr{IP: net.IPv4(10, 0, 0, byte(id)), Port: 7000}
}

func startPeer(t *testing.T, vnet *wiretest.Net, c *raft.Config, s *raft.MemoryStorage) *peer {
	p := &peer{
		Node: raft.RestartNode(c), storage: s, stop: make(chan struct{}),
		conn: vnet.MustListenPacket("udp", addrOf(c.ID).String()),
	}
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, _, err := p.conn.ReadFrom(buf)
			if err != nil {
				return
			}
			m := &pb.Message{}
			if assert.NoError(t, proto.Unmarshal(buf[:n], m)) {
				_ = p.Step(context.Background(), m)
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.Tick()
			case rd := <-p.Ready():
				p.handle(t, rd)
				p.Advance()
			case <-p.stop:
				return
			}
		}
	}()
	return p
}

// handle follows the steps in the README.
func (p *peer) handle(t *testing.T, rd raft.Ready) {
	assert.NoError(t, p.storage.Append(rd.Entries))
	if !raft.IsEmptyHardState(rd.HardState) {
		assert.NoError(t, p.storage.SetHardState(rd.HardState))
	}
	for _, m := range rd.Messages {
		b, err := proto.Marshal(m)
		if assert.NoError(t, err) {
			_, _ = p.conn.WriteTo(b, addrOf(m.GetTo()))
		}
	}
	for _, e := range rd.CommittedEntries {
		if e.GetType() == pb.EntryConfChange {
			cc := &pb.ConfChange{}
			if assert.NoError(t, proto.Unmarshal(e.GetData(), cc)) {
				p.ApplyConfChange(cc)
			}
		}
	}
}

func (p *peer) close() {
	select {
	case <-p.stop:
		return
	default:
	}
	close(p.stop)
	p.Stop()
	_ = p.conn.Close()
}

// The docs do not mention this case. Config.StepDownOnRemoval: "makes the
// leader step down when it is removed from the group".
//
// Node 1 leads four voters and removes itself. Its messages are lost for half a
// second, so nobody else learns that the removal is committed, and a leader that
// stepped down does not say it again. Node 4 fails later. Nodes 2 and 3 are two
// of the three remaining voters, but they still count in the old configuration,
// where they need the vote of node 1, whose log is longer. They never elect a
// leader. Without StepDownOnRemoval, node 1 repeats the commit index, and they
// elect one once node 1 is switched off.
func TestLeaderRemovalLosesCommitIndex(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in etcd-io/raft v3.7.0, not reported yet: no leader after a removed leader steps down before the others know")
	}
	for _, stepDown := range []bool{false, true} {
		t.Run(fmt.Sprintf("StepDownOnRemoval=%t", stepDown), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testLeaderRemoval(t, stepDown) })
		})
	}
}

func testLeaderRemoval(t *testing.T, stepDown bool) {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond})

	peers := map[uint64]*peer{}
	for id := uint64(1); id <= 4; id++ {
		s := newStorage(t, 1, 2, 3, 4)
		c := newConfig(id, s)
		c.PreVote, c.CheckQuorum, c.StepDownOnRemoval = true, true, stepDown
		peers[id] = startPeer(t, vnet, c, s)
		defer peers[id].close()
	}
	leader := peers[1]
	require.NoError(t, leader.Campaign(t.Context()))
	time.Sleep(time.Second)
	require.Equal(t, raft.StateLeader, leader.Status().RaftState)

	// The removal reaches everybody. What node 1 sends next is lost.
	require.NoError(t, leader.ProposeConfChange(t.Context(),
		&pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(uint64(1))}))
	synctest.Wait()
	for id := uint64(2); id <= 4; id++ {
		vnet.SetPartition(addrOf(1), addrOf(id), true)
	}
	require.NoError(t, leader.Propose(t.Context(), []byte("x")))
	time.Sleep(500 * time.Millisecond)
	require.NotContains(t, leader.Status().Config.Voters.IDs(), uint64(1), "node 1 applied its removal")
	vnet.HealAll()

	time.Sleep(500 * time.Millisecond)
	peers[4].close()
	time.Sleep(10 * time.Minute)
	for _, id := range []uint64{2, 3} {
		assert.NotContains(t, peers[id].Status().Config.Voters.IDs(), uint64(1),
			"node %d knows of the removal after ten minutes", id)
	}
	leader.close()
	time.Sleep(10 * time.Minute)
	assert.True(t, peers[2].Status().RaftState == raft.StateLeader || peers[3].Status().RaftState == raft.StateLeader,
		"nodes 2 and 3 have a leader")
}
