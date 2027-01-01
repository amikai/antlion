package bgp_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
	"github.com/osrg/gobgp/v4/pkg/server"
	"github.com/osrg/gobgp/v4/pkg/zebra"
)

func readBGPMessage(conn net.Conn) (*bgp.BGPMessage, error) {
	hdr := make([]byte, bgp.BGP_HEADER_LENGTH)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		return nil, err
	}
	msgLen := binary.BigEndian.Uint16(hdr[16:18])
	body := make([]byte, int(msgLen)-bgp.BGP_HEADER_LENGTH)
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	return bgp.ParseBGPMessage(append(hdr, body...))
}

func writeBGPMessage(conn net.Conn, msg *bgp.BGPMessage) error {
	b, err := msg.Serialize()
	if err != nil {
		return err
	}
	_, err = conn.Write(b)
	return err
}

func makePeerOpen(as uint16, holdTime uint16, routerID string) *bgp.BGPMessage {
	caps := []bgp.ParameterCapabilityInterface{
		bgp.NewCapFourOctetASNumber(uint32(as)),
		bgp.NewCapMultiProtocol(bgp.RF_IPv4_UC),
	}
	m, err := bgp.NewBGPOpenMessage(as, holdTime, netip.MustParseAddr(routerID),
		[]bgp.OptionParameterInterface{bgp.NewOptionParameterCapability(caps)})
	if err != nil {
		panic(err)
	}
	return m
}

func startGoBGPWithPeer(t *testing.T, peerPort uint32, holdTime, keepalive uint64) *server.BgpServer {
	t.Helper()
	s := server.NewBgpServer(server.LoggerOption(slog.New(slog.DiscardHandler), nil))
	go s.Serve()
	t.Cleanup(func() { _ = s.StopBgp(context.Background(), &api.StopBgpRequest{}) })

	if err := s.StartBgp(context.Background(), &api.StartBgpRequest{
		Global: &api.Global{
			Asn:        65001,
			RouterId:   "192.0.2.1",
			ListenPort: -1,
		},
	}); err != nil {
		t.Fatalf("StartBgp: %v", err)
	}
	if err := s.AddPeer(context.Background(), &api.AddPeerRequest{
		Peer: &api.Peer{
			Conf: &api.PeerConf{
				NeighborAddress: "127.0.0.1",
				PeerAsn:         65002,
			},
			Transport: &api.Transport{
				RemotePort: peerPort,
			},
			Timers: &api.Timers{
				Config: &api.TimersConfig{
					ConnectRetry:      2,
					HoldTime:          holdTime,
					KeepaliveInterval: keepalive,
				},
			},
		},
	}); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	return s
}

func getPeerState(s *server.BgpServer) api.PeerState_SessionState {
	var state api.PeerState_SessionState
	_ = s.ListPeer(context.Background(), &api.ListPeerRequest{}, func(p *api.Peer) {
		state = p.State.SessionState
	})
	return state
}

// RFC 4271 §8.2.2 (OpenSent, Event 19: BGPOpen):
// "...sets the HoldTimer according to the negotiated value (see Section 4.2)."
func TestGoBGPOpenConfirmSilentPeerHangs(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in osrg/gobgp v4.13.0 (86f814a), not reported yet: OpenConfirm never negotiates HoldTime so a silent peer hangs the session forever")
	}

	rawLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	t.Cleanup(func() { _ = wln.Close() })
	port := uint32(rawLn.Addr().(*net.TCPAddr).Port)

	s := startGoBGPWithPeer(t, port, 3, 1)

	conn, err := wln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer conn.Close()
	fc := conn.(*wiretest.FaultConn)

	msg, err := readBGPMessage(conn)
	if err != nil || msg.Header.Type != bgp.BGP_MSG_OPEN {
		t.Fatalf("expected OPEN, got %v err=%v", msg, err)
	}
	if err := writeBGPMessage(conn, makePeerOpen(65002, 3, "192.0.2.2")); err != nil {
		t.Fatalf("write OPEN: %v", err)
	}
	msg, err = readBGPMessage(conn)
	if err != nil || msg.Header.Type != bgp.BGP_MSG_KEEPALIVE {
		t.Fatalf("expected KEEPALIVE, got %v err=%v", msg, err)
	}
	fc.Stall(wiretest.DirOutbound, true)
	defer fc.Stall(wiretest.DirOutbound, false)

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		msg, err = readBGPMessage(conn)
		if err != nil {
			t.Fatalf("GoBGP stuck in %v after 5s with HoldTime=3 (read err: %v)", getPeerState(s), err)
		}
		if msg.Header.Type == bgp.BGP_MSG_NOTIFICATION {
			notif := msg.Body.(*bgp.BGPNotification)
			if notif.ErrorCode != bgp.BGP_ERROR_HOLD_TIMER_EXPIRED {
				t.Fatalf("expected Hold Timer Expired (4/0), got %d/%d", notif.ErrorCode, notif.ErrorSubcode)
			}
			return
		}
	}
}

// RFC 4271 §4.2 / §8.2.2:
// "If the negotiated Hold Time value is zero, then the Hold Timer and
// Keepalive Timer are not started."
func TestGoBGPOpenConfirmReconnectUsesStaleHoldTime(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in osrg/gobgp v4.13.0 (86f814a), not reported yet: OpenConfirm reuses the previous session's stale HoldTime and KeepaliveInterval on reconnect")
	}

	rawLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	t.Cleanup(func() { _ = wln.Close() })
	port := uint32(rawLn.Addr().(*net.TCPAddr).Port)

	s := startGoBGPWithPeer(t, port, 90, 30)

	c1, err := wln.Accept()
	if err != nil {
		t.Fatalf("accept 1: %v", err)
	}
	if _, err := readBGPMessage(c1); err != nil {
		t.Fatalf("read OPEN 1: %v", err)
	}
	if err := writeBGPMessage(c1, makePeerOpen(65002, 3, "192.0.2.2")); err != nil {
		t.Fatalf("write OPEN 1: %v", err)
	}
	if _, err := readBGPMessage(c1); err != nil {
		t.Fatalf("read KA 1: %v", err)
	}
	if err := writeBGPMessage(c1, bgp.NewBGPKeepAliveMessage()); err != nil {
		t.Fatalf("write KA 1: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for getPeerState(s) != api.PeerState_SESSION_STATE_ESTABLISHED {
		if time.Now().After(deadline) {
			t.Fatalf("session 1 never reached ESTABLISHED (got %v)", getPeerState(s))
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = c1.Close()

	c2, err := wln.Accept()
	if err != nil {
		t.Fatalf("accept 2: %v", err)
	}
	defer c2.Close()
	if _, err := readBGPMessage(c2); err != nil {
		t.Fatalf("read OPEN 2: %v", err)
	}
	if err := writeBGPMessage(c2, makePeerOpen(65002, 0, "192.0.2.2")); err != nil {
		t.Fatalf("write OPEN 2: %v", err)
	}
	msg, err := readBGPMessage(c2)
	if err != nil || msg.Header.Type != bgp.BGP_MSG_KEEPALIVE {
		t.Fatalf("expected initial KEEPALIVE on session 2, got %v err=%v", msg, err)
	}

	_ = c2.SetReadDeadline(time.Now().Add(4 * time.Second))
	msg, err = readBGPMessage(c2)
	if err == nil {
		t.Fatalf("with negotiated HoldTime=0 in OpenConfirm, GoBGP unexpectedly sent message type=%d (body=%+v)", msg.Header.Type, msg.Body)
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("expected read timeout (no extra messages in OpenConfirm with HoldTime=0), got %v", err)
	}
}

// RFC 4271 §8.2.2 (OpenConfirm, Event 27: UpdateMsg):
// "...sends the NOTIFICATION message with the Error Code Finite State Machine Error..."
func TestGoBGPOpenConfirmUnexpectedUpdateNoNotification(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in osrg/gobgp v4.13.0 (86f814a), not reported yet: OpenConfirm silently closes TCP on unexpected UPDATE without sending FSM Error NOTIFICATION")
	}

	rawLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wln := wiretest.WrapListener(rawLn, wiretest.StreamFault{})
	t.Cleanup(func() { _ = wln.Close() })
	port := uint32(rawLn.Addr().(*net.TCPAddr).Port)

	_ = startGoBGPWithPeer(t, port, 90, 30)

	conn, err := wln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer conn.Close()

	if _, err := readBGPMessage(conn); err != nil {
		t.Fatalf("read OPEN: %v", err)
	}
	if err := writeBGPMessage(conn, makePeerOpen(65002, 90, "192.0.2.2")); err != nil {
		t.Fatalf("write OPEN: %v", err)
	}
	if _, err := readBGPMessage(conn); err != nil {
		t.Fatalf("read KA: %v", err)
	}
	if err := writeBGPMessage(conn, bgp.NewBGPUpdateMessage(nil, nil, nil)); err != nil {
		t.Fatalf("write UPDATE: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msg, err := readBGPMessage(conn)
	if err != nil {
		t.Fatalf("expected NOTIFICATION (FSM Error, code 5) before close, got read err: %v", err)
	}
	if msg.Header.Type != bgp.BGP_MSG_NOTIFICATION {
		t.Fatalf("expected NOTIFICATION, got type %d", msg.Header.Type)
	}
	notif := msg.Body.(*bgp.BGPNotification)
	if notif.ErrorCode != bgp.BGP_ERROR_FSM_ERROR {
		t.Fatalf("expected FSM Error (5), got %d/%d", notif.ErrorCode, notif.ErrorSubcode)
	}
}

func zapiV6Hello() []byte {
	buf := make([]byte, 19)
	binary.BigEndian.PutUint16(buf[0:2], 19)
	buf[2] = 254
	buf[3] = 6
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint16(buf[8:10], uint16(zebra.Hello))
	buf[10] = uint8(zebra.RouteBGP)
	binary.BigEndian.PutUint32(buf[13:17], 1)
	return buf
}

// Plain fault (permanent deadlock): on a write error while the unbuffered
// outgoing channel is empty, zebra.Client's writer goroutine exits without
// closing outgoing, so every subsequent Send* call deadlocks forever
// (including BgpServer.AddVrf inside mgmtOperation).
func TestGoBGPZebraClientDeadlockAfterWriteError(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in osrg/gobgp v4.13.0 (86f814a), not reported yet: zebra.Client.Send* deadlocks permanently after a write error")
	}

	rawLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = rawLn.Close() })

	var rawSrvConn atomic.Pointer[net.TCPConn]
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, err := rawLn.Accept()
		if err != nil {
			return
		}
		rawSrvConn.Store(c.(*net.TCPConn))
		_, _ = c.Write(zapiV6Hello())
		buf := make([]byte, 256)
		_, _ = c.Read(buf)
	}()

	cli, err := zebra.NewClient(slog.New(slog.DiscardHandler), "tcp", rawLn.Addr().String(), zebra.RouteBGP, 6, zebra.NewSoftware(6, "frr8.2"), 0)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	wg.Wait()
	sc := rawSrvConn.Load()
	_ = sc.SetLinger(0)
	_ = sc.Close()
	time.Sleep(50 * time.Millisecond)
	cli.SendInterfaceAdd()
	time.Sleep(100 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		cli.SendInterfaceAdd()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("zebra.Client.SendInterfaceAdd deadlocked forever after write error")
	}
}

// On handshake EOF/error in zebra.NewClient, close() calls closeChannel on the
// empty unbuffered outgoing channel, leaving the writer goroutine blocked on
// <-outgoing permanently.
func TestGoBGPZebraNewClientLeaksWriterOnHandshakeFailure(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in osrg/gobgp v4.13.0 (86f814a), not reported yet: zebra.NewClient leaks its writer goroutine on handshake failure")
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				buf := make([]byte, 256)
				_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
				_, _ = c.Read(buf)
				_ = c.Close()
			}(c)
		}
	}()

	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	const attempts = 20
	for range attempts {
		_, err := zebra.NewClient(slog.New(slog.DiscardHandler), "tcp", ln.Addr().String(), zebra.RouteBGP, 6, zebra.NewSoftware(6, "frr8.2"), 0)
		if err == nil {
			t.Fatal("expected error from NewClient")
		}
	}

	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	after := runtime.NumGoroutine()
	if after-before >= attempts/2 {
		t.Fatalf("leaked %d writer goroutines across %d failed NewClient calls", after-before, attempts)
	}
}
