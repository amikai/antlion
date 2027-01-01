package dtls_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/pion/dtls/v4"
	"github.com/pion/dtls/v4/pkg/crypto/selfsign"
	"github.com/pion/dtls/v4/pkg/protocol"
)

type memSessionStore struct {
	mu sync.Mutex
	m  map[string]dtls.Session
}

func newMemSessionStore() *memSessionStore {
	return &memSessionStore{m: make(map[string]dtls.Session)}
}

func (s *memSessionStore) Set(key []byte, session dtls.Session) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[string(key)] = session
	return nil
}

func (s *memSessionStore) Get(key []byte) (dtls.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[string(key)], nil
}

func (s *memSessionStore) Del(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, string(key))
	return nil
}

func mustSelfSigned(t *testing.T) tls.Certificate {
	t.Helper()
	cert, err := selfsign.GenerateSelfSigned()
	if err != nil {
		t.Fatalf("GenerateSelfSigned: %v", err)
	}
	return cert
}

// RFC 6347 Section 4.2.4:
// "In addition, for at least twice the default MSL defined for [TCP], when in
// the FINISHED state, the node that transmits the last flight (the server in
// an ordinary handshake or the client in a resumed handshake) MUST respond to
// a retransmit of the peer's last flight with a retransmit of the last flight.
// This avoids deadlock conditions if the last flight gets lost."
func TestPionDTLS12ResumeRetransmitsFlight5b(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in pion/dtls v4.0.5 (https://github.com/pion/dtls/issues/1330): DTLS 1.2 client never retransmits Flight 5b in a resumed handshake")
	}

	cert := mustSelfSigned(t)
	cliStore := newMemSessionStore()
	srvStore := newMemSessionStore()

	baseOpts := func() ([]dtls.ClientOption, []dtls.ServerOption) {
		return []dtls.ClientOption{
			dtls.WithMinVersion(protocol.Version1_2),
			dtls.WithMaxVersion(protocol.Version1_2),
			dtls.WithInsecureSkipVerify(true),
			dtls.WithFlightInterval(100 * time.Millisecond),
			dtls.WithDisableRetransmitBackoff(true),
			dtls.WithSessionStore(cliStore),
		}, []dtls.ServerOption{
			dtls.WithCertificates(cert),
			dtls.WithMinVersion(protocol.Version1_2),
			dtls.WithMaxVersion(protocol.Version1_2),
			dtls.WithFlightInterval(100 * time.Millisecond),
			dtls.WithDisableRetransmitBackoff(true),
			dtls.WithSessionStore(srvStore),
		}
	}

	// Perform an initial full DTLS 1.2 handshake to populate both session stores.
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srvPC := vnet.MustListenPacket("udp", "10.0.0.1:4433")
		cliPC := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		cliOpts, srvOpts := baseOpts()
		srv, err := dtls.Server(srvPC, cliPC.LocalAddr(), srvOpts...)
		if err != nil {
			t.Errorf("dtls.Server: %v", err)
			return
		}
		defer srv.Close()
		cli, err := dtls.Client(cliPC, srvPC.LocalAddr(), cliOpts...)
		if err != nil {
			t.Errorf("dtls.Client: %v", err)
			return
		}
		defer cli.Close()
		done := make(chan error, 1)
		go func() { done <- srv.Handshake() }()
		if err := cli.Handshake(); err != nil {
			t.Errorf("seed cli.Handshake: %v", err)
			return
		}
		if err := <-done; err != nil {
			t.Errorf("seed srv.Handshake: %v", err)
			return
		}
	})

	// Resume the session and drop the client's final flight (Flight 5b: CCS + Finished) once.
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		var cliToSrv, srvToCli int
		vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			if info.From.Addr().String() == "10.0.0.2" {
				cliToSrv++
				if cliToSrv == 3 {
					return wiretest.PacketAction{}.Drop()
				}
			} else {
				srvToCli++
			}
			return wiretest.PacketAction{}
		})

		srvPC := vnet.MustListenPacket("udp", "10.0.0.1:4433")
		cliPC := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		cliOpts, srvOpts := baseOpts()
		srv, err := dtls.Server(srvPC, cliPC.LocalAddr(), srvOpts...)
		if err != nil {
			t.Errorf("dtls.Server: %v", err)
			return
		}
		defer srv.Close()
		cli, err := dtls.Client(cliPC, srvPC.LocalAddr(), cliOpts...)
		if err != nil {
			t.Errorf("dtls.Client: %v", err)
			return
		}
		defer cli.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		srvErr := make(chan error, 1)
		go func() { srvErr <- srv.HandshakeContext(ctx) }()
		if err := cli.HandshakeContext(ctx); err != nil {
			t.Errorf("cli.HandshakeContext: %v", err)
			return
		}
		if err := <-srvErr; err != nil {
			t.Errorf("server resumed handshake failed after Flight 5b dropped once (cliToSrv=%d srvToCli=%d): %v", cliToSrv, srvToCli, err)
		}
	})
}

type yieldingPacketConn struct {
	net.PacketConn
	yield atomic.Bool
}

func (y *yieldingPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if y.yield.Load() {
		// Deterministically yields inside synctest so context.AfterFunc runs
		// before WriteTo completes (the same race triggers on raw *net.UDPConn).
		time.Sleep(time.Millisecond)
	}
	return y.PacketConn.WriteTo(p, addr)
}

// net.Conn.SetWriteDeadline (Go stdlib net/net.go):
// "After a deadline has been exceeded, the connection can be refreshed by
// setting a deadline in the future."
// "A zero value for t means Write will not time out."
//
// In DTLS 1.3, Conn.contextWithClose attaches c.writeDeadline to every
// writeDatagram call, including background FSM writes (sendACK and
// post-handshake retransmits). When c.writeDeadline expires and a peer sends
// KeyUpdate, the ACK write fails with context.DeadlineExceeded and terminates
// fsm13, leaving Write and UpdateKeys returning ErrConnClosed even after
// clearing the deadline while Read keeps working.
func TestPionDTLS13WriteDeadlineDoesNotKillPostHandshakeFSM(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in pion/dtls v4.0.5 (https://github.com/pion/dtls/issues/1329): expired SetWriteDeadline kills DTLS 1.3 post-handshake fsm13 via contextWithClose")
	}

	cert := mustSelfSigned(t)
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		srvPC := vnet.MustListenPacket("udp", "10.0.0.1:4433")
		rawCliPC := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		cliPC := &yieldingPacketConn{PacketConn: rawCliPC}
		cliPC.yield.Store(true)
		defer cliPC.yield.Store(false)

		srv, err := dtls.Server(srvPC, cliPC.LocalAddr(),
			dtls.WithCertificates(cert),
			dtls.WithMinVersion(protocol.Version1_3),
			dtls.WithMaxVersion(protocol.Version1_3),
			dtls.WithFlightInterval(100*time.Millisecond),
			dtls.WithDisableRetransmitBackoff(true),
		)
		if err != nil {
			t.Errorf("dtls.Server: %v", err)
			return
		}
		defer srv.Close()
		cli, err := dtls.Client(cliPC, srvPC.LocalAddr(),
			dtls.WithMinVersion(protocol.Version1_3),
			dtls.WithMaxVersion(protocol.Version1_3),
			dtls.WithInsecureSkipVerify(true),
			dtls.WithFlightInterval(100*time.Millisecond),
			dtls.WithDisableRetransmitBackoff(true),
		)
		if err != nil {
			t.Errorf("dtls.Client: %v", err)
			return
		}
		defer cli.Close()

		srvErr := make(chan error, 1)
		go func() { srvErr <- srv.Handshake() }()
		if err := cli.Handshake(); err != nil {
			t.Errorf("cli.Handshake: %v", err)
			return
		}
		if err := <-srvErr; err != nil {
			t.Errorf("srv.Handshake: %v", err)
			return
		}
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()

		if err := cli.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
			t.Errorf("cli.SetWriteDeadline: %v", err)
			return
		}

		updErr := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			updErr <- srv.UpdateKeys(ctx, dtls.KeyUpdateOptions{RequestPeerUpdate: false})
		}()

		time.Sleep(600 * time.Millisecond)
		synctest.Wait()
		if err := <-updErr; err != nil {
			t.Errorf("srv.UpdateKeys failed while client write deadline was expired: %v", err)
		}

		if err := cli.SetWriteDeadline(time.Time{}); err != nil {
			t.Errorf("clear cli.SetWriteDeadline: %v", err)
			return
		}
		if _, err := cli.Write([]byte("after-clear")); err != nil {
			t.Errorf("cli.Write failed after clearing write deadline: %v", err)
			return
		}

		_ = srv.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 32)
		n, err := srv.Read(buf)
		if err != nil || !bytes.Equal(buf[:n], []byte("after-clear")) {
			t.Errorf("srv.Read: n=%d data=%q err=%v", n, buf[:n], err)
		}
	})
}
