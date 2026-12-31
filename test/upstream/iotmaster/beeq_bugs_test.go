package iotmaster_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/wrap"

	"github.com/god-jason/iot-master/pkg/beeq"
)

func buildMQTTConnect(clientID, username, password string, cleanSession bool) []byte {
	var body bytes.Buffer
	// Protocol Name "MQTT"
	body.Write([]byte{0x00, 0x04, 'M', 'Q', 'T', 'T'})
	// Protocol Level 4 (MQTT 3.1.1)
	body.WriteByte(0x04)
	// Connect Flags
	var flags byte
	if cleanSession {
		flags |= 0x02
	}
	if username != "" {
		flags |= 0x80
	}
	if password != "" {
		flags |= 0x40
	}
	body.WriteByte(flags)
	// Keep Alive = 60s
	body.Write([]byte{0x00, 0x3C})
	// ClientID
	writeMQTTString(&body, clientID)
	if username != "" {
		writeMQTTString(&body, username)
	}
	if password != "" {
		writeMQTTString(&body, password)
	}
	pkt := &beeq.Packet{
		FixedHeader: beeq.CMD_CONNECT << 4,
		Payload:     body.Bytes(),
	}
	return pkt.Build()
}

func writeMQTTString(b *bytes.Buffer, s string) {
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(s)))
	b.Write(lenBuf[:])
	b.WriteString(s)
}

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startBeeQServer(t *testing.T, opts beeq.Options, handler beeq.BrokerHandler) (*beeq.Server, string, func()) {
	t.Helper()
	addr := reserveFreeLoopbackAddr(t)
	srv := beeq.NewServer(opts, handler)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Listen("tcp://" + addr)
	}()

	// Wait until gnet has completed OnBoot and its event loop is actively processing traffic
	// (sending an unauthenticated PINGREQ causes handleHandshake to close the probe conn,
	// without invoking OnAuth or touching the blacklist).
	deadline := time.Now().Add(3 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.SetDeadline(time.Now().Add(200 * time.Millisecond))
			_, _ = c.Write([]byte{0xC0, 0x00})
			var tmp [1]byte
			_, rerr := c.Read(tmp[:])
			_ = c.Close()
			if rerr == io.EOF {
				break
			}
		}
		select {
		case lerr := <-errCh:
			t.Fatalf("beeq.Server.Listen exited early: %v", lerr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("beeq.Server did not start listening on %s", addr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cleanup := func() {
		srv.Close()
		select {
		case <-errCh:
		case <-time.After(2 * time.Second):
		}
	}
	return srv, addr, cleanup
}

// Bug 5: beeq.Server.handleHandshake immediately returns gnet.Close when a valid
// MQTT CONNECT packet arrives fragmented across TCP segments (ReadPacket returns nil).
func TestBeeQFragmentedConnectClosesConnection(t *testing.T) {
	skipUpstreamBug(t, "beeq closes TCP connection when CONNECT arrives fragmented across segments")

	opts := beeq.DefaultOptions()
	opts.Multicore = false
	opts.EnableTicker = false
	_, addr, cleanup := startBeeQServer(t, opts, &beeq.DefaultHandler{})
	defer cleanup()

	rawConn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawConn.Close()

	// Wrap client TCP conn with wrap.Conn to fragment outbound writes
	// into 5-byte TCP segments separated by 30ms.
	faultConn := wrap.WrapConn(rawConn, wrap.StreamFault{
		MaxSegment: 5,
		Delay:      30 * time.Millisecond,
		Direction:  wiretest.DirOutbound,
		Seed:       1,
	})

	connectBytes := buildMQTTConnect("dev-frag-1", "model-1", "secret", true)
	if _, err := faultConn.Write(connectBytes); err != nil {
		t.Fatalf("write fragmented CONNECT failed (server closed mid-handshake): %v", err)
	}

	_ = rawConn.SetReadDeadline(time.Now().Add(time.Second))
	resp := make([]byte, 4)
	n, err := io.ReadFull(rawConn, resp)
	if err != nil {
		t.Fatalf("expected 4-byte CONNACK after fragmented CONNECT, got n=%d err=%v", n, err)
	}
	if resp[0] != 0x20 || resp[1] != 0x02 || resp[3] != 0x00 {
		t.Fatalf("unexpected CONNACK bytes: %x", resp)
	}
}

// Bug 6: When a client reconnects with the same ClientID before the old TCP
// connection closes (half-open connection / session takeover):
//  1. handleHandshake does not close the previous session (violating MQTT 3.1.1 §3.1.4-2).
//  2. When CleanSession=true and the stale old connection later closes, OnClose
//     unconditionally executes s.sessions.Delete(session.ClientID), evicting the
//     NEW active session so Server.GetSession and Server.Publish fail permanently.
func TestBeeQReconnectOldCloseEvictsNewSession(t *testing.T) {
	skipUpstreamBug(t, "beeq duplicate ClientID reconnect leaves old conn open and old OnClose deletes new live session")

	opts := beeq.DefaultOptions()
	opts.Multicore = false
	opts.EnableTicker = false
	opts.CleanSession = true
	srv, addr, cleanup := startBeeQServer(t, opts, &beeq.DefaultHandler{})
	defer cleanup()

	dialAndConnect := func(clientID string) net.Conn {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		if _, err := c.Write(buildMQTTConnect(clientID, "m1", "pw", true)); err != nil {
			t.Fatalf("write CONNECT: %v", err)
		}
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		ack := make([]byte, 4)
		if _, err := io.ReadFull(c, ack); err != nil {
			t.Fatalf("read CONNACK: %v", err)
		}
		if ack[0] != 0x20 || ack[3] != 0x00 {
			t.Fatalf("bad CONNACK: %x", ack)
		}
		return c
	}

	// 1. Old connection A connects as "dev-1".
	connA := dialAndConnect("dev-1")
	defer connA.Close()

	// 2. Client reconnects on new TCP connection B with the same ClientID "dev-1"
	//    while old connection A is still half-open.
	connB := dialAndConnect("dev-1")
	defer connB.Close()

	// 3. Old connection A finally closes (TCP timeout/FIN/RST).
	_ = connA.Close()

	// Give gnet event loop time to run OnClose for connA.
	time.Sleep(100 * time.Millisecond)

	// Verify connection B is still alive via PINGREQ -> PINGRESP.
	_ = connB.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := connB.Write([]byte{0xC0, 0x00}); err != nil {
		t.Fatalf("connB PINGREQ write failed: %v", err)
	}
	pong := make([]byte, 2)
	if _, err := io.ReadFull(connB, pong); err != nil || pong[0] != 0xD0 || pong[1] != 0x00 {
		t.Fatalf("connB should still be alive (PINGRESP), got %x err=%v", pong, err)
	}

	// Yet OnClose(connA) evicted connB's session from s.sessions!
	if _, ok := srv.GetSession("dev-1"); !ok {
		t.Errorf("active reconnected session \"dev-1\" was evicted from Server.sessions when old connection closed")
	}
	if ok := srv.Publish("dev-1", "$thing/dev-1/property/set", []byte(`{"id":"1"}`), 1); !ok {
		t.Errorf("Server.Publish(\"dev-1\", ...) returned false for live reconnected client")
	}
}
