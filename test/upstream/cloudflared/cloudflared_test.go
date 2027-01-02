// Package cloudflared_test holds wiretest.Net regression tests for cloudflare/cloudflared 2026.12.2.
package cloudflared_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	cfdflow "github.com/cloudflare/cloudflared/flow"
	"github.com/cloudflare/cloudflared/packet"
	v3 "github.com/cloudflare/cloudflared/quic/v3"
	"github.com/rs/zerolog"
)

type slowUDPDialer struct {
	started chan struct{}
	release chan struct{}
	err     error
}

func (d *slowUDPDialer) DialUDP(netip.AddrPort) (net.Conn, error) {
	close(d.started)
	<-d.release
	return nil, d.err
}

type udpPacketQuicConn struct {
	ctx  context.Context
	pc   net.PacketConn
	peer net.Addr
}

func (u *udpPacketQuicConn) Context() context.Context { return u.ctx }
func (u *udpPacketQuicConn) SendDatagram(p []byte) error {
	_, err := u.pc.WriteTo(p, u.peer)
	return err
}
func (u *udpPacketQuicConn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	stop := context.AfterFunc(ctx, func() {
		_ = u.pc.SetReadDeadline(time.Now())
	})
	defer stop()
	buf := make([]byte, 2048)
	n, _, err := u.pc.ReadFrom(buf)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return bytes.Clone(buf[:n]), nil
}

type noopV3Metrics struct{}

func (noopV3Metrics) IncrementFlows(uint8)                       {}
func (noopV3Metrics) DecrementFlows(uint8)                       {}
func (noopV3Metrics) FailedFlow(uint8)                           {}
func (noopV3Metrics) MigrateFlow(uint8)                          {}
func (noopV3Metrics) RetryFlowResponse(uint8)                    {}
func (noopV3Metrics) DroppedUDPDatagram(uint8, v3.DroppedReason) {}
func (noopV3Metrics) DroppedICMPPackets(uint8, v3.DroppedReason) {}
func (noopV3Metrics) UnsupportedRemoteCommand(uint8, string)     {}
func (noopV3Metrics) IncrementICMPRequest(uint8, packet.ICMP)    {}
func (noopV3Metrics) IncrementICMPReply(uint8, packet.ICMP)      {}

func stackContains(needle string) bool {
	buf := make([]byte, 128<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return bytes.Contains(buf[:n], []byte(needle))
		}
		buf = make([]byte, len(buf)*2)
	}
}

// Plain fault (quic/v3/muxer.go:152-164 in 2026.12.2 / 73fc76df):
// pollDatagrams sends on the 16-slot c.datagrams channel at line 160 without
// selecting on ctx.Done(). When Serve exits while c.datagrams is full (e.g.,
// RegisterSession holds s.mutex.Lock() across originDialer.DialUDP while Serve
// blocks in GetSession and a 32-datagram burst arrives over wiretest.Net),
// pollDatagrams leaks permanently even after readCtx and the connection close.
func TestDatagramV3PollDatagramsGoroutineLeak(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in cloudflare/cloudflared 2026.12.2 (https://github.com/cloudflare/cloudflared/issues/1870): quic/v3 datagramConn.pollDatagrams leaks permanently when Serve exits with full datagrams buffer")
	}

	plan := explore.MustPlan(explore.Step{Site: "serve:disconnect", At: 1, Action: "cancel"})
	explore.Replay(t, plan, func(x *explore.T) {
		vnet := wiretest.NewNet(13)
		x.Cleanup(func() { _ = vnet.Close() })
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 1 * time.Millisecond,
			MaxDelay: 3 * time.Millisecond,
		})

		srv := vnet.NewHost("10.0.1.1")
		cli := vnet.NewHost("10.0.2.1")
		srvPC := srv.MustListenPacket("udp", "10.0.1.1:7844")
		cliPC := cli.MustListenPacket("udp", "10.0.2.1:5000")
		x.Cleanup(func() { _ = srvPC.Close(); _ = cliPC.Close() })

		connCtx, connCancel := context.WithCancel(context.Background())
		x.Cleanup(connCancel)
		qc := &udpPacketQuicConn{
			ctx:  connCtx,
			pc:   cliPC,
			peer: &net.UDPAddr{IP: net.IPv4(10, 0, 1, 1), Port: 7844},
		}

		dialStarted := make(chan struct{})
		releaseDial := make(chan struct{})
		dialer := &slowUDPDialer{
			started: dialStarted,
			release: releaseDial,
			err:     errors.New("origin unreachable"),
		}
		log := zerolog.Nop()
		sm := v3.NewSessionManager(noopV3Metrics{}, &log, dialer, cfdflow.NewLimiter(10))
		dc := v3.NewDatagramConn(qc, sm, nil, 0, noopV3Metrics{}, &log)

		serveCtx, serveCancel := context.WithCancel(context.Background())
		x.Cleanup(serveCancel)
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- dc.Serve(serveCtx)
		}()

		reqID, err := v3.RequestIDFromSlice([]byte{0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})
		if err != nil {
			x.Fatalf("request id: %v", err)
		}
		reg := &v3.UDPSessionRegistrationDatagram{
			RequestID: reqID,
			Dest:      netip.MustParseAddrPort("10.0.3.1:53"),
		}
		regBytes, err := reg.MarshalBinary()
		if err != nil {
			x.Fatalf("marshal registration: %v", err)
		}
		cliAddr := &net.UDPAddr{IP: net.IPv4(10, 0, 2, 1), Port: 5000}
		if _, err := srvPC.WriteTo(regBytes, cliAddr); err != nil {
			x.Fatalf("write reg: %v", err)
		}

		select {
		case <-dialStarted:
		case <-time.After(2 * time.Second):
			x.Fatalf("timed out waiting for RegisterSession to call DialUDP")
		}

		// Deliver a 32-datagram burst over wiretest.Net (matching quic-go's 32-slot queue).
		dgram := make([]byte, 1+16+4)
		dgram[0] = byte(v3.UDPSessionPayloadType)
		dgram[1] = 0xbb
		binary.BigEndian.PutUint32(dgram[17:], 0xdeadbeef)
		for range 32 {
			if _, err := srvPC.WriteTo(dgram, cliAddr); err != nil {
				x.Fatalf("write datagram: %v", err)
			}
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && vnet.PacketStats().Delivered < 33 {
			time.Sleep(5 * time.Millisecond)
		}
		if got := vnet.PacketStats().Delivered; got < 33 {
			x.Fatalf("expected 33 delivered datagrams, got %d", got)
		}
		time.Sleep(50 * time.Millisecond)

		if x.Point("serve:disconnect", "cancel") == "cancel" {
			serveCancel()
			close(releaseDial)
		}

		select {
		case <-serveDone:
		case <-time.After(2 * time.Second):
			x.Fatalf("Serve did not return after cancel")
		}

		connCancel()
		_ = cliPC.Close()
		time.Sleep(100 * time.Millisecond)

		if stackContains("quic/v3.(*datagramConn).pollDatagrams") {
			x.Fatalf("datagramConn.pollDatagrams goroutine leaked after Serve returned and readCtx canceled")
		}
	}, explore.WithRealTime())
}
