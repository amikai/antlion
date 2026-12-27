package snmptest

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/amikai/testkit/internal/nettest"
)

const readBufferSize = 65536

// ErrClosed is returned by [TrapReceiver.WaitFor] and [Agent.WaitForRequest]
// when the server is closed before a matching packet arrives. The returned
// error also matches [net.ErrClosed].
var ErrClosed = errors.New("snmptest: server closed")

func newUSMProcessor() *usmProcessor {
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err == nil {
		return newUSMProcessorWithSeed(binary.BigEndian.Uint64(seed[:]))
	}
	return newUSMProcessorWithSeed(1)
}

func listenLoopbackUDP() net.PacketConn {
	return nettest.ListenLoopbackUDP("snmptest")
}

func allowMaxDatagram(conn net.PacketConn) net.PacketConn {
	return nettest.AllowMaxDatagram(conn)
}

func dialableAddr(addr net.Addr) string {
	return nettest.DialableAddr(addr)
}

func addrToAddrPort(addr net.Addr) (netip.AddrPort, bool) {
	return nettest.AddrToAddrPort(addr)
}

func splitHost(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}
	return host
}

func splitPort(addr string) uint16 {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return 0
	}
	p, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return 0
	}
	return uint16(p)
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	return nettest.SleepContext(ctx, d)
}

func responseDelay(base, extra time.Duration) time.Duration {
	return nettest.ResponseDelay(base, extra)
}
