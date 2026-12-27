package radiustest

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/amikai/testkit/internal/nettest"
)

const readBufferSize = 65536

func listenLoopbackUDP() net.PacketConn {
	return nettest.ListenLoopbackUDP("radiustest")
}

func listenLoopbackTCP() net.Listener {
	return nettest.ListenLoopbackTCP("radiustest")
}

func dialableAddr(addr net.Addr) string {
	return nettest.DialableAddr(addr)
}

func addrToAddrPort(addr net.Addr) (netip.AddrPort, bool) {
	return nettest.AddrToAddrPort(addr)
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	return nettest.SleepContext(ctx, d)
}

func radiusResponseDelay(ex *Exchange, serverDelay time.Duration) time.Duration {
	return nettest.ResponseDelay(serverDelay, ex.Delay)
}
