package ntptest

import (
	"net"
	"net/netip"
	"time"

	"github.com/amikai/testkit/internal/nettest"
)

const readBufferSize = 65536

// Time converts ts to a UTC [time.Time] by unwrapping the 32-bit NTP era into
// [-2^31, +2^31) seconds of pivot (or [time.Now] if pivot is zero) using the
// full 64-bit 32.32 fixed-point difference. A zero [Timestamp] converts to the
// zero [time.Time].
func (ts Timestamp) Time(pivot time.Time) time.Time {
	if ts == 0 {
		return time.Time{}
	}
	if pivot.IsZero() {
		pivot = time.Now()
	}
	return ts.timeAt(pivot)
}

func addrToAddrPort(addr net.Addr) (netip.AddrPort, bool) {
	return nettest.AddrToAddrPort(addr)
}
