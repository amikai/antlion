package syslogtest

import (
	"net"

	"github.com/amikai/antlion/internal/nettest"
)

const readBufferSize = 65536

func formatRemoteAddr(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	if ap, ok := nettest.AddrToAddrPort(addr); ok {
		return ap.String()
	}
	return addr.String()
}
