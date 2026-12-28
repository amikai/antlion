package wiretest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
)

// Dialer dials connections on a [Net] from a fixed virtual host IP, allocating
// a fresh ephemeral local port on each call. Create one with [Net.Dialer].
//
// Pass [Dialer.Dial] or [Dialer.DialContext] to standard library or third-party
// clients, and pass [Dialer.Addr] to host-level controls such as [Net.Isolate],
// [Net.Hold], [Net.SetPartition], [Net.PartitionHalves], [Net.PartitionBridge],
// [Net.PartitionMajoritiesRing], [Net.SetLinkStreamConfig], and
// [Net.SetLinkPacketConfig].
type Dialer struct {
	net       *Net
	ip        netip.Addr
	localAddr string
}

// Dialer returns a [Dialer] bound to the virtual host IP address host on n.
// Each dial allocates the next free ephemeral port on host and restricts name
// resolution and dialing to host's address family.
//
// host must be a literal, non-unspecified IPv4 or IPv6 address with no port.
// IPv4-mapped IPv6 addresses are unmapped to IPv4 and IPv6 zones are stripped.
// Dialer panics if n is nil or host is invalid or unspecified.
func (n *Net) Dialer(host string) *Dialer {
	if n == nil {
		panic("wiretest: Dialer requires non-nil Net")
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		panic(fmt.Sprintf("wiretest: Dialer requires a valid host IP, got %q", host))
	}
	ip = ip.WithZone("").Unmap()
	if ip.IsUnspecified() {
		panic(fmt.Sprintf("wiretest: Dialer requires a non-unspecified host IP, got %q", host))
	}
	return &Dialer{
		net:       n,
		ip:        ip,
		localAddr: net.JoinHostPort(ip.String(), "0"),
	}
}

// Addr returns the dialer's bound host IP as a fresh [*net.IPAddr]. The
// returned address can be passed directly to host-level [Net] controls such as
// [Net.Isolate], [Net.Rejoin], [Net.Hold], [Net.Release], [Net.SetPartition],
// [Net.PartitionHalves], [Net.PartitionBridge], [Net.PartitionMajoritiesRing],
// [Net.SetLinkStreamConfig], and [Net.SetLinkPacketConfig].
func (d *Dialer) Addr() net.Addr {
	return &net.IPAddr{IP: netIPFromAddr(d.ip)}
}

// Dial connects to address on network from the dialer's host IP with
// [context.Background]. See [Net.DialFromContext] for supported networks and
// waiting behavior.
func (d *Dialer) Dial(network, address string) (net.Conn, error) {
	return d.net.DialFromContext(context.Background(), network, d.localAddr, address)
}

// DialContext connects to address on network from the dialer's host IP with
// ctx. See [Net.DialFromContext] for supported networks and waiting behavior.
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.net.DialFromContext(ctx, network, d.localAddr, address)
}
