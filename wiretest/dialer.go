package wiretest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"time"
)

// Dialer dials connections on a [Net] from a fixed virtual host IP, allocating
// a fresh ephemeral local port on each call. Create one with [Net.Dialer], and
// optionally derive a copy with a per-dial timeout using [Dialer.WithTimeout].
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
	timeout   time.Duration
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

// WithTimeout returns a copy of d that bounds each [Dialer.Dial] and
// [Dialer.DialContext] call by timeout, leaving d unchanged. Like
// [net.Dialer.Timeout], the timeout applies only while establishing the
// connection, not to reads or writes afterward. When [Dialer.DialContext]
// receives a ctx with an earlier deadline, that earlier deadline takes
// precedence.
//
// A zero timeout disables the dialer-level timeout. WithTimeout panics if d is
// nil or timeout is negative.
func (d *Dialer) WithTimeout(timeout time.Duration) *Dialer {
	if d == nil {
		panic("wiretest: WithTimeout requires non-nil Dialer")
	}
	if timeout < 0 {
		panic("wiretest: negative dial timeout")
	}
	cp := *d
	cp.timeout = timeout
	return &cp
}

// Timeout returns the per-dial timeout configured by [Dialer.WithTimeout], or
// zero if d has no dialer-level timeout.
func (d *Dialer) Timeout() time.Duration {
	return d.timeout
}

// Dial connects to address on network from the dialer's host IP with
// [context.Background], bounded by [Dialer.Timeout] when non-zero. See
// [Net.DialFromContext] for supported networks and waiting behavior.
func (d *Dialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

// DialContext connects to address on network from the dialer's host IP with
// ctx. When [Dialer.Timeout] is non-zero, the dial is additionally bounded by
// that timeout, honoring whichever deadline expires first. See
// [Net.DialFromContext] for supported networks and waiting behavior.
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	if d.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.timeout)
		defer cancel()
	}
	return d.net.DialFromContext(ctx, network, d.localAddr, address)
}
