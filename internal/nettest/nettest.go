package nettest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"
)

const maxDatagramSocketBuffer = 256 << 10

type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// AllowMaxDatagram raises the OS read and write socket buffers on *net.UDPConn
// so datagrams larger than macOS's 9,216-byte default succeed on loopback.
func AllowMaxDatagram(pc net.PacketConn) net.PacketConn {
	if c, ok := pc.(*net.UDPConn); ok && c != nil {
		_ = c.SetWriteBuffer(maxDatagramSocketBuffer)
		_ = c.SetReadBuffer(maxDatagramSocketBuffer)
	}
	return pc
}

// ListenLoopbackUDP binds an ephemeral UDP PacketConn on IPv4 loopback, falling
// back to IPv6 loopback, and configures socket buffers via AllowMaxDatagram.
func ListenLoopbackUDP(pkg string) net.PacketConn {
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err == nil {
		return AllowMaxDatagram(pc)
	}
	pc6, err6 := net.ListenPacket("udp6", "[::1]:0")
	if err6 == nil {
		return AllowMaxDatagram(pc6)
	}
	panic(fmt.Sprintf("%s: failed to listen on loopback UDP: %v; %v", pkg, err, err6))
}

// ListenLoopbackTCP binds an ephemeral TCP Listener on IPv4 loopback, falling
// back to IPv6 loopback.
func ListenLoopbackTCP(pkg string) net.Listener {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err == nil {
		return ln
	}
	ln6, err6 := net.Listen("tcp6", "[::1]:0")
	if err6 == nil {
		return ln6
	}
	panic(fmt.Sprintf("%s: failed to listen on loopback TCP: %v; %v", pkg, err, err6))
}

// ListenLoopbackDual binds a TCP Listener and a UDP PacketConn on the same
// loopback host:port across up to 16 attempts.
func ListenLoopbackDual(pkg string) (net.PacketConn, net.Listener) {
	var lastErr error
	for range 16 {
		ln := ListenLoopbackTCP(pkg)
		addr := ln.Addr().String()
		network := "udp4"
		if ap, ok := AddrToAddrPort(ln.Addr()); ok && ap.Addr().Is6() {
			network = "udp6"
		}
		pc, err := net.ListenPacket(network, addr)
		if err == nil {
			return AllowMaxDatagram(pc), ln
		}
		_ = ln.Close()
		lastErr = err
	}
	panic(fmt.Sprintf("%s: failed to bind dual UDP+TCP loopback port: %v", pkg, lastErr))
}

// DialableAddr rewrites unspecified bind addresses (0.0.0.0 or ::) to the
// matching loopback address (127.0.0.1 or ::1) and returns "" for nil.
func DialableAddr(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	switch a := addr.(type) {
	case *net.UDPAddr:
		if a == nil {
			return ""
		}
	case *net.TCPAddr:
		if a == nil {
			return ""
		}
	}
	if ap, ok := AddrToAddrPort(addr); ok && ap.Addr().IsUnspecified() {
		host := "::1"
		if ap.Addr().Is4() {
			host = "127.0.0.1"
		}
		return net.JoinHostPort(host, strconv.Itoa(int(ap.Port())))
	}
	return addr.String()
}

// AddrToAddrPort converts addr into an unmapped netip.AddrPort when valid.
func AddrToAddrPort(addr net.Addr) (netip.AddrPort, bool) {
	if addr == nil {
		return netip.AddrPort{}, false
	}
	switch a := addr.(type) {
	case *net.UDPAddr:
		if a != nil {
			if ap := a.AddrPort(); ap.IsValid() {
				return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), true
			}
		}
		return netip.AddrPort{}, false
	case *net.TCPAddr:
		if a != nil {
			if ap := a.AddrPort(); ap.IsValid() {
				return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), true
			}
		}
		return netip.AddrPort{}, false
	}
	ap, err := netip.ParseAddrPort(addr.String())
	if err != nil || !ap.IsValid() {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), true
}

// SleepContext blocks for d or until ctx is done, returning true when d elapses
// while ctx remains active.
func SleepContext(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// ResponseDelay sums base and extra after clamping negative values to 0,
// saturating at math.MaxInt64 on overflow.
func ResponseDelay(base, extra time.Duration) time.Duration {
	a := max(base, 0)
	b := max(extra, 0)
	if a > time.Duration(math.MaxInt64)-b {
		return time.Duration(math.MaxInt64)
	}
	return a + b
}

// NewHTTPTransport returns a cloned *http.Transport with ambient proxy lookup
// disabled, optional TLS configuration and HTTP/2 negotiation enabled, and
// virtual listener DialContext support with net.Dialer fallback on
// errors.ErrUnsupported.
func NewHTTPTransport(ln net.Listener, tlsCfg *tls.Config, forceHTTP2 bool) *http.Transport {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = nil
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg
	}
	if forceHTTP2 {
		tr.ForceAttemptHTTP2 = true
	}
	if dialer, ok := ln.(contextDialer); ok {
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if errors.Is(err, errors.ErrUnsupported) {
				var d net.Dialer
				return d.DialContext(ctx, network, addr)
			}
			return conn, err
		}
	}
	return tr
}
