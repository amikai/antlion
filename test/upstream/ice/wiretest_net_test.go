package ice_test

import (
	"context"
	"net"

	"github.com/amikai/antlion/wiretest"
	"github.com/pion/transport/v5"
)

// wiretestNet adapts a *wiretest.Host to pion's transport.Net interface so
// pion/ice Agents run all UDP traffic through wiretest.Net.
type wiretestNet struct {
	host *wiretest.Host
	ips  []net.IP
}

func newWiretestNet(host *wiretest.Host, ips ...string) *wiretestNet {
	parsed := make([]net.IP, len(ips))
	for i, s := range ips {
		parsed[i] = net.ParseIP(s)
	}
	return &wiretestNet{host: host, ips: parsed}
}

func (n *wiretestNet) ListenPacket(network, address string) (net.PacketConn, error) {
	return n.host.ListenPacket(network, address)
}

func (n *wiretestNet) ListenUDP(network string, locAddr *net.UDPAddr) (transport.UDPConn, error) {
	addr := ":0"
	if locAddr != nil {
		addr = locAddr.String()
	}
	ep, err := n.host.ListenPacket(network, addr)
	if err != nil {
		return nil, err
	}
	return &wiretestUDPConn{PacketEndpoint: ep}, nil
}

func (n *wiretestNet) ListenTCP(string, *net.TCPAddr) (transport.TCPListener, error) {
	return nil, transport.ErrNotSupported
}

func (n *wiretestNet) Dial(network, address string) (net.Conn, error) {
	return n.host.Dial(network, address)
}

func (n *wiretestNet) DialUDP(string, *net.UDPAddr, *net.UDPAddr) (transport.UDPConn, error) {
	return nil, transport.ErrNotSupported
}

func (n *wiretestNet) DialTCP(string, *net.TCPAddr, *net.TCPAddr) (transport.TCPConn, error) {
	return nil, transport.ErrNotSupported
}

func (n *wiretestNet) ResolveIPAddr(_, address string) (*net.IPAddr, error) {
	return net.ResolveIPAddr("ip", address)
}

func (n *wiretestNet) ResolveUDPAddr(network, address string) (*net.UDPAddr, error) {
	return net.ResolveUDPAddr(network, address)
}

func (n *wiretestNet) ResolveTCPAddr(network, address string) (*net.TCPAddr, error) {
	return net.ResolveTCPAddr(network, address)
}

func (n *wiretestNet) Interfaces() ([]*transport.Interface, error) {
	ifaces := make([]*transport.Interface, len(n.ips))
	for i, ip := range n.ips {
		ifc := transport.NewInterface(net.Interface{
			Index: i + 1,
			MTU:   1500,
			Name:  "wt0",
			Flags: net.FlagUp,
		})
		ifc.AddAddress(&net.IPNet{IP: ip, Mask: net.CIDRMask(24, 32)})
		ifaces[i] = ifc
	}
	return ifaces, nil
}

func (n *wiretestNet) InterfaceByIndex(index int) (*transport.Interface, error) {
	ifaces, err := n.Interfaces()
	if err != nil {
		return nil, err
	}
	for _, ifc := range ifaces {
		if ifc.Index == index {
			return ifc, nil
		}
	}
	return nil, transport.ErrInterfaceNotFound
}

func (n *wiretestNet) InterfaceByName(name string) (*transport.Interface, error) {
	ifaces, err := n.Interfaces()
	if err != nil {
		return nil, err
	}
	for _, ifc := range ifaces {
		if ifc.Name == name {
			return ifc, nil
		}
	}
	return nil, transport.ErrInterfaceNotFound
}

func (n *wiretestNet) CreateDialer(*net.Dialer) transport.Dialer {
	return wiretestDialer{host: n.host}
}

func (n *wiretestNet) CreateListenConfig(*net.ListenConfig) transport.ListenConfig {
	return wiretestListenConfig{host: n.host}
}

type wiretestDialer struct{ host *wiretest.Host }

func (d wiretestDialer) Dial(network, address string) (net.Conn, error) {
	return d.host.Dial(network, address)
}

type wiretestListenConfig struct{ host *wiretest.Host }

func (c wiretestListenConfig) Listen(_ context.Context, network, address string) (net.Listener, error) {
	return c.host.Listen(network, address)
}

func (c wiretestListenConfig) ListenPacket(_ context.Context, network, address string) (net.PacketConn, error) {
	return c.host.ListenPacket(network, address)
}

type wiretestUDPConn struct {
	*wiretest.PacketEndpoint
}

func (c *wiretestUDPConn) SetReadBuffer(int) error  { return nil }
func (c *wiretestUDPConn) SetWriteBuffer(int) error { return nil }

func (c *wiretestUDPConn) ReadFromUDP(b []byte) (int, *net.UDPAddr, error) {
	n, addr, err := c.ReadFrom(b)
	if addr == nil {
		return n, nil, err
	}
	return n, addr.(*net.UDPAddr), err
}

func (c *wiretestUDPConn) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	return c.WriteTo(b, addr)
}

func (c *wiretestUDPConn) ReadMsgUDP(_, _ []byte) (int, int, int, *net.UDPAddr, error) {
	return 0, 0, 0, nil, transport.ErrNotSupported
}

func (c *wiretestUDPConn) WriteMsgUDP(_, _ []byte, _ *net.UDPAddr) (int, int, error) {
	return 0, 0, transport.ErrNotSupported
}
