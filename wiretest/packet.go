package wiretest

import (
	"context"
	"errors"
	"net"
	"os"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest/internal/core"
)

const queueCap = 64

var (
	_ net.PacketConn = (*PacketConn)(nil)
	_ net.Conn       = (*PacketConn)(nil)
)

type datagram struct {
	data []byte
	from *net.UDPAddr
}

// PacketConn is a point-to-point in-memory datagram endpoint implementing
// [net.PacketConn] and [net.Conn], compatible with [testing/synctest]. Each
// endpoint buffers up to 64 datagrams before peer writes block. Writes to a
// closed peer succeed silently returning (len(p), nil).
type PacketConn struct {
	mu                  *lock.Mutex
	localAddr           *net.UDPAddr
	peer                *PacketConn
	closedCh            chan struct{}
	closed              bool
	queue               core.PacketQueue[datagram]
	readable, writable  chan struct{}
	readDeadline        time.Time
	writeDeadline       time.Time
	readWake, writeWake chan struct{}
}

// NewPacketPair returns a connected pair of in-memory loopback UDP endpoints
// bound to srvPort and cliPort. Panics if either port is outside [0, 65535].
func NewPacketPair(srvPort, cliPort int) (srv, cli *PacketConn) {
	if srvPort < 0 || srvPort > 65535 || cliPort < 0 || cliPort > 65535 {
		panic("wiretest: NewPacketPair port out of range [0, 65535]")
	}
	return NewPacketPairWithAddrs(
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: srvPort},
		&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1).To4(), Port: cliPort},
	)
}

// NewPacketPairWithAddrs returns a connected pair of in-memory UDP endpoints
// with explicit local addresses. Panics if either address is nil or has a port
// outside [0, 65535].
func NewPacketPairWithAddrs(srvAddr, cliAddr *net.UDPAddr) (srv, cli *PacketConn) {
	if srvAddr == nil || cliAddr == nil {
		panic("wiretest: NewPacketPairWithAddrs requires non-nil addresses")
	}
	if srvAddr.Port < 0 || srvAddr.Port > 65535 || cliAddr.Port < 0 || cliAddr.Port > 65535 {
		panic("wiretest: NewPacketPairWithAddrs port out of range [0, 65535]")
	}
	mu := &lock.Mutex{}
	newEnd := func(addr *net.UDPAddr) *PacketConn {
		pc := &PacketConn{
			mu:        mu,
			localAddr: cloneUDPAddr(addr),
			closedCh:  make(chan struct{}),
			readable:  make(chan struct{}),
			writable:  make(chan struct{}),
			readWake:  make(chan struct{}),
			writeWake: make(chan struct{}),
		}
		pc.queue.Init(queueCap)
		return pc
	}
	srv, cli = newEnd(srvAddr), newEnd(cliAddr)
	srv.peer, cli.peer = cli, srv
	return srv, cli
}

// Read reads the next queued datagram into b.
func (c *PacketConn) Read(b []byte) (int, error) { n, _, err := c.ReadFrom(b); return n, err }

// Write queues b as a single datagram to the paired endpoint.
func (c *PacketConn) Write(b []byte) (int, error) { return c.WriteTo(b, c.peer.localAddr) }

// LocalAddr returns the endpoint's local UDP address.
func (c *PacketConn) LocalAddr() net.Addr { return cloneUDPAddr(c.localAddr) }

// RemoteAddr returns the paired peer's UDP address.
func (c *PacketConn) RemoteAddr() net.Addr { return cloneUDPAddr(c.peer.localAddr) }

// DialContext rejects dial requests on a point-to-point [PacketConn] with a
// [*net.OpError] that does not wrap [errors.ErrUnsupported], preventing callers
// from falling back to OS sockets. Use the paired [PacketConn] from
// [NewPacketPair] or [Net.ListenPacket] when DialContext is needed. Panics if
// ctx is nil.
func (c *PacketConn) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	dialNet := "udp"
	if network != "" {
		dialNet = network
	}
	return nil, &net.OpError{
		Op:     "dial",
		Net:    dialNet,
		Source: cloneUDPAddr(c.localAddr),
		Err:    errors.New("wiretest: PacketConn is a point-to-point pair (NewPacketPair); use the paired PacketConn or wiretest.Net.ListenPacket"),
	}
}

// ReadFrom receives the next queued datagram into p. A zero-length p still
// consumes one queued datagram and returns its source address.
func (c *PacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, nil, net.ErrClosed
		}
		if !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline) {
			c.mu.Unlock()
			return 0, nil, os.ErrDeadlineExceeded
		}
		if msg, ok := c.queue.Pop(); ok {
			core.NotifyChan(&c.writable)
			c.mu.Unlock()
			return copy(p, msg.data), cloneUDPAddr(msg.from), nil
		}
		dl, readable, wake := c.readDeadline, c.readable, c.readWake
		c.mu.Unlock()
		if core.WaitDeadline(dl, c.closedCh, readable, wake, nil) {
			return 0, nil, net.ErrClosed
		}
	}
}

// WriteTo queues p for delivery to the paired endpoint, ignoring addr. If the
// paired peer is already closed, WriteTo drops the datagram silently and
// returns (len(p), nil).
func (c *PacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	msg := datagram{data: append([]byte(nil), p...), from: c.localAddr}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, net.ErrClosed
		}
		if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
			c.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		if c.peer.closed {
			c.mu.Unlock()
			return len(p), nil
		}
		if c.peer.queue.Push(msg) {
			core.NotifyChan(&c.peer.readable)
			c.mu.Unlock()
			return len(p), nil
		}
		dl, writable, wake := c.writeDeadline, c.peer.writable, c.writeWake
		c.mu.Unlock()
		if core.WaitDeadline(dl, c.closedCh, c.peer.closedCh, writable, wake) {
			return 0, net.ErrClosed
		}
	}
}

// Close closes c and drops queued inbound datagrams. Close is idempotent.
func (c *PacketConn) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		c.queue.Clear()
		close(c.closedCh)
	}
	c.mu.Unlock()
	return nil
}

func (c *PacketConn) setClosedErr() error {
	return &net.OpError{Op: "set", Net: "udp", Source: nil, Addr: cloneUDPAddr(c.localAddr), Err: net.ErrClosed}
}

// SetDeadline sets both read and write deadlines on c.
func (c *PacketConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.setClosedErr()
	}
	c.readDeadline, c.writeDeadline = t, t
	core.NotifyChan(&c.readWake)
	core.NotifyChan(&c.writeWake)
	c.mu.Unlock()
	return nil
}

// SetReadDeadline sets the read deadline on c.
func (c *PacketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.setClosedErr()
	}
	c.readDeadline = t
	core.NotifyChan(&c.readWake)
	c.mu.Unlock()
	return nil
}

// SetWriteDeadline sets the write deadline on c.
func (c *PacketConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.setClosedErr()
	}
	c.writeDeadline = t
	core.NotifyChan(&c.writeWake)
	c.mu.Unlock()
	return nil
}
