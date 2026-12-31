package wiretest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
	"github.com/amikai/testkit/wiretest/internal/streamctl"
)

// ErrDisconnected is returned by [FaultPacketConn] and [FaultConn] operations
// after an injected [PacketFault.DisconnectAfter] or
// [StreamFault.DisconnectAfterBytes] threshold, or a [FaultConn.DropNext]
// ([DropClose] or [DropReset]), closes the connection. Calling
// [FaultPacketConn.Close] or [FaultConn.Close] explicitly produces
// [net.ErrClosed] instead.
var ErrDisconnected = errors.New("wiretest: disconnected")

var (
	_ net.PacketConn = (*FaultPacketConn)(nil)
	_ net.Conn       = (*FaultPacketConn)(nil)
	_ net.Conn       = (*FaultConn)(nil)
	_ net.Listener   = (*FaultListener)(nil)
)

// Direction selects which traffic direction a fault applies to.
type Direction uint8

const (
	// DirBoth applies faults to reads and writes. It is the zero value.
	DirBoth Direction = iota
	// DirInbound applies faults only to reads.
	DirInbound
	// DirOutbound applies faults only to writes.
	DirOutbound
)

func (d Direction) valid() bool    { return d <= DirOutbound }
func (d Direction) inbound() bool  { return d == DirBoth || d == DirInbound }
func (d Direction) outbound() bool { return d == DirBoth || d == DirOutbound }

// PacketFault configures deterministic faults for a FaultPacketConn.
type PacketFault struct {
	// Delay is the fixed delay added to each non-dropped datagram. Delay and
	// Jitter block the caller synchronously using bubble-local timers, do not
	// reorder datagrams, and apply once per enabled direction (DirBoth applies
	// to both reads and writes).
	Delay time.Duration

	// Jitter is the uniform random delay in [0, Jitter) added to Delay.
	Jitter time.Duration

	// TailRate is the probability in [0, 1] of adding TailDelay on top of
	// Delay and Jitter for a datagram. Zero disables tail latency.
	TailRate float64

	// TailDelay is the extra fixed delay added when TailRate triggers. Zero
	// disables tail latency.
	TailDelay time.Duration

	// DropFirst is the number of initial datagrams silently dropped. When
	// Direction is DirBoth, DropFirst applies independently to reads and
	// writes.
	DropFirst int

	// DropRate is the probability in [0, 1] of dropping a datagram after
	// DropFirst.
	DropRate float64

	// TruncateAt truncates datagrams longer than TruncateAt bytes when
	// positive.
	TruncateAt int

	// DisconnectAfter closes the connection after this many delivered
	// datagrams when positive. Subsequent operations return [ErrDisconnected].
	// With [DirBoth], delivered inbound and outbound datagrams count toward the
	// same total, and concurrent [FaultPacketConn.ReadFrom] and
	// [FaultPacketConn.WriteTo] calls may both complete before disconnect
	// triggers; use [DirInbound] or [DirOutbound] for an exact single-direction
	// cutoff.
	DisconnectAfter int

	// Direction selects which traffic direction this fault affects.
	Direction Direction

	// Seed seeds the deterministic math/rand/v2 PCG generators (separate
	// streams for inbound and outbound).
	Seed uint64
}

// StreamFault configures deterministic faults for a FaultConn or FaultListener.
type StreamFault struct {
	// Delay is the fixed delay added to each read or write chunk. Delay and
	// Jitter block the caller synchronously using bubble-local timers, do not
	// reorder chunks, and apply once per enabled direction (DirBoth applies to
	// both reads and writes).
	Delay time.Duration

	// Jitter is the uniform random delay in [0, Jitter) added to Delay.
	Jitter time.Duration

	// TailRate is the probability in [0, 1] of adding TailDelay on top of
	// Delay and Jitter for a read or write chunk. Zero disables tail latency.
	TailRate float64

	// TailDelay is the extra fixed delay added when TailRate triggers. Zero
	// disables tail latency.
	TailDelay time.Duration

	// Bandwidth caps stream throughput in bytes per second when positive. Zero
	// disables bandwidth pacing, and negative values panic.
	Bandwidth int64

	// MaxSegment caps each read and write chunk to MaxSegment bytes when
	// positive. Over an unbuffered transport such as [net.Pipe], peers must
	// read and write concurrently when MaxSegment is set; buffered transports
	// such as [PipeListener] accept up to their read buffer size before
	// blocking.
	MaxSegment int

	// DisconnectAfterBytes closes the connection after transferring this many
	// bytes when positive. Subsequent operations return [ErrDisconnected].
	// Under concurrent [FaultConn.Read] and [FaultConn.Write] with [DirBoth],
	// both operations may observe remaining DisconnectAfterBytes
	// simultaneously; use [DirInbound] or [DirOutbound] for an exact
	// single-direction byte cutoff.
	DisconnectAfterBytes int64

	// ResetOnDisconnect aborts the underlying connection with Reset (sending
	// [syscall.ECONNRESET] and discarding unread peer bytes) instead of Close
	// when DisconnectAfterBytes triggers, if the underlying Conn implements
	// Reset() error (such as [StreamConn]) or SetLinger(int) error (such as
	// [*net.TCPConn]). Otherwise it falls back to Close.
	ResetOnDisconnect bool

	// Direction selects which traffic direction this fault affects.
	Direction Direction

	// Seed seeds the deterministic math/rand/v2 PCG generators (separate
	// streams for inbound and outbound).
	Seed uint64
}

func (f StreamFault) active() bool {
	return f.Delay > 0 || f.Jitter > 0 || (f.TailRate > 0 && f.TailDelay > 0) || f.Bandwidth > 0 || f.MaxSegment > 0 || f.DisconnectAfterBytes > 0
}

func validatePacketFault(f PacketFault) {
	if f.Delay < 0 {
		panic("wiretest: negative Delay")
	}
	if f.Jitter < 0 {
		panic("wiretest: negative Jitter")
	}
	if f.Jitter > 0 && f.Delay > math.MaxInt64-(f.Jitter-1) {
		panic("wiretest: Delay + Jitter overflows time.Duration")
	}
	if f.TailDelay < 0 {
		panic("wiretest: negative TailDelay")
	}
	checkFaultRate("TailRate", f.TailRate)
	if f.TailRate > 0 && f.TailDelay > 0 {
		maxBase := f.Delay
		if f.Jitter > 0 {
			maxBase += f.Jitter - 1
		}
		if maxBase > math.MaxInt64-f.TailDelay {
			panic("wiretest: Delay + Jitter + TailDelay overflows time.Duration")
		}
	}
	if f.DropFirst < 0 {
		panic("wiretest: negative DropFirst")
	}
	if math.IsNaN(f.DropRate) || f.DropRate < 0 || f.DropRate > 1 {
		panic("wiretest: DropRate must be in [0, 1]")
	}
	if f.TruncateAt < 0 {
		panic("wiretest: negative TruncateAt")
	}
	if f.DisconnectAfter < 0 {
		panic("wiretest: negative DisconnectAfter")
	}
	if !f.Direction.valid() {
		panic("wiretest: invalid Direction")
	}
}

func validateStreamFault(f StreamFault) {
	if f.Delay < 0 {
		panic("wiretest: negative Delay")
	}
	if f.Jitter < 0 {
		panic("wiretest: negative Jitter")
	}
	if f.Jitter > 0 && f.Delay > math.MaxInt64-(f.Jitter-1) {
		panic("wiretest: Delay + Jitter overflows time.Duration")
	}
	if f.TailDelay < 0 {
		panic("wiretest: negative TailDelay")
	}
	checkFaultRate("TailRate", f.TailRate)
	if f.TailRate > 0 && f.TailDelay > 0 {
		maxBase := f.Delay
		if f.Jitter > 0 {
			maxBase += f.Jitter - 1
		}
		if maxBase > math.MaxInt64-f.TailDelay {
			panic("wiretest: Delay + Jitter + TailDelay overflows time.Duration")
		}
	}
	if f.Bandwidth < 0 {
		panic("wiretest: negative Bandwidth")
	}
	if f.MaxSegment < 0 {
		panic("wiretest: negative MaxSegment")
	}
	if f.DisconnectAfterBytes < 0 {
		panic("wiretest: negative DisconnectAfterBytes")
	}
	if !f.Direction.valid() {
		panic("wiretest: invalid Direction")
	}
}

func newRNG(seed, stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, stream))
}

func nextDelay(rng *rand.Rand, delay, jitter time.Duration, tailRate float64, tailDelay time.Duration) time.Duration {
	if jitter > 0 {
		delay += time.Duration(rng.Int64N(int64(jitter)))
	}
	if tailRate > 0 && tailDelay > 0 && rng.Float64() < tailRate {
		if delay > math.MaxInt64-tailDelay {
			return math.MaxInt64
		}
		delay += tailDelay
	}
	return delay
}

type gateState uint8

const (
	gateOpen gateState = iota
	gateClosed
	gateDisconnected
)

type faultGate struct {
	mu            lock.Mutex
	state         gateState
	closedCh      chan struct{}
	readClosed    bool
	writeClosed   bool
	readClosedCh  chan struct{}
	writeClosedCh chan struct{}
	readDeadline  time.Time
	writeDeadline time.Time
	readWake      chan struct{}
	writeWake     chan struct{}
	readBusy      bool
	writeBusy     bool
	readFree      chan struct{}
	writeFree     chan struct{}
}

func newFaultGate(halfClose bool) faultGate {
	var readClosedCh, writeClosedCh chan struct{}
	if halfClose {
		readClosedCh = make(chan struct{})
		writeClosedCh = make(chan struct{})
	}
	return faultGate{
		closedCh:      make(chan struct{}),
		readClosedCh:  readClosedCh,
		writeClosedCh: writeClosedCh,
		readWake:      make(chan struct{}),
		writeWake:     make(chan struct{}),
		readFree:      make(chan struct{}),
		writeFree:     make(chan struct{}),
	}
}

func (g *faultGate) stateErrLocked() error {
	switch g.state {
	case gateClosed:
		return net.ErrClosed
	case gateDisconnected:
		return ErrDisconnected
	default:
		return nil
	}
}

func (g *faultGate) dirStateErrLocked(isRead bool) error {
	if err := g.stateErrLocked(); err != nil {
		return err
	}
	if isRead && g.readClosed || !isRead && g.writeClosed {
		return net.ErrClosed
	}
	return nil
}

func (g *faultGate) gateErr() error {
	g.mu.Lock()
	err := g.stateErrLocked()
	g.mu.Unlock()
	return err
}

func (g *faultGate) dirErr(isRead bool) error {
	g.mu.Lock()
	err := g.dirStateErrLocked(isRead)
	g.mu.Unlock()
	return err
}

func (g *faultGate) dirClosedChLocked(isRead bool) <-chan struct{} {
	if isRead {
		return g.readClosedCh
	}
	return g.writeClosedCh
}

func (g *faultGate) checkLocked(isRead bool) error {
	if err := g.dirStateErrLocked(isRead); err != nil {
		return err
	}
	dl := g.writeDeadline
	if isRead {
		dl = g.readDeadline
	}
	if !dl.IsZero() && !time.Now().Before(dl) {
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (g *faultGate) closeReadLocked() {
	if !g.readClosed {
		g.readClosed = true
		if g.readClosedCh != nil {
			close(g.readClosedCh)
		}
	}
}

func (g *faultGate) closeWriteLocked() {
	if !g.writeClosed {
		g.writeClosed = true
		if g.writeClosedCh != nil {
			close(g.writeClosedCh)
		}
	}
}

func (g *faultGate) closeLocked() {
	if g.state == gateOpen {
		close(g.closedCh)
	}
	g.state = gateClosed
	g.closeReadLocked()
	g.closeWriteLocked()
}

func (g *faultGate) disconnectLocked() bool {
	if g.state != gateOpen {
		return false
	}
	g.state = gateDisconnected
	close(g.closedCh)
	return true
}

func (g *faultGate) deadlineLocked(isRead bool) (time.Time, <-chan struct{}) {
	if isRead {
		return g.readDeadline, g.readWake
	}
	return g.writeDeadline, g.writeWake
}

func (g *faultGate) checkDir(isRead bool) error {
	g.mu.Lock()
	err := g.checkLocked(isRead)
	g.mu.Unlock()
	return err
}

func (g *faultGate) acquireDir(isRead bool) error {
	for {
		g.mu.Lock()
		if err := g.checkLocked(isRead); err != nil {
			g.mu.Unlock()
			return err
		}
		busy := &g.writeBusy
		free := &g.writeFree
		if isRead {
			busy = &g.readBusy
			free = &g.readFree
		}
		if !*busy {
			*busy = true
			g.mu.Unlock()
			return nil
		}
		dl, wake := g.deadlineLocked(isRead)
		freeCh := *free
		closedCh := g.closedCh
		dirClosedCh := g.dirClosedChLocked(isRead)
		g.mu.Unlock()

		waitDeadline(dl, closedCh, dirClosedCh, freeCh, wake)
	}
}

func (g *faultGate) releaseDir(isRead bool) {
	g.mu.Lock()
	if isRead {
		g.readBusy = false
		notifyChan(&g.readFree)
	} else {
		g.writeBusy = false
		notifyChan(&g.writeFree)
	}
	g.mu.Unlock()
}

func (g *faultGate) setDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.readDeadline, g.writeDeadline = t, t
	notifyChan(&g.readWake)
	notifyChan(&g.writeWake)
	g.mu.Unlock()
	return nil
}

func (g *faultGate) setReadDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.readDeadline = t
	notifyChan(&g.readWake)
	g.mu.Unlock()
	return nil
}

func (g *faultGate) setWriteDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.writeDeadline = t
	notifyChan(&g.writeWake)
	g.mu.Unlock()
	return nil
}

func (g *faultGate) waitDelay(d time.Duration, isRead bool) error {
	if d <= 0 {
		return nil
	}
	return g.waitUntil(time.Now().Add(d), isRead)
}

func (g *faultGate) waitUntil(target time.Time, isRead bool) error {
	if target.IsZero() {
		return nil
	}
	for {
		g.mu.Lock()
		if err := g.dirStateErrLocked(isRead); err != nil {
			g.mu.Unlock()
			return err
		}
		dl, wake := g.deadlineLocked(isRead)
		closedCh := g.closedCh
		dirClosedCh := g.dirClosedChLocked(isRead)
		now := time.Now()
		if !dl.IsZero() && !now.Before(dl) {
			g.mu.Unlock()
			return os.ErrDeadlineExceeded
		}
		if !now.Before(target) {
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()

		until := target
		if !dl.IsZero() && dl.Before(until) {
			until = dl
		}
		if waitDeadline(until, closedCh, dirClosedCh, wake, nil) {
			return g.dirErr(isRead)
		}
	}
}

type closeOnce struct {
	mu   lock.Mutex
	done chan struct{}
	err  error
}

func (c *closeOnce) do(fn func() error) error {
	c.mu.Lock()
	if c.done != nil {
		done := c.done
		c.mu.Unlock()
		<-done
		return c.err
	}
	done := make(chan struct{})
	c.done = done
	c.mu.Unlock()

	defer close(done)
	c.err = fn()
	return c.err
}

// FaultPacketConn wraps a net.PacketConn with deterministic packet faults.
type FaultPacketConn struct {
	faultGate
	pc         net.PacketConn
	fault      PacketFault
	inRNG      *rand.Rand
	outRNG     *rand.Rand
	inDropped  int
	outDropped int
	delivered  int
	closeOnce  closeOnce

	hasPending  bool
	pendingData []byte
	pendingAddr net.Addr
	deliverAt   time.Time
}

// WrapPacketConn returns a FaultPacketConn that applies fault to pc.
func WrapPacketConn(pc net.PacketConn, fault PacketFault) *FaultPacketConn {
	if pc == nil {
		panic("wiretest: WrapPacketConn requires non-nil PacketConn")
	}
	validatePacketFault(fault)
	return &FaultPacketConn{
		faultGate: newFaultGate(false),
		pc:        pc,
		fault:     fault,
		inRNG:     newRNG(fault.Seed, 0),
		outRNG:    newRNG(fault.Seed, 1),
	}
}

// SetFault replaces the active fault configuration, re-seeds the PRNGs, and
// resets DropFirst and DisconnectAfter counters. Call SetFault between
// operations; it does not wake an active delay wait. If called while an
// operation is already in flight, [FaultPacketConn.WriteTo] does not
// re-evaluate its captured drop, delay, or truncation, any buffered inbound
// datagram retains its scheduled delivery time, and delivered datagrams count
// toward the active fault's DisconnectAfter threshold.
func (f *FaultPacketConn) SetFault(fault PacketFault) {
	validatePacketFault(fault)
	f.mu.Lock()
	f.fault = fault
	f.inRNG = newRNG(fault.Seed, 0)
	f.outRNG = newRNG(fault.Seed, 1)
	f.inDropped = 0
	f.outDropped = 0
	f.delivered = 0
	f.mu.Unlock()
}

func (f *FaultPacketConn) shouldDropLocked(inbound bool) bool {
	dropped := &f.outDropped
	rng := f.outRNG
	if inbound {
		dropped = &f.inDropped
		rng = f.inRNG
	}
	if *dropped < f.fault.DropFirst {
		*dropped++
		return true
	}
	return f.fault.DropRate > 0 && rng.Float64() < f.fault.DropRate
}

func (f *FaultPacketConn) closeUnderlying() error {
	return f.closeOnce.do(f.pc.Close)
}

func (f *FaultPacketConn) recordDelivered(inbound bool) {
	f.mu.Lock()
	needClose := false
	dirMatch := f.fault.Direction.outbound()
	if inbound {
		dirMatch = f.fault.Direction.inbound()
	}
	if dirMatch && f.fault.DisconnectAfter > 0 {
		f.delivered++
		if f.delivered >= f.fault.DisconnectAfter {
			needClose = f.disconnectLocked()
		}
	}
	f.mu.Unlock()
	if needClose {
		_ = f.closeUnderlying()
	}
}

func (f *FaultPacketConn) deliverPending(p []byte) (int, net.Addr, error) {
	f.mu.Lock()
	if err := f.stateErrLocked(); err != nil {
		f.mu.Unlock()
		return 0, nil, err
	}
	data := f.pendingData
	addr := f.pendingAddr
	f.hasPending = false
	f.pendingData = nil
	f.pendingAddr = nil
	f.deliverAt = time.Time{}
	f.mu.Unlock()

	n := copy(p, data)
	f.recordDelivered(true)
	return n, addr, nil
}

// ReadFrom reads a datagram with inbound faults applied. Concurrent ReadFrom
// calls are serialized without guaranteeing strict FIFO order. If an inbound
// delay is interrupted by a read deadline, the datagram already read from the
// underlying connection is staged internally for a later ReadFrom without
// modifying p; any truncation caused by a caller buffer smaller than the
// datagram cannot be undone on retry.
func (f *FaultPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	if err := f.acquireDir(true); err != nil {
		return 0, nil, err
	}
	defer f.releaseDir(true)

	var buf []byte
	if len(p) > 0 {
		buf = make([]byte, len(p))
	}

	for {
		f.mu.Lock()
		if err := f.checkLocked(true); err != nil {
			f.mu.Unlock()
			return 0, nil, err
		}
		if f.hasPending {
			deliverAt := f.deliverAt
			f.mu.Unlock()
			if err := f.waitUntil(deliverAt, true); err != nil {
				return 0, nil, err
			}
			return f.deliverPending(p)
		}
		f.mu.Unlock()

		n, addr, err := f.pc.ReadFrom(buf)
		if err != nil {
			if gateErr := f.gateErr(); gateErr != nil {
				return 0, nil, gateErr
			}
			if n > 0 {
				copy(p, buf[:n])
			}
			return n, addr, err
		}

		f.mu.Lock()
		if gateErr := f.stateErrLocked(); gateErr != nil {
			f.mu.Unlock()
			return 0, nil, gateErr
		}
		if !f.fault.Direction.inbound() {
			f.mu.Unlock()
			copy(p, buf[:n])
			return n, addr, nil
		}
		if f.shouldDropLocked(true) {
			f.mu.Unlock()
			clear(buf[:n])
			continue
		}
		delay := nextDelay(f.inRNG, f.fault.Delay, f.fault.Jitter, f.fault.TailRate, f.fault.TailDelay)
		truncateAt := f.fault.TruncateAt
		if delay > 0 {
			stored := buf[:n]
			if truncateAt > 0 && n > truncateAt {
				stored = buf[:truncateAt]
			}
			f.hasPending = true
			f.pendingData = append([]byte(nil), stored...)
			f.pendingAddr = addr
			f.deliverAt = time.Now().Add(delay)
			f.mu.Unlock()
			clear(buf[:n])
			continue
		}
		f.mu.Unlock()

		if truncateAt > 0 && n > truncateAt {
			n = truncateAt
		}
		copy(p, buf[:n])
		f.recordDelivered(true)
		return n, addr, nil
	}
}

// Read reads a datagram into b with inbound faults applied.
func (f *FaultPacketConn) Read(b []byte) (int, error) {
	n, _, err := f.ReadFrom(b)
	return n, err
}

func (f *FaultPacketConn) writePacket(p []byte, preflight func() error, send func([]byte) (int, error)) (int, error) {
	if err := f.acquireDir(false); err != nil {
		return 0, err
	}
	defer f.releaseDir(false)

	if preflight != nil {
		if err := preflight(); err != nil {
			if gateErr := f.gateErr(); gateErr != nil {
				return 0, gateErr
			}
			return 0, err
		}
	}

	f.mu.Lock()
	if err := f.checkLocked(false); err != nil {
		f.mu.Unlock()
		return 0, err
	}
	enabled := f.fault.Direction.outbound()
	var delay time.Duration
	var truncateAt int
	if enabled {
		if f.shouldDropLocked(false) {
			f.mu.Unlock()
			return len(p), nil
		}
		delay = nextDelay(f.outRNG, f.fault.Delay, f.fault.Jitter, f.fault.TailRate, f.fault.TailDelay)
		truncateAt = f.fault.TruncateAt
	}
	f.mu.Unlock()

	if delay > 0 {
		if err := f.waitDelay(delay, false); err != nil {
			return 0, err
		}
		if err := f.checkDir(false); err != nil {
			return 0, err
		}
	}

	payload := p
	truncated := truncateAt > 0 && len(payload) > truncateAt
	if truncated {
		payload = payload[:truncateAt]
	}
	n, err := send(payload)
	if err != nil {
		if gateErr := f.gateErr(); gateErr != nil {
			return 0, gateErr
		}
		return n, err
	}

	f.recordDelivered(false)
	if truncated {
		return len(p), nil
	}
	return n, nil
}

func (f *FaultPacketConn) preflightWriteTo(p []byte, addr net.Addr) error {
	for cur := f; ; {
		if err := cur.checkDir(false); err != nil {
			return err
		}
		next, ok := cur.pc.(*FaultPacketConn)
		if !ok {
			var err error
			switch base := cur.pc.(type) {
			case *PacketEndpoint:
				if base.connected {
					_, err = base.WriteTo(p, addr)
				}
			case *net.UDPConn:
				if base.RemoteAddr() != nil {
					_, err = base.WriteTo(p, addr)
				}
			}
			if err != nil {
				if gateErr := cur.gateErr(); gateErr != nil {
					return gateErr
				}
			}
			return err
		}
		cur = next
	}
}

func (f *FaultPacketConn) preflightWrite(b []byte) error {
	for cur := f; ; {
		if err := cur.checkDir(false); err != nil {
			return err
		}
		next, ok := cur.pc.(*FaultPacketConn)
		if !ok {
			var err error
			switch base := cur.pc.(type) {
			case *PacketEndpoint:
				if !base.connected {
					_, err = base.Write(b)
				}
			case *net.UDPConn:
				if base.RemoteAddr() == nil {
					_, err = base.Write(b)
				}
			default:
				if _, ok := base.(net.Conn); !ok {
					netName := "udp"
					var src net.Addr
					if la := cur.pc.LocalAddr(); la != nil {
						src = la
						if la.Network() != "" {
							netName = la.Network()
						}
					}
					err = &net.OpError{Op: "write", Net: netName, Source: src, Err: errors.ErrUnsupported}
				}
			}
			if err != nil {
				if gateErr := cur.gateErr(); gateErr != nil {
					return gateErr
				}
			}
			return err
		}
		cur = next
	}
}

// WriteTo writes a datagram with outbound faults applied. Concurrent WriteTo
// calls are serialized without guaranteeing strict FIFO order.
func (f *FaultPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return f.writePacket(p, func() error {
		return f.preflightWriteTo(p, addr)
	}, func(payload []byte) (int, error) {
		return f.pc.WriteTo(payload, addr)
	})
}

// Write writes a datagram with outbound faults applied when the underlying
// [net.PacketConn] also implements [net.Conn], such as a connected
// [PacketEndpoint] or [PacketConn]. Otherwise Write returns a [*net.OpError]
// wrapping [errors.ErrUnsupported].
func (f *FaultPacketConn) Write(b []byte) (int, error) {
	return f.writePacket(b, func() error {
		return f.preflightWrite(b)
	}, func(payload []byte) (int, error) {
		return f.pc.(net.Conn).Write(payload)
	})
}

// Close closes the underlying [net.PacketConn] at most once and unblocks
// pending operations with [net.ErrClosed]. Close is safe to call concurrently
// and returns the cached result of the underlying Close call, including when an
// injected [PacketFault.DisconnectAfter] closed it earlier.
func (f *FaultPacketConn) Close() error {
	f.mu.Lock()
	f.closeLocked()
	f.hasPending = false
	f.pendingData = nil
	f.pendingAddr = nil
	f.deliverAt = time.Time{}
	f.mu.Unlock()
	return f.closeUnderlying()
}

func (f *FaultPacketConn) LocalAddr() net.Addr { return f.pc.LocalAddr() }

// RemoteAddr forwards to the underlying connection's RemoteAddr when it
// implements [net.Conn], or returns nil otherwise.
func (f *FaultPacketConn) RemoteAddr() net.Addr {
	if conn, ok := f.pc.(net.Conn); ok {
		return conn.RemoteAddr()
	}
	return nil
}

// DialContext forwards to the underlying [net.PacketConn]'s DialContext method
// if it implements one, such as [PacketEndpoint] or [PacketConn]. The returned
// client-side connection is unwrapped; faults apply to the server-side
// [FaultPacketConn]. If the underlying connection does not implement
// DialContext, DialContext returns an error wrapping [errors.ErrUnsupported].
func (f *FaultPacketConn) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d, ok := f.pc.(contextDialer)
	if !ok {
		return nil, fmt.Errorf("wiretest: underlying packet conn does not support DialContext: %w", errors.ErrUnsupported)
	}
	return d.DialContext(ctx, network, address)
}

// SetDeadline forwards t to the underlying [net.PacketConn] and, on success,
// updates the wrapper's read and write deadlines. Concurrent deadline updates
// are not serialized across the underlying connection and the wrapper.
func (f *FaultPacketConn) SetDeadline(t time.Time) error {
	return f.setDeadline(t, f.pc.SetDeadline)
}

// SetReadDeadline forwards t to the underlying [net.PacketConn] and, on
// success, updates the wrapper's read deadline. Concurrent deadline updates are
// not serialized across the underlying connection and the wrapper.
func (f *FaultPacketConn) SetReadDeadline(t time.Time) error {
	return f.setReadDeadline(t, f.pc.SetReadDeadline)
}

// SetWriteDeadline forwards t to the underlying [net.PacketConn] and, on
// success, updates the wrapper's write deadline. Concurrent deadline updates
// are not serialized across the underlying connection and the wrapper.
func (f *FaultPacketConn) SetWriteDeadline(t time.Time) error {
	return f.setWriteDeadline(t, f.pc.SetWriteDeadline)
}

// DropAction selects what [FaultConn.DropNext] does when it drops the next
// non-empty transfer in a direction.
type DropAction uint8

const (
	// DropNone clears any pending one-shot drop without altering the
	// connection. It is the zero value.
	DropNone DropAction = iota
	// DropSilent discards the payload and leaves the connection open.
	DropSilent
	// DropClose discards the payload and closes the connection.
	DropClose
	// DropReset discards the payload and resets the connection.
	DropReset
)

func (a DropAction) valid() bool { return a <= DropReset }

type dirMode uint8

const (
	dirModeOpen dirMode = iota
	dirModeFail
	dirModeStall
)

type dirFault struct {
	mode         dirMode
	err          error
	drop         DropAction
	nextToken    uint64
	dropToken    uint64
	dropConsumed *atomic.Bool
}

func (df *dirFault) setDrop(action DropAction, consumed *atomic.Bool) uint64 {
	df.drop = action
	df.dropConsumed = consumed
	if action == DropNone {
		df.dropToken = 0
		return 0
	}
	df.nextToken++
	df.dropToken = df.nextToken
	return df.dropToken
}

func (df *dirFault) markDropConsumed() {
	df.dropToken = 0
	if df.dropConsumed != nil {
		df.dropConsumed.Store(true)
		df.dropConsumed = nil
	}
}

// FaultConn wraps a net.Conn with deterministic stream faults.
type FaultConn struct {
	faultGate
	c                net.Conn
	fault            StreamFault
	inRNG            *rand.Rand
	outRNG           *rand.Rand
	baseStream       uint64
	transferred      int64
	readFault        dirFault
	writeFault       dirFault
	disconnectReset  bool
	closeMu          lock.Mutex
	lingerMu         lock.ChanMutex
	closeInFlight    chan struct{}
	closedUnderlying bool
	closeErr         error

	pending    []byte
	pendingErr error
	deliverAt  time.Time
}

// WrapConn returns a FaultConn that applies fault to c.
func WrapConn(c net.Conn, fault StreamFault) *FaultConn {
	return wrapConn(c, fault, 0)
}

func wrapConn(c net.Conn, fault StreamFault, baseStream uint64) *FaultConn {
	if c == nil {
		panic("wiretest: WrapConn requires non-nil Conn")
	}
	validateStreamFault(fault)
	return &FaultConn{
		faultGate:  newFaultGate(true),
		c:          c,
		fault:      fault,
		inRNG:      newRNG(fault.Seed, baseStream),
		outRNG:     newRNG(fault.Seed, baseStream+1),
		baseStream: baseStream,
		lingerMu:   lock.NewChanMutex(),
	}
}

// SetFault replaces the active fault configuration, re-seeds the PRNGs, and
// resets the transferred byte counter. Call SetFault between operations; it
// does not wake an active delay wait. If called while an operation is already
// in flight, an active [FaultConn.Write] chunk does not re-evaluate its
// captured delay or chunk size, an active or buffered [FaultConn.Read] does not
// retroactively re-segment or re-delay already-read bytes, and completed bytes
// count toward the active fault's DisconnectAfterBytes threshold.
func (f *FaultConn) SetFault(fault StreamFault) {
	validateStreamFault(fault)
	f.mu.Lock()
	f.fault = fault
	f.inRNG = newRNG(fault.Seed, f.baseStream)
	f.outRNG = newRNG(fault.Seed, f.baseStream+1)
	f.transferred = 0
	f.mu.Unlock()
}

// Fault returns a copy of the active [StreamFault] configuration.
func (f *FaultConn) Fault() StreamFault {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fault
}

func (f *FaultConn) clampDisconnectLocked(bufLen int) int {
	limit := bufLen
	if f.fault.DisconnectAfterBytes > 0 {
		rem := f.fault.DisconnectAfterBytes - f.transferred
		if rem < 0 {
			rem = 0
		}
		if int64(limit) > rem {
			limit = int(rem)
		}
	}
	return limit
}

func (f *FaultConn) clampLenLocked(bufLen int) int {
	limit := f.clampDisconnectLocked(bufLen)
	if f.fault.MaxSegment > 0 && limit > f.fault.MaxSegment {
		limit = f.fault.MaxSegment
	}
	return limit
}

func (f *FaultConn) dirFaultLocked(isRead bool) *dirFault {
	if isRead {
		return &f.readFault
	}
	return &f.writeFault
}

func (f *FaultConn) waitStallUnlock(isRead bool) {
	dl, wake := f.deadlineLocked(isRead)
	closedCh := f.closedCh
	dirClosedCh := f.dirClosedChLocked(isRead)
	f.mu.Unlock()
	waitDeadline(dl, closedCh, dirClosedCh, wake, nil)
}

func (f *FaultConn) disconnectDropLocked(action DropAction) (needClose, useReset bool) {
	needClose = f.disconnectLocked()
	if needClose && action == DropReset {
		f.disconnectReset = true
		useReset = true
	}
	f.pending = nil
	f.pendingErr = nil
	f.deliverAt = time.Time{}
	return needClose, useReset
}

func (f *FaultConn) teardownDropUnlock(action DropAction) {
	needClose, useReset := f.disconnectDropLocked(action)
	f.mu.Unlock()
	if needClose {
		_, _ = f.teardownUnderlying(useReset, true)
	}
}

func (f *FaultConn) finishDropUnlock(action DropAction) error {
	f.teardownDropUnlock(action)
	if action == DropReset {
		return syscall.ECONNRESET
	}
	return io.EOF
}

// Fail sets dir to return err immediately on subsequent reads or writes until
// cleared with a nil error or replaced by [FaultConn.Stall]. Passing nil
// restores normal traffic (clearing either a failure error or a stall) and
// wakes any stalled operations in dir. Closed connections and expired
// deadlines still take precedence over the injected error.
//
// In-flight underlying Read or Write calls and active [StreamFault] delay
// waits are not interrupted; a delay wait checks Fail before issuing the next
// underlying transfer. Fail does not reset [StreamFault] counters or PRNG
// state, and [FaultConn.SetFault] leaves Fail state intact. Fail panics if
// dir is invalid.
func (f *FaultConn) Fail(dir Direction, err error) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	f.mu.Lock()
	mode := dirModeOpen
	if err != nil {
		mode = dirModeFail
	}
	for _, isRead := range [2]bool{true, false} {
		if isRead && !dir.inbound() || !isRead && !dir.outbound() {
			continue
		}
		df := f.dirFaultLocked(isRead)
		if df.mode != mode || err != nil {
			df.mode = mode
			df.err = err
			if isRead {
				notifyChan(&f.readWake)
			} else {
				notifyChan(&f.writeWake)
			}
		}
	}
	f.mu.Unlock()
}

// Stall blocks subsequent reads or writes in dir until cleared with on=false,
// replaced by [FaultConn.Fail], interrupted by the direction's deadline, or
// woken by closing or resetting the connection. The other direction continues
// normally. Calling Stall(dir, false) clears an active stall without clearing
// an injected [FaultConn.Fail] error.
//
// In-flight underlying Read or Write calls and active [StreamFault] delay
// waits are not interrupted. Stall does not reset [StreamFault] counters or
// PRNG state, and [FaultConn.SetFault] leaves Stall state intact. Stall panics
// if dir is invalid.
func (f *FaultConn) Stall(dir Direction, on bool) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	f.mu.Lock()
	for _, isRead := range [2]bool{true, false} {
		if isRead && !dir.inbound() || !isRead && !dir.outbound() {
			continue
		}
		df := f.dirFaultLocked(isRead)
		changed := false
		if on {
			if df.mode != dirModeStall || df.err != nil {
				df.mode = dirModeStall
				df.err = nil
				changed = true
			}
		} else if df.mode == dirModeStall {
			df.mode = dirModeOpen
			changed = true
		}
		if changed {
			if isRead {
				notifyChan(&f.readWake)
			} else {
				notifyChan(&f.writeWake)
			}
		}
	}
	f.mu.Unlock()
}

// DropNext arms a one-shot drop for the next non-empty transfer in dir. With
// [DirBoth], inbound and outbound drops arm independently. Passing [DropNone]
// disarms dir.
//
// On [DirOutbound], the next non-empty Write payload is not forwarded to the
// underlying connection: [DropSilent] returns (len(p), nil) (even if an
// earlier [StreamFault.MaxSegment] chunk already wrote bytes) and keeps the
// connection open, while [DropClose] and [DropReset] close or reset the
// connection and return any previously written byte count with
// [ErrDisconnected].
//
// On [DirInbound], the next non-empty Read waits for data from the underlying
// connection (or consumes staged delay bytes without interrupting an active
// delay wait), ignores [StreamFault.MaxSegment] while reading, discards those
// bytes without writing into the caller's slice (or scrubs them with zeros if
// DropNext was armed after Read was already blocked in the underlying
// connection), and either continues reading ([DropSilent], or returns the
// underlying error if the same Read also returned one) or closes or resets the
// connection and returns (0, [io.EOF]) for [DropClose] or
// (0, [syscall.ECONNRESET]) for [DropReset] (even when an underlying connection
// without Reset or SetLinger falls back to Close). A Read that returns (0,
// [io.EOF]) or another error with 0 bytes does not consume the armed drop.
// Subsequent operations observe [ErrDisconnected].
//
// Dropped bytes do not count toward [StreamFault.DisconnectAfterBytes].
// DropNext leaves [FaultConn.Fail] and [FaultConn.Stall] state intact, and
// [FaultConn.SetFault] leaves armed drops intact. DropNext panics if dir or
// action is invalid.
func (f *FaultConn) DropNext(dir Direction, action DropAction) {
	if !dir.valid() {
		panic("wiretest: invalid Direction")
	}
	if !action.valid() {
		panic("wiretest: invalid DropAction")
	}
	f.mu.Lock()
	if dir.inbound() {
		f.readFault.setDrop(action, nil)
	}
	if dir.outbound() {
		f.writeFault.setDrop(action, nil)
	}
	f.mu.Unlock()
}

func (f *FaultConn) teardownUnderlying(useReset, allowFallback bool) (bool, error) {
	for {
		f.closeMu.Lock()
		if f.closedUnderlying {
			err := f.closeErr
			f.closeMu.Unlock()
			return true, err
		}
		if wait := f.closeInFlight; wait != nil {
			f.closeMu.Unlock()
			<-wait
			continue
		}
		resetFn, hasReset := resetUnderlyingConn(f.c)
		if useReset && !hasReset && !allowFallback {
			f.closeMu.Unlock()
			return false, fmt.Errorf("wiretest: underlying conn does not support Reset: %w", errors.ErrUnsupported)
		}
		inFlight := make(chan struct{})
		f.closeInFlight = inFlight
		f.closeMu.Unlock()

		return f.runTeardown(inFlight, useReset, allowFallback, resetFn, hasReset)
	}
}

func (f *FaultConn) runTeardown(inFlight chan struct{}, useReset, allowFallback bool, resetFn func() (bool, error), hasReset bool) (closed bool, err error) {
	defer func() {
		f.closeMu.Lock()
		if closed {
			f.closedUnderlying = true
			f.closeErr = err
		}
		f.closeInFlight = nil
		close(inFlight)
		f.closeMu.Unlock()
	}()
	f.lingerMu.Lock()
	defer f.lingerMu.Unlock()
	if useReset && hasReset {
		var unsupported bool
		unsupported, err = resetFn()
		if !unsupported {
			return true, err
		}
		if !allowFallback {
			return false, err
		}
	}
	return true, f.c.Close()
}

func (f *FaultConn) recordTransferred(inbound bool, n int) {
	f.mu.Lock()
	needClose := false
	useReset := false
	dirMatch := f.fault.Direction.outbound()
	if inbound {
		dirMatch = f.fault.Direction.inbound()
	}
	if dirMatch && f.fault.DisconnectAfterBytes > 0 {
		f.transferred += int64(n)
		if f.transferred >= f.fault.DisconnectAfterBytes {
			needClose = f.disconnectLocked()
			if needClose {
				f.disconnectReset = f.fault.ResetOnDisconnect
				useReset = f.disconnectReset
			}
		}
	}
	f.mu.Unlock()
	if needClose {
		_, _ = f.teardownUnderlying(useReset, true)
	}
}

func (f *FaultConn) drainPendingLocked(b []byte) (int, error) {
	f.deliverAt = time.Time{}
	maxCopy := len(b)
	if f.fault.Direction.inbound() && maxCopy > 0 {
		maxCopy = f.clampDisconnectLocked(maxCopy)
	}
	k := copy(b[:maxCopy], f.pending)
	f.pending = f.pending[k:]
	var err error
	if len(f.pending) == 0 {
		f.pending = nil
		err = f.pendingErr
		f.pendingErr = nil
	}
	return k, err
}

// Read reads from the connection with inbound faults applied. Concurrent Read
// calls are serialized without guaranteeing strict FIFO order. If an inbound
// delay is interrupted by a read deadline, the buffered bytes (and any
// trailing [io.EOF]) are retained with their original delivery time for a later
// Read.
//
// Bytes already read from the underlying connection into the inbound delay
// staging buffer drain before a subsequent peer Reset or network isolation
// takes effect on the next underlying read. Local [FaultConn.Close],
// [FaultConn.Reset], [FaultConn.CloseRead], or an injected disconnect discards
// staged bytes immediately.
func (f *FaultConn) Read(b []byte) (int, error) {
	if err := f.acquireDir(true); err != nil {
		return 0, err
	}
	defer f.releaseDir(true)

	for {
		f.mu.Lock()
		if err := f.checkLocked(true); err != nil {
			f.mu.Unlock()
			return 0, err
		}
		if f.readFault.mode == dirModeFail {
			err := f.readFault.err
			f.mu.Unlock()
			return 0, err
		}
		if f.readFault.mode == dirModeStall {
			f.waitStallUnlock(true)
			continue
		}
		drop := f.readFault.drop
		if len(f.pending) > 0 {
			if drop != DropNone && len(b) > 0 {
				f.readFault.drop = DropNone
				f.readFault.markDropConsumed()
				if drop == DropSilent {
					err := f.pendingErr
					f.pending = nil
					f.pendingErr = nil
					f.deliverAt = time.Time{}
					f.mu.Unlock()
					if err != nil {
						return 0, err
					}
					continue
				}
				return 0, f.finishDropUnlock(drop)
			}
			deliverAt := f.deliverAt
			f.mu.Unlock()
			if err := f.waitUntil(deliverAt, true); err != nil {
				return 0, err
			}
			f.mu.Lock()
			if err := f.checkLocked(true); err != nil {
				f.mu.Unlock()
				return 0, err
			}
			if f.readFault.mode != dirModeOpen || (f.readFault.drop != DropNone && len(b) > 0) {
				f.mu.Unlock()
				continue
			}
			k, err := f.drainPendingLocked(b)
			f.mu.Unlock()
			if k > 0 {
				f.recordTransferred(true, k)
			}
			return k, err
		}
		readBuf := b
		useScratch := drop != DropNone && len(b) > 0
		if useScratch {
			readBuf = make([]byte, len(b))
		} else if f.fault.Direction.inbound() && len(readBuf) > 0 {
			readBuf = readBuf[:f.clampLenLocked(len(readBuf))]
		}
		f.mu.Unlock()

		n, err := f.c.Read(readBuf)
		if n == 0 && err != nil {
			if gateErr := f.dirErr(true); gateErr != nil {
				return 0, gateErr
			}
			return 0, err
		}

		f.mu.Lock()
		if gateErr := f.dirStateErrLocked(true); gateErr != nil {
			f.mu.Unlock()
			return 0, gateErr
		}
		if f.readFault.drop != DropNone && len(b) > 0 && n > 0 {
			action := f.readFault.drop
			f.readFault.drop = DropNone
			f.readFault.markDropConsumed()
			clear(readBuf[:n])
			if action == DropSilent {
				f.mu.Unlock()
				if err != nil {
					return 0, err
				}
				continue
			}
			return 0, f.finishDropUnlock(action)
		}
		enabled := f.fault.Direction.inbound()
		var delay time.Duration
		if enabled && n > 0 {
			delay = nextDelay(f.inRNG, f.fault.Delay, f.fault.Jitter, f.fault.TailRate, f.fault.TailDelay)
			if txDur := serializationDuration(n, f.fault.Bandwidth); txDur > 0 {
				if delay > math.MaxInt64-txDur {
					delay = math.MaxInt64
				} else {
					delay += txDur
				}
			}
		}
		if delay > 0 {
			f.pending = append([]byte(nil), readBuf[:n]...)
			f.pendingErr = err
			f.deliverAt = time.Now().Add(delay)
			f.mu.Unlock()
			continue
		}
		retN := n
		retErr := err
		if useScratch && enabled && n > 0 {
			retN = f.clampLenLocked(n)
			if retN < n {
				f.pending = append([]byte(nil), readBuf[retN:n]...)
				f.pendingErr = err
				f.deliverAt = time.Time{}
				retErr = nil
			}
		}
		f.mu.Unlock()

		if useScratch && retN > 0 {
			copy(b, readBuf[:retN])
		}
		if retN > 0 {
			f.recordTransferred(true, retN)
		}
		return retN, retErr
	}
}

// Write writes to the connection with outbound faults applied. Concurrent Write
// calls are serialized without guaranteeing strict FIFO order.
func (f *FaultConn) Write(p []byte) (int, error) {
	if err := f.acquireDir(false); err != nil {
		return 0, err
	}
	defer f.releaseDir(false)

	totalWritten := 0
	for {
		f.mu.Lock()
		if err := f.checkLocked(false); err != nil {
			f.mu.Unlock()
			return totalWritten, err
		}
		if f.writeFault.mode == dirModeFail {
			err := f.writeFault.err
			f.mu.Unlock()
			return totalWritten, err
		}
		if f.writeFault.mode == dirModeStall {
			f.waitStallUnlock(false)
			continue
		}
		remaining := len(p) - totalWritten
		if f.writeFault.drop != DropNone && remaining > 0 {
			action := f.writeFault.drop
			f.writeFault.drop = DropNone
			f.writeFault.markDropConsumed()
			if action == DropSilent {
				f.mu.Unlock()
				return len(p), nil
			}
			f.teardownDropUnlock(action)
			return totalWritten, ErrDisconnected
		}
		enabled := f.fault.Direction.outbound()
		chunkLen := remaining
		var delay time.Duration
		if enabled && chunkLen > 0 {
			chunkLen = f.clampLenLocked(chunkLen)
			delay = nextDelay(f.outRNG, f.fault.Delay, f.fault.Jitter, f.fault.TailRate, f.fault.TailDelay)
			if txDur := serializationDuration(chunkLen, f.fault.Bandwidth); txDur > 0 {
				if delay > math.MaxInt64-txDur {
					delay = math.MaxInt64
				} else {
					delay += txDur
				}
			}
		}
		f.mu.Unlock()

		if delay > 0 {
			if err := f.waitDelay(delay, false); err != nil {
				return totalWritten, err
			}
			f.mu.Lock()
			if err := f.checkLocked(false); err != nil {
				f.mu.Unlock()
				return totalWritten, err
			}
			if f.writeFault.mode != dirModeOpen || f.writeFault.drop != DropNone {
				f.mu.Unlock()
				continue
			}
			f.mu.Unlock()
		}

		n, err := f.c.Write(p[totalWritten : totalWritten+chunkLen])
		totalWritten += n
		if n > 0 {
			f.recordTransferred(false, n)
		}
		if err != nil {
			if gateErr := f.dirErr(false); gateErr != nil {
				return totalWritten, gateErr
			}
			return totalWritten, err
		}
		if totalWritten >= len(p) {
			return totalWritten, nil
		}
	}
}

// Close closes the underlying [net.Conn] at most once and unblocks pending
// operations with [net.ErrClosed]. Close is safe to call concurrently and
// returns the cached result of the underlying Close call, including when an
// injected [StreamFault.DisconnectAfterBytes] or [FaultConn.DropNext]
// ([DropClose] or [DropReset]) closed it earlier.
func (f *FaultConn) Close() error {
	f.mu.Lock()
	useReset := f.disconnectReset
	f.closeLocked()
	f.pending = nil
	f.pendingErr = nil
	f.deliverAt = time.Time{}
	f.mu.Unlock()
	_, err := f.teardownUnderlying(useReset, true)
	return err
}

type (
	readCloserConn  interface{ CloseRead() error }
	writeCloserConn interface{ CloseWrite() error }
	resetterConn    interface{ Reset() error }
	lingerConn      interface{ SetLinger(int) error }
	readBufferSizer interface{ SetReadBufferSize(int) error }
)

func resetUnderlyingConn(c net.Conn) (func() (bool, error), bool) {
	if rc, ok := c.(resetterConn); ok {
		return func() (bool, error) {
			err := rc.Reset()
			return errors.Is(err, errors.ErrUnsupported), err
		}, true
	}
	if lc, ok := c.(lingerConn); ok {
		return func() (bool, error) {
			if err := lc.SetLinger(0); err != nil {
				if errors.Is(err, errors.ErrUnsupported) {
					return true, err
				}
				return false, errors.Join(err, c.Close())
			}
			return false, c.Close()
		}, true
	}
	return nil, false
}

// Reset aborts the connection by forwarding Reset to the underlying [net.Conn]
// when supported (calling Reset() error if implemented, or SetLinger(0)
// followed by Close() for connections such as [*net.TCPConn] that implement
// SetLinger(int) error), marking [FaultConn] closed, discarding any staged
// [FaultConn] read buffers, and waking pending operations with [net.ErrClosed].
// The peer observes [syscall.ECONNRESET] and loses unread buffered data. Like
// [FaultConn.Close], the underlying Close or Reset runs at most once and its
// result is cached. If the underlying Conn supports neither method or its
// Reset or SetLinger(0) returns an error matching [errors.ErrUnsupported],
// Reset returns an error wrapping [errors.ErrUnsupported] and leaves
// [FaultConn] state unchanged.
func (f *FaultConn) Reset() error {
	closed, err := f.teardownUnderlying(true, false)
	if !closed {
		return err
	}
	f.mu.Lock()
	f.closeLocked()
	f.pending = nil
	f.pendingErr = nil
	f.deliverAt = time.Time{}
	f.mu.Unlock()
	return err
}

// CloseRead forwards CloseRead to the underlying [net.Conn] and, on success,
// marks the inbound half of [FaultConn] closed, discards any staged [FaultConn]
// read buffers, and wakes pending inbound fault waits with [net.ErrClosed]. If
// an in-flight underlying Read is woken by the underlying CloseRead before
// [FaultConn] updates its gate state, it may return the underlying error;
// subsequent [FaultConn.Read] calls return [net.ErrClosed] (or
// [ErrDisconnected] after an injected disconnect). If the underlying Conn lacks
// CloseRead or returns an error, [FaultConn] state is left unchanged.
func (f *FaultConn) CloseRead() error {
	cr, ok := f.c.(readCloserConn)
	if !ok {
		return fmt.Errorf("wiretest: underlying conn does not support CloseRead: %w", errors.ErrUnsupported)
	}
	if err := cr.CloseRead(); err != nil {
		return err
	}
	f.mu.Lock()
	f.closeReadLocked()
	f.pending = nil
	f.pendingErr = nil
	f.deliverAt = time.Time{}
	f.mu.Unlock()
	return nil
}

// CloseWrite forwards CloseWrite to the underlying [net.Conn] and, on success,
// marks the outbound half of [FaultConn] closed and wakes pending outbound
// fault waits with [net.ErrClosed]. If an in-flight underlying Write is woken
// by the underlying CloseWrite before [FaultConn] updates its gate state, it
// may return the underlying error; subsequent [FaultConn.Write] calls return
// [net.ErrClosed] (or [ErrDisconnected] after an injected disconnect). If the
// underlying Conn lacks CloseWrite or returns an error, [FaultConn] state is
// left unchanged.
func (f *FaultConn) CloseWrite() error {
	cw, ok := f.c.(writeCloserConn)
	if !ok {
		return fmt.Errorf("wiretest: underlying conn does not support CloseWrite: %w", errors.ErrUnsupported)
	}
	if err := cw.CloseWrite(); err != nil {
		return err
	}
	f.mu.Lock()
	f.closeWriteLocked()
	f.mu.Unlock()
	return nil
}

// SetLinger forwards linger configuration to the underlying [net.Conn] when
// supported, or returns [errors.ErrUnsupported]. It serializes with underlying
// teardown so a concurrent SetLinger cannot overwrite SetLinger(0) before
// Close runs during a fallback reset.
func (f *FaultConn) SetLinger(sec int) error {
	lc, ok := f.c.(lingerConn)
	if !ok {
		return fmt.Errorf("wiretest: underlying conn does not support SetLinger: %w", errors.ErrUnsupported)
	}
	f.lingerMu.Lock()
	defer f.lingerMu.Unlock()
	return lc.SetLinger(sec)
}

// SetReadBufferSize forwards dynamic read-buffer sizing to the underlying
// [net.Conn] when supported, or returns [errors.ErrUnsupported].
func (f *FaultConn) SetReadBufferSize(size int) error {
	rs, ok := f.c.(readBufferSizer)
	if !ok {
		return fmt.Errorf("wiretest: underlying conn does not support SetReadBufferSize: %w", errors.ErrUnsupported)
	}
	return rs.SetReadBufferSize(size)
}

func (f *FaultConn) LocalAddr() net.Addr  { return f.c.LocalAddr() }
func (f *FaultConn) RemoteAddr() net.Addr { return f.c.RemoteAddr() }

// SetDeadline forwards t to the underlying [net.Conn] and, on success, updates
// the wrapper's read and write deadlines. Concurrent deadline updates are not
// serialized across the underlying connection and the wrapper.
func (f *FaultConn) SetDeadline(t time.Time) error {
	return f.setDeadline(t, f.c.SetDeadline)
}

// SetReadDeadline forwards t to the underlying [net.Conn] and, on success,
// updates the wrapper's read deadline. Concurrent deadline updates are not
// serialized across the underlying connection and the wrapper.
func (f *FaultConn) SetReadDeadline(t time.Time) error {
	return f.setReadDeadline(t, f.c.SetReadDeadline)
}

// SetWriteDeadline forwards t to the underlying [net.Conn] and, on success,
// updates the wrapper's write deadline. Concurrent deadline updates are not
// serialized across the underlying connection and the wrapper.
func (f *FaultConn) SetWriteDeadline(t time.Time) error {
	return f.setWriteDeadline(t, f.c.SetWriteDeadline)
}

type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type deadlineListener interface {
	SetDeadline(time.Time) error
}

// FaultListener wraps a net.Listener and wraps each accepted net.Conn in a
// FaultConn with an independent byte counter and per-connection PCG streams
// derived from Seed and the connection sequence number.
type FaultListener struct {
	ln        net.Listener
	mu        lock.Mutex
	fault     StreamFault
	connSeq   uint64
	closeOnce closeOnce
}

// WrapListener returns a FaultListener that applies fault to connections
// accepted from ln.
func WrapListener(ln net.Listener, fault StreamFault) *FaultListener {
	if ln == nil {
		panic("wiretest: WrapListener requires non-nil Listener")
	}
	validateStreamFault(fault)
	return &FaultListener{ln: ln, fault: fault}
}

// SetFault replaces the fault configuration applied to future accepted
// connections.
func (l *FaultListener) SetFault(fault StreamFault) {
	validateStreamFault(fault)
	l.mu.Lock()
	l.fault = fault
	l.mu.Unlock()
}

// DialContext forwards to the underlying listener's DialContext method if it
// implements one, such as [PipeListener]. The returned client-side connection
// is unwrapped; faults apply to the server-side connection returned by
// [FaultListener.Accept]. If the underlying listener does not implement
// DialContext, DialContext returns an error wrapping [errors.ErrUnsupported].
func (l *FaultListener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d, ok := l.ln.(contextDialer)
	if !ok {
		return nil, fmt.Errorf("wiretest: underlying listener does not support DialContext: %w", errors.ErrUnsupported)
	}
	return d.DialContext(ctx, network, address)
}

func (l *FaultListener) Accept() (net.Conn, error) {
	c, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	fault := l.fault
	baseStream := l.connSeq * 2
	l.connSeq++
	l.mu.Unlock()
	return wrapConn(c, fault, baseStream), nil
}

// SetDeadline forwards the accept deadline to the underlying [net.Listener]
// when supported, or returns [errors.ErrUnsupported].
func (l *FaultListener) SetDeadline(t time.Time) error {
	dl, ok := l.ln.(deadlineListener)
	if !ok {
		return fmt.Errorf("wiretest: underlying listener does not support SetDeadline: %w", errors.ErrUnsupported)
	}
	return dl.SetDeadline(t)
}

// Close closes the underlying Listener at most once. Close is safe to call
// concurrently and returns the cached result of the underlying Close call.
func (l *FaultListener) Close() error {
	return l.closeOnce.do(l.ln.Close)
}
func (l *FaultListener) Addr() net.Addr { return l.ln.Addr() }

func init() {
	streamctl.Resolve = resolveStreamBackend
}

func resolveStreamBackend(c net.Conn) (streamctl.Backend, bool) {
	switch v := c.(type) {
	case *StreamConn:
		if v == nil {
			return nil, false
		}
		return streamConnBackend{c: v}, true
	case *FaultConn:
		if v == nil {
			return nil, false
		}
		return faultConnBackend{c: v}, true
	default:
		return nil, false
	}
}

func toFaultGateState(st gateState) streamctl.GateState {
	switch st {
	case gateClosed:
		return streamctl.GateClosed
	case gateDisconnected:
		return streamctl.GateDisconnected
	default:
		return streamctl.GateOpen
	}
}

type faultConnBackend struct {
	c *FaultConn
}

func (b faultConnBackend) Key() any { return b.c }

func (b faultConnBackend) Inspect() streamctl.Snapshot {
	b.c.mu.Lock()
	snap := streamctl.Snapshot{
		Gate:     toFaultGateState(b.c.state),
		ClosedCh: b.c.closedCh,
		Read: streamctl.DirSnapshot{
			Closed:      b.c.readClosed,
			ClosedCh:    b.c.readClosedCh,
			Failing:     b.c.readFault.mode == dirModeFail,
			FailErr:     b.c.readFault.err,
			Stalled:     b.c.readFault.mode == dirModeStall,
			PendingDrop: uint8(b.c.readFault.drop),
			Deadline:    b.c.readDeadline,
			Wake:        b.c.readWake,
		},
		Write: streamctl.DirSnapshot{
			Closed:      b.c.writeClosed,
			ClosedCh:    b.c.writeClosedCh,
			Failing:     b.c.writeFault.mode == dirModeFail,
			FailErr:     b.c.writeFault.err,
			Stalled:     b.c.writeFault.mode == dirModeStall,
			PendingDrop: uint8(b.c.writeFault.drop),
			Deadline:    b.c.writeDeadline,
			Wake:        b.c.writeWake,
		},
	}
	b.c.mu.Unlock()
	return snap
}

func (b faultConnBackend) TakeOutboundDrop(expected uint8) bool {
	b.c.mu.Lock()
	matched := expected != 0 && b.c.writeFault.drop == DropAction(expected)
	if matched {
		b.c.writeFault.setDrop(DropNone, nil)
	}
	b.c.mu.Unlock()
	return matched
}

func (b faultConnBackend) ArmDrop(isRead bool, action uint8) (uint64, *atomic.Bool) {
	act := DropAction(action)
	if !act.valid() {
		panic("wiretest: invalid DropAction")
	}
	consumed := new(atomic.Bool)
	b.c.mu.Lock()
	token := b.c.dirFaultLocked(isRead).setDrop(act, consumed)
	b.c.mu.Unlock()
	return token, consumed
}

func (b faultConnBackend) ClearDropIfToken(isRead bool, token uint64) {
	if token == 0 {
		return
	}
	b.c.mu.Lock()
	df := b.c.dirFaultLocked(isRead)
	if df.dropToken == token {
		df.setDrop(DropNone, nil)
	}
	b.c.mu.Unlock()
}

func (b faultConnBackend) DisconnectReset() error {
	b.c.mu.Lock()
	needClose, useReset := b.c.disconnectDropLocked(DropReset)
	b.c.mu.Unlock()
	if needClose {
		_, err := b.c.teardownUnderlying(useReset, true)
		return err
	}
	return nil
}
