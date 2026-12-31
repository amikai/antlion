package wrap

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/internal/streamctl"
)

// PacketFault configures deterministic faults for a [PacketConn].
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
	// datagrams when positive. Subsequent operations return
	// [wiretest.ErrDisconnected]. With [wiretest.DirBoth], delivered inbound
	// and outbound datagrams count toward the same total, and concurrent
	// [PacketConn.ReadFrom] and [PacketConn.WriteTo] calls may both complete
	// before disconnect triggers; use [wiretest.DirInbound] or
	// [wiretest.DirOutbound] for an exact single-direction cutoff.
	DisconnectAfter int

	// Direction selects which traffic direction this fault affects.
	Direction wiretest.Direction

	// Seed seeds the deterministic math/rand/v2 PCG generators (separate
	// streams for inbound and outbound).
	Seed uint64
}

// StreamFault configures deterministic faults for a [Conn] or [Listener].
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
	// such as [wiretest.PipeListener] accept up to their read buffer size
	// before blocking.
	MaxSegment int

	// DisconnectAfterBytes closes the connection after transferring this many
	// bytes when positive. Subsequent operations return
	// [wiretest.ErrDisconnected]. Under concurrent [Conn.Read] and [Conn.Write]
	// with [wiretest.DirBoth], both operations may observe remaining
	// DisconnectAfterBytes simultaneously; use [wiretest.DirInbound] or
	// [wiretest.DirOutbound] for an exact single-direction cutoff.
	DisconnectAfterBytes int64

	// ResetOnDisconnect aborts the underlying connection with Reset (sending
	// [syscall.ECONNRESET] and discarding unread peer bytes) instead of Close
	// when DisconnectAfterBytes triggers, if the underlying Conn implements
	// Reset() error (such as [wiretest.StreamConn]) or SetLinger(int) error
	// (such as [*net.TCPConn]). Otherwise it falls back to Close.
	ResetOnDisconnect bool

	// Direction selects which traffic direction this fault affects.
	Direction wiretest.Direction

	// Seed seeds the deterministic math/rand/v2 PCG generators (separate
	// streams for inbound and outbound).
	Seed uint64
}

func validateDirection(d wiretest.Direction) {
	if d > wiretest.DirOutbound {
		panic("wiretest: invalid Direction")
	}
}

func validateDropAction(a wiretest.DropAction) {
	if a > wiretest.DropReset {
		panic("wiretest: invalid DropAction")
	}
}

func dirInbound(d wiretest.Direction) bool { return d == wiretest.DirBoth || d == wiretest.DirInbound }
func dirOutbound(d wiretest.Direction) bool {
	return d == wiretest.DirBoth || d == wiretest.DirOutbound
}

func checkFaultRate(name string, r float64) {
	if math.IsNaN(r) || r < 0 || r > 1 {
		panic(fmt.Sprintf("wiretest: %s must be in [0, 1]", name))
	}
}

func validateDelayParams(delay, jitter time.Duration, tailRate float64, tailDelay time.Duration) {
	if delay < 0 {
		panic("wiretest: negative Delay")
	}
	if jitter < 0 {
		panic("wiretest: negative Jitter")
	}
	if jitter > 0 && delay > math.MaxInt64-(jitter-1) {
		panic("wiretest: Delay + Jitter overflows time.Duration")
	}
	if tailDelay < 0 {
		panic("wiretest: negative TailDelay")
	}
	checkFaultRate("TailRate", tailRate)
	if tailRate > 0 && tailDelay > 0 {
		maxBase := delay
		if jitter > 0 {
			maxBase += jitter - 1
		}
		if maxBase > math.MaxInt64-tailDelay {
			panic("wiretest: Delay + Jitter + TailDelay overflows time.Duration")
		}
	}
}

func validatePacketFault(f PacketFault) {
	validateDelayParams(f.Delay, f.Jitter, f.TailRate, f.TailDelay)
	if f.DropFirst < 0 {
		panic("wiretest: negative DropFirst")
	}
	checkFaultRate("DropRate", f.DropRate)
	if f.TruncateAt < 0 {
		panic("wiretest: negative TruncateAt")
	}
	if f.DisconnectAfter < 0 {
		panic("wiretest: negative DisconnectAfter")
	}
	validateDirection(f.Direction)
}

func validateStreamFault(f StreamFault) {
	validateDelayParams(f.Delay, f.Jitter, f.TailRate, f.TailDelay)
	if f.Bandwidth < 0 {
		panic("wiretest: negative Bandwidth")
	}
	if f.MaxSegment < 0 {
		panic("wiretest: negative MaxSegment")
	}
	if f.DisconnectAfterBytes < 0 {
		panic("wiretest: negative DisconnectAfterBytes")
	}
	validateDirection(f.Direction)
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func newPCG(seed, salt uint64) *rand.PCG {
	s1 := splitMix64(seed ^ salt)
	s2 := splitMix64(s1 ^ 0xd6e8feb86659fd93)
	return rand.NewPCG(s1, s2)
}

func rollProb(r *rand.PCG, p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	u := float64(r.Uint64()>>11) / (1 << 53)
	return u < p
}

func drawUint64Bound(r *rand.PCG, bound uint64) uint64 {
	if bound <= 1 {
		return 0
	}
	limit := math.MaxUint64 - (math.MaxUint64 % bound)
	for {
		x := r.Uint64()
		if x < limit {
			return x % bound
		}
	}
}

func nextDelay(r *rand.PCG, delay, jitter time.Duration, tailRate float64, tailDelay time.Duration) time.Duration {
	if jitter > 0 {
		delay += time.Duration(drawUint64Bound(r, uint64(jitter)))
	}
	if tailRate > 0 && tailDelay > 0 && rollProb(r, tailRate) {
		if delay > math.MaxInt64-tailDelay {
			return math.MaxInt64
		}
		delay += tailDelay
	}
	return delay
}

func serializationDuration(n int, bps int64) time.Duration {
	if n <= 0 || bps <= 0 {
		return 0
	}
	const maxDur = uint64(math.MaxInt64)
	if uint64(n) > maxDur/uint64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	num := uint64(n) * uint64(time.Second)
	d := num / uint64(bps)
	if num%uint64(bps) != 0 {
		d++
	}
	if d > maxDur {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}

func notifyChan(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

func waitDeadline(dl time.Time, ch1, ch2, ch3, ch4 <-chan struct{}) bool {
	var timerC <-chan time.Time
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return false
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timerC = timer.C
	}
	select {
	case <-ch1:
		return true
	case <-ch2:
		return true
	case <-ch3:
		return false
	case <-ch4:
		return false
	case <-timerC:
		return false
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

type wrapperGate struct {
	mu            lock.Mutex
	gate          *streamctl.Gate
	readDeadline  time.Time
	writeDeadline time.Time
	readWake      chan struct{}
	writeWake     chan struct{}
}

func newWrapperGate(key any, halfClose bool) wrapperGate {
	return wrapperGate{
		gate:      streamctl.NewGate(key, halfClose),
		readWake:  make(chan struct{}),
		writeWake: make(chan struct{}),
	}
}

func dirSnapOf(snap streamctl.Snapshot, isRead bool) streamctl.DirSnapshot {
	if isRead {
		return snap.Read
	}
	return snap.Write
}

func stateErr(snap streamctl.Snapshot) error {
	switch snap.Gate {
	case streamctl.GateClosed:
		return net.ErrClosed
	case streamctl.GateDisconnected:
		return wiretest.ErrDisconnected
	default:
		return nil
	}
}

func dirStateErr(snap streamctl.Snapshot, isRead bool) error {
	if err := stateErr(snap); err != nil {
		return err
	}
	if dirSnapOf(snap, isRead).Closed {
		return net.ErrClosed
	}
	return nil
}

func (g *wrapperGate) inspectDeadlines() streamctl.Snapshot {
	g.mu.Lock()
	snap := streamctl.Snapshot{
		Read: streamctl.DirSnapshot{
			Deadline: g.readDeadline,
			Wake:     g.readWake,
		},
		Write: streamctl.DirSnapshot{
			Deadline: g.writeDeadline,
			Wake:     g.writeWake,
		},
	}
	g.mu.Unlock()
	return snap
}

func (g *wrapperGate) deadlineLocked(isRead bool) (time.Time, <-chan struct{}) {
	if isRead {
		return g.readDeadline, g.readWake
	}
	return g.writeDeadline, g.writeWake
}

func (g *wrapperGate) gateErr() error {
	return stateErr(g.gate.Inspect(streamctl.Snapshot{}))
}

func (g *wrapperGate) dirErr(isRead bool) error {
	return dirStateErr(g.gate.Inspect(streamctl.Snapshot{}), isRead)
}

func (g *wrapperGate) checkLocked(isRead bool) (streamctl.Snapshot, error) {
	snap := g.gate.Inspect(streamctl.Snapshot{})
	if err := dirStateErr(snap, isRead); err != nil {
		return snap, err
	}
	dl, _ := g.deadlineLocked(isRead)
	if !dl.IsZero() && !time.Now().Before(dl) {
		return snap, os.ErrDeadlineExceeded
	}
	return snap, nil
}

func (g *wrapperGate) checkDir(isRead bool) error {
	g.mu.Lock()
	_, err := g.checkLocked(isRead)
	g.mu.Unlock()
	return err
}

func (g *wrapperGate) acquireDir(isRead bool) error {
	_, err := g.gate.AcquireDir(isRead, g.inspectDeadlines)
	return err
}

func (g *wrapperGate) releaseDir(isRead bool) {
	g.gate.ReleaseDir(isRead)
}

func (g *wrapperGate) setDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.readDeadline, g.writeDeadline = t, t
	notifyChan(&g.readWake)
	notifyChan(&g.writeWake)
	g.gate.NotifyDeadline(true)
	g.gate.NotifyDeadline(false)
	g.mu.Unlock()
	return nil
}

func (g *wrapperGate) setReadDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.readDeadline = t
	notifyChan(&g.readWake)
	g.gate.NotifyDeadline(true)
	g.mu.Unlock()
	return nil
}

func (g *wrapperGate) setWriteDeadline(t time.Time, fn func(time.Time) error) error {
	if err := fn(t); err != nil {
		return err
	}
	g.mu.Lock()
	g.writeDeadline = t
	notifyChan(&g.writeWake)
	g.gate.NotifyDeadline(false)
	g.mu.Unlock()
	return nil
}

func (g *wrapperGate) waitDelay(d time.Duration, isRead bool) error {
	if d <= 0 {
		return nil
	}
	return g.waitUntil(time.Now().Add(d), isRead)
}

func (g *wrapperGate) waitUntil(target time.Time, isRead bool) error {
	if target.IsZero() {
		return nil
	}
	for {
		g.mu.Lock()
		snap := g.gate.Inspect(streamctl.Snapshot{})
		if err := dirStateErr(snap, isRead); err != nil {
			g.mu.Unlock()
			return err
		}
		dl, wake := g.deadlineLocked(isRead)
		closedCh := snap.ClosedCh
		dirClosedCh := dirSnapOf(snap, isRead).ClosedCh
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
