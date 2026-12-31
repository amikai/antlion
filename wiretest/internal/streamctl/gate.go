package streamctl

import (
	"errors"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/amikai/testkit/internal/lock"
)

// ErrDisconnected is returned by Gate.AcquireDir when the gate is in the
// GateDisconnected state.
var ErrDisconnected = errors.New("wiretest: disconnected")

// PreTransferFunc runs outside Gate.mu before a read or write transfer executes.
// When handled is true, the caller returns (n, err) immediately.
type PreTransferFunc func(isRead bool, buf []byte, snap DirSnapshot) (handled bool, n int, err error)

type dirState struct {
	closed           bool
	closedCh         chan struct{}
	failing          bool
	failErr          error
	stalled          bool
	dropAction       uint8
	dropToken        uint64
	dropConsumed     *atomic.Bool
	releaseDropToken uint64
	nextToken        uint64
	wake             chan struct{}
	cancelCh         chan struct{}
	busy             bool
	free             chan struct{}
}

func newDirState(halfClose bool) dirState {
	var closedCh chan struct{}
	if halfClose {
		closedCh = make(chan struct{})
	}
	return dirState{
		closedCh: closedCh,
		wake:     make(chan struct{}),
		cancelCh: make(chan struct{}),
		free:     make(chan struct{}),
	}
}

func (d *dirState) markClosedLocked() bool {
	if d.closed {
		return false
	}
	d.closed = true
	if d.closedCh != nil {
		close(d.closedCh)
	}
	notifyChan(&d.cancelCh)
	notifyChan(&d.wake)
	return true
}

func (d *dirState) clearDropLocked() {
	d.dropAction = 0
	d.dropToken = 0
	d.dropConsumed = nil
}

// Gate coordinates per-direction fault injection, closure, disconnect, and
// transfer serialization for a stream connection.
//
// Gate.mu is never held while invoking external callbacks (inspect,
// PreTransferFunc, onClosed, onDisconnected, or net.Conn operations).
type Gate struct {
	mu              lock.Mutex
	key             any
	halfClose       bool
	state           GateState
	closedCh        chan struct{}
	read            dirState
	write           dirState
	preTransfer     PreTransferFunc
	onClosed        func()
	onDisconnected  func()
	disconnectReset func() error
}

// NewGate constructs an open Gate keyed by key. When halfClose is true,
// separate read and write closure channels are allocated.
func NewGate(key any, halfClose bool) *Gate {
	return &Gate{
		key:       key,
		halfClose: halfClose,
		closedCh:  make(chan struct{}),
		read:      newDirState(halfClose),
		write:     newDirState(halfClose),
	}
}

// Key returns the immutable identity key associated with the gate.
func (g *Gate) Key() any {
	return g.key
}

// SetPreTransferHook installs or clears the hook returned by PreTransferHook.
func (g *Gate) SetPreTransferHook(fn PreTransferFunc) {
	g.mu.Lock()
	g.preTransfer = fn
	g.mu.Unlock()
}

// PreTransferHook returns the currently installed pre-transfer hook so the
// caller can invoke it outside Gate.mu.
func (g *Gate) PreTransferHook() PreTransferFunc {
	g.mu.Lock()
	fn := g.preTransfer
	g.mu.Unlock()
	return fn
}

// SetLifecycleHooks installs callbacks invoked outside Gate.mu on the first
// transition to GateClosed or GateDisconnected, respectively.
func (g *Gate) SetLifecycleHooks(onClosed, onDisconnected func()) {
	g.mu.Lock()
	g.onClosed = onClosed
	g.onDisconnected = onDisconnected
	g.mu.Unlock()
}

// SetDisconnectResetHook installs or clears the hook invoked by DisconnectReset.
func (g *Gate) SetDisconnectResetHook(fn func() error) {
	g.mu.Lock()
	g.disconnectReset = fn
	g.mu.Unlock()
}

// DisconnectReset invokes the registered disconnect-reset hook strictly outside
// Gate.mu, returning errors.ErrUnsupported if no hook is installed.
func (g *Gate) DisconnectReset() error {
	g.mu.Lock()
	fn := g.disconnectReset
	g.mu.Unlock()
	if fn == nil {
		return errors.ErrUnsupported
	}
	return fn()
}

func (g *Gate) dirLocked(isRead bool) *dirState {
	if isRead {
		return &g.read
	}
	return &g.write
}

func (g *Gate) stateErrLocked() error {
	switch g.state {
	case GateClosed:
		return net.ErrClosed
	case GateDisconnected:
		return ErrDisconnected
	default:
		return nil
	}
}

func (g *Gate) dirStateErrLocked(isRead bool, base Snapshot) error {
	if err := g.stateErrLocked(); err != nil {
		return err
	}
	if g.dirLocked(isRead).closed {
		return net.ErrClosed
	}
	if base.Gate == GateAborted {
		if base.AbortErr != nil {
			return base.AbortErr
		}
		return syscall.ETIMEDOUT
	}
	return nil
}

// Fail sets or clears the sticky failure error on the given direction.
// Passing a non-nil err enables failing mode and clears stalled mode.
// Passing nil clears both failing and stalled modes.
func (g *Gate) Fail(isRead bool, err error) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	changed := false
	if err != nil {
		d.failing = true
		d.failErr = err
		d.stalled = false
		changed = true
	} else if d.failing || d.stalled {
		d.failing = false
		d.failErr = nil
		d.stalled = false
		changed = true
	}
	if changed {
		notifyChan(&d.cancelCh)
		notifyChan(&d.wake)
	}
	g.mu.Unlock()
}

// Stall enables or disables stalled mode on the given direction.
// Enabling stall clears failing mode; disabling stall leaves failing mode intact.
func (g *Gate) Stall(isRead bool, on bool) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	changed := false
	if on {
		if !d.stalled || d.failing || d.failErr != nil {
			d.stalled = true
			d.failing = false
			d.failErr = nil
			changed = true
		}
	} else if d.stalled {
		d.stalled = false
		changed = true
	}
	if changed {
		notifyChan(&d.cancelCh)
		notifyChan(&d.wake)
	}
	g.mu.Unlock()
}

// ArmDrop sets a one-shot drop action on the given direction and returns its
// token and consumption flag. Passing action 0 clears any armed drop.
func (g *Gate) ArmDrop(isRead bool, action uint8) (token uint64, consumed *atomic.Bool) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	if action == 0 {
		if d.dropAction != 0 {
			d.clearDropLocked()
			notifyChan(&d.cancelCh)
			notifyChan(&d.wake)
		}
		g.mu.Unlock()
		return 0, nil
	}
	consumed = new(atomic.Bool)
	d.nextToken++
	token = d.nextToken
	d.dropAction = action
	d.dropToken = token
	d.dropConsumed = consumed
	notifyChan(&d.cancelCh)
	notifyChan(&d.wake)
	g.mu.Unlock()
	return token, consumed
}

// ClearDropIfToken clears the armed drop on the given direction only if its
// token matches token.
func (g *Gate) ClearDropIfToken(isRead bool, token uint64) {
	if token == 0 {
		return
	}
	g.mu.Lock()
	d := g.dirLocked(isRead)
	if d.dropToken == token {
		d.clearDropLocked()
		notifyChan(&d.cancelCh)
		notifyChan(&d.wake)
	}
	g.mu.Unlock()
}

// ClearDropOnRelease registers token to be cleared atomically inside the next
// ReleaseDir(isRead) call by the current AcquireDir holder, before dir.busy is
// released and queued callers are woken. Passing token == 0 clears any pending
// release token. It is a no-op if the direction is not currently held or if
// token no longer matches the armed drop.
func (g *Gate) ClearDropOnRelease(isRead bool, token uint64) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	if token == 0 {
		d.releaseDropToken = 0
	} else if d.busy && d.dropToken == token {
		d.releaseDropToken = token
	}
	g.mu.Unlock()
}

// TakeDrop atomically reads and clears the armed drop on the given direction.
// The caller is responsible for setting consumed.Store(true) only when the
// drop is actually executed on a non-empty transfer.
func (g *Gate) TakeDrop(isRead bool) (action uint8, consumed *atomic.Bool) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	action = d.dropAction
	consumed = d.dropConsumed
	if action != 0 {
		d.clearDropLocked()
	}
	g.mu.Unlock()
	return action, consumed
}

// TakeOutboundDrop clears the outbound drop only if it equals expected.
func (g *Gate) TakeOutboundDrop(expected uint8) bool {
	if expected == 0 {
		return false
	}
	g.mu.Lock()
	matched := g.write.dropAction == expected
	if matched {
		g.write.clearDropLocked()
	}
	g.mu.Unlock()
	return matched
}

func (g *Gate) markClosedLocked() bool {
	if g.state == GateClosed {
		return false
	}
	if g.state == GateOpen {
		close(g.closedCh)
	}
	g.state = GateClosed
	readChanged := g.read.markClosedLocked()
	writeChanged := g.write.markClosedLocked()
	if !readChanged {
		notifyChan(&g.read.cancelCh)
		notifyChan(&g.read.wake)
	}
	if !writeChanged {
		notifyChan(&g.write.cancelCh)
		notifyChan(&g.write.wake)
	}
	return true
}

func (g *Gate) markDisconnectedLocked() bool {
	if g.state != GateOpen {
		return false
	}
	g.state = GateDisconnected
	close(g.closedCh)
	notifyChan(&g.read.cancelCh)
	notifyChan(&g.read.wake)
	notifyChan(&g.write.cancelCh)
	notifyChan(&g.write.wake)
	return true
}

// MarkClosed transitions the gate to GateClosed, closes both directions, and
// invokes onClosed outside Gate.mu on the first transition to GateClosed.
func (g *Gate) MarkClosed() {
	g.mu.Lock()
	var onClosed func()
	if g.markClosedLocked() {
		onClosed = g.onClosed
	}
	g.mu.Unlock()
	if onClosed != nil {
		onClosed()
	}
}

// MarkReadClosed marks the read direction closed and wakes waiters.
func (g *Gate) MarkReadClosed() {
	g.mu.Lock()
	g.read.markClosedLocked()
	g.mu.Unlock()
}

// MarkWriteClosed marks the write direction closed and wakes waiters.
func (g *Gate) MarkWriteClosed() {
	g.mu.Lock()
	g.write.markClosedLocked()
	g.mu.Unlock()
}

// MarkDisconnected transitions the gate from GateOpen to GateDisconnected and
// invokes onDisconnected outside Gate.mu. It returns true only on that
// transition.
func (g *Gate) MarkDisconnected() bool {
	g.mu.Lock()
	if !g.markDisconnectedLocked() {
		g.mu.Unlock()
		return false
	}
	onDisc := g.onDisconnected
	g.mu.Unlock()
	if onDisc != nil {
		onDisc()
	}
	return true
}

// NotifyDeadline wakes waiters parked on the given direction's wake channel.
func (g *Gate) NotifyDeadline(isRead bool) {
	g.mu.Lock()
	notifyChan(&g.dirLocked(isRead).wake)
	g.mu.Unlock()
}

// CancelCh returns the current cancel channel for the given direction.
func (g *Gate) CancelCh(isRead bool) <-chan struct{} {
	g.mu.Lock()
	ch := g.dirLocked(isRead).cancelCh
	g.mu.Unlock()
	return ch
}

func mergeDirLocked(d *dirState, base DirSnapshot) DirSnapshot {
	closedCh := base.ClosedCh
	if closedCh == nil {
		closedCh = d.closedCh
	}
	failing := d.failing || base.Failing
	failErr := base.FailErr
	if d.failing {
		failErr = d.failErr
	}
	drop := d.dropAction
	if drop == 0 {
		drop = base.PendingDrop
	}
	var wake <-chan struct{} = d.wake
	if wake == nil {
		wake = base.Wake
	}
	return DirSnapshot{
		Closed:      d.closed || base.Closed,
		ClosedCh:    closedCh,
		Failing:     failing,
		FailErr:     failErr,
		Stalled:     d.stalled || base.Stalled,
		PendingDrop: drop,
		Deadline:    base.Deadline,
		Wake:        wake,
		BaseWake:    base.Wake,
		CancelCh:    d.cancelCh,
	}
}

func (g *Gate) inspectLocked(base Snapshot) Snapshot {
	gate := g.state
	var abortErr error
	if gate == GateOpen {
		gate = base.Gate
		if gate == GateAborted {
			abortErr = base.AbortErr
		}
	}
	closedCh := base.ClosedCh
	if closedCh == nil {
		closedCh = g.closedCh
	}
	return Snapshot{
		Gate:     gate,
		AbortErr: abortErr,
		ClosedCh: closedCh,
		Read:     mergeDirLocked(&g.read, base.Read),
		Write:    mergeDirLocked(&g.write, base.Write),
	}
}

// Inspect merges the gate's live fault, closure, and cancel state over base,
// preserving base.Read.Deadline, base.Write.Deadline, and base.ClosedCh fallback.
func (g *Gate) Inspect(base Snapshot) Snapshot {
	g.mu.Lock()
	snap := g.inspectLocked(base)
	g.mu.Unlock()
	return snap
}

// SyncFromBase applies closure and disconnect transitions observed in base and
// invokes any triggered lifecycle hook outside Gate.mu.
func (g *Gate) SyncFromBase(base Snapshot) {
	var onClosed, onDisc func()
	g.mu.Lock()
	switch base.Gate {
	case GateClosed:
		if g.markClosedLocked() {
			onClosed = g.onClosed
		}
	case GateDisconnected:
		if g.markDisconnectedLocked() {
			onDisc = g.onDisconnected
		}
	}
	if base.Read.Closed {
		g.read.markClosedLocked()
	}
	if base.Write.Closed {
		g.write.markClosedLocked()
	}
	g.mu.Unlock()
	if onClosed != nil {
		onClosed()
	} else if onDisc != nil {
		onDisc()
	}
}

func dirSnapOf(snap Snapshot, isRead bool) DirSnapshot {
	if isRead {
		return snap.Read
	}
	return snap.Write
}

// AcquireDir serializes transfers in one direction on dir.busy, syncing state
// from inspect (when non-nil) strictly outside Gate.mu. It returns the merged
// DirSnapshot including the live CancelCh, or net.ErrClosed, ErrDisconnected,
// or os.ErrDeadlineExceeded.
func (g *Gate) AcquireDir(isRead bool, inspect func() Snapshot) (DirSnapshot, error) {
	for {
		var base Snapshot
		if inspect != nil {
			base = inspect()
			g.SyncFromBase(base)
		}

		g.mu.Lock()
		snap := g.inspectLocked(base)
		dirSnap := dirSnapOf(snap, isRead)
		if err := g.dirStateErrLocked(isRead, base); err != nil {
			g.mu.Unlock()
			return dirSnap, err
		}
		if !dirSnap.Deadline.IsZero() && !time.Now().Before(dirSnap.Deadline) {
			g.mu.Unlock()
			return dirSnap, os.ErrDeadlineExceeded
		}
		d := g.dirLocked(isRead)
		if !d.busy {
			d.busy = true
			g.mu.Unlock()

			if inspect != nil {
				refreshed := inspect()
				g.SyncFromBase(refreshed)
				g.mu.Lock()
				snap = g.inspectLocked(refreshed)
				dirSnap = dirSnapOf(snap, isRead)
				err := g.dirStateErrLocked(isRead, refreshed)
				g.mu.Unlock()
				if err != nil {
					g.ReleaseDir(isRead)
					return dirSnap, err
				}
				if !dirSnap.Deadline.IsZero() && !time.Now().Before(dirSnap.Deadline) {
					g.ReleaseDir(isRead)
					return dirSnap, os.ErrDeadlineExceeded
				}
			}
			return dirSnap, nil
		}

		freeCh := d.free
		closedCh := g.closedCh
		dirClosedCh := d.closedCh
		wake := d.wake
		g.mu.Unlock()

		var fcWake, fcClosedCh, fcDirClosedCh <-chan struct{}
		dl := dirSnap.Deadline
		if inspect != nil {
			refreshed := inspect()
			g.SyncFromBase(refreshed)
			g.mu.Lock()
			snap = g.inspectLocked(refreshed)
			dirSnap = dirSnapOf(snap, isRead)
			err := g.dirStateErrLocked(isRead, refreshed)
			g.mu.Unlock()
			if err != nil {
				return dirSnap, err
			}
			dl = dirSnap.Deadline
			fcClosedCh = refreshed.ClosedCh
			baseDir := dirSnapOf(refreshed, isRead)
			fcWake = baseDir.Wake
			fcDirClosedCh = baseDir.ClosedCh
			if !dl.IsZero() && !time.Now().Before(dl) {
				return dirSnap, os.ErrDeadlineExceeded
			}
		}

		waitDeadline7(dl, closedCh, dirClosedCh, freeCh, wake, fcWake, fcClosedCh, fcDirClosedCh)
	}
}

// ReleaseDir releases ownership of the given direction and wakes queued callers.
// If the holder registered an unconsumed drop token via ClearDropOnRelease, it
// is cleared atomically under Gate.mu before dir.busy is released.
func (g *Gate) ReleaseDir(isRead bool) {
	g.mu.Lock()
	d := g.dirLocked(isRead)
	if d.busy {
		if tok := d.releaseDropToken; tok != 0 {
			d.releaseDropToken = 0
			if d.dropToken == tok {
				d.clearDropLocked()
				notifyChan(&d.cancelCh)
				notifyChan(&d.wake)
			}
		}
		d.busy = false
		notifyChan(&d.free)
	}
	g.mu.Unlock()
}

func notifyChan(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

func waitDeadline7(dl time.Time, ch1, ch2, ch3, ch4, ch5, ch6, ch7 <-chan struct{}) {
	var timerC <-chan time.Time
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timerC = timer.C
	}
	select {
	case <-ch1:
	case <-ch2:
	case <-ch3:
	case <-ch4:
	case <-ch5:
	case <-ch6:
	case <-ch7:
	case <-timerC:
	}
}
