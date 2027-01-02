package wiretest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/amikai/antlion/internal/lock"
)

var _ net.Listener = (*FaultListener)(nil)

type deadlineListener interface {
	SetDeadline(time.Time) error
}

// FaultListener wraps a [net.Listener] and wraps each accepted [net.Conn] in a
// [FaultConn] with an independent byte counter and a deterministic
// per-connection random sequence derived from Seed and the accept order.
type FaultListener struct {
	ln        net.Listener
	mu        lock.Mutex
	fault     StreamFault
	connSeq   uint64
	closeOnce closeOnce
}

// WrapListener returns a [FaultListener] that applies fault to connections
// accepted from ln. Panics if ln is nil or fault is invalid (negative
// durations, rates outside [0, 1] or NaN, duration overflow, negative
// Bandwidth, MaxSegment, or DisconnectAfterBytes, or invalid Direction).
func WrapListener(ln net.Listener, fault StreamFault) *FaultListener {
	if ln == nil {
		panic("wiretest: WrapListener requires non-nil Listener")
	}
	validateStreamFault(fault)
	return &FaultListener{ln: ln, fault: fault}
}

// SetFault replaces the fault configuration applied to future accepted
// connections. Panics if fault is invalid.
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

// Accept accepts a connection from the underlying listener and wraps it in a
// [FaultConn] configured with the current fault settings.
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
	return newFaultConn(c, fault, baseStream), nil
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

// Addr returns the underlying listener's network address.
func (l *FaultListener) Addr() net.Addr { return l.ln.Addr() }
