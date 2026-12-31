package wrap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/amikai/testkit/internal/lock"
)

var _ net.Listener = (*Listener)(nil)

type deadlineListener interface {
	SetDeadline(time.Time) error
}

// Listener wraps a [net.Listener] and wraps each accepted [net.Conn] in a
// [Conn] with an independent byte counter and per-connection PCG streams
// derived from Seed and the connection sequence number.
type Listener struct {
	ln        net.Listener
	mu        lock.Mutex
	fault     StreamFault
	connSeq   uint64
	closeOnce closeOnce
}

// WrapListener returns a [Listener] that applies fault to connections accepted
// from ln.
func WrapListener(ln net.Listener, fault StreamFault) *Listener {
	if ln == nil {
		panic("wiretest: WrapListener requires non-nil Listener")
	}
	validateStreamFault(fault)
	return &Listener{ln: ln, fault: fault}
}

// SetFault replaces the fault configuration applied to future accepted
// connections.
func (l *Listener) SetFault(fault StreamFault) {
	validateStreamFault(fault)
	l.mu.Lock()
	l.fault = fault
	l.mu.Unlock()
}

// DialContext forwards to the underlying listener's DialContext method if it
// implements one, such as [wiretest.PipeListener]. The returned client-side
// connection is unwrapped; faults apply to the server-side connection returned
// by [Listener.Accept]. If the underlying listener does not implement
// DialContext, DialContext returns an error wrapping [errors.ErrUnsupported].
func (l *Listener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d, ok := l.ln.(contextDialer)
	if !ok {
		return nil, fmt.Errorf("wiretest: underlying listener does not support DialContext: %w", errors.ErrUnsupported)
	}
	return d.DialContext(ctx, network, address)
}

// Accept accepts a connection from the underlying listener and wraps it in a
// [Conn] configured with the current fault settings.
func (l *Listener) Accept() (net.Conn, error) {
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
func (l *Listener) SetDeadline(t time.Time) error {
	dl, ok := l.ln.(deadlineListener)
	if !ok {
		return fmt.Errorf("wiretest: underlying listener does not support SetDeadline: %w", errors.ErrUnsupported)
	}
	return dl.SetDeadline(t)
}

// Close closes the underlying Listener at most once. Close is safe to call
// concurrently and returns the cached result of the underlying Close call.
func (l *Listener) Close() error {
	return l.closeOnce.do(l.ln.Close)
}

// Addr returns the underlying listener's network address.
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }
