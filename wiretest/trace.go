package wiretest

import (
	"net"

	"github.com/amikai/antlion/internal/lock"
)

// TraceBuffer is a fixed-capacity ring buffer implementing [Observer].
// It is opt-in and incurs zero overhead on [Net] when not attached via
// [Net.AddObserver].
type TraceBuffer struct {
	mu    lock.Mutex
	buf   []TraceEvent
	head  int
	count int
	cap   int
}

// NewTraceBuffer returns a bounded [TraceBuffer] retaining the latest capacity
// [TraceEvent] headers. Panics if capacity <= 0.
func NewTraceBuffer(capacity int) *TraceBuffer {
	if capacity <= 0 {
		panic("wiretest: TraceBuffer capacity must be positive")
	}
	return &TraceBuffer{
		buf: make([]TraceEvent, capacity),
		cap: capacity,
	}
}

// OnEvent records ev into the ring buffer without retaining the borrowed
// payload slice.
func (tb *TraceBuffer) OnEvent(ev TraceEvent, _ []byte) {
	tb.mu.Lock()
	if tb.count < tb.cap {
		tb.buf[(tb.head+tb.count)%tb.cap] = ev
		tb.count++
	} else {
		tb.buf[tb.head] = ev
		tb.head = (tb.head + 1) % tb.cap
	}
	tb.mu.Unlock()
}

// Events returns a snapshot of buffered [TraceEvent] headers in sequence order.
func (tb *TraceBuffer) Events() []TraceEvent {
	tb.mu.Lock()
	out := make([]TraceEvent, tb.count)
	for i := range tb.count {
		out[i] = tb.buf[(tb.head+i)%tb.cap]
	}
	tb.mu.Unlock()
	return out
}

// Reset clears all buffered events.
func (tb *TraceBuffer) Reset() {
	tb.mu.Lock()
	clear(tb.buf)
	tb.head = 0
	tb.count = 0
	tb.mu.Unlock()
}

// ConnInfo returns the [ConnInfo] recorded for c if c is (or unwraps via
// NetConn() net.Conn to) an active [*StreamConn] belonging to n.
func (n *Net) ConnInfo(c net.Conn) (ConnInfo, bool) {
	sc := unwrapStreamConn(c)
	if sc == nil {
		return ConnInfo{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	st := n.streams[sc]
	if st == nil {
		st = n.streams[sc.peer]
	}
	if st == nil {
		return ConnInfo{}, false
	}
	return ConnInfo{
		Seq:        st.seq,
		ClientSeq:  st.clientSeq,
		ClientAddr: cloneAddr(st.cliAddr),
		ServerAddr: cloneAddr(st.srvAddr),
		Conn:       sc,
	}, true
}

func unwrapStreamConn(c net.Conn) *StreamConn {
	type netConner interface{ NetConn() net.Conn }
	for range 16 {
		if c == nil {
			return nil
		}
		if sc, ok := c.(*StreamConn); ok {
			return sc
		}
		u, ok := c.(netConner)
		if !ok {
			return nil
		}
		next := u.NetConn()
		if next == c {
			return nil
		}
		c = next
	}
	return nil
}
