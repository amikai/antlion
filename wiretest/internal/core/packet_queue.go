package core

// PacketQueue is a caller-locked bounded FIFO ring buffer for datagrams. It
// contains no policy, dropping rules, or internal mutex.
type PacketQueue[T any] struct {
	buf   []T
	head  int
	count int
	cap   int
}

// Init resets the queue with the given logical capacity and preallocates the
// backing slice when capacity > 0.
func (q *PacketQueue[T]) Init(capacity int) {
	if capacity < 0 {
		capacity = 0
	}
	q.head = 0
	q.count = 0
	q.cap = capacity
	if capacity > 0 {
		q.buf = make([]T, capacity)
	} else {
		q.buf = nil
	}
}

// Len returns the number of queued elements.
func (q *PacketQueue[T]) Len() int { return q.count }

// Cap returns the configured logical capacity.
func (q *PacketQueue[T]) Cap() int { return q.cap }

// SetCap updates the logical capacity without discarding already-queued items.
// Shrinking applies backpressure until queued elements drain below capacity;
// subsequent pushes grow the backing slice lazily up to the new limit.
func (q *PacketQueue[T]) SetCap(capacity int) {
	if capacity < 0 {
		capacity = 0
	}
	q.cap = capacity
}

// TryPush appends item if capLimit > 0 and Len() < capLimit, growing the
// backing slice dynamically up to capLimit while preserving FIFO order. It
// returns false if the queue is at or above capLimit.
func (q *PacketQueue[T]) TryPush(item T, capLimit int) bool {
	if capLimit <= 0 || q.count >= capLimit {
		return false
	}
	if q.count >= len(q.buf) {
		q.grow(q.count+1, capLimit)
	}
	idx := (q.head + q.count) % len(q.buf)
	q.buf[idx] = item
	q.count++
	return true
}

// Push appends item using q.Cap() as the capacity limit.
func (q *PacketQueue[T]) Push(item T) bool {
	return q.TryPush(item, q.cap)
}

// Pop removes and returns the oldest queued element, zeroing its backing slot
// for GC.
func (q *PacketQueue[T]) Pop() (T, bool) {
	if q.count == 0 {
		var zero T
		return zero, false
	}
	item := q.buf[q.head]
	var zero T
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.count--
	if q.count == 0 {
		q.head = 0
	}
	return item, true
}

// Clear drops all queued elements and zeroes the backing slice slots for GC.
func (q *PacketQueue[T]) Clear() {
	clear(q.buf)
	q.head = 0
	q.count = 0
}

func (q *PacketQueue[T]) grow(minCap, maxCap int) {
	newCap := len(q.buf) * 2
	if newCap < 8 {
		newCap = 8
	}
	if newCap < minCap {
		newCap = minCap
	}
	if maxCap > 0 && newCap > maxCap {
		newCap = maxCap
	}
	next := make([]T, newCap)
	if q.count > 0 {
		first := len(q.buf) - q.head
		if first >= q.count {
			copy(next, q.buf[q.head:q.head+q.count])
		} else {
			copy(next, q.buf[q.head:])
			copy(next[first:], q.buf[:q.count-first])
		}
	}
	q.buf = next
	q.head = 0
}
