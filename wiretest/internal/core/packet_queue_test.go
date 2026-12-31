package core

import (
	"runtime"
	"testing"
)

func TestPacketQueueWrapResizeAndGCClear(t *testing.T) {
	var q PacketQueue[int]
	q.Init(4)
	if q.Cap() != 4 || q.Len() != 0 {
		t.Fatalf("init state: cap=%d len=%d", q.Cap(), q.Len())
	}

	for i := 1; i <= 4; i++ {
		if !q.Push(i) {
			t.Fatalf("Push(%d) failed", i)
		}
	}
	if q.Push(5) {
		t.Fatal("Push(5) succeeded at capacity 4")
	}

	for want := 1; want <= 2; want++ {
		got, ok := q.Pop()
		if !ok || got != want {
			t.Fatalf("Pop() = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
	for i := 5; i <= 6; i++ {
		if !q.Push(i) {
			t.Fatalf("wrapped Push(%d) failed", i)
		}
	}

	if !q.TryPush(7, 10) || !q.TryPush(8, 10) {
		t.Fatal("TryPush growth failed")
	}
	q.SetCap(10)
	for i := 9; i <= 12; i++ {
		if !q.Push(i) {
			t.Fatalf("Push(%d) after SetCap(10) failed", i)
		}
	}
	if q.Push(13) {
		t.Fatal("Push(13) succeeded at cap 10")
	}

	q.SetCap(2)
	if q.Push(99) {
		t.Fatal("Push succeeded while Len > Cap")
	}

	for want := 3; want <= 12; want++ {
		got, ok := q.Pop()
		if !ok || got != want {
			t.Fatalf("Pop() = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("expected Pop on empty queue to return false")
	}

	var lazy PacketQueue[int]
	if !lazy.TryPush(42, 3) {
		t.Fatal("TryPush on zero PacketQueue failed")
	}
	if v, ok := lazy.Pop(); !ok || v != 42 {
		t.Fatalf("lazy Pop() = (%d, %v), want (42, true)", v, ok)
	}

	var ptrQ PacketQueue[*byte]
	ptrQ.Init(4)
	a, b := new(byte), new(byte)
	ptrQ.Push(a)
	ptrQ.Push(b)
	if _, ok := ptrQ.Pop(); !ok {
		t.Fatal("Pop failed")
	}
	if ptrQ.buf[0] != nil {
		t.Fatal("Pop did not zero vacated slot")
	}
	ptrQ.Clear()
	if ptrQ.Len() != 0 {
		t.Fatalf("Len after Clear = %d, want 0", ptrQ.Len())
	}
	for i, p := range ptrQ.buf {
		if p != nil {
			t.Fatalf("buf[%d] not zeroed after Clear", i)
		}
	}
	runtime.KeepAlive(a)
	runtime.KeepAlive(b)
}
