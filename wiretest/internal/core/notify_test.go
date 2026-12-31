package core

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestNotifyChan(t *testing.T) {
	ch := make(chan struct{})
	orig := ch
	NotifyChan(&ch)
	select {
	case <-orig:
	default:
		t.Fatal("expected previous channel to be closed")
	}
	if ch == orig {
		t.Fatal("expected channel to be replaced")
	}
	select {
	case <-ch:
		t.Fatal("expected replacement channel to be open")
	default:
	}
}

func TestWaitDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		ch1 := make(chan struct{})
		ch2 := make(chan struct{})
		ch3 := make(chan struct{})

		past := time.Now().Add(-time.Second)
		if WaitDeadline(past, stop, ch1, ch2, ch3) {
			t.Fatal("expected false on expired deadline")
		}

		close(stop)
		if !WaitDeadline(time.Time{}, stop, ch1, ch2, ch3) {
			t.Fatal("expected true when stop closed")
		}

		stop = make(chan struct{})
		close(ch2)
		if WaitDeadline(time.Time{}, stop, ch1, ch2, ch3) {
			t.Fatal("expected false when non-stop channel closed")
		}

		ch2 = make(chan struct{})
		start := time.Now()
		dl := start.Add(50 * time.Millisecond)
		if WaitDeadline(dl, stop, ch1, ch2, ch3) {
			t.Fatal("expected false on deadline expiry")
		}
		if got := time.Since(start); got != 50*time.Millisecond {
			t.Fatalf("elapsed = %v, want 50ms", got)
		}
	})
}

func TestWaitDeadline7(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		chs := make([]chan struct{}, 7)
		for i := range chs {
			chs[i] = make(chan struct{})
		}

		WaitDeadline7(time.Now().Add(-time.Millisecond), chs[0], chs[1], chs[2], chs[3], chs[4], chs[5], chs[6])

		done := make(chan struct{})
		go func() {
			WaitDeadline7(time.Time{}, chs[0], chs[1], chs[2], chs[3], chs[4], chs[5], chs[6])
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("returned before any channel closed")
		default:
		}
		close(chs[6])
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("did not wake when ch7 closed")
		}

		chs[6] = make(chan struct{})
		start := time.Now()
		WaitDeadline7(start.Add(25*time.Millisecond), chs[0], chs[1], chs[2], chs[3], chs[4], chs[5], chs[6])
		if got := time.Since(start); got != 25*time.Millisecond {
			t.Fatalf("elapsed = %v, want 25ms", got)
		}
	})
}
