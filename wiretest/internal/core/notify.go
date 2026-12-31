package core

import "time"

// NotifyChan wakes all current waiters on *ch by closing it and replacing it
// with a fresh open channel. Callers must hold the lock guarding *ch.
func NotifyChan(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

// WaitDeadline blocks until stop, ch1, ch2, or ch3 is closed, or until dl
// elapses. It returns true iff stop fired. If dl is non-zero and already
// expired, it returns false immediately without blocking.
func WaitDeadline(dl time.Time, stop, ch1, ch2, ch3 <-chan struct{}) bool {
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
	case <-stop:
		return true
	case <-ch1:
	case <-ch2:
	case <-ch3:
	case <-timerC:
	}
	return false
}

// WaitDeadline7 blocks until any of ch1..ch7 is closed, or until dl elapses.
// If dl is non-zero and already expired, it returns immediately without
// blocking.
func WaitDeadline7(dl time.Time, ch1, ch2, ch3, ch4, ch5, ch6, ch7 <-chan struct{}) {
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

func chanClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
