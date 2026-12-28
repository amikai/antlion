package lock

import (
	"context"
	"runtime"
	"sync/atomic"

	deadlock "github.com/sasha-s/go-deadlock"
)

const Enabled = true

func init() {
	// Disable wait-timeout timers and timer pooling so testing/synctest
	// bubbles never see cross-bubble timers or background callbacks,
	// while keeping AB-BA lock-order cycle and recursive-lock detection active.
	deadlock.Opts.DeadlockTimeout = 0
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
}

type Mutex = deadlock.Mutex

type RWMutex = deadlock.RWMutex

type chanMutexState struct {
	ch      chan struct{}
	owner   atomic.Int64
	orderMu deadlock.Mutex
}

type ChanMutex struct {
	state *chanMutexState
}

func NewChanMutex() ChanMutex {
	return ChanMutex{
		state: &chanMutexState{
			ch: make(chan struct{}, 1),
		},
	}
}

func (m ChanMutex) Lock() {
	if m.state == nil {
		panic("lock: Lock of uninitialized ChanMutex")
	}
	gid := currentGoroutineID()
	if gid != 0 && m.state.owner.Load() == gid {
		m.state.orderMu.Lock()
	}
	m.state.ch <- struct{}{}
	m.state.orderMu.Lock()
	m.state.owner.Store(gid)
}

func (m ChanMutex) LockContext(ctx context.Context) error {
	if m.state == nil {
		panic("lock: LockContext of uninitialized ChanMutex")
	}
	gid := currentGoroutineID()
	if gid != 0 && m.state.owner.Load() == gid {
		m.state.orderMu.Lock()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.state.ch <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-m.state.ch
			return err
		}
		m.state.orderMu.Lock()
		m.state.owner.Store(gid)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m ChanMutex) Unlock() {
	if m.state == nil {
		panic("lock: Unlock of uninitialized ChanMutex")
	}
	m.state.owner.Store(0)
	m.state.orderMu.Unlock()
	<-m.state.ch
}

func currentGoroutineID() int64 {
	var buf [128]byte
	b := buf[:runtime.Stack(buf[:], false)]
	const prefix = "goroutine "
	if len(b) <= len(prefix) || string(b[:len(prefix)]) != prefix {
		return 0
	}
	b = b[len(prefix):]
	var id int64
	i := 0
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		id = id*10 + int64(b[i]-'0')
		i++
	}
	if i == 0 || i >= len(b) || b[i] != ' ' {
		return 0
	}
	return id
}
