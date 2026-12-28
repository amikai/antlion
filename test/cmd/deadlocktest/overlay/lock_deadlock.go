package lock

import (
	"context"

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
	orderMu deadlock.RWMutex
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
	m.state.orderMu.RLock()
	ch := m.state.ch
	m.state.orderMu.RUnlock()
	ch <- struct{}{}
	m.state.orderMu.RLock()
}

func (m ChanMutex) LockContext(ctx context.Context) error {
	if m.state == nil {
		panic("lock: LockContext of uninitialized ChanMutex")
	}
	m.state.orderMu.RLock()
	ch := m.state.ch
	err := ctx.Err()
	m.state.orderMu.RUnlock()
	if err != nil {
		return err
	}
	select {
	case ch <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-ch
			return err
		}
		m.state.orderMu.RLock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m ChanMutex) Unlock() {
	if m.state == nil {
		panic("lock: Unlock of uninitialized ChanMutex")
	}
	m.state.orderMu.RUnlock()
	<-m.state.ch
}
