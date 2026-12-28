//go:build !testkit_deadlock

package lock

import (
	"context"
	"sync"
)

const Enabled = false

type Mutex = sync.Mutex

type RWMutex = sync.RWMutex

type ChanMutex chan struct{}

func NewChanMutex() ChanMutex {
	return make(ChanMutex, 1)
}

func (m ChanMutex) Lock() {
	if m == nil {
		panic("lock: Lock of uninitialized ChanMutex")
	}
	m <- struct{}{}
}

func (m ChanMutex) LockContext(ctx context.Context) error {
	if m == nil {
		panic("lock: LockContext of uninitialized ChanMutex")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-m
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m ChanMutex) Unlock() {
	if m == nil {
		panic("lock: Unlock of uninitialized ChanMutex")
	}
	<-m
}
