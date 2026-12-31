package streamctl

import (
	"time"
)

// GateState mirrors a stream connection's lifecycle state for sibling packages.
type GateState uint8

const (
	GateOpen GateState = iota
	GateClosed
	GateDisconnected
	GateAborted
)

// DirSnapshot captures one direction's live fault, closure, deadline, and wake
// state on a stream connection.
type DirSnapshot struct {
	Closed      bool
	ClosedCh    <-chan struct{}
	Failing     bool
	FailErr     error
	Stalled     bool
	PendingDrop uint8
	Deadline    time.Time
	Wake        <-chan struct{}
	BaseWake    <-chan struct{}
	CancelCh    <-chan struct{}
}

// Snapshot captures a read-only point-in-time snapshot of a stream connection.
type Snapshot struct {
	Gate     GateState
	AbortErr error
	ClosedCh <-chan struct{}
	Read     DirSnapshot
	Write    DirSnapshot
}
