package streamctl

import (
	"net"
	"sync/atomic"
	"time"
)

// GateState mirrors a stream connection's lifecycle state for sibling packages.
type GateState uint8

const (
	GateOpen GateState = iota
	GateClosed
	GateDisconnected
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
}

// Snapshot captures a read-only point-in-time snapshot of a stream connection.
type Snapshot struct {
	Gate     GateState
	ClosedCh <-chan struct{}
	Read     DirSnapshot
	Write    DirSnapshot
}

// Backend exposes internal fault-control synchronization for wiretest/explore
// without polluting wiretest's public API.
type Backend interface {
	// Key returns the canonical connection pointer (*StreamConn or *FaultConn)
	// for identity tracking across maps.
	Key() any
	Inspect() Snapshot
	TakeOutboundDrop(expected uint8) bool
	ArmDrop(isRead bool, action uint8) (token uint64, consumed *atomic.Bool)
	ClearDropIfToken(isRead bool, token uint64)
	DisconnectReset() error
}

// Resolve returns a typed Backend for c if c is a *wiretest.StreamConn or
// *wiretest.FaultConn. Registered by wiretest's init().
var Resolve func(c net.Conn) (Backend, bool)
