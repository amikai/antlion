package faultstate

import (
	"sync/atomic"
	"time"
)

// GateState mirrors wiretest.FaultConn's lifecycle state for sibling packages.
type GateState uint8

const (
	GateOpen GateState = iota
	GateClosed
	GateDisconnected
)

// DirSnapshot captures one direction's live fault, closure, deadline, and wake
// state on a wiretest.FaultConn.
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

// ConnSnapshot captures a read-only point-in-time snapshot of a
// wiretest.FaultConn.
type ConnSnapshot struct {
	Gate     GateState
	ClosedCh <-chan struct{}
	Read     DirSnapshot
	Write    DirSnapshot
}

// InspectConn returns a read-only snapshot of a *wiretest.FaultConn.
var InspectConn func(conn any) (ConnSnapshot, bool)

// TakeOutboundDrop atomically clears an outbound pending drop on a
// *wiretest.FaultConn if it matches expected (non-zero) and reports whether it
// was still pending.
var TakeOutboundDrop func(conn any, expected uint8) bool

// ArmDrop arms action in the specified direction on a *wiretest.FaultConn and
// returns a unique drop token plus an atomic flag set to true only when
// FaultConn actually consumes that drop.
var ArmDrop func(conn any, isRead bool, action uint8) (token uint64, consumed *atomic.Bool)

// ClearDropIfToken disarms the specified direction on a *wiretest.FaultConn
// only if its currently pending drop still carries token.
var ClearDropIfToken func(conn any, isRead bool, token uint64)

// DisconnectReset transitions a *wiretest.FaultConn into GateDisconnected and
// tears down its underlying connection with Reset (falling back to Close).
var DisconnectReset func(conn any) error
