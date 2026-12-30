package faultstate

import "time"

// GateState mirrors wiretest.FaultConn's lifecycle state for sibling packages.
type GateState uint8

const (
	GateOpen GateState = iota
	GateClosed
	GateDisconnected
)

// DirSnapshot captures one direction's live fault and closure state on a
// wiretest.FaultConn.
type DirSnapshot struct {
	Closed      bool
	Failing     bool
	FailErr     error
	Stalled     bool
	PendingDrop uint8
	Deadline    time.Time
}

// ConnSnapshot captures a read-only point-in-time snapshot of a
// wiretest.FaultConn.
type ConnSnapshot struct {
	Gate  GateState
	Read  DirSnapshot
	Write DirSnapshot
}

// InspectConn returns a read-only snapshot of a *wiretest.FaultConn.
var InspectConn func(conn any) (ConnSnapshot, bool)

// TakeOutboundDrop atomically clears an outbound pending drop on a
// *wiretest.FaultConn if it matches expected (non-zero) and reports whether it
// was still pending.
var TakeOutboundDrop func(conn any, expected uint8) bool

// ClearDrop atomically clears any pending drop on a *wiretest.FaultConn in the
// given direction (isRead=true for inbound, false for outbound) and reports
// whether a drop was still pending when cleared.
var ClearDrop func(conn any, isRead bool) bool
