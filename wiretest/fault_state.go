package wiretest

import "github.com/amikai/testkit/wiretest/internal/faultstate"

func init() {
	faultstate.InspectConn = inspectFaultConn
	faultstate.TakeOutboundDrop = takeFaultConnOutboundDrop
	faultstate.ClearDrop = clearFaultConnDrop
}

func toFaultGateState(st gateState) faultstate.GateState {
	switch st {
	case gateClosed:
		return faultstate.GateClosed
	case gateDisconnected:
		return faultstate.GateDisconnected
	default:
		return faultstate.GateOpen
	}
}

func inspectFaultConn(conn any) (faultstate.ConnSnapshot, bool) {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil {
		return faultstate.ConnSnapshot{}, false
	}
	fc.mu.Lock()
	snap := faultstate.ConnSnapshot{
		Gate: toFaultGateState(fc.state),
		Read: faultstate.DirSnapshot{
			Closed:      fc.readClosed,
			Failing:     fc.readFault.mode == dirModeFail,
			FailErr:     fc.readFault.err,
			Stalled:     fc.readFault.mode == dirModeStall,
			PendingDrop: uint8(fc.readFault.drop),
			Deadline:    fc.readDeadline,
		},
		Write: faultstate.DirSnapshot{
			Closed:      fc.writeClosed,
			Failing:     fc.writeFault.mode == dirModeFail,
			FailErr:     fc.writeFault.err,
			Stalled:     fc.writeFault.mode == dirModeStall,
			PendingDrop: uint8(fc.writeFault.drop),
			Deadline:    fc.writeDeadline,
		},
	}
	fc.mu.Unlock()
	return snap, true
}

func takeFaultConnOutboundDrop(conn any, expected uint8) bool {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil {
		return false
	}
	fc.mu.Lock()
	matched := expected != 0 && fc.writeFault.drop == DropAction(expected)
	if matched {
		fc.writeFault.drop = DropNone
	}
	fc.mu.Unlock()
	return matched
}

func clearFaultConnDrop(conn any, isRead bool) bool {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil {
		return false
	}
	fc.mu.Lock()
	df := fc.dirFaultLocked(isRead)
	wasPending := df.drop != DropNone
	df.drop = DropNone
	fc.mu.Unlock()
	return wasPending
}
