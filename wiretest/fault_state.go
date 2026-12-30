package wiretest

import (
	"sync/atomic"

	"github.com/amikai/testkit/wiretest/internal/faultstate"
)

func init() {
	faultstate.InspectConn = inspectFaultConn
	faultstate.TakeOutboundDrop = takeFaultConnOutboundDrop
	faultstate.ArmDrop = armFaultConnDrop
	faultstate.ClearDropIfToken = clearFaultConnDropIfToken
	faultstate.DisconnectReset = disconnectResetFaultConn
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
		Gate:     toFaultGateState(fc.state),
		ClosedCh: fc.closedCh,
		Read: faultstate.DirSnapshot{
			Closed:      fc.readClosed,
			ClosedCh:    fc.readClosedCh,
			Failing:     fc.readFault.mode == dirModeFail,
			FailErr:     fc.readFault.err,
			Stalled:     fc.readFault.mode == dirModeStall,
			PendingDrop: uint8(fc.readFault.drop),
			Deadline:    fc.readDeadline,
			Wake:        fc.readWake,
		},
		Write: faultstate.DirSnapshot{
			Closed:      fc.writeClosed,
			ClosedCh:    fc.writeClosedCh,
			Failing:     fc.writeFault.mode == dirModeFail,
			FailErr:     fc.writeFault.err,
			Stalled:     fc.writeFault.mode == dirModeStall,
			PendingDrop: uint8(fc.writeFault.drop),
			Deadline:    fc.writeDeadline,
			Wake:        fc.writeWake,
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
		fc.writeFault.setDrop(DropNone, nil)
	}
	fc.mu.Unlock()
	return matched
}

func armFaultConnDrop(conn any, isRead bool, action uint8) (uint64, *atomic.Bool) {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil {
		return 0, nil
	}
	act := DropAction(action)
	if !act.valid() {
		panic("wiretest: invalid DropAction")
	}
	consumed := new(atomic.Bool)
	fc.mu.Lock()
	token := fc.dirFaultLocked(isRead).setDrop(act, consumed)
	fc.mu.Unlock()
	return token, consumed
}

func clearFaultConnDropIfToken(conn any, isRead bool, token uint64) {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil || token == 0 {
		return
	}
	fc.mu.Lock()
	df := fc.dirFaultLocked(isRead)
	if df.dropToken == token {
		df.setDrop(DropNone, nil)
	}
	fc.mu.Unlock()
}

func disconnectResetFaultConn(conn any) error {
	fc, ok := conn.(*FaultConn)
	if !ok || fc == nil {
		return nil
	}
	fc.mu.Lock()
	needClose, useReset := fc.disconnectDropLocked(DropReset)
	fc.mu.Unlock()
	if needClose {
		_, err := fc.teardownUnderlying(useReset, true)
		return err
	}
	return nil
}
