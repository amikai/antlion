// These tests are opt-in. Each subtest runs a real checker on a temporary
// copy of the Go package and skill. The fairness control changes only the staged model.
package verification

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

type edit struct{ before, after string }

type mutation struct {
	name, file     string
	edits          []edit
	fact, property string
}

var wire = []mutation{
	{"notify-close", "packet.go", []edit{{"close(*ch)", ""}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"notify-order", "packet.go", []edit{{"close(*ch)\n\t*ch = make(chan struct{})", "*ch = make(chan struct{})\n\tclose(*ch)"}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"half-lock-order", "pipe.go", []edit{{"first.order > second.order", "false"}}, "LockHalvesOrdersByHalfOrder", "NoLockOrderCycle"},
	{"pipehalf-locks-net-mu", "pipe.go", []edit{{"h.inflightBytes += chunk\n\t\t\t\t\ttotal += chunk", "h.inflightBytes += chunk\n\t\t\t\t\th.tracker.fire()\n\t\t\t\t\ttotal += chunk"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"pipehalf-direct-net-mu-lock", "pipe.go", []edit{{"h.inflightBytes += chunk\n\t\t\t\t\ttotal += chunk", "h.inflightBytes += chunk\n\t\t\t\t\tvar n *Net\n\t\t\t\t\tn.mu.Lock()\n\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t\ttotal += chunk"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"busy-reader", "pipe.go", []edit{{"writeClosedCh = nil\n\t\t\treadable = nil", "readable = nil"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"busy-writer", "pipe.go", []edit{{"h.writeFree, h.writeWake\n\t\treadClosedCh := h.readClosedCh\n\t\tif h.revBlocked || h.readClosed {", "h.writeFree, h.writeWake\n\t\treadClosedCh := h.readClosedCh\n\t\tif h.blocked {"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"inflight-close-spin", "pipe.go", []edit{{`else if h.writeClosed && len(h.inflight) > 0 {`, `else if false && h.writeClosed && len(h.inflight) > 0 {`}}, "InflightCloseOmitsPeerClose", "NoSynctestBusySpin"},
	{"partition-leak", "pipe.go", []edit{{"!h.blocked && !h.revBlocked && h.readClosed", "!h.blocked && h.readClosed"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"reset-direction", "pipe.go", []edit{{"!h.revBlocked && h.readReset", "!h.blocked && h.readReset"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"refusal-leak", "net.go", []edit{{"if d.blocked {\n\t\t\tblocked", "if false {\n\t\t\tblocked"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"pending-dial-wake", "net.go", []edit{{"notifyChan(&pd.blockWake)", ""}}, "BlockWakesPendingDial", "NoStrandedWaiterAfterHealOrClose"},
	{"accept-wake", "net.go", []edit{{"notifyChan(&ln.acceptWake)", ""}}, "QueuedDialWakesAccept", "NoStrandedWaiterAfterHealOrClose"},
	{"ended-dial", "net.go", []edit{{"if pd.ended() {\n\t\t\t\tcontinue\n\t\t\t}", ""}}, "AcceptSkipsEndedDials", "AcceptClaimsLiveDial"},
	{"orphaned-dial", "net.go", []edit{{"n.syncPendingDialsLocked(n.refusedDials)", ""}}, "RulesReachOrphanedDials", "NoStrandedWaiterAfterHealOrClose"},
	{"context-under-lock", "net.go", []edit{{"if chanClosed(ctxDone) {\n\t\tn.mu.Unlock()", "if ctx.Err() != nil {\n\t\tn.mu.Unlock()"}}, "ContextsCalledOutsideNetMu", "NoLockOrderCycle"},
	{"forgotten-eof", "pipe.go", []edit{{"h.readErr = io.EOF", ""}}, "ObservedPeerSignalsStick", "ObservedSignalPersists"},
	{"one-sided-reset", "pipe.go", []edit{{"c.r.noteReadReset()", ""}}, "ResetCarriedToOtherHalf", "ObservedSignalPersists"},
	{"heal-reverse", "net.go", []edit{{"\t\tst.srvToCli.setBlocked(toCli, toSrv)\n", ""}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"rejoin-wake", "net.go", []edit{{"delete(n.isolated, sel)\n\tn.syncActiveStreamsLocked()\n\tnotifyChan(&n.partWake)", "delete(n.isolated, sel)\n\tn.syncActiveStreamsLocked()"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"heal-wake", "pipe.go", []edit{{"if !v || !rev {\n\t\tnotifyChan(&h.readWake)", "if !v || !rev {"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-wake", "pipe.go", []edit{{"notifyChan(&h.writeWake)\n\treturn false", "return false"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-write-wake", "pipe.go", []edit{{"notifyChan(&h.readWake)\n\treturn false", "return false"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"reset-buffer", "pipe.go", []edit{{"h.writeReset = true\n\th.buf = bytes.Buffer{}", "h.writeReset = true"}}, "HalfClosePreservesAndResetDiscards", "HalfCloseAndResetSemantics"},
	{"inflight-early-eof", "pipe.go", []edit{{"if len(h.inflight) > 0 {\n\t\t\t\tnextDeliver = h.inflight[0].deliverAt", "if false && len(h.inflight) > 0 {\n\t\t\t\tnextDeliver = h.inflight[0].deliverAt"}}, "InflightPreservedBeforeEOF", "HalfCloseAndResetSemantics"},
	{"inflight-close-read-leak", "pipe.go", []edit{{"if !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len() + h.inflightBytes\n\t\t}", "if !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len()\n\t\t}"}}, "InflightDeadBytesAccountedOnClose", "HalfCloseAndResetSemantics"},
	{"reset-after-close", "pipe.go", []edit{{"c.w.writeConnState = connLifeClosed\n\tif !c.r.readClosed || !c.w.writeClosed {", "c.w.writeConnState = connLifeClosed\n\tif true {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"linger-reset-after-close", "pipe.go", []edit{{"if c.r.lingerZero && (!c.r.readClosed || !c.w.writeClosed) {", "if c.r.lingerZero {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"port-leak", "net.go", []edit{{"delete(n.streams, srvConn)\n\tdelete(n.tcpClientPorts, localAP)", "delete(n.streams, srvConn)"}}, "StreamTeardownUnregistersFromNet", "StreamRegistryCleanOnTeardown"},
	{"close-under-lock", "net.go", []edit{{"clear(n.tcpClientPorts)\n\t}", "clear(n.tcpClientPorts)\n\t\tn.wg.Wait()\n\t}"}}, "NetCloseAndSchedulerExitCleanly", "NoSchedulerCloseDeadlock"},
	{"scheduler-spin", "net.go", []edit{{"case <-wake:\n\t\t\t\tcontinue", "default:\n\t\t\t\tcontinue\n\t\t\tcase <-wake:\n\t\t\t\tcontinue"}}, "SchedulerSelectsWithoutDefaultSpin", "NoSchedulerBusySpin"},
	{"lazy-start", "net.go", []edit{{"vn.flushDueLocked(now)\n\tif len(vn.inflight)", "if len(vn.inflight)"}}, "SchedulerFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"timer-wake", "net.go", []edit{{"notifyChan(&vn.schedWake)", ""}}, "SchedulerWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"reader-wake", "net.go", []edit{{"notifyChan(&dst.readable)", ""}}, "DeliverNotifiesReadable", "NoStrandedPacketOrReader"},
	{"queue-cap", "net.go", []edit{{"len(dst.queue) >= qCap", "len(dst.queue) > qCap"}}, "DeliverEnforcesQueueCap", "QueueBoundAndDeliveryAccounting"},
	{"release-lazy-start", "net.go", []edit{{"\tn.flushDueLocked(now)\n\tif len(n.inflight)", "\tif len(n.inflight)"}}, "ReleaseFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"release-timer-wake", "net.go", []edit{{"notifyChan(&n.schedWake)", ""}}, "ReleaseWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"release-all-retained", "net.go", []edit{{"releasing := n.held\n\tn.held = nil", "releasing := n.held"}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-retained", "net.go", []edit{{"if len(kept) == 0 {\n\t\t\tn.held = nil", "if len(kept) == 0 {"}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-untrimmed", "net.go", []edit{{"n.held = kept", ""}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-all-empty", "net.go", []edit{{"releasing := n.held\n", "releasing := n.held[:0]\n"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-empty", "net.go", []edit{{"releasing = append(releasing, hp)", "releasing = append(releasing, hp)[:0]"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-partition-drop", "net.go", []edit{{"n.pktStats.Partitioned++\n\t\t\tcontinue", "continue"}}, "HoldReleaseConservesAccounting", "QueueBoundAndDeliveryAccounting"},
	{"close-once-no-close", "fault.go", []edit{{"defer close(done)", ""}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"close-once-no-cache", "fault.go", []edit{{"c.err = fn()\n\treturn c.err", "return fn()"}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"teardown-no-inflight-wait", "fault.go", []edit{{"if wait := f.closeInFlight; wait != nil {\n\t\t\tf.closeMu.Unlock()\n\t\t\t<-wait\n\t\t\tcontinue\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"teardown-no-cache", "fault.go", []edit{{"if f.closedUnderlying {\n\t\t\terr := f.closeErr\n\t\t\tf.closeMu.Unlock()\n\t\t\treturn true, err\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"run-teardown-no-close-inflight", "fault.go", []edit{{"f.closeInFlight = nil\n\t\tclose(inFlight)", "f.closeInFlight = nil"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"run-teardown-cache-unconditional", "fault.go", []edit{{"if closed {\n\t\t\tf.closedUnderlying = true\n\t\t\tf.closeErr = err\n\t\t}", "f.closedUnderlying = true\n\t\tf.closeErr = err"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"reset-unsupported-closes-gate", "fault.go", []edit{{"closed, err := f.teardownUnderlying(true, false)\n\tif !closed {\n\t\treturn err\n\t}", "_, err := f.teardownUnderlying(true, false)"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-unsupported-fallback-close", "fault.go", []edit{{"if !allowFallback {\n\t\t\treturn false, err\n\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-linger-unsupported-closes", "fault.go", []edit{{"if errors.Is(err, errors.ErrUnsupported) {\n\t\t\t\t\treturn true, err\n\t\t\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-close-unsupported-conflated", "fault.go", []edit{{"return false, c.Close()", "return true, c.Close()"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"accept-reverse-order", "net.go", []edit{{"for i, pd := range l.pending {", "for i := len(l.pending) - 1; i >= 0; i-- {\n\t\t\tpd := l.pending[i]"}}, "AcceptIteratesPendingInFIFOOrder", "PendingFIFOAndNoHOLBlocking"},
	{"unregister-keeps-blocked-ln", "net.go", []edit{{"if bd.handshaking {\n\t\t\t\tif !bd.blocked {\n\t\t\t\t\tbd.closeErr = syscall.ECONNREFUSED\n\t\t\t\t}\n\t\t\t\tbd.ln = nil\n\t\t\t} else {\n\t\t\t\tbd.ln = n.openTCPListenerLocked(bd.srvAP)\n\t\t\t}", "if bd.handshaking {\n\t\t\t\tif !bd.blocked {\n\t\t\t\t\tbd.closeErr = syscall.ECONNREFUSED\n\t\t\t\t}\n\t\t\t}"}}, "UnregisterClearsBlockedDialListenerAndRetainsRefused", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-record", "net.go", []edit{{"n.recordTCPBlockedTimeoutLocked(pd.ln, pd.blockedByPart)", ""}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-swap-held", "net.go", []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-listener-stats", "net.go", []edit{{"if ln != nil {\n\t\tln.mu.Lock()\n\t\tif partitioned {\n\t\t\tln.stats.Partitioned++\n\t\t} else {\n\t\t\tln.stats.Held++\n\t\t}\n\t\tln.mu.Unlock()\n\t}", ""}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"resolve-no-drain-done", "net.go", []edit{{"defer func() {\n\t\tif !stop() {\n\t\t\t<-done\n\t\t}\n\t}()", "defer stop()"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"resolve-no-post-close-check", "net.go", []edit{{"if n.closeCtx.Err() != nil {\n\t\treturn nil, false, &net.OpError{Op: \"dial\", Net: proto, Err: net.ErrClosed}\n\t}", ""}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"net-close-no-cancel", "net.go", []edit{{"n.mu.Unlock()\n\tn.closeCancel()", "n.mu.Unlock()"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"refuse-skips-blocked-dials", "net.go", []edit{{"n.refuseMatchingDialsLocked(n.blockedDials)", ""}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"refuse-split-lock", "net.go", []edit{{"for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.syncActiveStreamsLocked()", "for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.mu.Unlock()\n\tn.mu.Lock()\n\tn.syncActiveStreamsLocked()"}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"handshake-skip-delay", "net.go", []edit{{"if dialC2SCfg.HandshakeDelay > 0 {", "if false && dialC2SCfg.HandshakeDelay > 0 {"}}, "HandshakeWaitsOutsideNetMuAndRespectsBlockers", "HandshakeRespectsTimerAndBlockers"},
	{"handshake-watch-closed-ln-while-blocked", "net.go", []edit{{"if pd.blocked {\n\t\t\tlnClosed = nil\n\t\t}", "if false {\n\t\t\tlnClosed = nil\n\t\t}"}}, "HandshakeBlockedIgnoresClosedListener", "HandshakeRespectsTimerAndBlockers"},
	{"on-packet-under-lock", "net.go", []edit{{"vn.mu.Unlock()\n\t\taction = hook(info)\n\t\tvn.mu.Lock()", "action = hook(info)"}}, "OnPacketHookCalledOutsideNetMu", "OnPacketHookOutsideNetMu"},
	{"on-accept-under-lock", "net.go", []edit{{"\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t\tfault = runOnAcceptHook(hook, info, pd.accepted)\n\t\t\t\t\tn.mu.Lock()", "\t\t\t\t\tfault = runOnAcceptHook(hook, info, pd.accepted)"}}, "OnAcceptHookCalledOutsideNetMu", "OnAcceptHookOutsideNetMu"},
	{"on-accept-under-listener-lock", "net.go", []edit{{"\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t\tfault = runOnAcceptHook(hook, info, pd.accepted)\n\t\t\t\t\tn.mu.Lock()", "\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t\tl.mu.Lock()\n\t\t\t\t\tfault = runOnAcceptHook(hook, info, pd.accepted)\n\t\t\t\t\tl.mu.Unlock()\n\t\t\t\t\tn.mu.Lock()"}}, "OnAcceptHookCalledOutsideNetMu", "OnAcceptHookOutsideNetMu"},
	{"on-accept-close-skips-srv-conn", "net.go", []edit{{"\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}", "\tfor _, st := range streams {\n\t\t_ = st.cliConn.Close()\n\t}"}}, "NetCloseClosesAcceptedStream", "OnAcceptHookOutsideNetMu"},
}

const ctxGuard = "if se.ctx.Err() != nil {\n\t\ts.mu.Unlock()\n\t\treturn sessionAborted\n\t}\n\trep, effect"
const lockPair = "se.wmu.Lock()\n\tdefer se.wmu.Unlock()\n\ts.mu.Lock()\n\t" + ctxGuard

var netconf = []mutation{
	{"timer-no-rollback", "server.go", []edit{{"s.rollbackConfirmedLocked()", ""}}, "ConfirmTimerCallsRollback", "ConfirmedCommitEventuallyResolves"},
	{"timer-stale", "server.go", []edit{{"s.confirmed == cc && !s.closed", "s.confirmed != nil && !s.closed"}}, "ConfirmTimerChecksIdentity", "TimeoutEffects"},
	{"inverted-locks", "session.go", []edit{{lockPair, "s.mu.Lock()\n\tse.wmu.Lock()\n\tdefer se.wmu.Unlock()\n\t" + ctxGuard}}, "RespondLockOrder", "NoLockOrderCycle"},
	{"stale-lock", "session.go", []edit{{"se.srv.releaseLocksLocked(se.id)", ""}}, "TeardownReleasesLocks", "NoDeadSessionHoldsLock"},
	{"dirty-lock", "ops.go", []edit{{"if ds == Candidate && s.candidate != nil {", "if false {"}}, "LockRejectsDirtyCandidate", "CandidateLockAndRollbackSafety"},
	{"foreign-confirm-lock", "ops.go", []edit{{"cc != nil && cc.sessionID != se.id", "cc != nil && cc.sessionID == se.id"}}, "LockRejectsForeignConfirmedCommit", "RunningLockExcludesForeignConfirmedCommit"},
	{"foreign-lock", "ops.go", []edit{{"held && owner != se.id", "held && owner == se.id"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"copy-config-readable", "ops.go", []edit{{"\t\ttarget, rerr := se.writableLocked(targetRef, Running, Candidate, Startup)", "\t\ttarget, rerr := s.readableLocked(targetRef, \"target\")"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"edit-config-unchecked-err", "ops.go", []edit{{"target, rerr := se.writableLocked(targetRef, Running, Candidate)\n\tif rerr != nil {\n\t\treturn errorReply(*rerr)\n\t}", "target, _ := se.writableLocked(targetRef, Running, Candidate)"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"discard-changes-unlocked", "ops.go", []edit{{"\tcase \"discard-changes\":\n\t\tif rerr := se.notLockedByOtherLocked(Candidate); rerr != nil {\n\t\t\treturn errorReply(*rerr), effectNone\n\t\t}", "\tcase \"discard-changes\":"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"cancelled-rpc", "session.go", []edit{{ctxGuard, "rep, effect"}}, "RespondChecksCtxUnderSrvMu", "RPCEffectAtomicity"},
	{"missing-record", "session.go", []edit{{"s.rpcs = append(s.rpcs, rec)", ""}}, "RespondRecordsUnderSrvMu", "RPCEffectAtomicity"},
	{"notification-order", "session.go", []edit{
		{lockPair, "s.mu.Lock()\n\t" + ctxGuard},
		{"se.writeLocked(rep.render(p.env))", "se.write(rep.render(p.env))"},
	}, "RespondLockOrder", "NotificationFramingOrder"},
	{"sync-mutex", "session.go", []edit{
		{"\"github.com/amikai/testkit/internal/lock\"", "\"sync\""},
		{"wmu lock.ChanMutex", "wmu sync.Mutex"},
		{"wmu:       lock.NewChanMutex(),", ""},
	}, "WmuIsChannelMutex", "SynctestWmuDurableBlocking"},
	{"release-helper", "session.go", []edit{{"if owner == id {", "if owner != id {"}}, "TeardownReleasesLocks", "NoDeadSessionHoldsLock"},
	{"no-rollback", "session.go", []edit{{"se.srv.rollbackConfirmedLocked()", ""}}, "TeardownRollsBackConfirmed", "ConfirmedCommitSafety"},
	{"rollback-helper", "server.go", []edit{{"s.confirmed = nil\n\ts.running = cc.rollbackRunning", "s.running = cc.rollbackRunning"}}, "TeardownRollsBackConfirmed", "ConfirmedCommitSafety"},
	{"rollback-candidate", "server.go", []edit{{"s.running = cc.rollbackRunning", "s.running = cc.rollbackRunning\n\ts.candidate = nil"}}, "RollbackPreservesCandidate", "TimeoutEffects"},
}

type fairnessControl struct {
	name, model, property, remove, witness string
}

var schedulerControls = []fairnessControl{
	{"close-fairness", "WiretestScheduler", "CloseEventuallyCompletes", `/\ WF_vars(NetCloseFinishWgWait)`, `closePC = "wait_wg"`},
	{"packet-fairness", "WiretestScheduler", "PacketsEventuallySettle", `/\ WF_vars(SchedulerWakeFromSelect)`, `schedPC = "wait_timer"`},
	{"reader-fairness", "WiretestScheduler", "ReaderEventuallyReturns", `/\ WF_vars(ResumeReader)`, `readPC = "waiting"`},
}

var faultTeardownControls = []fairnessControl{
	{"teardown-fairness", "WiretestFaultTeardown", "FaultTeardownEventuallyCompletes", `/\ \A c \in Callers : WF_vars(TeardownProgress(c))`, `tdPC =`},
}

var dialQueueControls = []fairnessControl{
	{"resolve-close-fairness", "WiretestDialQueue", "ResolveEventuallyExitsOnClose", `/\ WF_vars(AfterFuncComplete)`, `netClosed = TRUE`},
}

var waitforControls = []fairnessControl{
	{"match-fairness", "WaitForNotification", "WaiterEventuallyReturnsOnMatch", `/\ WF_vars(WaiterWakeOnChan)`, `wPC = "select"`},
	{"abort-fairness", "WaitForNotification", "WaiterEventuallyReturnsOnAbort", `/\ WF_vars(WaiterWakeOnCtx)`, `ctxCanceled = TRUE`},
}

var waitforPackages = []string{
	"dnstest", "modbustest", "netconftest", "ntptest", "radiustest",
	"restconftest", "smtptest", "snmptest", "sshtest", "syslogtest", "tacacstest",
}

var waitfor = []mutation{
	{"broadcast-no-close", "dnstest/server.go", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t\ts.notify = make(chan struct{})\n\t}", "\tif s.notify != nil {\n\t\ts.notify = make(chan struct{})\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"broadcast-replace-before-close", "netconftest/server.go", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}\n\ts.notify = make(chan struct{})", "\ts.notify = make(chan struct{})\n\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"record-no-broadcast-restconf", "restconftest/server.go", []edit{{"\t\t\tStatusCode:    ex.StatusCode,\n\t\t})\n\t\ts.broadcastLocked()", "\t\t\tStatusCode:    ex.StatusCode,\n\t\t})"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-modbus", "modbustest/server.go", []edit{{"\t\tres := s.core.commit(prep)\n\t\ts.broadcastLocked()\n\t\ts.mu.Unlock()", "\t\tres := s.core.commit(prep)\n\t\ts.mu.Unlock()"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-netconf", "netconftest/session.go", []edit{{"func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n\ts.broadcastLocked()\n}", "func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n}"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"reset-no-gen-smtp", "smtptest/server.go", []edit{{"\ts.msgs = nil\n\ts.gen++\n\ts.broadcastLocked()", "\ts.msgs = nil\n\ts.broadcastLocked()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"reset-no-broadcast-syslog", "syslogtest/server.go", []edit{{"\ts.core.reset()\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\ts.core.reset()\n\ts.mu.Unlock()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"close-no-broadcast-ntp", "ntptest/server.go", []edit{{"\tcancel, conn := s.cancel, s.Conn\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\tcancel, conn := s.cancel, s.Conn\n\ts.mu.Unlock()"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"failserve-no-broadcast-radius", "radiustest/server.go", []edit{{"\tif !s.closed && s.serveErr == nil {\n\t\ts.serveErr = err\n\t\ts.broadcastLocked()\n\t}", "\tif !s.closed && s.serveErr == nil {\n\t\ts.serveErr = err\n\t}"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"serve-inline-no-broadcast-ssh", "sshtest/server.go", []edit{{"\t\t\t\tif !closed && s.serveErr == nil {\n\t\t\t\t\ts.serveErr = err\n\t\t\t\t\ts.broadcastLocked()\n\t\t\t\t}", "\t\t\t\tif !closed && s.serveErr == nil {\n\t\t\t\t\ts.serveErr = err\n\t\t\t\t}"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"chan-snapshot-outside-mu-syslog", "syslogtest/server.go", []edit{{"\t\tclosed := s.closed\n\t\tserveErr := s.serveErr\n\t\tch := s.waitChanLocked()\n\t\ts.mu.Unlock()", "\t\tclosed := s.closed\n\t\tserveErr := s.serveErr\n\t\ts.mu.Unlock()\n\t\tch := s.waitChanLocked()"}}, "WaitForSnapshotsChanUnderMu", "NoLostWakeup"},
	{"gen-no-cursor-reset-netconf", "netconftest/server.go", []edit{{"\t\t} else if s.rpcGen != gen {\n\t\t\tgen = s.rpcGen\n\t\t\tnext = 0\n\t\t}", "\t\t} else if s.rpcGen != gen {\n\t\t\tgen = s.rpcGen\n\t\t}"}}, "WaitForResetsCursorOnGenChange", "ResetAllowsPostResetMatch"},
	{"gen-no-cursor-reset-ssh", "sshtest/server.go", []edit{{"\t\tif s.commandGen != gen {\n\t\t\tgen = s.commandGen\n\t\t\tnext = 0\n\t\t}", "\t\tif s.commandGen != gen {\n\t\t\tgen = s.commandGen\n\t\t}"}}, "WaitForResetsCursorOnGenChange", "ResetAllowsPostResetMatch"},
	{"ctx-direct-return-tacacs", "tacacstest/server.go", []edit{{"\t\tcase <-ctx.Done():\n\t\t\t// Scan once more: a request recorded by now must win over ctx.\n\t\t\tctxErr = ctx.Err()", "\t\tcase <-ctx.Done():\n\t\t\treturn RecordedRequest{}, fmt.Errorf(\"tacacstest: WaitForRequest failed: %w\", ctx.Err())"}}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ctx-read-after-unlock-snmp-agent", "snmptest/agent.go", []edit{
		{"\t\t// Read before the scan, so a record stored before ctx ended still wins.\n\t\tctxErr := ctx.Err()\n\t\ta.mu.Lock()", "\t\ta.mu.Lock()"},
		{"\t\tch := a.waitChanLocked()\n\t\ta.mu.Unlock()", "\t\tch := a.waitChanLocked()\n\t\ta.mu.Unlock()\n\t\tctxErr := ctx.Err()"},
	}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ctx-direct-return-snmp-trap", "snmptest/trap.go", []edit{{"\t\tselect {\n\t\tcase <-ch:\n\t\tcase <-ctx.Done():\n\t\t}", "\t\tselect {\n\t\tcase <-ch:\n\t\tcase <-ctx.Done():\n\t\t\treturn Trap{}, fmt.Errorf(\"snmptest: WaitFor failed: %w\", ctx.Err())\n\t\t}"}}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ooo-slice-cursor-dns", "dnstest/server.go", []edit{{"\t\tfor _, q := range s.core.queries {\n\t\t\tif _, ok := seen[q.Seq]; ok {\n\t\t\t\tcontinue\n\t\t\t}\n\t\t\tif seen == nil {\n\t\t\t\tseen = make(map[int]struct{})\n\t\t\t}\n\t\t\tseen[q.Seq] = struct{}{}\n\t\t\tbatch = append(batch, cloneRecordedQuery(q))\n\t\t}", "\t\tfor _, q := range s.core.queries[len(seen):] {\n\t\t\tif seen == nil {\n\t\t\t\tseen = make(map[int]struct{})\n\t\t\t}\n\t\t\tseen[q.Seq] = struct{}{}\n\t\t\tbatch = append(batch, cloneRecordedQuery(q))\n\t\t}"}}, "OutOfOrderServersTrackSeenSeq", "OutOfOrderRecordNotSkipped"},
	{"append-only-uses-insert-restconf", "restconftest/server.go", []edit{{"\t\ts.requests = append(s.requests, RecordedRequest{\n\t\t\tSeq:           ex.Seq,", "\t\ts.requests = slices.Insert(s.requests, 0, RecordedRequest{\n\t\t\tSeq:           ex.Seq,"}}, "OutOfOrderServersTrackSeenSeq", "OutOfOrderRecordNotSkipped"},
}

type fizzbeeMutation struct {
	name     string
	file     string
	edits    []edit
	property string
	wantAny  []string
}

const (
	fizzbeeModelMutationName     = "fizzbee-unblock-guard"
	fizzbeeModelMutationProperty = "BlockedDialRequiresBlocker"
)

var fizzbeeGoMutations = []fizzbeeMutation{
	{
		name:     "hold-counts-as-partition",
		file:     "wiretest/net.go",
		edits:    []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}},
		property: "OpenListenerStatsParity",
		wantAny:  []string{"net_partitioned", "net_held"},
	},
	{
		name: "cancel-port-leak",
		file: "wiretest/net.go",
		edits: []edit{{
			"if pd.ended() {\n\t\tdelete(n.tcpClientPorts, localAP)",
			"if pd.ended() {",
		}},
		property: "PortReservationAndReuse",
		wantAny:  []string{"addr_in_use"},
	},
	{
		name: "bypass-block-guard",
		file: "wiretest/net.go",
		edits: []edit{{
			"for n.isBlockedLocked(localAP, remoteAP) || n.isBlockedLocked(remoteAP, localAP) {",
			"for false && (n.isBlockedLocked(localAP, remoteAP) || n.isBlockedLocked(remoteAP, localAP)) {",
		}},
		property: "BlockedDialRequiresBlocker",
		wantAny:  []string{"dial_state", "ln_held", "ln_partitioned", "net_held", "net_partitioned"},
	},
	{
		name:     "refuse-skips-blocked-dials",
		file:     "wiretest/net.go",
		edits:    []edit{{"n.refuseMatchingDialsLocked(n.blockedDials)", ""}},
		property: "UnblockThenAllowRefusal",
		wantAny:  []string{"dial_state", "last_err"},
	},
}

func TestMutations(t *testing.T) {
	t.Run("wiretest", func(t *testing.T) { sweep(t, "wiretest", "wiretest-synchronization", wire) })
	t.Run("netconftest", func(t *testing.T) { sweep(t, "netconftest", "netconftest-session-protocol", netconf) })
	t.Run("waitfor", func(t *testing.T) { sweep(t, "waitfor", "waitfor-notification", waitfor) })
}

// TestFizzBeeMBTDetectsMutations runs serially (no t.Parallel) because
// fizzbee-mbt-server binds fixed localhost port 50051.
func TestFizzBeeMBTDetectsMutations(t *testing.T) {
	root := filepath.Join("..", "..")
	absRoot, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	checker := filepath.Join(t.TempDir(), "check")
	if out, err := command(t, root,
		"go", "build", "-o", checker,
		filepath.Join(".agents", "skills", "wiretest-fizzbee-mbt", "scripts", "check.go"),
	); err != nil {
		t.Fatalf("build checker: %v\n%s", err, out)
	}

	exportDir := t.TempDir()
	if out, err := command(t, root,
		checker,
		"--model-only",
		"--strict-drift",
		"--check-scaffold",
		"--export-dir", exportDir,
	); err != nil {
		t.Fatalf("model check: %v\n%s", err, out)
	}
	statesDir := filepath.Join(exportDir, "out")

	if out, err := command(t, root,
		checker,
		"--states-dir", statesDir,
		"--strict-drift",
		"--max-seq-runs", "50",
		"--max-parallel-runs", "0",
		"--max-actions", "25",
	); err != nil {
		t.Fatalf("baseline: %v\n%s", err, out)
	}

	for _, m := range fizzbeeGoMutations {
		t.Run(m.name, func(t *testing.T) {
			absSource := filepath.Join(absRoot, filepath.FromSlash(m.file))
			raw, err := os.ReadFile(absSource)
			if err != nil {
				t.Fatal(err)
			}
			src := strings.ReplaceAll(string(raw), "\r\n", "\n")
			for _, change := range m.edits {
				if n := strings.Count(src, change.before); n != 1 {
					t.Fatalf("stale mutation %q in %s: found %d edit sites, want 1", change.before, m.file, n)
				}
				src = strings.Replace(src, change.before, change.after, 1)
			}

			mutant := filepath.Join(t.TempDir(), filepath.Base(absSource))
			if err := os.WriteFile(mutant, []byte(src), 0600); err != nil {
				t.Fatal(err)
			}
			overlayPath := writeOverlay(t, map[string]string{absSource: mutant})

			out, err := command(t, root,
				checker,
				"--states-dir", statesDir,
				"--overlay", overlayPath,
				"--max-seq-runs", "600",
				"--max-parallel-runs", "0",
				"--max-actions", "25",
			)
			matched := false
			for _, want := range m.wantAny {
				if strings.Contains(out, want) {
					matched = true
					break
				}
			}
			if err == nil || !strings.Contains(out, "Validation failed:") || !matched {
				t.Fatalf("expected MBT mismatch for %s (want one of %v), got %v\n%s", m.name, m.wantAny, err, out)
			}
			t.Logf("MBT MISMATCH wiretest/%s", m.name)
		})
	}
}

func TestFizzBeeModelDetectsInvariantViolation(t *testing.T) {
	tmp := copySkillSandbox(t, "wiretest", "wiretest-fizzbee-mbt")
	skillDir := filepath.Join(".agents", "skills", "wiretest-fizzbee-mbt")
	modelPath := filepath.Join(tmp, skillDir, "model", "WiretestNetDial.fizz")
	const healBefore = "    atomic action HealAll:\n" +
		"        if self.part_c2s or self.part_s2c or self.isolated_cli:\n" +
		"            self.part_c2s = False\n" +
		"            self.part_s2c = False\n" +
		"            self.isolated_cli = False\n" +
		"            self.maybe_unblock_dial()"
	const healAfter = "    atomic action HealAll:\n" +
		"        if self.part_c2s or self.part_s2c or self.isolated_cli:\n" +
		"            self.part_c2s = False\n" +
		"            self.part_s2c = False\n" +
		"            self.isolated_cli = False"
	apply(t, modelPath, []edit{{healBefore, healAfter}})

	out, err := command(t, tmp,
		"go", "run", filepath.Join(skillDir, "scripts", "check.go"),
		"--model-only",
	)
	if err == nil || !strings.Contains(out, "FAILED: Model checker failed") || !strings.Contains(out, fizzbeeModelMutationProperty) {
		t.Fatalf("expected FizzBee model invariant violation, got %v\n%s", err, out)
	}
	t.Logf("MODEL VIOLATION wiretest/%s", fizzbeeModelMutationName)
}

// TestReplayDetectsMissingRollback changes only the Go test binary. The
// checker still reads the pinned source, so neither drift nor a changed AST
// fact can explain this failure.
func TestReplayDetectsMissingRollback(t *testing.T) {
	root := filepath.Join("..", "..")
	const source = "netconftest/server.go"
	b, err := os.ReadFile(filepath.Join(root, source))
	if err != nil {
		t.Fatal(err)
	}
	const restore = "s.running = cc.rollbackRunning"
	if strings.Count(string(b), restore) != 1 {
		t.Fatal("stale rollback edit site")
	}

	mutant := filepath.Join(t.TempDir(), "server.go")
	if err := os.WriteFile(mutant, []byte(strings.Replace(string(b), restore, "", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	path := writeOverlay(t, map[string]string{source: mutant})

	out, err := command(t, root, "go", "test", "-overlay", path, "-tags=tlareplay", "-count=1", "-run", "^TestTLAReplay$", "./netconftest")
	if err == nil || !strings.Contains(out, ":copy_inline_cand,") ||
		!strings.Contains(out, ":commit_confirmed,") || !strings.Contains(out, "Go: running=s") ||
		!strings.Contains(out, "TLC: running=init") {
		t.Fatalf("expected a replay mismatch after rollback, got %v\n%s", err, out)
	}
	t.Log("REPLAY MISMATCH netconftest/missing-rollback")
}

func writeOverlay(t *testing.T, replacements map[string]string) string {
	t.Helper()
	overlay, err := json.Marshal(map[string]map[string]string{"Replace": replacements})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(path, overlay, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func copySkillSandbox(t *testing.T, pkg, skill string) string {
	t.Helper()
	root := filepath.Join("..", "..")
	tmp := t.TempDir()
	skillDir := filepath.Join(".agents", "skills", skill)
	dirs := []string{"internal", skillDir}
	if pkg == "waitfor" {
		dirs = append(dirs, waitforPackages...)
	} else {
		dirs = append(dirs, pkg)
	}
	for _, dir := range dirs {
		dst := filepath.Join(tmp, dir)
		if err := os.MkdirAll(dst, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(dst, os.DirFS(filepath.Join(root, dir))); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		b, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmp, name), b, 0644); err != nil {
			t.Fatal(err)
		}
	}
	return tmp
}

func command(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func sweep(t *testing.T, pkg, skill string, cases []mutation) {
	tmp := copySkillSandbox(t, pkg, skill)
	skillDir := filepath.Join(".agents", "skills", skill)
	checker := filepath.Join(tmp, "check")
	if out, err := command(t, tmp, "go", "build", "-o", checker, filepath.Join(skillDir, "scripts", "check.go")); err != nil {
		t.Fatalf("build checker: %v\n%s", err, out)
	}
	// Reuse the same export directory across successful and failing runs.
	// The staged sources should survive, but no TLC state should leak.
	exportDir := t.TempDir()
	runChecker := func(t *testing.T, flags ...string) (string, error) {
		t.Helper()
		args := []string{checker, "--workers=1", "--export-dir", exportDir}
		out, runErr := command(t, tmp, append(args, flags...)...)
		entries, err := os.ReadDir(exportDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.Name() == "states" || strings.HasPrefix(entry.Name(), ".tlc-") {
				t.Errorf("checker left TLC metadata in export directory: %s", entry.Name())
			}
		}
		return out, runErr
	}
	baseline, err := runChecker(t, "--strict-drift")
	if err != nil {
		t.Fatalf("baseline: %v\n%s", err, baseline)
	}
	runControls := func(controls []fairnessControl) {
		for _, control := range controls {
			t.Run(control.name, func(t *testing.T) {
				model := filepath.Join(tmp, skillDir, "model")
				apply(t, filepath.Join(model, control.model+".tla"), []edit{{control.remove, ""}})
				var others []edit
				for _, c := range controls {
					if c.model == control.model && c.property != control.property {
						others = append(others, edit{"PROPERTY " + c.property, ""})
					}
				}
				if len(others) > 0 {
					apply(t, filepath.Join(model, control.model+".cfg"), others)
				}
				out, err := runChecker(t, "--strict-drift")
				if err == nil || !strings.Contains(out, "Error: Temporal properties were violated.") ||
					!strings.Contains(out, control.witness) || !strings.Contains(out, "Stuttering") {
					t.Fatalf("expected counterexample for %s, got %v\n%s", control.property, err, out)
				}
				t.Logf("TEMPORAL COUNTEREXAMPLE %s/%s: %s", pkg, control.name, control.property)
			})
		}
	}
	if pkg == "wiretest" {
		// TLC 1.7.4 does not name the failed temporal formula. Isolate
		// each property in the copy, retaining every safety invariant.
		runControls(schedulerControls)
		runControls(faultTeardownControls)
		runControls(dialQueueControls)
		for _, reject := range []struct {
			name, file string
			edits      []edit
			want       string
		}{
			{"wait-arm", "packet.go", []edit{{"case <-ch4:", ""}}, "extract Go AST facts: waitDeadline must block"},
			{"release-rule", "net.go", []edit{{"delete(n.holds, k)", ""}}, "Release and ReleaseAll must remove covered hold rules"},
			{"release-all-rules", "net.go", []edit{{"clear(n.holds)\n\treleasing := n.held", "releasing := n.held"}}, "Release and ReleaseAll must remove covered hold rules"},
			{"deliver-closed", "net.go", []edit{{"if !ok || dst.closed {", "if !ok {"}}, "extract Go AST facts: deliverLocked must reject missing or closed endpoints"},
			{"stall-no-closed-snapshot", "fault.go", []edit{{"closedCh := f.closedCh", "closedCh := (chan struct{})(nil)"}}, "extract Go AST facts: waitStallUnlock must snapshot deadline and close channels"},
			{"fail-no-wake", "fault.go", []edit{{"df.err = err\n\t\t\tif isRead {\n\t\t\t\tnotifyChan(&f.readWake)\n\t\t\t} else {\n\t\t\t\tnotifyChan(&f.writeWake)\n\t\t\t}", "df.err = err"}}, "extract Go AST facts: FaultConn.Fail must notify readWake and writeWake"},
			{"fail-wake-after-unlock", "fault.go", []edit{
				{"df.err = err\n\t\t\tif isRead {\n\t\t\t\tnotifyChan(&f.readWake)\n\t\t\t} else {\n\t\t\t\tnotifyChan(&f.writeWake)\n\t\t\t}", "df.err = err"},
				{"\t\t\tdf.err = err\n\t\t}\n\t}\n\tf.mu.Unlock()", "\t\t\tdf.err = err\n\t\t}\n\t}\n\tf.mu.Unlock()\n\tnotifyChan(&f.readWake)\n\tnotifyChan(&f.writeWake)"},
			}, "extract Go AST facts: FaultConn.Fail must notify readWake and writeWake"},
			{"drop-reset-flag-missing", "fault.go", []edit{{"f.disconnectReset = true\n\t\tuseReset = true", "useReset = true"}}, "extract Go AST facts: disconnectDropLocked must call disconnectLocked"},
			{"on-packet-no-recheck-close", "net.go", []edit{{"\t\tif e.closed || vn.closed {\n\t\t\tvn.mu.Unlock()\n\t\t\treturn 0, &net.OpError{\n\t\t\t\tOp:     \"write\",\n\t\t\t\tNet:    \"udp\",\n\t\t\t\tSource: cloneUDPAddr(e.localAddr),\n\t\t\t\tErr:    net.ErrClosed,\n\t\t\t}\n\t\t}\n", ""}}, "extract Go AST facts: writeTo must re-check closed state after SetOnPacket hook"},
			{"on-packet-no-recheck-partition", "net.go", []edit{{"\t\tif vn.isPartitionedLocked(e.ap, dstAP) {\n\t\t\tvn.pktStats.Sent++\n\t\t\tvn.pktStats.Partitioned++\n\t\t\tvn.mu.Unlock()\n\t\t\treturn len(p), nil\n\t\t}\n", ""}}, "extract Go AST facts: writeTo must re-check isPartitionedLocked after SetOnPacket hook"},
			{"on-accept-early-accepted", "net.go", []edit{
				{"\t\t\t\thook, seq, clientSeq, clientIdx, baseCfg := l.prepareAcceptedMeta(", "\t\t\t\tif st != nil {\n\t\t\t\t\tst.accepted = true\n\t\t\t\t}\n\t\t\t\thook, seq, clientSeq, clientIdx, baseCfg := l.prepareAcceptedMeta("},
				{"\t\t\t\tl.recordAcceptedFault(fault)\n\t\t\t\tif st != nil {\n\t\t\t\t\tst.accepted = true\n\t\t\t\t}\n\t\t\t\tn.streamStats.Dialed++", "\t\t\t\tl.recordAcceptedFault(fault)\n\t\t\t\tn.streamStats.Dialed++"},
			}, "extract Go AST facts: acceptFromNet must set st.accepted = true under Net.mu after SetOnAccept hook"},
			{"on-accept-no-close-clear", "net.go", []edit{{"\t\tn.onPacket = nil\n\t\tn.onAccept = nil\n", "\t\tn.onPacket = nil\n"}}, "extract Go AST facts: Net.Close must clear n.onAccept under Net.mu"},
		} {
			t.Run(reject.name, func(t *testing.T) {
				path := filepath.Join(tmp, pkg, reject.file)
				apply(t, path, reject.edits)
				if out, err := command(t, tmp, "go", "build", "./"+pkg); err != nil {
					t.Fatalf("invalid mutant: %v\n%s", err, out)
				}
				out, err := runChecker(t)
				if err == nil || !strings.Contains(out, reject.want) {
					t.Fatalf("expected AST rejection %q, got %v\n%.900s", reject.want, err, out)
				}
				t.Logf("AST REJECTED %s/%s", pkg, reject.name)
			})
		}
	}
	if pkg == "waitfor" {
		runControls(waitforControls)
	}
	for _, m := range cases {
		t.Run(m.name, func(t *testing.T) {
			// Keep cases serial. Restore even on failure so mutations never stack.
			targetPkg := pkg
			targetFile := m.file
			if pkg == "waitfor" {
				var ok bool
				targetPkg, targetFile, ok = strings.Cut(m.file, "/")
				if !ok {
					t.Fatalf("waitfor mutant %s must specify <pkg>/<file>, got %q", m.name, m.file)
				}
			}
			path := filepath.Join(tmp, targetPkg, targetFile)
			apply(t, path, m.edits)
			if out, err := command(t, tmp, "go", "build", "./"+targetPkg); err != nil {
				t.Fatalf("invalid mutant: %v\n%s", err, out)
			}
			// Drift is expected only on this copy. It cannot count as a kill.
			out, err := runChecker(t)
			fact := regexp.MustCompile("(?m)^  " + m.fact + " += (.+)$")
			before, after := fact.FindString(baseline), fact.FindString(out)
			violations := regexp.MustCompile("(?m)^Error: .+$").FindAllString(out, -1)
			if err == nil {
				t.Fatalf("SURVIVED %s: %s -> %s", m.name, before, after)
			}
			// A nonzero exit or a counterexample from another model is insufficient.
			kind := "Invariant "
			if m.property == "TimeoutEffects" {
				kind = "Action property "
			}
			trace := regexp.MustCompile(`(?m)^Error: ` + kind + m.property + ` is violated\.\r?\nError: The behavior up to this point is:\r?\nState 1:`)
			matched := trace.MatchString(out)
			if m.property == "ConfirmedCommitEventuallyResolves" {
				matched = strings.Contains(out, "FAIL (NetconfTimeout.cfg,") &&
					strings.Contains(out, "Error: Temporal properties were violated.") &&
					strings.Contains(out, "<DispatchReady ") && strings.Contains(out, "Stuttering")
			}
			if before == "" || after == "" || before == after || !matched {
				t.Fatalf("unexpected result: %v, %q -> %q, want %s, errors %v\n%.1100s", err, before, after, m.property, violations, out)
			}
			t.Logf("DETECTED %s/%s: %s -> %s", pkg, m.name, strings.TrimSpace(after), m.property)
		})
	}
}

func apply(t *testing.T, path string, edits []edit) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	src := strings.ReplaceAll(string(b), "\r\n", "\n")
	for _, change := range edits {
		if n := strings.Count(src, change.before); n != 1 {
			t.Fatalf("stale mutation %q: found %d edit sites, want 1", change.before, n)
		}
		src = strings.Replace(src, change.before, change.after, 1)
	}
	t.Cleanup(func() {
		if err := os.WriteFile(path, b, 0644); err != nil {
			t.Fatal(err)
		}
	})
	if err := os.WriteFile(path, []byte(src), 0644); err != nil {
		t.Fatal(err)
	}
}
