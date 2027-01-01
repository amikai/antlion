package verification

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type edit struct{ before, after string }

type mutation struct {
	name, dir      string
	edits          []edit
	fact, property string
}

type astReject struct {
	name, dir string
	edits     []edit
	want      string
}

type fairnessControl struct {
	name, model, property, remove, witness string
}

type fizzbeeMutation struct {
	name     string
	dir      string
	edits    []edit
	property string
	wantAny  []string
}

var wire = []mutation{
	{"notify-close", "internal/core", []edit{{"close(*ch)", ""}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"notify-order", "internal/core", []edit{{"close(*ch)\n\t*ch = make(chan struct{})", "*ch = make(chan struct{})\n\tclose(*ch)"}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"half-lock-order", "internal/core", []edit{{"first.order > second.order", "false"}}, "LockHalvesOrdersByHalfOrder", "NoLockOrderCycle"},
	{"pipehalf-locks-net-mu", "internal/core", []edit{{"\t\th.inflightBytes = 0\n\t\tclose(h.readClosedCh)", "\t\th.inflightBytes = 0\n\t\th.tracker.fire()\n\t\tclose(h.readClosedCh)"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"pipehalf-direct-net-mu-lock", "internal/core", []edit{{"\t\th.inflightBytes = 0\n\t\tclose(h.readClosedCh)", "\t\th.inflightBytes = 0\n\t\tvar n struct{ mu struct{ Lock func() } }\n\t\tn.mu.Lock()\n\t\tclose(h.readClosedCh)"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"busy-reader", "internal/core", []edit{{"if blocked {\n\t\t\treadable = nil", "if blocked {"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"busy-writer", "internal/core", []edit{{"wake := h.writeWake\n\tpeerResetAt := h.peerResetAt\n\treadClosedCh := h.readClosedCh\n\tif h.revBlocked || h.readClosed {", "wake := h.writeWake\n\tpeerResetAt := h.peerResetAt\n\treadClosedCh := h.readClosedCh\n\tif h.blocked {"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"inflight-close-spin", "internal/core", []edit{{`} else if len(h.inflight) == 0 {`, `} else if len(h.inflight) >= 0 {`}}, "InflightCloseOmitsPeerClose", "NoSynctestBusySpin"},
	{"partition-leak", "internal/core", []edit{{"!h.blocked && !h.revBlocked && h.readClosed", "!h.blocked && h.readClosed"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"reset-direction", "internal/core", []edit{{"!h.revBlocked && h.readReset", "!h.blocked && h.readReset"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"refusal-leak", "", []edit{{"if pd.closeErr != nil || pd.blocked || !match(pd) {", "if pd.closeErr != nil || !match(pd) {"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"pending-dial-wake", "", []edit{{"\t\tif wasBlocked != pd.blocked {\n\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t}", "\t\tif wasBlocked != pd.blocked {\n\t\t}"}}, "BlockWakesPendingDial", "NoStrandedWaiterAfterHealOrClose"},
	{"accept-wake", "", []edit{{"core.NotifyChan(&ln.acceptWake)", ""}}, "QueuedDialWakesAccept", "NoStrandedWaiterAfterHealOrClose"},
	{"ended-dial", "", []edit{{"func (n *Net) syncPendingDialsLocked() {\n\tfor _, pd := range n.blockedDials {\n\t\tif pd.ended() {\n\t\t\tcontinue\n\t\t}", "func (n *Net) syncPendingDialsLocked() {\n\tfor _, pd := range n.blockedDials {"}}, "AcceptSkipsEndedDials", "AcceptClaimsLiveDial"},
	{"orphaned-dial", "", []edit{{"n.syncPendingDialsLocked()", ""}}, "RulesReachOrphanedDials", "NoStrandedWaiterAfterHealOrClose"},
	{"context-under-lock", "", []edit{{"pd.blocked = false\n\t\t\tif chanClosed(ctxDone) {\n\t\t\t\treturn failDial(parentCtx, nil)\n\t\t\t}", "pd.blocked = false\n\t\t\tif parentCtx.Err() != nil {\n\t\t\t\treturn failDial(parentCtx, nil)\n\t\t\t}"}}, "ContextsCalledOutsideNetMu", "NoLockOrderCycle"},
	{"forgotten-eof", "internal/core", []edit{{"h.readErr = io.EOF", ""}}, "ObservedPeerSignalsStick", "ObservedSignalPersists"},
	{"one-sided-reset", "internal/core", []edit{{"\tif err := h.writeStateErrLocked(cancel, true); err != nil {\n\t\t\tisReset := h.writeErrIsReset\n\t\t\th.mu.Unlock()\n\t\t\tif isReset {\n\t\t\t\te.r.noteReadReset(err)\n\t\t\t}\n\t\t\treturn err", "\tif err := h.writeStateErrLocked(cancel, true); err != nil {\n\t\t\tisReset := h.writeErrIsReset\n\t\t\th.mu.Unlock()\n\t\t\tif isReset {\n\t\t\t}\n\t\t\treturn err"}}, "ResetCarriedToOtherHalf", "ObservedSignalPersists"},
	{"heal-reverse", "", []edit{{"\tsrvHadInflight := st.srvConn.setWriteBlocked(s2c, c2s)\n", "\tsrvHadInflight := false\n"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"rejoin-wake", "", []edit{{"Reason: \"rejoin\",\n\t}, nil)\n\thealResets := n.syncActiveStreamsLocked()\n\tcore.NotifyChan(&n.partWake)", "Reason: \"rejoin\",\n\t}, nil)\n\thealResets := n.syncActiveStreamsLocked()"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"heal-wake", "internal/core", []edit{{"if !fwd || !rev {\n\t\tNotifyChan(&w.readWake)", "if !fwd || !rev {"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-wake", "internal/core", []edit{{"\t} else {\n\t\tNotifyChan(&h.writeWake)\n\t}", "\t} else {\n\t}"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-write-wake", "internal/core", []edit{{"NotifyChan(&h.readWake)\n\treturn false", "return false"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"reset-buffer", "internal/core", []edit{{"h.writeReset = true\n\th.readerResetErr = err\n\th.buf = bytes.Buffer{}", "h.writeReset = true\n\th.readerResetErr = err"}}, "HalfClosePreservesAndResetDiscards", "HalfCloseAndResetSemantics"},
	{"inflight-early-eof", "internal/core", []edit{{"if len(h.inflight) > 0 {\n\t\t\t\tif !h.inflight[0].pendingBlock {\n\t\t\t\t\tnextDeliver = h.inflight[0].deliverAt\n\t\t\t\t}", "if false && len(h.inflight) > 0 {\n\t\t\t\tif !h.inflight[0].pendingBlock {\n\t\t\t\t\tnextDeliver = h.inflight[0].deliverAt\n\t\t\t\t}"}}, "InflightPreservedBeforeEOF", "HalfCloseAndResetSemantics"},
	{"inflight-close-read-leak", "internal/core", []edit{{"func (h *pipeHalf) closeReadLocked() bool {\n\tfire := false\n\tif !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len() + h.inflightBytes\n\t\t}", "func (h *pipeHalf) closeReadLocked() bool {\n\tfire := false\n\tif !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len()\n\t\t}"}}, "InflightDeadBytesAccountedOnClose", "HalfCloseAndResetSemantics"},
	{"reset-after-close", "internal/core", []edit{{"e.closeLocalChannelsLocked()\n\n\tif !e.r.readClosed || !e.w.writeClosed {\n\t\tif afterInflight && len(e.w.inflight) > 0 {", "e.closeLocalChannelsLocked()\n\n\tif true {\n\t\tif afterInflight && len(e.w.inflight) > 0 {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"linger-reset-after-close", "", []edit{{"if !snap.Read.Closed || !snap.Write.Closed {", "_ = snap\n\t\tif true {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"core-write-no-reserve", "internal/core", []edit{{"h.reservedBytes += reserved", ""}}, "CoreWriteTwoPhaseReserved", "HalfCloseAndResetSemantics"},
	{"core-blocking-no-freeze", "internal/core", []edit{{"w.freezeInflightLocked(time.Now())", ""}}, "CoreBlockingFreezeAndRebase", "HalfCloseAndResetSemantics"},
	{"core-abort-local-no-discard", "internal/core", []edit{{"e.w.inflight = nil", ""}}, "CoreAbortLocalKeepsPeerOpen", "HalfCloseAndResetSemantics"},
	{"core-read-cancel-after-ready", "internal/core", []edit{{"if chanClosed(cancel) {\n\t\treturn ErrCanceled\n\t}\n\tif !h.readDeadline.IsZero()", "if false && chanClosed(cancel) {\n\t\treturn ErrCanceled\n\t}\n\tif !h.readDeadline.IsZero()"}}, "CoreReadChecksCancelBeforeReady", "GateCancelPriorityOverReady"},
	{"port-leak", "", []edit{{"delete(n.streams, srvConn)\n\tn.releaseClientPortLocked(hostAddrPort{host: cliHost, ap: cliAP}, seq)", "delete(n.streams, srvConn)"}}, "StreamTeardownUnregistersFromNet", "StreamRegistryCleanOnTeardown"},
	{"close-under-lock", "", []edit{{"clear(n.maxDeliv)\n\tn.sched.CloseLocked()\n\tn.mu.Unlock()\n\n\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}\n\tn.sched.Wait()", "clear(n.maxDeliv)\n\tn.sched.CloseLocked()\n\tn.sched.Wait()\n\tn.mu.Unlock()\n\n\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}"}}, "NetCloseAndSchedulerExitCleanly", "NoSchedulerCloseDeadlock"},
	{"scheduler-spin", "internal/core", []edit{{"case <-wake:\n\t\t\t\tcontinue", "default:\n\t\t\t\tcontinue\n\t\t\tcase <-wake:\n\t\t\t\tcontinue"}}, "SchedulerSelectsWithoutDefaultSpin", "NoSchedulerBusySpin"},
	{"lazy-start", "", []edit{{"flushed, flAborts := n.flushDueLocked(now)\n\t*post = append(*post, flushed...)\n\t*aborts = append(*aborts, flAborts...)\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preempted)", "n.sched.EnsureStartedLocked(n.events.Len() > 0, preempted)"}}, "SchedulerFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"timer-wake", "internal/core", []edit{{"if preempted {\n\t\tNotifyChan(&s.wake)\n\t}", "if preempted {\n\t}"}}, "SchedulerWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"reader-wake", "", []edit{{"core.NotifyChan(&ep.readable)", ""}}, "DeliverNotifiesReadable", "NoStrandedPacketOrReader"},
	{"queue-cap", "internal/core", []edit{{"q.count >= capLimit", "q.count > capLimit"}}, "DeliverEnforcesQueueCap", "QueueBoundAndDeliveryAccounting"},
	{"release-lazy-start", "", []edit{{"flushed, aborts := n.flushDueLocked(now)\n\t*post = append(*post, flushed...)\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preemptedAny)", "var aborts []*StreamConn\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preemptedAny)"}}, "ReleaseFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"release-timer-wake", "", []edit{{"if preempted {\n\t\t\tpreemptedAny = true\n\t\t}", "_ = preempted"}}, "ReleaseWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"release-all-retained", "", []edit{{"toRelease := n.held\n\tn.held = nil", "toRelease := n.held"}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-retained", "", []edit{{"n.held = kept", ""}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-all-empty", "", []edit{{"toRelease := n.held\n", "toRelease := n.held[:0]\n"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-empty", "", []edit{{"toRelease = append(toRelease, hp)", "toRelease = append(toRelease, hp)[:0]"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-partition-drop", "", []edit{{"n.pktStats.Partitioned++\n\t\t\tn.recordTraceLocked(post, TraceEvent{\n\t\t\t\tAt:     now,\n\t\t\t\tKind:   TracePacketPartitioned,\n\t\t\t\tFrom:   hp.link.from,\n\t\t\t\tTo:     hp.link.to,\n\t\t\t\tReason: \"partition\",\n\t\t\t}, hp.data)\n\t\t\tcontinue", "continue"}}, "HoldReleaseConservesAccounting", "QueueBoundAndDeliveryAccounting"},
	{"close-once-no-close", "", []edit{{"\tdefer close(done)\n\tc.err = fn()", "\tc.err = fn()"}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"close-once-no-cache", "", []edit{{"c.err = fn()\n\treturn c.err", "return fn()"}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"teardown-no-inflight-wait", "", []edit{{"if wait := f.closeInFlight; wait != nil {\n\t\t\tf.closeMu.Unlock()\n\t\t\t<-wait\n\t\t\tcontinue\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"teardown-no-cache", "", []edit{{"if f.closedUnderlying {\n\t\t\terr := f.closeErr\n\t\t\tf.closeMu.Unlock()\n\t\t\treturn true, err\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"run-teardown-no-close-inflight", "", []edit{{"f.closeInFlight = nil\n\t\tclose(inFlight)", "f.closeInFlight = nil"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"run-teardown-cache-unconditional", "", []edit{{"if closed {\n\t\t\tf.closedUnderlying = true\n\t\t\tf.closeErr = err\n\t\t}", "f.closedUnderlying = true\n\t\tf.closeErr = err"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"reset-unsupported-closes-gate", "", []edit{{"closed, err := f.teardownUnderlying(true, false)\n\tif !closed {\n\t\treturn err\n\t}", "_, err := f.teardownUnderlying(true, false)"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-unsupported-fallback-close", "", []edit{{"if !allowFallback {\n\t\t\treturn false, err\n\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-linger-unsupported-closes", "", []edit{{"if errors.Is(err, errors.ErrUnsupported) {\n\t\t\t\t\treturn true, err\n\t\t\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-close-unsupported-conflated", "", []edit{{"return false, c.Close()", "return true, c.Close()"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"accept-reverse-order", "", []edit{{"claimed = l.pending[0]\n\t\t\tl.pending = slices.Delete(l.pending, 0, 1)", "claimed = l.pending[len(l.pending)-1]\n\t\t\tl.pending = l.pending[:len(l.pending)-1]"}}, "AcceptIteratesPendingInFIFOOrder", "PendingFIFOAndNoHOLBlocking"},
	{"d14-backlog-no-cap", "", []edit{{"if len(ln.pending)+ln.handshaking >= ln.backlog {", "if false && len(ln.pending)+ln.handshaking >= ln.backlog {"}}, "D14BoundedBacklogAndHandshakeOrder", "PendingFIFOAndNoHOLBlocking"},
	{"unregister-keeps-blocked-ln", "", []edit{{"if !pd.blocked && pd.closeErr == nil {\n\t\t\t\tpd.closeErr = syscall.ECONNREFUSED\n\t\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t\t}\n\t\t\tpd.ln = nil", "if !pd.blocked && pd.closeErr == nil {\n\t\t\t\tpd.closeErr = syscall.ECONNREFUSED\n\t\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t\t}"}}, "UnregisterClearsBlockedDialListenerAndRetainsRefused", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-record", "", []edit{
		{"\t\tif pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\tn.mu.Unlock()\n\t\t\t}", "\t\tif pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.mu.Unlock()\n\t\t\t}"},
		{"\t\tpd.blockedByPart = part\n\t\tif chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\tn.mu.Unlock()\n\t\t\t}", "\t\tpd.blockedByPart = part\n\t\tif chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.mu.Unlock()\n\t\t\t}"},
		{"\t\t\tif blockedTimeout {\n\t\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\t\tn.mu.Unlock()\n\t\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\t\tn.mu.Lock()\n\t\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t}", "\t\t\tif blockedTimeout {\n\t\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\t\tn.mu.Unlock()\n\t\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\t\tn.mu.Lock()\n\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t}"},
	}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-swap-held", "", []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-listener-stats", "", []edit{{"pd.ln.stats.Held++", ""}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"resolve-no-drain-done", "", []edit{{"defer func() {\n\t\tif !stop() {\n\t\t\t<-done\n\t\t}\n\t}()", "defer stop()"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"resolve-no-post-close-check", "", []edit{{"if closed {\n\t\treturn nil, net.ErrClosed\n\t}\n\treturn filterTargets(ips), nil", "_ = closed\n\treturn filterTargets(ips), nil"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"net-close-no-cancel", "", []edit{{"close(n.closedCh)\n\tn.closeCancel()", "close(n.closedCh)"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"refuse-skips-blocked-dials", "", []edit{{"n.blockedDials.refuseLocked(match)", "_ = match"}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"refuse-split-lock", "", []edit{{"for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.refusePendingDialsLocked()", "for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.mu.Unlock()\n\tn.mu.Lock()\n\tn.refusePendingDialsLocked()"}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"d15-crash-no-refuse", "", []edit{{"n.blockedDials.refuseLocked(func(pd *pendingTCPDial) bool {\n\t\treturn pd.srvHost == hid\n\t})", ""}}, "D15HostCrashAndPauseSemantics", "RefusedUnblockedDialNeverSucceeds"},
	{"handshake-skip-delay", "", []edit{{"delay := max(c2sCfg.HandshakeDelay, s2cCfg.HandshakeDelay)\n\tif delay > 0 {", "delay := max(c2sCfg.HandshakeDelay, s2cCfg.HandshakeDelay)\n\tif false && delay > 0 {"}}, "HandshakeWaitsOutsideNetMuAndRespectsBlockers", "HandshakeRespectsTimerAndBlockers"},
	{"handshake-watch-closed-ln-while-blocked", "", []edit{{"if !pd.blocked && pd.ln != nil {\n\t\t\tlnClosed = pd.ln.closedCh\n\t\t}", "if pd.ln != nil {\n\t\t\tlnClosed = pd.ln.closedCh\n\t\t}"}}, "HandshakeBlockedIgnoresClosedListener", "HandshakeRespectsTimerAndBlockers"},
	{"on-packet-under-lock", "", []edit{{"n.pktSeq[lk]++\n\tlinkSeq := n.pktSeq[lk]\n\tn.mu.Unlock()", "n.pktSeq[lk]++\n\tlinkSeq := n.pktSeq[lk]"}}, "OnPacketHookCalledOutsideNetMu", "OnPacketHookOutsideNetMu"},
	{"on-accept-under-lock", "", []edit{{"hooks := l.net.snapshotConnHooksLocked(l)\n\t\t\tl.net.mu.Unlock()", "hooks := l.net.snapshotConnHooksLocked(l)"}}, "OnAcceptHookCalledOutsideNetMu", "OnAcceptHookOutsideNetMu"},
	{"on-accept-close-skips-srv-conn", "", []edit{{"\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}", "\tfor _, st := range streams {\n\t\t_ = st.cliConn.Close()\n\t}"}}, "NetCloseClosesAcceptedStream", "OnAcceptHookOutsideNetMu"},
	{"gate-locks-net-mu", "internal/streamctl", []edit{{"func (g *Gate) ReleaseDir(isRead bool) {\n\tg.mu.Lock()", "func (g *Gate) ReleaseDir(isRead bool) {\n\tvar net struct{ mu struct{ Lock func() } }\n\tnet.mu.Lock()\n\tg.mu.Lock()"}}, "GateNeverLocksNetMu", "GateNoLockInversion"},
	{"gate-pre-transfer-under-mu", "internal/streamctl", []edit{{"fn := g.preTransfer\n\tg.mu.Unlock()\n\treturn fn", "fn := g.preTransfer\n\tdefer g.mu.Unlock()\n\treturn fn"}}, "GatePreTransferOutsideMu", "GateNoLockInversion"},
	{"gate-lifecycle-under-mu", "internal/streamctl", []edit{{"\t\tonClosed = g.onClosed\n\t}\n\tg.mu.Unlock()\n\tif onClosed != nil {\n\t\tonClosed()\n\t}", "\t\tonClosed = g.onClosed\n\t}\n\tif onClosed != nil {\n\t\tonClosed()\n\t}\n\tg.mu.Unlock()"}}, "GateLifecycleHooksOutsideMu", "GateNoLockInversion"},
	{"gate-ctrl-no-notify", "internal/streamctl", []edit{{"\tif d.dropToken == token {\n\t\td.clearDropLocked()\n\t\tnotifyChan(&d.cancelCh)", "\tif d.dropToken == token {\n\t\td.clearDropLocked()"}}, "GateCtrlNotifiesCancelAndWake", "GateNoStrandedWaiter"},
	{"gate-acquire-no-busy", "internal/streamctl", []edit{{"\t\tif !d.busy {\n\t\t\td.busy = true", "\t\tif !d.busy {"}}, "GateAcquireSerializesAndReleases", "GateNoStrandedWaiter"},
	{"gate-aborted-spin", "internal/streamctl", []edit{{"if base.Gate == GateAborted {", "if false && base.Gate == GateAborted {"}}, "GateAbortedReturnsWithoutSpin", "GateClosedMonotonic"},
	{"gate-base-wake-drop", "internal/streamctl", []edit{{"BaseWake:    base.Wake,", "BaseWake:    nil,"}}, "GateBaseWakeOnStall", "GateNoStrandedWaiter"},
	{"gate-clear-drop-after-unlock", "internal/streamctl", []edit{{
		"\t\tif tok := d.releaseDropToken; tok != 0 {\n\t\t\td.releaseDropToken = 0\n\t\t\tif d.dropToken == tok {\n\t\t\t\td.clearDropLocked()\n\t\t\t\tnotifyChan(&d.cancelCh)\n\t\t\t\tnotifyChan(&d.wake)\n\t\t\t}\n\t\t}\n\t\td.busy = false\n\t\tnotifyChan(&d.free)\n\t}\n\tg.mu.Unlock()",
		"\t\ttok := d.releaseDropToken\n\t\td.releaseDropToken = 0\n\t\td.busy = false\n\t\tnotifyChan(&d.free)\n\t\tg.mu.Unlock()\n\t\tg.ClearDropIfToken(isRead, tok)\n\t\treturn\n\t}\n\tg.mu.Unlock()",
	}}, "GateClearDropOnReleaseAtomic", "GateDirExclusive"},
}

var wireRejects = []astReject{
	{"wait-arm", "internal/core", []edit{{"case <-ch4:", ""}}, "waitDeadline helpers must block on all wake channels and timerC"},
	{"release-rule", "", []edit{{"delete(n.holds, lk)", ""}}, "Release and ReleaseAll must remove covered hold rules before collecting packets"},
	{"release-all-rules", "", []edit{{"clear(n.holds)\n\ttoRelease := n.held", "toRelease := n.held"}}, "Release and ReleaseAll must remove covered hold rules before collecting packets"},
	{"deliver-closed", "", []edit{{"if ep == nil || ep.closed {", "if ep == nil {"}}, "extract Go AST facts: deliverLocked must reject missing or closed endpoints before enqueue"},
	{"stall-no-closed-snapshot", "", []edit{{"dl, localWake := f.deadlineLocked(isRead)\n\tclosedCh := snap.ClosedCh", "dl, localWake := f.deadlineLocked(isRead)\n\tclosedCh := (chan struct{})(nil)"}}, "extract Go AST facts: wiretest.FaultConn.waitStallUnlock must snapshot deadline and close channels under f.mu before waitDeadline"},
	{"fail-no-gate-delegate", "", []edit{{"f.gate.Fail(true, err)", ""}}, "extract Go AST facts: wiretest.FaultConn Fail/Stall/DropNext must delegate to streamctl.Gate"},
	{"drop-reset-flag-missing", "", []edit{{"f.disconnectReset = true\n\t\tuseReset = true", "useReset = true"}}, "extract Go AST facts: wiretest.FaultConn.disconnectDropLocked must call gate.MarkDisconnected and set disconnectReset/useReset for DropReset"},
	{"packet-close-no-gate-mark", "", []edit{{"\tf.gate.MarkClosed()\n\tf.hasPending = false", "\tf.hasPending = false"}}, "extract Go AST facts: wiretest.FaultPacketConn.Close must mark gate closed before closeUnderlying"},
	{"on-packet-no-recheck-close", "", []edit{{"\tif e.closed || n.closed {\n\t\treturn e.opErr(\"write\", udpAddrFromAddrPort(tgt.ap), net.ErrClosed)\n\t}\n", ""}}, "extract Go AST facts: sendToOneTarget must invoke PostFanout outside Net.mu and re-check close, deadline, and partition"},
	{"on-packet-no-recheck-partition", "", []edit{{"\tif n.isBlockedByPartOrPauseLocked(e.host, tgt.host, srcAP, tgt.ap) {\n\t\tn.pktStats.Partitioned++\n\t\tn.recordTraceLocked(post, TraceEvent{\n\t\t\tAt:     now,\n\t\t\tKind:   TracePacketPartitioned,\n\t\t\tFrom:   srcAP,\n\t\t\tTo:     tgt.ap,\n\t\t\tReason: \"partition\",\n\t\t}, origData)\n\t\treturn nil\n\t}\n", ""}}, "extract Go AST facts: sendToOneTarget must invoke PostFanout outside Net.mu and re-check close, deadline, and partition"},
	{"on-accept-early-accepted", "", []edit{
		{"\t\t\thooks := l.net.snapshotConnHooksLocked(l)", "\t\t\tif st != nil {\n\t\t\t\tst.accepted = true\n\t\t\t}\n\t\t\thooks := l.net.snapshotConnHooksLocked(l)"},
		{"\t\t\tif st != nil {\n\t\t\t\tst.accepted = true\n\t\t\t}\n\t\t\tl.net.streamStats.Accepted++", "\t\t\tl.net.streamStats.Accepted++"},
	}, "extract Go AST facts: StreamListener.Accept must run OnAccept outside Net.mu and set st.accepted after"},
	{"on-accept-no-close-clear", "", []edit{{"\tn.connHooks = nil\n", ""}}, "extract Go AST facts: Net.Close must clear n.connHooks under Net.mu"},
}

const ctxGuard = "if se.ctx.Err() != nil {\n\t\ts.mu.Unlock()\n\t\treturn sessionAborted\n\t}\n\trep, effect"
const lockPair = "se.wmu.Lock()\n\tdefer se.wmu.Unlock()\n\ts.mu.Lock()\n\t" + ctxGuard

var netconf = []mutation{
	{"timer-no-rollback", "", []edit{{"if s.confirmed == cc && !s.closed {\n\t\t\t\ts.rollbackConfirmedLocked()\n\t\t\t}", "if s.confirmed == cc && !s.closed {\n\t\t\t}"}}, "ConfirmTimerCallsRollback", "ConfirmedCommitEventuallyResolves"},
	{"timer-stale", "", []edit{{"s.confirmed == cc && !s.closed", "s.confirmed != nil && !s.closed"}}, "ConfirmTimerChecksIdentity", "TimeoutEffects"},
	{"inverted-locks", "", []edit{{lockPair, "s.mu.Lock()\n\tse.wmu.Lock()\n\tdefer se.wmu.Unlock()\n\t" + ctxGuard}}, "RespondLockOrder", "NoLockOrderCycle"},
	{"stale-lock", "", []edit{{"se.srv.releaseLocksLocked(se.id)", ""}}, "TeardownReleasesLocks", "NoDeadSessionHoldsLock"},
	{"dirty-lock", "", []edit{{"if ds == Candidate && s.candidate != nil {", "if false {"}}, "LockRejectsDirtyCandidate", "CandidateLockAndRollbackSafety"},
	{"foreign-confirm-lock", "", []edit{{"cc != nil && cc.sessionID != se.id", "cc != nil && cc.sessionID == se.id"}}, "LockRejectsForeignConfirmedCommit", "RunningLockExcludesForeignConfirmedCommit"},
	{"foreign-lock", "", []edit{{"held && owner != se.id", "held && owner == se.id"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"copy-config-readable", "", []edit{{"\t\ttarget, rerr := se.writableLocked(targetRef, Running, Candidate, Startup)", "\t\ttarget, rerr := s.readableLocked(targetRef, \"target\")"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"edit-config-unchecked-err", "", []edit{{"target, rerr := se.writableLocked(targetRef, Running, Candidate)\n\tif rerr != nil {\n\t\treturn errorReply(*rerr)\n\t}", "target, _ := se.writableLocked(targetRef, Running, Candidate)"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"discard-changes-unlocked", "", []edit{{"\tcase \"discard-changes\":\n\t\tif rerr := se.notLockedByOtherLocked(Candidate); rerr != nil {\n\t\t\treturn errorReply(*rerr), effectNone\n\t\t}", "\tcase \"discard-changes\":"}}, "CommitChecksRunningAndCandidateLocks", "ForeignLockProtectsDatastore"},
	{"cancelled-rpc", "", []edit{{ctxGuard, "rep, effect"}}, "RespondChecksCtxUnderSrvMu", "RPCEffectAtomicity"},
	{"missing-record", "", []edit{{"s.rpcs = append(s.rpcs, rec)", ""}}, "RespondRecordsUnderSrvMu", "RPCEffectAtomicity"},
	{"notification-order", "", []edit{
		{lockPair, "s.mu.Lock()\n\t" + ctxGuard},
		{"se.writeLocked(rep.render(p.env))", "se.write(rep.render(p.env))"},
	}, "RespondLockOrder", "NotificationFramingOrder"},
	{"sync-mutex", "", []edit{
		{"\t\"strings\"\n\t\"time\"\n\n\t\"github.com/amikai/antlion/internal/lock\"", "\t\"strings\"\n\t\"sync\"\n\t\"time\""},
		{"wmu lock.ChanMutex", "wmu sync.Mutex"},
		{"wmu:       lock.NewChanMutex(),", ""},
	}, "WmuIsChannelMutex", "SynctestWmuDurableBlocking"},
	{"release-helper", "", []edit{{"if owner == id {", "if owner != id {"}}, "TeardownReleasesLocks", "NoDeadSessionHoldsLock"},
	{"no-rollback", "", []edit{{"se.srv.rollbackConfirmedLocked()", ""}}, "TeardownRollsBackConfirmed", "ConfirmedCommitSafety"},
	{"rollback-helper", "", []edit{{"s.confirmed = nil\n\ts.running = cc.rollbackRunning", "s.running = cc.rollbackRunning"}}, "TeardownRollsBackConfirmed", "ConfirmedCommitSafety"},
	{"rollback-candidate", "", []edit{{"s.running = cc.rollbackRunning", "s.running = cc.rollbackRunning\n\ts.candidate = nil"}}, "RollbackPreservesCandidate", "TimeoutEffects"},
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

var gateControls = []fairnessControl{
	{"gate-fairness", "StreamctlGate", "GateAcquireEventuallyExits", `/\ \A c \in Callers : WF_vars(CallerProgress(c))`, `busy = TRUE`},
}

var wireModelByProperty = map[string]string{
	"NoLockOrderCycle":                   "WiretestSync",
	"NoSynctestBusySpin":                 "WiretestSync",
	"PartitionBlackholeIsolation":        "WiretestSync",
	"ObservedSignalPersists":             "WiretestSync",
	"AcceptClaimsLiveDial":               "WiretestSync",
	"OnAcceptHookOutsideNetMu":           "WiretestSync",
	"NoStrandedWaiterAfterHealOrClose":   "WiretestSync",
	"HalfCloseAndResetSemantics":         "WiretestSync",
	"StreamRegistryCleanOnTeardown":      "WiretestSync",
	"NoSchedulerCloseDeadlock":           "WiretestScheduler",
	"NoSchedulerBusySpin":                "WiretestScheduler",
	"LazySchedulerOnlyForDelayedPackets": "WiretestScheduler",
	"NoMissedTimerPreemption":            "WiretestScheduler",
	"NoStrandedPacketOrReader":           "WiretestScheduler",
	"QueueBoundAndDeliveryAccounting":    "WiretestScheduler",
	"OnPacketHookOutsideNetMu":           "WiretestScheduler",
	"NoDoubleUnderlyingTeardown":         "WiretestFaultTeardown",
	"NoStrandedTeardownWaiter":           "WiretestFaultTeardown",
	"TeardownResultMonotonicAndExact":    "WiretestFaultTeardown",
	"PendingFIFOAndNoHOLBlocking":        "WiretestDialQueue",
	"MultiDialBlockedTimeoutAccounting":  "WiretestDialQueue",
	"ResolveCancellationAndNoLeak":       "WiretestDialQueue",
	"RefusedUnblockedDialNeverSucceeds":  "WiretestDialQueue",
	"HandshakeRespectsTimerAndBlockers":  "WiretestDialQueue",
	"GateNoLockInversion":                "StreamctlGate",
	"GateDirExclusive":                   "StreamctlGate",
	"GateCancelPriorityOverReady":        "StreamctlGate",
	"GateClosedMonotonic":                "StreamctlGate",
	"GateNoStrandedWaiter":               "StreamctlGate",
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
	{"broadcast-no-close", "dnstest", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t\ts.notify = make(chan struct{})\n\t}", "\tif s.notify != nil {\n\t\ts.notify = make(chan struct{})\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"broadcast-replace-before-close", "netconftest", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}\n\ts.notify = make(chan struct{})", "\ts.notify = make(chan struct{})\n\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"record-no-broadcast-restconf", "restconftest", []edit{{"\t\t\tStatusCode:    ex.StatusCode,\n\t\t})\n\t\ts.broadcastLocked()", "\t\t\tStatusCode:    ex.StatusCode,\n\t\t})"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-modbus", "modbustest", []edit{{"\t\tres := s.core.commit(prep)\n\t\ts.broadcastLocked()\n\t\ts.mu.Unlock()", "\t\tres := s.core.commit(prep)\n\t\ts.mu.Unlock()"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-netconf", "netconftest", []edit{{"func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n\ts.broadcastLocked()\n}", "func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n}"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"reset-no-gen-smtp", "smtptest", []edit{{"\ts.msgs = nil\n\ts.gen++\n\ts.broadcastLocked()", "\ts.msgs = nil\n\ts.broadcastLocked()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"reset-no-broadcast-syslog", "syslogtest", []edit{{"\ts.core.reset()\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\ts.core.reset()\n\ts.mu.Unlock()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"close-no-broadcast-ntp", "ntptest", []edit{{"\tcancel, conn := s.cancel, s.PacketConn\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\tcancel, conn := s.cancel, s.PacketConn\n\ts.mu.Unlock()"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"failserve-no-broadcast-radius", "radiustest", []edit{{"\tif !s.closed && s.serveErr == nil {\n\t\ts.serveErr = err\n\t\ts.broadcastLocked()\n\t}", "\tif !s.closed && s.serveErr == nil {\n\t\ts.serveErr = err\n\t}"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"serve-inline-no-broadcast-ssh", "sshtest", []edit{{"\t\t\t\tif !closed && s.serveErr == nil {\n\t\t\t\t\ts.serveErr = err\n\t\t\t\t\ts.broadcastLocked()\n\t\t\t\t}", "\t\t\t\tif !closed && s.serveErr == nil {\n\t\t\t\t\ts.serveErr = err\n\t\t\t\t}"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
	{"chan-snapshot-outside-mu-syslog", "syslogtest", []edit{{"\t\tclosed := s.closed\n\t\tserveErr := s.serveErr\n\t\tch := s.waitChanLocked()\n\t\ts.mu.Unlock()", "\t\tclosed := s.closed\n\t\tserveErr := s.serveErr\n\t\ts.mu.Unlock()\n\t\tch := s.waitChanLocked()"}}, "WaitForSnapshotsChanUnderMu", "NoLostWakeup"},
	{"gen-no-cursor-reset-netconf", "netconftest", []edit{{"\t\t} else if s.rpcGen != gen {\n\t\t\tgen = s.rpcGen\n\t\t\tnext = 0\n\t\t}", "\t\t} else if s.rpcGen != gen {\n\t\t\tgen = s.rpcGen\n\t\t}"}}, "WaitForResetsCursorOnGenChange", "ResetAllowsPostResetMatch"},
	{"gen-no-cursor-reset-ssh", "sshtest", []edit{{"\t\tif s.commandGen != gen {\n\t\t\tgen = s.commandGen\n\t\t\tnext = 0\n\t\t}", "\t\tif s.commandGen != gen {\n\t\t\tgen = s.commandGen\n\t\t}"}}, "WaitForResetsCursorOnGenChange", "ResetAllowsPostResetMatch"},
	{"ctx-direct-return-tacacs", "tacacstest", []edit{{"\t\tcase <-ctx.Done():\n\t\t\t// Scan once more: a request recorded by now must win over ctx.\n\t\t\tctxErr = ctx.Err()", "\t\tcase <-ctx.Done():\n\t\t\treturn RecordedRequest{}, fmt.Errorf(\"tacacstest: WaitForRequest failed: %w\", ctx.Err())"}}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ctx-read-after-unlock-snmp-agent", "snmptest", []edit{
		{"\t\t// Read before the scan, so a record stored before ctx ended still wins.\n\t\tctxErr := ctx.Err()\n\t\ta.mu.Lock()", "\t\ta.mu.Lock()"},
		{"\t\tch := a.waitChanLocked()\n\t\ta.mu.Unlock()", "\t\tch := a.waitChanLocked()\n\t\ta.mu.Unlock()\n\t\tctxErr := ctx.Err()"},
	}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ctx-direct-return-snmp-trap", "snmptest", []edit{{"\t\t\treturn Trap{}, fmt.Errorf(\"snmptest: WaitFor failed: %w\", ctxErr)\n\t\t}\n\n\t\tselect {\n\t\tcase <-ch:\n\t\tcase <-ctx.Done():\n\t\t}", "\t\t\treturn Trap{}, fmt.Errorf(\"snmptest: WaitFor failed: %w\", ctxErr)\n\t\t}\n\n\t\tselect {\n\t\tcase <-ch:\n\t\tcase <-ctx.Done():\n\t\t\treturn Trap{}, fmt.Errorf(\"snmptest: WaitFor failed: %w\", ctx.Err())\n\t\t}"}}, "WaitForRescansAfterCtxDone", "RecordWinsOverCancellation"},
	{"ooo-slice-cursor-dns", "dnstest", []edit{{"\t\tfor _, q := range s.core.queries {\n\t\t\tif _, ok := seen[q.Seq]; ok {\n\t\t\t\tcontinue\n\t\t\t}\n\t\t\tif seen == nil {\n\t\t\t\tseen = make(map[int]struct{})\n\t\t\t}\n\t\t\tseen[q.Seq] = struct{}{}\n\t\t\tbatch = append(batch, cloneRecordedQuery(q))\n\t\t}", "\t\tfor _, q := range s.core.queries[len(seen):] {\n\t\t\tif seen == nil {\n\t\t\t\tseen = make(map[int]struct{})\n\t\t\t}\n\t\t\tseen[q.Seq] = struct{}{}\n\t\t\tbatch = append(batch, cloneRecordedQuery(q))\n\t\t}"}}, "OutOfOrderServersTrackSeenSeq", "OutOfOrderRecordNotSkipped"},
	{"append-only-uses-insert-restconf", "restconftest", []edit{{"\t\ts.requests = append(s.requests, RecordedRequest{\n\t\t\tSeq:           ex.Seq,", "\t\ts.requests = slices.Insert(s.requests, 0, RecordedRequest{\n\t\t\tSeq:           ex.Seq,"}}, "OutOfOrderServersTrackSeenSeq", "OutOfOrderRecordNotSkipped"},
}

const (
	fizzbeeModelMutationName     = "fizzbee-unblock-guard"
	fizzbeeModelMutationProperty = "BlockedDialRequiresBlocker"
	replayMissingRollbackTarget  = "s.running = cc.rollbackRunning"
)

var fizzbeeGoMutations = []fizzbeeMutation{
	{
		name:     "hold-counts-as-partition",
		dir:      "wiretest",
		edits:    []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}},
		property: "OpenListenerStatsParity",
		wantAny:  []string{"net_partitioned", "net_held"},
	},
	{
		name: "cancel-port-leak",
		dir:  "wiretest",
		edits: []edit{{
			"if pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()",
			"if pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.mu.Unlock()",
		}},
		property: "PortReservationAndReuse",
		wantAny:  []string{"addr_in_use"},
	},
	{
		name: "bypass-block-guard",
		dir:  "wiretest",
		edits: []edit{{
			"if !part && !held {",
			"if true || (!part && !held) {",
		}},
		property: "BlockedDialRequiresBlocker",
		wantAny:  []string{"dial_state", "ln_held", "ln_partitioned", "net_held", "net_partitioned"},
	},
	{
		name:     "refuse-skips-blocked-dials",
		dir:      "wiretest",
		edits:    []edit{{"n.blockedDials.refuseLocked(match)", "_ = match"}},
		property: "UnblockThenAllowRefusal",
		wantAny:  []string{"dial_state", "last_err"},
	},
}

func locateAndMutateInDir(t *testing.T, pkgDir string, edits []edit) (string, string) {
	t.Helper()
	if len(edits) == 0 {
		t.Fatal("mutation has no edits")
	}
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		t.Fatal(err)
	}
	type fileContent struct {
		path string
		src  string
	}
	var files []fileContent
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		p := filepath.Join(pkgDir, name)
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, fileContent{path: p, src: strings.ReplaceAll(string(b), "\r\n", "\n")})
	}

	matchedIdx := -1
	var matchedFiles []string
	for i, f := range files {
		if strings.Count(f.src, edits[0].before) > 0 {
			matchedIdx = i
			matchedFiles = append(matchedFiles, f.path)
		}
	}
	if len(matchedFiles) != 1 {
		t.Fatalf("mutation %q in %s: matched %d files (%v), want 1", edits[0].before, pkgDir, len(matchedFiles), matchedFiles)
	}

	src := files[matchedIdx].src
	for i, f := range files {
		for _, change := range edits {
			n := strings.Count(f.src, change.before)
			if i == matchedIdx {
				if n != 1 {
					t.Fatalf("stale mutation %q in %s: found %d edit sites, want 1", change.before, f.path, n)
				}
			} else if n != 0 {
				t.Fatalf("ambiguous mutation %q: found %d occurrences in non-target file %s", change.before, n, f.path)
			}
		}
	}
	for _, change := range edits {
		src = strings.Replace(src, change.before, change.after, 1)
	}
	return files[matchedIdx].path, src
}

func TestMutationCatalogTargets(t *testing.T) {
	root := filepath.Join("..", "..")
	for _, m := range wire {
		t.Run("wiretest/"+m.name, func(t *testing.T) {
			if _, ok := wireModelByProperty[m.property]; !ok {
				t.Fatalf("no TLA+ model mapping for wiretest property %q", m.property)
			}
			locateAndMutateInDir(t, filepath.Join(root, "wiretest", filepath.FromSlash(m.dir)), m.edits)
		})
	}
	for _, r := range wireRejects {
		t.Run("wiretest-reject/"+r.name, func(t *testing.T) {
			if r.want == "" {
				t.Fatal("AST reject missing expected error text")
			}
			locateAndMutateInDir(t, filepath.Join(root, "wiretest", filepath.FromSlash(r.dir)), r.edits)
		})
	}
	for _, m := range netconf {
		t.Run("netconftest/"+m.name, func(t *testing.T) {
			locateAndMutateInDir(t, filepath.Join(root, "netconftest", filepath.FromSlash(m.dir)), m.edits)
		})
	}
	for _, m := range waitfor {
		t.Run("waitfor/"+m.name, func(t *testing.T) {
			if !slices.Contains(waitforPackages, m.dir) {
				t.Fatalf("waitfor mutant %s targets unlisted package %q", m.name, m.dir)
			}
			locateAndMutateInDir(t, filepath.Join(root, filepath.FromSlash(m.dir)), m.edits)
		})
	}
	for _, m := range fizzbeeGoMutations {
		t.Run("fizzbee/"+m.name, func(t *testing.T) {
			if len(m.wantAny) == 0 {
				t.Fatal("FizzBee mutant missing wantAny tokens")
			}
			locateAndMutateInDir(t, filepath.Join(root, filepath.FromSlash(m.dir)), m.edits)
		})
	}
	t.Run("replay/missing-rollback", func(t *testing.T) {
		locateAndMutateInDir(t, filepath.Join(root, "netconftest"), []edit{{replayMissingRollbackTarget, ""}})
	})
	for _, group := range []struct {
		skill    string
		controls []fairnessControl
	}{
		{"wiretest-synchronization", schedulerControls},
		{"wiretest-synchronization", faultTeardownControls},
		{"wiretest-synchronization", dialQueueControls},
		{"wiretest-synchronization", gateControls},
		{"waitfor-notification", waitforControls},
	} {
		for _, c := range group.controls {
			t.Run("control/"+c.name, func(t *testing.T) {
				if c.witness == "" {
					t.Fatal("fairness control missing witness")
				}
				modelPath := filepath.Join("..", "skills", group.skill, "model", c.model+".tla")
				b, err := os.ReadFile(modelPath)
				if err != nil {
					t.Fatal(err)
				}
				src := strings.ReplaceAll(string(b), "\r\n", "\n")
				if n := strings.Count(src, c.remove); n != 1 {
					t.Fatalf("stale fairness control %q in %s: found %d occurrences, want 1", c.remove, modelPath, n)
				}
			})
		}
	}
}
