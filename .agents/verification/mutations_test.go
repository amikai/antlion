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
	{"notify-close", "internal/core/notify.go", []edit{{"close(*ch)", ""}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"notify-order", "internal/core/notify.go", []edit{{"close(*ch)\n\t*ch = make(chan struct{})", "*ch = make(chan struct{})\n\tclose(*ch)"}}, "NotifyChanClosesBeforeReplace", "NoStrandedPacketOrReader"},
	{"half-lock-order", "internal/core/pipe.go", []edit{{"first.order > second.order", "false"}}, "LockHalvesOrdersByHalfOrder", "NoLockOrderCycle"},
	{"pipehalf-locks-net-mu", "internal/core/pipe_lifecycle.go", []edit{{"\t\th.inflightBytes = 0\n\t\tclose(h.readClosedCh)", "\t\th.inflightBytes = 0\n\t\th.tracker.fire()\n\t\tclose(h.readClosedCh)"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"pipehalf-direct-net-mu-lock", "internal/core/pipe_lifecycle.go", []edit{{"\t\th.inflightBytes = 0\n\t\tclose(h.readClosedCh)", "\t\th.inflightBytes = 0\n\t\tvar n struct{ mu struct{ Lock func() } }\n\t\tn.mu.Lock()\n\t\tclose(h.readClosedCh)"}}, "PipeHalfNeverLocksNetMu", "NoLockOrderCycle"},
	{"busy-reader", "internal/core/pipe.go", []edit{{"if blocked {\n\t\t\treadable = nil", "if blocked {"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"busy-writer", "internal/core/pipe.go", []edit{{"wake := h.writeWake\n\tpeerResetAt := h.peerResetAt\n\treadClosedCh := h.readClosedCh\n\tif h.revBlocked || h.readClosed {", "wake := h.writeWake\n\tpeerResetAt := h.peerResetAt\n\treadClosedCh := h.readClosedCh\n\tif h.blocked {"}}, "BlockedWaitOmitsPeerCloseAndReadable", "NoSynctestBusySpin"},
	{"inflight-close-spin", "internal/core/pipe.go", []edit{{`} else if len(h.inflight) == 0 {`, `} else if len(h.inflight) >= 0 {`}}, "InflightCloseOmitsPeerClose", "NoSynctestBusySpin"},
	{"partition-leak", "internal/core/pipe.go", []edit{{"!h.blocked && !h.revBlocked && h.readClosed", "!h.blocked && h.readClosed"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"reset-direction", "internal/core/pipe.go", []edit{{"!h.revBlocked && h.readReset", "!h.blocked && h.readReset"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"refusal-leak", "net_dial.go", []edit{{"if pd.closeErr != nil || pd.blocked || !match(pd) {", "if pd.closeErr != nil || !match(pd) {"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"pending-dial-wake", "net_topology.go", []edit{{"\t\tif wasBlocked != pd.blocked {\n\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t}", "\t\tif wasBlocked != pd.blocked {\n\t\t}"}}, "BlockWakesPendingDial", "NoStrandedWaiterAfterHealOrClose"},
	{"accept-wake", "net_dial.go", []edit{{"core.NotifyChan(&ln.acceptWake)", ""}}, "QueuedDialWakesAccept", "NoStrandedWaiterAfterHealOrClose"},
	{"ended-dial", "net_topology.go", []edit{{"func (n *Net) syncPendingDialsLocked() {\n\tfor _, pd := range n.blockedDials {\n\t\tif pd.ended() {\n\t\t\tcontinue\n\t\t}", "func (n *Net) syncPendingDialsLocked() {\n\tfor _, pd := range n.blockedDials {"}}, "AcceptSkipsEndedDials", "AcceptClaimsLiveDial"},
	{"orphaned-dial", "net_topology.go", []edit{{"n.syncPendingDialsLocked()", ""}}, "RulesReachOrphanedDials", "NoStrandedWaiterAfterHealOrClose"},
	{"context-under-lock", "net_dial.go", []edit{{"pd.blocked = false\n\t\t\tif chanClosed(ctxDone) {\n\t\t\t\treturn failDial(parentCtx, nil)\n\t\t\t}", "pd.blocked = false\n\t\t\tif parentCtx.Err() != nil {\n\t\t\t\treturn failDial(parentCtx, nil)\n\t\t\t}"}}, "ContextsCalledOutsideNetMu", "NoLockOrderCycle"},
	{"forgotten-eof", "internal/core/pipe.go", []edit{{"h.readErr = io.EOF", ""}}, "ObservedPeerSignalsStick", "ObservedSignalPersists"},
	{"one-sided-reset", "internal/core/pipe.go", []edit{{"\tif err := h.writeStateErrLocked(cancel, true); err != nil {\n\t\t\tisReset := h.writeErrIsReset\n\t\t\th.mu.Unlock()\n\t\t\tif isReset {\n\t\t\t\te.r.noteReadReset(err)\n\t\t\t}\n\t\t\treturn err", "\tif err := h.writeStateErrLocked(cancel, true); err != nil {\n\t\t\tisReset := h.writeErrIsReset\n\t\t\th.mu.Unlock()\n\t\t\tif isReset {\n\t\t\t}\n\t\t\treturn err"}}, "ResetCarriedToOtherHalf", "ObservedSignalPersists"},
	{"heal-reverse", "net_topology.go", []edit{{"\tsrvHadInflight := st.srvConn.setWriteBlocked(s2c, c2s)\n", "\tsrvHadInflight := false\n"}}, "PartitionGatesPeerObservations", "PartitionBlackholeIsolation"},
	{"rejoin-wake", "net_topology.go", []edit{{"Reason: \"rejoin\",\n\t}, nil)\n\thealResets := n.syncActiveStreamsLocked()\n\tcore.NotifyChan(&n.partWake)", "Reason: \"rejoin\",\n\t}, nil)\n\thealResets := n.syncActiveStreamsLocked()"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"heal-wake", "internal/core/pipe_lifecycle.go", []edit{{"if !fwd || !rev {\n\t\tNotifyChan(&w.readWake)", "if !fwd || !rev {"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-wake", "internal/core/pipe_lifecycle.go", []edit{{"\t} else {\n\t\tNotifyChan(&h.writeWake)\n\t}", "\t} else {\n\t}"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"late-reset-write-wake", "internal/core/pipe_lifecycle.go", []edit{{"NotifyChan(&h.readWake)\n\treturn false", "return false"}}, "UnblockNotifiesReadAndWriteWake", "NoStrandedWaiterAfterHealOrClose"},
	{"reset-buffer", "internal/core/pipe_lifecycle.go", []edit{{"h.writeReset = true\n\th.readerResetErr = err\n\th.buf = bytes.Buffer{}", "h.writeReset = true\n\th.readerResetErr = err"}}, "HalfClosePreservesAndResetDiscards", "HalfCloseAndResetSemantics"},
	{"inflight-early-eof", "internal/core/pipe.go", []edit{{"if len(h.inflight) > 0 {\n\t\t\t\tif !h.inflight[0].pendingBlock {\n\t\t\t\t\tnextDeliver = h.inflight[0].deliverAt\n\t\t\t\t}", "if false && len(h.inflight) > 0 {\n\t\t\t\tif !h.inflight[0].pendingBlock {\n\t\t\t\t\tnextDeliver = h.inflight[0].deliverAt\n\t\t\t\t}"}}, "InflightPreservedBeforeEOF", "HalfCloseAndResetSemantics"},
	{"inflight-close-read-leak", "internal/core/pipe_lifecycle.go", []edit{{"func (h *pipeHalf) closeReadLocked() bool {\n\tfire := false\n\tif !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len() + h.inflightBytes\n\t\t}", "func (h *pipeHalf) closeReadLocked() bool {\n\tfire := false\n\tif !h.readClosed {\n\t\th.readClosed = true\n\t\tif h.blocked || h.revBlocked {\n\t\t\th.deadBytes += h.buf.Len()\n\t\t}"}}, "InflightDeadBytesAccountedOnClose", "HalfCloseAndResetSemantics"},
	{"reset-after-close", "internal/core/pipe_lifecycle.go", []edit{{"e.closeLocalChannelsLocked()\n\n\tif !e.r.readClosed || !e.w.writeClosed {\n\t\tif afterInflight && len(e.w.inflight) > 0 {", "e.closeLocalChannelsLocked()\n\n\tif true {\n\t\tif afterInflight && len(e.w.inflight) > 0 {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"linger-reset-after-close", "pipe.go", []edit{{"if !snap.Read.Closed || !snap.Write.Closed {", "_ = snap\n\t\tif true {"}}, "ResetAfterCloseIsNoOp", "HalfCloseAndResetSemantics"},
	{"core-write-no-reserve", "internal/core/pipe.go", []edit{{"h.reservedBytes += reserved", ""}}, "CoreWriteTwoPhaseReserved", "HalfCloseAndResetSemantics"},
	{"core-blocking-no-freeze", "internal/core/pipe_lifecycle.go", []edit{{"w.freezeInflightLocked(time.Now())", ""}}, "CoreBlockingFreezeAndRebase", "HalfCloseAndResetSemantics"},
	{"core-abort-local-no-discard", "internal/core/pipe_lifecycle.go", []edit{{"e.w.inflight = nil", ""}}, "CoreAbortLocalKeepsPeerOpen", "HalfCloseAndResetSemantics"},
	{"core-read-cancel-after-ready", "internal/core/pipe.go", []edit{{"if chanClosed(cancel) {\n\t\treturn ErrCanceled\n\t}\n\tif !h.readDeadline.IsZero()", "if false && chanClosed(cancel) {\n\t\treturn ErrCanceled\n\t}\n\tif !h.readDeadline.IsZero()"}}, "CoreReadChecksCancelBeforeReady", "GateCancelPriorityOverReady"},
	{"port-leak", "net_listener.go", []edit{{"delete(n.streams, srvConn)\n\tn.releaseClientPortLocked(hostAddrPort{host: cliHost, ap: cliAP}, seq)", "delete(n.streams, srvConn)"}}, "StreamTeardownUnregistersFromNet", "StreamRegistryCleanOnTeardown"},
	{"close-under-lock", "net.go", []edit{{"clear(n.maxDeliv)\n\tn.sched.CloseLocked()\n\tn.mu.Unlock()\n\n\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}\n\tn.sched.Wait()", "clear(n.maxDeliv)\n\tn.sched.CloseLocked()\n\tn.sched.Wait()\n\tn.mu.Unlock()\n\n\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}"}}, "NetCloseAndSchedulerExitCleanly", "NoSchedulerCloseDeadlock"},
	{"scheduler-spin", "internal/core/heap.go", []edit{{"case <-wake:\n\t\t\t\tcontinue", "default:\n\t\t\t\tcontinue\n\t\t\tcase <-wake:\n\t\t\t\tcontinue"}}, "SchedulerSelectsWithoutDefaultSpin", "NoSchedulerBusySpin"},
	{"lazy-start", "net_packet.go", []edit{{"flushed, flAborts := n.flushDueLocked(now)\n\t*post = append(*post, flushed...)\n\t*aborts = append(*aborts, flAborts...)\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preempted)", "n.sched.EnsureStartedLocked(n.events.Len() > 0, preempted)"}}, "SchedulerFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"timer-wake", "internal/core/heap.go", []edit{{"if preempted {\n\t\tNotifyChan(&s.wake)\n\t}", "if preempted {\n\t}"}}, "SchedulerWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"reader-wake", "net_packet.go", []edit{{"core.NotifyChan(&ep.readable)", ""}}, "DeliverNotifiesReadable", "NoStrandedPacketOrReader"},
	{"queue-cap", "internal/core/packet_queue.go", []edit{{"q.count >= capLimit", "q.count > capLimit"}}, "DeliverEnforcesQueueCap", "QueueBoundAndDeliveryAccounting"},
	{"release-lazy-start", "net_packet.go", []edit{{"flushed, aborts := n.flushDueLocked(now)\n\t*post = append(*post, flushed...)\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preemptedAny)", "var aborts []*StreamConn\n\tn.sched.EnsureStartedLocked(n.events.Len() > 0, preemptedAny)"}}, "ReleaseFlushesBeforeLazyStart", "LazySchedulerOnlyForDelayedPackets"},
	{"release-timer-wake", "net_packet.go", []edit{{"if preempted {\n\t\t\tpreemptedAny = true\n\t\t}", "_ = preempted"}}, "ReleaseWakesOnEmptyOrEarlierHead", "NoMissedTimerPreemption"},
	{"release-all-retained", "net_topology.go", []edit{{"toRelease := n.held\n\tn.held = nil", "toRelease := n.held"}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-retained", "net_topology.go", []edit{{"n.held = kept", ""}}, "ReleaseDrainsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-all-empty", "net_topology.go", []edit{{"toRelease := n.held\n", "toRelease := n.held[:0]\n"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-empty", "net_topology.go", []edit{{"toRelease = append(toRelease, hp)", "toRelease = append(toRelease, hp)[:0]"}}, "ReleaseForwardsHeldPackets", "QueueBoundAndDeliveryAccounting"},
	{"release-partition-drop", "net_packet.go", []edit{{"n.pktStats.Partitioned++\n\t\t\tn.recordTraceLocked(post, TraceEvent{\n\t\t\t\tAt:     now,\n\t\t\t\tKind:   TracePacketPartitioned,\n\t\t\t\tFrom:   hp.link.from,\n\t\t\t\tTo:     hp.link.to,\n\t\t\t\tReason: \"partition\",\n\t\t\t}, hp.data)\n\t\t\tcontinue", "continue"}}, "HoldReleaseConservesAccounting", "QueueBoundAndDeliveryAccounting"},
	{"close-once-no-close", "fault.go", []edit{{"defer close(done)", ""}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"close-once-no-cache", "fault.go", []edit{{"c.err = fn()\n\treturn c.err", "return fn()"}}, "CloseOnceClosesDoneAndCachesErr", "NoStrandedTeardownWaiter"},
	{"teardown-no-inflight-wait", "fault_conn.go", []edit{{"if wait := f.closeInFlight; wait != nil {\n\t\t\tf.closeMu.Unlock()\n\t\t\t<-wait\n\t\t\tcontinue\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"teardown-no-cache", "fault_conn.go", []edit{{"if f.closedUnderlying {\n\t\t\terr := f.closeErr\n\t\t\tf.closeMu.Unlock()\n\t\t\treturn true, err\n\t\t}", ""}}, "TeardownSerializesInFlightAndCachesResult", "NoDoubleUnderlyingTeardown"},
	{"run-teardown-no-close-inflight", "fault_conn.go", []edit{{"f.closeInFlight = nil\n\t\tclose(inFlight)", "f.closeInFlight = nil"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"run-teardown-cache-unconditional", "fault_conn.go", []edit{{"if closed {\n\t\t\tf.closedUnderlying = true\n\t\t\tf.closeErr = err\n\t\t}", "f.closedUnderlying = true\n\t\tf.closeErr = err"}}, "RunTeardownDefersClearAndCloseInFlight", "NoStrandedTeardownWaiter"},
	{"reset-unsupported-closes-gate", "fault_conn.go", []edit{{"closed, err := f.teardownUnderlying(true, false)\n\tif !closed {\n\t\treturn err\n\t}", "_, err := f.teardownUnderlying(true, false)"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-unsupported-fallback-close", "fault_conn.go", []edit{{"if !allowFallback {\n\t\t\treturn false, err\n\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-linger-unsupported-closes", "fault_conn.go", []edit{{"if errors.Is(err, errors.ErrUnsupported) {\n\t\t\t\t\treturn true, err\n\t\t\t\t}", ""}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"reset-close-unsupported-conflated", "fault_conn.go", []edit{{"return false, c.Close()", "return true, c.Close()"}}, "ResetUnsupportedLeavesFaultConnOpen", "TeardownResultMonotonicAndExact"},
	{"accept-reverse-order", "net_listener.go", []edit{{"claimed = l.pending[0]\n\t\t\tl.pending = slices.Delete(l.pending, 0, 1)", "claimed = l.pending[len(l.pending)-1]\n\t\t\tl.pending = l.pending[:len(l.pending)-1]"}}, "AcceptIteratesPendingInFIFOOrder", "PendingFIFOAndNoHOLBlocking"},
	{"d14-backlog-no-cap", "net_dial.go", []edit{{"if len(ln.pending)+ln.handshaking >= ln.backlog {", "if false && len(ln.pending)+ln.handshaking >= ln.backlog {"}}, "D14BoundedBacklogAndHandshakeOrder", "PendingFIFOAndNoHOLBlocking"},
	{"unregister-keeps-blocked-ln", "net_listener.go", []edit{{"if !pd.blocked && pd.closeErr == nil {\n\t\t\t\tpd.closeErr = syscall.ECONNREFUSED\n\t\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t\t}\n\t\t\tpd.ln = nil", "if !pd.blocked && pd.closeErr == nil {\n\t\t\t\tpd.closeErr = syscall.ECONNREFUSED\n\t\t\t\tcore.NotifyChan(&pd.blockWake)\n\t\t\t}"}}, "UnregisterClearsBlockedDialListenerAndRetainsRefused", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-record", "net_dial.go", []edit{
		{"\t\tif pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\tn.mu.Unlock()\n\t\t\t}", "\t\tif pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.mu.Unlock()\n\t\t\t}"},
		{"\t\tpd.blockedByPart = part\n\t\tif chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\tn.mu.Unlock()\n\t\t\t}", "\t\tpd.blockedByPart = part\n\t\tif chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()\n\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\tn.mu.Lock()\n\t\t\t\tn.mu.Unlock()\n\t\t\t}"},
		{"\t\t\tif blockedTimeout {\n\t\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\t\tn.mu.Unlock()\n\t\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\t\tn.mu.Lock()\n\t\t\t\t\tn.recordTCPBlockedTimeoutLocked(pd)\n\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t}", "\t\t\tif blockedTimeout {\n\t\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\t\tn.mu.Unlock()\n\t\t\t\tif errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(parentCtx.Err(), context.Canceled) {\n\t\t\t\t\tn.mu.Lock()\n\t\t\t\t\tn.mu.Unlock()\n\t\t\t\t}"},
	}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-swap-held", "net_dial.go", []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"blocked-timeout-no-listener-stats", "net_dial.go", []edit{{"pd.ln.stats.Held++", ""}}, "BlockedTimeoutAttributesNetAndListener", "MultiDialBlockedTimeoutAccounting"},
	{"resolve-no-drain-done", "net_dial.go", []edit{{"defer func() {\n\t\tif !stop() {\n\t\t\t<-done\n\t\t}\n\t}()", "defer stop()"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"resolve-no-post-close-check", "net_dial.go", []edit{{"if closed {\n\t\treturn nil, net.ErrClosed\n\t}\n\treturn filterTargets(ips), nil", "_ = closed\n\treturn filterTargets(ips), nil"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"net-close-no-cancel", "net.go", []edit{{"close(n.closedCh)\n\tn.closeCancel()", "close(n.closedCh)"}}, "ResolveCancelsOnNetCloseAndDrainsAfterFunc", "ResolveCancellationAndNoLeak"},
	{"refuse-skips-blocked-dials", "net_topology.go", []edit{{"n.blockedDials.refuseLocked(match)", "_ = match"}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"refuse-split-lock", "net_topology.go", []edit{{"for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.refusePendingDialsLocked()", "for _, sel := range sels {\n\t\tn.refused[sel] = true\n\t}\n\tn.mu.Unlock()\n\tn.mu.Lock()\n\tn.refusePendingDialsLocked()"}}, "RefuseClearsUnblockedDialsUnderLock", "RefusedUnblockedDialNeverSucceeds"},
	{"d15-crash-no-refuse", "net_topology.go", []edit{{"n.blockedDials.refuseLocked(func(pd *pendingTCPDial) bool {\n\t\treturn pd.srvHost == hid\n\t})", ""}}, "D15HostCrashAndPauseSemantics", "RefusedUnblockedDialNeverSucceeds"},
	{"handshake-skip-delay", "net_dial.go", []edit{{"if delay > 0 {", "if false && delay > 0 {"}}, "HandshakeWaitsOutsideNetMuAndRespectsBlockers", "HandshakeRespectsTimerAndBlockers"},
	{"handshake-watch-closed-ln-while-blocked", "net_dial.go", []edit{{"if !pd.blocked && pd.ln != nil {\n\t\t\tlnClosed = pd.ln.closedCh\n\t\t}", "if pd.ln != nil {\n\t\t\tlnClosed = pd.ln.closedCh\n\t\t}"}}, "HandshakeBlockedIgnoresClosedListener", "HandshakeRespectsTimerAndBlockers"},
	{"on-packet-under-lock", "net_packet.go", []edit{{"n.pktSeq[lk]++\n\tlinkSeq := n.pktSeq[lk]\n\tn.mu.Unlock()", "n.pktSeq[lk]++\n\tlinkSeq := n.pktSeq[lk]"}}, "OnPacketHookCalledOutsideNetMu", "OnPacketHookOutsideNetMu"},
	{"on-accept-under-lock", "net_listener.go", []edit{{"hooks := l.net.snapshotConnHooksLocked(l)\n\t\t\tl.net.mu.Unlock()", "hooks := l.net.snapshotConnHooksLocked(l)"}}, "OnAcceptHookCalledOutsideNetMu", "OnAcceptHookOutsideNetMu"},
	{"on-accept-close-skips-srv-conn", "net.go", []edit{{"\tfor _, st := range streams {\n\t\t_ = st.srvConn.Close()\n\t\t_ = st.cliConn.Close()\n\t}", "\tfor _, st := range streams {\n\t\t_ = st.cliConn.Close()\n\t}"}}, "NetCloseClosesAcceptedStream", "OnAcceptHookOutsideNetMu"},
	{"gate-locks-net-mu", "internal/streamctl/gate.go", []edit{{"func (g *Gate) ReleaseDir(isRead bool) {\n\tg.mu.Lock()", "func (g *Gate) ReleaseDir(isRead bool) {\n\tvar net struct{ mu struct{ Lock func() } }\n\tnet.mu.Lock()\n\tg.mu.Lock()"}}, "GateNeverLocksNetMu", "GateNoLockInversion"},
	{"gate-pre-transfer-under-mu", "internal/streamctl/gate.go", []edit{{"fn := g.preTransfer\n\tg.mu.Unlock()\n\treturn fn", "fn := g.preTransfer\n\tdefer g.mu.Unlock()\n\treturn fn"}}, "GatePreTransferOutsideMu", "GateNoLockInversion"},
	{"gate-lifecycle-under-mu", "internal/streamctl/gate.go", []edit{{"\t\tonClosed = g.onClosed\n\t}\n\tg.mu.Unlock()\n\tif onClosed != nil {\n\t\tonClosed()\n\t}", "\t\tonClosed = g.onClosed\n\t}\n\tif onClosed != nil {\n\t\tonClosed()\n\t}\n\tg.mu.Unlock()"}}, "GateLifecycleHooksOutsideMu", "GateNoLockInversion"},
	{"gate-ctrl-no-notify", "internal/streamctl/gate.go", []edit{{"\tif d.dropToken == token {\n\t\td.clearDropLocked()\n\t\tnotifyChan(&d.cancelCh)", "\tif d.dropToken == token {\n\t\td.clearDropLocked()"}}, "GateCtrlNotifiesCancelAndWake", "GateNoStrandedWaiter"},
	{"gate-acquire-no-busy", "internal/streamctl/gate.go", []edit{{"\t\tif !d.busy {\n\t\t\td.busy = true", "\t\tif !d.busy {"}}, "GateAcquireSerializesAndReleases", "GateNoStrandedWaiter"},
	{"gate-aborted-spin", "internal/streamctl/gate.go", []edit{{"if base.Gate == GateAborted {", "if false && base.Gate == GateAborted {"}}, "GateAbortedReturnsWithoutSpin", "GateClosedMonotonic"},
	{"gate-base-wake-drop", "internal/streamctl/gate.go", []edit{{"BaseWake:    base.Wake,", "BaseWake:    nil,"}}, "GateBaseWakeOnStall", "GateNoStrandedWaiter"},
	{"gate-clear-drop-after-unlock", "internal/streamctl/gate.go", []edit{{
		"\t\tif tok := d.releaseDropToken; tok != 0 {\n\t\t\td.releaseDropToken = 0\n\t\t\tif d.dropToken == tok {\n\t\t\t\td.clearDropLocked()\n\t\t\t\tnotifyChan(&d.cancelCh)\n\t\t\t\tnotifyChan(&d.wake)\n\t\t\t}\n\t\t}\n\t\td.busy = false\n\t\tnotifyChan(&d.free)\n\t}\n\tg.mu.Unlock()",
		"\t\ttok := d.releaseDropToken\n\t\td.releaseDropToken = 0\n\t\td.busy = false\n\t\tnotifyChan(&d.free)\n\t\tg.mu.Unlock()\n\t\tg.ClearDropIfToken(isRead, tok)\n\t\treturn\n\t}\n\tg.mu.Unlock()",
	}}, "GateClearDropOnReleaseAtomic", "GateDirExclusive"},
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
		{"\"github.com/amikai/antlion/internal/lock\"", "\"sync\""},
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
	{"broadcast-no-close", "dnstest/server.go", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t\ts.notify = make(chan struct{})\n\t}", "\tif s.notify != nil {\n\t\ts.notify = make(chan struct{})\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"broadcast-replace-before-close", "netconftest/server.go", []edit{{"\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}\n\ts.notify = make(chan struct{})", "\ts.notify = make(chan struct{})\n\tif s.notify != nil {\n\t\tclose(s.notify)\n\t}"}}, "BroadcastClosesBeforeReplace", "NoLostWakeup"},
	{"record-no-broadcast-restconf", "restconftest/server.go", []edit{{"\t\t\tStatusCode:    ex.StatusCode,\n\t\t})\n\t\ts.broadcastLocked()", "\t\t\tStatusCode:    ex.StatusCode,\n\t\t})"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-modbus", "modbustest/server.go", []edit{{"\t\tres := s.core.commit(prep)\n\t\ts.broadcastLocked()\n\t\ts.mu.Unlock()", "\t\tres := s.core.commit(prep)\n\t\ts.mu.Unlock()"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"record-no-broadcast-netconf", "netconftest/session.go", []edit{{"func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n\ts.broadcastLocked()\n}", "func (s *Server) recordLocked(rec RPC) {\n\ts.rpcs = append(s.rpcs, rec)\n}"}}, "RecordBroadcastsUnderMu", "NoLostWakeup"},
	{"reset-no-gen-smtp", "smtptest/server.go", []edit{{"\ts.msgs = nil\n\ts.gen++\n\ts.broadcastLocked()", "\ts.msgs = nil\n\ts.broadcastLocked()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"reset-no-broadcast-syslog", "syslogtest/server.go", []edit{{"\ts.core.reset()\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\ts.core.reset()\n\ts.mu.Unlock()"}}, "ResetIncrementsGenAndBroadcasts", "ResetAllowsPostResetMatch"},
	{"close-no-broadcast-ntp", "ntptest/server.go", []edit{{"\tcancel, conn := s.cancel, s.PacketConn\n\ts.broadcastLocked()\n\ts.mu.Unlock()", "\tcancel, conn := s.cancel, s.PacketConn\n\ts.mu.Unlock()"}}, "CloseAndFailServeBroadcast", "NoLostWakeup"},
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
		file:     "wiretest/net_dial.go",
		edits:    []edit{{"n.streamStats.Held++", "n.streamStats.Partitioned++"}},
		property: "OpenListenerStatsParity",
		wantAny:  []string{"net_partitioned", "net_held"},
	},
	{
		name: "cancel-port-leak",
		file: "wiretest/net_dial.go",
		edits: []edit{{
			"if pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.releaseClientPortLocked(cliKey, portTag)\n\t\t\tn.mu.Unlock()",
			"if pd.blocked && chanClosed(blockedDone) {\n\t\t\tn.mu.Unlock()",
		}},
		property: "PortReservationAndReuse",
		wantAny:  []string{"addr_in_use"},
	},
	{
		name: "bypass-block-guard",
		file: "wiretest/net_dial.go",
		edits: []edit{{
			"if !part && !held {",
			"if true || (!part && !held) {",
		}},
		property: "BlockedDialRequiresBlocker",
		wantAny:  []string{"dial_state", "ln_held", "ln_partitioned", "net_held", "net_partitioned"},
	},
	{
		name:     "refuse-skips-blocked-dials",
		file:     "wiretest/net_topology.go",
		edits:    []edit{{"n.blockedDials.refuseLocked(match)", "_ = match"}},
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

func cloneSandbox(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	if err := os.CopyFS(dst, os.DirFS(src)); err != nil {
		t.Fatal(err)
	}
	return dst
}

func sweep(t *testing.T, pkg, skill string, cases []mutation) {
	tmp := copySkillSandbox(t, pkg, skill)
	skillDir := filepath.Join(".agents", "skills", skill)
	checkScript := filepath.Join(skillDir, "scripts", "check.go")
	runChecker := func(t *testing.T, dir string, flags ...string) (string, error) {
		t.Helper()
		// Each checker resolves repoRoot from runtime.Caller(0), so build/run
		// check.go from dir rather than sharing one binary across sandboxes.
		// Verify no TLC state leaks into the export directory on pass or fail.
		exportDir := t.TempDir()
		args := []string{"go", "run", checkScript, "--workers=1", "--export-dir", exportDir}
		out, runErr := command(t, dir, append(args, flags...)...)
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
	baseline, err := runChecker(t, tmp, "--strict-drift")
	if err != nil {
		t.Fatalf("baseline: %v\n%s", err, baseline)
	}
	runControls := func(controls []fairnessControl) {
		for _, control := range controls {
			t.Run(control.name, func(t *testing.T) {
				t.Parallel()
				subTmp := cloneSandbox(t, tmp)
				model := filepath.Join(subTmp, skillDir, "model")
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
				flags := []string{"--strict-drift"}
				if pkg == "wiretest" {
					flags = append(flags, "--model="+control.model)
				}
				out, err := runChecker(t, subTmp, flags...)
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
		runControls(gateControls)
		for _, reject := range []struct {
			name, file string
			edits      []edit
			want       string
		}{
			{"wait-arm", "internal/core/notify.go", []edit{{"case <-ch4:", ""}}, "waitDeadline helpers must block on all wake channels and timerC"},
			{"release-rule", "net_topology.go", []edit{{"delete(n.holds, lk)", ""}}, "Release and ReleaseAll must remove covered hold rules before collecting packets"},
			{"release-all-rules", "net_topology.go", []edit{{"clear(n.holds)\n\ttoRelease := n.held", "toRelease := n.held"}}, "Release and ReleaseAll must remove covered hold rules before collecting packets"},
			{"deliver-closed", "net_packet.go", []edit{{"if ep == nil || ep.closed {", "if ep == nil {"}}, "extract Go AST facts: deliverLocked must reject missing or closed endpoints before enqueue"},
			{"stall-no-closed-snapshot", "fault_conn.go", []edit{{"closedCh := snap.ClosedCh", "closedCh := (chan struct{})(nil)"}}, "extract Go AST facts: wiretest.FaultConn.waitStallUnlock must snapshot deadline and close channels under f.mu before waitDeadline"},
			{"fail-no-gate-delegate", "fault_conn.go", []edit{{"f.gate.Fail(true, err)", ""}}, "extract Go AST facts: wiretest.FaultConn Fail/Stall/DropNext must delegate to streamctl.Gate"},
			{"drop-reset-flag-missing", "fault_conn.go", []edit{{"f.disconnectReset = true\n\t\tuseReset = true", "useReset = true"}}, "extract Go AST facts: wiretest.FaultConn.disconnectDropLocked must call gate.MarkDisconnected and set disconnectReset/useReset for DropReset"},
			{"packet-close-no-gate-mark", "fault_packet.go", []edit{{"f.gate.MarkClosed()", ""}}, "extract Go AST facts: wiretest.FaultPacketConn.Close must mark gate closed before closeUnderlying"},
			{"on-packet-no-recheck-close", "net_packet.go", []edit{{"\tif e.closed || n.closed {\n\t\treturn e.opErr(\"write\", udpAddrFromAddrPort(tgt.ap), net.ErrClosed)\n\t}\n", ""}}, "extract Go AST facts: sendToOneTarget must invoke PostFanout outside Net.mu and re-check close, deadline, and partition"},
			{"on-packet-no-recheck-partition", "net_packet.go", []edit{{"\tif n.isBlockedByPartOrPauseLocked(e.host, tgt.host, srcAP, tgt.ap) {\n\t\tn.pktStats.Partitioned++\n\t\tn.recordTraceLocked(post, TraceEvent{\n\t\t\tAt:     now,\n\t\t\tKind:   TracePacketPartitioned,\n\t\t\tFrom:   srcAP,\n\t\t\tTo:     tgt.ap,\n\t\t\tReason: \"partition\",\n\t\t}, origData)\n\t\treturn nil\n\t}\n", ""}}, "extract Go AST facts: sendToOneTarget must invoke PostFanout outside Net.mu and re-check close, deadline, and partition"},
			{"on-accept-early-accepted", "net_listener.go", []edit{
				{"\t\t\thooks := l.net.snapshotConnHooksLocked(l)", "\t\t\tif st != nil {\n\t\t\t\tst.accepted = true\n\t\t\t}\n\t\t\thooks := l.net.snapshotConnHooksLocked(l)"},
				{"\t\t\tif st != nil {\n\t\t\t\tst.accepted = true\n\t\t\t}\n\t\t\tl.net.streamStats.Accepted++", "\t\t\tl.net.streamStats.Accepted++"},
			}, "extract Go AST facts: StreamListener.Accept must run OnAccept outside Net.mu and set st.accepted after"},
			{"on-accept-no-close-clear", "net.go", []edit{{"\tn.connHooks = nil\n", ""}}, "extract Go AST facts: Net.Close must clear n.connHooks under Net.mu"},
		} {
			t.Run(reject.name, func(t *testing.T) {
				t.Parallel()
				subTmp := cloneSandbox(t, tmp)
				path := filepath.Join(subTmp, pkg, filepath.FromSlash(reject.file))
				apply(t, path, reject.edits)
				if out, err := command(t, subTmp, "go", "build", "./"+pkg+"/..."); err != nil {
					t.Fatalf("invalid mutant: %v\n%s", err, out)
				}
				out, err := runChecker(t, subTmp)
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
			t.Parallel()
			subTmp := cloneSandbox(t, tmp)
			targetPkg := pkg
			targetFile := m.file
			if pkg == "waitfor" {
				var ok bool
				targetPkg, targetFile, ok = strings.Cut(m.file, "/")
				if !ok {
					t.Fatalf("waitfor mutant %s must specify <pkg>/<file>, got %q", m.name, m.file)
				}
			}
			path := filepath.Join(subTmp, targetPkg, filepath.FromSlash(targetFile))
			apply(t, path, m.edits)
			buildTarget := "./" + targetPkg
			if pkg == "wiretest" {
				buildTarget = "./wiretest/..."
			}
			if out, err := command(t, subTmp, "go", "build", buildTarget); err != nil {
				t.Fatalf("invalid mutant: %v\n%s", err, out)
			}
			// Drift is expected only on this copy. It cannot count as a kill.
			var checkFlags []string
			if pkg == "wiretest" {
				model, ok := wireModelByProperty[m.property]
				if !ok {
					t.Fatalf("no TLA+ model mapping for wiretest property %q", m.property)
				}
				checkFlags = append(checkFlags, "--model="+model)
			}
			out, err := runChecker(t, subTmp, checkFlags...)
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
			trace := regexp.MustCompile(`(?m)^Error: ` + kind + m.property + ` (?:is violated\.\r?\nError: The behavior up to this point is:\r?\nState 1:|is violated by the initial state:)`)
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
