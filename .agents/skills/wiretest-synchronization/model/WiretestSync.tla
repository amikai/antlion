---- MODULE WiretestSync ----
EXTENDS Naturals, Sequences, FiniteSets, TLC, CodeFacts

CONSTANTS
    DataHalves,
    SecondWriterHalves,
    BufMax,
    MaxWrites,
    MaxChunkSize,
    MaxPartOps,
    PartialHeal,
    MaxDeadlines,
    EnableDualOps,
    EnableSecondWriter,
    EnableInflight,
    AllowNetClose,
    AllowAcceptHook

Halves == {0, 1}
Endpoints == {"srv", "cli"}

ReadHalf(e) == IF e = "srv" THEN 1 ELSE 0
WriteHalf(e) == IF e = "srv" THEN 0 ELSE 1
ReadEnd(h) == IF h = 1 THEN "srv" ELSE "cli"
WriteEnd(h) == IF h = 0 THEN "srv" ELSE "cli"

\* The other half of the pair. It carries the reader's close and RST back to the
\* writer, and it is also the other half of the same endpoint.
Rev(h) == 1 - h

HealNotifiesWaiters == UnblockNotifiesReadAndWriteWake /\ NotifyChanClosesBeforeReplace
FirstHalf(e) == IF LockHalvesOrdersByHalfOrder THEN 0 ELSE ReadHalf(e)
SecondHalf(e) == IF LockHalvesOrdersByHalfOrder THEN 1 ELSE WriteHalf(e)

InitTrackerCount == IF StreamTeardownUnregistersFromNet THEN 4 ELSE 5

Min(a, b) == IF a < b THEN a ELSE b

RECURSIVE SeqRange(_, _)
SeqRange(start, count) ==
    IF count = 0
    THEN << >>
    ELSE << start >> \o SeqRange(start + 1, count - 1)

VARIABLES
    netMu,
    halfMu,
    netClosed,
    netCloseCleaning,
    netPartition,
    partPC,
    partWasUnblock,
    partOps,
    dialPC,
    dialWoken,
    dialBlocked,
    dialWaitBlocked,
    dialShareDone,
    dialCtxDone,
    dialRefused,
    lnClosed,
    acceptPC,
    acceptWoken,
    netClientPortInUse,
    netStreamRegistered,
    trackerRem,
    pendingTrackerFire,
    closeHoldHalf,
    dualPC,
    dualKind,
    halfBlocked,
    halfRevBlocked,
    readSeen,
    writeSeen,
    buf,
    inflight,
    deadBytes,
    hiddenDiscarded,
    nextToken,
    delivered,
    sentBeforeFin,
    readClosed,
    writeClosed,
    finQueued,
    readReset,
    writeReset,
    peerResetPending,
    localAborted,
    readDeadlineExpired,
    writeDeadlineExpired,
    writeBusy,
    readPC,
    readWoken,
    readEnteredBlocked,
    readEnteredInflightClose,
    readWatchesPeer,
    peerReadablePulse,
    writePC,
    writeRem,
    writeWoken,
    writeEnteredClosed,
    writeWatchesPeer,
    write2PC,
    write2Woken,
    write2EnteredClosed,
    write2WatchesPeer,
    usedSecondWriter,
    writeCount,
    deadlineCount,
    partitionLeak,
    readSemViolation,
    signalLost

lockVars == <<netMu, halfMu>>
netTopVars == <<netClosed, netCloseCleaning, netPartition, partPC, partWasUnblock, partOps>>
\* A queued dial: pd.blocked, the state its current wait began with, the end of
\* its share (blockedDone) and of ctx (ctxDone), a refusal that arrived (closeErr),
\* and the listener.
pendingVars == <<dialBlocked, dialWaitBlocked, dialShareDone, dialCtxDone, dialRefused, lnClosed>>
acceptVars == <<acceptPC, acceptWoken>>
dialQueueVars == <<pendingVars, acceptVars>>
regVars == <<dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf>>
dualVars == <<dualPC, dualKind>>
halfStateVars == <<halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin, readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted, readDeadlineExpired, writeDeadlineExpired, writeBusy>>
halfWaitVars == <<readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse, writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer, write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount>>
obsVars == <<partitionLeak, readSemViolation, signalLost>>

vars == <<
    netMu, halfMu,
    netClosed, netCloseCleaning, netPartition, partPC, partWasUnblock, partOps,
    dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
    dualPC, dualKind,
    halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
    readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted, readDeadlineExpired, writeDeadlineExpired, writeBusy,
    readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
    writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer,
    write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
    partitionLeak, readSemViolation, signalLost
>>

NoDiscard == [ready |-> 0, pending |-> 0]

Init ==
    /\ netMu = "free"
    /\ halfMu = [h \in Halves |-> "free"]
    /\ netClosed = FALSE
    /\ netCloseCleaning = FALSE
    /\ netPartition = [h \in Halves |-> FALSE]
    /\ partPC = "idle"
    /\ partWasUnblock = FALSE
    /\ partOps = 0
    /\ dialPC = "unstarted"
    /\ dialWoken = FALSE
    /\ dialBlocked = FALSE
    /\ dialWaitBlocked = FALSE
    /\ dialShareDone = FALSE
    /\ dialCtxDone = FALSE
    /\ dialRefused = FALSE
    /\ lnClosed = FALSE
    /\ acceptPC = "idle"
    /\ acceptWoken = FALSE
    /\ netClientPortInUse = FALSE
    /\ netStreamRegistered = FALSE
    /\ trackerRem = 0
    /\ pendingTrackerFire = FALSE
    /\ closeHoldHalf = [h \in Halves |-> FALSE]
    /\ dualPC = [e \in Endpoints |-> "idle"]
    /\ dualKind = [e \in Endpoints |-> "none"]
    /\ halfBlocked = [h \in Halves |-> FALSE]
    /\ halfRevBlocked = [h \in Halves |-> FALSE]
    /\ readSeen = [h \in Halves |-> "none"]
    /\ writeSeen = [h \in Halves |-> "none"]
    /\ buf = [h \in Halves |-> << >>]
    /\ inflight = [h \in Halves |-> << >>]
    /\ deadBytes = [h \in Halves |-> NoDiscard]
    /\ hiddenDiscarded = [h \in Halves |-> 0]
    /\ nextToken = [h \in Halves |-> 1]
    /\ delivered = [h \in Halves |-> << >>]
    /\ sentBeforeFin = [h \in Halves |-> 0]
    /\ readClosed = [h \in Halves |-> FALSE]
    /\ writeClosed = [h \in Halves |-> FALSE]
    /\ finQueued = [h \in Halves |-> FALSE]
    /\ readReset = [h \in Halves |-> FALSE]
    /\ writeReset = [h \in Halves |-> FALSE]
    /\ peerResetPending = [h \in Halves |-> FALSE]
    /\ localAborted = [e \in Endpoints |-> FALSE]
    /\ readDeadlineExpired = [h \in Halves |-> FALSE]
    /\ writeDeadlineExpired = [h \in Halves |-> FALSE]
    /\ writeBusy = [h \in Halves |-> FALSE]
    /\ readPC = [h \in Halves |-> "idle"]
    /\ readWoken = [h \in Halves |-> FALSE]
    /\ readEnteredBlocked = [h \in Halves |-> FALSE]
    /\ readEnteredInflightClose = [h \in Halves |-> FALSE]
    /\ readWatchesPeer = [h \in Halves |-> FALSE]
    /\ peerReadablePulse = [h \in Halves |-> FALSE]
    /\ writePC = [h \in Halves |-> "idle"]
    /\ writeRem = [h \in Halves |-> 0]
    /\ writeWoken = [h \in Halves |-> FALSE]
    /\ writeEnteredClosed = [h \in Halves |-> FALSE]
    /\ writeWatchesPeer = [h \in Halves |-> FALSE]
    /\ write2PC = [h \in Halves |-> "idle"]
    /\ write2Woken = [h \in Halves |-> FALSE]
    /\ write2EnteredClosed = [h \in Halves |-> FALSE]
    /\ write2WatchesPeer = [h \in Halves |-> FALSE]
    /\ usedSecondWriter = FALSE
    /\ writeCount = 0
    /\ deadlineCount = 0
    /\ partitionLeak = FALSE
    /\ readSemViolation = FALSE
    /\ signalLost = FALSE

PathBlocked == netPartition[0] \/ netPartition[1]

\* Discarded payloads have no readable tokens. Their sizes still follow
\* the same delivery and hold rules while a partition hides the close.
DiscardTotal(d) == d.ready + d.pending
HiddenClose(h) == (halfBlocked[h] \/ halfRevBlocked[h]) /\ ~writeClosed[h] /\ ~finQueued[h]

DiscardOnClose(h) ==
    IF HiddenClose(h)
    THEN [ready |-> deadBytes[h].ready + Len(buf[h]),
          pending |-> deadBytes[h].pending + (IF InflightDeadBytesAccountedOnClose THEN Len(inflight[h]) ELSE 0)]
    ELSE deadBytes[h]

ExpectedDiscard(h) ==
    hiddenDiscarded[h] + (IF HiddenClose(h) THEN Len(buf[h]) + Len(inflight[h]) ELSE 0)

DiscardWrite(h, n, queued) ==
    IF queued THEN [deadBytes[h] EXCEPT !.pending = @ + n]
    ELSE [deadBytes[h] EXCEPT !.ready = @ + n]

QueueWrite(h) == Len(inflight[h]) > 0 \/ deadBytes[h].pending > 0 \/ (EnableInflight /\ halfBlocked[h])

HalfUsed(h) ==
    Len(buf[h]) + deadBytes[h].ready +
    (IF halfBlocked[h] THEN Len(inflight[h]) + deadBytes[h].pending ELSE 0)

AdmitWithinCap(h, addedBuf, addedInflight, addedDead) ==
    LET added == addedBuf + addedInflight + addedDead
        avail == IF BufMax > HalfUsed(h) THEN BufMax - HalfUsed(h) ELSE 0
    IN added = 0 \/ (HalfUsed(h) < BufMax /\ added <= avail)

\* What writeErrLocked reports about the peer. While peerResetPending is set,
\* the deferred peer reset has not yet been rebased/delivered across the partition.
PeerResetVisible(h) ==
    ~peerResetPending[h] /\ readReset[h] /\ (~halfRevBlocked[h] \/ ~PartitionGatesPeerObservations)
PeerCloseVisible(h) ==
    ~peerResetPending[h] /\ readClosed[h] /\ ((~halfBlocked[h] /\ ~halfRevBlocked[h]) \/ ~PartitionGatesPeerObservations)
PeerWriteErr(h) ==
    IF PeerResetVisible(h) THEN "reset"
    ELSE IF PeerCloseVisible(h) THEN "closed"
    ELSE IF ObservedPeerSignalsStick THEN writeSeen[h]
    ELSE "none"
PeerWriteLeak(h) ==
    IF PeerResetVisible(h) THEN halfRevBlocked[h]
    ELSE PeerCloseVisible(h) /\ (halfBlocked[h] \/ halfRevBlocked[h])
NextWriteSeen(h) ==
    IF writeClosed[h] \/ finQueued[h] \/ localAborted[WriteEnd(h)] \/ PeerWriteErr(h) = "none" THEN writeSeen[h] ELSE PeerWriteErr(h)

\* StreamConn.Read and Write unlock their half before they carry an RST to the
\* other half, so other goroutines can run in between.
ReadNoteNeeded(h) ==
    /\ ResetCarriedToOtherHalf
    /\ ~writeClosed[Rev(h)]
    /\ writeSeen[Rev(h)] # "reset"
WriteNoteNeeded(h) ==
    /\ ResetCarriedToOtherHalf
    /\ ~readClosed[Rev(h)]
    /\ readSeen[Rev(h)] # "reset"
AfterWriteErr(h) ==
    IF PeerWriteErr(h) = "reset" /\ WriteNoteNeeded(h) THEN "note_reset" ELSE "idle"

\* write and acquireWrite stop watching readClosedCh when the signal is hidden
\* or the channel is already closed.
WriterWatches(h) ==
    ~((halfRevBlocked[h] \/ readClosed[h]) /\ BlockedWaitOmitsPeerCloseAndReadable)

\* pendingTCPDial.ended: a refusal and ctx always end the dial, and blockedCtx ends
\* it only while its path is blocked.
DialEnded == dialRefused \/ dialCtxDone \/ (dialBlocked /\ dialShareDone)

\* dialTCP registers the stream, appends the dial to ln.pending, and parks. The
\* model parks in the step that releases Net.mu.
DialEnqueue ==
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ dialPC' = "wait_accept"
    /\ dialWoken' = FALSE
    /\ acceptWoken' = (acceptWoken \/ (acceptPC = "parked" /\ QueuedDialWakesAccept))
    /\ UNCHANGED <<pendingVars, acceptPC>>
    /\ netClientPortInUse' = TRUE
    /\ netStreamRegistered' = TRUE
    /\ trackerRem' = InitTrackerCount
    /\ halfBlocked' = [h \in Halves |->
        IF PartitionGatesPeerObservations THEN netPartition[h] ELSE FALSE]
    /\ halfRevBlocked' = [h \in Halves |->
        IF PartitionGatesPeerObservations THEN netPartition[Rev(h)] ELSE FALSE]
    /\ partitionLeak' = (partitionLeak \/ PathBlocked)

DialBegin ==
    /\ netMu = "free"
    /\ ~netClosed
    /\ dialPC = "unstarted"
    /\ IF PathBlocked /\ PartitionGatesPeerObservations
       THEN /\ dialPC' = "wait_part"
            /\ dialWoken' = FALSE
            /\ netClientPortInUse' = TRUE
            /\ UNCHANGED <<netStreamRegistered, trackerRem, dialQueueVars, halfBlocked, halfRevBlocked, partitionLeak>>
       ELSE DialEnqueue
    /\ UNCHANGED <<
            lockVars, netTopVars, pendingTrackerFire, closeHoldHalf,
            dualVars, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            halfWaitVars, readSemViolation, signalLost
       >>

DialRetryAfterWake ==
    /\ netMu = "free"
    /\ dialPC = "wait_part"
    /\ dialWoken
    /\ IF netClosed
       THEN /\ dialPC' = "aborted"
            /\ dialWoken' = FALSE
            /\ netClientPortInUse' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netClientPortInUse
            /\ UNCHANGED <<netStreamRegistered, trackerRem, dialQueueVars, halfBlocked, halfRevBlocked, partitionLeak>>
       ELSE IF PathBlocked /\ PartitionGatesPeerObservations
            THEN /\ dialPC' = "wait_part"
                 /\ dialWoken' = FALSE
                 /\ UNCHANGED <<netClientPortInUse, netStreamRegistered, trackerRem, dialQueueVars, halfBlocked, halfRevBlocked, partitionLeak>>
            ELSE DialEnqueue
    /\ UNCHANGED <<
            lockVars, netTopVars, pendingTrackerFire, closeHoldHalf,
            dualVars, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            halfWaitVars, readSemViolation, signalLost
       >>

\* Nobody else holds the pair yet, so its teardown is one step.
DialAbandon ==
    /\ dialPC' = "aborted"
    /\ dialWoken' = FALSE
    /\ dialBlocked' = FALSE
    /\ dialWaitBlocked' = FALSE
    /\ dialShareDone' = FALSE
    /\ dialCtxDone' = FALSE
    /\ dialRefused' = FALSE
    /\ netClientPortInUse' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netClientPortInUse
    /\ netStreamRegistered' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netStreamRegistered
    /\ trackerRem' = 0
    /\ halfBlocked' = [h \in Halves |-> FALSE]
    /\ halfRevBlocked' = [h \in Halves |-> FALSE]

\* A woken dial ends or parks again on the state that the last rule left in it.
DialWaitStep ==
    /\ netMu = "free"
    /\ dialPC = "wait_accept"
    /\ dialWoken
    /\ IF netClosed \/ DialEnded
       THEN DialAbandon
       ELSE /\ dialWoken' = FALSE
            /\ dialWaitBlocked' = dialBlocked
            /\ UNCHANGED <<
                    dialPC, dialBlocked, dialShareDone, dialCtxDone, dialRefused, netClientPortInUse,
                    netStreamRegistered, trackerRem, halfBlocked, halfRevBlocked
               >>
    /\ UNCHANGED <<
            partitionLeak,
            lockVars, netTopVars, lnClosed, acceptVars, pendingTrackerFire, closeHoldHalf,
            dualVars, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            halfWaitVars, readSemViolation, signalLost
       >>

\* The contexts are irrelevant to a dial that ended, so the model skips that order.
DialShareEnds ==
    /\ dialPC = "wait_accept"
    /\ ~netClosed
    /\ ~DialEnded
    /\ ~dialShareDone
    /\ dialWaitBlocked
    /\ dialShareDone' = TRUE
    /\ dialWoken' = TRUE
    /\ UNCHANGED <<
            lockVars, netTopVars, dialPC, dialBlocked, dialWaitBlocked, dialCtxDone, dialRefused, lnClosed,
            acceptVars, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

DialCtxEnds ==
    /\ dialPC = "wait_accept"
    /\ ~netClosed
    /\ ~DialEnded
    /\ ~dialCtxDone
    /\ dialCtxDone' = TRUE
    /\ dialWoken' = TRUE
    /\ UNCHANGED <<
            lockVars, netTopVars, dialPC, dialBlocked, dialWaitBlocked, dialShareDone, dialRefused, lnClosed,
            acceptVars, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

\* A Context that calls back into Net while Net.mu is held deadlocks on Net.mu.
DialContextReenters ==
    /\ ~ContextsCalledOutsideNetMu
    /\ netMu = "free"
    /\ dialPC = "unstarted"
    /\ ~netClosed
    /\ netMu' = "context"
    /\ UNCHANGED <<
            halfMu, netTopVars, regVars, dualVars, halfStateVars, halfWaitVars, obsVars
       >>

\* A pipeHalf method acquiring Net.mu while holding pipeHalf.mu inverts
\* Net.mu -> pipeHalf.mu and creates an AB-BA deadlock with syncActiveStreamsLocked.
PipeHalfLocksNetMuViolation(h) ==
    /\ ~PipeHalfNeverLocksNetMu
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ netMu = "part"
    /\ halfMu[h] = "free"
    /\ halfMu' = [halfMu EXCEPT ![h] = "writer_net_cycle"]
    /\ UNCHANGED <<
            netMu, netTopVars, regVars, dualVars, halfStateVars, halfWaitVars, obsVars
       >>

\* Closing the listener refuses a queued dial when its path is open, and leaves
\* it on Net.refusedDials when blocked.
ListenerClose ==
    /\ netMu = "free"
    /\ ~netClosed
    /\ ~lnClosed
    /\ dialPC = "wait_accept"
    /\ lnClosed' = TRUE
    /\ IF ~DialEnded /\ (~dialBlocked \/ ~PartitionGatesPeerObservations)
       THEN /\ dialRefused' = TRUE
            /\ partitionLeak' = (partitionLeak \/ dialBlocked)
       ELSE /\ dialRefused' = dialRefused
            /\ partitionLeak' = partitionLeak
    /\ dialWoken' = (dialWoken \/ ~dialWaitBlocked)
    /\ acceptWoken' = (acceptWoken \/ acceptPC = "parked")
    /\ UNCHANGED <<
            lockVars, netTopVars, dialPC, dialBlocked, dialWaitBlocked, dialShareDone, dialCtxDone,
            acceptPC, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, readSemViolation, signalLost
       >>

AcceptStep ==
    /\ netMu = "free"
    /\ \/ (acceptPC = "idle" /\ dialPC # "aborted" /\ ~netClosed)
       \/ (acceptPC = "parked" /\ acceptWoken)
    /\ acceptWoken' = FALSE
    /\ IF netClosed \/ lnClosed
       THEN /\ acceptPC' = "done"
            /\ UNCHANGED <<dialPC, dialWoken, pendingVars, partitionLeak>>
       ELSE IF dialPC = "wait_accept"
               /\ (~PathBlocked \/ ~PartitionGatesPeerObservations)
               /\ (~DialEnded \/ ~AcceptSkipsEndedDials)
       THEN /\ acceptPC' = "done"
            /\ dialPC' = IF DialEnded THEN "misclaimed" ELSE "connected"
            /\ dialWoken' = FALSE
            /\ dialBlocked' = FALSE
            /\ dialWaitBlocked' = FALSE
            /\ dialShareDone' = FALSE
            /\ dialCtxDone' = FALSE
            /\ dialRefused' = FALSE
            /\ partitionLeak' = (partitionLeak \/ PathBlocked)
            /\ UNCHANGED lnClosed
       ELSE /\ acceptPC' = "parked"
            /\ UNCHANGED <<dialPC, dialWoken, pendingVars, partitionLeak>>
    /\ UNCHANGED <<
            lockVars, netTopVars, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, readSemViolation, signalLost
       >>

AcceptHookBegin ==
    /\ AllowAcceptHook
    /\ netMu = "free"
    /\ \/ (acceptPC = "idle" /\ dialPC # "aborted" /\ ~netClosed)
       \/ (acceptPC = "parked" /\ acceptWoken)
    /\ ~netClosed
    /\ ~lnClosed
    /\ dialPC = "wait_accept"
    /\ ~PathBlocked
    /\ ~DialEnded
    /\ acceptPC' = "in_hook"
    /\ acceptWoken' = FALSE
    /\ dialPC' = "claimed_in_hook"
    /\ dialWoken' = FALSE
    /\ dialBlocked' = FALSE
    /\ dialWaitBlocked' = FALSE
    /\ dialShareDone' = FALSE
    /\ dialCtxDone' = FALSE
    /\ dialRefused' = FALSE
    /\ netMu' = IF OnAcceptHookCalledOutsideNetMu THEN "free" ELSE "accept_hook"
    /\ UNCHANGED <<
            halfMu, netTopVars, lnClosed, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

AcceptHookFinish ==
    /\ acceptPC = "in_hook"
    /\ netMu = "free"
    /\ acceptPC' = "done"
    /\ lnClosed' = FALSE
    /\ dialPC' = "connected"
    /\ UNCHANGED <<
            lockVars, netTopVars, dialWoken,
            dialBlocked, dialWaitBlocked, dialShareDone, dialCtxDone, dialRefused, acceptWoken,
            netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

DialCancel ==
    /\ netMu = "free"
    /\ dialPC = "wait_part"
    /\ dialPC' = "aborted"
    /\ dialWoken' = FALSE
    /\ netClientPortInUse' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netClientPortInUse
    /\ UNCHANGED <<
            lockVars, netTopVars, dialQueueVars, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

\* links is one directed link, or both for Isolate.
NetPartitionBegin(links) ==
    /\ netMu = "free"
    /\ ~netClosed
    /\ partPC = "idle"
    /\ partOps < MaxPartOps
    /\ \A h \in links : ~netPartition[h]
    /\ dialPC # "aborted"
    /\ ~(dialPC = "connected" /\ readClosed[0] /\ writeClosed[0] /\ readClosed[1] /\ writeClosed[1])
    /\ netPartition' = [h \in Halves |-> netPartition[h] \/ h \in links]
    /\ partOps' = partOps + 1
    /\ partWasUnblock' = FALSE
    /\ IF netStreamRegistered
       THEN /\ netMu' = "part"
            /\ partPC' = "sync_h0"
       ELSE /\ netMu' = "free"
            /\ partPC' = "idle"
    /\ UNCHANGED <<
            halfMu, netClosed, netCloseCleaning, regVars, dualVars,
            halfStateVars, halfWaitVars, obsVars
       >>

NetHealBegin(links) ==
    /\ netMu = "free"
    /\ ~netClosed
    /\ partPC = "idle"
    /\ \A h \in links : netPartition[h]
    /\ dialPC # "aborted"
    /\ ~(dialPC = "connected" /\ readClosed[0] /\ writeClosed[0] /\ readClosed[1] /\ writeClosed[1])
    /\ netPartition' = [h \in Halves |-> netPartition[h] /\ h \notin links]
    /\ partWasUnblock' = TRUE
    /\ IF netStreamRegistered
       THEN /\ netMu' = "part"
            /\ partPC' = "sync_h0"
            /\ UNCHANGED <<dialWoken, acceptWoken>>
       ELSE /\ netMu' = "free"
            /\ partPC' = "idle"
            /\ dialWoken' = IF dialPC = "wait_part" /\ HealNotifiesWaiters
                            THEN TRUE
                            ELSE dialWoken
            /\ acceptWoken' = (acceptWoken \/ (acceptPC = "parked" /\ HealNotifiesWaiters))
    /\ UNCHANGED <<
            halfMu, netClosed, netCloseCleaning, partOps,
            dialPC, pendingVars, acceptPC, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

NetPartitionSyncHalf0 ==
    /\ netMu = "part"
    /\ partPC = "sync_h0"
    /\ halfMu[0] = "free"
    /\ LET v == IF PartitionGatesPeerObservations THEN netPartition[0] ELSE FALSE
           rev == IF PartitionGatesPeerObservations THEN netPartition[1] ELSE FALSE
           healClearPending == halfBlocked[0] /\ ~v /\ peerResetPending[1]
           clearNow == healClearPending /\ (Len(inflight[0]) > 0 \/ CoreBlockingFreezeAndRebase)
       IN /\ halfBlocked' = [halfBlocked EXCEPT ![0] = v]
          /\ halfRevBlocked' = [halfRevBlocked EXCEPT ![0] = rev]
          /\ deadBytes' = [deadBytes EXCEPT ![0] = IF ~v /\ ~rev THEN NoDiscard ELSE @]
          /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![0] = IF ~v /\ ~rev THEN 0 ELSE @]
          /\ peerResetPending' = [peerResetPending EXCEPT ![1] = IF clearNow THEN FALSE ELSE @]
          /\ readReset' = [readReset EXCEPT ![1] = IF clearNow THEN TRUE ELSE @]
          /\ readWoken' = [readWoken EXCEPT ![0] =
                IF (~v \/ ~rev) /\ readPC[0] = "waiting" /\ HealNotifiesWaiters THEN TRUE ELSE @]
          /\ writeWoken' = [h \in Halves |->
                IF h = 0
                THEN (IF (~v \/ ~rev) /\ writePC[0] = "wait_space" /\ HealNotifiesWaiters THEN TRUE ELSE writeWoken[0])
                ELSE (IF clearNow /\ writePC[1] = "wait_space" /\ HealNotifiesWaiters THEN TRUE ELSE writeWoken[1])]
          /\ write2Woken' = [h \in Halves |->
                IF h = 0
                THEN (IF (~v \/ ~rev) /\ write2PC[0] = "wait_slot" /\ HealNotifiesWaiters THEN TRUE ELSE write2Woken[0])
                ELSE (IF clearNow /\ write2PC[1] = "wait_slot" /\ HealNotifiesWaiters THEN TRUE ELSE write2Woken[1])]
    /\ partPC' = "sync_h1"
    /\ UNCHANGED <<
            lockVars, netClosed, netCloseCleaning, netPartition, partWasUnblock, partOps,
            regVars, dualVars,
            readSeen, writeSeen, buf, inflight, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, writeReset, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

NetPartitionSyncHalf1AndUnlock ==
    /\ netMu = "part"
    /\ partPC = "sync_h1"
    /\ halfMu[1] = "free"
    /\ LET v == IF PartitionGatesPeerObservations THEN netPartition[1] ELSE FALSE
           rev == IF PartitionGatesPeerObservations THEN netPartition[0] ELSE FALSE
           healClearPending == halfBlocked[1] /\ ~v /\ peerResetPending[0]
           clearNow == healClearPending /\ (Len(inflight[1]) > 0 \/ CoreBlockingFreezeAndRebase)
       IN /\ halfBlocked' = [halfBlocked EXCEPT ![1] = v]
          /\ halfRevBlocked' = [halfRevBlocked EXCEPT ![1] = rev]
          /\ deadBytes' = [deadBytes EXCEPT ![1] = IF ~v /\ ~rev THEN NoDiscard ELSE @]
          /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![1] = IF ~v /\ ~rev THEN 0 ELSE @]
          /\ peerResetPending' = [peerResetPending EXCEPT ![0] = IF clearNow THEN FALSE ELSE @]
          /\ readReset' = [readReset EXCEPT ![0] = IF clearNow THEN TRUE ELSE @]
          /\ readWoken' = [readWoken EXCEPT ![1] =
                IF (~v \/ ~rev) /\ readPC[1] = "waiting" /\ HealNotifiesWaiters THEN TRUE ELSE @]
          /\ writeWoken' = [h \in Halves |->
                IF h = 1
                THEN (IF (~v \/ ~rev) /\ writePC[1] = "wait_space" /\ HealNotifiesWaiters THEN TRUE ELSE writeWoken[1])
                ELSE (IF clearNow /\ writePC[0] = "wait_space" /\ HealNotifiesWaiters THEN TRUE ELSE writeWoken[0])]
          /\ write2Woken' = [h \in Halves |->
                IF h = 1
                THEN (IF (~v \/ ~rev) /\ write2PC[1] = "wait_slot" /\ HealNotifiesWaiters THEN TRUE ELSE write2Woken[1])
                ELSE (IF clearNow /\ write2PC[0] = "wait_slot" /\ HealNotifiesWaiters THEN TRUE ELSE write2Woken[0])]
    /\ LET healed == partWasUnblock /\ HealNotifiesWaiters
           queued == dialPC = "wait_accept" /\ (~lnClosed \/ RulesReachOrphanedDials)
           blocked == IF queued /\ ~DialEnded THEN PathBlocked ELSE dialBlocked
       IN /\ dialBlocked' = blocked
          /\ dialRefused' = (dialRefused \/ (queued /\ lnClosed /\ ~DialEnded /\ ~blocked))
          /\ dialWoken' = \/ dialWoken
                          \/ (healed /\ dialPC \in {"wait_part", "wait_accept"})
                          \/ (blocked /\ ~dialBlocked /\ BlockWakesPendingDial)
          /\ acceptWoken' = (acceptWoken \/ (healed /\ acceptPC = "parked"))
    /\ netMu' = "free"
    /\ partPC' = "idle"
    /\ partWasUnblock' = FALSE
    /\ UNCHANGED <<
            halfMu, netClosed, netCloseCleaning, netPartition, partOps,
            dialPC, dialWaitBlocked, dialShareDone, dialCtxDone, lnClosed, acceptPC, netClientPortInUse, netStreamRegistered, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars,
            readSeen, writeSeen, buf, inflight, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, writeReset, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

CloseReadHalf(h) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~readClosed[h]
    /\ LET decR == IF trackerRem > 0 THEN 1 ELSE 0
           decW == IF finQueued[h] /\ ~writeClosed[h] /\ (trackerRem - decR) > 0 THEN 1 ELSE 0
           newRem == trackerRem - decR - decW
           hitZero == ((decR + decW) > 0 /\ newRem = 0)
       IN /\ readClosed' = [readClosed EXCEPT ![h] = TRUE]
          /\ writeClosed' = [writeClosed EXCEPT ![h] = IF finQueued[h] THEN TRUE ELSE @]
          /\ finQueued' = [finQueued EXCEPT ![h] = FALSE]
          /\ deadBytes' = [deadBytes EXCEPT ![h] = DiscardOnClose(h)]
          /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![h] = ExpectedDiscard(h)]
          /\ buf' = [buf EXCEPT ![h] = << >>]
          /\ inflight' = [inflight EXCEPT ![h] = IF InflightPreservedBeforeEOF THEN << >> ELSE @]
          /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![h] = 0]
          /\ nextToken' = [nextToken EXCEPT ![h] = IF HalfClosePreservesAndResetDiscards THEN 1 ELSE @]
          /\ delivered' = [delivered EXCEPT ![h] = IF HalfClosePreservesAndResetDiscards THEN << >> ELSE @]
          /\ readDeadlineExpired' = [readDeadlineExpired EXCEPT ![h] = IF HalfClosePreservesAndResetDiscards THEN FALSE ELSE @]
          /\ readSeen' = [readSeen EXCEPT ![h] = "none"]
          /\ readWoken' = [readWoken EXCEPT ![h] = IF readPC[h] = "waiting" THEN TRUE ELSE FALSE]
          /\ writeWoken' = [writeWoken EXCEPT ![h] =
                IF writePC[h] = "wait_space" /\ (writeWatchesPeer[h] \/ finQueued[h]) THEN TRUE ELSE @]
          /\ write2Woken' = [write2Woken EXCEPT ![h] =
                IF write2PC[h] = "wait_slot" /\ (write2WatchesPeer[h] \/ finQueued[h]) THEN TRUE ELSE @]
          /\ trackerRem' = newRem
          /\ IF hitZero
             THEN IF CloseTrackerFiresOutsideHalfMu
                  THEN /\ halfMu' = halfMu
                       /\ closeHoldHalf' = closeHoldHalf
                       /\ pendingTrackerFire' = TRUE
                  ELSE /\ halfMu' = [halfMu EXCEPT ![h] = "closer"]
                       /\ closeHoldHalf' = [closeHoldHalf EXCEPT ![h] = TRUE]
                       /\ pendingTrackerFire' = FALSE
             ELSE /\ halfMu' = halfMu
                  /\ closeHoldHalf' = closeHoldHalf
                  /\ pendingTrackerFire' = pendingTrackerFire
    /\ UNCHANGED <<
            netMu, netTopVars,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered,
            dualVars,
            halfBlocked, halfRevBlocked, writeSeen,
            readReset, writeReset, peerResetPending, localAborted,
            writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

CloseWriteHalf(h) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~writeClosed[h]
    /\ LET dec == IF trackerRem > 0 THEN 1 ELSE 0
           newRem == trackerRem - dec
           hitZero == (dec = 1 /\ newRem = 0)
       IN /\ writeClosed' = [writeClosed EXCEPT ![h] = TRUE]
          /\ finQueued' = [finQueued EXCEPT ![h] = FALSE]
          /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![h] = IF readClosed[h] \/ writeReset[h] THEN 0 ELSE nextToken[h] - 1]
          /\ buf' = [buf EXCEPT ![h] = IF HalfClosePreservesAndResetDiscards THEN @ ELSE << >>]
          /\ inflight' = [inflight EXCEPT ![h] = IF HalfClosePreservesAndResetDiscards THEN @ ELSE << >>]
          /\ deadBytes' = [deadBytes EXCEPT ![h] = IF readClosed[h] THEN NoDiscard ELSE @]
          /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![h] = IF readClosed[h] THEN 0 ELSE @]
          /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![h] = FALSE]
          /\ writeSeen' = [writeSeen EXCEPT ![h] = "none"]
          /\ writeWoken' = [writeWoken EXCEPT ![h] = IF writePC[h] = "wait_space" THEN TRUE ELSE FALSE]
          /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE FALSE]
          /\ readWoken' = [readWoken EXCEPT ![h] =
                IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
          /\ trackerRem' = newRem
          /\ IF hitZero
             THEN IF CloseTrackerFiresOutsideHalfMu
                  THEN /\ halfMu' = halfMu
                       /\ closeHoldHalf' = closeHoldHalf
                       /\ pendingTrackerFire' = TRUE
                  ELSE /\ halfMu' = [halfMu EXCEPT ![h] = "closer"]
                       /\ closeHoldHalf' = [closeHoldHalf EXCEPT ![h] = TRUE]
                       /\ pendingTrackerFire' = FALSE
             ELSE /\ halfMu' = halfMu
                  /\ closeHoldHalf' = closeHoldHalf
                  /\ pendingTrackerFire' = pendingTrackerFire
    /\ UNCHANGED <<
            netMu, netTopVars,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered,
            dualVars,
            halfBlocked, halfRevBlocked, readSeen, nextToken, delivered,
            readClosed, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

\* CloseWriteAt(nonZero) queues a deferred FIN using finQueued without setting
\* writeClosed early, preventing phantom EOF if AbortLocal discards inflight.
CloseWriteDeferred(h) ==
    /\ EnableInflight
    /\ h = 0
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~readClosed[h]
    /\ ~writeClosed[h]
    /\ ~finQueued[h]
    /\ ~localAborted[WriteEnd(h)]
    /\ Len(inflight[h]) > 0
    /\ finQueued' = [finQueued EXCEPT ![h] = TRUE]
    /\ writeClosed' = [writeClosed EXCEPT ![h] = IF CoreAbortLocalKeepsPeerOpen THEN @ ELSE TRUE]
    /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![h] = FALSE]
    /\ writeWoken' = [writeWoken EXCEPT ![h] = IF writePC[h] = "wait_space" THEN TRUE ELSE FALSE]
    /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE FALSE]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeBusy,
            readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

CloseNonDataHalf(h) ==
    /\ h \in (Halves \ DataHalves)
    /\ dialPC = "connected"
    /\ (\A dh \in DataHalves : writeClosed[dh])
    /\ halfMu[h] = "free"
    /\ (~readClosed[h] \/ ~writeClosed[h])
    /\ LET decR == IF ~readClosed[h] /\ trackerRem > 0 THEN 1 ELSE 0
           decW == IF ~writeClosed[h] /\ (trackerRem - decR) > 0 THEN 1 ELSE 0
           newRem == trackerRem - decR - decW
           hitZero == ((decR + decW) > 0 /\ newRem = 0)
       IN /\ readClosed' = [readClosed EXCEPT ![h] = TRUE]
          /\ writeClosed' = [writeClosed EXCEPT ![h] = TRUE]
          /\ finQueued' = [finQueued EXCEPT ![h] = FALSE]
          /\ trackerRem' = newRem
          /\ IF hitZero
             THEN IF CloseTrackerFiresOutsideHalfMu
                  THEN /\ halfMu' = halfMu
                       /\ closeHoldHalf' = closeHoldHalf
                       /\ pendingTrackerFire' = TRUE
                  ELSE /\ halfMu' = [halfMu EXCEPT ![h] = "closer"]
                       /\ closeHoldHalf' = [closeHoldHalf EXCEPT ![h] = TRUE]
                       /\ pendingTrackerFire' = FALSE
             ELSE /\ halfMu' = halfMu
                  /\ closeHoldHalf' = closeHoldHalf
                  /\ pendingTrackerFire' = pendingTrackerFire
    /\ UNCHANGED <<
            netMu, netTopVars,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered,
            dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            halfWaitVars, obsVars
       >>

DualOpAcquireFirst(e, kind) ==
    /\ EnableDualOps
    /\ dialPC = "connected"
    /\ dualPC[e] = "idle"
    /\ halfMu[FirstHalf(e)] = "free"
    /\ IF kind = "reset"
       THEN /\ (~readReset[ReadHalf(e)] \/ ~writeReset[WriteHalf(e)])
            /\ deadlineCount' = deadlineCount
       ELSE /\ deadlineCount < MaxDeadlines
            /\ deadlineCount' = deadlineCount + 1
    /\ halfMu' = [halfMu EXCEPT ![FirstHalf(e)] = e]
    /\ dualPC' = [dualPC EXCEPT ![e] = "wait_second"]
    /\ dualKind' = [dualKind EXCEPT ![e] = kind]
    /\ UNCHANGED <<
            netMu, netTopVars, regVars, halfStateVars,
            readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount,
            obsVars
       >>

\* resetReadLocked closes readClosedCh, or signals writeWake when an earlier
\* close already did, because writers then ignore the channel.
ResetReadWakes(h, watches) ==
    IF readClosed[h] THEN HealNotifiesWaiters ELSE watches

\* resetWriteLocked closes writeClosedCh, or signals readWake when an earlier
\* CloseWrite already did (for example while a reader sleeps on inflight chunks).
ResetWriteWakes(h, watches) ==
    IF writeClosed[h] THEN HealNotifiesWaiters ELSE watches

DualOpAcquireSecondAndApply(e) ==
    /\ dualPC[e] = "wait_second"
    /\ halfMu[FirstHalf(e)] = e
    /\ halfMu[SecondHalf(e)] = "free"
    /\ LET rh == ReadHalf(e)
           wh == WriteHalf(e)
       IN IF dualKind[e] = "reset" /\ readClosed[rh] /\ writeClosed[wh] /\ ResetAfterCloseIsNoOp
          THEN /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
               /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
               /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
               /\ UNCHANGED <<regVars, halfStateVars, readWoken, writeWoken, write2Woken, readSemViolation>>
          ELSE IF dualKind[e] = "deadline"
          THEN /\ readDeadlineExpired' = [readDeadlineExpired EXCEPT ![rh] = IF rh \in DataHalves THEN TRUE ELSE @]
               /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![wh] = IF wh \in DataHalves THEN TRUE ELSE @]
               /\ readWoken' = [readWoken EXCEPT ![rh] = IF readPC[rh] = "waiting" THEN TRUE ELSE @]
               /\ writeWoken' = [writeWoken EXCEPT ![wh] = IF writePC[wh] = "wait_space" THEN TRUE ELSE @]
               /\ write2Woken' = [write2Woken EXCEPT ![wh] = IF write2PC[wh] = "wait_slot" THEN TRUE ELSE @]
               /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
               /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
               /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
               /\ UNCHANGED <<
                       regVars, halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
                       readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted, writeBusy, readSemViolation
                  >>
          ELSE LET decR == IF ~readClosed[rh] /\ trackerRem > 0 THEN 1 ELSE 0
                   decW == IF ~writeClosed[wh] /\ (trackerRem - decR) > 0 THEN 1 ELSE 0
                   decExtraFin == IF finQueued[rh] /\ ~writeClosed[rh] /\ (trackerRem - decR - decW) > 0 THEN 1 ELSE 0
                   newRem == trackerRem - decR - decW - decExtraFin
                   hitZero == ((decR + decW + decExtraFin) > 0 /\ newRem = 0)
               IN /\ readReset' = [readReset EXCEPT ![rh] = TRUE]
                  /\ writeReset' = [writeReset EXCEPT ![wh] = TRUE]
                  /\ readSemViolation' = (readSemViolation \/
                        (readClosed[rh] /\ writeClosed[wh] /\ ~readReset[rh] /\ ~writeReset[wh] /\ ~readClosed[wh]))
                  /\ deadBytes' = [deadBytes EXCEPT ![rh] = DiscardOnClose(rh), ![wh] = NoDiscard]
                  /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![rh] = ExpectedDiscard(rh), ![wh] = 0]
                  /\ buf' = [buf EXCEPT
                        ![rh] = << >>,
                        ![wh] = IF HalfClosePreservesAndResetDiscards THEN << >> ELSE @]
                  /\ inflight' = [inflight EXCEPT
                        ![rh] = IF InflightPreservedBeforeEOF THEN << >> ELSE @,
                        ![wh] = IF HalfClosePreservesAndResetDiscards /\ InflightPreservedBeforeEOF THEN << >> ELSE @]
                  /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![rh] = 0, ![wh] = 0]
                  /\ nextToken' = [nextToken EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN 1 ELSE @]
                  /\ delivered' = [delivered EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN << >> ELSE @]
                  /\ readDeadlineExpired' = [readDeadlineExpired EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN FALSE ELSE @]
                  /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![wh] = FALSE]
                  /\ readSeen' = [readSeen EXCEPT ![rh] = "none"]
                  /\ writeSeen' = [writeSeen EXCEPT ![wh] = "none"]
                  /\ readClosed' = [readClosed EXCEPT ![rh] = TRUE]
                  /\ writeClosed' = [h \in Halves |->
                        IF h = wh THEN TRUE
                        ELSE IF h = rh /\ finQueued[rh] THEN TRUE
                        ELSE writeClosed[h]]
                  /\ finQueued' = [finQueued EXCEPT ![rh] = FALSE, ![wh] = FALSE]
                  /\ readWoken' = [h \in Halves |->
                        IF h = rh
                        THEN (IF readPC[rh] = "waiting" THEN TRUE ELSE FALSE)
                        ELSE (IF readPC[wh] = "waiting" /\ ResetWriteWakes(wh, readWatchesPeer[wh]) THEN TRUE ELSE readWoken[wh])]
                  /\ writeWoken' = [h \in Halves |->
                        IF h = wh
                        THEN (IF writePC[wh] = "wait_space" THEN TRUE ELSE FALSE)
                        ELSE (IF writePC[rh] = "wait_space" /\ (ResetReadWakes(rh, writeWatchesPeer[rh]) \/ finQueued[rh]) THEN TRUE ELSE writeWoken[rh])]
                  /\ write2Woken' = [h \in Halves |->
                        IF h = wh
                        THEN (IF write2PC[wh] = "wait_slot" THEN TRUE ELSE FALSE)
                        ELSE (IF write2PC[rh] = "wait_slot" /\ (ResetReadWakes(rh, write2WatchesPeer[rh]) \/ finQueued[rh]) THEN TRUE ELSE write2Woken[rh])]
                  /\ trackerRem' = newRem
                  /\ IF hitZero
                     THEN IF CloseTrackerFiresOutsideHalfMu
                          THEN /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
                               /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
                               /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
                               /\ pendingTrackerFire' = TRUE
                          ELSE /\ halfMu' = [halfMu EXCEPT ![0] = e, ![1] = e]
                               /\ dualPC' = [dualPC EXCEPT ![e] = "fire_tracker_holding_halves"]
                               /\ dualKind' = dualKind
                               /\ pendingTrackerFire' = FALSE
                     ELSE /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
                          /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
                          /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
                          /\ pendingTrackerFire' = pendingTrackerFire
                  /\ UNCHANGED <<
                          dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered, closeHoldHalf,
                          halfBlocked, halfRevBlocked, peerResetPending, localAborted, writeBusy
                     >>
    /\ UNCHANGED <<
            netMu, netTopVars,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            partitionLeak, signalLost
       >>

\* Deferred reset behind blocked inflight (enqueueDeferredResetLocked): sets
\* peerResetPending on rh and keeps wh inflight intact so peer CloseRead + heal
\* must clear peerResetPending and deliver readReset.
DualOpDeferredReset(e) ==
    /\ EnableInflight
    /\ e = "srv"
    /\ dualPC[e] = "wait_second"
    /\ dualKind[e] = "reset"
    /\ halfMu[FirstHalf(e)] = e
    /\ halfMu[SecondHalf(e)] = "free"
    /\ LET rh == ReadHalf(e)
           wh == WriteHalf(e)
           decR == IF ~readClosed[rh] /\ trackerRem > 0 THEN 1 ELSE 0
           decW == IF ~writeClosed[wh] /\ (trackerRem - decR) > 0 THEN 1 ELSE 0
           decExtraFin == IF finQueued[rh] /\ ~writeClosed[rh] /\ (trackerRem - decR - decW) > 0 THEN 1 ELSE 0
           newRem == trackerRem - decR - decW - decExtraFin
           hitZero == ((decR + decW + decExtraFin) > 0 /\ newRem = 0)
       IN /\ halfBlocked[wh]
          /\ Len(inflight[wh]) > 0
          /\ ~readClosed[rh]
          /\ ~writeClosed[wh]
          /\ ~peerResetPending[rh]
          /\ peerResetPending' = [peerResetPending EXCEPT ![rh] = TRUE]
          /\ deadBytes' = [deadBytes EXCEPT ![rh] = DiscardOnClose(rh)]
          /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![rh] = ExpectedDiscard(rh)]
          /\ buf' = [buf EXCEPT ![rh] = << >>]
          /\ inflight' = [inflight EXCEPT ![rh] = IF InflightPreservedBeforeEOF THEN << >> ELSE @]
          /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![rh] = 0, ![wh] = IF readClosed[wh] \/ writeReset[wh] THEN 0 ELSE nextToken[wh] - 1]
          /\ nextToken' = [nextToken EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN 1 ELSE @]
          /\ delivered' = [delivered EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN << >> ELSE @]
          /\ readDeadlineExpired' = [readDeadlineExpired EXCEPT ![rh] = IF HalfClosePreservesAndResetDiscards THEN FALSE ELSE @]
          /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![wh] = FALSE]
          /\ readSeen' = [readSeen EXCEPT ![rh] = "none"]
          /\ writeSeen' = [writeSeen EXCEPT ![wh] = "none"]
          /\ readClosed' = [readClosed EXCEPT ![rh] = TRUE]
          /\ writeClosed' = [h \in Halves |->
                IF h = wh THEN TRUE
                ELSE IF h = rh /\ finQueued[rh] THEN TRUE
                ELSE writeClosed[h]]
          /\ finQueued' = [finQueued EXCEPT ![rh] = FALSE, ![wh] = FALSE]
          /\ readWoken' = [h \in Halves |->
                IF h = rh
                THEN (IF readPC[rh] = "waiting" THEN TRUE ELSE FALSE)
                ELSE (IF readPC[wh] = "waiting" /\ readWatchesPeer[wh] THEN TRUE ELSE readWoken[wh])]
          /\ writeWoken' = [h \in Halves |->
                IF h = wh
                THEN (IF writePC[wh] = "wait_space" THEN TRUE ELSE FALSE)
                ELSE (IF writePC[rh] = "wait_space" /\ (writeWatchesPeer[rh] \/ finQueued[rh]) THEN TRUE ELSE writeWoken[rh])]
          /\ write2Woken' = [h \in Halves |->
                IF h = wh
                THEN (IF write2PC[wh] = "wait_slot" THEN TRUE ELSE FALSE)
                ELSE (IF write2PC[rh] = "wait_slot" /\ (write2WatchesPeer[rh] \/ finQueued[rh]) THEN TRUE ELSE write2Woken[rh])]
          /\ trackerRem' = newRem
          /\ IF hitZero
             THEN IF CloseTrackerFiresOutsideHalfMu
                  THEN /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
                       /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
                       /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
                       /\ pendingTrackerFire' = TRUE
                  ELSE /\ halfMu' = [halfMu EXCEPT ![0] = e, ![1] = e]
                       /\ dualPC' = [dualPC EXCEPT ![e] = "fire_tracker_holding_halves"]
                       /\ dualKind' = dualKind
                       /\ pendingTrackerFire' = FALSE
             ELSE /\ halfMu' = [halfMu EXCEPT ![0] = "free", ![1] = "free"]
                  /\ dualPC' = [dualPC EXCEPT ![e] = "idle"]
                  /\ dualKind' = [dualKind EXCEPT ![e] = "none"]
                  /\ pendingTrackerFire' = pendingTrackerFire
    /\ UNCHANGED <<
            netMu, netTopVars,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered, closeHoldHalf,
            halfBlocked, halfRevBlocked, readReset, writeReset, localAborted, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

\* AbortLocal terminates only endpoint e (LifeAborted), discarding outbound
\* inflight and clearing finQueued without closing peer channels or firing
\* tracker. Bounded to at most one AbortLocal per run to keep state space small.
AbortLocalEndpoint(e) ==
    /\ EnableDualOps
    /\ e = "srv"
    /\ dialPC = "connected"
    /\ WriteHalf(e) \in DataHalves
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ ~localAborted[e]
    /\ LET rh == ReadHalf(e)
           wh == WriteHalf(e)
       IN /\ ~(readClosed[rh] /\ writeClosed[wh])
          /\ (Len(inflight[wh]) > 0 \/ finQueued[wh])
          /\ localAborted' = [localAborted EXCEPT ![e] = TRUE]
          /\ inflight' = [inflight EXCEPT ![wh] = IF CoreAbortLocalKeepsPeerOpen THEN << >> ELSE @]
          /\ finQueued' = [finQueued EXCEPT ![wh] = IF CoreAbortLocalKeepsPeerOpen THEN FALSE ELSE @]
          /\ nextToken' = [nextToken EXCEPT ![wh] =
                IF CoreAbortLocalKeepsPeerOpen THEN Len(delivered[wh]) + Len(buf[wh]) + 1 ELSE @]
          /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![wh] =
                IF CoreAbortLocalKeepsPeerOpen /\ writeClosed[wh] THEN Len(delivered[wh]) + Len(buf[wh]) ELSE @]
          /\ readWoken' = [h \in Halves |->
                IF h = rh
                THEN (IF readPC[rh] = "waiting" THEN TRUE ELSE readWoken[rh])
                ELSE (IF readPC[wh] = "waiting" /\ ~halfBlocked[wh] /\ Len(inflight[wh]) > 0 /\ writeClosed[wh] THEN TRUE ELSE readWoken[wh])]
          /\ writeWoken' = [writeWoken EXCEPT ![wh] = IF writePC[wh] = "wait_space" THEN TRUE ELSE @]
          /\ write2Woken' = [write2Woken EXCEPT ![wh] = IF write2PC[wh] = "wait_slot" THEN TRUE ELSE @]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, deadBytes, hiddenDiscarded, delivered,
            readClosed, writeClosed, readReset, writeReset, peerResetPending,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

\* AbortLocal must be a no-op once the endpoint is closed or disconnected.
AbortLocalAfterCloseViolation(e) ==
    /\ EnableDualOps
    /\ ~CoreAbortLocalKeepsPeerOpen
    /\ dialPC = "connected"
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ readClosed[ReadHalf(e)]
    /\ writeClosed[WriteHalf(e)]
    /\ readSemViolation' = TRUE
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars, halfStateVars, halfWaitVars,
            partitionLeak, signalLost
       >>

TrackerRemoveStream ==
    /\ netMu = "free"
    /\ \/ pendingTrackerFire
       \/ (\E h \in Halves : closeHoldHalf[h])
       \/ (\E e \in Endpoints : dualPC[e] = "fire_tracker_holding_halves")
    /\ netStreamRegistered' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netStreamRegistered
    /\ netClientPortInUse' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netClientPortInUse
    /\ pendingTrackerFire' = FALSE
    /\ halfMu' = [h \in Halves |->
        IF closeHoldHalf[h] \/ (\E e \in Endpoints : dualPC[e] = "fire_tracker_holding_halves" /\ halfMu[h] = e)
        THEN "free"
        ELSE halfMu[h]]
    /\ closeHoldHalf' = [h \in Halves |-> FALSE]
    /\ dualPC' = [e \in Endpoints |-> IF dualPC[e] = "fire_tracker_holding_halves" THEN "idle" ELSE dualPC[e]]
    /\ dualKind' = [e \in Endpoints |-> IF dualPC[e] = "fire_tracker_holding_halves" THEN "none" ELSE dualKind[e]]
    /\ UNCHANGED <<
            netMu, netTopVars, dialPC, dialWoken, dialQueueVars, trackerRem,
            halfStateVars, halfWaitVars, obsVars
       >>

ExpireReadDeadline(h) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~readClosed[h]
    /\ ~readDeadlineExpired[h]
    /\ deadlineCount < MaxDeadlines
    /\ deadlineCount' = deadlineCount + 1
    /\ readDeadlineExpired' = [readDeadlineExpired EXCEPT ![h] = TRUE]
    /\ readWoken' = [readWoken EXCEPT ![h] = IF readPC[h] = "waiting" THEN TRUE ELSE @]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount,
            obsVars
       >>

ExpireWriteDeadline(h) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~writeClosed[h]
    /\ ~writeDeadlineExpired[h]
    /\ deadlineCount < MaxDeadlines
    /\ deadlineCount' = deadlineCount + 1
    /\ writeDeadlineExpired' = [writeDeadlineExpired EXCEPT ![h] = TRUE]
    /\ writeWoken' = [writeWoken EXCEPT ![h] = IF writePC[h] = "wait_space" THEN TRUE ELSE @]
    /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE @]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted, readDeadlineExpired, writeBusy,
            readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount,
            obsVars
       >>

\* Virtual clock reaches inflight[h][1].deliverAt while the link is unblocked,
\* promoting the oldest inflight chunk to buf[h] (or flushing a deferred FIN)
\* and waking any waiting reader.
InflightFlushDue(h) ==
    /\ EnableInflight
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ ~halfBlocked[h]
    /\ ~writeReset[h]
    /\ \/ /\ readClosed[h]
          /\ deadBytes[h].pending > 0
          /\ deadBytes' = [deadBytes EXCEPT ![h].pending = @ - 1, ![h].ready = @ + 1]
          /\ UNCHANGED <<buf, inflight, readWoken, halfMu, trackerRem, pendingTrackerFire,
                         closeHoldHalf, sentBeforeFin, writeClosed, finQueued>>
       \/ /\ ~readClosed[h]
          /\ UNCHANGED deadBytes
          /\ Len(inflight[h]) > 0
          /\ buf' = [buf EXCEPT ![h] = Append(@, Head(inflight[h]))]
          /\ inflight' = [inflight EXCEPT ![h] = Tail(@)]
          /\ readWoken' = [readWoken EXCEPT ![h] =
                IF readPC[h] = "waiting" THEN TRUE ELSE @]
          /\ UNCHANGED <<
                halfMu, trackerRem, pendingTrackerFire, closeHoldHalf,
                sentBeforeFin, writeClosed, finQueued
             >>
       \/ /\ ~readClosed[h]
          /\ UNCHANGED deadBytes
          /\ Len(inflight[h]) = 0
          /\ finQueued[h]
          /\ ~writeClosed[h]
          /\ LET dec == IF trackerRem > 0 THEN 1 ELSE 0
                 newRem == trackerRem - dec
                 hitZero == (dec = 1 /\ newRem = 0)
             IN /\ finQueued' = [finQueued EXCEPT ![h] = FALSE]
                /\ writeClosed' = [writeClosed EXCEPT ![h] = TRUE]
                /\ sentBeforeFin' = [sentBeforeFin EXCEPT ![h] = nextToken[h] - 1]
                /\ readWoken' = [readWoken EXCEPT ![h] =
                      IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                /\ trackerRem' = newRem
                /\ IF hitZero
                   THEN IF CloseTrackerFiresOutsideHalfMu
                        THEN /\ halfMu' = halfMu
                             /\ closeHoldHalf' = closeHoldHalf
                             /\ pendingTrackerFire' = TRUE
                        ELSE /\ halfMu' = [halfMu EXCEPT ![h] = "closer"]
                             /\ closeHoldHalf' = [closeHoldHalf EXCEPT ![h] = TRUE]
                             /\ pendingTrackerFire' = FALSE
                   ELSE /\ halfMu' = halfMu
                        /\ closeHoldHalf' = closeHoldHalf
                        /\ pendingTrackerFire' = pendingTrackerFire
                /\ UNCHANGED <<buf, inflight>>
    /\ UNCHANGED <<
            netMu, netTopVars,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered,
            dualVars,
            halfBlocked, halfRevBlocked, readSeen, writeSeen, hiddenDiscarded, nextToken, delivered,
            readClosed, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

ReaderStep(h) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ \/ (readPC[h] = "idle" /\ (~readClosed[h] \/ ~HalfClosePreservesAndResetDiscards))
       \/ (readPC[h] = "waiting" /\ readWoken[h])
    /\ LET canObsPeer == (~halfBlocked[h] \/ ~PartitionGatesPeerObservations)
       IN IF ~HalfClosePreservesAndResetDiscards /\ canObsPeer /\ Len(buf[h]) > 0
             /\ (readClosed[h] \/ localAborted[ReadEnd(h)] \/ readDeadlineExpired[h] \/ writeReset[h])
          THEN /\ buf' = [buf EXCEPT ![h] = Tail(@)]
               /\ delivered' = [delivered EXCEPT ![h] = Append(@, Head(buf[h]))]
               /\ writeWoken' = [writeWoken EXCEPT ![h] =
                    IF writePC[h] = "wait_space" /\ (HalfUsed(h) - 1 < BufMax) THEN TRUE ELSE @]
               /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ partitionLeak' = (partitionLeak \/ halfBlocked[h])
               /\ readSemViolation' = TRUE
               /\ UNCHANGED <<readSeen, signalLost>>
          ELSE IF readClosed[h] \/ localAborted[ReadEnd(h)]
          THEN /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ UNCHANGED <<readSeen, buf, delivered, writeWoken, obsVars>>
          ELSE IF readDeadlineExpired[h]
          THEN /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ UNCHANGED <<readSeen, buf, delivered, writeWoken, obsVars>>
          ELSE IF canObsPeer /\ writeReset[h]
          THEN /\ readPC' = [readPC EXCEPT ![h] = IF ReadNoteNeeded(h) THEN "note_reset" ELSE "idle"]
               /\ readSeen' = [readSeen EXCEPT ![h] = "reset"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ partitionLeak' = (partitionLeak \/ halfBlocked[h])
               /\ UNCHANGED <<buf, delivered, writeWoken, readSemViolation, signalLost>>
          ELSE IF ObservedPeerSignalsStick /\ readSeen[h] # "none"
          THEN /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ UNCHANGED <<readSeen, buf, delivered, writeWoken, obsVars>>
          ELSE IF canObsPeer /\ Len(buf[h]) > 0
          THEN /\ buf' = [buf EXCEPT ![h] = Tail(@)]
               /\ delivered' = [delivered EXCEPT ![h] = Append(@, Head(buf[h]))]
               /\ writeWoken' = [writeWoken EXCEPT ![h] =
                    IF writePC[h] = "wait_space" /\ (HalfUsed(h) - 1 < BufMax) THEN TRUE ELSE @]
               /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ partitionLeak' = (partitionLeak \/ halfBlocked[h])
               /\ UNCHANGED <<readSeen, readSemViolation, signalLost>>
          ELSE IF canObsPeer /\ writeClosed[h] /\ (Len(inflight[h]) = 0 \/ ~InflightPreservedBeforeEOF)
          THEN /\ readPC' = [readPC EXCEPT ![h] = "idle"]
               /\ readWoken' = [readWoken EXCEPT ![h] = FALSE]
               /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = FALSE]
               /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = FALSE]
               /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = FALSE]
               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
               /\ partitionLeak' = (partitionLeak \/ halfBlocked[h])
               /\ readSemViolation' = (readSemViolation \/
                    ((~readClosed[h] /\ ~writeReset[h]) /\ Len(delivered[h]) # sentBeforeFin[h]))
               /\ readSeen' = [readSeen EXCEPT ![h] = "eof"]
               /\ UNCHANGED <<buf, delivered, writeWoken, signalLost>>
          ELSE LET inflightClose == writeClosed[h] /\ Len(inflight[h]) > 0
                   watches == ~( (halfBlocked[h] /\ BlockedWaitOmitsPeerCloseAndReadable)
                              \/ (inflightClose /\ InflightCloseOmitsPeerClose) )
               IN /\ readPC' = [readPC EXCEPT ![h] = "waiting"]
                  /\ readEnteredBlocked' = [readEnteredBlocked EXCEPT ![h] = halfBlocked[h]]
                  /\ readEnteredInflightClose' = [readEnteredInflightClose EXCEPT ![h] = inflightClose]
                  /\ readWatchesPeer' = [readWatchesPeer EXCEPT ![h] = watches]
                  /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] = FALSE]
                  /\ readWoken' = [readWoken EXCEPT ![h] = (watches /\ writeClosed[h])]
                  /\ signalLost' = (signalLost \/ readSeen[h] # "none")
                  /\ UNCHANGED <<readSeen, buf, delivered, writeWoken, partitionLeak, readSemViolation>>
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, writeSeen, inflight, deadBytes, hiddenDiscarded, nextToken, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount
       >>

Writer1Start(h, chunks, delayed) ==
    /\ h \in DataHalves
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ writePC[h] = "idle"
    /\ ~writeBusy[h]
    /\ writeCount < MaxWrites
    /\ ~writeClosed[h]
    /\ ~finQueued[h]
    /\ ~localAborted[WriteEnd(h)]
    /\ (delayed => EnableInflight)
    /\ writeCount' = writeCount + 1
    /\ LET peerErr == PeerWriteErr(h) # "none"
       IN IF peerErr \/ writeDeadlineExpired[h]
          THEN /\ writePC' = [writePC EXCEPT ![h] = AfterWriteErr(h)]
               /\ writeSeen' = [writeSeen EXCEPT ![h] = NextWriteSeen(h)]
               /\ partitionLeak' = (partitionLeak \/ PeerWriteLeak(h))
               /\ UNCHANGED signalLost
               /\ UNCHANGED <<
                       buf, inflight, deadBytes, hiddenDiscarded, nextToken, writeBusy,
                       readWoken, peerReadablePulse,
                       writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer, write2Woken
                  >>
          ELSE LET used == HalfUsed(h)
                   avail == IF BufMax > used THEN BufMax - used ELSE 0
                   toInflight == delayed \/ QueueWrite(h)
                   take == Min(avail, chunks)
                   rem == chunks - take
                   stillHasSpace == toInflight /\ ~halfBlocked[h] /\ avail > 0
                   watches == WriterWatches(h)
               IN /\ IF take > 0
                     THEN IF readClosed[h]
                          THEN /\ deadBytes' = [deadBytes EXCEPT ![h] = DiscardWrite(h, take, toInflight)]
                               /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![h] = @ + take]
                               /\ UNCHANGED <<buf, inflight, nextToken, readWoken, peerReadablePulse>>
                          ELSE /\ IF toInflight
                                  THEN /\ inflight' = [inflight EXCEPT ![h] = @ \o SeqRange(nextToken[h], take)]
                                       /\ UNCHANGED buf
                                  ELSE /\ buf' = [buf EXCEPT ![h] = @ \o SeqRange(nextToken[h], take)]
                                       /\ UNCHANGED inflight
                               /\ nextToken' = [nextToken EXCEPT ![h] = @ + take]
                               /\ readWoken' = [readWoken EXCEPT ![h] =
                                    IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] =
                                    IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                               /\ UNCHANGED <<deadBytes, hiddenDiscarded>>
                     ELSE UNCHANGED <<buf, inflight, deadBytes, hiddenDiscarded, nextToken, readWoken, peerReadablePulse>>
                  /\ IF rem = 0
                     THEN /\ writeBusy' = [writeBusy EXCEPT ![h] = FALSE]
                          /\ writePC' = [writePC EXCEPT ![h] = "idle"]
                          /\ writeRem' = [writeRem EXCEPT ![h] = 0]
                          /\ writeWoken' = [writeWoken EXCEPT ![h] = FALSE]
                          /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = FALSE]
                          /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = FALSE]
                          /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE @]
                     ELSE /\ writeBusy' = [writeBusy EXCEPT ![h] = TRUE]
                          /\ writePC' = [writePC EXCEPT ![h] = "wait_space"]
                          /\ writeRem' = [writeRem EXCEPT ![h] = rem]
                          /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = readClosed[h]]
                          /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = watches]
                          /\ writeWoken' = [writeWoken EXCEPT ![h] = (watches /\ readClosed[h]) \/ stillHasSpace]
                          /\ UNCHANGED <<write2Woken>>
                  /\ signalLost' = (signalLost \/ writeSeen[h] # "none")
                  /\ UNCHANGED <<writeSeen, partitionLeak>>
    /\ readSemViolation' = (readSemViolation \/
            ~AdmitWithinCap(h,
                Len(buf'[h]) - Len(buf[h]),
                Len(inflight'[h]) - Len(inflight[h]),
                DiscardTotal(deadBytes'[h]) - DiscardTotal(deadBytes[h])))
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, deadlineCount,
            readSeen
       >>

Writer1Step(h) ==
    /\ h \in DataHalves
    /\ writePC[h] = "wait_space"
    /\ writeWoken[h]
    /\ halfMu[h] = "free"
    /\ LET peerErr == PeerWriteErr(h) # "none"
           localWriteErr == writeClosed[h] \/ finQueued[h] \/ localAborted[WriteEnd(h)]
       IN IF localWriteErr \/ peerErr \/ writeDeadlineExpired[h]
          THEN /\ writeBusy' = [writeBusy EXCEPT ![h] = FALSE]
               /\ writePC' = [writePC EXCEPT ![h] = IF localWriteErr THEN "idle" ELSE AfterWriteErr(h)]
               /\ writeRem' = [writeRem EXCEPT ![h] = 0]
               /\ writeWoken' = [writeWoken EXCEPT ![h] = FALSE]
               /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = FALSE]
               /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = FALSE]
               /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE @]
               /\ writeSeen' = [writeSeen EXCEPT ![h] = NextWriteSeen(h)]
               /\ partitionLeak' = (partitionLeak \/ PeerWriteLeak(h))
               /\ UNCHANGED signalLost
               /\ UNCHANGED <<buf, inflight, deadBytes, hiddenDiscarded, nextToken, readWoken, peerReadablePulse>>
          ELSE LET used == HalfUsed(h)
                   avail == IF BufMax > used THEN BufMax - used ELSE 0
                   toInflight == QueueWrite(h)
                   take == Min(avail, writeRem[h])
                   rem == writeRem[h] - take
                   stillHasSpace == toInflight /\ ~halfBlocked[h] /\ avail > 0
                   watches == WriterWatches(h)
               IN /\ IF take > 0
                     THEN IF readClosed[h]
                          THEN /\ deadBytes' = [deadBytes EXCEPT ![h] = DiscardWrite(h, take, toInflight)]
                               /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![h] = @ + take]
                               /\ UNCHANGED <<buf, inflight, nextToken, readWoken, peerReadablePulse>>
                          ELSE /\ IF toInflight
                                  THEN /\ inflight' = [inflight EXCEPT ![h] = @ \o SeqRange(nextToken[h], take)]
                                       /\ UNCHANGED buf
                                  ELSE /\ buf' = [buf EXCEPT ![h] = @ \o SeqRange(nextToken[h], take)]
                                       /\ UNCHANGED inflight
                               /\ nextToken' = [nextToken EXCEPT ![h] = @ + take]
                               /\ readWoken' = [readWoken EXCEPT ![h] =
                                    IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                               /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] =
                                    IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                               /\ UNCHANGED <<deadBytes, hiddenDiscarded>>
                     ELSE UNCHANGED <<buf, inflight, deadBytes, hiddenDiscarded, nextToken, readWoken, peerReadablePulse>>
                  /\ IF rem = 0
                     THEN /\ writeBusy' = [writeBusy EXCEPT ![h] = FALSE]
                          /\ writePC' = [writePC EXCEPT ![h] = "idle"]
                          /\ writeRem' = [writeRem EXCEPT ![h] = 0]
                          /\ writeWoken' = [writeWoken EXCEPT ![h] = FALSE]
                          /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = FALSE]
                          /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = FALSE]
                          /\ write2Woken' = [write2Woken EXCEPT ![h] = IF write2PC[h] = "wait_slot" THEN TRUE ELSE @]
                     ELSE /\ writeBusy' = [writeBusy EXCEPT ![h] = TRUE]
                          /\ writePC' = [writePC EXCEPT ![h] = "wait_space"]
                          /\ writeRem' = [writeRem EXCEPT ![h] = rem]
                          /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = readClosed[h]]
                          /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = watches]
                          /\ writeWoken' = [writeWoken EXCEPT ![h] = (watches /\ readClosed[h]) \/ stillHasSpace]
                          /\ UNCHANGED <<write2Woken>>
                  /\ signalLost' = (signalLost \/ writeSeen[h] # "none")
                  /\ UNCHANGED <<writeSeen, partitionLeak>>
    /\ readSemViolation' = (readSemViolation \/
            ~AdmitWithinCap(h,
                Len(buf'[h]) - Len(buf[h]),
                Len(inflight'[h]) - Len(inflight[h]),
                DiscardTotal(deadBytes'[h]) - DiscardTotal(deadBytes[h])))
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            readSeen
       >>

Writer2Start(h) ==
    /\ EnableSecondWriter
    /\ h \in SecondWriterHalves
    /\ ~usedSecondWriter
    /\ dialPC = "connected"
    /\ halfMu[h] = "free"
    /\ write2PC[h] = "idle"
    /\ writeBusy[h]
    /\ ~writeClosed[h]
    /\ ~finQueued[h]
    /\ ~localAborted[WriteEnd(h)]
    /\ usedSecondWriter' = TRUE
    /\ LET peerErr == PeerWriteErr(h) # "none"
       IN IF peerErr \/ writeDeadlineExpired[h]
          THEN /\ write2PC' = [write2PC EXCEPT ![h] = AfterWriteErr(h)]
               /\ writeSeen' = [writeSeen EXCEPT ![h] = NextWriteSeen(h)]
               /\ partitionLeak' = (partitionLeak \/ PeerWriteLeak(h))
               /\ UNCHANGED signalLost
               /\ UNCHANGED <<write2Woken, write2EnteredClosed, write2WatchesPeer>>
          ELSE LET watches == WriterWatches(h)
               IN /\ write2PC' = [write2PC EXCEPT ![h] = "wait_slot"]
                  /\ write2EnteredClosed' = [write2EnteredClosed EXCEPT ![h] = readClosed[h]]
                  /\ write2WatchesPeer' = [write2WatchesPeer EXCEPT ![h] = watches]
                  /\ write2Woken' = [write2Woken EXCEPT ![h] = (watches /\ readClosed[h])]
                  /\ signalLost' = (signalLost \/ writeSeen[h] # "none")
                  /\ UNCHANGED <<writeSeen, partitionLeak>>
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer, writeCount, deadlineCount,
            readSeen, readSemViolation
       >>

Writer2Step(h) ==
    /\ EnableSecondWriter
    /\ h \in SecondWriterHalves
    /\ write2PC[h] = "wait_slot"
    /\ write2Woken[h]
    /\ halfMu[h] = "free"
    /\ LET peerErr == PeerWriteErr(h) # "none"
           localWriteErr == writeClosed[h] \/ finQueued[h] \/ localAborted[WriteEnd(h)]
       IN IF localWriteErr \/ peerErr \/ writeDeadlineExpired[h]
          THEN /\ write2PC' = [write2PC EXCEPT ![h] = IF localWriteErr THEN "idle" ELSE AfterWriteErr(h)]
               /\ write2Woken' = [write2Woken EXCEPT ![h] = FALSE]
               /\ write2EnteredClosed' = [write2EnteredClosed EXCEPT ![h] = FALSE]
               /\ write2WatchesPeer' = [write2WatchesPeer EXCEPT ![h] = FALSE]
               /\ writeSeen' = [writeSeen EXCEPT ![h] = NextWriteSeen(h)]
               /\ partitionLeak' = (partitionLeak \/ PeerWriteLeak(h))
               /\ UNCHANGED signalLost
               /\ UNCHANGED <<
                       buf, inflight, deadBytes, hiddenDiscarded, nextToken, writeBusy,
                       readWoken, peerReadablePulse,
                       writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer
                  >>
          ELSE IF writeBusy[h]
          THEN LET watches == WriterWatches(h)
               IN /\ write2PC' = [write2PC EXCEPT ![h] = "wait_slot"]
                  /\ write2EnteredClosed' = [write2EnteredClosed EXCEPT ![h] = readClosed[h]]
                  /\ write2WatchesPeer' = [write2WatchesPeer EXCEPT ![h] = watches]
                  /\ write2Woken' = [write2Woken EXCEPT ![h] = (watches /\ readClosed[h])]
                  /\ UNCHANGED <<
                          buf, inflight, deadBytes, hiddenDiscarded, nextToken, writeBusy,
                          readWoken, peerReadablePulse,
                          writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer
                     >>
                  /\ signalLost' = (signalLost \/ writeSeen[h] # "none")
                  /\ UNCHANGED <<writeSeen, partitionLeak>>
          ELSE LET used == HalfUsed(h)
                   avail == IF BufMax > used THEN BufMax - used ELSE 0
                   watches == WriterWatches(h)
               IN /\ write2PC' = [write2PC EXCEPT ![h] = "idle"]
                  /\ write2Woken' = [write2Woken EXCEPT ![h] = FALSE]
                  /\ write2EnteredClosed' = [write2EnteredClosed EXCEPT ![h] = FALSE]
                  /\ write2WatchesPeer' = [write2WatchesPeer EXCEPT ![h] = FALSE]
                  /\ IF avail > 0
                     THEN /\ IF readClosed[h]
                             THEN /\ deadBytes' = [deadBytes EXCEPT ![h] = DiscardWrite(h, 1, QueueWrite(h))]
                                  /\ hiddenDiscarded' = [hiddenDiscarded EXCEPT ![h] = @ + 1]
                                  /\ UNCHANGED <<buf, inflight, nextToken, readWoken, peerReadablePulse>>
                             ELSE /\ IF QueueWrite(h)
                                     THEN /\ inflight' = [inflight EXCEPT ![h] = Append(@, nextToken[h])]
                                          /\ UNCHANGED buf
                                     ELSE /\ buf' = [buf EXCEPT ![h] = Append(@, nextToken[h])]
                                          /\ UNCHANGED inflight
                                  /\ nextToken' = [nextToken EXCEPT ![h] = @ + 1]
                                  /\ readWoken' = [readWoken EXCEPT ![h] =
                                       IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                                  /\ peerReadablePulse' = [peerReadablePulse EXCEPT ![h] =
                                       IF readPC[h] = "waiting" /\ readWatchesPeer[h] THEN TRUE ELSE @]
                                  /\ UNCHANGED <<deadBytes, hiddenDiscarded>>
                          /\ UNCHANGED <<writeBusy, writePC, writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer>>
                     ELSE /\ writeBusy' = [writeBusy EXCEPT ![h] = TRUE]
                          /\ writePC' = [writePC EXCEPT ![h] = "wait_space"]
                          /\ writeRem' = [writeRem EXCEPT ![h] = 1]
                          /\ writeEnteredClosed' = [writeEnteredClosed EXCEPT ![h] = readClosed[h]]
                          /\ writeWatchesPeer' = [writeWatchesPeer EXCEPT ![h] = watches]
                          /\ writeWoken' = [writeWoken EXCEPT ![h] = (watches /\ readClosed[h])]
                          /\ UNCHANGED <<buf, inflight, deadBytes, hiddenDiscarded, nextToken, readWoken, peerReadablePulse>>
                  /\ signalLost' = (signalLost \/ writeSeen[h] # "none")
                  /\ UNCHANGED <<writeSeen, partitionLeak>>
    /\ readSemViolation' = (readSemViolation \/
            ~AdmitWithinCap(h,
                Len(buf'[h]) - Len(buf[h]),
                Len(inflight'[h]) - Len(inflight[h]),
                DiscardTotal(deadBytes'[h]) - DiscardTotal(deadBytes[h])))
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            readSeen
       >>

ReaderNoteReset(h) ==
    /\ h \in DataHalves
    /\ readPC[h] = "note_reset"
    /\ halfMu[Rev(h)] = "free"
    /\ LET w == Rev(h)
       IN /\ writeSeen' = [writeSeen EXCEPT ![w] = IF writeClosed[w] THEN @ ELSE "reset"]
          /\ writeWoken' = [writeWoken EXCEPT ![w] =
                IF writePC[w] = "wait_space" /\ HealNotifiesWaiters THEN TRUE ELSE @]
          /\ write2Woken' = [write2Woken EXCEPT ![w] =
                IF write2PC[w] = "wait_slot" /\ HealNotifiesWaiters THEN TRUE ELSE @]
    /\ readPC' = [readPC EXCEPT ![h] = "idle"]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, readSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readWoken, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

WriterNoteReset(h) ==
    /\ h \in DataHalves
    /\ halfMu[Rev(h)] = "free"
    /\ \/ /\ writePC[h] = "note_reset"
          /\ writePC' = [writePC EXCEPT ![h] = "idle"]
          /\ UNCHANGED write2PC
       \/ /\ write2PC[h] = "note_reset"
          /\ write2PC' = [write2PC EXCEPT ![h] = "idle"]
          /\ UNCHANGED writePC
    /\ LET rh == Rev(h)
       IN /\ readSeen' = [readSeen EXCEPT ![rh] = IF readClosed[rh] THEN @ ELSE "reset"]
          /\ readWoken' = [readWoken EXCEPT ![rh] =
                IF readPC[rh] = "waiting" /\ HealNotifiesWaiters THEN TRUE ELSE @]
    /\ UNCHANGED <<
            lockVars, netTopVars, regVars, dualVars,
            halfBlocked, halfRevBlocked, writeSeen, buf, inflight, deadBytes, hiddenDiscarded, nextToken, delivered, sentBeforeFin,
            readClosed, writeClosed, finQueued, readReset, writeReset, peerResetPending, localAborted,
            readDeadlineExpired, writeDeadlineExpired, writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writeRem, writeWoken, writeEnteredClosed, writeWatchesPeer,
            write2Woken, write2EnteredClosed, write2WatchesPeer, usedSecondWriter, writeCount, deadlineCount,
            obsVars
       >>

NetClosePhase1 ==
    /\ AllowNetClose
    /\ netMu = "free"
    /\ ~netClosed
    /\ netClosed' = TRUE
    /\ dialWoken' = IF dialPC \in {"wait_part", "wait_accept"} THEN TRUE ELSE dialWoken
    /\ acceptWoken' = (acceptPC = "parked")
    /\ netStreamRegistered' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netStreamRegistered
    /\ netClientPortInUse' = IF StreamTeardownUnregistersFromNet THEN FALSE ELSE netClientPortInUse
    /\ IF dialPC \in {"connected", "claimed_in_hook"}
       THEN /\ netCloseCleaning' = TRUE
       ELSE /\ netCloseCleaning' = FALSE
    /\ netMu' = "free"
    /\ UNCHANGED <<
            halfMu, netPartition, partPC, partWasUnblock, partOps,
            dialPC, pendingVars, acceptPC, trackerRem, pendingTrackerFire, closeHoldHalf,
            dualVars, halfStateVars, halfWaitVars, obsVars
       >>

NetClosePhase2 ==
    /\ netCloseCleaning
    /\ netMu = "free"
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ netCloseCleaning' = FALSE
    /\ IF dialPC = "connected" \/ (dialPC = "claimed_in_hook" /\ NetCloseClosesAcceptedStream)
       THEN /\ readClosed' = [h \in Halves |-> TRUE]
            /\ writeClosed' = [h \in Halves |-> TRUE]
            /\ finQueued' = [h \in Halves |-> FALSE]
            /\ deadBytes' = [h \in Halves |-> NoDiscard]
            /\ hiddenDiscarded' = [h \in Halves |-> 0]
            /\ sentBeforeFin' = [h \in Halves |-> 0]
            /\ buf' = [h \in Halves |-> << >>]
            /\ inflight' = [h \in Halves |-> << >>]
            /\ halfBlocked' = [h \in Halves |-> FALSE]
            /\ halfRevBlocked' = [h \in Halves |-> FALSE]
            /\ readSeen' = [h \in Halves |-> "none"]
            /\ writeSeen' = [h \in Halves |-> "none"]
            /\ nextToken' = [h \in Halves |-> 1]
            /\ delivered' = [h \in Halves |-> << >>]
            /\ readReset' = [h \in Halves |-> FALSE]
            /\ writeReset' = [h \in Halves |-> FALSE]
            /\ peerResetPending' = [h \in Halves |-> FALSE]
            /\ localAborted' = [e \in Endpoints |-> FALSE]
            /\ readDeadlineExpired' = [h \in Halves |-> FALSE]
            /\ writeDeadlineExpired' = [h \in Halves |-> FALSE]
            /\ trackerRem' = 0
            /\ pendingTrackerFire' = FALSE
            /\ readWoken' = [h \in Halves |-> IF readPC[h] = "waiting" THEN TRUE ELSE FALSE]
            /\ writeWoken' = [h \in Halves |-> IF writePC[h] = "wait_space" THEN TRUE ELSE FALSE]
            /\ write2Woken' = [h \in Halves |-> IF write2PC[h] = "wait_slot" THEN TRUE ELSE FALSE]
       ELSE UNCHANGED <<
                readClosed, writeClosed, finQueued, deadBytes, hiddenDiscarded, sentBeforeFin, buf, inflight,
                halfBlocked, halfRevBlocked, readSeen, writeSeen, nextToken, delivered,
                readReset, writeReset, peerResetPending, localAborted, readDeadlineExpired, writeDeadlineExpired,
                trackerRem, pendingTrackerFire, readWoken, writeWoken, write2Woken
            >>
    /\ netPartition' = [h \in Halves |-> FALSE]
    /\ partOps' = 0
    /\ usedSecondWriter' = TRUE
    /\ writeCount' = MaxWrites
    /\ deadlineCount' = MaxDeadlines
    /\ UNCHANGED <<
            lockVars, netClosed, partPC, partWasUnblock,
            dialPC, dialWoken, dialQueueVars, netClientPortInUse, netStreamRegistered, closeHoldHalf,
            dualVars,
            writeBusy,
            readPC, readEnteredBlocked, readEnteredInflightClose, readWatchesPeer, peerReadablePulse,
            writePC, writeRem, writeEnteredClosed, writeWatchesPeer,
            write2PC, write2EnteredClosed, write2WatchesPeer,
            obsVars
       >>

AllFourHalvesClosed ==
    /\ readClosed[0] /\ writeClosed[0] /\ readClosed[1] /\ writeClosed[1]

AllQuiescent ==
    /\ netMu = "free"
    /\ ~netCloseCleaning
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ partPC = "idle"
    /\ acceptPC # "in_hook"
    /\ ~pendingTrackerFire
    /\ closeHoldHalf[0] = FALSE
    /\ closeHoldHalf[1] = FALSE
    /\ dualPC["srv"] = "idle"
    /\ dualPC["cli"] = "idle"
    /\ \A h \in Halves :
        /\ readPC[h] = "idle"
        /\ writePC[h] = "idle"
        /\ write2PC[h] = "idle"
    /\ \/ netClosed
       \/ dialPC = "aborted"
       \/ (dialPC = "connected" /\ AllFourHalvesClosed)

Done ==
    /\ AllQuiescent
    /\ UNCHANGED vars

Links == (SUBSET Halves) \ {{}}

StepDialBegin == DialBegin
StepDialRetryAfterWake == DialRetryAfterWake
StepDialWaitStep == DialWaitStep
StepDialShareEnds == DialShareEnds
StepDialCtxEnds == DialCtxEnds
StepDialContextReenters == DialContextReenters
StepPipeHalfLocksNetMuViolation == \E h \in DataHalves : PipeHalfLocksNetMuViolation(h)
StepListenerClose == ListenerClose
StepAcceptStep == AcceptStep
StepAcceptHookBegin == AcceptHookBegin
StepAcceptHookFinish == AcceptHookFinish
StepDialCancel == DialCancel
StepNetPartitionBegin == \E links \in Links : NetPartitionBegin(links)
\* PartialHeal opens one direction at a time, like Release of one directed link.
StepNetHealBegin ==
    \E links \in Links :
        /\ (PartialHeal \/ links = {h \in Halves : netPartition[h]})
        /\ NetHealBegin(links)
StepNetPartitionSyncHalf0 == NetPartitionSyncHalf0
StepNetPartitionSyncHalf1 == NetPartitionSyncHalf1AndUnlock
StepCloseReadHalf == \E h \in DataHalves : CloseReadHalf(h)
StepCloseWriteHalf == \E h \in DataHalves : CloseWriteHalf(h)
StepCloseWriteDeferred == \E h \in DataHalves : CloseWriteDeferred(h)
StepCloseNonDataHalf == \E h \in (Halves \ DataHalves) : CloseNonDataHalf(h)
StepDualOpAcquireFirst == \E e \in Endpoints, kind \in {"reset", "deadline"} : DualOpAcquireFirst(e, kind)
StepDualOpAcquireSecond == \E e \in Endpoints : DualOpAcquireSecondAndApply(e)
StepDualOpDeferredReset == \E e \in Endpoints : DualOpDeferredReset(e)
StepAbortLocalEndpoint == \E e \in Endpoints : AbortLocalEndpoint(e)
StepAbortLocalAfterCloseViolation == \E e \in Endpoints : AbortLocalAfterCloseViolation(e)
StepTrackerRemoveStream == TrackerRemoveStream
StepExpireReadDeadline == \E h \in DataHalves : ExpireReadDeadline(h)
StepExpireWriteDeadline == \E h \in DataHalves : ExpireWriteDeadline(h)
StepInflightFlushDue == \E h \in DataHalves : InflightFlushDue(h)
StepReaderStep == \E h \in DataHalves : ReaderStep(h)
StepWriter1Start == \E h \in DataHalves, c \in 1..MaxChunkSize, d \in {FALSE, TRUE} : Writer1Start(h, c, d)
StepWriter1Step == \E h \in DataHalves : Writer1Step(h)
StepWriter2Start == \E h \in SecondWriterHalves : Writer2Start(h)
StepWriter2Step == \E h \in SecondWriterHalves : Writer2Step(h)
StepReaderNoteReset == \E h \in DataHalves : ReaderNoteReset(h)
StepWriterNoteReset == \E h \in DataHalves : WriterNoteReset(h)
StepNetClosePhase1 == NetClosePhase1
StepNetClosePhase2 == NetClosePhase2
StepDone == Done

Next ==
    \/ StepDialBegin
    \/ StepDialRetryAfterWake
    \/ StepDialWaitStep
    \/ StepDialShareEnds
    \/ StepDialCtxEnds
    \/ StepDialContextReenters
    \/ StepPipeHalfLocksNetMuViolation
    \/ StepListenerClose
    \/ StepAcceptStep
    \/ StepAcceptHookBegin
    \/ StepAcceptHookFinish
    \/ StepDialCancel
    \/ StepNetPartitionBegin
    \/ StepNetHealBegin
    \/ StepNetPartitionSyncHalf0
    \/ StepNetPartitionSyncHalf1
    \/ StepCloseReadHalf
    \/ StepCloseWriteHalf
    \/ StepCloseWriteDeferred
    \/ StepCloseNonDataHalf
    \/ StepDualOpAcquireFirst
    \/ StepDualOpAcquireSecond
    \/ StepDualOpDeferredReset
    \/ StepAbortLocalEndpoint
    \/ StepAbortLocalAfterCloseViolation
    \/ StepTrackerRemoveStream
    \/ StepExpireReadDeadline
    \/ StepExpireWriteDeadline
    \/ StepInflightFlushDue
    \/ StepReaderStep
    \/ StepWriter1Start
    \/ StepWriter1Step
    \/ StepWriter2Start
    \/ StepWriter2Step
    \/ StepReaderNoteReset
    \/ StepWriterNoteReset
    \/ StepNetClosePhase1
    \/ StepNetClosePhase2
    \/ StepDone

DualHalfABBACycle ==
    /\ dualPC["srv"] = "wait_second"
    /\ dualPC["cli"] = "wait_second"
    /\ halfMu[FirstHalf("srv")] = "srv"
    /\ halfMu[FirstHalf("cli")] = "cli"
    /\ SecondHalf("srv") = FirstHalf("cli")
    /\ SecondHalf("cli") = FirstHalf("srv")

TrackerHalfToNetCycle ==
    /\ netMu = "part"
    /\ \/ (partPC = "sync_h0" /\ (closeHoldHalf[0] \/ (\E e \in Endpoints : dualPC[e] = "fire_tracker_holding_halves" /\ halfMu[0] = e)))
       \/ (partPC = "sync_h1" /\ (closeHoldHalf[1] \/ (\E e \in Endpoints : dualPC[e] = "fire_tracker_holding_halves" /\ halfMu[1] = e)))

NoLockOrderCycle ==
    /\ ~DualHalfABBACycle
    /\ ~TrackerHalfToNetCycle
    /\ netMu # "context"
    /\ \A h \in Halves : halfMu[h] # "writer_net_cycle"

NoSynctestBusySpin ==
    \A h \in DataHalves :
        /\ ~(readPC[h] = "waiting"
             /\ ~readClosed[h]
             /\ ~readDeadlineExpired[h]
             /\ readWatchesPeer[h]
             /\ (\/ (readEnteredBlocked[h] /\ halfBlocked[h] /\ (writeClosed[h] \/ peerReadablePulse[h]))
                 \/ (readEnteredInflightClose[h] /\ writeClosed[h] /\ Len(inflight[h]) > 0)))
        /\ ~(writePC[h] = "wait_space"
             /\ writeEnteredClosed[h]
             /\ PeerWriteErr(h) = "none"
             /\ ~writeClosed[h]
             /\ ~writeDeadlineExpired[h]
             /\ (HalfUsed(h) >= BufMax)
             /\ writeWatchesPeer[h])
        /\ ~(write2PC[h] = "wait_slot"
             /\ write2EnteredClosed[h]
             /\ PeerWriteErr(h) = "none"
             /\ ~writeClosed[h]
             /\ ~writeDeadlineExpired[h]
             /\ writeBusy[h]
             /\ write2WatchesPeer[h])

PartitionBlackholeIsolation ==
    /\ ~partitionLeak
    /\ ((netMu = "free" /\ halfMu[0] = "free" /\ halfMu[1] = "free" /\ ~netCloseCleaning) =>
        \A h \in DataHalves :
            /\ ((halfBlocked[h] /\ readPC[h] = "waiting" /\ (readClosed[h] \/ localAborted[ReadEnd(h)] \/ readDeadlineExpired[h]))
                => readWoken[h])
            /\ ((halfBlocked[h] /\ writePC[h] = "wait_space" /\ (writeClosed[h] \/ finQueued[h] \/ localAborted[WriteEnd(h)] \/ writeDeadlineExpired[h]))
                => writeWoken[h])
            /\ ((halfBlocked[h] /\ write2PC[h] = "wait_slot" /\ (writeClosed[h] \/ finQueued[h] \/ localAborted[WriteEnd(h)] \/ writeDeadlineExpired[h]))
                => write2Woken[h]))

LocksFreeAndNotMidClose ==
    /\ netMu = "free"
    /\ halfMu[0] = "free"
    /\ halfMu[1] = "free"
    /\ partPC = "idle"
    /\ ~netCloseCleaning

ReaderActionable(h) ==
    \/ readClosed[h]
    \/ localAborted[ReadEnd(h)]
    \/ readDeadlineExpired[h]
    \/ readSeen[h] # "none"
    \/ (~halfBlocked[h] /\ (writeReset[h] \/ Len(buf[h]) > 0 \/ (writeClosed[h] /\ Len(inflight[h]) = 0)))

Writer1Actionable(h) ==
    \/ writeClosed[h]
    \/ finQueued[h]
    \/ localAborted[WriteEnd(h)]
    \/ PeerWriteErr(h) # "none"
    \/ writeDeadlineExpired[h]
    \/ (HalfUsed(h) < BufMax)

Writer2Actionable(h) ==
    \/ writeClosed[h]
    \/ finQueued[h]
    \/ localAborted[WriteEnd(h)]
    \/ PeerWriteErr(h) # "none"
    \/ writeDeadlineExpired[h]
    \/ ~writeBusy[h]

DialActionable ==
    \/ netClosed
    \/ (~netPartition[0] /\ ~netPartition[1])

\* The last arm needs a parked dial to wait on the channels of its current path:
\* the share while a rule blocks the path, and the listener while it is open.
PendingDialActionable ==
    \/ netClosed
    \/ DialEnded
    \/ (lnClosed /\ ~PathBlocked)
    \/ dialWaitBlocked # PathBlocked

AcceptActionable ==
    \/ netClosed
    \/ lnClosed
    \/ (dialPC = "wait_accept" /\ ~PathBlocked /\ ~DialEnded)

NoStrandedWaiterAfterHealOrClose ==
    LocksFreeAndNotMidClose =>
        /\ \A h \in DataHalves :
            /\ ((readPC[h] = "waiting" /\ ReaderActionable(h)) => readWoken[h])
            /\ ((writePC[h] = "wait_space" /\ Writer1Actionable(h)) => writeWoken[h])
            /\ ((write2PC[h] = "wait_slot" /\ Writer2Actionable(h)) => write2Woken[h])
        /\ ((dialPC = "wait_part" /\ DialActionable) => dialWoken)
        /\ ((dialPC = "wait_accept" /\ PendingDialActionable) => dialWoken)
        /\ ((acceptPC = "parked" /\ AcceptActionable) => acceptWoken)

HalfCloseAndResetSemantics ==
    /\ ~readSemViolation
    /\ CoreWriteTwoPhaseReserved
    /\ CoreBlockingFreezeAndRebase
    /\ CoreAbortLocalKeepsPeerOpen
    /\ (LocksFreeAndNotMidClose =>
        \A h \in Halves :
            /\ (~EnableInflight => HalfUsed(h) <= BufMax)
            /\ ((writeReset[h] \/ readReset[h] \/ readClosed[h]) => (Len(buf[h]) = 0 /\ Len(inflight[h]) = 0))
            /\ (~halfBlocked[Rev(h)] => ~peerResetPending[h])
            /\ ((localAborted[WriteEnd(h)] /\ ~writeClosed[h]) => (~finQueued[h] /\ Len(inflight[h]) = 0))
            /\ ~(writeClosed[h] /\ finQueued[h])
            /\ DiscardTotal(deadBytes[h]) = hiddenDiscarded[h]
            /\ ((readClosed[h] /\ writeClosed[h]) => deadBytes[h] = NoDiscard)
            /\ ((~halfBlocked[h] /\ ~halfRevBlocked[h] /\ ~peerResetPending[h] /\ ~readReset[h]) => deadBytes[h] = NoDiscard)
            /\ (\A i \in 1..Len(delivered[h]) : delivered[h][i] = i))

\* After Read or Write returned a peer signal, a later partition cannot hide it.
\* An RST returned by one of them also ends the other half of the endpoint.
ObservedSignalPersists ==
    /\ ~signalLost
    /\ \A h \in DataHalves :
        /\ ((readSeen[h] = "reset" /\ readPC[h] # "note_reset" /\ ~writeClosed[Rev(h)])
            => writeSeen[Rev(h)] = "reset")
        /\ ((writeSeen[h] = "reset" /\ writePC[h] # "note_reset" /\ write2PC[h] # "note_reset"
                /\ ~readClosed[Rev(h)])
            => readSeen[Rev(h)] = "reset")

\* Accept never returns a connection whose dial already failed.
AcceptClaimsLiveDial == dialPC # "misclaimed"

OnAcceptHookOutsideNetMu ==
    /\ (acceptPC = "in_hook" => netMu # "accept_hook")
    /\ ((LocksFreeAndNotMidClose /\ netClosed /\ acceptPC = "in_hook")
        => AllFourHalvesClosed)

NoPendingTracker ==
    /\ ~pendingTrackerFire
    /\ ~closeHoldHalf[0]
    /\ ~closeHoldHalf[1]
    /\ dualPC["srv"] # "fire_tracker_holding_halves"
    /\ dualPC["cli"] # "fire_tracker_holding_halves"

StreamRegistryCleanOnTeardown ==
    /\ trackerRem >= 0
    /\ ((LocksFreeAndNotMidClose /\ netClosed) =>
        (~netStreamRegistered /\ ~netClientPortInUse))
    /\ ((LocksFreeAndNotMidClose /\ dialPC = "aborted") =>
        (~netStreamRegistered /\ ~netClientPortInUse))
    /\ ((LocksFreeAndNotMidClose /\ dialPC = "connected" /\ AllFourHalvesClosed /\ NoPendingTracker) =>
        (trackerRem = 0 /\ ~netStreamRegistered /\ ~netClientPortInUse))
====
