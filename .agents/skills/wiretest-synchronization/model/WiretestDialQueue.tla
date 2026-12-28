---- MODULE WiretestDialQueue ----
EXTENDS Naturals, Sequences, FiniteSets, TLC, CodeFacts

CONSTANTS
    Dials,
    Scenarios,
    FaultKinds,
    MaxFaultOps,
    AllowCancel,
    AllowListenerClose,
    AllowNetClose

VARIABLES
    scenario,
    netMu,
    netClosed,
    closeCancelCalled,
    lnOpen,
    lnPending,
    blockedDials,
    refusedDials,
    refused,
    faultOps,
    dialPC,
    lnRef,
    blocked,
    blockedByPart,
    closeErr,
    ctxState,
    claimed,
    part,
    isolated,
    hold,
    reachedPending,
    enteredBlockedWithLn,
    expectedLnTimeout,
    sawRefusedOnUnblock,
    netPart,
    netHeld,
    lnPart,
    lnHeld,
    expectedNetPart,
    expectedNetHeld,
    expectedLnPart,
    expectedLnHeld,
    fifoViolation,
    claimedInvalid,
    hsDelayDone,
    hsShareExpired,
    hsBlockedLnSpin,
    resPC,
    resAfterFuncRegistered,
    resAfterFuncRunning,
    resDoneClosed,
    resLookupCancelled,
    resSawCloseBeforePostCheck,
    resErr

netVars == <<scenario, netMu, netClosed, closeCancelCalled>>
queueVars == <<lnOpen, lnPending, blockedDials, refusedDials, refused, faultOps>>
dialVars == <<
    dialPC, lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
    part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
    sawRefusedOnUnblock
>>
statVars == <<
    netPart, netHeld, lnPart, lnHeld,
    expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
    fifoViolation, claimedInvalid,
    hsDelayDone, hsShareExpired, hsBlockedLnSpin
>>
resVars == <<
    resPC, resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed,
    resLookupCancelled, resSawCloseBeforePostCheck, resErr
>>

vars == <<
    scenario, netMu, netClosed, closeCancelCalled,
    lnOpen, lnPending, blockedDials, refusedDials, refused, faultOps,
    dialPC, lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
    part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
    sawRefusedOnUnblock,
    netPart, netHeld, lnPart, lnHeld,
    expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
    fifoViolation, claimedInvalid,
    hsDelayDone, hsShareExpired, hsBlockedLnSpin,
    resPC, resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed,
    resLookupCancelled, resSawCloseBeforePostCheck, resErr
>>

RECURSIVE SeqRemove(_, _)
SeqRemove(s, x) ==
    IF Len(s) = 0
    THEN << >>
    ELSE IF Head(s) = x
         THEN Tail(s)
         ELSE << Head(s) >> \o SeqRemove(Tail(s), x)

SeqDeleteAt(s, i) ==
    SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))

InSeq(s, x) == \E i \in 1..Len(s) : s[i] = x

PendingSet == {lnPending[i] : i \in 1..Len(lnPending)}

IsPartitionedWith(p, iso, d) == p[d] \/ iso[d]
IsBlockedWith(p, iso, h, d) == IsPartitionedWith(p, iso, d) \/ h[d]

IsPartitioned(d) == IsPartitionedWith(part, isolated, d)
IsBlocked(d) == IsBlockedWith(part, isolated, hold, d)

Ended(d) == closeErr[d] # "none" \/ ctxState[d] # "active"

Eligible(d) == ~Ended(d) /\ ~IsBlocked(d)

IsDialScenario == scenario \in {"dial_queue", "handshake"}
InScenarioDials(d) == IF scenario = "handshake" THEN d = "d1" ELSE TRUE

Init ==
    /\ scenario \in Scenarios
    /\ netMu = "free"
    /\ netClosed = FALSE
    /\ closeCancelCalled = FALSE
    /\ lnOpen = TRUE
    /\ lnPending = << >>
    /\ blockedDials = {}
    /\ refusedDials = {}
    /\ refused = FALSE
    /\ faultOps = 0
    /\ dialPC = [d \in Dials |-> "idle"]
    /\ lnRef = [d \in Dials |-> "none"]
    /\ blocked = [d \in Dials |-> FALSE]
    /\ blockedByPart = [d \in Dials |-> FALSE]
    /\ closeErr = [d \in Dials |-> "none"]
    /\ ctxState = [d \in Dials |-> "active"]
    /\ claimed = [d \in Dials |-> FALSE]
    /\ part = [d \in Dials |-> FALSE]
    /\ isolated = [d \in Dials |-> FALSE]
    /\ hold = [d \in Dials |-> FALSE]
    /\ reachedPending = [d \in Dials |-> FALSE]
    /\ enteredBlockedWithLn = [d \in Dials |-> FALSE]
    /\ expectedLnTimeout = [d \in Dials |-> FALSE]
    /\ sawRefusedOnUnblock = [d \in Dials |-> FALSE]
    /\ netPart = 0
    /\ netHeld = 0
    /\ lnPart = 0
    /\ lnHeld = 0
    /\ expectedNetPart = 0
    /\ expectedNetHeld = 0
    /\ expectedLnPart = 0
    /\ expectedLnHeld = 0
    /\ fifoViolation = FALSE
    /\ claimedInvalid = FALSE
    /\ hsDelayDone = FALSE
    /\ hsShareExpired = FALSE
    /\ hsBlockedLnSpin = FALSE
    /\ resPC = "idle"
    /\ resAfterFuncRegistered = FALSE
    /\ resAfterFuncRunning = FALSE
    /\ resDoneClosed = FALSE
    /\ resLookupCancelled = FALSE
    /\ resSawCloseBeforePostCheck = FALSE
    /\ resErr = "none"

\* Apply syncActiveStreamsLocked + syncPendingDialsLocked + refusePendingDialsLocked
\* + refusedDials.refuseLocked after changing part/isolated/hold/refused.
SyncFaults(newPart, newIso, newHold, newRefused) ==
    LET tracked == blockedDials \cup PendingSet \cup refusedDials
        newBlocked == [d \in Dials |->
            IF d \in tracked /\ ~Ended(d)
            THEN IsBlockedWith(newPart, newIso, newHold, d)
            ELSE blocked[d]]
        newBlockedByPart == [d \in Dials |->
            IF d \in tracked /\ ~Ended(d)
            THEN IsPartitionedWith(newPart, newIso, d)
            ELSE blockedByPart[d]]
    IN /\ part' = newPart
       /\ isolated' = newIso
       /\ hold' = newHold
       /\ refused' = newRefused
       /\ blocked' = newBlocked
       /\ blockedByPart' = newBlockedByPart
       /\ sawRefusedOnUnblock' = [d \in Dials |->
            sawRefusedOnUnblock[d] \/ (d \in (blockedDials \cup PendingSet) /\ ~Ended(d) /\ ~newBlocked[d] /\ newRefused)]
       /\ closeErr' = [d \in Dials |->
            IF (d \in refusedDials /\ ~Ended(d) /\ ~newBlocked[d])
               \/ (d \in PendingSet /\ newRefused /\ ~Ended(d) /\ ~newBlocked[d])
               \/ (RefuseClearsUnblockedDialsUnderLock /\ d \in blockedDials /\ newRefused /\ ~Ended(d) /\ ~newBlocked[d])
            THEN "refused"
            ELSE closeErr[d]]
       /\ refusedDials' = {d \in refusedDials : ~Ended(d) /\ newBlocked[d]}

\* ---- Fault rules (SetPartition, Isolate, Rejoin, Hold, Release, Heal, RefuseDials, AllowDials) ----

NetSetPartition(d, val) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "partition" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ part[d] # val
    /\ faultOps' = faultOps + 1
    /\ SyncFaults([part EXCEPT ![d] = val], isolated, hold, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetIsolate(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "isolate" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ ~isolated[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, [isolated EXCEPT ![d] = TRUE], hold, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRejoin(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "isolate" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ isolated[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, [isolated EXCEPT ![d] = FALSE], hold, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetHold(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "hold" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ ~hold[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, [hold EXCEPT ![d] = TRUE], refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRelease(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "hold" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ hold[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, [hold EXCEPT ![d] = FALSE], refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetHeal(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ ("partition" \in FaultKinds \/ "isolate" \in FaultKinds)
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ (part[d] \/ isolated[d])
    /\ faultOps' = faultOps + 1
    /\ SyncFaults([part EXCEPT ![d] = FALSE], [isolated EXCEPT ![d] = FALSE], hold, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRefuse ==
    /\ IsDialScenario
    /\ "refuse" \in FaultKinds
    /\ ~netClosed
    /\ ~refused
    /\ SyncFaults(part, isolated, hold, TRUE)
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials, faultOps,
            dialPC, lnRef, ctxState, claimed, reachedPending, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetAllow ==
    /\ IsDialScenario
    /\ "refuse" \in FaultKinds
    /\ ~netClosed
    /\ refused
    /\ refused' = FALSE
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, blockedDials, refusedDials, faultOps,
            dialVars, statVars, resVars
       >>

\* ---- Multi-dial TCP lifecycle ----

DialStart(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ ~netClosed
    /\ dialPC[d] = "idle"
    /\ IF IsBlocked(d)
       THEN /\ dialPC' = [dialPC EXCEPT ![d] = "blocked_wait"]
            /\ lnRef' = [lnRef EXCEPT ![d] = IF lnOpen THEN "ln" ELSE "none"]
            /\ blocked' = [blocked EXCEPT ![d] = TRUE]
            /\ blockedByPart' = [blockedByPart EXCEPT ![d] = IsPartitioned(d)]
            /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = lnOpen]
            /\ blockedDials' = blockedDials \cup {d}
            /\ UNCHANGED <<lnPending, closeErr, reachedPending>>
       ELSE IF ~lnOpen \/ refused
            THEN /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
                 /\ closeErr' = [closeErr EXCEPT ![d] = "refused"]
                 /\ UNCHANGED <<lnPending, blockedDials, lnRef, blocked, blockedByPart, reachedPending, enteredBlockedWithLn>>
            ELSE IF scenario = "handshake" /\ HandshakeWaitsOutsideNetMuAndRespectsBlockers
                 THEN /\ dialPC' = [dialPC EXCEPT ![d] = "handshake_wait"]
                      /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                      /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                      /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                      /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = TRUE]
                      /\ blockedDials' = blockedDials \cup {d}
                      /\ UNCHANGED <<lnPending, closeErr, reachedPending>>
                 ELSE /\ dialPC' = [dialPC EXCEPT ![d] = "queued"]
                      /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                      /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                      /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                      /\ reachedPending' = [reachedPending EXCEPT ![d] = TRUE]
                      /\ lnPending' = Append(lnPending, d)
                      /\ UNCHANGED <<blockedDials, closeErr, enteredBlockedWithLn>>
    /\ UNCHANGED <<
            netVars, lnOpen, refusedDials, refused, faultOps,
            ctxState, claimed, part, isolated, hold, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Blocked dial wakes on heal/release when path is open and dial has not ended.
DialBlockedResume(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] = "blocked_wait"
    /\ ~Ended(d)
    /\ ~IsBlocked(d)
    /\ IF ~lnOpen \/ refused
       THEN /\ blockedDials' = blockedDials \ {d}
            /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
            /\ closeErr' = [closeErr EXCEPT ![d] = "refused"]
            /\ UNCHANGED <<lnPending, lnRef, blocked, blockedByPart, reachedPending, enteredBlockedWithLn>>
       ELSE IF scenario = "handshake" /\ HandshakeWaitsOutsideNetMuAndRespectsBlockers
            THEN /\ dialPC' = [dialPC EXCEPT ![d] = "handshake_wait"]
                 /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                 /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                 /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                 /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = TRUE]
                 /\ UNCHANGED <<blockedDials, lnPending, closeErr, reachedPending>>
            ELSE /\ blockedDials' = blockedDials \ {d}
                 /\ dialPC' = [dialPC EXCEPT ![d] = "queued"]
                 /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                 /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                 /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                 /\ reachedPending' = [reachedPending EXCEPT ![d] = TRUE]
                 /\ lnPending' = Append(lnPending, d)
                 /\ UNCHANGED <<closeErr, enteredBlockedWithLn>>
    /\ UNCHANGED <<
            netVars, lnOpen, refusedDials, refused, faultOps,
            ctxState, claimed, part, isolated, hold, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Blocked or handshaking dial exits its wait loop after ctx end or Net.Close.
DialBlockedExit(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait"}
    /\ Ended(d)
    /\ blockedDials' = blockedDials \ {d}
    /\ dialPC' = [dialPC EXCEPT ![d] = "failing"]
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, refusedDials, refused, faultOps,
            lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Handshake timer fires inside waitHandshakeDelayLocked without pausing while blocked.
HandshakeTimerFire ==
    /\ scenario = "handshake"
    /\ dialPC["d1"] = "handshake_wait"
    /\ ~hsDelayDone
    /\ ~Ended("d1")
    /\ hsDelayDone' = TRUE
    /\ UNCHANGED <<
            netVars, queueVars, dialVars,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Open handshake finishes, refuses on listener close or RefuseDials, or queues on ln.pending.
HandshakeResume ==
    /\ scenario = "handshake"
    /\ dialPC["d1"] = "handshake_wait"
    /\ ~Ended("d1")
    /\ ~blocked["d1"]
    /\ (~lnOpen \/ refused \/ hsDelayDone)
    /\ blockedDials' = blockedDials \ {"d1"}
    /\ IF ~lnOpen \/ refused
       THEN /\ dialPC' = [dialPC EXCEPT !["d1"] = "done"]
            /\ closeErr' = [closeErr EXCEPT !["d1"] = "refused"]
            /\ UNCHANGED <<lnPending, lnRef, reachedPending>>
       ELSE /\ dialPC' = [dialPC EXCEPT !["d1"] = "queued"]
            /\ lnRef' = [lnRef EXCEPT !["d1"] = "ln"]
            /\ reachedPending' = [reachedPending EXCEPT !["d1"] = TRUE]
            /\ lnPending' = Append(lnPending, "d1")
            /\ UNCHANGED closeErr
    /\ UNCHANGED <<
            netVars, lnOpen, refusedDials, refused, faultOps,
            blocked, blockedByPart, ctxState, claimed, part, isolated, hold,
            enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Watching lnClosed while blocked on a closed listener causes a synctest busy-spin.
HandshakeObserveClosedLnWhileBlocked ==
    /\ scenario = "handshake"
    /\ dialPC["d1"] = "handshake_wait"
    /\ ~Ended("d1")
    /\ blocked["d1"]
    /\ ~lnOpen
    /\ ~HandshakeBlockedIgnoresClosedListener
    /\ hsBlockedLnSpin' = TRUE
    /\ UNCHANGED <<
            netVars, queueVars, dialVars,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, hsDelayDone, hsShareExpired,
            resVars
       >>

\* Partial deadline (blockedCtx.Done) expires while the handshake path is open.
HandshakeShareTimeout ==
    /\ scenario = "handshake"
    /\ dialPC["d1"] = "handshake_wait"
    /\ ~Ended("d1")
    /\ ~blocked["d1"]
    /\ blockedDials' = blockedDials \ {"d1"}
    /\ dialPC' = [dialPC EXCEPT !["d1"] = "failing"]
    /\ hsShareExpired' = TRUE
    /\ expectedLnTimeout' = [expectedLnTimeout EXCEPT !["d1"] = FALSE]
    /\ UNCHANGED <<
            netVars, lnOpen, lnPending, refusedDials, refused, faultOps,
            lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, hsDelayDone, hsBlockedLnSpin,
            resVars
       >>

\* Queued dial exits its offer loop after ctx end, refusal, or Net.Close.
DialQueuedExit(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] = "queued"
    /\ ~claimed[d]
    /\ Ended(d)
    /\ lnPending' = SeqRemove(lnPending, d)
    /\ refusedDials' = refusedDials \ {d}
    /\ dialPC' = [dialPC EXCEPT ![d] = "failing"]
    /\ UNCHANGED <<
            netVars, lnOpen, blockedDials, refused, faultOps,
            lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Context deadline expires for a dial waiting in blocked_wait, handshake_wait, or queued.
DialTimeout(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait", "queued"}
    /\ ~Ended(d)
    /\ ~claimed[d]
    /\ ctxState' = [ctxState EXCEPT ![d] = "timeout"]
    /\ expectedLnTimeout' = [expectedLnTimeout EXCEPT ![d] =
            IF blocked[d]
            THEN (reachedPending[d] \/ (enteredBlockedWithLn[d] /\ lnOpen))
            ELSE FALSE]
    /\ UNCHANGED <<
            netVars, queueVars,
            dialPC, lnRef, blocked, blockedByPart, closeErr, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Context cancels for a dial waiting in blocked_wait, handshake_wait, or queued (does NOT count as timeout).
DialCancel(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ AllowCancel
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait", "queued"}
    /\ ~Ended(d)
    /\ ~claimed[d]
    /\ ctxState' = [ctxState EXCEPT ![d] = "cancel"]
    /\ UNCHANGED <<
            netVars, queueVars,
            dialPC, lnRef, blocked, blockedByPart, closeErr, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* (*Net).dialFailure records blocked timeouts in n.streamStats and ln.stats.
DialFinishFailure(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] = "failing"
    /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
    /\ IF closeErr[d] = "none" /\ ctxState[d] = "timeout" /\ blocked[d]
       THEN /\ IF blockedByPart[d]
               THEN /\ expectedNetPart' = expectedNetPart + 1
                    /\ expectedNetHeld' = expectedNetHeld
                    /\ expectedLnPart' = IF expectedLnTimeout[d] THEN expectedLnPart + 1 ELSE expectedLnPart
                    /\ expectedLnHeld' = expectedLnHeld
                    /\ IF BlockedTimeoutAttributesNetAndListener
                       THEN /\ netPart' = netPart + 1
                            /\ netHeld' = netHeld
                            /\ lnPart' = IF lnRef[d] = "ln" THEN lnPart + 1 ELSE lnPart
                            /\ lnHeld' = lnHeld
                       ELSE UNCHANGED <<netPart, netHeld, lnPart, lnHeld>>
               ELSE /\ expectedNetPart' = expectedNetPart
                    /\ expectedNetHeld' = expectedNetHeld + 1
                    /\ expectedLnPart' = expectedLnPart
                    /\ expectedLnHeld' = IF expectedLnTimeout[d] THEN expectedLnHeld + 1 ELSE expectedLnHeld
                    /\ IF BlockedTimeoutAttributesNetAndListener
                       THEN /\ netPart' = netPart
                            /\ netHeld' = netHeld + 1
                            /\ lnPart' = lnPart
                            /\ lnHeld' = IF lnRef[d] = "ln" THEN lnHeld + 1 ELSE lnHeld
                       ELSE UNCHANGED <<netPart, netHeld, lnPart, lnHeld>>
       ELSE UNCHANGED <<netPart, netHeld, lnPart, lnHeld, expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld>>
    /\ UNCHANGED <<
            netVars, queueVars,
            lnRef, blocked, blockedByPart, closeErr, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            fifoViolation, claimedInvalid, hsDelayDone, hsShareExpired, hsBlockedLnSpin, resVars
       >>

\* (*StreamListener).acceptFromNet scans l.pending in FIFO order, skipping
\* ended and blocked dials so earlier blocked/ended dials do not head-of-line
\* block later eligible dials.
AcceptClaim ==
    /\ IsDialScenario
    /\ ~netClosed
    /\ lnOpen
    /\ Len(lnPending) > 0
    /\ IF AcceptIteratesPendingInFIFOOrder
       THEN /\ \E i \in 1..Len(lnPending) : Eligible(lnPending[i])
            /\ LET i == CHOOSE k \in 1..Len(lnPending) :
                            Eligible(lnPending[k]) /\ \A j \in 1..(k - 1) : ~Eligible(lnPending[j])
                   d == lnPending[i]
               IN /\ lnPending' = SeqDeleteAt(lnPending, i)
                  /\ claimed' = [claimed EXCEPT ![d] = TRUE]
                  /\ dialPC' = [dialPC EXCEPT ![d] = "accepted"]
                  /\ UNCHANGED <<fifoViolation, claimedInvalid>>
       ELSE \E i \in 1..Len(lnPending) :
                LET d == lnPending[i]
                IN /\ lnPending' = SeqDeleteAt(lnPending, i)
                   /\ claimed' = [claimed EXCEPT ![d] = TRUE]
                   /\ dialPC' = [dialPC EXCEPT ![d] = "accepted"]
                   /\ fifoViolation' = (fifoViolation \/ \E j \in 1..(i - 1) : Eligible(lnPending[j]))
                   /\ claimedInvalid' = (claimedInvalid \/ ~Eligible(d))
    /\ UNCHANGED <<
            netVars, lnOpen, blockedDials, refusedDials, refused, faultOps,
            lnRef, blocked, blockedByPart, closeErr, ctxState,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* (*Net).unregisterListenerLocked refuses open queued dials, moves blocked
\* queued dials to n.refusedDials, clears ln.pending, and clears bd.ln for live
\* blockedDials targeting ln.
ListenerClose ==
    /\ IsDialScenario
    /\ AllowListenerClose
    /\ ~netClosed
    /\ lnOpen
    /\ lnOpen' = FALSE
    /\ LET pendingDials == PendingSet
       IN /\ closeErr' = [d \in Dials |->
                IF (d \in pendingDials /\ ~Ended(d) /\ ~blocked[d])
                   \/ (scenario = "handshake" /\ d \in blockedDials /\ dialPC[d] = "handshake_wait" /\ ~Ended(d) /\ ~blocked[d])
                THEN "refused"
                ELSE closeErr[d]]
          /\ refusedDials' = IF UnregisterClearsBlockedDialListenerAndRetainsRefused
                             THEN refusedDials \cup {d \in pendingDials : ~Ended(d) /\ blocked[d]}
                             ELSE refusedDials
          /\ lnPending' = << >>
          /\ lnRef' = [d \in Dials |->
                IF UnregisterClearsBlockedDialListenerAndRetainsRefused /\ d \in blockedDials /\ lnRef[d] = "ln" /\ ~Ended(d)
                THEN "none"
                ELSE lnRef[d]]
    /\ UNCHANGED <<
            netVars, blockedDials, refused, faultOps,
            dialPC, blocked, blockedByPart, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* ---- resolveDialTargets actor interacting with (*Net).Close ----

ResolveStart ==
    /\ scenario = "resolve"
    /\ resPC = "idle"
    /\ ~netClosed
    /\ resPC' = "after_func"
    /\ UNCHANGED <<
            netVars, queueVars, dialVars, statVars,
            resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed,
            resLookupCancelled, resSawCloseBeforePostCheck, resErr
       >>

ResolveRegisterAfterFunc ==
    /\ scenario = "resolve"
    /\ resPC = "after_func"
    /\ resPC' = "lookup"
    /\ resAfterFuncRegistered' = TRUE
    /\ resAfterFuncRunning' = closeCancelCalled
    /\ UNCHANGED <<
            netVars, queueVars, dialVars, statVars,
            resDoneClosed, resLookupCancelled, resSawCloseBeforePostCheck, resErr
       >>

AfterFuncComplete ==
    /\ scenario = "resolve"
    /\ resAfterFuncRunning
    /\ resAfterFuncRunning' = FALSE
    /\ resLookupCancelled' = TRUE
    /\ resDoneClosed' = TRUE
    /\ UNCHANGED <<
            netVars, queueVars, dialVars, statVars,
            resPC, resAfterFuncRegistered, resSawCloseBeforePostCheck, resErr
       >>

ResolveLookupFinish(outcome) ==
    /\ scenario = "resolve"
    /\ outcome \in {"ok", "err"}
    /\ resPC = "lookup"
    /\ (outcome = "ok" => ~resLookupCancelled)
    /\ resSawCloseBeforePostCheck' = (netClosed /\ closeCancelCalled)
    /\ resErr' =
        IF outcome = "ok"
        THEN IF ResolveCancelsOnNetCloseAndDrainsAfterFunc /\ closeCancelCalled
             THEN "closed"
             ELSE "ok"
        ELSE IF closeCancelCalled
             THEN "closed"
             ELSE "err"
    /\ resPC' = "drain_done"
    /\ UNCHANGED <<
            netVars, queueVars, dialVars, statVars,
            resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed, resLookupCancelled
       >>

\* Weakly fair lookup return once AfterFunc has cancelled lookupCtx.
ResolveLookupFinishCancelled ==
    /\ resLookupCancelled
    /\ ResolveLookupFinish("err")

ResolveDrainDone ==
    /\ scenario = "resolve"
    /\ resPC = "drain_done"
    /\ IF ~resAfterFuncRegistered
       THEN /\ resPC' = "done"
            /\ UNCHANGED resAfterFuncRegistered
       ELSE IF ~resAfterFuncRunning /\ ~resDoneClosed
            THEN \* stop() returned true and prevented callback execution.
                 /\ resAfterFuncRegistered' = FALSE
                 /\ resPC' = "done"
            ELSE IF resDoneClosed
                 THEN \* stop() returned false; <-done observed callback completion.
                      /\ resPC' = "done"
                      /\ UNCHANGED resAfterFuncRegistered
                 ELSE \* Callback is still running: must wait on <-done unless AST fact is broken.
                      /\ ~ResolveCancelsOnNetCloseAndDrainsAfterFunc
                      /\ resPC' = "done"
                      /\ UNCHANGED resAfterFuncRegistered
    /\ UNCHANGED <<
            netVars, queueVars, dialVars, statVars,
            resAfterFuncRunning, resDoneClosed, resLookupCancelled, resSawCloseBeforePostCheck, resErr
       >>

\* ---- (*Net).Close (Phase 1 under Net.mu, Phase 2 calls n.closeCancel outside Net.mu) ----

NetCloseBegin ==
    /\ AllowNetClose
    /\ ~netClosed
    /\ netClosed' = TRUE
    /\ lnOpen' = FALSE
    /\ LET allOpen == PendingSet \cup blockedDials \cup refusedDials
       IN closeErr' = [d \in Dials |->
            IF d \in allOpen /\ ~Ended(d)
            THEN "closed"
            ELSE closeErr[d]]
    /\ lnPending' = << >>
    /\ blockedDials' = {}
    /\ refusedDials' = {}
    /\ refused' = FALSE
    /\ UNCHANGED <<
            scenario, netMu, closeCancelCalled, faultOps,
            dialPC, lnRef, blocked, blockedByPart, ctxState, claimed,
            part, isolated, hold, reachedPending, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

NetCloseCancel ==
    /\ netClosed
    /\ ~closeCancelCalled
    /\ closeCancelCalled' = TRUE
    /\ resAfterFuncRunning' =
        IF scenario = "resolve" /\ resAfterFuncRegistered /\ ~resAfterFuncRunning /\ ~resDoneClosed
        THEN TRUE
        ELSE resAfterFuncRunning
    /\ UNCHANGED <<
            scenario, netMu, netClosed, queueVars, dialVars, statVars,
            resPC, resAfterFuncRegistered, resDoneClosed, resLookupCancelled, resSawCloseBeforePostCheck, resErr
       >>

AllQuiescent ==
    /\ (netClosed => closeCancelCalled)
    /\ (scenario = "dial_queue" =>
            /\ \A d \in Dials : (dialPC[d] \in {"accepted", "done"} \/ (netClosed /\ dialPC[d] = "idle"))
            /\ Len(lnPending) = 0
            /\ blockedDials = {}
            /\ refusedDials = {})
    /\ (scenario = "handshake" =>
            /\ (dialPC["d1"] \in {"accepted", "done"} \/ (netClosed /\ dialPC["d1"] = "idle"))
            /\ Len(lnPending) = 0
            /\ blockedDials = {}
            /\ refusedDials = {})
    /\ (scenario = "resolve" =>
            /\ (resPC = "done" \/ (netClosed /\ resPC = "idle"))
            /\ ~resAfterFuncRunning)

Done ==
    /\ AllQuiescent
    /\ UNCHANGED vars

StepSetPartition == \E d \in Dials, val \in BOOLEAN : NetSetPartition(d, val)
StepIsolate == \E d \in Dials : NetIsolate(d)
StepRejoin == \E d \in Dials : NetRejoin(d)
StepHold == \E d \in Dials : NetHold(d)
StepRelease == \E d \in Dials : NetRelease(d)
StepHeal == \E d \in Dials : NetHeal(d)
StepDialStart == \E d \in Dials : DialStart(d)
StepDialBlockedResume == \E d \in Dials : DialBlockedResume(d)
StepDialBlockedExit == \E d \in Dials : DialBlockedExit(d)
StepDialQueuedExit == \E d \in Dials : DialQueuedExit(d)
StepDialTimeout == \E d \in Dials : DialTimeout(d)
StepDialCancel == \E d \in Dials : DialCancel(d)
StepDialFinishFailure == \E d \in Dials : DialFinishFailure(d)
StepResolveLookupFinish == \E o \in {"ok", "err"} : ResolveLookupFinish(o)

Next ==
    \/ StepSetPartition
    \/ StepIsolate
    \/ StepRejoin
    \/ StepHold
    \/ StepRelease
    \/ StepHeal
    \/ NetRefuse
    \/ NetAllow
    \/ StepDialStart
    \/ StepDialBlockedResume
    \/ StepDialBlockedExit
    \/ HandshakeTimerFire
    \/ HandshakeResume
    \/ HandshakeObserveClosedLnWhileBlocked
    \/ HandshakeShareTimeout
    \/ StepDialQueuedExit
    \/ StepDialTimeout
    \/ StepDialCancel
    \/ StepDialFinishFailure
    \/ AcceptClaim
    \/ ListenerClose
    \/ ResolveStart
    \/ ResolveRegisterAfterFunc
    \/ AfterFuncComplete
    \/ StepResolveLookupFinish
    \/ ResolveDrainDone
    \/ NetCloseBegin
    \/ NetCloseCancel
    \/ Done

\* Weak fairness guarantees that once Net.Close runs while resolveDialTargets is
\* active, closeCancel fires, AfterFunc cancels lookupCtx and closes done, the
\* cancelled lookup returns, and the defer drains done.
DialQueueSpec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(NetCloseCancel)
    /\ WF_vars(ResolveRegisterAfterFunc)
    /\ WF_vars(AfterFuncComplete)
    /\ WF_vars(ResolveLookupFinishCancelled)
    /\ WF_vars(ResolveDrainDone)

PendingFIFOAndNoHOLBlocking ==
    /\ ~fifoViolation
    /\ ~claimedInvalid

MultiDialBlockedTimeoutAccounting ==
    /\ (lnOpen => (netPart = lnPart /\ netHeld = lnHeld))
    /\ netPart >= lnPart
    /\ netHeld >= lnHeld
    /\ netPart = expectedNetPart
    /\ netHeld = expectedNetHeld
    /\ lnPart = expectedLnPart
    /\ lnHeld = expectedLnHeld

ResolveCancellationAndNoLeak ==
    /\ (resPC = "lookup" => netMu = "free")
    /\ ((resPC \in {"drain_done", "done"} /\ resSawCloseBeforePostCheck) => resErr # "ok")
    /\ (resPC = "done" => ~resAfterFuncRunning)

RefusedUnblockedDialNeverSucceeds ==
    \A d \in Dials :
        /\ (sawRefusedOnUnblock[d] => (dialPC[d] # "accepted" /\ closeErr[d] = "refused"))
        /\ ((refused /\ d \in PendingSet /\ ~Ended(d)) => blocked[d])

HandshakeRespectsTimerAndBlockers ==
    scenario = "handshake" =>
        /\ (dialPC["d1"] \in {"queued", "accepted"} => hsDelayDone)
        /\ ~hsBlockedLnSpin
        /\ (hsShareExpired => (dialPC["d1"] \in {"failing", "done"} /\ ~blocked["d1"] /\ closeErr["d1"] = "none" /\ ~expectedLnTimeout["d1"]))

ResolveEventuallyExitsOnClose ==
    (resPC \in {"after_func", "lookup", "drain_done"} /\ netClosed) ~> (resPC = "done")
====
