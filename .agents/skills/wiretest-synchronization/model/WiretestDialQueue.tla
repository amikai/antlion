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

Hosts == {"cli", "srv"}

VARIABLES
    scenario,
    netMu,
    netClosed,
    closeCancelCalled,
    lnOpen,
    lnBacklog,
    lnHandshaking,
    lnPending,
    blockedDials,
    refused,
    faultOps,
    hostPaused,
    hostCrashGen,
    crashOps,
    dialPC,
    dialCrashGen,
    lnRef,
    blocked,
    blockedByPart,
    closeErr,
    ctxState,
    part,
    isolated,
    hold,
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
    backlogOverflow,
    crashViolation,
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
queueVars == <<lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, refused, faultOps, hostPaused, hostCrashGen, crashOps>>
dialVars == <<
    dialPC, dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
    part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout,
    sawRefusedOnUnblock
>>
statVars == <<
    netPart, netHeld, lnPart, lnHeld,
    expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
    fifoViolation, claimedInvalid, backlogOverflow, crashViolation,
    hsDelayDone, hsShareExpired, hsBlockedLnSpin
>>
resVars == <<
    resPC, resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed,
    resLookupCancelled, resSawCloseBeforePostCheck, resErr
>>

vars == <<
    scenario, netMu, netClosed, closeCancelCalled,
    lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, refused, faultOps, hostPaused, hostCrashGen, crashOps,
    dialPC, dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
    part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout,
    sawRefusedOnUnblock,
    netPart, netHeld, lnPart, lnHeld,
    expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
    fifoViolation, claimedInvalid, backlogOverflow, crashViolation,
    hsDelayDone, hsShareExpired, hsBlockedLnSpin,
    resPC, resAfterFuncRegistered, resAfterFuncRunning, resDoneClosed,
    resLookupCancelled, resSawCloseBeforePostCheck, resErr
>>

SeqDeleteAt(s, i) ==
    SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))

PendingSet == {lnPending[i] : i \in 1..Len(lnPending)}

IsPartitionedWith(p, iso, paused, d) == p[d] \/ iso[d] \/ paused["cli"] \/ paused["srv"]
IsBlockedWith(p, iso, h, paused, d) == IsPartitionedWith(p, iso, paused, d) \/ h[d]

IsPartitioned(d) == IsPartitionedWith(part, isolated, hostPaused, d)
IsBlocked(d) == IsBlockedWith(part, isolated, hold, hostPaused, d)

Ended(d) == closeErr[d] # "none" \/ ctxState[d] # "active"

IsDialScenario == scenario \in {"dial_queue", "handshake", "backlog_crash"}
InScenarioDials(d) == IF scenario = "handshake" THEN d = "d1" ELSE TRUE
MaxCrashOps == IF scenario = "backlog_crash" THEN 1 ELSE 0
ScenarioBacklog(sc) == IF sc = "backlog_crash" THEN 1 ELSE 2

Init ==
    /\ scenario \in Scenarios
    /\ netMu = "free"
    /\ netClosed = FALSE
    /\ closeCancelCalled = FALSE
    /\ lnOpen = TRUE
    /\ lnBacklog = ScenarioBacklog(scenario)
    /\ lnHandshaking = 0
    /\ lnPending = << >>
    /\ blockedDials = {}
    /\ refused = FALSE
    /\ faultOps = 0
    /\ hostPaused = [h \in Hosts |-> FALSE]
    /\ hostCrashGen = [h \in Hosts |-> 0]
    /\ crashOps = 0
    /\ dialPC = [d \in Dials |-> "idle"]
    /\ dialCrashGen = [d \in Dials |-> 0]
    /\ lnRef = [d \in Dials |-> "none"]
    /\ blocked = [d \in Dials |-> FALSE]
    /\ blockedByPart = [d \in Dials |-> FALSE]
    /\ closeErr = [d \in Dials |-> "none"]
    /\ ctxState = [d \in Dials |-> "active"]
    /\ part = [d \in Dials |-> FALSE]
    /\ isolated = [d \in Dials |-> FALSE]
    /\ hold = [d \in Dials |-> FALSE]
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
    /\ backlogOverflow = FALSE
    /\ crashViolation = FALSE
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

\* Apply syncPendingDialsLocked + refusePendingDialsLocked across n.blockedDials.
\* Under D14, ln.pending holds only already-established connections and is not scanned here.
SyncFaults(newPart, newIso, newHold, newPaused, newRefused) ==
    LET newBlocked == [d \in Dials |->
            IF d \in blockedDials /\ ~Ended(d)
            THEN IsBlockedWith(newPart, newIso, newHold, newPaused, d)
            ELSE blocked[d]]
        newBlockedByPart == [d \in Dials |->
            IF d \in blockedDials /\ ~Ended(d)
            THEN IsPartitionedWith(newPart, newIso, newPaused, d)
            ELSE blockedByPart[d]]
    IN /\ part' = newPart
       /\ isolated' = newIso
       /\ hold' = newHold
       /\ hostPaused' = newPaused
       /\ refused' = newRefused
       /\ blocked' = newBlocked
       /\ blockedByPart' = newBlockedByPart
       /\ sawRefusedOnUnblock' = [d \in Dials |->
            sawRefusedOnUnblock[d] \/ (d \in blockedDials /\ ~Ended(d) /\ ~newBlocked[d] /\ newRefused)]
       /\ closeErr' = [d \in Dials |->
            IF RefuseClearsUnblockedDialsUnderLock /\ d \in blockedDials /\ newRefused /\ ~Ended(d) /\ ~newBlocked[d]
            THEN "refused"
            ELSE closeErr[d]]

\* ---- Fault rules (SetPartition, Isolate, Rejoin, Hold, Release, Heal, RefuseDials, AllowDials) ----

NetSetPartition(d, val) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ "partition" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ part[d] # val
    /\ faultOps' = faultOps + 1
    /\ SyncFaults([part EXCEPT ![d] = val], isolated, hold, hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetIsolate(d) ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ InScenarioDials(d)
    /\ "isolate" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ ~isolated[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, [isolated EXCEPT ![d] = TRUE], hold, hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRejoin(d) ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ InScenarioDials(d)
    /\ "isolate" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ isolated[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, [isolated EXCEPT ![d] = FALSE], hold, hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetHold(d) ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ InScenarioDials(d)
    /\ "hold" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ ~hold[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, [hold EXCEPT ![d] = TRUE], hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRelease(d) ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ InScenarioDials(d)
    /\ "hold" \in FaultKinds
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ hold[d]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, [hold EXCEPT ![d] = FALSE], hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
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
    /\ SyncFaults([part EXCEPT ![d] = FALSE], [isolated EXCEPT ![d] = FALSE], hold, hostPaused, refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetRefuse ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ "refuse" \in FaultKinds
    /\ ~netClosed
    /\ ~refused
    /\ SyncFaults(part, isolated, hold, hostPaused, TRUE)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, faultOps, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

NetAllow ==
    /\ scenario \in {"dial_queue", "handshake"}
    /\ "refuse" \in FaultKinds
    /\ ~netClosed
    /\ refused
    /\ refused' = FALSE
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, faultOps, hostPaused, hostCrashGen, crashOps,
            dialVars, statVars, resVars
       >>

\* ---- D15 Host.Pause, Host.Resume, and Host.Crash ----

HostPause(h) ==
    /\ scenario = "backlog_crash"
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ ~hostPaused[h]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, hold, [hostPaused EXCEPT ![h] = TRUE], refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

HostResume(h) ==
    /\ scenario = "backlog_crash"
    /\ ~netClosed
    /\ faultOps < MaxFaultOps
    /\ hostPaused[h]
    /\ faultOps' = faultOps + 1
    /\ SyncFaults(part, isolated, hold, [hostPaused EXCEPT ![h] = FALSE], refused)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, hostCrashGen, crashOps,
            dialPC, dialCrashGen, lnRef, ctxState, enteredBlockedWithLn, expectedLnTimeout,
            statVars, resVars
       >>

\* D15 Host.Crash(cli): clears cli paused, bumps cli crashGen, aborts all cliHost
\* blockedDials with ECONNRESET even while blocked, never writes n.refused.
HostCrashCli ==
    /\ scenario = "backlog_crash"
    /\ ~netClosed
    /\ crashOps < MaxCrashOps
    /\ crashOps' = crashOps + 1
    /\ LET newPaused == [hostPaused EXCEPT !["cli"] = IF D15HostCrashAndPauseSemantics THEN FALSE ELSE hostPaused["cli"]]
           newBlocked == [d \in Dials |->
                IF d \in blockedDials /\ ~Ended(d)
                THEN IsBlockedWith(part, isolated, hold, newPaused, d)
                ELSE blocked[d]]
           newBlockedByPart == [d \in Dials |->
                IF d \in blockedDials /\ ~Ended(d)
                THEN IsPartitionedWith(part, isolated, newPaused, d)
                ELSE blockedByPart[d]]
       IN /\ hostPaused' = newPaused
          /\ hostCrashGen' = [hostCrashGen EXCEPT !["cli"] = @ + 1]
          /\ blocked' = newBlocked
          /\ blockedByPart' = newBlockedByPart
          /\ closeErr' = [d \in Dials |->
                IF d \in blockedDials /\ closeErr[d] = "none"
                THEN IF D15HostCrashAndPauseSemantics THEN "reset" ELSE closeErr[d]
                ELSE closeErr[d]]
          /\ crashViolation' = (crashViolation \/ ~D15HostCrashAndPauseSemantics)
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, blockedDials, refused, faultOps,
            dialPC, dialCrashGen, lnRef, ctxState, part, isolated, hold,
            enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, backlogOverflow,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* D15 Host.Crash(srv): clears srv paused, bumps srv crashGen, closes/unbinds listener,
\* resets established ln.pending backlog with ECONNRESET, syncs active/pending dials,
\* refuses unblocked srvHost blockedDials with ECONNREFUSED, clears pd.ln for blocked dials,
\* and never writes n.refused.
HostCrashSrv ==
    /\ scenario = "backlog_crash"
    /\ ~netClosed
    /\ crashOps < MaxCrashOps
    /\ crashOps' = crashOps + 1
    /\ LET newPaused == [hostPaused EXCEPT !["srv"] = IF D15HostCrashAndPauseSemantics THEN FALSE ELSE hostPaused["srv"]]
           newBlocked == [d \in Dials |->
                IF d \in blockedDials /\ ~Ended(d)
                THEN IsBlockedWith(part, isolated, hold, newPaused, d)
                ELSE blocked[d]]
           newBlockedByPart == [d \in Dials |->
                IF d \in blockedDials /\ ~Ended(d)
                THEN IsPartitionedWith(part, isolated, newPaused, d)
                ELSE blockedByPart[d]]
           pendingDials == PendingSet
       IN /\ hostPaused' = newPaused
          /\ hostCrashGen' = [hostCrashGen EXCEPT !["srv"] = @ + 1]
          /\ lnOpen' = FALSE
          /\ lnPending' = << >>
          /\ blocked' = newBlocked
          /\ blockedByPart' = newBlockedByPart
          /\ dialPC' = [d \in Dials |->
                IF d \in pendingDials THEN "done" ELSE dialPC[d]]
          /\ closeErr' = [d \in Dials |->
                IF d \in pendingDials
                THEN "reset"
                ELSE IF d \in blockedDials /\ ~Ended(d) /\ ~newBlocked[d] /\ D15HostCrashAndPauseSemantics
                     THEN "refused"
                     ELSE closeErr[d]]
          /\ lnRef' = [d \in Dials |->
                IF UnregisterClearsBlockedDialListenerAndRetainsRefused /\ d \in blockedDials /\ lnRef[d] = "ln" /\ ~Ended(d)
                THEN "none"
                ELSE lnRef[d]]
          /\ crashViolation' = (crashViolation \/ ~D15HostCrashAndPauseSemantics)
    /\ UNCHANGED <<
            netVars, lnBacklog, lnHandshaking, blockedDials, refused, faultOps,
            dialCrashGen, ctxState, part, isolated, hold,
            enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, backlogOverflow,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* ---- D14 Multi-dial TCP lifecycle (bounded backlog + unlocked OnHandshake) ----

\* Enter unlocked OnHandshake if backlog capacity allows (len(ln.pending)+ln.handshaking < ln.backlog).
EnterHandshakeHook(d) ==
    IF Len(lnPending) + lnHandshaking >= lnBacklog /\ D14BoundedBacklogAndHandshakeOrder
    THEN /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
         /\ closeErr' = [closeErr EXCEPT ![d] = "refused"]
         /\ UNCHANGED <<lnHandshaking, lnRef, blocked, blockedByPart, backlogOverflow>>
    ELSE /\ dialPC' = [dialPC EXCEPT ![d] = "in_handshake_hook"]
         /\ lnHandshaking' = lnHandshaking + 1
         /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
         /\ blocked' = [blocked EXCEPT ![d] = FALSE]
         /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
         /\ backlogOverflow' = (backlogOverflow \/ (Len(lnPending) + lnHandshaking + 1 > lnBacklog))
         /\ UNCHANGED closeErr

DialStart(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ ~netClosed
    /\ dialPC[d] = "idle"
    /\ dialCrashGen' = [dialCrashGen EXCEPT ![d] = hostCrashGen["cli"]]
    /\ IF IsBlocked(d)
       THEN /\ dialPC' = [dialPC EXCEPT ![d] = "blocked_wait"]
            /\ lnRef' = [lnRef EXCEPT ![d] = IF lnOpen THEN "ln" ELSE "none"]
            /\ blocked' = [blocked EXCEPT ![d] = TRUE]
            /\ blockedByPart' = [blockedByPart EXCEPT ![d] = IsPartitioned(d)]
            /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = lnOpen]
            /\ blockedDials' = blockedDials \cup {d}
            /\ UNCHANGED <<lnHandshaking, closeErr, backlogOverflow>>
       ELSE IF ~lnOpen \/ refused
            THEN /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
                 /\ closeErr' = [closeErr EXCEPT ![d] = "refused"]
                 /\ UNCHANGED <<lnHandshaking, blockedDials, lnRef, blocked, blockedByPart, enteredBlockedWithLn, backlogOverflow>>
            ELSE IF scenario = "handshake" /\ HandshakeWaitsOutsideNetMuAndRespectsBlockers
                 THEN /\ dialPC' = [dialPC EXCEPT ![d] = "handshake_wait"]
                      /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                      /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                      /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                      /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = TRUE]
                      /\ blockedDials' = blockedDials \cup {d}
                      /\ UNCHANGED <<lnHandshaking, closeErr, backlogOverflow>>
                 ELSE /\ EnterHandshakeHook(d)
                      /\ UNCHANGED <<blockedDials, enteredBlockedWithLn>>
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnPending, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            ctxState, part, isolated, hold, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, crashViolation,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Blocked dial wakes on heal/release/resume when path is open and dial has not ended.
DialBlockedResume(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] = "blocked_wait"
    /\ ~Ended(d)
    /\ ~IsBlocked(d)
    /\ IF dialCrashGen[d] # hostCrashGen["cli"]
       THEN /\ blockedDials' = blockedDials \ {d}
            /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
            /\ closeErr' = [closeErr EXCEPT ![d] = "reset"]
            /\ UNCHANGED <<lnHandshaking, lnRef, blocked, blockedByPart, enteredBlockedWithLn, backlogOverflow>>
       ELSE IF ~lnOpen \/ refused
            THEN /\ blockedDials' = blockedDials \ {d}
                 /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
                 /\ closeErr' = [closeErr EXCEPT ![d] = "refused"]
                 /\ UNCHANGED <<lnHandshaking, lnRef, blocked, blockedByPart, enteredBlockedWithLn, backlogOverflow>>
            ELSE IF scenario = "handshake" /\ HandshakeWaitsOutsideNetMuAndRespectsBlockers
                 THEN /\ dialPC' = [dialPC EXCEPT ![d] = "handshake_wait"]
                      /\ lnRef' = [lnRef EXCEPT ![d] = "ln"]
                      /\ blocked' = [blocked EXCEPT ![d] = FALSE]
                      /\ blockedByPart' = [blockedByPart EXCEPT ![d] = FALSE]
                      /\ enteredBlockedWithLn' = [enteredBlockedWithLn EXCEPT ![d] = TRUE]
                      /\ UNCHANGED <<lnHandshaking, blockedDials, closeErr, backlogOverflow>>
                 ELSE /\ blockedDials' = blockedDials \ {d}
                      /\ EnterHandshakeHook(d)
                      /\ UNCHANGED enteredBlockedWithLn
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnPending, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, ctxState, part, isolated, hold, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, crashViolation,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Blocked or handshaking dial exits its wait loop after ctx end, refusal, crash, or Net.Close.
DialBlockedExit(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait"}
    /\ Ended(d)
    /\ blockedDials' = blockedDials \ {d}
    /\ dialPC' = [dialPC EXCEPT ![d] = "failing"]
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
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
            fifoViolation, claimedInvalid, backlogOverflow, crashViolation, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Open handshake finishes, refuses on listener close or RefuseDials, or enters unlocked OnHandshake.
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
            /\ UNCHANGED <<lnHandshaking, lnRef, blocked, blockedByPart, backlogOverflow>>
       ELSE EnterHandshakeHook("d1")
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnPending, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, ctxState, part, isolated, hold,
            enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, crashViolation, hsDelayDone, hsShareExpired, hsBlockedLnSpin,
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
            fifoViolation, claimedInvalid, backlogOverflow, crashViolation, hsDelayDone, hsShareExpired,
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
            netVars, lnOpen, lnBacklog, lnHandshaking, lnPending, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
            part, isolated, hold, enteredBlockedWithLn, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, backlogOverflow, crashViolation, hsDelayDone, hsBlockedLnSpin,
            resVars
       >>

\* Post-handshake re-lock after unlocked OnHandshake: decrements ln.handshaking,
\* re-checks n.closed || ln.closed || pd.ended() || cliCrashed, and either aborts
\* or queues established connection onto ln.pending.
HandshakeHookComplete(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] = "in_handshake_hook"
    /\ lnHandshaking' = lnHandshaking - 1
    /\ LET cliCrashed == dialCrashGen[d] # hostCrashGen["cli"]
       IN IF netClosed \/ ~lnOpen \/ Ended(d) \/ (cliCrashed /\ D15HostCrashAndPauseSemantics)
          THEN /\ dialPC' = [dialPC EXCEPT ![d] = "done"]
               /\ closeErr' = [closeErr EXCEPT ![d] =
                    IF netClosed THEN "closed"
                    ELSE IF cliCrashed THEN "reset"
                    ELSE IF closeErr[d] # "none" THEN closeErr[d]
                    ELSE IF ctxState[d] = "active" THEN "refused"
                    ELSE "none"]
               /\ UNCHANGED <<lnPending, crashViolation>>
          ELSE /\ dialPC' = [dialPC EXCEPT ![d] = "in_backlog"]
               /\ lnPending' = Append(lnPending, d)
               /\ crashViolation' = (crashViolation \/ cliCrashed)
               /\ UNCHANGED closeErr
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, blockedDials, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, lnRef, blocked, blockedByPart, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            fifoViolation, claimedInvalid, backlogOverflow,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* Context deadline expires for a dial waiting in blocked_wait, handshake_wait, or in_handshake_hook.
DialTimeout(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait", "in_handshake_hook"}
    /\ ~Ended(d)
    /\ ctxState' = [ctxState EXCEPT ![d] = "timeout"]
    /\ expectedLnTimeout' = [expectedLnTimeout EXCEPT ![d] =
            IF dialPC[d] \in {"blocked_wait", "handshake_wait"} /\ blocked[d]
            THEN (enteredBlockedWithLn[d] /\ lnOpen)
            ELSE FALSE]
    /\ UNCHANGED <<
            netVars, queueVars,
            dialPC, dialCrashGen, lnRef, blocked, blockedByPart, closeErr,
            part, isolated, hold, enteredBlockedWithLn, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* Context cancels for a dial waiting in blocked_wait, handshake_wait, or in_handshake_hook (does NOT count as timeout).
DialCancel(d) ==
    /\ IsDialScenario
    /\ InScenarioDials(d)
    /\ AllowCancel
    /\ dialPC[d] \in {"blocked_wait", "handshake_wait", "in_handshake_hook"}
    /\ ~Ended(d)
    /\ ctxState' = [ctxState EXCEPT ![d] = "cancel"]
    /\ UNCHANGED <<
            netVars, queueVars,
            dialPC, dialCrashGen, lnRef, blocked, blockedByPart, closeErr,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            statVars, resVars
       >>

\* (*Net).recordTCPBlockedTimeoutLocked records blocked timeouts in n.streamStats and ln.stats.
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
            dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            fifoViolation, claimedInvalid, backlogOverflow, crashViolation,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin, resVars
       >>

\* D14 (*StreamListener).Accept pops l.pending[0] directly in strict FIFO order.
\* Every entry in l.pending is already established.
AcceptClaim ==
    /\ IsDialScenario
    /\ ~netClosed
    /\ lnOpen
    /\ Len(lnPending) > 0
    /\ IF AcceptIteratesPendingInFIFOOrder
       THEN LET d == Head(lnPending)
            IN /\ lnPending' = Tail(lnPending)
               /\ dialPC' = [dialPC EXCEPT ![d] = "accepted"]
               /\ claimedInvalid' = (claimedInvalid \/ dialPC[d] # "in_backlog" \/ Ended(d))
               /\ UNCHANGED fifoViolation
       ELSE \E i \in 1..Len(lnPending) :
                LET d == lnPending[i]
                IN /\ lnPending' = SeqDeleteAt(lnPending, i)
                   /\ dialPC' = [dialPC EXCEPT ![d] = "accepted"]
                   /\ fifoViolation' = (fifoViolation \/ i > 1)
                   /\ claimedInvalid' = (claimedInvalid \/ dialPC[d] # "in_backlog" \/ Ended(d))
    /\ UNCHANGED <<
            netVars, lnOpen, lnBacklog, lnHandshaking, blockedDials, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, lnRef, blocked, blockedByPart, closeErr, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
            netPart, netHeld, lnPart, lnHeld,
            expectedNetPart, expectedNetHeld, expectedLnPart, expectedLnHeld,
            backlogOverflow, crashViolation,
            hsDelayDone, hsShareExpired, hsBlockedLnSpin,
            resVars
       >>

\* D14 (*StreamListener).Close refuses unblocked SYN_PENDING dials with ECONNREFUSED,
\* clears pd.ln for blocked dials targeting ln, and aborts established ln.pending
\* backlog connections with ECONNRESET outside Net.mu.
ListenerClose ==
    /\ IsDialScenario
    /\ AllowListenerClose
    /\ ~netClosed
    /\ lnOpen
    /\ lnOpen' = FALSE
    /\ LET pendingDials == PendingSet
       IN /\ dialPC' = [d \in Dials |->
                IF d \in pendingDials THEN "done" ELSE dialPC[d]]
          /\ closeErr' = [d \in Dials |->
                IF d \in pendingDials
                THEN "reset"
                ELSE IF d \in blockedDials /\ lnRef[d] = "ln" /\ ~Ended(d) /\ ~blocked[d]
                     THEN "refused"
                     ELSE closeErr[d]]
          /\ lnPending' = << >>
          /\ lnRef' = [d \in Dials |->
                IF UnregisterClearsBlockedDialListenerAndRetainsRefused /\ d \in blockedDials /\ lnRef[d] = "ln" /\ ~Ended(d)
                THEN "none"
                ELSE lnRef[d]]
    /\ UNCHANGED <<
            netVars, lnBacklog, lnHandshaking, blockedDials, refused, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, blocked, blockedByPart, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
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
    /\ LET pendingDials == PendingSet
       IN /\ dialPC' = [d \in Dials |->
                IF d \in pendingDials THEN "done" ELSE dialPC[d]]
          /\ closeErr' = [d \in Dials |->
                IF d \in pendingDials
                THEN "closed"
                ELSE IF d \in blockedDials /\ ~Ended(d)
                     THEN "closed"
                     ELSE closeErr[d]]
    /\ lnPending' = << >>
    /\ blockedDials' = {}
    /\ refused' = FALSE
    /\ UNCHANGED <<
            scenario, netMu, closeCancelCalled, lnBacklog, lnHandshaking, faultOps, hostPaused, hostCrashGen, crashOps,
            dialCrashGen, lnRef, blocked, blockedByPart, ctxState,
            part, isolated, hold, enteredBlockedWithLn, expectedLnTimeout, sawRefusedOnUnblock,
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
    /\ (scenario \in {"dial_queue", "backlog_crash"} =>
            /\ \A d \in Dials : (dialPC[d] \in {"accepted", "done"} \/ (netClosed /\ dialPC[d] = "idle"))
            /\ Len(lnPending) = 0
            /\ lnHandshaking = 0
            /\ blockedDials = {})
    /\ (scenario = "handshake" =>
            /\ (dialPC["d1"] \in {"accepted", "done"} \/ (netClosed /\ dialPC["d1"] = "idle"))
            /\ Len(lnPending) = 0
            /\ lnHandshaking = 0
            /\ blockedDials = {})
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
StepHostPause == \E h \in Hosts : HostPause(h)
StepHostResume == \E h \in Hosts : HostResume(h)
StepDialStart == \E d \in Dials : DialStart(d)
StepDialBlockedResume == \E d \in Dials : DialBlockedResume(d)
StepDialBlockedExit == \E d \in Dials : DialBlockedExit(d)
StepHandshakeHookComplete == \E d \in Dials : HandshakeHookComplete(d)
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
    \/ StepHostPause
    \/ StepHostResume
    \/ HostCrashCli
    \/ HostCrashSrv
    \/ StepDialStart
    \/ StepDialBlockedResume
    \/ StepDialBlockedExit
    \/ HandshakeTimerFire
    \/ HandshakeResume
    \/ HandshakeObserveClosedLnWhileBlocked
    \/ HandshakeShareTimeout
    \/ StepHandshakeHookComplete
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
    /\ ~backlogOverflow
    /\ Len(lnPending) + lnHandshaking <= lnBacklog
    /\ D14BoundedBacklogAndHandshakeOrder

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
    /\ D15HostCrashAndPauseSemantics
    /\ ~crashViolation
    /\ (scenario = "backlog_crash" => ~refused)
    /\ \A d \in Dials :
        /\ (sawRefusedOnUnblock[d] => (dialPC[d] \notin {"in_handshake_hook", "in_backlog", "accepted"} /\ closeErr[d] = "refused"))
        /\ (d \in PendingSet => (dialPC[d] = "in_backlog" /\ ~Ended(d)))

HandshakeRespectsTimerAndBlockers ==
    scenario = "handshake" =>
        /\ (dialPC["d1"] \in {"in_handshake_hook", "in_backlog", "accepted"} => hsDelayDone)
        /\ ~hsBlockedLnSpin
        /\ (hsShareExpired => (dialPC["d1"] \in {"failing", "done"} /\ ~blocked["d1"] /\ closeErr["d1"] = "none" /\ ~expectedLnTimeout["d1"]))

ResolveEventuallyExitsOnClose ==
    (resPC \in {"after_func", "lookup", "drain_done"} /\ netClosed) ~> (resPC = "done")
====
