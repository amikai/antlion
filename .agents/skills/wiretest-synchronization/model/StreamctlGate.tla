---- MODULE StreamctlGate ----
EXTENDS Naturals, FiniteSets, TLC, CodeFacts

CONSTANTS
    Callers,
    MaxCtrlOps

VARIABLES
    gateMu,
    state,
    baseAborted,
    everClosed,
    everDisconnected,
    failing,
    stalled,
    dropToken,
    nextDropToken,
    releaseDropToken,
    expiredDropToken,
    staleDropObserved,
    abortedSpin,
    busy,
    owner,
    cancelGen,
    wakeGen,
    baseWakeGen,
    freeGen,
    ctrlOps,
    pc,
    waitCancelGen,
    waitWakeGen,
    waitBaseWakeGen,
    waitFreeGen,
    stallDeadlineFired,
    readyBytes,
    readConsumedWhileCanceled,
    hookActive,
    lifecycleOutsideMu,
    hookCallCount

vars == <<
    gateMu, state, baseAborted, everClosed, everDisconnected,
    failing, stalled, dropToken, nextDropToken, releaseDropToken, expiredDropToken,
    staleDropObserved, abortedSpin,
    busy, owner,
    cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
    pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
    readyBytes, readConsumedWhileCanceled,
    hookActive, lifecycleOutsideMu, hookCallCount
>>

EffectiveGateState ==
    IF state # "open" THEN state
    ELSE IF baseAborted THEN "aborted"
    ELSE "open"

Init ==
    /\ gateMu = "free"
    /\ state = "open"
    /\ baseAborted = FALSE
    /\ everClosed = FALSE
    /\ everDisconnected = FALSE
    /\ failing = FALSE
    /\ stalled = FALSE
    /\ dropToken = 0
    /\ nextDropToken = 0
    /\ releaseDropToken = 0
    /\ expiredDropToken = 0
    /\ staleDropObserved = FALSE
    /\ abortedSpin = FALSE
    /\ busy = FALSE
    /\ owner = "none"
    /\ cancelGen = 0
    /\ wakeGen = 0
    /\ baseWakeGen = 0
    /\ freeGen = 0
    /\ ctrlOps = 0
    /\ pc = [c \in Callers |-> "idle"]
    /\ waitCancelGen = [c \in Callers |-> 0]
    /\ waitWakeGen = [c \in Callers |-> 0]
    /\ waitBaseWakeGen = [c \in Callers |-> 0]
    /\ waitFreeGen = [c \in Callers |-> 0]
    /\ stallDeadlineFired = [c \in Callers |-> FALSE]
    /\ readyBytes = TRUE
    /\ readConsumedWhileCanceled = FALSE
    /\ hookActive = FALSE
    /\ lifecycleOutsideMu = TRUE
    /\ hookCallCount = 0

\* Check for lock inversion if Gate ever acquired Net.mu.
GateLockInversion ==
    /\ ~GateNeverLocksNetMu
    /\ gateMu = "free"
    /\ gateMu' = "net_cycle"
    /\ UNCHANGED <<
            state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Atomic ClearDropOnRelease inside ReleaseDir under Gate.mu before clearing busy.
ReleaseDropUnderMu ==
    IF releaseDropToken # 0 /\ releaseDropToken = dropToken
    THEN IF GateClearDropOnReleaseAtomic
         THEN /\ dropToken' = 0
              /\ releaseDropToken' = 0
              /\ expiredDropToken' = expiredDropToken
              /\ cancelGen' = IF GateNotifyChanClosesBeforeReplace THEN cancelGen + 1 ELSE cancelGen
              /\ wakeGen' = IF GateNotifyChanClosesBeforeReplace THEN wakeGen + 1 ELSE wakeGen
         ELSE /\ dropToken' = dropToken
              /\ expiredDropToken' = releaseDropToken
              /\ releaseDropToken' = 0
              /\ UNCHANGED <<cancelGen, wakeGen>>
    ELSE /\ releaseDropToken' = 0
         /\ UNCHANGED <<dropToken, expiredDropToken, cancelGen, wakeGen>>

\* Caller c starts AcquireDir(isRead, inspect) outside Gate.mu.
AcquireStart(c) ==
    /\ pc[c] = "idle"
    /\ state = "open"
    /\ gateMu = "free"
    /\ IF baseAborted
       THEN /\ pc' = [pc EXCEPT ![c] = "done"]
            /\ abortedSpin' = (abortedSpin \/ ~GateAbortedReturnsWithoutSpin)
            /\ UNCHANGED <<busy, owner, staleDropObserved, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen>>
       ELSE IF ~busy
            THEN /\ busy' = TRUE
                 /\ owner' = c
                 /\ staleDropObserved' = (staleDropObserved \/ (dropToken > 0 /\ dropToken = expiredDropToken))
                 /\ waitCancelGen' = [waitCancelGen EXCEPT ![c] = cancelGen]
                 /\ waitWakeGen' = [waitWakeGen EXCEPT ![c] = wakeGen]
                 /\ waitBaseWakeGen' = [waitBaseWakeGen EXCEPT ![c] = baseWakeGen]
                 /\ waitFreeGen' = [waitFreeGen EXCEPT ![c] = freeGen]
                 /\ pc' = [pc EXCEPT ![c] = IF hookCallCount < 1 THEN "pre_hook" ELSE "in_read"]
                 /\ UNCHANGED abortedSpin
            ELSE /\ waitCancelGen' = [waitCancelGen EXCEPT ![c] = cancelGen]
                 /\ waitWakeGen' = [waitWakeGen EXCEPT ![c] = wakeGen]
                 /\ waitBaseWakeGen' = [waitBaseWakeGen EXCEPT ![c] = baseWakeGen]
                 /\ waitFreeGen' = [waitFreeGen EXCEPT ![c] = freeGen]
                 /\ pc' = [pc EXCEPT ![c] = "wait_busy"]
                 /\ UNCHANGED <<busy, owner, staleDropObserved, abortedSpin>>
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            stallDeadlineFired, readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Caller c wakes from waitDeadline7 when free, closed/disconnected, aborted, or wake fires.
AcquireWake(c) ==
    /\ pc[c] = "wait_busy"
    /\ gateMu = "free"
    /\ ( \/ waitFreeGen[c] < freeGen
         \/ waitWakeGen[c] < wakeGen
         \/ waitBaseWakeGen[c] < baseWakeGen
         \/ state # "open"
         \/ baseAborted )
    /\ IF state # "open"
       THEN /\ pc' = [pc EXCEPT ![c] = "done"]
            /\ UNCHANGED <<busy, owner, staleDropObserved, abortedSpin, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen>>
       ELSE IF baseAborted
            THEN /\ pc' = [pc EXCEPT ![c] = "done"]
                 /\ abortedSpin' = (abortedSpin \/ ~GateAbortedReturnsWithoutSpin)
                 /\ UNCHANGED <<busy, owner, staleDropObserved, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen>>
            ELSE IF ~busy /\ GateAcquireSerializesAndReleases
                 THEN /\ busy' = TRUE
                      /\ owner' = c
                      /\ staleDropObserved' = (staleDropObserved \/ (dropToken > 0 /\ dropToken = expiredDropToken))
                      /\ waitCancelGen' = [waitCancelGen EXCEPT ![c] = cancelGen]
                      /\ waitWakeGen' = [waitWakeGen EXCEPT ![c] = wakeGen]
                      /\ waitBaseWakeGen' = [waitBaseWakeGen EXCEPT ![c] = baseWakeGen]
                      /\ waitFreeGen' = [waitFreeGen EXCEPT ![c] = freeGen]
                      /\ pc' = [pc EXCEPT ![c] = "in_read"]
                      /\ UNCHANGED abortedSpin
                 ELSE /\ waitWakeGen' = [waitWakeGen EXCEPT ![c] = wakeGen]
                      /\ waitBaseWakeGen' = [waitBaseWakeGen EXCEPT ![c] = baseWakeGen]
                      /\ waitFreeGen' = [waitFreeGen EXCEPT ![c] = freeGen]
                      /\ UNCHANGED <<busy, owner, staleDropObserved, abortedSpin, pc, waitCancelGen>>
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            stallDeadlineFired, readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* PreTransferHook runs outside Gate.mu (D13).
PreHookEnter(c) ==
    /\ pc[c] = "pre_hook"
    /\ ~hookActive
    /\ gateMu = "free"
    /\ hookActive' = TRUE
    /\ hookCallCount' = hookCallCount + 1
    /\ gateMu' = IF GatePreTransferOutsideMu THEN "free" ELSE "hook"
    /\ UNCHANGED <<
            state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled, lifecycleOutsideMu
       >>

PreHookExit(c) ==
    /\ pc[c] = "pre_hook"
    /\ hookActive
    /\ hookActive' = FALSE
    /\ gateMu' = "free"
    /\ pc' = [pc EXCEPT ![c] = "in_read"]
    /\ UNCHANGED <<
            state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled, lifecycleOutsideMu, hookCallCount
       >>

\* Current dir holder arms ClearDropOnRelease for the currently armed drop token.
CallerArmClearDropOnRelease(c) ==
    /\ pc[c] \in {"pre_hook", "in_read"}
    /\ gateMu = "free"
    /\ busy
    /\ owner = c
    /\ dropToken > 0
    /\ releaseDropToken = 0
    /\ releaseDropToken' = dropToken
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, expiredDropToken, staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Caller c sees snap.Stalled and parks on core.WaitDeadline(..., snap.Wake, snap.BaseWake, snap.CancelCh).
StallEnter(c) ==
    /\ pc[c] = "in_read"
    /\ gateMu = "free"
    /\ busy
    /\ owner = c
    /\ stalled
    /\ ~failing
    /\ state = "open"
    /\ ~baseAborted
    /\ pc' = [pc EXCEPT ![c] = "wait_stall"]
    /\ waitWakeGen' = [waitWakeGen EXCEPT ![c] = wakeGen]
    /\ waitCancelGen' = [waitCancelGen EXCEPT ![c] = cancelGen]
    /\ waitBaseWakeGen' = [waitBaseWakeGen EXCEPT ![c] = baseWakeGen]
    /\ stallDeadlineFired' = [stallDeadlineFired EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, baseWakeGen, freeGen, ctrlOps,
            waitFreeGen, readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Base-layer deadline update notifies BaseWake without calling gate.NotifyDeadline.
StallDeadlineFire(c) ==
    /\ pc[c] = "wait_stall"
    /\ gateMu = "free"
    /\ ~stallDeadlineFired[c]
    /\ stallDeadlineFired' = [stallDeadlineFired EXCEPT ![c] = TRUE]
    /\ baseWakeGen' = baseWakeGen + 1
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, freeGen, ctrlOps,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Stalled caller wakes via Wake, CancelCh, ClosedCh/Aborted, or BaseWake and calls ReleaseDir.
StallExit(c) ==
    /\ pc[c] = "wait_stall"
    /\ gateMu = "free"
    /\ busy
    /\ owner = c
    /\ ( \/ waitWakeGen[c] < wakeGen
         \/ waitCancelGen[c] < cancelGen
         \/ state # "open"
         \/ baseAborted
         \/ (GateBaseWakeOnStall /\ waitBaseWakeGen[c] < baseWakeGen) )
    /\ ReleaseDropUnderMu
    /\ busy' = FALSE
    /\ owner' = "none"
    /\ freeGen' = IF GateAcquireSerializesAndReleases /\ GateNotifyChanClosesBeforeReplace
                  THEN freeGen + 1
                  ELSE freeGen
    /\ pc' = [pc EXCEPT ![c] = "done"]
    /\ stallDeadlineFired' = [stallDeadlineFired EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            nextDropToken, staleDropObserved, abortedSpin,
            baseWakeGen, ctrlOps,
            waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Caller c finishes Read (checking cancelCh priority before consuming ready bytes)
\* and calls ReleaseDir.
ReadAndRelease(c) ==
    /\ pc[c] = "in_read"
    /\ gateMu = "free"
    /\ busy
    /\ owner = c
    /\ (~stalled \/ failing \/ state # "open" \/ baseAborted)
    /\ IF waitCancelGen[c] < cancelGen
       THEN IF CoreReadChecksCancelBeforeReady
            THEN /\ readConsumedWhileCanceled' = readConsumedWhileCanceled
                 /\ UNCHANGED readyBytes
            ELSE /\ readConsumedWhileCanceled' = (readConsumedWhileCanceled \/ readyBytes)
                 /\ UNCHANGED readyBytes
       ELSE /\ readConsumedWhileCanceled' = readConsumedWhileCanceled
            /\ UNCHANGED readyBytes
    /\ ReleaseDropUnderMu
    /\ busy' = FALSE
    /\ owner' = "none"
    /\ freeGen' = IF GateAcquireSerializesAndReleases /\ GateNotifyChanClosesBeforeReplace
                  THEN freeGen + 1
                  ELSE freeGen
    /\ pc' = [pc EXCEPT ![c] = "done"]
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            nextDropToken, staleDropObserved, abortedSpin,
            baseWakeGen, ctrlOps,
            waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Control operations: Fail, Stall, ArmDrop, AbortBase, MarkDisconnected, MarkClosed.
NotifyCtrl ==
    /\ cancelGen' = IF GateCtrlNotifiesCancelAndWake /\ GateNotifyChanClosesBeforeReplace
                    THEN cancelGen + 1
                    ELSE cancelGen
    /\ wakeGen' = IF GateCtrlNotifiesCancelAndWake /\ GateNotifyChanClosesBeforeReplace
                  THEN wakeGen + 1
                  ELSE wakeGen

CtrlFail ==
    /\ gateMu = "free"
    /\ ctrlOps < MaxCtrlOps
    /\ ctrlOps' = ctrlOps + 1
    /\ failing' = ~failing
    /\ stalled' = IF ~failing THEN FALSE ELSE stalled
    /\ NotifyCtrl
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, baseWakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

CtrlStall ==
    /\ gateMu = "free"
    /\ ctrlOps < MaxCtrlOps
    /\ ctrlOps' = ctrlOps + 1
    /\ stalled' = ~stalled
    /\ failing' = IF ~stalled THEN FALSE ELSE failing
    /\ NotifyCtrl
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, baseWakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

CtrlArmDrop ==
    /\ gateMu = "free"
    /\ ctrlOps < MaxCtrlOps
    /\ nextDropToken < 2
    /\ ctrlOps' = ctrlOps + 1
    /\ nextDropToken' = nextDropToken + 1
    /\ dropToken' = nextDropToken + 1
    /\ expiredDropToken' = 0
    /\ NotifyCtrl
    /\ UNCHANGED <<
            gateMu, state, baseAborted, everClosed, everDisconnected, failing, stalled,
            releaseDropToken, staleDropObserved, abortedSpin,
            busy, owner, baseWakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

\* Underlying PipeEnd.AbortLocal transitions inspect() to GateAborted and closes base.ClosedCh.
CtrlAbortBase ==
    /\ gateMu = "free"
    /\ ~baseAborted
    /\ state = "open"
    /\ ctrlOps < MaxCtrlOps
    /\ ctrlOps' = ctrlOps + 1
    /\ baseAborted' = TRUE
    /\ baseWakeGen' = baseWakeGen + 1
    /\ UNCHANGED <<
            gateMu, state, everClosed, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, cancelGen, wakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, lifecycleOutsideMu, hookCallCount
       >>

CtrlMarkDisconnected ==
    /\ gateMu = "free"
    /\ state = "open"
    /\ ctrlOps < MaxCtrlOps
    /\ ctrlOps' = ctrlOps + 1
    /\ state' = "disconnected"
    /\ everDisconnected' = TRUE
    /\ lifecycleOutsideMu' = (lifecycleOutsideMu /\ GateLifecycleHooksOutsideMu)
    /\ NotifyCtrl
    /\ UNCHANGED <<
            gateMu, baseAborted, everClosed, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, baseWakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, hookCallCount
       >>

CtrlMarkClosed ==
    /\ gateMu = "free"
    /\ state # "closed"
    /\ ctrlOps < MaxCtrlOps
    /\ ctrlOps' = ctrlOps + 1
    /\ state' = "closed"
    /\ everClosed' = TRUE
    /\ lifecycleOutsideMu' = (lifecycleOutsideMu /\ GateLifecycleHooksOutsideMu)
    /\ NotifyCtrl
    /\ UNCHANGED <<
            gateMu, baseAborted, everDisconnected, failing, stalled,
            dropToken, nextDropToken, releaseDropToken, expiredDropToken,
            staleDropObserved, abortedSpin,
            busy, owner, baseWakeGen, freeGen,
            pc, waitCancelGen, waitWakeGen, waitBaseWakeGen, waitFreeGen, stallDeadlineFired,
            readyBytes, readConsumedWhileCanceled,
            hookActive, hookCallCount
       >>

AllDone ==
    \A c \in Callers : pc[c] \in {"idle", "done"}

Done ==
    /\ AllDone
    /\ UNCHANGED vars

CallerProgress(c) ==
    \/ AcquireWake(c)
    \/ PreHookEnter(c)
    \/ PreHookExit(c)
    \/ StallEnter(c)
    \/ StallDeadlineFire(c)
    \/ StallExit(c)
    \/ ReadAndRelease(c)

Next ==
    \/ GateLockInversion
    \/ \E c \in Callers : AcquireStart(c)
    \/ \E c \in Callers : AcquireWake(c)
    \/ \E c \in Callers : PreHookEnter(c)
    \/ \E c \in Callers : PreHookExit(c)
    \/ \E c \in Callers : CallerArmClearDropOnRelease(c)
    \/ \E c \in Callers : StallEnter(c)
    \/ \E c \in Callers : StallDeadlineFire(c)
    \/ \E c \in Callers : StallExit(c)
    \/ \E c \in Callers : ReadAndRelease(c)
    \/ CtrlFail
    \/ CtrlStall
    \/ CtrlArmDrop
    \/ CtrlAbortBase
    \/ CtrlMarkDisconnected
    \/ CtrlMarkClosed
    \/ Done

GateSpec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A c \in Callers : WF_vars(CallerProgress(c))

GateNoLockInversion ==
    /\ gateMu # "net_cycle"
    /\ (hookActive => gateMu = "free")
    /\ lifecycleOutsideMu

GateDirExclusive ==
    /\ Cardinality({c \in Callers : pc[c] \in {"pre_hook", "in_read", "wait_stall"}}) <= 1
    /\ (busy => owner \in Callers)
    /\ (~busy => owner = "none")
    /\ ~staleDropObserved

GateCancelPriorityOverReady ==
    ~readConsumedWhileCanceled

GateClosedMonotonic ==
    /\ (everClosed => EffectiveGateState = "closed")
    /\ (everDisconnected => EffectiveGateState \in {"disconnected", "closed"})
    /\ ~abortedSpin

GateNoStrandedWaiter ==
    \A c \in Callers :
        /\ (pc[c] = "wait_busy" /\ ~busy) => waitFreeGen[c] < freeGen
        /\ (pc[c] = "wait_busy" /\ state # "open") => waitWakeGen[c] < wakeGen
        /\ (pc[c] = "wait_busy" /\ baseAborted) => (waitBaseWakeGen[c] < baseWakeGen /\ GateAbortedReturnsWithoutSpin)
        /\ (pc[c] = "wait_stall" /\ stallDeadlineFired[c]) =>
            (waitWakeGen[c] < wakeGen \/ waitCancelGen[c] < cancelGen \/ state # "open" \/ baseAborted \/ (GateBaseWakeOnStall /\ waitBaseWakeGen[c] < baseWakeGen))

GateAcquireEventuallyExits ==
    \A c \in Callers :
        (pc[c] \in {"wait_busy", "pre_hook", "in_read", "wait_stall"}) ~> (pc[c] = "done")
====
