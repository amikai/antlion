--------------------------- MODULE ExploreWatchdog ---------------------------
EXTENDS Integers, Sequences, FiniteSets

(*
 * Formal model of wiretest/explore's cross-bubble iteration lifecycle,
 * out-of-bubble wall-clock stall watchdog, OnStall grace recovery, and
 * process-global host-state retirement.
 *
 * Maps directly to:
 *   - wiretest/explore/watchdog.go: arm, disarm, stopTimerLocked,
 *     releaseInFlightLocked, stop, check, runOnStallCallback
 *   - wiretest/explore/iter.go: executeIteration, markFinished, recordStall,
 *     stallCallbackDone, finishHostState
 *   - wiretest/explore/t.go: TempDir, ArtifactDir, Setenv, Chdir,
 *     hostStateGuard.ensureArtifactDir
 *   - wiretest/explore/explore.go: Check loop (defer wd.stop(),
 *     unrecoveredStall handling), hostStateGuard
 *)

CONSTANTS
    MaxIters,
    MaxReschedules,
    AllowLeakedHostOp,
    CheckStopLiveness

INSTANCE CodeFacts

IterIds == 1..MaxIters
MaxGen == MaxIters * 2 + 2

VARIABLES
    \* Watchdog state (protected by watchdog.mu in watchdog.go).
    wGen,
    wActive,
    wFired,
    wIter,
    wInFlight,
    wIdleCh,
    wTimer,
    \* Per-iteration in-flight w.check callback goroutine slot:
    \*   "idle"      -> not running
    \*   "started"   -> timer fired, waiting to lock w.mu
    \*   "firing"    -> unlocked w.mu with w.fired = true, about to call recordStall
    \*   "notifying" -> recordStall returned, about to send on stallCh and defer releaseInFlightLocked
    checkSlots,
    \* Per-iteration OnStall callback goroutine state ("none" | "running" | "done").
    onStall,

    \* Per-iteration runner and iterState fields.
    runner,
    runnerHasPanic,
    iterFinished,
    iterStallCb,
    iterStallCh,
    iterHostRetired,
    leakedHostOp,

    \* Coordinator (executeIteration + Check loop) state.
    curIter,
    coordPC,
    doneClosed,
    sawStall,
    graceExpired,
    unrecovered,

    \* Ghost witnesses for safety invariants.
    iterHostMutatedAfterRetire,
    iterUnsyncedPanicRead,
    iterRunnerPanicDropped,
    iterStallDropped,
    iterStaleStall,
    lockCycleWitness,
    leakedOnStallWitness

vars == <<
    wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
    checkSlots, onStall,
    runner, runnerHasPanic, iterFinished, iterStallCb, iterStallCh,
    iterHostRetired, leakedHostOp,
    curIter, coordPC, doneClosed, sawStall, graceExpired, unrecovered,
    iterHostMutatedAfterRetire, iterUnsyncedPanicRead, iterRunnerPanicDropped,
    iterStallDropped, iterStaleStall, lockCycleWitness, leakedOnStallWitness
>>

CheckSlotInit == [state |-> "idle", gen |-> 0, rescheds |-> 0, recorded |-> FALSE]
TimerNone == [active |-> FALSE, gen |-> 0, iter |-> 0]

Init ==
    /\ wGen = 0
    /\ wActive = FALSE
    /\ wFired = FALSE
    /\ wIter = 0
    /\ wInFlight = 0
    /\ wIdleCh = "none"
    /\ wTimer = TimerNone
    /\ checkSlots = [i \in IterIds |-> CheckSlotInit]
    /\ onStall = [i \in IterIds |-> "none"]
    /\ runner = [i \in IterIds |-> "idle"]
    /\ runnerHasPanic = [i \in IterIds |-> FALSE]
    /\ iterFinished = [i \in IterIds |-> FALSE]
    /\ iterStallCb = [i \in IterIds |-> FALSE]
    /\ iterStallCh = [i \in IterIds |-> FALSE]
    /\ iterHostRetired = [i \in IterIds |-> FALSE]
    /\ leakedHostOp = [i \in IterIds |-> "idle"]
    /\ curIter = 0
    /\ coordPC = "start_iter"
    /\ doneClosed = FALSE
    /\ sawStall = FALSE
    /\ graceExpired = FALSE
    /\ unrecovered = FALSE
    /\ iterHostMutatedAfterRetire = FALSE
    /\ iterUnsyncedPanicRead = FALSE
    /\ iterRunnerPanicDropped = FALSE
    /\ iterStallDropped = FALSE
    /\ iterStaleStall = FALSE
    /\ lockCycleWitness = FALSE
    /\ leakedOnStallWitness = FALSE

\* Helper: close w.idleCh when w.inFlight reaches 0 (releaseInFlightLocked).
NextIdleCh(nextInFlight, curIdleCh) ==
    IF ReleaseClosesIdleChOnZero /\ nextInFlight = 0 /\ curIdleCh = "open"
    THEN "closed"
    ELSE curIdleCh

\* ---------------------------------------------------------------------------
\* Coordinator: executeIteration entry -> wd.arm(i, iter) + launch runner
\* ---------------------------------------------------------------------------

CoordStartIter ==
    /\ coordPC = "start_iter"
    /\ curIter < MaxIters
    /\ LET nextI == curIter + 1
           nextGen == IF ArmIncrementsGenAndInFlight THEN wGen + 1 ELSE wGen
           stoppedOld == wTimer.active
           afterStopInFlight ==
               IF stoppedOld THEN wInFlight - 1 ELSE wInFlight
           nextInFlight ==
               IF ArmIncrementsGenAndInFlight THEN afterStopInFlight + 1 ELSE afterStopInFlight
       IN
       /\ curIter' = nextI
       /\ wGen' = nextGen
       /\ wActive' = TRUE
       /\ wFired' = FALSE
       /\ wIter' = nextI
       /\ wInFlight' = nextInFlight
       /\ wIdleCh' = NextIdleCh(afterStopInFlight, wIdleCh)
       /\ wTimer' = [active |-> TRUE, gen |-> nextGen, iter |-> nextI]
       /\ runner' = [runner EXCEPT ![nextI] = "running"]
       /\ coordPC' = "wait_select"
       /\ doneClosed' = FALSE
       /\ sawStall' = FALSE
       /\ graceExpired' = FALSE
       /\ unrecovered' = FALSE
       /\ UNCHANGED <<checkSlots, onStall, runnerHasPanic, iterFinished,
                      iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                      iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                      iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

\* ---------------------------------------------------------------------------
\* Watchdog timer and check(gen, iter) goroutines (watchdog.go)
\* ---------------------------------------------------------------------------

TimerFire ==
    /\ wTimer.active
    /\ LET i == wTimer.iter
           g == wTimer.gen
       IN
       /\ checkSlots[i].state = "idle"
       /\ wTimer' = TimerNone
       /\ checkSlots' = [checkSlots EXCEPT ![i] = [state |-> "started", gen |-> g, rescheds |-> @.rescheds, recorded |-> FALSE]]
       /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, onStall,
                      runner, runnerHasPanic, iterFinished, iterStallCb,
                      iterStallCh, iterHostRetired, leakedHostOp,
                      curIter, coordPC, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

\* Broken stopTimerLocked case: releases inFlight even when callback already started.
BrokenStopReleasesRunningTimer ==
    /\ ~StopTimerReleasesOnlyOnStop
    /\ wTimer.active
    /\ LET i == wTimer.iter
           g == wTimer.gen
           nextInFlight == wInFlight - 1
       IN
       /\ checkSlots[i].state = "idle"
       /\ wTimer' = TimerNone
       /\ wInFlight' = nextInFlight
       /\ wIdleCh' = NextIdleCh(nextInFlight, wIdleCh)
       /\ checkSlots' = [checkSlots EXCEPT ![i] = [state |-> "started", gen |-> g, rescheds |-> @.rescheds, recorded |-> FALSE]]
       /\ UNCHANGED <<wGen, wActive, wFired, wIter, onStall,
                      runner, runnerHasPanic, iterFinished, iterStallCb,
                      iterStallCh, iterHostRetired, leakedHostOp,
                      curIter, coordPC, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

CheckEvalStaleExit(i) ==
    /\ checkSlots[i].state = "started"
    /\ LET stale == (wGen # checkSlots[i].gen \/ ~wActive \/ wFired \/ wIter # i)
       IN
       /\ stale
       /\ CheckGuardsGenActiveFiredIter
       /\ LET nextInFlight == wInFlight - 1
          IN
          /\ wInFlight' = nextInFlight
          /\ wIdleCh' = NextIdleCh(nextInFlight, wIdleCh)
          /\ checkSlots' = [checkSlots EXCEPT ![i].state = "idle"]
          /\ UNCHANGED <<wGen, wActive, wFired, wIter, wTimer, onStall,
                         runner, runnerHasPanic, iterFinished, iterStallCb,
                         iterStallCh, iterHostRetired, leakedHostOp,
                         curIter, coordPC, doneClosed, sawStall, graceExpired,
                         unrecovered, iterHostMutatedAfterRetire,
                         iterUnsyncedPanicRead, iterRunnerPanicDropped,
                         iterStallDropped, iterStaleStall,
                         lockCycleWitness, leakedOnStallWitness>>

CheckReschedule(i) ==
    /\ checkSlots[i].state = "started"
    /\ checkSlots[i].rescheds < MaxReschedules
    /\ wGen = checkSlots[i].gen
    /\ wActive
    /\ ~wFired
    /\ wIter = i
    /\ ~wTimer.active
    /\ wTimer' = [active |-> TRUE, gen |-> checkSlots[i].gen, iter |-> i]
    /\ checkSlots' = [checkSlots EXCEPT ![i] = [state |-> "idle", gen |-> 0, rescheds |-> @.rescheds + 1, recorded |-> FALSE]]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, onStall,
                   runner, runnerHasPanic, iterFinished, iterStallCb,
                   iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CheckTriggerFire(i) ==
    /\ checkSlots[i].state = "started"
    /\ LET stale == (wGen # checkSlots[i].gen \/ ~wActive \/ wFired \/ wIter # i)
       IN
       /\ (~stale \/ ~CheckGuardsGenActiveFiredIter)
       /\ wFired' = TRUE
       /\ wTimer' = IF stale THEN wTimer ELSE TimerNone
       /\ checkSlots' = [checkSlots EXCEPT ![i].state = "firing"]
       /\ iterStaleStall' = (iterStaleStall \/ (stale /\ wIter > i))
       /\ lockCycleWitness' = (lockCycleWitness \/ ~WatchdogMuIsLeafLock)
       /\ UNCHANGED <<wGen, wActive, wIter, wInFlight, wIdleCh, onStall,
                      runner, runnerHasPanic, iterFinished, iterStallCb,
                      iterStallCh, iterHostRetired, leakedHostOp,
                      curIter, coordPC, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, leakedOnStallWitness>>

\* Step 1 after unlocking w.mu: call iter.recordStall(...) and spawn OnStall if ok.
\* Preemption between this step and CheckNotifyAndRelease models doneCh closing
\* while iter.stallCbDone != nil and iter.stallCh is still empty.
CheckRecordStall(i) ==
    /\ checkSlots[i].state = "firing"
    /\ LET canRecord ==
               IF MarkFinishedAndRecordStallMutEx
               THEN (~iterFinished[i] /\ ~iterStallCb[i])
               ELSE (~iterStallCb[i])
       IN
       /\ checkSlots' = [checkSlots EXCEPT ![i].state = "notifying", ![i].recorded = canRecord]
       /\ IF canRecord THEN
              /\ iterStallCb' = [iterStallCb EXCEPT ![i] = TRUE]
              /\ onStall' = [onStall EXCEPT ![i] = "running"]
          ELSE
              UNCHANGED <<iterStallCb, onStall>>
       /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                      runner, runnerHasPanic, iterFinished, iterStallCh,
                      iterHostRetired, leakedHostOp,
                      curIter, coordPC, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

\* Step 2 after spawning OnStall: non-blocking send on iter.stallCh and defer releaseInFlightLocked().
CheckNotifyAndRelease(i) ==
    /\ checkSlots[i].state = "notifying"
    /\ LET nextInFlight == wInFlight - 1
           rec == checkSlots[i].recorded
       IN
       /\ wInFlight' = nextInFlight
       /\ wIdleCh' = NextIdleCh(nextInFlight, wIdleCh)
       /\ checkSlots' = [checkSlots EXCEPT ![i].state = "idle", ![i].recorded = FALSE]
       /\ iterStallCh' = IF rec THEN [iterStallCh EXCEPT ![i] = TRUE] ELSE iterStallCh
       /\ UNCHANGED <<wGen, wActive, wFired, wIter, wTimer, onStall,
                      runner, runnerHasPanic, iterFinished, iterStallCb,
                      iterHostRetired, leakedHostOp,
                      curIter, coordPC, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

OnStallComplete(i) ==
    /\ onStall[i] = "running"
    /\ onStall' = [onStall EXCEPT ![i] = "done"]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* ---------------------------------------------------------------------------
\* Runner goroutine (iter.go:499-529)
\* ---------------------------------------------------------------------------

RunnerPanic(i) ==
    /\ runner[i] = "running"
    /\ ~runnerHasPanic[i]
    /\ runner' = [runner EXCEPT ![i] = "panicked"]
    /\ runnerHasPanic' = [runnerHasPanic EXCEPT ![i] = TRUE]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, iterFinished, iterStallCb, iterStallCh,
                   iterHostRetired, leakedHostOp,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

RunnerCloseDone(i) ==
    /\ runner[i] \in {"running", "panicked"}
    /\ runner' = [runner EXCEPT ![i] = "done"]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* ---------------------------------------------------------------------------
\* Leaked bubble goroutine host-state operation (TempDir/ArtifactDir/Setenv/Chdir)
\* ---------------------------------------------------------------------------

\* Safe atomic check + mutate under hostGuard.mu -> iter.mu when HostStateChecksRetiredUnderGuardMu is TRUE.
LeakedHostOpAtomic(i) ==
    /\ AllowLeakedHostOp
    /\ HostStateChecksRetiredUnderGuardMu
    /\ runner[i] \in {"running", "panicked", "done"}
    /\ i <= curIter
    /\ leakedHostOp[i] = "idle"
    /\ leakedHostOp' = [leakedHostOp EXCEPT ![i] = "done"]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* Broken non-atomic or unguarded host-state op when HostStateChecksRetiredUnderGuardMu is FALSE.
LeakedHostOpCheck(i) ==
    /\ AllowLeakedHostOp
    /\ ~HostStateChecksRetiredUnderGuardMu
    /\ runner[i] \in {"running", "panicked", "done"}
    /\ i <= curIter
    /\ leakedHostOp[i] = "idle"
    /\ ~iterHostRetired[i]
    /\ leakedHostOp' = [leakedHostOp EXCEPT ![i] = "checked_not_retired"]
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterHostMutatedAfterRetire,
                   iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

LeakedHostOpMutate(i) ==
    /\ AllowLeakedHostOp
    /\ leakedHostOp[i] = "checked_not_retired"
    /\ leakedHostOp' = [leakedHostOp EXCEPT ![i] = "done"]
    /\ iterHostMutatedAfterRetire' = (iterHostMutatedAfterRetire \/ iterHostRetired[i])
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired,
                   curIter, coordPC, doneClosed, sawStall, graceExpired,
                   unrecovered, iterUnsyncedPanicRead, iterRunnerPanicDropped,
                   iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* ---------------------------------------------------------------------------
\* Coordinator: select { <-doneCh | <-iter.stallCh }, grace wait, disarm, stop
\* ---------------------------------------------------------------------------

CoordSelectDone ==
    /\ coordPC = "wait_select"
    /\ runner[curIter] = "done"
    /\ doneClosed' = TRUE
    /\ iterFinished' =
           IF MarkFinishedAndRecordStallMutEx
           THEN [iterFinished EXCEPT ![curIter] = IF ~iterStallCb[curIter] THEN TRUE ELSE @]
           ELSE [iterFinished EXCEPT ![curIter] = TRUE]
    /\ coordPC' = "after_select"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, sawStall, graceExpired, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CoordSelectStall ==
    /\ coordPC = "wait_select"
    /\ iterStallCh[curIter]
    /\ sawStall' = TRUE
    /\ iterStallCh' = [iterStallCh EXCEPT ![curIter] = FALSE]
    /\ coordPC' = "after_select"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterHostRetired, leakedHostOp,
                   curIter, doneClosed, graceExpired, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CoordAfterSelect ==
    /\ coordPC = "after_select"
    /\ LET hasStall ==
               IF ExecuteChecksStallAfterDone
               THEN (sawStall \/ iterStallCb[curIter])
               ELSE sawStall
       IN
       /\ sawStall' = hasStall
       /\ coordPC' = IF hasStall THEN "wait_grace_cb" ELSE "finish_iter"
       /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                      checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                      iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                      curIter, doneClosed, graceExpired, unrecovered,
                      iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                      iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

CoordWaitGraceCbDone ==
    /\ coordPC = "wait_grace_cb"
    /\ onStall[curIter] = "done"
    /\ graceExpired' = FALSE
    /\ coordPC' = IF doneClosed THEN "finish_iter" ELSE "wait_grace_done"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, doneClosed, sawStall, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CoordWaitGraceCbTimeout ==
    /\ coordPC = "wait_grace_cb"
    /\ onStall[curIter] = "running"
    /\ graceExpired' = TRUE
    /\ coordPC' = IF doneClosed THEN "finish_iter" ELSE "wait_grace_done"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, doneClosed, sawStall, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CoordWaitGraceDoneClosed ==
    /\ coordPC = "wait_grace_done"
    /\ runner[curIter] = "done"
    /\ doneClosed' = TRUE
    /\ coordPC' = "finish_iter"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, sawStall, graceExpired, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

CoordWaitGraceDoneTimeout ==
    /\ coordPC = "wait_grace_done"
    /\ runner[curIter] # "done"
    /\ coordPC' = "finish_iter"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, doneClosed, sawStall, graceExpired, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* Finish executeIteration: re-check cbDone if graceExpired, decide unrecoveredStall,
\* fall through to runnerPanic + collectIterResult whenever doneClosed (StallEarlyReturnOnlyWhenNotDone),
\* run finishHostState(hostGuard), run defer wd.disarm(), and decide loop exit in Check.
CoordFinishIter ==
    /\ coordPC = "finish_iter"
    /\ LET effectiveGraceExpired == (graceExpired /\ onStall[curIter] = "running")
           isUnrecovered ==
               IF GraceTimeoutMarksUnrecoveredWhenCbPending
               THEN (~doneClosed \/ (sawStall /\ effectiveGraceExpired))
               ELSE (sawStall /\ ~doneClosed)
           \* When StallEarlyReturnOnlyWhenNotDone is FALSE (e.g., early-returning on
           \* `if !doneClosed || graceExpired`), runnerPanic is skipped even though doneCh closed.
           droppedRunnerPanic ==
               (doneClosed /\ sawStall /\ effectiveGraceExpired /\ runnerHasPanic[curIter] /\ ~StallEarlyReturnOnlyWhenNotDone)
           stoppedTimer == (CheckLoopStopsOnUnrecoveredAndDisarms /\ wTimer.active)
           nextInFlight == IF stoppedTimer THEN wInFlight - 1 ELSE wInFlight
           droppedStall == (iterStallCb[curIter] /\ ~sawStall)
           unsyncedPanic == (~doneClosed /\ ~StallEarlyReturnOnlyWhenNotDone /\ ~isUnrecovered)
           nextIterAllowed ==
               IF CheckLoopStopsOnUnrecoveredAndDisarms
               THEN (~isUnrecovered /\ curIter < MaxIters)
               ELSE (curIter < MaxIters)
           leakedOnStall == ((~isUnrecovered \/ nextIterAllowed) /\ onStall[curIter] = "running")
       IN
       /\ unrecovered' = isUnrecovered
       /\ iterHostRetired' = [iterHostRetired EXCEPT ![curIter] = TRUE]
       /\ IF CheckLoopStopsOnUnrecoveredAndDisarms THEN
              /\ wGen' = wGen + 1
              /\ wActive' = FALSE
              /\ wIter' = 0
              /\ wTimer' = TimerNone
          ELSE
              UNCHANGED <<wGen, wActive, wIter, wTimer>>
       /\ wInFlight' = nextInFlight
       /\ wIdleCh' = NextIdleCh(nextInFlight, wIdleCh)
       /\ iterStallDropped' = (iterStallDropped \/ droppedStall)
       /\ iterUnsyncedPanicRead' = (iterUnsyncedPanicRead \/ unsyncedPanic)
       /\ iterRunnerPanicDropped' = (iterRunnerPanicDropped \/ droppedRunnerPanic)
       /\ leakedOnStallWitness' = (leakedOnStallWitness \/ leakedOnStall)
       /\ coordPC' = IF nextIterAllowed
                     THEN "start_iter"
                     ELSE "wd_stopping"
       /\ UNCHANGED <<wFired, checkSlots, onStall, runner, runnerHasPanic,
                      iterFinished, iterStallCb, iterStallCh, leakedHostOp,
                      curIter, doneClosed, sawStall, graceExpired,
                      iterHostMutatedAfterRetire, iterStaleStall,
                      lockCycleWitness>>

\* Check's defer wd.stop() (watchdog.go:88-104).
CoordWatchdogStop ==
    /\ coordPC = "wd_stopping"
    /\ LET stoppedTimer == wTimer.active
           nextInFlight == IF stoppedTimer THEN wInFlight - 1 ELSE wInFlight
       IN
       /\ wGen' = wGen + 1
       /\ wActive' = FALSE
       /\ wIter' = 0
       /\ wTimer' = TimerNone
       /\ wInFlight' = nextInFlight
       /\ IF nextInFlight = 0 \/ ~StopWaitsForInFlightZero THEN
              /\ wIdleCh' = NextIdleCh(nextInFlight, wIdleCh)
              /\ coordPC' = "done"
          ELSE
              /\ wIdleCh' = "open"
              /\ coordPC' = "wd_waiting_idle"
       /\ UNCHANGED <<wFired, checkSlots, onStall, runner, runnerHasPanic,
                      iterFinished, iterStallCb, iterStallCh, iterHostRetired,
                      leakedHostOp, curIter, doneClosed, sawStall, graceExpired,
                      unrecovered, iterHostMutatedAfterRetire,
                      iterUnsyncedPanicRead, iterRunnerPanicDropped,
                      iterStallDropped, iterStaleStall,
                      lockCycleWitness, leakedOnStallWitness>>

CoordWatchdogStopWake ==
    /\ coordPC = "wd_waiting_idle"
    /\ StopWaitsForInFlightZero
    /\ wIdleCh = "closed"
    /\ coordPC' = "done"
    /\ UNCHANGED <<wGen, wActive, wFired, wIter, wInFlight, wIdleCh, wTimer,
                   checkSlots, onStall, runner, runnerHasPanic, iterFinished,
                   iterStallCb, iterStallCh, iterHostRetired, leakedHostOp,
                   curIter, doneClosed, sawStall, graceExpired, unrecovered,
                   iterHostMutatedAfterRetire, iterUnsyncedPanicRead,
                   iterRunnerPanicDropped, iterStallDropped, iterStaleStall,
                   lockCycleWitness, leakedOnStallWitness>>

\* When ReleaseClosesIdleChOnZero is FALSE and all in-flight callbacks have exited
\* without closing idleCh, wd.stop() blocks forever on <-ch (stuttering in wd_waiting_idle,
\* violating WatchdogStopTerminates rather than hitting an artificial deadlock).
WaitIdleStuck ==
    /\ coordPC = "wd_waiting_idle"
    /\ wIdleCh = "open"
    /\ wInFlight = 0
    /\ ~ReleaseClosesIdleChOnZero
    /\ UNCHANGED vars

Done ==
    /\ coordPC = "done"
    /\ UNCHANGED vars

Next ==
    \/ CoordStartIter
    \/ TimerFire
    \/ BrokenStopReleasesRunningTimer
    \/ \E i \in IterIds :
           \/ CheckEvalStaleExit(i)
           \/ CheckReschedule(i)
           \/ CheckTriggerFire(i)
           \/ CheckRecordStall(i)
           \/ CheckNotifyAndRelease(i)
           \/ OnStallComplete(i)
           \/ RunnerPanic(i)
           \/ RunnerCloseDone(i)
           \/ LeakedHostOpAtomic(i)
           \/ LeakedHostOpCheck(i)
           \/ LeakedHostOpMutate(i)
    \/ CoordSelectDone
    \/ CoordSelectStall
    \/ CoordAfterSelect
    \/ CoordWaitGraceCbDone
    \/ CoordWaitGraceCbTimeout
    \/ CoordWaitGraceDoneClosed
    \/ CoordWaitGraceDoneTimeout
    \/ CoordFinishIter
    \/ CoordWatchdogStop
    \/ CoordWatchdogStopWake
    \/ WaitIdleStuck
    \/ Done

\* Weak fairness for liveness: once wd.stop() is entered, in-flight w.check
\* callbacks must run to completion and CoordWatchdogStop/Wake must step.
Fairness ==
    /\ WF_vars(CoordWatchdogStop)
    /\ WF_vars(CoordWatchdogStopWake)
    /\ \A i \in IterIds :
           /\ WF_vars(CheckEvalStaleExit(i))
           /\ WF_vars(CheckTriggerFire(i))
           /\ WF_vars(CheckRecordStall(i))
           /\ WF_vars(CheckNotifyAndRelease(i))

WatchdogSpec == Init /\ [][Next]_vars /\ (CheckStopLiveness => Fairness)

\* ---------------------------------------------------------------------------
\* Invariants & Liveness
\* ---------------------------------------------------------------------------

ActiveCheckCount ==
    Cardinality({i \in IterIds : checkSlots[i].state # "idle"})

LiveTimerCount ==
    IF wTimer.active THEN 1 ELSE 0

TypeOK ==
    /\ wGen \in 0..MaxGen
    /\ wActive \in BOOLEAN
    /\ wFired \in BOOLEAN
    /\ wIter \in 0..MaxIters
    /\ wInFlight \in -2..6
    /\ wIdleCh \in {"none", "open", "closed"}
    /\ curIter \in 0..MaxIters
    /\ coordPC \in {"start_iter", "wait_select", "after_select",
                    "wait_grace_cb", "wait_grace_done", "finish_iter",
                    "wd_stopping", "wd_waiting_idle", "done"}

\* 1. w.inFlight always matches exact live timers + running w.check callbacks,
\*    never underflows, and has drained to 0 whenever wd.stop() returns.
ExactInFlightAccounting ==
    /\ wInFlight >= 0
    /\ wInFlight = LiveTimerCount + ActiveCheckCount
    /\ (coordPC = "done" => wInFlight = 0)

\* 2. A stale w.check callback from iteration i never stalls a newer iteration j > i.
StaleGenNeverStallsNewIter ==
    ~iterStaleStall

\* 3. For every iteration, iter.finished and iter.stallCbDone != nil are mutually exclusive.
StallVsFinishMutualExclusion ==
    \A i \in IterIds : ~(iterFinished[i] /\ iterStallCb[i])

\* 4. A recorded stall is never dropped on concurrent doneCh close, runnerPanic
\*    is never read before doneCh closes, and runnerPanic is preserved when doneCh closed.
NoDroppedStallOrUnsyncedPanic ==
    ~iterStallDropped /\ ~iterUnsyncedPanicRead /\ ~iterRunnerPanicDropped

\* 5. After finishHostState retires an iteration, no leaked bubble goroutine mutates host state.
HostStateRetirementMonotonic ==
    ~iterHostMutatedAfterRetire

\* 6. watchdog.mu is a strict leaf lock (never held across iter.mu or hostGuard.mu).
NoLockOrderCycle ==
    ~lockCycleWitness

\* 7. Whenever executeIteration returns unrecoveredStall == FALSE (or Check continues
\*    to another iteration), no OnStall goroutine is still running.
OnStallBoundedOrUnrecovered ==
    ~leakedOnStallWitness

\* Liveness: once Check enters defer wd.stop(), wd.stop() eventually returns.
WatchdogStopTerminates ==
    (coordPC \in {"wd_stopping", "wd_waiting_idle"}) ~> (coordPC = "done")

=============================================================================
