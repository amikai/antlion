---------------------------- MODULE ExploreUnwind ----------------------------
EXTENDS Naturals

(*
 * Formal model of wiretest/explore's scenario and per-cleanup goroutine
 * unwinding in runBody, runCleanups, runOneCleanup, and collectIterResult
 * (wiretest/explore/iter.go, t.go).
 *
 * Models Go's exact defer LIFO semantics, including runtime.Goexit() canceling
 * an active panic while outer defers still execute with recover() == nil.
 *)

CONSTANTS
    MaxCleanups,
    AllowNestedCleanup

INSTANCE CodeFacts

Outcomes == {
    "normal", "user_panic", "contract_panic", "contract_panic_swallowed",
    "fail_now", "skip_now", "bare_goexit"
}

VARIABLES
    pc,
    scenarioOutcome,
    anyUserPanic,
    anyContractPanic,
    anyBareGoexit,
    activePanic,
    goexiting,
    scenarioBareGoexitPending,
    bodyFinished,
    cleanupsLeft,
    nestedUsed,
    failedFlag,
    skippedFlag,
    contractPanicSet,
    recordedPanic,
    recordedAssert,
    resultSkipped,
    resultFailures,
    resultRepanic

vars == <<
    pc, scenarioOutcome, anyUserPanic, anyContractPanic, anyBareGoexit,
    activePanic, goexiting, scenarioBareGoexitPending, bodyFinished,
    cleanupsLeft, nestedUsed, failedFlag, skippedFlag, contractPanicSet,
    recordedPanic, recordedAssert, resultSkipped, resultFailures, resultRepanic
>>

Init ==
    /\ pc = "scenario"
    /\ scenarioOutcome = "none"
    /\ anyUserPanic = FALSE
    /\ anyContractPanic = FALSE
    /\ anyBareGoexit = FALSE
    /\ activePanic = "none"
    /\ goexiting = FALSE
    /\ scenarioBareGoexitPending = FALSE
    /\ bodyFinished = FALSE
    /\ cleanupsLeft \in 0..MaxCleanups
    /\ nestedUsed = FALSE
    /\ failedFlag = FALSE
    /\ skippedFlag = FALSE
    /\ contractPanicSet = FALSE
    /\ recordedPanic = FALSE
    /\ recordedAssert = FALSE
    /\ resultSkipped = FALSE
    /\ resultFailures = FALSE
    /\ resultRepanic = FALSE

\* runScenario(fn, x) exits with one of the possible Go termination outcomes.
ScenarioExit(out) ==
    /\ pc = "scenario"
    /\ scenarioOutcome' = out
    /\ anyUserPanic' = (anyUserPanic \/ out = "user_panic")
    /\ anyContractPanic' = (anyContractPanic \/ out \in {"contract_panic", "contract_panic_swallowed"})
    /\ anyBareGoexit' = (anyBareGoexit \/ out = "bare_goexit")
    /\ activePanic' =
           IF out \in {"user_panic", "contract_panic"} THEN out ELSE "none"
    /\ goexiting' = (out \in {"fail_now", "skip_now", "bare_goexit"})
    /\ scenarioBareGoexitPending' = (out = "bare_goexit")
    /\ failedFlag' = (failedFlag \/ out = "fail_now")
    /\ recordedAssert' = (recordedAssert \/ out = "fail_now")
    /\ skippedFlag' = (skippedFlag \/ out = "skip_now")
    /\ contractPanicSet' =
           (contractPanicSet \/ (out \in {"contract_panic", "contract_panic_swallowed"} /\ ContractPanicStoredBeforePanic))
    /\ pc' = "after_scenario"
    /\ UNCHANGED <<bodyFinished, cleanupsLeft, nestedUsed, recordedPanic,
                   resultSkipped, resultFailures, resultRepanic>>

\* Inner defer between runScenario(fn, x) and defer iter.runCleanups(recordPanic).
\* Captures scenario panics (when ScenarioPanicCapturedBeforeCleanups holds) and
\* bare runtime.Goexit() (when BareGoexitCheckedViaExpectedCount holds) before
\* cleanups execute.
AfterScenario ==
    /\ pc = "after_scenario"
    /\ LET capturedUser == (ScenarioPanicCapturedBeforeCleanups /\ activePanic = "user_panic")
           capturedContract == (ScenarioPanicCapturedBeforeCleanups /\ activePanic = "contract_panic")
           capturedBareGoexit == (BareGoexitCheckedViaExpectedCount /\ scenarioBareGoexitPending)
           nextPanic == IF capturedUser \/ capturedContract THEN "none" ELSE activePanic
       IN
       /\ activePanic' = nextPanic
       /\ scenarioBareGoexitPending' = (scenarioBareGoexitPending /\ ~capturedBareGoexit)
       /\ failedFlag' = (failedFlag \/ capturedUser \/ capturedBareGoexit)
       /\ recordedPanic' = (recordedPanic \/ capturedUser)
       /\ recordedAssert' = (recordedAssert \/ capturedBareGoexit)
       /\ contractPanicSet' = (contractPanicSet \/ capturedContract)
       /\ IF cleanupsLeft > 0 THEN
              /\ pc' = "running_cleanup"
              /\ UNCHANGED bodyFinished
          ELSE
              /\ bodyFinished' = (nextPanic = "none" /\ ~goexiting)
              /\ pc' = "outer_defer"
       /\ UNCHANGED <<scenarioOutcome, anyUserPanic, anyContractPanic,
                      anyBareGoexit, goexiting, cleanupsLeft, nestedUsed,
                      skippedFlag, resultSkipped, resultFailures, resultRepanic>>

\* Execute the next LIFO cleanup via iter.runOneCleanup(fn, recordPanic).
\* Go runtime rule: calling runtime.Goexit() while a panic is actively unwinding
\* aborts the active panic (recover() == nil in outer defers).
\* When CleanupCapturesPanic is TRUE, runOneCleanup recovers each cleanup's panic
\* immediately before subsequent cleanups run. When BareGoexitCheckedViaExpectedCount
\* is TRUE, runOneCleanup also records bare Goexit immediately via expectedGoexits.
RunOneCleanup(cOut, addNested) ==
    /\ pc = "running_cleanup"
    /\ cleanupsLeft > 0
    /\ (~addNested \/ (AllowNestedCleanup /\ ~nestedUsed))
    /\ LET popped == cleanupsLeft - 1
           nextLeft == IF addNested THEN popped + 1 ELSE popped
           capUser == (CleanupCapturesPanic /\ cOut = "user_panic")
           capContract == (CleanupCapturesPanic /\ cOut = "contract_panic")
           capBare == (BareGoexitCheckedViaExpectedCount /\ cOut = "bare_goexit")
           nextPanic ==
               CASE cOut = "user_panic" -> IF capUser THEN activePanic ELSE "user_panic"
                 [] cOut = "contract_panic" -> IF capContract THEN activePanic ELSE "contract_panic"
                 [] cOut \in {"fail_now", "skip_now", "bare_goexit"} -> "none"
                 [] OTHER -> activePanic
           nextGoexit == (goexiting \/ cOut \in {"fail_now", "skip_now", "bare_goexit"})
           abortedRemaining ==
               /\ ~RunCleanupsResumesOnPanicOrGoexit
               /\ (cOut \in {"fail_now", "skip_now", "bare_goexit"}
                   \/ (cOut \in {"user_panic", "contract_panic"} /\ ~CleanupCapturesPanic))
       IN
       /\ cleanupsLeft' = nextLeft
       /\ nestedUsed' = (nestedUsed \/ addNested)
       /\ anyUserPanic' = (anyUserPanic \/ cOut = "user_panic")
       /\ anyContractPanic' = (anyContractPanic \/ cOut \in {"contract_panic", "contract_panic_swallowed"})
       /\ anyBareGoexit' = (anyBareGoexit \/ cOut = "bare_goexit")
       /\ activePanic' = nextPanic
       /\ goexiting' = nextGoexit
       /\ failedFlag' = (failedFlag \/ cOut = "fail_now" \/ capUser \/ capBare)
       /\ recordedPanic' = (recordedPanic \/ capUser)
       /\ recordedAssert' = (recordedAssert \/ cOut = "fail_now" \/ capBare)
       /\ skippedFlag' = (skippedFlag \/ cOut = "skip_now")
       /\ contractPanicSet' =
              (contractPanicSet \/ capContract \/ (cOut \in {"contract_panic", "contract_panic_swallowed"} /\ ContractPanicStoredBeforePanic))
       /\ IF nextLeft > 0 /\ ~abortedRemaining THEN
              /\ pc' = "running_cleanup"
              /\ UNCHANGED bodyFinished
          ELSE
              /\ bodyFinished' = (nextPanic = "none" /\ ~nextGoexit)
              /\ pc' = "outer_defer"
       /\ UNCHANGED <<scenarioOutcome, scenarioBareGoexitPending,
                      resultSkipped, resultFailures, resultRepanic>>

\* Outer defer in runBody.
OuterDefer ==
    /\ pc = "outer_defer"
    /\ IF activePanic = "contract_panic" THEN
           /\ contractPanicSet' = TRUE
           /\ activePanic' = "none"
           /\ UNCHANGED <<failedFlag, recordedPanic, recordedAssert>>
       ELSE IF activePanic = "user_panic" THEN
           /\ failedFlag' = TRUE
           /\ recordedPanic' = TRUE
           /\ activePanic' = "none"
           /\ UNCHANGED <<contractPanicSet, recordedAssert>>
       ELSE
           UNCHANGED <<activePanic, failedFlag, contractPanicSet, recordedPanic, recordedAssert>>
    /\ pc' = "collect"
    /\ UNCHANGED <<scenarioOutcome, anyUserPanic, anyContractPanic,
                   anyBareGoexit, goexiting, scenarioBareGoexitPending,
                   bodyFinished, cleanupsLeft, nestedUsed, skippedFlag,
                   resultSkipped, resultFailures, resultRepanic>>

\* executeIteration contractPanic check + collectIterResult.
CollectResult ==
    /\ pc = "collect"
    /\ resultRepanic' = contractPanicSet
    /\ resultFailures' = (recordedPanic \/ recordedAssert)
    /\ resultSkipped' =
           IF CollectIterResultFailureBeatsSkip
           THEN (skippedFlag /\ ~failedFlag)
           ELSE skippedFlag
    /\ pc' = "done"
    /\ UNCHANGED <<scenarioOutcome, anyUserPanic, anyContractPanic,
                   anyBareGoexit, activePanic, goexiting,
                   scenarioBareGoexitPending, bodyFinished, cleanupsLeft,
                   nestedUsed, failedFlag, skippedFlag, contractPanicSet,
                   recordedPanic, recordedAssert>>

Done ==
    /\ pc = "done"
    /\ UNCHANGED vars

Next ==
    \/ \E out \in Outcomes : ScenarioExit(out)
    \/ AfterScenario
    \/ \E cOut \in Outcomes, addNested \in BOOLEAN : RunOneCleanup(cOut, addNested)
    \/ OuterDefer
    \/ CollectResult
    \/ Done

UnwindSpec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Invariants (general across scenario AND cleanup outcomes)
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ pc \in {"scenario", "after_scenario", "running_cleanup", "outer_defer", "collect", "done"}
    /\ scenarioOutcome \in ({"none"} \cup Outcomes)
    /\ anyUserPanic \in BOOLEAN
    /\ anyContractPanic \in BOOLEAN
    /\ anyBareGoexit \in BOOLEAN
    /\ activePanic \in {"none", "user_panic", "contract_panic"}
    /\ goexiting \in BOOLEAN
    /\ scenarioBareGoexitPending \in BOOLEAN
    /\ bodyFinished \in BOOLEAN
    /\ cleanupsLeft \in 0..(MaxCleanups + 1)
    /\ nestedUsed \in BOOLEAN
    /\ failedFlag \in BOOLEAN
    /\ skippedFlag \in BOOLEAN
    /\ contractPanicSet \in BOOLEAN
    /\ recordedPanic \in BOOLEAN
    /\ recordedAssert \in BOOLEAN
    /\ resultSkipped \in BOOLEAN
    /\ resultFailures \in BOOLEAN
    /\ resultRepanic \in BOOLEAN

\* 1. A bare runtime.Goexit() in scenario or any cleanup always fails and is never masked as skipped.
BareGoexitAlwaysFails ==
    (pc = "done" /\ anyBareGoexit)
        => ((resultFailures \/ resultRepanic) /\ ~resultSkipped)

\* 2. An apiContractPanic in scenario or any cleanup always propagates out of executeIteration.
ContractPanicAlwaysPropagates ==
    (pc = "done" /\ anyContractPanic)
        => resultRepanic

\* 3. All registered cleanups (including nested ones) drain before outer defer runs.
CleanupsAlwaysDrain ==
    (pc \in {"outer_defer", "collect", "done"})
        => cleanupsLeft = 0

\* 4. Recorded failures always beat SkipNow in collectIterResult.
FailureBeatsSkip ==
    (pc = "done" /\ (recordedPanic \/ recordedAssert))
        => ~resultSkipped

\* 5. A panic in scenario or any cleanup is never masked into a passing skipped run.
PanicNeverMaskedAsSkipped ==
    (pc = "done" /\ anyUserPanic)
        => (~resultSkipped /\ (resultFailures \/ resultRepanic))

\* 6. A panic in scenario or any cleanup never loses its FailurePanic record.
PanicNeverDroppedByCleanup ==
    (pc = "done" /\ anyUserPanic)
        => (recordedPanic \/ resultRepanic)

=============================================================================
