---- MODULE WiretestFaultTeardown ----
EXTENDS Naturals, FiniteSets, TLC, CodeFacts

CONSTANTS
    Callers,
    Subsystems,
    HasResetVals,
    ResetUnsupportedVals,
    UnderlyingErrVals,
    AllowedOps,
    ResetOnDisconnectVals

VARIABLES
    subsystem,
    hasReset,
    resetUnsupported,
    underlyingErr,
    resetOnDisconnect,
    closeMu,
    closedUnderlying,
    closeErr,
    everClosedUnderlying,
    recordedCloseErr,
    closeInFlight,
    gateClosed,
    disconnectReset,
    closeOrDisconnectStarted,
    underlyingCloseCount,
    underlyingResetAcceptedCount,
    tdPC,
    tdOp,
    tdUseReset,
    tdAllowFallback,
    tdWaitWoken,
    tdRunClosed,
    tdRunErr,
    tdRetClosed,
    tdRetErr,
    coDone,
    coDoneClosed,
    coErr,
    coFnCount,
    coPC,
    coRetErr

cfgVars == <<subsystem, hasReset, resetUnsupported, underlyingErr, resetOnDisconnect>>
fcSharedVars == <<
    closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
    closeInFlight, gateClosed, disconnectReset, closeOrDisconnectStarted,
    underlyingCloseCount, underlyingResetAcceptedCount
>>
fcCallerVars == <<
    tdPC, tdOp, tdUseReset, tdAllowFallback, tdWaitWoken,
    tdRunClosed, tdRunErr, tdRetClosed, tdRetErr
>>
coVars == <<coDone, coDoneClosed, coErr, coFnCount, coPC, coRetErr>>

vars == <<
    subsystem, hasReset, resetUnsupported, underlyingErr, resetOnDisconnect,
    closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
    closeInFlight, gateClosed, disconnectReset, closeOrDisconnectStarted,
    underlyingCloseCount, underlyingResetAcceptedCount,
    tdPC, tdOp, tdUseReset, tdAllowFallback, tdWaitWoken,
    tdRunClosed, tdRunErr, tdRetClosed, tdRetErr,
    coDone, coDoneClosed, coErr, coFnCount, coPC, coRetErr
>>

Init ==
    /\ subsystem \in Subsystems
    /\ underlyingErr \in UnderlyingErrVals
    /\ IF subsystem = "faultconn"
       THEN /\ hasReset \in HasResetVals
            /\ resetUnsupported \in IF hasReset THEN ResetUnsupportedVals ELSE {FALSE}
            /\ resetOnDisconnect \in IF "disconnect" \in AllowedOps THEN ResetOnDisconnectVals ELSE {FALSE}
       ELSE /\ hasReset = FALSE
            /\ resetUnsupported = FALSE
            /\ resetOnDisconnect = FALSE
    /\ closeMu = "free"
    /\ closedUnderlying = FALSE
    /\ closeErr = "none"
    /\ everClosedUnderlying = FALSE
    /\ recordedCloseErr = "none"
    /\ closeInFlight = FALSE
    /\ gateClosed = FALSE
    /\ disconnectReset = FALSE
    /\ closeOrDisconnectStarted = FALSE
    /\ underlyingCloseCount = 0
    /\ underlyingResetAcceptedCount = 0
    /\ tdPC = [c \in Callers |-> "idle"]
    /\ tdOp = [c \in Callers |-> "none"]
    /\ tdUseReset = [c \in Callers |-> FALSE]
    /\ tdAllowFallback = [c \in Callers |-> FALSE]
    /\ tdWaitWoken = [c \in Callers |-> FALSE]
    /\ tdRunClosed = [c \in Callers |-> FALSE]
    /\ tdRunErr = [c \in Callers |-> "none"]
    /\ tdRetClosed = [c \in Callers |-> FALSE]
    /\ tdRetErr = [c \in Callers |-> "none"]
    /\ coDone = FALSE
    /\ coDoneClosed = FALSE
    /\ coErr = "none"
    /\ coFnCount = 0
    /\ coPC = [c \in Callers |-> "idle"]
    /\ coRetErr = [c \in Callers |-> "none"]

\* (*FaultConn).Close locks f.mu, snapshots disconnectReset, closes the gate,
\* unlocks f.mu, and calls teardownUnderlying(useReset, true).
StartClose(c) ==
    /\ subsystem = "faultconn"
    /\ "close" \in AllowedOps
    /\ tdPC[c] = "idle"
    /\ gateClosed' = TRUE
    /\ closeOrDisconnectStarted' = TRUE
    /\ tdPC' = [tdPC EXCEPT ![c] = "enter"]
    /\ tdOp' = [tdOp EXCEPT ![c] = "close"]
    /\ tdUseReset' = [tdUseReset EXCEPT ![c] = disconnectReset]
    /\ tdAllowFallback' = [tdAllowFallback EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<
            cfgVars, closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
            closeInFlight, disconnectReset, underlyingCloseCount, underlyingResetAcceptedCount,
            tdWaitWoken, tdRunClosed, tdRunErr, tdRetClosed, tdRetErr,
            coVars
       >>

\* (*FaultConn).recordTransferred triggers disconnectLocked under f.mu when
\* DisconnectAfterBytes is reached. If the gate was already closed or
\* disconnected, disconnectLocked returns false and teardownUnderlying is skipped.
StartDisconnect(c) ==
    /\ subsystem = "faultconn"
    /\ "disconnect" \in AllowedOps
    /\ tdPC[c] = "idle"
    /\ IF ~gateClosed
       THEN /\ gateClosed' = TRUE
            /\ disconnectReset' = resetOnDisconnect
            /\ closeOrDisconnectStarted' = TRUE
            /\ tdPC' = [tdPC EXCEPT ![c] = "enter"]
            /\ tdOp' = [tdOp EXCEPT ![c] = "disconnect"]
            /\ tdUseReset' = [tdUseReset EXCEPT ![c] = resetOnDisconnect]
            /\ tdAllowFallback' = [tdAllowFallback EXCEPT ![c] = TRUE]
            /\ UNCHANGED <<tdRetClosed, tdRetErr>>
       ELSE /\ tdPC' = [tdPC EXCEPT ![c] = "done"]
            /\ tdOp' = [tdOp EXCEPT ![c] = "disconnect"]
            /\ tdRetClosed' = [tdRetClosed EXCEPT ![c] = FALSE]
            /\ tdRetErr' = [tdRetErr EXCEPT ![c] = "none"]
            /\ UNCHANGED <<gateClosed, disconnectReset, closeOrDisconnectStarted, tdUseReset, tdAllowFallback>>
    /\ UNCHANGED <<
            cfgVars, closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
            closeInFlight, underlyingCloseCount, underlyingResetAcceptedCount,
            tdWaitWoken, tdRunClosed, tdRunErr,
            coVars
       >>

\* (*FaultConn).Reset calls teardownUnderlying(true, false) before touching the
\* faultGate so an unsupported Reset leaves the FaultConn open.
StartReset(c) ==
    /\ subsystem = "faultconn"
    /\ "reset" \in AllowedOps
    /\ tdPC[c] = "idle"
    /\ tdPC' = [tdPC EXCEPT ![c] = "enter"]
    /\ tdOp' = [tdOp EXCEPT ![c] = "reset"]
    /\ tdUseReset' = [tdUseReset EXCEPT ![c] = TRUE]
    /\ tdAllowFallback' = [tdAllowFallback EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<
            cfgVars, fcSharedVars,
            tdWaitWoken, tdRunClosed, tdRunErr, tdRetClosed, tdRetErr,
            coVars
       >>

\* (*FaultConn).teardownUnderlying checks static Reset/SetLinger support before
\* inspecting f.closedUnderlying / f.closeInFlight under f.closeMu.
TeardownInspect(c) ==
    /\ subsystem = "faultconn"
    /\ tdPC[c] = "enter"
    /\ closeMu = "free"
    /\ IF tdUseReset[c] /\ ~hasReset /\ ~tdAllowFallback[c] /\ ResetUnsupportedLeavesFaultConnOpen
       THEN /\ tdRetClosed' = [tdRetClosed EXCEPT ![c] = FALSE]
            /\ tdRetErr' = [tdRetErr EXCEPT ![c] = "unsupported"]
            /\ tdPC' = [tdPC EXCEPT ![c] = "post_reset"]
            /\ UNCHANGED <<closeInFlight, tdWaitWoken>>
       ELSE IF TeardownSerializesInFlightAndCachesResult /\ closedUnderlying
            THEN /\ tdRetClosed' = [tdRetClosed EXCEPT ![c] = TRUE]
                 /\ tdRetErr' = [tdRetErr EXCEPT ![c] = closeErr]
                 /\ tdPC' = [tdPC EXCEPT ![c] = IF tdOp[c] = "reset" THEN "post_reset" ELSE "done"]
                 /\ UNCHANGED <<closeInFlight, tdWaitWoken>>
            ELSE IF TeardownSerializesInFlightAndCachesResult /\ closeInFlight
                 THEN /\ tdPC' = [tdPC EXCEPT ![c] = "wait"]
                      /\ tdWaitWoken' = [tdWaitWoken EXCEPT ![c] = FALSE]
                      /\ UNCHANGED <<closeInFlight, tdRetClosed, tdRetErr>>
                 ELSE /\ closeInFlight' = TRUE
                      /\ tdPC' = [tdPC EXCEPT ![c] = "run"]
                      /\ UNCHANGED <<tdWaitWoken, tdRetClosed, tdRetErr>>
    /\ UNCHANGED <<
            cfgVars, closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
            gateClosed, disconnectReset, closeOrDisconnectStarted,
            underlyingCloseCount, underlyingResetAcceptedCount,
            tdOp, tdUseReset, tdAllowFallback, tdRunClosed, tdRunErr,
            coVars
       >>

TeardownWakeFromWait(c) ==
    /\ subsystem = "faultconn"
    /\ tdPC[c] = "wait"
    /\ tdWaitWoken[c]
    /\ tdPC' = [tdPC EXCEPT ![c] = "enter"]
    /\ tdWaitWoken' = [tdWaitWoken EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<
            cfgVars, fcSharedVars,
            tdOp, tdUseReset, tdAllowFallback, tdRunClosed, tdRunErr, tdRetClosed, tdRetErr,
            coVars
       >>

\* (*FaultConn).runTeardown body running resetFn() (which returns (unsupported, err)
\* for rc.Reset() or SetLinger(0)+Close(), so a Close() returning ErrUnsupported
\* after SetLinger(0) succeeded never takes the unsupported branch) or f.c.Close()
\* outside f.closeMu.
TeardownRunUnderlying(c) ==
    /\ subsystem = "faultconn"
    /\ tdPC[c] = "run"
    /\ IF tdUseReset[c] /\ hasReset
       THEN IF ~resetUnsupported
            THEN /\ underlyingResetAcceptedCount' = underlyingResetAcceptedCount + 1
                 /\ underlyingCloseCount' = underlyingCloseCount
                 /\ tdRunClosed' = [tdRunClosed EXCEPT ![c] = TRUE]
                 /\ tdRunErr' = [tdRunErr EXCEPT ![c] = underlyingErr]
            ELSE IF ~tdAllowFallback[c] /\ ResetUnsupportedLeavesFaultConnOpen
                 THEN /\ underlyingResetAcceptedCount' = underlyingResetAcceptedCount
                      /\ underlyingCloseCount' = underlyingCloseCount
                      /\ tdRunClosed' = [tdRunClosed EXCEPT ![c] = FALSE]
                      /\ tdRunErr' = [tdRunErr EXCEPT ![c] = "unsupported"]
                 ELSE /\ underlyingResetAcceptedCount' = underlyingResetAcceptedCount
                      /\ underlyingCloseCount' = underlyingCloseCount + 1
                      /\ tdRunClosed' = [tdRunClosed EXCEPT ![c] = TRUE]
                      /\ tdRunErr' = [tdRunErr EXCEPT ![c] = underlyingErr]
       ELSE /\ underlyingResetAcceptedCount' = underlyingResetAcceptedCount
            /\ underlyingCloseCount' = underlyingCloseCount + 1
            /\ tdRunClosed' = [tdRunClosed EXCEPT ![c] = TRUE]
            /\ tdRunErr' = [tdRunErr EXCEPT ![c] = underlyingErr]
    /\ tdPC' = [tdPC EXCEPT ![c] = "finish"]
    /\ UNCHANGED <<
            cfgVars, closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
            closeInFlight, gateClosed, disconnectReset, closeOrDisconnectStarted,
            tdOp, tdUseReset, tdAllowFallback, tdWaitWoken, tdRetClosed, tdRetErr,
            coVars
       >>

\* (*FaultConn).runTeardown deferred cleanup under f.closeMu.
TeardownFinishDefer(c) ==
    /\ subsystem = "faultconn"
    /\ tdPC[c] = "finish"
    /\ closeMu = "free"
    /\ tdRetClosed' = [tdRetClosed EXCEPT ![c] = tdRunClosed[c]]
    /\ tdRetErr' = [tdRetErr EXCEPT ![c] = tdRunErr[c]]
    /\ tdPC' = [tdPC EXCEPT ![c] = IF tdOp[c] = "reset" THEN "post_reset" ELSE "done"]
    /\ IF RunTeardownDefersClearAndCloseInFlight
       THEN /\ IF tdRunClosed[c]
               THEN /\ closedUnderlying' = TRUE
                    /\ closeErr' = tdRunErr[c]
                    /\ everClosedUnderlying' = TRUE
                    /\ recordedCloseErr' = IF everClosedUnderlying THEN recordedCloseErr ELSE tdRunErr[c]
               ELSE UNCHANGED <<closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr>>
            /\ closeInFlight' = FALSE
            /\ tdWaitWoken' = [k \in Callers |-> IF tdPC[k] = "wait" THEN TRUE ELSE tdWaitWoken[k]]
       ELSE UNCHANGED <<closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr, closeInFlight, tdWaitWoken>>
    /\ UNCHANGED <<
            cfgVars, closeMu, gateClosed, disconnectReset, closeOrDisconnectStarted,
            underlyingCloseCount, underlyingResetAcceptedCount,
            tdOp, tdUseReset, tdAllowFallback, tdRunClosed, tdRunErr,
            coVars
       >>

\* Post-teardown gate update in (*FaultConn).Reset.
ResetPostGate(c) ==
    /\ subsystem = "faultconn"
    /\ tdPC[c] = "post_reset"
    /\ IF tdRetClosed[c]
       THEN gateClosed' = TRUE
       ELSE gateClosed' = IF ResetUnsupportedLeavesFaultConnOpen THEN gateClosed ELSE TRUE
    /\ tdPC' = [tdPC EXCEPT ![c] = "done"]
    /\ UNCHANGED <<
            cfgVars, closeMu, closedUnderlying, closeErr, everClosedUnderlying, recordedCloseErr,
            closeInFlight, disconnectReset, closeOrDisconnectStarted,
            underlyingCloseCount, underlyingResetAcceptedCount,
            tdOp, tdUseReset, tdAllowFallback, tdWaitWoken, tdRunClosed, tdRunErr, tdRetClosed, tdRetErr,
            coVars
       >>

\* (*closeOnce).do entry under c.mu.
CloseOnceStart(c) ==
    /\ subsystem = "closeonce"
    /\ coPC[c] = "idle"
    /\ IF coDone
       THEN /\ coPC' = [coPC EXCEPT ![c] = "wait"]
            /\ UNCHANGED coDone
       ELSE /\ coDone' = TRUE
            /\ coPC' = [coPC EXCEPT ![c] = "run"]
    /\ UNCHANGED <<cfgVars, fcSharedVars, fcCallerVars, coDoneClosed, coErr, coFnCount, coRetErr>>

\* (*closeOnce).do winner runs fn(), caches c.err, and defers close(done).
CloseOnceRunFinish(c) ==
    /\ subsystem = "closeonce"
    /\ coPC[c] = "run"
    /\ coFnCount' = coFnCount + 1
    /\ coErr' = IF CloseOnceClosesDoneAndCachesErr THEN underlyingErr ELSE "none"
    /\ coRetErr' = [coRetErr EXCEPT ![c] = underlyingErr]
    /\ coDoneClosed' = CloseOnceClosesDoneAndCachesErr
    /\ coPC' = [coPC EXCEPT ![c] = "done"]
    /\ UNCHANGED <<cfgVars, fcSharedVars, fcCallerVars, coDone>>

\* (*closeOnce).do waiter returns cached c.err once done is closed.
CloseOnceWaitFinish(c) ==
    /\ subsystem = "closeonce"
    /\ coPC[c] = "wait"
    /\ coDoneClosed
    /\ coRetErr' = [coRetErr EXCEPT ![c] = coErr]
    /\ coPC' = [coPC EXCEPT ![c] = "done"]
    /\ UNCHANGED <<cfgVars, fcSharedVars, fcCallerVars, coDone, coDoneClosed, coErr, coFnCount>>

AllDone ==
    /\ (subsystem = "faultconn" => \A c \in Callers : tdPC[c] = "done")
    /\ (subsystem = "closeonce" => \A c \in Callers : coPC[c] = "done")

Done ==
    /\ AllDone
    /\ UNCHANGED vars

TeardownProgress(c) ==
    \/ TeardownInspect(c)
    \/ TeardownWakeFromWait(c)
    \/ TeardownRunUnderlying(c)
    \/ TeardownFinishDefer(c)
    \/ ResetPostGate(c)

CloseOnceProgress(c) ==
    \/ CloseOnceRunFinish(c)
    \/ CloseOnceWaitFinish(c)

StepStartClose == \E c \in Callers : StartClose(c)
StepStartDisconnect == \E c \in Callers : StartDisconnect(c)
StepStartReset == \E c \in Callers : StartReset(c)
StepTeardownInspect == \E c \in Callers : TeardownInspect(c)
StepTeardownWakeFromWait == \E c \in Callers : TeardownWakeFromWait(c)
StepTeardownRunUnderlying == \E c \in Callers : TeardownRunUnderlying(c)
StepTeardownFinishDefer == \E c \in Callers : TeardownFinishDefer(c)
StepResetPostGate == \E c \in Callers : ResetPostGate(c)
StepCloseOnceStart == \E c \in Callers : CloseOnceStart(c)
StepCloseOnceRunFinish == \E c \in Callers : CloseOnceRunFinish(c)
StepCloseOnceWaitFinish == \E c \in Callers : CloseOnceWaitFinish(c)

Next ==
    \/ StepStartClose
    \/ StepStartDisconnect
    \/ StepStartReset
    \/ StepTeardownInspect
    \/ StepTeardownWakeFromWait
    \/ StepTeardownRunUnderlying
    \/ StepTeardownFinishDefer
    \/ StepResetPostGate
    \/ StepCloseOnceStart
    \/ StepCloseOnceRunFinish
    \/ StepCloseOnceWaitFinish
    \/ Done

\* Weak fairness applies only to already-started teardown and closeOnce calls.
\* Idle callers are never forced to start.
FaultTeardownSpec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A c \in Callers : WF_vars(TeardownProgress(c))
    /\ \A c \in Callers : WF_vars(CloseOnceProgress(c))

NoDoubleUnderlyingTeardown ==
    /\ underlyingCloseCount + underlyingResetAcceptedCount <= 1
    /\ Cardinality({c \in Callers : tdPC[c] \in {"run", "finish"}}) <= 1
    /\ coFnCount <= 1

NoStrandedTeardownWaiter ==
    /\ (closeInFlight => Cardinality({c \in Callers : tdPC[c] \in {"run", "finish"}}) = 1)
    /\ (\A c \in Callers : (tdPC[c] = "wait" /\ ~closeInFlight) => tdWaitWoken[c])
    /\ (coDone => (coDoneClosed \/ \E c \in Callers : coPC[c] = "run"))
    /\ (\A c \in Callers : (coPC[c] = "wait" /\ ~coDoneClosed) => \E k \in Callers : coPC[k] = "run")

TeardownResultMonotonicAndExact ==
    /\ (everClosedUnderlying => (closedUnderlying /\ closeErr = recordedCloseErr /\ closeErr # "none"))
    /\ (\A c \in Callers :
            (tdPC[c] = "done" /\ tdRetClosed[c]) =>
                (closedUnderlying /\ tdRetErr[c] = closeErr))
    /\ (\A c \in Callers :
            (coPC[c] = "done") =>
                (coDoneClosed /\ coRetErr[c] = coErr /\ coErr # "none"))
    /\ ((subsystem = "faultconn" /\ ~closeOrDisconnectStarted /\ (~hasReset \/ resetUnsupported)) =>
            (~closedUnderlying /\ ~gateClosed))

FaultTeardownEventuallyCompletes ==
    /\ \A c \in Callers :
            (tdPC[c] \in {"enter", "wait", "run", "finish", "post_reset"}) ~> (tdPC[c] = "done")
    /\ \A c \in Callers :
            (coPC[c] \in {"wait", "run"}) ~> (coPC[c] = "done")
====
