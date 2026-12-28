---- MODULE WaitForNotification ----
EXTENDS Naturals, Sequences, FiniteSets, CodeFacts

\* Formal model of the cross-package WaitFor* notification protocol shared across
\* all 12 servers in testkit's 11 protocol packages:
\*   - Out-of-order Seq insertion (seen map, after-select ctxErr):
\*       dnstest.Server.WaitForQuery, modbustest.Server.WaitForRequest,
\*       ntptest.Server.WaitForRequest, radiustest.Server.WaitForRequest,
\*       tacacstest.Server.WaitForRequest
\*   - Append-only insertion (slice cursor, after-select ctxErr):
\*       netconftest.Server.WaitForRPC, restconftest.Server.WaitForRequest,
\*       smtptest.Server.WaitFor, sshtest.Server.WaitForCommand,
\*       syslogtest.Server.WaitFor
\*   - Append-only insertion (slice cursor, before-lock ctxErr):
\*       snmptest.Agent.WaitForRequest, snmptest.TrapReceiver.WaitFor

CONSTANTS
    MaxRecords,       \* Bound on total recorded entries across the trace
    MaxResets,        \* Bound on Reset*() calls
    ServerKinds,      \* Subset of {"out_of_order", "append_only"}
    CtxCheckStyles,   \* Subset of {"after_select", "before_lock"}
    AllowOutOfOrder,  \* TRUE to permit out-of-order Seq insertion in out_of_order servers
    AllowCancel,      \* TRUE to permit ctx cancellation
    AllowClose,       \* TRUE to permit Server.Close()
    AllowFailServe    \* TRUE to permit accept/read-loop failServe(err)

ASSUME MaxRecords \in Nat /\ MaxRecords >= 1
ASSUME MaxResets \in Nat
ASSUME ServerKinds \subseteq {"out_of_order", "append_only"} /\ ServerKinds # {}
ASSUME CtxCheckStyles \subseteq {"after_select", "before_lock"} /\ CtxCheckStyles # {}
ASSUME AllowOutOfOrder \in BOOLEAN
ASSUME AllowCancel \in BOOLEAN
ASSUME AllowClose \in BOOLEAN
ASSUME AllowFailServe \in BOOLEAN

SeqNums == 1..MaxRecords
RecordType == [seq : SeqNums, match : BOOLEAN]

VARIABLES
    \* Immutable configuration chosen in Init to cover all 12 servers in one sweep
    serverKind,           \* "out_of_order" or "append_only"
    ctxCheckStyle,        \* "after_select" or "before_lock"

    \* Server state (protected by mu)
    records,              \* Seq(RecordType) currently stored on server
    usedSeqs,             \* Subset of SeqNums already assigned (monotonic across Reset)
    gen,                  \* Generation counter incremented by Reset*
    resets,               \* Actual Reset* count (bounded by MaxResets even if gen fails to increment)
    closed,               \* Server.closed
    serveErr,             \* Server.serveErr # nil
    ctxCanceled,          \* ctx.Done() closed

    \* Waiter state
    wPC,                  \* "loop_start" | "pre_lock" | "eval_batch" | "select" | "done"
    wHaveGen,             \* local haveGen flag
    wGen,                 \* local gen snapshot
    wIdx,                 \* local slice index cursor (append_only, or broken out_of_order)
    wSeen,                \* local seen[seq] set (out_of_order when OutOfOrderServersTrackSeenSeq)
    wBatchHasMatch,       \* whether the batch scanned under mu contained a matching entry
    wClosed,              \* local snapshot of closed under mu
    wServeErr,            \* local snapshot of serveErr under mu
    wCtxErr,              \* local ctxErr
    wChState,             \* "none" | "open" | "closed" | "orphaned"
    wResult,              \* "none" | "matched" | "closed" | "serve_err" | "ctx_err"

    \* Ghost state for safety invariants
    eventSinceScan,       \* TRUE if Record/Reset/Close/FailServe ran after waiter's last mu scan
    matchCommittedAtCancel, \* TRUE if a matching record was already in records at CancelCtx (and not later Reset)
    outOfOrderInserted    \* TRUE if a record was inserted before an existing higher-Seq record since last Reset

serverVars == <<records, usedSeqs, gen, resets, closed, serveErr, ctxCanceled>>
waiterVars == <<wPC, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch, wClosed, wServeErr, wCtxErr, wChState, wResult>>
ghostVars  == <<eventSinceScan, matchCommittedAtCancel, outOfOrderInserted>>
cfgVars    == <<serverKind, ctxCheckStyle>>
vars       == <<cfgVars, serverVars, waiterVars, ghostVars>>

\* Effective cursor mode: out-of-order servers use seen_map iff OutOfOrderServersTrackSeenSeq holds.
UseSeenMap == serverKind = "out_of_order" /\ OutOfOrderServersTrackSeenSeq

HasMatch == \E i \in 1..Len(records) : records[i].match

\* Insert rec into sorted-by-seq sequence recs at its Seq-sorted index.
InsertBySeq(recs, rec) ==
    LET lower == {i \in 1..Len(recs) : recs[i].seq < rec.seq}
        pos   == IF lower = {} THEN 1 ELSE (CHOOSE k \in lower : \A j \in lower : j <= k) + 1
    IN  SubSeq(recs, 1, pos - 1) \o <<rec>> \o SubSeq(recs, pos, Len(recs))

\* Apply broadcastLocked() to waiter's channel snapshot.
\* If BroadcastClosesBeforeReplace is TRUE, an "open" channel becomes "closed".
\* If FALSE, replacing s.notify without closing the old channel orphans it forever.
BroadcastCh(chState) ==
    IF chState = "open"
    THEN IF BroadcastClosesBeforeReplace THEN "closed" ELSE "orphaned"
    ELSE chState

Init ==
    /\ serverKind \in ServerKinds
    /\ ctxCheckStyle \in CtxCheckStyles
    /\ records = << >>
    /\ usedSeqs = {}
    /\ gen = 0
    /\ resets = 0
    /\ closed = FALSE
    /\ serveErr = FALSE
    /\ ctxCanceled = FALSE
    /\ wPC = "loop_start"
    /\ wHaveGen = FALSE
    /\ wGen = 0
    /\ wIdx = 0
    /\ wSeen = {}
    /\ wBatchHasMatch = FALSE
    /\ wClosed = FALSE
    /\ wServeErr = FALSE
    /\ wCtxErr = FALSE
    /\ wChState = "none"
    /\ wResult = "none"
    /\ eventSinceScan = FALSE
    /\ matchCommittedAtCancel = FALSE
    /\ outOfOrderInserted = FALSE

\* ---------------------------------------------------------------------------
\* Server & Environment Actions (only while waiter has not yet returned)
\* ---------------------------------------------------------------------------

\* Record a new entry under mu.
\* Append-only servers assign the next monotonic Seq and append at the end.
\* Out-of-order servers may finish concurrent hooks in any Seq order and insert by Seq.
RecordEntry(seq, isMatch) ==
    /\ wPC # "done"
    /\ ~closed
    /\ seq \in SeqNums \ usedSeqs
    /\ IF serverKind = "append_only" \/ ~AllowOutOfOrder
       THEN seq = Cardinality(usedSeqs) + 1
       ELSE TRUE
    /\ LET rec == [seq |-> seq, match |-> isMatch]
           newRecs == IF serverKind = "out_of_order" /\ AllowOutOfOrder
                      THEN InsertBySeq(records, rec)
                      ELSE Append(records, rec)
           insertedBeforeTail ==
               Len(records) > 0 /\ seq < records[Len(records)].seq
       IN /\ records' = newRecs
          /\ usedSeqs' = usedSeqs \cup {seq}
          /\ wChState' = IF RecordBroadcastsUnderMu THEN BroadcastCh(wChState) ELSE wChState
          /\ eventSinceScan' = TRUE
          /\ outOfOrderInserted' = (outOfOrderInserted \/ insertedBeforeTail)
    /\ UNCHANGED <<cfgVars, gen, resets, closed, serveErr, ctxCanceled,
                   wPC, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch, wClosed, wServeErr, wCtxErr, wResult,
                   matchCommittedAtCancel>>

StepRecord == \E seq \in SeqNums, m \in BOOLEAN : RecordEntry(seq, m)

\* Reset* clears records, increments gen, and broadcasts under mu.
\* If ResetIncrementsGenAndBroadcasts is FALSE, gen fails to increment so stale
\* cursors skip post-reset matches.
ResetRecords ==
    /\ wPC # "done"
    /\ resets < MaxResets
    /\ records' = << >>
    /\ resets' = resets + 1
    /\ gen' = IF ResetIncrementsGenAndBroadcasts THEN gen + 1 ELSE gen
    /\ wChState' = BroadcastCh(wChState)
    /\ eventSinceScan' = TRUE
    /\ matchCommittedAtCancel' = FALSE
    /\ outOfOrderInserted' = FALSE
    /\ UNCHANGED <<cfgVars, usedSeqs, closed, serveErr, ctxCanceled,
                   wPC, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch, wClosed, wServeErr, wCtxErr, wResult>>

\* Server.Close() sets closed = TRUE and broadcasts under mu.
CloseServer ==
    /\ AllowClose
    /\ wPC # "done"
    /\ ~closed
    /\ closed' = TRUE
    /\ wChState' = IF CloseAndFailServeBroadcast THEN BroadcastCh(wChState) ELSE wChState
    /\ eventSinceScan' = TRUE
    /\ UNCHANGED <<cfgVars, records, usedSeqs, gen, resets, serveErr, ctxCanceled,
                   wPC, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch, wClosed, wServeErr, wCtxErr, wResult,
                   matchCommittedAtCancel, outOfOrderInserted>>

\* Serve loop encounters an unexpected accept/read error and calls failServe(err).
FailServe ==
    /\ AllowFailServe
    /\ wPC # "done"
    /\ ~closed
    /\ ~serveErr
    /\ serveErr' = TRUE
    /\ wChState' = IF CloseAndFailServeBroadcast THEN BroadcastCh(wChState) ELSE wChState
    /\ eventSinceScan' = TRUE
    /\ UNCHANGED <<cfgVars, records, usedSeqs, gen, resets, closed, ctxCanceled,
                   wPC, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch, wClosed, wServeErr, wCtxErr, wResult,
                   matchCommittedAtCancel, outOfOrderInserted>>

\* Caller cancels WaitFor*'s context.
CancelCtx ==
    /\ AllowCancel
    /\ wPC # "done"
    /\ ~ctxCanceled
    /\ ctxCanceled' = TRUE
    /\ matchCommittedAtCancel' = HasMatch
    /\ UNCHANGED <<cfgVars, records, usedSeqs, gen, resets, closed, serveErr,
                   waiterVars, eventSinceScan, outOfOrderInserted>>

\* ---------------------------------------------------------------------------
\* Waiter Actions
\* ---------------------------------------------------------------------------

\* snmptest style: read ctxErr := ctx.Err() at top of loop before acquiring mu.
WaiterReadCtxBeforeLock ==
    /\ wPC = "loop_start"
    /\ ctxCheckStyle = "before_lock"
    /\ wCtxErr' = ctxCanceled
    /\ wPC' = "pre_lock"
    /\ UNCHANGED <<cfgVars, serverVars, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch,
                   wClosed, wServeErr, wChState, wResult, ghostVars>>

\* Acquire mu, check generation counter, collect unseen batch, snapshot closed,
\* serveErr, and (when WaitForSnapshotsChanUnderMu) waitChanLocked(), then unlock mu.
WaiterScanUnderMu ==
    /\ \/ (wPC = "loop_start" /\ ctxCheckStyle = "after_select")
       \/ (wPC = "pre_lock"   /\ ctxCheckStyle = "before_lock")
    /\ LET genChanged == wHaveGen /\ (gen # wGen)
           effGen == IF ~wHaveGen THEN gen
                     ELSE IF genChanged /\ WaitForResetsCursorOnGenChange THEN gen
                     ELSE wGen
           effIdx == IF genChanged /\ WaitForResetsCursorOnGenChange THEN 0 ELSE wIdx
           effSeen == IF genChanged /\ WaitForResetsCursorOnGenChange THEN {} ELSE wSeen
           newIdxs == IF UseSeenMap
                      THEN {i \in 1..Len(records) : records[i].seq \notin effSeen}
                      ELSE (effIdx + 1)..Len(records)
           batchMatch == \E i \in newIdxs : records[i].match
           nextIdx == IF UseSeenMap THEN effIdx
                      ELSE IF effIdx < Len(records) THEN Len(records) ELSE effIdx
           nextSeen == IF UseSeenMap
                       THEN effSeen \cup {records[i].seq : i \in newIdxs}
                       ELSE effSeen
       IN /\ wHaveGen' = TRUE
          /\ wGen' = effGen
          /\ wIdx' = nextIdx
          /\ wSeen' = nextSeen
          /\ wBatchHasMatch' = batchMatch
          /\ wClosed' = closed
          /\ wServeErr' = serveErr
          /\ wChState' = IF WaitForSnapshotsChanUnderMu THEN "open" ELSE "none"
          /\ wPC' = "eval_batch"
          /\ eventSinceScan' = FALSE
    /\ UNCHANGED <<cfgVars, serverVars, wCtxErr, wResult, matchCommittedAtCancel, outOfOrderInserted>>

\* Evaluate batch predicates outside mu, then check terminal conditions, or park in select.
\* Covers both check orders across the 12 servers (ctxErr-first and closed/serveErr-first).
WaiterEvalAndPark ==
    /\ wPC = "eval_batch"
    /\ IF wBatchHasMatch
       THEN /\ wPC' = "done"
            /\ wResult' = "matched"
            /\ wChState' = "none"
       ELSE IF wClosed \/ wServeErr \/ wCtxErr
       THEN LET readyErrors ==
                    {r \in {"closed", "serve_err", "ctx_err"} :
                        \/ (r = "closed"    /\ wClosed)
                        \/ (r = "serve_err" /\ wServeErr)
                        \/ (r = "ctx_err"   /\ wCtxErr)}
            IN \E res \in readyErrors :
                /\ wPC' = "done"
                /\ wResult' = res
                /\ wChState' = "none"
       ELSE /\ wPC' = "select"
            /\ wResult' = "none"
            \* If WaitForSnapshotsChanUnderMu is FALSE, waitChanLocked() is called
            \* after unlocking mu and grabs the fresh open channel, losing prior broadcasts.
            /\ wChState' = IF WaitForSnapshotsChanUnderMu THEN wChState ELSE "open"
    /\ UNCHANGED <<cfgVars, serverVars, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch,
                   wClosed, wServeErr, wCtxErr, ghostVars>>

\* select picks case <-ch: when the snapshotted notify channel is closed.
WaiterWakeOnChan ==
    /\ wPC = "select"
    /\ wChState = "closed"
    /\ wPC' = "loop_start"
    /\ wChState' = "none"
    /\ UNCHANGED <<cfgVars, serverVars, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch,
                   wClosed, wServeErr, wCtxErr, wResult, ghostVars>>

\* select picks case <-ctx.Done(): when ctx is canceled.
\* Go's select chooses nondeterministically when both <-ch and <-ctx.Done() are ready.
WaiterWakeOnCtx ==
    /\ wPC = "select"
    /\ ctxCanceled
    /\ IF ~WaitForRescansAfterCtxDone
       THEN \* Broken fast-return in case <-ctx.Done(): skips final scan under mu.
            /\ wPC' = "done"
            /\ wResult' = "ctx_err"
            /\ wChState' = "none"
            /\ UNCHANGED wCtxErr
       ELSE /\ wPC' = "loop_start"
            /\ wChState' = "none"
            /\ wCtxErr' = IF ctxCheckStyle = "after_select" THEN TRUE ELSE wCtxErr
            /\ UNCHANGED wResult
    /\ UNCHANGED <<cfgVars, serverVars, wHaveGen, wGen, wIdx, wSeen, wBatchHasMatch,
                   wClosed, wServeErr, ghostVars>>

NoServerActionEnabled ==
    /\ Cardinality(usedSeqs) = MaxRecords
    /\ resets = MaxResets
    /\ (~AllowClose \/ closed)
    /\ (~AllowFailServe \/ closed \/ serveErr)
    /\ (~AllowCancel \/ ctxCanceled)

Done ==
    /\ \/ wPC = "done"
       \/ (wPC = "select" /\ wChState = "open" /\ ~ctxCanceled /\ ~closed /\ ~serveErr /\ ~HasMatch /\ NoServerActionEnabled)
    /\ UNCHANGED vars

Next ==
    \/ StepRecord
    \/ ResetRecords
    \/ CloseServer
    \/ FailServe
    \/ CancelCtx
    \/ WaiterReadCtxBeforeLock
    \/ WaiterScanUnderMu
    \/ WaiterEvalAndPark
    \/ WaiterWakeOnChan
    \/ WaiterWakeOnCtx
    \/ Done

\* Waiter progress steps once awake or scanning.
WaiterProgress ==
    \/ WaiterReadCtxBeforeLock
    \/ WaiterScanUnderMu
    \/ WaiterEvalAndPark

\* Weak fairness applies only to the waiter resuming/scanning when woken or canceled.
\* The environment is never required to send a record, reset, close, fail, or cancel.
WaitForSpec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(WaiterProgress)
    /\ WF_vars(WaiterWakeOnChan)
    /\ WF_vars(WaiterWakeOnCtx)

\* ---------------------------------------------------------------------------
\* Safety Invariants
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ serverKind \in ServerKinds
    /\ ctxCheckStyle \in CtxCheckStyles
    /\ usedSeqs \subseteq SeqNums
    /\ gen \in 0..MaxResets
    /\ resets \in 0..MaxResets
    /\ closed \in BOOLEAN
    /\ serveErr \in BOOLEAN
    /\ ctxCanceled \in BOOLEAN
    /\ wPC \in {"loop_start", "pre_lock", "eval_batch", "select", "done"}
    /\ wHaveGen \in BOOLEAN
    /\ wGen \in 0..MaxResets
    /\ wIdx \in 0..MaxRecords
    /\ wSeen \subseteq SeqNums
    /\ wBatchHasMatch \in BOOLEAN
    /\ wClosed \in BOOLEAN
    /\ wServeErr \in BOOLEAN
    /\ wCtxErr \in BOOLEAN
    /\ wChState \in {"none", "open", "closed", "orphaned"}
    /\ wResult \in {"none", "matched", "closed", "serve_err", "ctx_err"}
    /\ eventSinceScan \in BOOLEAN
    /\ matchCommittedAtCancel \in BOOLEAN
    /\ outOfOrderInserted \in BOOLEAN

\* 1. Whenever waiter is parked in select and a server mutation happened after its
\*    last mu scan, the snapshotted notify channel must be closed/ready.
NoLostWakeup ==
    (wPC = "select" /\ eventSinceScan) => (wChState = "closed")

\* 2. If a matching record was already committed when ctx was canceled (and not
\*    later wiped by Reset), WaitFor* must never return ctx.Err().
RecordWinsOverCancellation ==
    (matchCommittedAtCancel /\ wPC = "done") => (wResult # "ctx_err")

\* 3. After Reset clears records and advances gen, a post-reset matching record
\*    is never silently skipped due to a stale slice cursor or stale seen set.
ResetAllowsPostResetMatch ==
    (resets > 0 /\ wPC = "select" /\ ~eventSinceScan) => ~HasMatch

\* 4. When out-of-order insertion places a matching record below an already-scanned
\*    higher-Seq record, the waiter never skips it and stays parked missing it.
OutOfOrderRecordNotSkipped ==
    (serverKind = "out_of_order" /\ outOfOrderInserted /\ wPC = "select" /\ ~eventSinceScan) => ~HasMatch

\* 5. Termination result always reflects a genuine observed condition.
ValidTerminationResult ==
    wPC = "done" =>
        /\ wResult \in {"matched", "closed", "serve_err", "ctx_err"}
        /\ (wResult = "matched")   => wBatchHasMatch
        /\ (wResult = "closed")    => closed
        /\ (wResult = "serve_err") => serveErr
        /\ (wResult = "ctx_err")   => ctxCanceled

\* ---------------------------------------------------------------------------
\* Temporal Progress Properties
\* ---------------------------------------------------------------------------

\* 1. If a matching record is stored and not wiped by a subsequent Reset, the
\*    waiter eventually terminates (never hangs in select).
WaiterEventuallyReturnsOnMatch ==
    HasMatch ~> (wPC = "done" \/ ~HasMatch)

\* 2. Once closed, serveErr, or ctxCanceled becomes TRUE, the waiter eventually
\*    terminates (never hangs in select).
WaiterEventuallyReturnsOnAbort ==
    (closed \/ serveErr \/ ctxCanceled) ~> (wPC = "done")
====
