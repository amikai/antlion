---
name: waitfor-notification
description: Formally verifies the cross-package WaitFor* notification protocol across all 12 servers in antlion's 11 protocol packages (broadcast close-before-replace, lock-coupled channel snapshot, generation-based cursor reset, out-of-order Seq seen-map scanning, ctx.Done rescan priority, and waiter liveness) with TLA+ (TLC). Use whenever editing or reviewing any server's WaitFor*, Reset*, Close, failServe, broadcastLocked, waitChanLocked, or record path.
---

# Cross-Package WaitFor\* Notification Protocol Verification

Checks the concurrent notification, generation-reset, out-of-order scanning, and cancellation protocol shared across all 12 servers in `antlion`'s 11 protocol packages with TLA+ (`TLC` `v1.7.4`) against synchronization facts extracted directly from the Go AST.

## Coverage and Sync Record

Pinned comment-stripped, receiver-scoped package AST SHA-256 digests for all 11 protocol packages live solely in `scripts/check.go` (`coveredScopes`), enforced in `go test ./.agents/verification` via `--drift-only` and in CI via `--strict-drift`. Comment edits, sans-IO codec edits, and intra-package file splits do not alter digests. Advance them only after `model/WaitForNotification.tla` matches the updated Go critical sections and passes `--thorough`.

- **Covered servers (12 servers across 11 protocol packages):**
  - Out-of-order `Seq` insertion (`seen[seq]` map, `after_select` `ctxErr` rescan):
    1. `dnstest.Server` (`WaitForQuery`, `ResetQueries`, `Close`, `failServe`, `finishQuery`, `broadcastLocked`, `waitChanLocked`)
    2. `modbustest.Server` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `handleConn`, `broadcastLocked`, `waitChanLocked`)
    3. `ntptest.Server` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `recordRequest`, `broadcastLocked`, `waitChanLocked`)
    4. `radiustest.Server` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `recordRequest`, `broadcastLocked`, `waitChanLocked`)
    5. `tacacstest.Server` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `recordRequest`, `broadcastLocked`, `waitChanLocked`)
  - Append-only insertion (slice cursor `next`/`scannedIdx`, `after_select` `ctxErr` rescan):
    6. `netconftest.Server` (`WaitForRPC`, `ResetRPCs`, `Close`, `serve`, `recordLocked`, `broadcastLocked`, `waitChanLocked`)
    7. `restconftest.Server` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `recordOversized`, `recordExchange`, `broadcastLocked`, `waitChanLocked`)
    8. `smtptest.Server` (`WaitFor`, `Reset`, `Close`, `failServe`, `record`, `broadcastLocked`, `waitChanLocked`)
    9. `sshtest.Server` (`WaitForCommand`, `ResetCommands`, `Close`, `serve`, `record`, `broadcastLocked`, `waitChanLocked`)
    10. `syslogtest.Server` (`WaitFor`, `Reset`, `Close`, `failServe`, `record`, `broadcastLocked`, `waitChanLocked`)
  - Append-only insertion (slice cursor `scannedIdx`, top-of-loop `before_lock` `ctxErr := ctx.Err()`):
    11. `snmptest.Agent` (`WaitForRequest`, `ResetRequests`, `Close`, `failServe`, `handleDatagram`, `broadcastLocked`, `waitChanLocked`)
    12. `snmptest.TrapReceiver` (`WaitFor`, `Reset`, `Close`, `failServe`, `recordTrap`, `broadcastLocked`, `waitChanLocked`)

Check whether covered files drifted from the pinned model digests (CI runs `--thorough --strict-drift`):

```sh
go run ./.agents/skills/waitfor-notification/scripts/check.go --strict-drift
```

## Run the Check

From the repository root, run:

```sh
go run ./.agents/skills/waitfor-notification/scripts/check.go
```

For the thorough sweep (`MaxRecords = 3`, `MaxResets = 2` across all server kinds and context-check styles), pass `--thorough`:

```sh
go run ./.agents/skills/waitfor-notification/scripts/check.go --thorough
```

`check.go` parses all 21 covered Go files across the 11 protocol packages with `go/ast`, extracts 8 cross-server synchronization facts into `CodeFacts.tla` in a temporary directory outside the repository, resolves pinned `tla2tools.jar` `v1.7.4` (SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`), and runs TLC.

To stage the TLA+ model, `CodeFacts.tla`, `WaitForNotificationChart.cfg`, and `WaitForNotificationView.mjs` in an external scratch folder and inspect the result or state diagram, export to a new folder outside the checkout and read every TLA+ result with the pstack `/statechart` skill:

```sh
go run ./.agents/skills/waitfor-notification/scripts/check.go --export-dir /tmp/waitfor-tla-stage
```

Each TLC invocation uses a unique metadata directory and removes it after success or failure. Reusing `--export-dir` preserves the staged model files.

Then run `/statechart` on `/tmp/waitfor-tla-stage/WaitForNotification.tla` (using `WaitForNotification.cfg` for counterexample shortest paths, or `WaitForNotificationChart.cfg` and `WaitForNotificationView.mjs` to draw the `<500`-state lifecycle chart).

## Verified Properties and Harms

### Safety Invariants

1. **`NoLostWakeup`:** Whenever a `WaitFor*` caller is parked in `select` on `<-ch`, any record, reset, close, or `failServe` that happened after the waiter's `mu` scan must have closed `ch`. Breaking channel close-before-replace (`BroadcastClosesBeforeReplace`), missing a broadcast on record (`RecordBroadcastsUnderMu`) or close/serve error (`CloseAndFailServeBroadcast`), or snapshotting `waitChanLocked()` outside `mu` (`WaitForSnapshotsChanUnderMu`) strands callers in `select` until timeout.
2. **`RecordWinsOverCancellation`:** If a matching record was already committed in server state when `ctx` was canceled (and was not wiped by a subsequent `Reset*`), `WaitFor*` never returns `ctx.Err()`. Returning directly from `case <-ctx.Done():` without looping back to scan under `mu`, or checking `ctxErr != nil` before evaluating the scanned `batch` (`WaitForRescansAfterCtxDone`), lets Go's random `select` choice drop an already-recorded match.
3. **`ResetAllowsPostResetMatch`:** After `Reset*` clears the recorded slice and increments the generation counter (`ResetIncrementsGenAndBroadcasts`), `WaitFor*` detects the generation mismatch under `mu` and resets its local slice index or `seen` set (`WaitForResetsCursorOnGenChange`). Missing either side lets a stale cursor (`next`/`scannedIdx > 0`) skip matching records stored after a reset.
4. **`OutOfOrderRecordNotSkipped`:** The five servers that insert records out of order by `Seq` (`dnstest`, `modbustest`, `ntptest`, `radiustest`, `tacacstest`) scan the full slice and track visited `Seq` values in a `seen` map rather than using a slice-length cursor (`OutOfOrderServersTrackSeenSeq`), and none of the seven slice-index servers use `slices.Insert`. Using a slice index on an out-of-order server silently skips any earlier-`Seq` record inserted below already-examined entries.
5. **`ValidTerminationResult`:** `WaitFor*` returns a match only when the predicate matched an entry in its scanned batch, returns `net.ErrClosed` only when the server is closed, returns `serveErr` only when a serve error was recorded, and returns `ctx.Err()` only when `ctx` was canceled.

### Temporal Progress Properties

Both the default and thorough checks verify liveness under `SPECIFICATION WaitForSpec` with explicit weak fairness only on the waiter resuming from a ready channel (`WaiterWakeOnChan`), waking on context cancellation (`WaiterWakeOnCtx`), and executing its scan/evaluate loop steps (`WaiterProgress`). The environment is never required to send records, reset, close, fail, or cancel.

1. **`WaiterEventuallyReturnsOnMatch`:** Whenever a matching record is stored in the server (and is not wiped by a subsequent `Reset*`), the waiter eventually terminates.
2. **`WaiterEventuallyReturnsOnAbort`:** Once `closed`, `serveErr`, or `ctxCanceled` becomes true, the waiter eventually terminates and never hangs in `select`.

## Bounds and Exclusions

- **Verified scope:** One concurrent `WaitFor*` caller interleaved arbitrarily with `Record`, `Reset*`, `Close`, `failServe`, and `CancelCtx` across both cursor modes (`out_of_order` `seen` map and `append_only` slice cursor) and both cancellation styles (`after_select` `ctxErr` and `snmptest` top-of-loop `before_lock` `ctxErr`).
  - Default (`WaitForNotification.cfg`): `MaxRecords = 2`, `MaxResets = 1` (`25,228` distinct states, `54,844` generated).
  - Thorough (`WaitForNotificationThorough.cfg`): `MaxRecords = 3`, `MaxResets = 2` (`253,940` distinct states, `611,458` generated).
  - Chart (`WaitForNotificationChart.cfg`): safety-only single-configuration lifecycle (`MaxRecords = 1`, `MaxResets = 1`, `append_only`, `after_select`, `AllowFailServe = FALSE`, `425` distinct states, `860` generated).
- **Fact grouping note:** `ResetIncrementsGenAndBroadcasts` checks slice clearing, generation increment, and `broadcastLocked()` under `mu`; the TLA+ model treats a `FALSE` value as a missing generation increment so `ResetAllowsPostResetMatch` is reported cleanly without being shadowed by `NoLostWakeup`.
- **Exclusions:** Multiple concurrent `WaitFor*` callers (all waiters share the same broadcast close-and-replace channel, so single-waiter wakeup and cursor safety generalize per waiter), predicate panics or re-entrant server calls inside `pred`, deep-copy detachment of recorded payloads, and `smtptest`/`syslogtest` count-based `Wait(ctx, n)` methods. Those are covered by per-package unit, `-race`, and `synctest` suites.

## Telling a Real Bug from Modeling Drift

1. Read the shortest counterexample path with `/statechart`.
2. Check the `AST detail:` lines printed by `check.go` to see which of the 12 servers failed which fact.
3. Reproduce the counterexample sequence against that server in a Go test (for example using `testing/synctest` or a deterministic hook in `<pkg>/wait_internal_test.go` or `<pkg>/server_test.go`).
4. If the Go test reproduces a hung waiter, skipped post-reset record, skipped out-of-order record, or `ctx.Err()` beating an already-committed match, the bug is in product code. Fix the server implementation (do not weaken the model or facts).
5. If an intentional refactor changed the Go syntax of an equivalent synchronization pattern (for example renaming a field or restructuring a helper) without weakening the guarantee, update `scripts/check.go` (and `model/WaitForNotification.tla` if the atomic steps changed), rerun `--thorough`, verify each mutated fact still triggers its expected TLC failure, and only then update the pinned SHA-256 digests in `scripts/check.go` so `--thorough --strict-drift` passes.
