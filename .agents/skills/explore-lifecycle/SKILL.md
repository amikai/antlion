---
name: explore-lifecycle
description: Formally verifies wiretest/explore's cross-bubble iteration lifecycle, wall-clock watchdog refcounting and stop liveness, OnStall grace recovery, host-state retirement lock order, and scenario panic/Goexit/Cleanup unwinding with TLA+ (TLC). Use whenever editing or reviewing wiretest/explore/watchdog.go, iter.go, t.go (host state or Fail/Skip/Cleanup), or explore.go's Check loop.
---

# `wiretest/explore` Iteration Lifecycle, Watchdog & Unwinding Verification

Checks the two concurrency and unwinding protocols at the heart of `wiretest/explore` with TLA+ (`TLC` `v1.7.4`) against 18 synchronization and control-flow facts extracted directly from the merged Go AST of `wiretest/explore`:

1. **`ExploreWatchdog.tla`** — Cross-bubble wall-clock watchdog (`watchdog.go`), `executeIteration` coordinator (`iter.go`), `OnStall` grace recovery, and `hostStateGuard` retirement (`t.go`, `explore.go`).
2. **`ExploreUnwind.tla`** — Scenario goroutine `defer` LIFO cleanup, panic, `apiContractPanic`, `FailNow`, `SkipNow`, and `runtime.Goexit()` unwinding (`iter.go`, `t.go`).

## Coverage and Sync Record

- **Last confirmed sync commit:** `e132f1527b0dbaf53ba3a7ff9eb7530b37d239eb`
- **Covered files (`wiretest/explore/`):**
  - `watchdog.go`: `(*watchdog).arm`, `disarm`, `stopTimerLocked`, `releaseInFlightLocked`, `stop`, `check`, `runOnStallCallback`
  - `iter.go`: `executeIteration`, `collectIterResult`, `(*iterState).markFinished`, `recordStall`, `recordStallCallbackPanic`, `stallCallbackDone`, `recordFailure`, `ensureFailureRecorded`, `runCleanups`, `runOneCleanup`, `finishHostState`, `decideChooser`
  - `t.go`: `(*T).exitGoroutine`, `TempDir`, `ArtifactDir`, `Setenv`, `Chdir`, `Fail`, `Fatal`, `Fatalf`, `FailNow`, `Skip`, `Skipf`, `SkipNow`, `Cleanup`, `OnStall`, `recordWatermark`, `(*hostStateGuard).ensureArtifactDir`
  - `explore.go`: `Check` (`newWatchdog`, `defer wd.stop()`, `unrecoveredStall` shrink and loop guards), `(*hostStateGuard).ensureParallelAllowedLocked`, `cleanup`
- **Pinned AST digest:** Stored in `scripts/check.go` (`coveredScopes`, SHA-256 `213739ad41c9d8f4db0dd238398b84e824e86f49d10c146bb71d13e0352b0e98`), enforced without Java by `go test ./.agents/verification` via `--drift-only` and in CI via `--strict-drift`. Uses an `Exclude` scope + `checkscope.ParseMergedScope`, so moving helpers across covered files does not break extraction and newly added files in `wiretest/explore/` are automatically included.
- **Advancing the sync record:** Move the sync commit above and the pinned SHA-256 digest in `scripts/check.go` forward **only after** confirming that `ExploreWatchdog.tla`, `ExploreUnwind.tla`, and the AST extractors in `scripts/check.go` accurately describe the modified code and rerunning `--thorough --strict-drift`.

Check whether covered files drifted from the pinned digest:

```sh
go run ./.agents/skills/explore-lifecycle/scripts/check.go --drift-only
```

## Run the Check

From the repository root (prefix with `mise exec java@temurin-21 --` when `java` is not on `PATH`):

```sh
go run ./.agents/skills/explore-lifecycle/scripts/check.go
```

For the thorough sweep (`MaxIters = 2, MaxReschedules = 1` for `ExploreWatchdog`; `MaxCleanups = 2, AllowNestedCleanup = TRUE` for `ExploreUnwind`), pass `--thorough --strict-drift`:

```sh
go run ./.agents/skills/explore-lifecycle/scripts/check.go --thorough --strict-drift
```

Use `--model ExploreWatchdog` (`watchdog`), `--model ExploreUnwind` (`unwind`), or `--model all` to select models. `check.go` parses the covered `wiretest/explore` scope via `checkscope.ParseMergedScope`, writes `CodeFacts.tla` into a temporary staging directory outside the repository, resolves pinned `tla2tools.jar` `v1.7.4` (SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`), and runs TLC.

To export the staged models, extracted `CodeFacts.tla`, chart configs, and view modules to a scratch folder outside the checkout:

```sh
go run ./.agents/skills/explore-lifecycle/scripts/check.go --export-dir /tmp/explore-tla-stage
```

Read every TLA+ result with the pstack `/statechart` skill on the exported `ExploreWatchdog.tla` or `ExploreUnwind.tla` (using the default `.cfg` for shortest counterexample paths, or `ExploreWatchdogChart.cfg` + `ExploreWatchdogView.mjs` and `ExploreUnwindChart.cfg` + `ExploreUnwindView.mjs` to draw the `<500`-state lifecycle diagrams).

## Verified Properties and Harms

### `ExploreWatchdog` Safety Invariants

1. **`ExactInFlightAccounting`:** `watchdog.inFlight` always equals the exact number of live timers plus running `w.check` callbacks, never goes negative, and has drained to 0 whenever `wd.stop()` returns (`ArmIncrementsGenAndInFlight`, `StopTimerReleasesOnlyOnStop`, `StopWaitsForInFlightZero`).
2. **`StaleGenNeverStallsNewIter`:** A late `w.check` callback from iteration `i` never records a stall against iteration `i+1`. Weakening the `||` guard on `w.gen != gen || !w.active || w.fired || w.iter != iter` (`CheckGuardsGenActiveFiredIter`) injects spurious `FailureStall` failures into subsequent iterations.
3. **`StallVsFinishMutualExclusion`:** For every iteration, `iter.finished` and `iter.stallCbDone != nil` are never both true. Breaking `markFinished` or `recordStall` mutual exclusion (`MarkFinishedAndRecordStallMutEx`) lets a stall fire after the iteration already completed cleanly.
4. **`NoDroppedStallOrUnsyncedPanic`:** A recorded stall is never silently dropped when `doneCh` closes concurrently, `runnerPanic` is never read before `doneCh` closes, and `runnerPanic` (`FailureDeadlock`) is still recorded when `doneCh` closed before `OnStall` grace expired (`ExecuteChecksStallAfterDone`, `StallEarlyReturnOnlyWhenNotDone`).
5. **`HostStateRetirementMonotonic`:** After `finishHostState` sets `iter.hostRetired = true`, no leaked bubble goroutine can mutate process environment variables, working directory, or allocate uncleaned temp/artifact directories (`HostStateChecksRetiredUnderGuardMu`).
6. **`NoLockOrderCycle`:** `watchdog.mu` is a strict leaf lock (never held across `iter.recordStall`, `iter.currentBubbleTag`, `iter.mu`, or `hostGuard.mu`, including `*Locked` helpers) (`WatchdogMuIsLeafLock`).
7. **`OnStallBoundedOrUnrecovered`:** Whenever `executeIteration` returns `unrecoveredStall == false` (or `Check` continues to another iteration or shrink attempt), no `OnStall` goroutine from that iteration is still running (`GraceTimeoutMarksUnrecoveredWhenCbPending`, `CheckLoopStopsOnUnrecoveredAndDisarms`).

### `ExploreWatchdog` Temporal Progress

1. **`WatchdogStopTerminates`:** Once `Check` enters `defer wd.stop()`, `wd.stop()` eventually returns under weak fairness on in-flight `w.check` callbacks and wakeup (`ReleaseClosesIdleChOnZero`). Losing the `close(w.idleCh)` wakeup hangs `go test` until the outer test timeout kills the binary.

### `ExploreUnwind` Safety Invariants

1. **`BareGoexitAlwaysFails`:** Calling `runtime.Goexit()` directly without `Fail`/`Skip` on `*explore.T` in either the scenario or any `Cleanup` always records a failure and is never masked as skipped (`BareGoexitCheckedViaExpectedCount`).
2. **`ContractPanicAlwaysPropagates`:** An `apiContractPanic` raised during scenario execution, any cleanup, or `OnStall` always sets `iter.contractPanic` and re-panics out of `executeIteration` on both exit paths, even if user code swallows the panic (`ContractPanicStoredBeforePanic`).
3. **`CleanupsAlwaysDrain`:** Every registered `x.Cleanup` (including nested cleanups registered during cleanup) executes before the outer defer finishes (`RunCleanupsResumesOnPanicOrGoexit`).
4. **`FailureBeatsSkip`:** When both a failure and `SkipNow` are recorded, `collectIterResult` reports the iteration as failed rather than skipped (`CollectIterResultFailureBeatsSkip`).
5. **`PanicNeverMaskedAsSkipped`:** A panic in `runScenario(fn, x)` or any `Cleanup` is never turned into a passing skipped run (`skipped == true`, zero failures) (`ScenarioPanicCapturedBeforeCleanups`, `CleanupCapturesPanic`).
6. **`PanicNeverDroppedByCleanup`:** A panic in `runScenario(fn, x)` or any `Cleanup` never loses its `FailurePanic` record and stack trace when a subsequent `Cleanup` calls `x.FailNow()`, `x.Fatalf()`, or `runtime.Goexit()` (`ScenarioPanicCapturedBeforeCleanups`, `CleanupCapturesPanic`).

## Bounds and Exclusions

- **`ExploreWatchdog` bounds:**
  - Default (`ExploreWatchdog.cfg`): `MaxIters = 2`, `MaxReschedules = 0`, `AllowLeakedHostOp = TRUE`, `CheckStopLiveness = TRUE` (`15,829` distinct states).
  - Thorough (`ExploreWatchdogThorough.cfg`): `MaxIters = 2`, `MaxReschedules = 1`, `AllowLeakedHostOp = TRUE`, `CheckStopLiveness = TRUE` (`62,505` distinct states).
  - Chart (`ExploreWatchdogChart.cfg`): `MaxIters = 1`, `MaxReschedules = 0`, `AllowLeakedHostOp = FALSE`, `CheckStopLiveness = FALSE` (`209` distinct states).
- **`ExploreUnwind` bounds:**
  - Default (`ExploreUnwind.cfg`): `MaxCleanups = 2`, `AllowNestedCleanup = FALSE` (`285` distinct states).
  - Thorough (`ExploreUnwindThorough.cfg`): `MaxCleanups = 2`, `AllowNestedCleanup = TRUE` (`672` distinct states).
  - Chart (`ExploreUnwindChart.cfg`): `MaxCleanups = 1`, `AllowNestedCleanup = FALSE` (`115` distinct states).
- **Exclusions:** Real wall-clock timing accuracy of `time.AfterFunc` and `graceTimer`, stack-trace string formatting (`formatStallStacks`), `synctest` internal bubble scheduler behavior, fault-point `Chooser` budget / `Conn.waitStall` concurrency, and BFS/`ddmin` strategy search logic. Those are covered by `wiretest/explore`'s unit, `-race`, and subprocess suites.

## Telling a Real Bug from Modeling Drift

1. Export the staged files with `--export-dir` and read every result with `/statechart` to see the shortest counterexample path in plain words.
2. Check the `AST detail:` lines printed by `check.go` to see which Go function and guard caused a fact to become `false`.
3. Reproduce the counterexample sequence directly against `wiretest/explore` in a Go test.
4. If the Go test reproduces the broken invariant (for example, a leaked `OnStall` callback running concurrently with the next iteration, a scenario panic masked as skipped, a hung `wd.stop()`, or post-retirement host mutation), the bug is in product code — fix `wiretest/explore`, never weaken the model or invariants.
5. If an intentional refactor preserved the guarantee using different Go syntax (for example renaming a helper or restructuring a lock scope), update the AST check in `scripts/check.go` (and the `.tla` model if atomic steps changed), rerun `--thorough`, confirm each broken variant still fails TLC, and only then advance the sync commit in this file and the pinned SHA-256 digest in `scripts/check.go` so `--thorough --strict-drift` passes.
