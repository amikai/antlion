---
name: wiretest-synchronization
description: Formally verifies wiretest's three-layer architecture (wiretest/internal/core, wiretest/internal/streamctl, wiretest Layer 1A switch, and wiretest fault-wrapper teardown) with TLA+ and TLC across lock ordering, lazy scheduling, timer preemption, partition isolation, bounded TCP accept backlog, host crash/pause semantics, shared endpoint gate synchronization, wrapper teardown, and testing/synctest progress. Run whenever editing or reviewing synchronization, scheduling, TCP dial queue, host lifecycle, gate, or fault-teardown code under wiretest/.
---

# Wiretest three-layer synchronization, scheduler, teardown, dial queue, and gate verification

This skill checks the concurrent synchronization, virtual-clock packet scheduling, underlying connection teardown, multi-dial queueing, and shared endpoint gate protocols of `wiretest` with TLA+ and `TLC` `v1.7.4`. It runs five models — `WiretestSync.tla`, `WiretestScheduler.tla`, `WiretestFaultTeardown.tla`, `WiretestDialQueue.tla`, and `StreamctlGate.tla` — over 61 synchronization facts extracted directly from the Go AST across the three verification layers (`S13`, `D5`, `D7`, `D13`, `D14`, `D15`).

Layer 1B policy and trace code (`wiretest/policy.go`, `wiretest/trace.go`, `wiretest/types.go`, `wiretest/fault_listener.go`) is intentionally **outside** `coveredScopes` pinned AST digests (`D5`).

## Coverage and sync record

Pinned comment-stripped, declaration-sorted package AST SHA-256 digests live solely in `scripts/check.go` (`coveredScopes`), enforced in `go test ./.agents/verification` via `--drift-only` and in CI with `--strict-drift`. Comment edits and intra-scope declaration moves between files do not alter digests. Advance them only after all five models match the updated Go critical sections and pass `--thorough`. When covered code changes without a recheck, run `/maintain-formal-verification-skill`.

- **Layer 0 Core (`wiretest/internal/core/`):**
  - `notify.go`: `NotifyChan`, `WaitDeadline`, `WaitDeadline7`.
  - `heap.go`: `EventHeap.Push`, `EventHeap.DrainDue`, `Scheduler.EnsureStartedLocked`, `Scheduler.CloseLocked`, `Scheduler.Wait`, `Scheduler.run`.
  - `packet_queue.go`: `PacketQueue.TryPush`, `PacketQueue.Clear`.
  - `pipe.go`: `NewPipePair`, `newPairCloseTracker`, `(*PipeEnd).lockHalves`, `Read`, `AcquireWriter`, `WaitWritable`, `CommitWrite`, `ReleaseWriteReservation`, `WriteErr`, `(*pipeHalf).localReadErrLocked`, `writeStateErrLocked`, `waitWriteReady`, `flushDueLocked`, `noteReadReset`, `noteWriteReset`.
  - `pipe_lifecycle.go`: `Close`, `CloseRead`, `CloseWriteAt`, `AbortPeer`, `Disconnect`, `AbortLocal`, `SetWriteBlocked`, `SetDeadline`, `Snapshot`, `(*pipeHalf).discardReadLocked`, `closeReadLocked`, `closeWriteImmediateLocked`, `resetReadLocked`, `resetWriteLocked`, `enqueueDeferredResetLocked`, `freezeInflightLocked`, `rebaseInflightLocked`.
- **Shared endpoint gate (`D13`):**
  - `wiretest/internal/streamctl/gate.go`: `Gate`, `notifyChan`, `waitDeadline7`, `PreTransferHook`, `SetDisconnectResetHook`, `DisconnectReset`, `Fail`, `Stall`, `ArmDrop`, `ClearDropIfToken`, `ClearDropOnRelease`, `(*dirState).markClosedLocked`, `markClosedLocked`, `markDisconnectedLocked`, `MarkClosed`, `MarkDisconnected`, `SyncFromBase`, `mergeDirLocked`, `inspectLocked`, `dirStateErrLocked`, `AcquireDir`, `ReleaseDir`.
- **Layer 1A Switch (`wiretest/`):**
  - `host.go`: `(*Host).Crash`, `(*Host).Pause`, `(*Host).Resume`, `(*Host).Isolate`, `(*Host).Rejoin`.
  - `packet.go`: point-to-point `PacketConn` backed by `core.PacketQueue` and `core.NotifyChan`/`core.WaitDeadline`.
  - `pipe.go`: `StreamConn` (`Close`, `Read`, `Write` two-phase reserved writes outside core locks, `PreTransferHook` invocation outside `Gate.mu`, `BaseWake` stall waits, `LifeAborted` -> `GateAborted` mapping, `SetDisconnectResetHook`, no `*Net` field).
  - `net.go`: `Net`, `Close`, `snapshotConnHooksLocked`, `runHandshakeHooks`, `runAcceptHooks`.
  - `net_dial.go`: `(*pendingTCPDial).ended`, `(tcpDialQueue).refuseLocked`, `resolveDialTargets`, `dialTCP`, `waitHandshakeDelayLocked`, `dialFailure`, `recordTCPBlockedTimeoutLocked`, `releaseClientPortLocked`.
  - `net_listener.go`: `listenOnHost`, `removeStream`, `(*StreamListener).Accept`, `(*StreamListener).Close`.
  - `net_packet.go`: `scheduleReleasedLocked`, `flushDueLocked`, `deliverLocked`, `(*PacketEndpoint).TryReadFrom`, `ReadFrom`, `writeTo`, `sendToOneTarget`, `Close`, `closeLocked`, `SetDeadline`, `SetReadDeadline`.
  - `net_topology.go`: `setHostPaused`, `crashHost`, `SetPartition`, `Isolate`, `Rejoin`, `Hold`, `Release`, `ReleaseAll`, `Heal`, `HealAll`, `RefuseDials`, `syncActiveStreamsLocked`, `syncOneStreamLocked`, `applyHealResets`, `syncPendingDialsLocked`, `refusePendingDialsLocked`.
- **Layer 2 Wrapper teardown (`S11`):**
  - `wiretest/fault_conn.go`: `(*FaultConn).waitStallUnlock`, `disconnectDropLocked`, `teardownDropUnlock`, `finishDropUnlock`, `Fail`, `Stall`, `DropNext`, `teardownUnderlying`, `runTeardown`, `recordTransferred`, `Read`, `Write`, `Close`, `resetUnderlyingConn`, `Reset`.
  - `wiretest/fault.go`: `waitDeadline`, `(*closeOnce).do` (reuses `core.NotifyChan`).
  - `wiretest/fault_packet.go`: `(*FaultPacketConn).Close`, `closeUnderlying`.

Check whether covered files drifted from the pinned digests:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --strict-drift
```

## Run the check

Run the fast default check for all five models from the repository root:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go
```

Before you commit edits to covered files, run the thorough sweep for all five models with strict drift detection:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --thorough --strict-drift
```

`scripts/check.go` is self-contained so `go run ./.agents/skills/wiretest-synchronization/scripts/check.go` works directly. It parses the seventeen covered Go files with `go/parser` and `go/ast`, writes `CodeFacts.tla` into a temporary directory outside the repository, verifies `tla2tools.jar` `v1.7.4` against SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`, and runs TLC with deadlock detection enabled.

To inspect a counterexample or render a lifecycle diagram, stage the model files and `CodeFacts.tla` in a scratch directory outside the repository:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --export-dir /tmp/wiretest-tla-stage
```

## Verified properties and harms

`WiretestSync.tla` verifies Layer 0 `core.PipeEnd` and Layer 1A `Net` stream synchronization:

1. **NoLockOrderCycle.** `core.PipeEnd.lockHalves` acquires `order 0 -> 1`. `pipeHalf`, `PipeEnd`, and `StreamConn` hold no `*Net` field and never call `tracker.fire` or `Net.mu` under `pipeHalf.mu`. `pairCloseTracker.fire` and `(*Net).Close` stream teardown run after releasing locks. No non-`Net` struct stores `context.Context`, and `wiretest/net*.go` never reads caller contexts under `Net.mu`.
2. **NoSynctestBusySpin.** `(*core.PipeEnd).Read` nils `writeClosedCh` and `readable` when `blocked`, and nils `writeClosedCh` when `writeClosed && len(inflight) > 0`. `AcquireWriter` and `WaitWritable` nil `readClosedCh` when `revBlocked || readClosed`.
3. **PartitionBlackholeIsolation.** Active partitions and host pauses gate peer bytes, `io.EOF`, `ECONNRESET`, and `EPIPE` (`writeStateErrLocked` requires `!revBlocked` for `readReset` and `!blocked && !revBlocked` for `EPIPE`).
4. **NoStrandedWaiterAfterHealOrClose.** `SetWriteBlocked` notifies `readWake`/`writeWake` when unblocking either direction and clears `deadBytes` plus wakes `writable` when both open; `resetReadLocked`/`resetWriteLocked` and `noteReadReset`/`noteWriteReset` notify peer wakes; all `Net` unblock/pause methods call `syncActiveStreamsLocked` and `core.NotifyChan(&n.partWake)`.
5. **ObservedSignalPersists.** Sticky `readErr`/`writeErr` survive subsequent partitions; `Read` and `AcquireWriter`/`WaitWritable`/`CommitWrite` carry observed resets to the opposite half after unlocking.
6. **HalfCloseAndResetSemantics.** Enforces `CoreWriteTwoPhaseReserved` (`WaitWritable` flushes due unblocked chunks when a finite cap is set or the reader has closed and reserves against `backpressureUsedLocked()` — `buf.Len() + deadBytes + reservedBytes`, plus `inflightBytes` only when `blocked`; `CommitWrite` releases and clamps `deliverAt >= lastDeliverAt`; `StreamConn.Write` calls `planOutbound` outside core locks), `CoreBlockingFreezeAndRebase` (`freezeInflightLocked`/`rebaseInflightLocked` on `blocked` transitions, plus clearing `peerResetPending` and delivering `readReset` when a peer `CloseRead` wipes blocked inflight before heal), `CoreAbortLocalKeepsPeerOpen` (`AbortLocal` is a no-op after close/disconnect, reports `LifeAborted` + `AbortErr`, discards outbound `inflight` and clears `finQueued` without closing peer channels, causing phantom EOF, or firing `tracker`), `InflightPreservedBeforeEOF`, `InflightDeadBytesAccountedOnClose` (a hidden read close or reset discards payloads but preserves their sizes and delivery times for backpressure, including later writes), `ResetAfterCloseIsNoOp`, `AdmitWithinCap` (each reservation is bounded by available space, even when earlier delayed bytes may later bring occupancy above `BufMax`), and `localReadErrLocked` precedence (`net.ErrClosed` -> `readLocalAbortErr` -> `ErrCanceled` -> `os.ErrDeadlineExceeded`).
   TLC tracks pending and ready counts separately and checks their total against discarded bytes. The Go tests `TestStreamHiddenReadCloseBackpressure` and `TestPipeHiddenCloseUnlimitedRetiresDueChunks` check delivery timing, partial healing and cleanup of expired records.
7. **AcceptClaimsLiveDial.** `(*pendingTCPDial).ended` covers `closeErr`, `ctxDone`, and `blocked && blockedDone`; `dialTCP` checks `n.closed || ln.closed || pd.ended() || cliCrashed` before queuing established connections onto `ln.pending`.
8. **StreamRegistryCleanOnTeardown.** `newPairCloseTracker` initializes count 4, half closes/resets and deferred-FIN flushes decrement, `removeStream` deletes from `streams` and releases owned `tcpClientPorts` via `releaseClientPortLocked`, and `Net.Close` clears both.
9. **OnAcceptHookOutsideNetMu.** `dialTCP` runs `StreamPolicyFactory` and `runHandshakeHooks` (inside a panic-cleanup `defer`) and `StreamListener.Accept` invokes `runAcceptHooks` strictly outside `Net.mu` and `StreamListener.mu`, incrementing `Dialed` only after the post-handshake check succeeds; `n.policyFactory` is never invoked while holding `Net.mu`. `Net.Close` clears `n.connHooks` under `Net.mu` and closes active streams (including backlog connections) outside `Net.mu`.

`WiretestScheduler.tla` verifies caller-locked `core.EventHeap`, lazy `core.Scheduler`, and `PacketEndpoint`:

1. **NoSchedulerCloseDeadlock.** `(*core.Scheduler).run` defers `s.wg.Done()` and exits on `<-s.closedCh` in both selects; `(*Net).Close` closes `n.closedCh`, calls `n.sched.CloseLocked()`, unlocks `n.mu`, then calls `n.sched.Wait()`.
2. **NoSchedulerBusySpin.** Both `select` statements in `(*core.Scheduler).run` snapshot `wake := s.wake` under `s.mu` and block without a `default` branch.
3. **LazySchedulerOnlyForDelayedPackets.** `sendToOneTarget` and `scheduleReleasedLocked` call `n.flushDueLocked(now)` before `n.sched.EnsureStartedLocked`.
4. **NoMissedTimerPreemption.** `(*core.EventHeap).Push` reports `preempted := !hadHead || at.Before(prevHead)`, and `EnsureStartedLocked` notifies `s.wake` whenever `preempted`.
5. **NoStrandedPacketOrReader.** `TryReadFrom` and `ReadFrom` flush due events under `Net.mu`; `ReadFrom` snapshots `dl`, `readable`, `readWake`, `closedCh`, and `netClosedCh` before unlock and calls `core.WaitDeadline`; `SetDeadline`/`SetReadDeadline` notify `readWake`; `closeLocked` clears `core.PacketQueue` and closes `closedCh`.
6. **QueueBoundAndDeliveryAccounting.** `deliverLocked` uses `(*core.PacketQueue).TryPush(msg, qCap)`; `Release`/`ReleaseAll` clear covered hold rules before collecting and forwarding to `scheduleReleasedLocked`; `scheduleReleasedLocked` counts blocked releases under `Partitioned`.
7. **OnPacketHookOutsideNetMu.** `writeTo` invokes `PreFanout` and `sendToOneTarget` invokes `PostFanout` strictly outside `Net.mu`, then re-locks and re-checks close, deadline, and `isBlockedByPartOrPauseLocked` before incrementing `Sent`/`Partitioned`. `Net.Close` clears `n.packetPolicies` under `Net.mu`.

`WiretestFaultTeardown.tla` verifies `wiretest` fault-wrapper teardown serialization (`fault_conn.go`, `fault.go`, `fault_packet.go`):

1. **NoDoubleUnderlyingTeardown.** Concurrent `Close`, `Reset`, `DisconnectAfterBytes` (`recordTransferred`), and `DropNext` (`teardownDropUnlock`/`finishDropUnlock`/`Write`) serialize through `closeMu`/`closeInFlight`, and `(*closeOnce).do` invokes `fn` at most once.
2. **NoStrandedTeardownWaiter.** `(*FaultConn).runTeardown` defer clears `closeInFlight` and closes `inFlight` under `closeMu`; `(*closeOnce).do` unlocks before `<-done` and defers `close(done)`.
3. **TeardownResultMonotonicAndExact.** `closedUnderlying` and `closeErr` remain monotonic; `resetUnderlyingConn` returns `(unsupported, err)` and unsupported `Reset` without fallback leaves `wiretest.FaultConn` and its `streamctl.Gate` open.

`WiretestDialQueue.tla` verifies multi-dial ordering, D14 bounded accept backlog, D15 host crash/pause, and `resolveDialTargets`:

1. **PendingFIFOAndNoHOLBlocking.** `StreamListener.Accept` pops `l.pending[0]` directly in FIFO order (every entry in `l.pending` is already established per `D14`) and enforces `D14BoundedBacklogAndHandshakeOrder` (`len(ln.pending) + ln.handshaking <= ln.backlog` across unlocked `OnHandshake`).
2. **MultiDialBlockedTimeoutAccounting.** `dialTCP` calls `recordTCPBlockedTimeoutLocked(pd)` on `blockedDone` timeout; `StreamListener.Close` refuses open `SYN_PENDING` dials with `ECONNREFUSED`, sets `pd.ln = nil` for blocked dials, and aborts established backlog connections with `ECONNRESET` outside `l.net.mu`.
3. **ResolveCancellationAndNoLeak.** `resolveDialTargets` runs `res.LookupNetIP` outside `Net.mu`, cancels via `context.AfterFunc(closeCtx, ...)`, drains `if !stop() { <-done }`, and re-checks `n.closed` after lookup; `Net.Close` calls `n.closeCancel()`.
4. **RefusedUnblockedDialNeverSucceeds.** `RefuseDials` and `syncActiveStreamsLocked` call `refusePendingDialsLocked` across `blockedDials`; enforces `D15HostCrashAndPauseSemantics` (`Host.Crash` clears `hs.paused`, bumps `hs.crashGen` checked before/after unlocked `OnHandshake`, unbinds listeners/endpoints, aborts `cliHost == hid` blocked dials even while blocked with `ECONNRESET`, refuses open `srvHost == hid` dials with `ECONNREFUSED`, resets backlog and active streams via `abortPeer` + `gate.MarkClosed()` outside `Net.mu`, calls `syncActiveStreamsLocked()`, and never writes `n.refused`; `Host.Pause`/`Resume` and `Host.Isolate`/`Rejoin` call `syncActiveStreamsLocked`, wake `partWake`, and apply heal resets).
5. **HandshakeRespectsTimerAndBlockers.** `waitHandshakeDelayLocked` runs the timer outside `Net.mu` with `pd.handshaking = true` and disables `lnClosed` while `pd.blocked`.

`StreamctlGate.tla` verifies the shared endpoint control gate (`wiretest/internal/streamctl/gate.go`, `D13`):

1. **GateNoLockInversion.** `streamctl.Gate` holds no `*Net` reference and never locks `Net.mu`; `PreTransferHook`, `DisconnectReset`, `onClosed`, and `onDisconnected` all run outside `Gate.mu`.
2. **GateDirExclusive.** At most one caller holds `dir.busy` in `pre_hook`/`in_read`/`wait_stall` at a time, and `GateClearDropOnReleaseAtomic` ensures `ReleaseDir` clears any registered `ClearDropOnRelease` token under `Gate.mu` before releasing `dir.busy` and notifying `d.free` so queued callers never observe an expired transfer's drop.
3. **GateCancelPriorityOverReady.** `core.PipeEnd.Read` checks `chanClosed(cancel)` in `localReadErrLocked` before reading ready bytes, preventing armed `DropNext`/`Fail`/`Stall` from being bypassed.
4. **GateClosedMonotonic.** `GateClosed` and `GateDisconnected` never revert to `GateOpen` and supersede `GateAborted`; `GateAbortedReturnsWithoutSpin` ensures `AcquireDir` returns immediately on `GateAborted` without busy-spinning on closed `fcClosedCh`.
5. **GateNoStrandedWaiter.** Control mutations notify both `cancelCh` and `wake` via close-before-replace `notifyChan`; `ReleaseDir` clears `busy` and notifies `free` under `Gate.mu`; `GateBaseWakeOnStall` populates `DirSnapshot.BaseWake` and passes it to stalled `core.WaitDeadline` calls so base deadline updates never strand stalled callers.

## Temporal progress

- `WiretestScheduler.tla`: `CloseEventuallyCompletes`, `PacketsEventuallySettle`, `ReaderEventuallyReturns`.
- `WiretestFaultTeardown.tla`: `FaultTeardownEventuallyCompletes`.
- `WiretestDialQueue.tla`: `ResolveEventuallyExitsOnClose`.
- `StreamctlGate.tla`: `GateAcquireEventuallyExits`.

## Bounds and exclusions

- **Default (`WiretestSync.cfg`, `WiretestScheduler.cfg`, `WiretestFaultTeardown.cfg`, `WiretestDialQueue.cfg`, `StreamctlGate.cfg`):**
  - `WiretestSync.cfg`: `DataHalves = {0}`, `BufMax = 1`, `MaxWrites = 1`, `MaxChunkSize = 2`, `EnableInflight = TRUE` (`1,894,772` distinct states).
  - `WiretestScheduler.cfg`: `MaxSends = 2`, `Delays = {0, 1, 2}`, `QueueCap = 1` (`127,004` distinct states).
  - `WiretestFaultTeardown.cfg`: 2 callers (`2,264` distinct states).
  - `WiretestDialQueue.cfg`: 2 dials, 4 scenarios (`dial_queue`, `resolve`, `handshake`, `backlog_crash`), `MaxFaultOps = 2` (`446,369` distinct states).
  - `StreamctlGate.cfg`: 2 callers, `MaxCtrlOps = 2` (`3,626` distinct states).
- **Thorough (`--thorough`, run and verified with `--strict-drift`):**
  - `WiretestThorough.cfg`: `10,069,549` distinct states (`57,809,501` generated).
  - `WiretestSchedulerThorough.cfg`: `613,837` distinct states (`2,660,935` generated).
  - `WiretestFaultTeardownThorough.cfg`: `30,680` distinct states (`70,374` generated).
  - `WiretestDialQueueThorough.cfg`: `1,313,163` distinct states (`3,957,865` generated).
  - `StreamctlGateThorough.cfg`: `447,816` distinct states (`1,818,701` generated).
- **Exclusions.** Layer 1B policy and trace files (`wiretest/policy.go`, `wiretest/trace.go`), probabilistic `DropRate`/`DupRate`/`TruncateRate`/`CorruptRate` draws, host-port string parsing, DNS address filtering, `StreamConfig.ReadBufferSize` dynamic growth/shrink notifications, `FaultConn.lingerMu` contention with `SetLinger`, `Net.CloseConnections`/`ResetConnections`, and `PipeListener`/`StreamListener` accept deadlines are outside the bounded TLA+ models and are covered by Go unit, `-race`, `testing/synctest`, `rapid`, and fuzz tests.
