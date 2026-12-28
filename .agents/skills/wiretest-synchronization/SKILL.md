---
name: wiretest-synchronization
description: Formally verifies wiretest PipeConn, FaultConn, PacketEndpoint, and Net lock ordering, lazy UDP packet scheduling, timer preemption, blackhole partition isolation, half-close and reset semantics, waiter wakeups, and testing/synctest progress with TLA+ and TLC. Run whenever editing or reviewing wiretest/packet.go, wiretest/pipe.go, wiretest/fault.go, or wiretest/net.go.
---

# Wiretest synchronization, packet scheduler, teardown, dial queue, and synctest progress verification

This skill checks the concurrent synchronization, virtual-clock packet scheduling, underlying connection teardown, and multi-dial queueing protocols of `wiretest` with TLA+ and `TLC` `v1.7.4`. It runs four orthogonal models — `WiretestSync.tla`, `WiretestScheduler.tla`, `WiretestFaultTeardown.tla`, and `WiretestDialQueue.tla` — over synchronization facts extracted directly from the Go AST of `wiretest/packet.go`, `wiretest/pipe.go`, `wiretest/fault.go`, and `wiretest/net.go`.

## Coverage and sync record

The last confirmed sync is the wiretest `Net.SetOnPacket` change based on `ce324a0`. Advance the sync commit and pinned digests only after `WiretestSync.tla`, `WiretestScheduler.tla`, `WiretestFaultTeardown.tla`, and `WiretestDialQueue.tla` match the updated Go critical sections and pass `--thorough`. When covered files change without a recheck, run `/maintain-formal-verification-skill`.

CI enforces these LF-normalized SHA-256 digests with `--strict-drift`:

- `wiretest/packet.go` has digest `ab3bb1d8e43688f2f39d4a6e188be1754a23e003f24542f42297d2aea248869c`. Covered functions are `notifyChan` and the blocking select in `waitDeadline`.
- `wiretest/pipe.go` has digest `7af450e9a2eba077f9a956c0b73771659f0c433844110b5ed428073af86e6119`. Covered functions are `newAddressedPipePair`, `newPairCloseTracker`, `(*PipeConn).Read`, `(*PipeConn).Write`, `(*PipeConn).lockHalves`, `(*PipeConn).Reset`, `(*PipeConn).SetDeadline`, `(*pipeHalf).setBlocked`, `(*pipeHalf).localReadErrLocked`, `(*pipeHalf).writeErrLocked`, `(*pipeHalf).noteReadReset`, `(*pipeHalf).noteWriteReset`, `(*pipeHalf).acquireWrite`, `(*pipeHalf).read`, `(*pipeHalf).write`, `(*pipeHalf).closeRead`, `(*pipeHalf).closeWrite`, `(*pipeHalf).resetReadLocked`, and `(*pipeHalf).resetWriteLocked`.
- `wiretest/fault.go` has digest `5ffa93c08aaf38459e4e6cfd4aa97d3d6dd67cc127c675f552d3e811042702eb`. Covered functions are `(*faultGate).closeLocked`, `(*faultGate).closeReadLocked`, `(*faultGate).closeWriteLocked`, `(*faultGate).disconnectLocked`, `(*faultGate).acquireDir`, `(*faultGate).waitUntil`, `(*closeOnce).do`, `(*FaultPacketConn).Close`, `resetUnderlyingConn`, `(*FaultConn).teardownUnderlying`, `(*FaultConn).runTeardown`, `(*FaultConn).recordTransferred`, `(*FaultConn).waitStallUnlock`, `(*FaultConn).Fail`, `(*FaultConn).Stall`, `(*FaultConn).DropNext`, `(*FaultConn).disconnectDropLocked`, `(*FaultConn).teardownDropUnlock`, `(*FaultConn).finishDropUnlock`, `(*FaultConn).Read`, `(*FaultConn).Write`, `(*FaultConn).Close`, and `(*FaultConn).Reset`.
- `wiretest/net.go` has digest `b63b8c80682236af038c7c26af1a0c06e1ca6a5ed8262a9fb152af637c1f3917`. Covered functions are `(*Net).Listen`, `(*Net).resolveDialTargets`, `(*Net).dialTCP`, `(*Net).waitHandshakeDelayLocked`, `(*Net).dialFailure`, `(*Net).recordTCPBlockedTimeoutLocked`, `(*pendingTCPDial).ended`, `(tcpDialQueue).refuseLocked`, `(*Net).syncPendingDialsLocked`, `(*Net).refusePendingDialsLocked`, `(*Net).refuseMatchingDialsLocked`, `(*Net).isRefusedLocked`, `(*Net).unregisterListenerLocked`, `(*StreamListener).acceptFromNet`, `(*Net).removeStream`, `(*Net).SetPacketConfig`, `(*Net).SetOnPacket`, `(*Net).SetPartition`, `(*Net).Isolate`, `(*Net).Rejoin`, `(*Net).RefuseDials`, `(*Net).AllowDials`, `(*Net).Hold`, `(*Net).holdPacketLocked`, `(*Net).Release`, `(*Net).ReleaseAll`, `(*Net).Heal`, `(*Net).HealAll`, `(*Net).scheduleReleasedLocked`, `(*Net).syncActiveStreamsLocked`, `(*Net).Close`, `(*Net).runScheduler`, `(*Net).flushDueLocked`, `(*Net).deliverLocked`, `(*PacketEndpoint).TryReadFrom`, `(*PacketEndpoint).ReadFrom`, `(*PacketEndpoint).writeTo`, `(*PacketEndpoint).Close`, `(*PacketEndpoint).closeLocked`, `(*PacketEndpoint).SetDeadline`, and `(*PacketEndpoint).SetReadDeadline`.

Check whether covered files or `SKILL.md` drifted from the pinned digests:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --strict-drift
```

## Run the check

Run the fast default check for all four models (`WiretestSync.tla`, `WiretestScheduler.tla`, `WiretestFaultTeardown.tla`, and `WiretestDialQueue.tla`) from the repository root:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go
```

Before you commit edits to covered files, run the thorough sweep for all four models with strict drift detection:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --thorough --strict-drift
```

The `scripts/check.go` runner parses `wiretest/packet.go`, `wiretest/pipe.go`, `wiretest/fault.go`, and `wiretest/net.go` with `go/parser` and `go/ast` and writes `CodeFacts.tla` into a temporary directory outside the repository. It verifies `tla2tools.jar` `v1.7.4` against SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88` and runs TLC on all four specifications with deadlock detection enabled.

To inspect a counterexample or render a lifecycle diagram, stage the model files and `CodeFacts.tla` in a scratch directory outside the repository:

```sh
go run ./.agents/skills/wiretest-synchronization/scripts/check.go --export-dir /tmp/wiretest-tla-stage
```

Read every TLA+ result with `/statechart` on the staged files in `/tmp/wiretest-tla-stage`. Use `WiretestSync.tla`, `WiretestChart.cfg`, and `WiretestView.mjs` for the TCP stream, partition, and half-close lifecycle; `WiretestScheduler.tla`, `WiretestSchedulerChart.cfg`, and `WiretestSchedulerView.mjs` for the lazy UDP packet scheduler, timer preemption, and switch shutdown lifecycle; `WiretestFaultTeardown.tla`, `WiretestFaultTeardownChart.cfg`, and `WiretestFaultTeardownView.mjs` for `FaultConn` teardown serialization and unsupported `Reset`; and `WiretestDialQueue.tla`, `WiretestDialQueueChart.cfg`, and `WiretestDialQueueView.mjs` for multi-dial pending FIFO ordering, blocked-dial timeout accounting, and listener teardown.

See the [verification matrix](../../verification/README.md) for each invariant's Go code, extracted facts, regression tests, and mutation command.

## Verified properties and harms

`WiretestSync.tla` verifies TCP stream, partition, and `FaultConn` synchronization:

1. **NoLockOrderCycle.** Multi-lock operations acquire `Net.mu`, then `pipeHalf[0].mu`, then `pipeHalf[1].mu`, and `pairCloseTracker.fire` plus `(*Net).Close` stream teardown run after releasing `pipeHalf.mu` and `Net.mu`. Reversing either lock boundary causes an AB-BA deadlock between concurrent `Reset` or `SetDeadline` calls, or between `PipeConn.Close` and `Net.SetPartition`. No code in `net.go` uses a caller's `Context` while it holds `Net.mu`. A dial takes the `Done` channels before it locks, and `dialFailure` reads `Err` after it unlocks, because a `Context` that calls back into `Net` would wait for the lock that its own goroutine holds.
2. **NoSynctestBusySpin.** When `pipeHalf.blocked` is true, `read` sets the peer close and `readable` channels to `nil` before `waitDeadline`. `acquireWrite` and `write` set `readClosedCh` to `nil` when `revBlocked` is true or the channel is already closed, because a one-way partition can hide a peer close from a writer whose own direction is open, and the other way around. Leaving an already-closed peer channel active while the signal is hidden causes `select` to spin without blocking and freezes the `testing/synctest` clock.
3. **PartitionBlackholeIsolation.** An active `Net` partition prevents TCP handshakes, buffered bytes, `io.EOF`, `syscall.ECONNRESET`, and `io.ErrClosedPipe` from reaching the peer, while local `Close` and local deadlines still return immediately. Each signal follows the link it travels on. `Write` reports `ECONNRESET` when the peer's direction is open, and `io.ErrClosedPipe` only when both directions are open, because a plain close answers data that arrived. `acceptFromNet` claims a queued dial under `Net.mu` and only while both directions are open, and a queued dial on a blocked path ignores a closed listener. Such a dial outlives the queue of its listener, so `Net.refusedDials` keeps it within reach of later rules, and the rule that opens the path records the refusal in `closeErr`. Leaking peer signals across a blackhole partition breaks split-brain and retry tests.
4. **NoStrandedWaiterAfterHealOrClose.** The checker verifies that `syncActiveStreamsLocked` updates both halves with the correct source and destination order under `Net.mu`. Unblocking either direction of a half or healing a `Net` partition signals `readWake`, `writeWake`, and `partWake`, which wakes queued dials and `acceptFromNet`. A new block closes `pendingTCPDial.blockWake`, so a queued dial starts to wait on `blockedDone` and stops watching its listener, and a new dial closes `StreamListener.acceptWake`. A `Reset` after `CloseRead` signals `writeWake`, and closing or disconnecting a `faultGate` closes `closedCh` and directional close channels. Dropping any signal leaves a blocked reader, backpressured writer, partitioned `DialContext`, or delayed `FaultConn` call hung indefinitely.
5. **ObservedSignalPersists.** Once `Read` or `Write` returned `io.EOF`, `syscall.ECONNRESET`, or `io.ErrClosedPipe`, `readErr` or `writeErr` keeps it, and a later partition cannot turn it into a timeout or a successful write. `PipeConn.Read` and `PipeConn.Write` carry an `ECONNRESET` to the other half after they unlock their own, so the model runs that step separately. Signals that nobody returned yet stay hidden.
6. **HalfCloseAndResetSemantics.** `CloseWrite` retains unread FIFO bytes until the peer drains them before `io.EOF`, `Reset` and `CloseRead` discard unread bytes, and `Read` checks `net.ErrClosed` then `os.ErrDeadlineExceeded` then `syscall.ECONNRESET` before data or `io.EOF`. `Reset` after both halves closed locally changes nothing. Skipping buffer discard or changing error order breaks TCP half-close and RST semantics.
7. **AcceptClaimsLiveDial.** `acceptFromNet` skips a queued dial that `pendingTCPDial.ended` reports as ended, because that dial already fails. A recorded `closeErr` and `ctxDone` always end a dial, and `blockedDone` ends it only while its path is blocked. `syncPendingDialsLocked` keeps the block state of such a dial, so a later heal cannot revive it.
8. **StreamRegistryCleanOnTeardown.** After all four half-directions close, a dial cancels or is refused, or `Net.Close` runs, `Net` deletes the stream entry and frees the client ephemeral TCP port. Leaking either registration produces false `syscall.EADDRINUSE` errors or stale partition updates on closed streams.

`WiretestScheduler.tla` verifies the `Net` UDP packet scheduler and `PacketEndpoint`:

1. **NoSchedulerCloseDeadlock.** `(*Net).Close` closes `closedCh` and unlocks `Net.mu` before `wg.Wait`, and every `select` in `(*Net).runScheduler` exits on `closedCh` and runs `defer n.wg.Done()`. Calling `wg.Wait` under `Net.mu` or omitting a `closedCh` exit hangs `Net.Close` forever when `runScheduler` is parked or acquiring `Net.mu`.
2. **NoSchedulerBusySpin.** Both the empty-heap and timer `select` statements in `(*Net).runScheduler` snapshot `schedWake` and `closedCh` under `Net.mu` and block without a `default` branch. A non-blocking `select` loop spins while waiting for flight delays and freezes the `testing/synctest` virtual clock.
3. **LazySchedulerOnlyForDelayedPackets.** `(*PacketEndpoint).writeTo` and `(*Net).scheduleReleasedLocked` each call `flushDueLocked` before checking whether `inflight` still needs `runScheduler`. Skipping the synchronous flush spawns a background scheduler goroutine even on zero-delay networks and adds unnecessary goroutine teardown to tests.
4. **NoMissedTimerPreemption.** `(*PacketEndpoint).writeTo` and `(*Net).scheduleReleasedLocked` signal `schedWake` whenever a delayed packet enters an empty `inflight` heap on an already-started scheduler or becomes due earlier than the previous heap head. Omitting either wakeup leaves `runScheduler` parked on an idle wait or a later timer and delays earlier packets past their scheduled delivery time.
5. **NoStrandedPacketOrReader.** `(*PacketEndpoint).TryReadFrom` and `(*PacketEndpoint).ReadFrom` both flush due packets under `Net.mu`, and `ReadFrom` snapshots `readable`, `readWake`, `closedCh`, and `Net.closedCh` before `Net.mu.Unlock`. `SetDeadline` and `SetReadDeadline` signal `readWake` under `Net.mu`, while `(*PacketEndpoint).closeLocked` and `(*Net).Close` close `closedCh` and clear `inflight` and endpoint queues under `Net.mu`. Reading `readable` or `readWake` after `Net.mu.Unlock` races with `notifyChan` channel replacement, and omitting `closedCh` close leaves `ReadFrom` hung when a packet, deadline, or close arrives.
6. **QueueBoundAndDeliveryAccounting.** The checker requires both release paths to clear the applicable hold rules under `Net.mu` before collecting packets. `ReleaseForwardsHeldPackets` checks the handoff to `scheduleReleasedLocked`. `ReleaseDrainsHeldPackets` checks that `Release` keeps only unmatched or still-held packets and `ReleaseAll` empties the buffer. The model represents a single selected link. `TestNetReleaseRemovesOnlyCoveredHolds` covers overlapping selectors and partial compaction across links. `(*Net).deliverLocked` enforces `QueueCap` on `PacketEndpoint.queue`, and while `Net` and `PacketEndpoint` remain open every sent packet is accounted for across partitioned drops (both at `writeTo` time and when `Release` or `ReleaseAll` discards held datagrams onto an active partition), queue-full drops, `inflight` packets, `held` packets, queued packets, and delivered reads. Skipping the capacity check lets slow UDP readers grow memory without bound.
7. **OnPacketHookOutsideNetMu.** `(*PacketEndpoint).writeTo` snapshots `vn.onPacket`, releases `vn.mu` before invoking the callback, and re-acquires `vn.mu` afterward to re-check endpoint and switch closure (without incrementing `Sent`), refresh `now` and re-check `writeDeadline` (without incrementing `Sent`), and re-check `isPartitionedLocked` (incrementing `Sent` and `Partitioned`). No other method in `wiretest/net.go` invokes `onPacket` while holding `mu`, and `(*Net).Close` clears `onPacket` under `mu`. Calling the hook under `Net.mu` deadlocks reentrant `Net` calls, and skipping the post-hook re-checks lets a closed, expired, or newly partitioned write slip through.

`WiretestFaultTeardown.tla` verifies `FaultConn` underlying teardown serialization (`teardownUnderlying`, `runTeardown`, `Close`, `Reset`, `recordTransferred`) and `closeOnce.do` in `wiretest/fault.go`:

1. **NoDoubleUnderlyingTeardown.** Concurrent `Close`, `Reset`, `DisconnectAfterBytes` (`recordTransferred`), and `DropNext` (`DropClose`/`DropReset` via `teardownDropUnlock`, `finishDropUnlock`, and `Write`) calls serialize through `closeMu` and `closeInFlight` so the underlying connection's `Close` plus accepted `Reset` runs at most once, at most one caller runs `runTeardown` at a time, and `(*closeOnce).do` invokes `fn` at most once. Separately from the bounded TLA+ models, `extractFacts` rejects code where `(*FaultConn).waitStallUnlock` does not snapshot `deadlineLocked`, `closedCh`, and `dirClosedChLocked` under `f.mu` before `waitDeadline`, where `Fail` or `Stall` omits `readWake`/`writeWake` notification under `f.mu`, or where `disconnectDropLocked` omits `disconnectLocked` or `disconnectReset`/`useReset` for `DropReset`.
2. **NoStrandedTeardownWaiter.** When `closeInFlight` is active, exactly one caller owns `runTeardown`, and `runTeardown`'s deferred cleanup always clears `closeInFlight` and closes the `inFlight` channel under `closeMu` so no waiter remains stranded. Likewise, `(*closeOnce).do` always unlocks `c.mu` before `<-done` and defers `close(done)` so no waiter hangs.
3. **TeardownResultMonotonicAndExact.** Once `closedUnderlying` becomes true it stays true and `closeErr` never changes; every completed caller that observes `closedUnderlying` returns the cached `closeErr` (and every `closeOnce.do` caller returns `coErr`). `resetUnderlyingConn` prefers `resetterConn` (`Reset() error`) over `lingerConn` (`SetLinger(0)` followed by `Close()`, joining any non-`ErrUnsupported` `SetLinger` error with `Close()`), and returns `(unsupported bool, err error)` so a `Close()` returning `errors.ErrUnsupported` after `SetLinger(0)` succeeded still marks teardown complete and never closes twice. An unsupported `Reset` (neither interface present, `Reset` returning `errors.ErrUnsupported`, or `SetLinger(0)` returning `errors.ErrUnsupported`, with `!allowFallback`) returns early without setting `closedUnderlying` or closing the `FaultConn` gate.

`WiretestDialQueue.tla` verifies multi-dial `StreamListener.pending` ordering, blocked-dial timeout accounting, and `resolveDialTargets` cancellation in `wiretest/net.go`:

1. **PendingFIFOAndNoHOLBlocking.** `(*StreamListener).acceptFromNet` scans `l.pending` in FIFO index order, skips ended and blocked dials so they never head-of-line block later eligible dials, deletes the claimed index, and never claims an ended or blocked dial.
2. **MultiDialBlockedTimeoutAccounting.** Across `SetPartition`, `Isolate`, `Rejoin`, `Hold`, `Release`, `Heal`, `unregisterListenerLocked`, and `Net.Close`, `(*Net).dialFailure` and `(*Net).recordTCPBlockedTimeoutLocked` keep `n.streamStats` and `ln.stats` equal while the listener stays open, maintain `net >= ln` after listener close (clearing `bd.ln` on live `blockedDials` while retaining listener attribution for already-queued `refusedDials` and already-ended dials), and match exact expected `Partitioned` vs `Held` timeout counts.
3. **ResolveCancellationAndNoLeak.** `(*Net).resolveDialTargets` runs `res.LookupNetIP` outside `Net.mu`, never returns a successful target list once `Net.Close` has cancelled `n.closeCtx` before the post-lookup check, and drains its `context.AfterFunc` callback via `if !stop() { <-done }` before returning so no callback goroutine leaks.
4. **RefusedUnblockedDialNeverSucceeds.** Under `Net.mu`, `(*Net).syncActiveStreamsLocked` runs `(*Net).refusePendingDialsLocked` after clearing `pd.blocked` on both `n.blockedDials` and every listener's `ln.pending`, recording `syscall.ECONNREFUSED` in `pd.closeErr` before waking waiters. An unblocked dial that observes an active `RefuseDials` rule never reaches `accepted` even if `AllowDials` runs immediately before the dialer goroutine resumes, and no live unblocked dial remains in `ln.pending` while `refused` is active.
5. **HandshakeRespectsTimerAndBlockers.** In `scenario = "handshake"`, `(*Net).waitHandshakeDelayLocked` runs the timer outside `Net.mu` with `pd.handshaking` set and `pd` registered on `n.blockedDials`, disables `lnClosed` while `pd.blocked` (checked via `HandshakeBlockedIgnoresClosedListener` so watching a closed listener while blocked fails `~hsBlockedLnSpin`) and `waitTimer` after `delayDone`, wakes on blockers, `ln.Close`, `RefuseDials`, `ctx`, `blockedCtx`, and `Net.Close`, and queues `pd` onto `ln.pending` only after the timer finishes while open and live. `(*Net).Listen` skips handshaking dials when rebinding a port, `(*Net).unregisterListenerLocked` synchronously refuses open handshaking dials and clears `bd.ln`, and an open `blockedCtx` partial-deadline expiry returns without recording `Partitioned` or `Held`.

## Temporal progress

Both scheduler configurations check three temporal properties under
`SchedulerSpec`. The `close-fairness`, `packet-fairness` and `reader-fairness`
controls remove one weak fairness assumption at a time and require a TLC
counterexample for the corresponding property.

- `CloseEventuallyCompletes` requires a waiting `Net.Close` to return. The
  runnable scheduler, scheduler close case and released waiter must make progress.
- `PacketsEventuallySettle` requires delayed packets to leave the heap under
  bounded sends. Open endpoints must account for queued, read, dropped, and indefinitely
  held packets (`Hold` may stay active indefinitely without `Release`). The scheduler must process a ready wake or timer, and virtual
  time must advance when the modeled goroutines are durably blocked.
- `ReaderEventuallyReturns` requires an existing read with queued data, a
  finite deadline or a closed endpoint or network to return. Weak fairness
  applies to resuming the waiting reader. No new client call is assumed.

Both `WiretestFaultTeardown` configurations check one temporal property under
`FaultTeardownSpec`:

- `FaultTeardownEventuallyCompletes` requires every started `teardownUnderlying`
  and `closeOnce.do` call to reach completion under weak fairness of active
  callers (idle callers are never forced to start).

Both `WiretestDialQueue` configurations check one temporal property under
`DialQueueSpec`:

- `ResolveEventuallyExitsOnClose` requires an active `resolveDialTargets` call
  to complete once `Net.Close` runs, under weak fairness of `n.closeCancel()`,
  the `AfterFunc` callback, the cancelled lookup return, and the `<-done` drain.

These properties give no wall-clock bound. The chart configurations remain
safety-only visualizations.

## Bounds and exclusions

- **Default TCP scope in `WiretestSync.cfg`.** Explores `572,507` distinct states across one TCP stream pair over two ordered `pipeHalf` buffers with `DataHalves = {0}`, `BufMax = 1`, `MaxWrites = 1`, and `MaxChunkSize = 2`. Includes a second concurrent writer on `acquireWrite`, one `Net` partition of either link or both, partial and full heals, a queued dial with its two contexts, `Accept`, and listener close, concurrent dual-lock `Reset` and `SetDeadline`, read and write deadlines, `faultGate` waiters, and two-phase `Net.Close`.
- **Thorough TCP scope in `WiretestThorough.cfg`.** Explores `4,434,876` distinct states with `DataHalves = {0, 1}`, `BufMax = 1`, `MaxWrites = 2`, and `MaxChunkSize = 1` for full-duplex concurrent reads, writes, independent four-half closes, one-way and two-way partitions, an RST carried between the halves of one endpoint, dual-lock operations, `faultGate` waiters, and `Net.Close`. `PartialHeal = FALSE` heals every blocked link at once to bound the run; the default scope covers partial heals.
- **Chart TCP scope in `WiretestChart.cfg`.** Explores `1,910` distinct states for the dial, partition, heal, FIFO write, half-close drain, and teardown state diagram.
- **Default UDP scheduler scope in `WiretestScheduler.cfg`.** Explores `127,004` distinct states across a discrete `testing/synctest` virtual clock with `MaxSends = 2`, `Delays = {0, 1, 2}`, `QueueCap = 1`, `MaxHoldOps = 1`, `MaxPartOps = 1`, `MaxDeadlines = 1`, `MaxHookCalls = 1`, `AllowEndpointClose = TRUE`, and `AllowNetClose = TRUE`. Exercises zero-delay synchronous flush, lazy scheduler startup, shorter-delay timer preemption, receive-queue overflow drops, UDP `Hold` (including indefinite holds and partitioned releases), UDP partition and heal, read deadlines, one bounded `SetOnPacket` callback interleaving with `netMu` free, `PacketEndpoint.Close`, and two-phase `Net.Close` waiting on `wg.Wait`.
- **Thorough UDP scheduler scope in `WiretestSchedulerThorough.cfg`.** Explores `613,837` distinct states with `MaxSends = 3`, `Delays = {0, 1, 2}`, `QueueCap = 2`, `MaxHoldOps = 1`, `MaxPartOps = 1`, `MaxDeadlines = 1`, `MaxHookCalls = 1`, `AllowEndpointClose = TRUE`, and `AllowNetClose = TRUE`.
- **Chart UDP scheduler scope in `WiretestSchedulerChart.cfg`.** Explores `492` distinct states with `MaxSends = 2`, `Delays = {0, 1, 2}`, `QueueCap = 2`, `MaxHoldOps = 0`, `MaxPartOps = 0`, `MaxDeadlines = 0`, `MaxHookCalls = 0`, `AllowEndpointClose = FALSE`, and `AllowNetClose = TRUE` for the lazy startup, timer preemption, buffer flush, and switch shutdown diagram.
- **Default teardown scope in `WiretestFaultTeardown.cfg`.** Explores `2,264` distinct states across two concurrent callers (`c1`, `c2`) performing `Close`, `Reset`, and `Disconnect` (`DisconnectAfterBytes` with `ResetOnDisconnect` false or true) over all combinations of `hasReset`, `resetUnsupported`, and `underlyingErr`, plus two concurrent `closeOnce.do` callers.
- **Thorough teardown scope in `WiretestFaultTeardownThorough.cfg`.** Explores `30,680` distinct states with three concurrent callers (`c1`, `c2`, `c3`) across the same capability matrix and `closeOnce.do`.
- **Chart teardown scope in `WiretestFaultTeardownChart.cfg`.** Explores `206` distinct states for two `FaultConn` callers running `Close` and `Reset` over supported and unsupported underlying `Reset`.
- **Default dial-queue scope in `WiretestDialQueue.cfg`.** Explores `165,576` distinct states across two concurrent dials (`d1`, `d2`) with independent `part`, `isolated`, and `hold` rules (`MaxFaultOps = 2`), `refused` rules (`NetRefuse`, `NetAllow`), `Accept`, `ListenerClose`, `DialCancel`, `DialTimeout`, and `NetClose`, the `"handshake"` scenario covering `(*Net).waitHandshakeDelayLocked` for `"d1"` (timer, mid-handshake blockers, open partial-deadline expiry, refusal, and listener close), and the independent `resolveDialTargets` cancellation and `AfterFunc` drain actor.
- **Thorough dial-queue scope in `WiretestDialQueueThorough.cfg`.** Explores `615,178` distinct states with `MaxFaultOps = 3` across the same two-dial queue, fault-rule and refusal matrix, `"handshake"` scenario, and `resolveDialTargets` actor.
- **Chart dial-queue scope in `WiretestDialQueueChart.cfg`.** Explores `739` distinct states for two dials with partition rules (`MaxFaultOps = 1`), `Accept`, timeouts, and `ListenerClose`.
- **Exclusions.** Probabilistic `DropRate` and `DupRate` branches and unbound, closed, or connected-peer-filtered UDP destinations fall outside the open-endpoint six-bucket packet sum. The models also omit `packetHeap` slice index arithmetic, PRNG statistical distributions in `math/rand/v2`, datagram payload corruption or truncation rates, host-port string parsing in `parseVirtualHostPort` and `parseLocalDialAddr`, and DNS address filtering in `(*Net).resolveDialTargets`. Neither model tracks per-host ephemeral port offsets in `allocEphemeralPort`, per-client `StreamListener` fault seeds in `(*StreamListener).acceptFromNet` and `acceptedByClient`, or inclusive delay draws in `drawDurationInclusive`. The models omit the share of the deadline that `withPartialDeadline` computes. The context check covers parameters and struct fields of type `context.Context` in `net.go`, not local variables. `StreamConfig.HandshakeDelay` is excluded from `WiretestSync.tla`; `WiretestDialQueue.tla` (`scenario = "handshake"`) and `wiretest-fizzbee-mbt` (`WiretestNetDial.fizz`) cover it. Post-handshake connection cuts (`(*Net).CloseConnections`, `(*Net).ResetConnections`, and `(*Net).cutConnections`) are excluded from the bounded models (`cutConnections` snapshots targets under `Net.mu` and releases `Net.mu` before calling `Close` or `Reset`); `wiretest/net_cut_test.go` covers them under `-race` and `testing/synctest`. `(*StreamListener).acceptFromNet` and `(*Net).SetStreamConfig` acquire `Net.mu` before `StreamListener.mu`, so lock ordering stays acyclic. Unit tests, `-race` `synctest` checks, `rapid` property suites, and `FuzzNetDeterminism` in `wiretest/net_test.go` cover those paths.

The TCP model keeps the order of a context end and a listener close for a queued dial. It abstracts the order of a context end and a network close. Run `TestNetDialTCPCloseBeforeContextEnds` and `TestNetDialTCPDeadlineBeforeNetClose` to check which error reaches the dialer and which listener and network counters change.

## Distinguish a product bug from model drift

1. Inspect the shortest counterexample path with `/statechart`.
2. Replay each transition inside a `synctest.Test` in `wiretest/pipe_test.go`, `wiretest/fault_test.go`, or `wiretest/net_test.go`.
3. If the Go test deadlocks, freezes the `synctest` clock, delays an earlier UDP packet behind a later timer, leaks peer state across a partition, strands a waiter, overflows `QueueCap`, reorders errors, or leaks a client port, fix `wiretest`. Never weaken a TLA+ invariant to make a broken run pass.
4. If an intentional Go change added a guard or changed lock boundaries so the counterexample cannot occur, update `scripts/check.go`, `model/WiretestSync.tla`, `model/WiretestScheduler.tla`, `model/WiretestFaultTeardown.tla`, and `model/WiretestDialQueue.tla` to match the new critical sections. Confirm each invariant still fails when its guard is broken, rerun `--thorough`, and update the sync commit and pinned SHA-256 digests in `scripts/check.go` and `SKILL.md`.
