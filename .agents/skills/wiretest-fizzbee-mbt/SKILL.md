---
name: wiretest-fizzbee-mbt
description: Formally checks wiretest.Net TCP dial, partition, isolation, hold, release, accept, cancel, timeout, port reuse, and StreamStats behavior with FizzBee and executes model-based tests against real wiretest.Net inside testing/synctest bubbles. Run whenever editing or reviewing wiretest.Net TCP dial, StreamListener, or link topology logic.
---

# Wiretest TCP dial FizzBee model check and model-based testing

This skill checks the TCP dial, link fault, listener accept, teardown, port reuse, and `StreamStats` state machine of `wiretest.Net` with FizzBee `v0.6.1`, then executes model-based tests against the real `wiretest.Net` implementation with `fizzbee-mbt` `v0.2.0` inside `testing/synctest` bubbles. The Go test adapter lives in an isolated Go module under `mbt/` so the root `go.mod` and `go.sum` stay unchanged.

## Coverage and sync record

Pinned comment-stripped, declaration-sorted scope AST SHA-256 digests live solely in `scripts/check.go` (`coveredScopes`), enforced in `go test ./.agents/verification` via `--drift-only` and in CI with `--strict-drift`. Comment edits and intra-scope declaration moves between `wiretest/net*.go` files do not alter digests. Advance them only after `model/WiretestNetDial.fizz` and `mbt/wiretest_net_dial_adapters.go` match the updated Go code and pass `--thorough --check-scaffold`, then rerun with `--thorough --strict-drift --check-scaffold`.

- `wiretest/net.go`: `(*Net).StreamStats`.
- `wiretest/net_dial.go`: `(*Net).DialFromContext`, `(*Net).dialFromHostContext`, `(*Net).dialTCP`, `(*Net).waitHandshakeDelayLocked`, `(*Net).dialFailure`, `(tcpDialQueue).refuseLocked`, `(*Net).releaseClientPortLocked`, `(*Net).recordTCPBlockedTimeoutLocked`.
- `wiretest/net_listener.go`: `(*Net).Listen`, `(*Net).listenOnHost`, `(*Net).removeStream`, `(*StreamListener).Accept`, `(*StreamListener).Close`, `(*StreamListener).Stats`.
- `wiretest/net_topology.go`: `(*Net).syncPendingDialsLocked`, `(*Net).refusePendingDialsLocked`, `(*Net).isRefusedLocked`, `(*Net).SetPartition`, `(*Net).Isolate`, `(*Net).Rejoin`, `(*Net).HealAll`, `(*Net).RefuseDials`, `(*Net).AllowDials`, `(*Net).Hold`, `(*Net).Release`, `(*Net).ReleaseAll` (plus `(*Net).SetLinkStreamConfig` and `(*Net).ClearLinkStreamConfig` in `wiretest/policy.go`).

Pinned tool versions and archive SHA-256 digests live in `scripts/check.go`:

- `fizzbee` `v0.6.1` (`linux/amd64` `10b5993d3050da0b9af640b5fd58654e597eaafd827b2eaff912647e651249e1`, `linux/arm64` `4c6c95a99c8eef5d1fd32ed50667f5c7379ccb56f0b32b91582c14efece8c5e6`, `darwin/amd64` `47bc709a9bdf21acc8425a4f6d9c0fedf909fa8791f4ff6595bea838bb829934`, `darwin/arm64` `d1823dfee85a8dffd4508cefd0588be7dddeb6244fc99099473f87881f36be71`).
- `fizzbee-mbt` `v0.2.0` (`linux/amd64` `14228be2ea9773178fc2cf6d6cddc4eb9728d2d6e4fd08c990210f8814169dba`, `linux/arm64` `7c6eea80e6e8e0a47adabbb85e7d104a71e2df902556afff4a2a80973ac41333`, `darwin/amd64` `bec7335e238eb44150fdd6d80793b5364d2f0190915f0ed95549f0c90e3a085b`, `darwin/arm64` `ae9296700d3b22aa67510cb5d3fe9e4f2b2cc2ecaa688cf14168cb5721888102`).
- `github.com/fizzbee-io/fizzbee/mbt/lib/go` at `v0.0.0-20261225224720-8eb81595efe1` (commit `8eb81595efe1d55d03ecc321c78fa0621506bbdb`).

## Run the check

Run the default model check, scaffold check, and Go MBT suite from the repository root:

```sh
go run ./.agents/skills/wiretest-fizzbee-mbt/scripts/check.go --strict-drift --check-scaffold
```

Before you commit changes to `wiretest/{net,net_dial,net_listener,net_topology}.go`, run the thorough sweep:

```sh
go run ./.agents/skills/wiretest-fizzbee-mbt/scripts/check.go --thorough --strict-drift --check-scaffold
```

To run only the FizzBee state-space check without starting `fizzbee-mbt-server` or `go test`:

```sh
go run ./.agents/skills/wiretest-fizzbee-mbt/scripts/check.go --model-only --check-scaffold
```

To stage the model and generated state graph in a scratch directory outside the repository:

```sh
go run ./.agents/skills/wiretest-fizzbee-mbt/scripts/check.go --export-dir /tmp/wiretest-fizzbee-stage
```

To replay a single failing sequential trace reported by `fizzbee-mbt-runner`, pass its seed:

```sh
go run ./.agents/skills/wiretest-fizzbee-mbt/scripts/check.go --seq-seed <seed> --max-parallel-runs 0
```

Pass `--states-dir /path/to/out` to reuse a previously exported FizzBee state graph without re-running `fizz` (mutually exclusive with `--model-only` and `--export-dir`). Pass `--overlay /path/to/overlay.json` to test a temporary mutation of `wiretest/net*.go` without modifying tracked files. Set `FIZZBEE_ARCHIVE` or `FIZZBEE_MBT_ARCHIVE` to point at pre-downloaded release tarballs; `scripts/check.go` verifies their SHA-256 digests before extraction.

## Verified properties and harms

The FizzBee model `model/WiretestNetDial.fizz` checks 11 safety invariants across all `28,812` unique reachable states (modeling bounded TCP accept backlog per `D14`), and `mbt/wiretest_net_dial_adapters.go` checks that real `wiretest.Net` matches every transition under `go test -race -vet=all`:

1. **BlockedDialRequiresBlocker.** A dial stays in `blocked`, `handshaking_blocked`, or `handshaking_done_blocked` only while at least one directional partition, client isolation, or directional hold covers the link. Clearing the last blocker must wake the dial into `handshaking`, `backlog`, `open`, or `refused`.
2. **OpenListenerStatsParity.** While the listener stays open, `Net.StreamStats().Partitioned` equals `StreamListener.Stats().Partitioned` and `Net.StreamStats().Held` equals `StreamListener.Stats().Held`. Recording a held timeout as partitioned or dropping listener counters breaks fault assertions.
3. **DialedGeAccepted.** `Dialed` increments when the handshake completes and enters the listener backlog (`ln.pending`), while `Accepted` increments when `StreamListener.Accept` dequeues it, so `Dialed >= Accepted` always holds (and both `Net` and `StreamListener` agree on `Dialed` and `Accepted`).
4. **BacklogRequiresUnacceptedDial.** A connection is in `backlog` or `backlog_reset` only when `Dialed > Accepted`.
5. **NetStatsGeListenerStats.** After `StreamListener.Close` detaches blocked `SYN_PENDING` dials (`pd.ln = nil`), subsequent timeouts of `blocked`, `handshaking_blocked`, or `handshaking_done_blocked` dials increment `Net.StreamStats()` without updating the closed listener, so switch counters stay greater than or equal to listener counters.
6. **NoBacklogWithoutListener.** Closing a listener moves any connection waiting in `backlog` to `backlog_reset` and resets the peer with `syscall.ECONNRESET` (verified via `cliConn.Read` once s2c is unblocked), while keeping the client port reserved until `CloseConn`.
7. **NoAcceptWaitingWhenBacklogOrClosed.** A waiting `Accept` call cannot coexist with a connection waiting in `backlog` on an open listener or remain waiting after `StreamListener.Close`.
8. **OpenConnRequiresAccepted.** A connection enters `open` only after `StreamListener.Accept` dequeues it and increments `Accepted`.
9. **NoBacklogResetWithOpenListener.** A connection enters `backlog_reset` only after `StreamListener.Close` has closed the listener.
10. **NoHandshakingWithoutListener.** Closing a listener fails any unblocked dial waiting in `handshaking` with `syscall.ECONNREFUSED` and frees the client port, while dials in `handshaking_blocked` or `handshaking_done_blocked` detach (`pd.ln = nil`) and wait until unblocked, canceled, or timed out.
11. **NoHandshakingWhenRefused.** While a `RefuseDials` rule stays active (`refused_srv` is true), no dial may sit in `handshaking`: `RefuseSrv` refuses an unblocked handshaking dial, and clearing the last blocker refuses while `refused_srv` remains set. Established connections already in `backlog` survive `RefuseDials` and can still be accepted.
12. **UnblockThenAllowRefusal.** `UnblockThenAllowSrv` clears all blockers and immediately calls `AllowDials` without yielding; the MBT trace contract verifies that real `wiretest.Net` refuses `blocked`, `handshaking_blocked`, and `handshaking_done_blocked` dials at the moment the last blocker clears before the refusal rule is removed.
13. **PortReservationAndReuse.** `ProbeDuplicatePort` verifies that dialing from `10.0.0.1:41001` while a dial is `blocked`, `handshaking`, `handshaking_blocked`, `handshaking_done_blocked`, `backlog`, `backlog_reset`, or `open` returns `syscall.EADDRINUSE` without mutating counters. Subsequent `StartDial` calls verify that cancel, timeout, refused dial, and `CloseConn` (from `open` or `backlog_reset`) release `10.0.0.1:41001` for reuse.
14. **BubbleTeardownAndRaceFreedom.** Every trace creates `wiretest.Net` and its goroutines inside a fresh `testing/synctest` bubble and verifies on `Cleanup` that zero goroutines leak and zero bubble deadlocks remain under `-race`.

## Bounds and exclusions

- **State space.** `model/WiretestNetDial.fizz` explores `28,812` unique states across `24` total actions for one `NetSwitch` role over fixed addresses `10.0.0.1:41001` and `10.0.1.1:8080`, six fault booleans (`part_c2s`, `part_s2c`, `isolated_cli`, `hold_c2s`, `hold_s2c`, `refused_srv`), `handshake_enabled` (`ToggleHandshakeDelay` and `AdvanceHandshake` using a `50ms` `StreamConfig.HandshakeDelay`), one TCP listener (bounded accept backlog per `D14`), and at most two dial attempts per trace (`dials_started < 2`). Because `handshakeDelay` (`50ms`) is shorter than `dialTimeout` (`10s`), `TimeoutDial` is disabled while unblocked in `handshaking`.
- **Total actions.** Every action ends with `else: pass` when its transition guard does not hold. FizzBee emits an explicit self-loop link for `else: pass`, which lets `fizzbee-mbt-server` validate 100 percent of every action in every random trace instead of aborting on the first disabled action.
- **Default and thorough MBT sweeps.** The default run executes `200` sequential traces (`25` actions each) and `50` parallel runs. The `--thorough` flag executes `1000` sequential traces (`35` actions each) and `200` parallel runs. Parallel runs exercise concurrent gRPC dispatch against `NetSwitchRoleAdapter`'s serialized `synctest` command bridge rather than concurrent lock-free `wiretest.Net` calls.
- **Exclusions.** The model covers listeners with `StreamListener.SetDeadline` disabled (zero deadline) and omits backlog-full rejection with multiple concurrent client ports, `Host.Crash` and `Host.Pause` (`D15`, covered by `.agents/skills/wiretest-synchronization/` and Go tests under `wiretest/`), post-handshake data transfer (`Read`, `Write`, `CloseRead`, `CloseWrite`, `Reset`), post-handshake connection cuts (`CloseConnections`, `ResetConnections`), `AddConnHook` callbacks (`OnHandshake`/`OnAccept`), `StreamFault` delay, segmentation, and disconnect draws, UDP routing and scheduling, ephemeral port allocation (`allocTCPPortLocked`/`allocUDPPortLocked`), DNS resolution (`resolveDialTargets`), and multi-client concurrent dials. Those paths are covered by `.agents/skills/wiretest-synchronization/`, `wiretest/net_test.go`, `wiretest/net_cut_test.go`, `wiretest/net_on_accept_test.go`, `wiretest/stream_listener_on_accept_test.go`, `wiretest/redesign_test.go`, and `wiretest/loopback_oracle_test.go`.

## Distinguish a product bug from model drift

1. Replay the failing trace with `--seq-seed <seed> --max-parallel-runs 0` and read the mismatched role field and action history printed by `fizzbee-mbt-runner`.
2. Reproduce the exact sequence inside a `synctest.Test` in `wiretest/net_test.go`.
3. If `wiretest.Net` misclassifies a timeout counter, leaks a client TCP port, skips a partition or hold block, leaves an accept goroutine stuck, or panics on bubble teardown, fix the corresponding `wiretest/net*.go` file. Never weaken an assertion in `model/WiretestNetDial.fizz` or mask a real counter in `mbt/wiretest_net_dial_adapters.go`.
4. If an intentional change in `wiretest/{net,net_dial,net_listener,net_topology}.go` alters documented behavior, update `model/WiretestNetDial.fizz`, regenerate `mbt/wiretest_net_dial_interfaces.go` and `mbt/wiretest_net_dial_test.go` with `fizz mbt-scaffold` and `gofmt`, update `mbt/wiretest_net_dial_adapters.go`, rerun `--thorough --check-scaffold`, update the pinned SHA-256 digests in `scripts/check.go`, and confirm `--thorough --strict-drift --check-scaffold` passes.
