// Package explore runs a scenario across systematic fault combinations, replays
// any failing sequence from a single-line plan string, checks branch
// reachability, and detects stalled [testing/synctest] iterations.
//
// # Core concepts
//
//   - Runners ([Run], [Replay], [Check], and [Report]). [Run] executes a
//     callback across the 0-fault baseline, all discovered 1-fault plans, and
//     up to [DefaultMaxFaults] (2) faults per plan in breadth-first order,
//     capping occurrences per site at [DefaultMaxPerSite] (3). Because plans
//     run shortest-first, the first failure reports a minimum-fault
//     counterexample along with a single-line replay command. Each run executes
//     inside an isolated [testing/synctest.Test] bubble by default, or on the
//     real clock when [WithRealTime] is passed. [Replay] runs one named plan in
//     a regression test, and [Check] returns (*[Report], error) (concrete error
//     [*Error] containing [Failure] entries) without failing the outer
//     [*testing.T].
//   - Per-run handle ([T]). Each iteration receives its own [*T] implementing
//     [testing.TB] with isolated [T.Context], [T.Cleanup], [T.TempDir],
//     [T.Setenv], [T.Chdir], and buffered logs ([T.Log], [T.Logf], [T.Attr])
//     emitted only when a run fails.
//   - Network and transport hooks. Attach [*T] to [wiretest.Net], listeners,
//     dialers, or connections to explore transport faults automatically:
//     [T.HookPackets] explores UDP datagram faults ([PacketDrop],
//     [PacketDelay], [PacketDuplicate], [PacketTruncate], [PacketCorrupt],
//     [PacketHold], [PacketCustom]), using [WithPacketServers] to group retries
//     from fresh ephemeral client ports under one site key; [T.HookAccept] and
//     [T.HookListenerAccept] explore server-side TCP accept faults
//     ([AcceptReset], [AcceptClose], [AcceptDropOutbound], [AcceptDropInbound],
//     [AcceptCutAfterBytes], [AcceptStall], [AcceptCustom]);
//     [T.WrapDialContext] explores client dial errors ([DialRefused],
//     [DialTimeout], [DialCustom]) and optional stream faults
//     ([WithDialStreamOptions]); and [T.WrapListener] and [T.WrapConn] return
//     [*Listener] and [*Conn] (implementing [FaultControl]) to explore
//     per-Write and per-Read stream faults ([TransferReset], [TransferClose],
//     [TransferDropSilent], [TransferPartialReset], [TransferStall],
//     [TransferFail], [TransferCustom]).
//   - Operation and reply-loss hooks. Inside a protocol double or state
//     machine, [T.Op] and [T.RunOp] evaluate [OpPass], [OpFailBefore] (abort
//     before state mutation), and [OpFailAfter] (commit state mutation, then
//     lose the reply). Use [T.BeginOp] ([*OpScope]) or [T.FailBefore] and
//     [T.FailAfter] when pre-commit and post-commit points live in separate
//     callbacks, and [T.Fault] or [T.Choose] for custom fault branches. Pair
//     [OpFailAfter] with [T.AttachNet] (or [T.TrackListenerAccept] or
//     [T.WrapListener]) and [T.DropReplyConn], [T.DropReplyAddr], or
//     [T.DropReplyPacket] to drop the server's outbound TCP or UDP reply
//     without counting that reply as a second fault site. Wrap persistent
//     connections with [T.WrapListener] or [T.WrapConn] when arming
//     [wiretest.DropSilent] or multiple reply drops on one connection.
//   - Plans and single-line replay ([Plan] and [Step]). Every [Plan] formats
//     as "none" for the 0-fault baseline, or comma-separated
//     "<site>@<at>=<action>" tokens where at is the 1-based site occurrence
//     count (with reserved delimiter bytes escaped as uppercase %XX). Set
//     [ReplayEnvVar] ("WIRETEST_EXPLORE_REPLAY") on the command line or call
//     [Replay] to run a single plan; replay fails with [FailureReplay] if any
//     scheduled step goes unfired during a passing run.
//   - Reachability checks ([T.Goal] and [T.Sometimes]). Assert that a recovery
//     or fallback branch runs in at least one passing, non-skipped iteration
//     across a full exploration so a misconfigured filter or hook never passes
//     vacuously. During single-plan replay, unsatisfied reachability checks
//     stay non-fatal unless [WithAssertSometimesOnReplay] is set.
//   - Stall watchdog ([WithStallTimeout], [StallEnvVar], [T.Heartbeat], and
//     [T.OnStall]). Blocking inside a [testing/synctest] bubble on a contended
//     [sync.Mutex], an unbubbled channel, or a busy loop freezes virtual time
//     without triggering native synctest deadlock detection. [Run] and [Check]
//     watch wall-clock progress from outside the bubble and fail stalled runs
//     with [FailureStall] and bubble goroutine stacks instead of hanging until
//     go test -timeout.
package explore
