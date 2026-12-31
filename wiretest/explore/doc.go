// Package explore runs deterministic bounded fault-plan exploration, single-line
// replay, reachability checks, and real-time stall detection for
// [github.com/amikai/antlion/wiretest] and protocol test doubles.
//
// # Bounded fault exploration
//
// [Explore] executes a scenario callback repeatedly across a 0-fault baseline
// run, all discovered 1-fault plans, and up to [DefaultMaxFaults] (2) faults per
// plan. Each iteration runs inside an isolated [testing/synctest.Test] bubble
// by default (or on the real clock when [WithRealTime] is passed) and receives
// a per-run [*T] implementing [testing.TB].
//
// Plans are discovered dynamically in breadth-first order:
//
//   - After all scheduled prefix faults in a k-fault plan fire, subsequent
//     fault boundaries up to [DefaultMaxPerSite] occurrences per site propose
//     candidate (k+1)-th faults, uncovering retry, reconnect, and fallback paths
//     that never execute during the 0-fault baseline run.
//   - Concurrent t=0 fault sites observed before the first fault in two
//     1-fault runs are also paired into a 2-fault plan and deduplicated by
//     canonical sorted target key.
//
// Because plans execute in breadth-first order, stopping at the first failure
// produces a counterexample with minimum injected fault count.
//
// # Network, stream, dial, and protocol-double composition
//
// Transport hooks and operation-boundary hooks compose on the same [wiretest.Net]
// or standalone listener without modifying core wiretest files:
//
//   - [T.AttachNet], [T.HookPackets], and [T.HookAccept] register hooks on
//     [*wiretest.Net] via [wiretest.Net.AddPacketHook] and
//     [wiretest.Net.AddConnHook]. [T.TrackListenerAccept] and
//     [T.HookListenerAccept] attach directly to a [*wiretest.StreamListener]
//     via [wiretest.StreamListener.AddConnHook].
//   - [T.WrapConn] and [T.WrapListener] explore per-transfer Read and Write
//     faults while forwarding [FaultControl] controls and virtual DialContext
//     methods. Plain [net.Conn] values are wrapped with [wrap.WrapConn].
//     [T.WrapDialContext] explores client dial failures and optional stream
//     faults on established connections.
//   - [T.Op], [T.RunOp], [T.BeginOp], [T.FailBefore], and [T.FailAfter] split
//     pre-commit abort ([OpFailBefore]) from post-commit reply loss
//     ([OpFailAfter]). Pairing [OpFailAfter] with [T.DropReplyConn],
//     [T.DropReplyAddr], or [T.DropReplyPacket] lets a protocol server commit
//     its state change and drop the outbound TCP or UDP reply without double
//     counting the dropped reply as a separate transport fault site. Unwrapped
//     [FaultControl] endpoints support at most one armed outbound drop per
//     connection lifetime because unwrapped writes bypass explore. Wrap
//     persistent connections with [T.WrapListener] or [T.WrapConn] to explore
//     [wiretest.DropSilent] retries or queue multiple reply drops on one
//     connection.
//   - [AcceptCutAfterBytes] configures byte-count disconnects via
//     [wiretest.StreamConn.CutAfterBytes].
//
// # Single-line replay
//
// Every [Plan] formats as a single line without spaces or shell comment
// characters: "none" for the 0-fault baseline, or comma-separated
// "<site>@<at>=<action>" tokens where at is the 1-based site occurrence count.
// Reserved delimiter bytes ('%', ',', '@', '=', '#', ASCII control characters,
// and whitespace) use uppercase %XX escaping so IPv4, IPv6, and protocol site
// tags stay readable.
//
// Set [ReplayEnvVar] ("WIRETEST_EXPLORE_REPLAY") on the command line or call
// [Replay] in a regression test to execute one plan. Replay fails with
// [FailureReplay] if any scheduled step in the plan goes unfired during an
// otherwise passing run.
//
// # Reachability assertions
//
// [T.Sometimes] and [T.Goal] assert that a recovery or fault branch is reached
// in at least one passing, non-skipped run across a full exploration, preventing
// vacuous passes when filters or hooks never match. During single-plan replay,
// unsatisfied [T.Sometimes] and [T.Goal] checks remain non-fatal unless
// [WithAssertSometimesOnReplay] is set.
//
// # Out-of-bubble stall watchdog
//
// Blocking inside a [testing/synctest] bubble on a contended [sync.Mutex], an
// unbubbled channel, or an infinite loop is not durably blocking: virtual time
// freezes and native synctest deadlock detection cannot trigger. [Explore] and
// [Check] monitor an atomic progress counter from a real-time timer goroutine
// outside the bubble (configurable via [WithStallTimeout] or [StallEnvVar],
// "WIRETEST_EXPLORE_STALL"). When progress stalls, the watchdog snapshots
// bubble goroutine stacks with non-durable clock-blocking goroutines listed
// first, runs any registered [WithOnStall] and [T.OnStall] recovery hooks
// outside the bubble, and fails the test immediately instead of hanging until
// go test -timeout.
package explore
