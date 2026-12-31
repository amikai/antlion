// Package explore runs a scenario across systematic fault combinations inside
// [testing/synctest] bubbles, replays any failing sequence from a single-line
// [Plan], and checks branch reachability.
//
//   - Runners. [Run] executes a callback across the 0-fault baseline and
//     bounded multi-fault plans shortest-first, failing the test with a
//     minimum-fault counterexample and single-line replay command. [Replay]
//     executes one named plan in a regression test, and [Check] returns
//     (*[Report], error) (concrete [*Error]) without failing the outer
//     [*testing.T].
//   - Per-run handle. Each iteration receives an isolated [*T] implementing
//     [testing.TB] with buffered logs emitted only on failure, [T.Goal] and
//     [T.Sometimes] reachability checks, and a wall-clock stall watchdog
//     ([WithStallTimeout]).
//   - Transport hooks. Attach [*T] to [wiretest.Net], listeners, dialers, or
//     connections ([T.HookPackets], [T.HookAccept], [T.HookListenerAccept],
//     [T.WrapDialContext], [T.WrapListener], [T.WrapConn]) to discover and
//     inject UDP datagram, TCP accept, client dial, and stream transfer faults.
//     Bound [wiretest.Net] traces are flushed automatically to failure.pcapng
//     on failing iterations, or to an explicit path with [WithPCAPNG].
//   - Operation and reply-loss hooks. Inside a protocol server or state
//     machine, evaluate pre-commit and post-commit fault branches with [T.Op],
//     [T.RunOp], [T.BeginOp], [T.Fault], or [T.Choose], and pair [OpFailAfter]
//     with [T.DropReplyConn], [T.DropReplyAddr], or [T.DropReplyPacket] to
//     lose outbound replies without counting the drop as a second fault site.
package explore
