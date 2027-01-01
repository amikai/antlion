// Package explore runs a scenario across systematic fault combinations inside
// [testing/synctest] bubbles, replays any failing sequence from a single-line
// [Plan], and checks branch reachability.
//
// Experimental: the API in this package may change before v1.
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
//   - Transport hooks. Attach [*T] to [wiretest.Net], dialers, or connections
//     ([T.HookPackets], [T.HookAccept], [T.WrapDialContext], [T.WrapConn]) to
//     discover and inject UDP datagram, TCP accept, client dial, and stream
//     transfer faults. Unlike [wiretest.WrapConn], which attaches manual or
//     seeded fault controls to a connection, [T.WrapConn] turns Read and Write
//     calls into systematic fault points.
//   - Operation hooks. Inside a protocol server or state machine, evaluate
//     pre-commit and post-commit fault branches with [T.Op], [T.RunOp],
//     [T.BeginOp], [T.Fault], or [T.Point].
package explore
