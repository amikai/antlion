// Package explore runs a scenario across systematic fault combinations inside
// [testing/synctest] bubbles, replays any failing [Plan], and checks branch
// reachability.
//
// Experimental: the API in this package may change before v1.
//
//   - Runners. [Run] executes a callback across the 0-fault baseline and
//     bounded multi-fault plans shortest-first, failing the test with a
//     minimum-fault counterexample and copy-pasteable replay snippets. [Replay]
//     executes one [Plan] (built with [NewPlan] or [MustPlan] from [Step] or
//     typed builders such as [PacketStep], [AcceptStep], [DialStep],
//     [DialWriteStep], [DialReadStep], [WriteStep], [ReadStep], and [OpStep])
//     in a regression test, and [Check] returns (*[Report], error) (concrete
//     [*Error]) without failing the outer [testing.TB]. Passing a nil
//     [testing.TB] to [Check] runs in headless mode (for example inside
//     rapid.MakeFuzz or a standalone CLI).
//   - Pluggable exploration. [WithChooser] runs one dynamic iteration driven
//     by an external [Chooser] (serialized across concurrent goroutines), with
//     [ByteChooser] adapting byte slices from [testing.F]. [WithStrategy]
//     replaces the default [NewBFSStrategy] (or uses [NewSwarmStrategy]) with
//     a factory accepting [SearchConfig] and returning a [Strategy] receiving
//     [Outcome] feedback (including per-iteration [Watermark] guidance from
//     [T.Maximize] and [T.Minimize]). [WithRegress] pins static regression
//     plans to run before the strategy starts. [WithShrink] and
//     [WithShrinkMatch] run delta-debugging plan minimization after a
//     multi-fault failure, reporting [Failure.ShrinkRuns] and
//     [Failure.ShrinkTruncated].
//   - Per-run handle. Each iteration receives an isolated [*T] implementing
//     [testing.TB] with buffered logs emitted only on failure, [T.Goal] and
//     [T.Sometimes] reachability checks, [T.Maximize] and [T.Minimize]
//     guidance watermarks, and a wall-clock stall watchdog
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
