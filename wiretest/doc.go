// Package wiretest provides in-memory TCP and UDP transports, deterministic
// fault injection, and a multi-host virtual network compatible with
// [testing/synctest].
//
// Pick the entry point that matches the scope of your test:
//
//   - Virtual network ([Net] and [Host]). Simulate multiple IPv4 and IPv6
//     machines with isolated loopback, DNS resolution, partitions, packet
//     holds, host crashes or pauses, seeded link faults ([StreamConfig] and
//     [PacketConfig]), hooks ([PacketPolicy] and [ConnHook]), and tracing
//     ([Observer] and [TraceBuffer]).
//   - Point-to-point endpoints ([NewPipePair], [NewPipeListener],
//     [NewPacketPair], and [NewPacketPairWithAddrs]). Connect one client and
//     one server directly in memory ([StreamConn] and [PacketConn]) without IP
//     routing.
//   - Fault wrappers ([WrapConn], [WrapListener], and [WrapPacketConn]). Wrap
//     any existing [net.Conn], [net.Listener], or [net.PacketConn], including
//     real OS sockets, with deterministic delay, bandwidth limits,
//     segmentation, packet loss, truncation, or disconnects ([StreamFault],
//     [PacketFault], [FaultConn], [FaultListener], and [FaultPacketConn]).
//
// Two subpackages build on these transports. Package
// [github.com/amikai/antlion/wiretest/explore] (experimental) searches
// multi-fault combinations and replays failures from a single-line plan.
// Package [github.com/amikai/antlion/wiretest/pcapng] exports [Net] UDP
// packet payloads and synthetic TCP lifecycle markers as Wireshark PCAPNG
// captures.
//
// # Reproducible event order
//
// Every transport, [Net], [Host], and wrapper runs with real timers by default
// and runs inside [testing/synctest.Test] when created and closed within the
// bubble. A seed fixes random fault decisions, not Go goroutine scheduling
// order; set a positive [StreamConfig.MinDelay] or [PacketConfig.MinDelay] when
// a test depends on arrival order across concurrent peers.
package wiretest
