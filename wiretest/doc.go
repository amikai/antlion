// Package wiretest provides in-memory network transports and a deterministic
// multi-host virtual network switch compatible with [testing/synctest].
//
// # Architecture
//
// Dependencies follow a strict acyclic chain:
//
//	wiretest/explore -> wiretest -> wiretest/internal/core
//
// Layer 0 (`wiretest/internal/core`) isolates synchronization and virtual-clock
// primitives: NotifyChan/WaitDeadline, caller-locked EventHeap/Scheduler,
// bounded PacketQueue, and paired bidirectional PipePair with single-pool
// 256 KiB default backpressure, two-phase reserved writes, blocking-period
// rebasing, cancel priority, CloseWriteAt, AbortPeer, and AbortLocal.
//
// Automated fault exploration lives in
// [github.com/amikai/antlion/wiretest/explore]. Optional packet-capture export
// lives in [github.com/amikai/antlion/wiretest/pcapng].
//
// # Virtual network switch
//
// Use [Net] when a test needs multi-host topology, link-level fault policies,
// partitions, holds, or packet tracing.
//
//   - Layer 1A ([Net], [Host], [StreamConn], [StreamListener], [PacketEndpoint])
//     provides the virtual switch skeleton with per-host isolated loopback,
//     multi-IP/CIDR, broadcast, multicast, [Host.Crash], [Host.Pause], bounded
//     TCP accept backlogs, and four pluggable seams invoked outside Net.mu and
//     core locks: two-phase [PacketPolicy] (PreFanout/PostFanout), [ConnHook]
//     (OnHandshake/OnAccept), [StreamOutboundPolicy], and read-only [Observer]
//     with comparable [TraceEvent] headers and borrowed payloads.
//   - Layer 1B ([StreamConfig], [PacketConfig], [GilbertElliottConfig],
//     [TraceBuffer]) provides asynchronous link policies with independent
//     per-fault PCG streams, opt-in KeepAlive, blackhole ETIMEDOUT / HealReset
//     handling, and ring-buffer tracing.
//
// # Point-to-point transports and socket wrappers
//
// Use point-to-point helpers when a protocol unit test needs zero-fault
// in-memory endpoints without a virtual switch: [NewPipePair],
// [NewPipeListener], [NewPacketPair], and [NewPacketPairWithAddrs] wrap Layer 0
// directly.
//
// Use the synchronous fault wrappers when injecting faults onto an existing
// [net.Conn], [net.Listener], or [net.PacketConn] (including real OS sockets
// or point-to-point transports): [WrapConn] returns [*FaultConn],
// [WrapListener] returns [*FaultListener], and [WrapPacketConn] returns
// [*FaultPacketConn], configured with [StreamFault] and [PacketFault]. Unlike
// [Net] link policies, wrappers run synchronously on the caller's goroutine
// with bubble-local timers and `wiretest/internal/streamctl` gates.
//
// # Reproducible event order
//
// A seed fixes the faults, not the order in which goroutines run. Links have no
// delay by default, so under [testing/synctest] a request, its reply, and the
// next request can all happen at the same virtual instant. The Go scheduler
// then decides which goroutine runs first, and the order can differ between
// runs with the same seed.
//
// If a test passes on some runs and fails on others, set a small
// [StreamConfig.MinDelay] or [PacketConfig.MinDelay], such as one millisecond.
// Events then get different virtual times, and the virtual clock orders them.
// Goroutines that wake at the same virtual time still run in any order.
//
// # Bubble creation rules
//
// Every transport, [Net] switch, [Host], and fault wrapper also runs outside a
// bubble with real timers. When you run inside [testing/synctest], create each
// transport, [Net], [Host], and wrapper inside the [testing/synctest.Test]
// callback that drives it, and call [Net.Close] before the callback returns.
// Internal channels, timers, and the lazy delivery scheduler bind to the bubble
// that creates them. Crossing a bubble boundary panics under [testing/synctest].
//
// Package initialization warms Go's pure-Go [net.Resolver] configuration
// outside any bubble so PreferGo resolvers work across multiple
// [testing/synctest] bubbles.
//
// [StreamConn.Write] enqueues delayed and bandwidth-paced chunks asynchronously
// into each half's inflight queue and returns immediately while buffer space
// remains, so protocols that hold a [sync.Mutex] across Write (such as
// [golang.org/x/crypto/ssh] handshakeTransport) never stall the
// [testing/synctest] clock. On connections wrapped with [FaultConn], outbound
// [StreamFault.Delay] sleeps synchronously inside [FaultConn.Write]; avoid
// holding an unbubbled [sync.Mutex] across a delayed write inside a bubble, or
// enable outbound delay via [FaultConn.SetFault] after handshake settles.
//
// # Differences from OS sockets
//
// Virtual transports align with OS loopback sockets ([*net.TCPConn],
// [*net.UDPConn], and [*net.TCPListener]) on observable Go contracts that
// callers branch on, including deadlines, peer half-close draining, error
// classes, and [StreamConn.SetLinger]. Where kernel scheduling, asynchronous
// packet timing, or hidden socket buffers would make [testing/synctest] runs
// nondeterministic, wiretest chooses synchronous, predictable semantics
// instead. OS file-descriptor APIs such as File and SyscallConn are omitted.
// Buffer sizing is exposed explicitly through [StreamConn.SetReadBufferSize],
// [PipeListener.SetReadBufferSize], [StreamConfig.ReadBufferSize], and
// [PacketConfig.QueueCap]. On [Net], [StreamListener.Accept] timeout errors
// report "tcp" and [PacketEndpoint] deadline setter errors report "udp" in
// [*net.OpError.Net] rather than family-specific names (tcp4, tcp6, udp4, or
// udp6).
//
// Three TCP behaviors intentionally differ from OS sockets:
//
//   - Local half-close errors. After [StreamConn.CloseRead] or
//     [FaultConn.CloseRead], subsequent local Read calls return [net.ErrClosed]
//     instead of [io.EOF]. After [StreamConn.CloseWrite] or
//     [FaultConn.CloseWrite], subsequent local Write calls return
//     [net.ErrClosed] instead of [syscall.EPIPE]. This rule applies to
//     [FaultConn] even when it wraps a real [*net.TCPConn].
//   - First write after peer close. Once the peer closes its read half, the
//     first subsequent [StreamConn.Write] immediately returns [syscall.EPIPE].
//     An OS TCP socket in CLOSE_WAIT accepts the initial probe write and
//     reports [syscall.EPIPE] only after the peer kernel's asynchronous RST
//     arrives.
//   - Close with unread inbound bytes. [StreamConn.Close] sends a graceful FIN
//     even when unread bytes remain in the local receive buffer, so outbound
//     bytes already written still drain before [io.EOF]. An OS TCP socket emits
//     RST in that state. Call [StreamConn.SetLinger] with 0 before Close, or
//     call [StreamConn.Reset] or [FaultConn.Reset], to deliver
//     [syscall.ECONNRESET].
package wiretest
