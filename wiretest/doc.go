// Package wiretest provides in-memory network transports and a deterministic
// multi-host virtual network switch compatible with [testing/synctest].
//
// # Architecture
//
// The package is organized into three layers with a strict acyclic dependency
// chain:
//
//	wiretest/explore -> wiretest/wrap -> wiretest -> wiretest/internal/core
//
// Each layer has a distinct responsibility:
//
//   - Layer 0 (`wiretest/internal/core`) isolates minimal synchronization and
//     virtual-clock primitives (NotifyChan/WaitDeadline, caller-locked
//     EventHeap/Scheduler, bounded PacketQueue, and paired bidirectional
//     PipePair with single-pool 256 KiB default backpressure, two-phase reserved
//     writes, blocking-period rebasing, cancel priority, CloseWriteAt,
//     AbortPeer, and AbortLocal).
//   - Layer 1A ([Net], [Host], [StreamConn], [StreamListener], [PacketEndpoint])
//     provides the virtual switch skeleton with internal hostID namespaces
//     (per-host isolated loopback, multi-IP/CIDR, broadcast, multicast,
//     [Host.Crash], and [Host.Pause]), bounded TCP accept backlogs, and four
//     pluggable seams invoked strictly outside Net.mu and core locks:
//     two-phase [PacketPolicy] (PreFanout/PostFanout), [ConnHook]
//     (OnHandshake/OnAccept), [StreamOutboundPolicy], and read-only [Observer]
//     with comparable [TraceEvent] headers and borrowed payloads.
//   - Layer 1B ([StreamConfig], [PacketConfig], [GilbertElliottConfig],
//     [TraceBuffer], and optional [github.com/amikai/testkit/wiretest/pcapng])
//     provides flat default link policies with independent per-fault PCG
//     streams, opt-in KeepAlive and blackhole ETIMEDOUT / HealReset handling,
//     and ring-buffer tracing.
//
// Point-to-point zero-fault helpers ([NewPipePair], [NewPipeListener],
// [NewPacketPair], and [NewPacketPairWithAddrs]) wrap Layer 0 directly for
// protocol unit tests that do not need a virtual switch.
//
// External OS socket wrappers ([github.com/amikai/testkit/wiretest/wrap.Conn],
// [github.com/amikai/testkit/wiretest/wrap.Listener],
// [github.com/amikai/testkit/wiretest/wrap.PacketConn],
// [github.com/amikai/testkit/wiretest/wrap.StreamFault], and
// [github.com/amikai/testkit/wiretest/wrap.PacketFault]) live in
// [github.com/amikai/testkit/wiretest/wrap]. Automated fault exploration and
// [github.com/amikai/testkit/wiretest/explore.FaultControl] live in
// [github.com/amikai/testkit/wiretest/explore].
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
// Every transport, [Net] switch, [Host], and wrapper in
// [github.com/amikai/testkit/wiretest/wrap] also runs outside a bubble with
// real timers. When you run inside [testing/synctest], create each transport,
// [Net], [Host], and wrapper inside the [testing/synctest.Test] callback that
// drives it, and call [Net.Close] before the callback returns. Internal
// channels, timers, and the lazy delivery scheduler bind to the bubble that
// creates them. Crossing a bubble boundary panics under [testing/synctest].
//
// Package initialization warms Go's pure-Go [net.Resolver] configuration
// outside any bubble so PreferGo resolvers work across multiple
// [testing/synctest] bubbles.
//
// [StreamConn.Write] enqueues delayed and bandwidth-paced chunks asynchronously
// into each half's inflight queue and returns immediately while buffer space
// remains, so protocols that hold a [sync.Mutex] across Write (such as
// [golang.org/x/crypto/ssh] handshakeTransport) never stall the
// [testing/synctest] clock. On external connections wrapped with
// [github.com/amikai/testkit/wiretest/wrap.Conn], outbound
// [github.com/amikai/testkit/wiretest/wrap.StreamFault.Delay] still sleeps
// synchronously inside [github.com/amikai/testkit/wiretest/wrap.Conn.Write];
// avoid holding an unbubbled [sync.Mutex] across a delayed write inside a
// bubble, or enable outbound delay via
// [github.com/amikai/testkit/wiretest/wrap.Conn.SetFault] after handshake
// settles.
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
//     [github.com/amikai/testkit/wiretest/wrap.Conn.CloseRead], subsequent
//     local Read calls return [net.ErrClosed] instead of [io.EOF]. After
//     [StreamConn.CloseWrite] or
//     [github.com/amikai/testkit/wiretest/wrap.Conn.CloseWrite], subsequent
//     local Write calls return [net.ErrClosed] instead of [syscall.EPIPE]. This
//     rule applies to [github.com/amikai/testkit/wiretest/wrap.Conn] even when
//     it wraps a real [*net.TCPConn].
//   - First write after peer close. Once the peer closes its read half, the
//     first subsequent [StreamConn.Write] immediately returns [syscall.EPIPE].
//     An OS TCP socket in CLOSE_WAIT accepts the initial probe write and
//     reports [syscall.EPIPE] only after the peer kernel's asynchronous RST
//     arrives.
//   - Close with unread inbound bytes. [StreamConn.Close] sends a graceful FIN
//     even when unread bytes remain in the local receive buffer, so outbound
//     bytes already written still drain before [io.EOF]. An OS TCP socket emits
//     RST in that state. Call [StreamConn.SetLinger] with 0 before Close, or
//     call [StreamConn.Reset] or
//     [github.com/amikai/testkit/wiretest/wrap.Conn.Reset], to deliver
//     [syscall.ECONNRESET].
package wiretest
