// Package wiretest provides in-memory network transports, a multi-endpoint
// virtual network switch, and deterministic fault wrappers for network tests,
// including [testing/synctest] virtual-clock tests.
//
// # Architecture
//
// The package organizes virtual networking into three composable components.
//
// Point-to-point transports replace OS sockets with channel-based and
// timer-based equivalents that block durably under [testing/synctest].
// [PacketConn] pairs two UDP datagram endpoints, while [StreamConn] and
// [PipeListener] pair buffered full-duplex byte streams with half-close, TCP
// reset, read-buffer backpressure, asynchronous inflight delay and bandwidth
// pacing, and live fault injection ([StreamConn.Fail], [StreamConn.Stall],
// [StreamConn.DropNext], [StreamConn.SetFault], and [StreamConn.Reset]).
//
// Fault wrappers wrap external [net.PacketConn], [net.Conn], or [net.Listener]
// implementations (such as OS [*net.TCPConn] and [*net.UDPConn] sockets) to
// inject deterministic delay, jitter, bandwidth pacing, packet drops,
// truncation, stream segmentation, and mid-connection disconnects. See
// [FaultPacketConn], [FaultConn], and [FaultListener]. Both [*StreamConn] and
// [*FaultConn] implement [FaultControl]. Delay waits on [FaultConn] block
// synchronously on bubble-local timers without reordering traffic; delay and
// bandwidth waits on [StreamConn] queue chunks asynchronously into each half's
// inflight queue so [StreamConn.Write] returns immediately while buffer space
// remains and never holds caller locks across virtual sleeps. Random faults
// draw from independent inbound and outbound [math/rand/v2] PCG streams seeded
// by Seed, and [FaultListener] derives distinct streams per accepted
// connection.
//
// [Net] routes multi-endpoint IPv4 and IPv6 TCP and UDP traffic by virtual
// host:port address. [Net.Listen] binds [StreamListener] endpoints that assign
// seeded per-connection [StreamFault] values. [Net.ListenPacket] binds
// [PacketEndpoint] sockets scheduled through an in-flight delivery heap that
// models latency, packet reordering, loss, duplication, truncation, and
// single-bit corruption. A [Net] seed gives each client the same faults even
// when clients dial concurrently, if they use distinct host IPs through
// [Net.Dialer] or fixed local ports through [Net.DialFromContext]. [Net.Dial],
// [Net.DialContext], [Net.DialFromContext], and [Dialer] connect standard
// library and third-party dialers over the same virtual address table, and
// [Net.SetResolver] resolves non-literal host names (for example through a
// virtual DNS server hosted on the same [Net]) before dialing.
// [Net.SetLinkPacketConfig] and [Net.SetLinkStreamConfig] apply directed
// per-link (from -> to) gray-failure impairments (including
// [StreamConfig.Bandwidth] and [StreamConfig.HandshakeDelay] for TCP) that
// override switch-wide defaults; continuous physical parameters update live on
// active TCP streams. [Net.SetOnPacket] installs a
// per-packet hook receiving [PacketInfo] and returning a [PacketAction] for
// deterministic UDP fault injection. [Net.Hold],
// [Net.Release], and [Net.ReleaseAll] stall directed links and flush buffered
// UDP datagrams and TCP writes in bursts, while [Net.SetPartition],
// [Net.Isolate], [Net.PartitionHalves], [Net.PartitionBridge],
// [Net.PartitionMajoritiesRing], [Net.Rejoin], [Net.Heal], and [Net.HealAll]
// apply and selectively or globally clear blackhole partitions across UDP
// packets, pending TCP dials, and established TCP streams.
// [Net.ActiveConnections], [Net.CloseConnections], [Net.ResetConnections],
// [Net.RefuseDials], and [Net.AllowDials] count, close, or reset accepted TCP
// connections and refuse or re-allow TCP dials for selected hosts or endpoints
// independently of holds and partitions. [Net.SetOnAccept] and
// [StreamListener.SetOnAccept] inspect or rewrite the [StreamFault] and apply
// live [StreamConn] controls for specific accepted connections (for example,
// faulting only the nth connection) using [ConnInfo].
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
// Every transport, [Net] switch, and fault wrapper also runs outside a bubble
// with real timers. When you run inside [testing/synctest], create each
// transport, [Net], and fault wrapper inside the [testing/synctest.Test]
// callback that drives it, and call [Net.Close] before the callback returns.
// Internal channels, timers, and the lazy UDP delivery scheduler bind to the
// bubble that creates them. Crossing a bubble boundary panics under
// [testing/synctest].
//
// Package initialization warms Go's pure-Go [net.Resolver] configuration
// outside any bubble so PreferGo resolvers work across multiple
// [testing/synctest] bubbles.
//
// [StreamConn.Write] enqueues delayed and bandwidth-paced chunks asynchronously
// into each half's inflight queue and returns immediately while buffer space
// remains, so protocols that hold a [sync.Mutex] across Write (such as
// [golang.org/x/crypto/ssh] handshakeTransport) never stall the
// [testing/synctest] clock. On external connections wrapped with [FaultConn],
// outbound [StreamFault.Delay] still sleeps synchronously inside
// [FaultConn.Write]; avoid holding an unbubbled [sync.Mutex] across a delayed
// [FaultConn.Write] inside a bubble, or enable outbound delay via
// [FaultConn.SetFault] after handshake settles.
//
// # Differences from OS sockets
//
// Virtual transports align with OS loopback sockets ([*net.TCPConn],
// [*net.UDPConn], and [*net.TCPListener]) on observable Go contracts that
// callers branch on, including deadlines, peer half-close draining, error
// classes, and [StreamConn.SetLinger]. Where kernel scheduling, asynchronous
// packet timing, or hidden socket buffers would make [testing/synctest] runs
// nondeterministic, wiretest chooses synchronous, predictable semantics instead.
// OS file-descriptor APIs such as File and SyscallConn are omitted. Buffer
// sizing is exposed explicitly through [StreamConn.SetReadBufferSize],
// [PipeListener.SetReadBufferSize], and [PacketConfig.QueueCap]. On [Net],
// [StreamListener.Accept] timeout errors report "tcp" and [PacketEndpoint]
// deadline setter errors report "udp" in [*net.OpError.Net] rather than
// family-specific names (tcp4, tcp6, udp4, or udp6).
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
