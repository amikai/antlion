// Package wiretest provides in-memory TCP and UDP transports, deterministic
// fault injection, and a multi-host virtual network compatible with
// [testing/synctest].
//
// # Choosing a transport
//
// Pick the entry point that matches the scope of your test:
//
//   - Multi-host virtual network ([Net] and [Host]). Simulate IPv4 and IPv6
//     hosts, DNS resolution, network partitions, held microbursts, host crashes
//     or pauses, link latency, packet loss, TCP segmentation, and packet
//     captures.
//   - Point-to-point endpoints ([NewPipePair], [NewPipeListener],
//     [NewPacketPair], and [NewPacketPairWithAddrs]). Connect one client and
//     one server directly in memory when a test needs no IP routing or fault
//     policies.
//   - Socket fault wrappers ([WrapConn], [WrapListener], and
//     [WrapPacketConn]). Add deterministic delay, bandwidth limits,
//     segmentation, packet loss, truncation, or byte-count disconnects to any
//     existing [net.Conn], [net.Listener], or [net.PacketConn], including real
//     OS sockets.
//
// Two subpackages extend [Net] and the socket wrappers. Package
// [github.com/amikai/antlion/wiretest/explore] runs a test across systematic
// fault combinations and replays any failure from a single-line plan string.
// Package [github.com/amikai/antlion/wiretest/pcapng] exports [Net] traces as
// Wireshark PCAPNG files.
//
// # Core concepts
//
//   - [Net] is an in-memory IPv4 and IPv6 network switch. Bind TCP servers with
//     [Net.Listen] ([StreamListener]) and UDP endpoints with [Net.ListenPacket]
//     ([PacketEndpoint]). Connect clients with [Net.DialContext] or
//     [Net.DialFromContext], configure hostname lookup with [Net.SetResolver],
//     and read cumulative traffic counters from [Net.StreamStats] and
//     [Net.PacketStats].
//   - [Host] represents one virtual machine on a [Net], created with
//     [Net.NewHost]. Each [Host] owns its configured IP addresses or CIDR
//     prefixes, an isolated loopback namespace (127.0.0.1 and ::1), and
//     wildcard port bindings that do not collide with other hosts. Pass
//     [Host.DialContext] to [net/http.Transport] or third-party clients to dial
//     from that host without changing production code. Call [Host.Isolate],
//     [Host.Rejoin], [Host.Pause], [Host.Resume], or [Host.Crash] to test node
//     outages and restarts.
//   - [StreamConn] is the full-duplex stream connection returned by [Net],
//     [PipeListener], and [NewPipePair]. Beyond [net.Conn], it supports
//     half-close ([StreamConn.CloseRead], [StreamConn.CloseWrite]), immediate
//     TCP RST ([StreamConn.Reset]), dynamic receive-buffer sizing
//     ([StreamConn.SetReadBufferSize]), and live per-connection fault controls
//     ([StreamConn.Stall], [StreamConn.Fail], [StreamConn.DropNext],
//     [StreamConn.CutAfterBytes], and [StreamConn.SetMaxSegment]).
//   - Topology controls on [Net] alter reachability while traffic is running.
//     [Net.SetPartition], [Net.PartitionHalves], [Net.PartitionBridge],
//     [Net.PartitionMajoritiesRing], and [Net.Isolate] blackhole matching
//     paths; [Net.Heal] and [Net.HealAll] restore them. [Net.Hold] stalls
//     datagrams and stream writes in flight without dropping them until
//     [Net.Release] or [Net.ReleaseAll] delivers them together.
//     [Net.RefuseDials] rejects new TCP dials with [syscall.ECONNREFUSED], and
//     [Net.CloseConnections] or [Net.ResetConnections] cuts active TCP streams.
//     Address parameters act as selectors: a [*net.TCPAddr] or [*net.UDPAddr]
//     with a non-zero port matches that single endpoint, while a [*net.IPAddr]
//     or port 0 matches all ports on that IP.
//   - Link policies, hooks, and observers shape and inspect traffic on [Net].
//     [StreamConfig] and [PacketConfig] configure seeded delay, jitter, bimodal
//     tail latency, bandwidth pacing, TCP segmentation, disconnects, packet
//     loss, burst loss ([GilbertElliottConfig]), duplication, truncation, and
//     corruption across the whole network or on one directed path
//     ([Net.SetLinkStreamConfig], [Net.SetLinkPacketConfig]). For per-message
//     control, [Net.AddPacketHook] and [Net.AddPacketPolicy] return a
//     [PacketAction] per UDP datagram, [Net.AddConnHook] and
//     [StreamListener.AddConnHook] run [ConnHook] callbacks on TCP handshake
//     and accept, and [Net.AddObserver] delivers [TraceEvent] records to
//     [TraceBuffer] or custom [Observer] implementations.
//   - [FaultConn], [FaultListener], and [FaultPacketConn] wrap an existing
//     connection or listener with [StreamFault] or [PacketFault] rules.
//     [FaultConn] also provides the same live [FaultConn.Stall],
//     [FaultConn.Fail], [FaultConn.DropNext], and [FaultConn.Reset] controls as
//     [StreamConn].
//
// # Virtual time with testing/synctest
//
// Every [Net], [Host], endpoint, and fault wrapper works with real wall-clock
// timers by default. Inside [testing/synctest.Test], idle timers advance the
// fake clock immediately so multi-second client timeouts and retry backoffs
// complete in milliseconds:
//
//	synctest.Test(t, func(t *testing.T) {
//		vnet := wiretest.NewNet(42)
//		defer vnet.Close()
//
//		srv := vnet.NewHost("10.0.0.1")
//		ln := srv.MustListen("tcp", "10.0.0.1:8080")
//		defer ln.Close()
//
//		cli := vnet.NewHost("10.0.0.2")
//		cli.Isolate()
//
//		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
//		defer cancel()
//		_, err := cli.DialContext(ctx, "tcp", "10.0.0.1:8080")
//		// 30s virtual dial timeout finishes in milliseconds of real time.
//		_ = err
//	})
//
// When running inside [testing/synctest.Test], create every [Net], [Host],
// endpoint, and wrapper inside the bubble callback that uses it, and call
// [Net.Close] before the callback returns. Using an endpoint across bubble
// boundaries panics under [testing/synctest].
//
// On [Net], [StreamConn.Write] buffers delayed and bandwidth-paced data in
// flight and returns as soon as receive-buffer space is available, so callers
// that hold a [sync.Mutex] across Write (such as [golang.org/x/crypto/ssh]
// during handshake) do not stall the [testing/synctest] clock. By contrast,
// [FaultConn.Write] waits synchronously for outbound [StreamFault.Delay] and
// [StreamFault.Bandwidth] on the caller's goroutine; avoid holding a
// [sync.Mutex] across a delayed [FaultConn.Write] inside a bubble, or enable
// outbound delay with [FaultConn.SetFault] after handshake completes.
//
// # Reproducible event order
//
// A seed determines every random fault decision, not the order in which Go
// schedules runnable goroutines. Links have zero delay by default, so under
// [testing/synctest] a request, its reply, and a competing request can all run
// at the same virtual timestamp in any goroutine order.
//
// When a test depends on arrival order across concurrent peers, set a positive
// [StreamConfig.MinDelay] or [PacketConfig.MinDelay] such as one millisecond so
// network hops occur at distinct virtual timestamps. Goroutines that wake at
// the exact same virtual timestamp can still run in any order.
//
// # Differences from OS sockets
//
// Virtual endpoints match OS loopback sockets ([*net.TCPConn], [*net.UDPConn],
// and [*net.TCPListener]) on deadlines, half-close draining, error classes, and
// [StreamConn.SetLinger]. OS file-descriptor methods such as File and
// SyscallConn are omitted. Buffer capacities are configured explicitly through
// [StreamConn.SetReadBufferSize], [PipeListener.SetReadBufferSize],
// [StreamConfig.ReadBufferSize], and [PacketConfig.QueueCap]. On [Net],
// [StreamListener.Accept] timeout errors report "tcp" and [PacketEndpoint]
// deadline errors report "udp" in [*net.OpError.Net] rather than family-specific
// names (tcp4, tcp6, udp4, or udp6).
//
// On UDP endpoints, sending to a partitioned, isolated, paused, or lossy path
// succeeds and returns (len(p), nil) just like an OS UDP socket dropping
// packets downstream; sending on a closed endpoint or to an incompatible
// address family returns an error immediately.
//
// Three TCP behaviors intentionally differ from OS sockets for deterministic
// testing:
//
//   - Local half-close errors. After [StreamConn.CloseRead] or
//     [FaultConn.CloseRead], local Read calls return [net.ErrClosed] instead of
//     [io.EOF]. After [StreamConn.CloseWrite] or [FaultConn.CloseWrite], local
//     Write calls return [net.ErrClosed] instead of [syscall.EPIPE]. This rule
//     applies to [FaultConn] even when wrapping a real [*net.TCPConn].
//   - First write after peer close. Once the peer closes its read half, the
//     next [StreamConn.Write] immediately returns [syscall.EPIPE] instead of
//     accepting one probe write before an asynchronous RST arrives.
//   - Close with unread inbound bytes. [StreamConn.Close] sends a graceful FIN
//     even when unread bytes remain in the local receive buffer, allowing
//     previously written outbound bytes to drain before [io.EOF]. Call
//     [StreamConn.SetLinger] with 0 before Close, or call [StreamConn.Reset] or
//     [FaultConn.Reset], to abort immediately with [syscall.ECONNRESET].
package wiretest
