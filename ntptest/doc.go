// Package ntptest provides an in-process NTPv4 server-mode test double and
// 48-byte wire header codec for testing NTP and SNTP clients.
//
// Use [NewServer] in tests, or [NewUnstartedServer] to configure [Server.PacketConn]
// or runtime controls before [Server.Start].
//
// # Core concepts
//
//   - [Server] answers Mode 3 client requests over UDP with configurable clock
//     offset ([Server.SetOffset], [Server.SetTime]), one-way propagation delays
//     ([Server.SetNetworkDelay]), and symmetric authentication keys
//     ([Server.SetKey], [Server.SetRequireAuth]).
//   - [Exchange] is passed to [Server.SetOnPacket] to mutate reply header
//     fields, send a Kiss-o'-Death ([Exchange.Kiss]) or crypto-NAK
//     ([Exchange.CryptoNAK]), drop or delay a reply, or send raw bytes.
//   - [RecordedRequest] entries capture valid Mode 3 requests via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests],
//     while [Server.RequestCount] counts all received datagrams (including
//     discarded packets).
//   - [Packet], [ParsePacket], [Timestamp], [ShortFormat], and MAC helpers
//     ([AppendMAC], [VerifyMAC]) encode and decode wire headers.
//
// # Scope
//
// [Server] handles RFC 5905 Mode 3 client requests for NTP versions 1 through 4
// and replies with Mode 4 server packets, supporting optional symmetric key
// authentication ([Server.SetKey], [Server.SetRequireAuth]) using MD5, SHA-1,
// SHA-256, SHA-512 (RFC 5905 §7.3), and AES-128 / AES-256 CMAC (RFC 8573), as
// well as crypto-NAK fault injection ([Exchange.CryptoNAK]). Other modes and
// versions are discarded without a reply. Extension fields after the 48-byte
// header remain in [Exchange.RequestRaw] and are never reflected in replies
// (RFC 7822 §4). Symmetric active/passive, broadcast, control (Mode 6), private
// (Mode 7), Autokey (RFC 5906), and NTS (RFC 8915) are out of scope.
//
// # testing/synctest
//
// Inside a [testing/synctest] bubble, use the in-memory transports and
// fault-injection wrappers from [github.com/amikai/antlion/wiretest].
// Construct a [Server] with [NewUnstartedServer] and assign a UDP endpoint from
// wiretest.NewNet (via MustListenPacket) or wiretest.NewPacketPair (optionally
// wrapped with wiretest.WrapPacketConn) to [Server.PacketConn] before calling
// [Server.Start].
package ntptest
