// Package ntptest provides an in-process NTPv4 server-mode test double
// (RFC 5905) and 48-byte wire header codec for testing NTP and SNTP clients.
//
// Use [NewServer] in loopback tests, or [NewUnstartedServer] to inject a
// [github.com/amikai/antlion/wiretest] UDP endpoint for [testing/synctest] or
// configure runtime controls before [Server.Start].
//
//   - [Server] answers Mode 3 client requests over UDP with configurable clock
//     offset ([Server.SetOffset], [Server.SetTime]), one-way propagation delays
//     ([Server.SetNetworkDelay]), and symmetric authentication keys
//     ([Server.SetKey], [Server.SetRequireAuth]). See [Server] for supported
//     NTP versions, MAC algorithms, and [testing/synctest] setup.
//   - [Exchange] is passed to [Server.SetOnPacket] to mutate reply header
//     fields, send a Kiss-o'-Death ([Exchange.Kiss]) or crypto-NAK
//     ([Exchange.CryptoNAK]), drop or delay a reply, or send raw bytes.
//   - [RecordedRequest] entries capture valid Mode 3 requests via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests],
//     while [Server.RequestCount] counts all received datagrams.
//   - [Packet], [ParsePacket], [Timestamp], [ShortFormat], and MAC helpers
//     ([AppendMAC], [VerifyMAC]) encode and decode wire headers.
package ntptest
