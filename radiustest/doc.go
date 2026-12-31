// Package radiustest provides an in-process RADIUS server test double and wire
// codec over UDP, TCP (RFC 6613), and RadSec TLS (RFC 6614) for testing
// authentication, accounting, and dynamic authorization (CoA and Disconnect)
// clients.
//
// Use [NewServer], [NewTCPServer], [NewTLSServer], or [NewMTLSServer] in
// loopback tests, or [NewUnstartedServer] to inject
// [github.com/amikai/antlion/wiretest] endpoints for [testing/synctest] or
// configure [Server.TLS], [Server.Secret], users, or hooks before
// [Server.Start].
//
//   - [Server] answers Access-Request, Accounting-Request, Status-Server,
//     CoA-Request, and Disconnect-Request packets over UDP, TCP, or RadSec
//     TLS and mTLS, and provides [Server.Dial] and [Server.DialTLS] client
//     helpers. See [Server] for supported authentication methods and
//     [testing/synctest] setup.
//   - [Exchange] is passed to [Server.SetOnPacket] to inspect attributes,
//     override reply codes or attributes, inject delays or drops, or send raw
//     bytes.
//   - [RecordedRequest] entries capture verified requests via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests],
//     while [Server.RequestCount] counts all received datagrams and frames.
//   - [Packet], [ParsePacket], [Attribute], and [VendorAttribute] helpers
//     ([StringAttr], [Uint32Attr], [IPv4Attr], [VSA]) encode and decode RADIUS
//     wire packets.
package radiustest
