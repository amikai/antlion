// Package dnstest provides an in-process DNS server (RFC 1035, RFC 3596,
// RFC 2782, RFC 6891, RFC 7858, RFC 8484, RFC 8659, and RFC 9460) over UDP,
// TCP, DNS-over-TLS (DoT), and DNS-over-HTTPS (DoH) for testing DNS clients and
// resolvers.
//
// Use [NewServer] for dual UDP and TCP on one loopback port, [NewUDPServer],
// [NewTCPServer], [NewTLSServer], [NewMTLSServer], or [NewDoHServer] for a
// single transport, and [NewUnstartedServer] to inject
// [github.com/amikai/antlion/wiretest] endpoints for [testing/synctest] or
// configure fields before [Server.Start].
//
//   - [Server] hosts an in-memory authoritative zone over UDP, TCP, DoT, or
//     DoH, and provides pre-wired [Server.Resolver] and [Server.HTTPClient]
//     helpers. See [Server] for supported record types, framing, and
//     [testing/synctest] setup.
//   - [Record] values (built with [RecordA], [RecordAAAA], [RecordCNAME],
//     [RecordTXT], [RecordMX], [RecordSRV], [RecordHTTPS], and sibling
//     constructors) populate the zone via [Server.AddRecord] or
//     [Server.SetRecords].
//   - [Exchange] is passed to [Server.SetOnQuery] to inspect a query, override
//     answers or [RCode] ([Exchange.SetRCode]), add latency ([Exchange.Delay]),
//     drop a reply ([Exchange.Drop]), or write raw wire bytes
//     ([Exchange.SendRaw]).
//   - [RecordedQuery] entries capture received queries for assertions via
//     [Server.Queries], [Server.WaitForQuery], and [Server.ResetQueries].
//   - [Message] and [ParseMessage] decode and encode raw DNS wire messages.
package dnstest
