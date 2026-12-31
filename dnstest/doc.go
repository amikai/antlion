// Package dnstest provides an in-process DNS server (RFC 1035 / RFC 3596 /
// RFC 2782 / RFC 6891 / RFC 7858 / RFC 8484 / RFC 8659 / RFC 9460) over UDP,
// TCP, DNS-over-TLS (DoT), and DNS-over-HTTPS (DoH) for testing DNS clients and
// resolvers.
//
// Use [NewServer] in tests (which binds UDP and TCP on the same loopback
// port so UDP-to-TCP truncation fallback works out of the box),
// [NewUDPServer], [NewTCPServer], [NewTLSServer],
// [NewMTLSServer], or [NewDoHServer] for a single transport, and
// [NewUnstartedServer] to configure [Server.PacketConn], [Server.Listener],
// [Server.TLS], [Server.DoH], [Server.DoHPath], records, delays, or hooks
// before calling [Server.Start].
//
// # Core concepts
//
//   - [Server] hosts an in-memory authoritative zone over UDP, TCP, DoT, or
//     DoH, and returns pre-wired [Server.Resolver] and [Server.HTTPClient]
//     helpers for client tests.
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
//
// # Supported DNS Surface
//
//   - Record types: A, AAAA, CNAME, PTR, NS, TXT, MX, SRV, SOA, CAA, SVCB,
//     HTTPS, and EDNS0 OPT. A query with an EDNS version other than 0 gets
//     BADVERS.
//   - Zone semantics: case-insensitive FQDN matching, CNAME chaining (up to 8
//     hops), NODATA (NOERROR with empty answer) when a name exists for other
//     types or only has names below it (RFC 8020 §3.1), and NXDOMAIN when a
//     name does not exist.
//   - Transports & framing: UDP 512-byte (or EDNS0 / [Server.SetUDPSizeLimit])
//     truncation setting TC=1, RFC 1035 §4.2.2 2-byte length-prefixed TCP/DoT
//     framing, RFC 8484 DNS-over-HTTPS GET/POST over HTTP/2 and HTTP/1.1, and
//     safe DNS name-compression decoding with pointer-loop guards.
//   - Fault injection: [Server.SetDelay], [Server.SetUDPSizeLimit], and
//     [Server.SetOnQuery] ([Exchange.Drop], [Exchange.SendRaw],
//     [Exchange.SetRCode], [Exchange.Delay]).
//
// # testing/synctest
//
// Inside a [testing/synctest] bubble, use the in-memory transports and
// fault-injection wrappers from [github.com/amikai/antlion/wiretest].
// Construct a [Server] with [NewUnstartedServer], bind endpoints from
// wiretest.NewNet (via MustListenPacket and MustListen) or point-to-point
// endpoints (wiretest.NewPacketPair, wiretest.NewPipeListener,
// wiretest.WrapPacketConn, wiretest.WrapListener) to [Server.PacketConn] and
// [Server.Listener], and call [Server.Start].
// [Server.Resolver] and [Server.HTTPClient] automatically route queries over
// virtual transports that implement DialContext, and [Server.Resolver] can be
// wired into wiretest.Net.SetResolver for end-to-end virtual name resolution.
package dnstest
