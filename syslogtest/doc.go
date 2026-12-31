// Package syslogtest provides an in-process syslog collector test double
// (UDP RFC 5426, TCP RFC 6587, and TLS RFC 5425) and an RFC 5424 and RFC 3164
// message parser for testing application syslog output.
//
// Use [NewUDPServer], [NewTCPServer], [NewTLSServer], or [NewMTLSServer] in
// loopback tests, or [NewUnstartedServer] to inject
// [github.com/amikai/antlion/wiretest] endpoints for [testing/synctest] before
// [Server.Start].
//
//   - [Server] collects syslog datagrams over UDP or RFC 6587 streams over TCP,
//     TLS, and mTLS, notifying optional [Server.SetOnMessage] callbacks and
//     waking [Server.Wait] and [Server.WaitFor] callers. See [Server] for
//     framing limits, wire byte preservation, and [testing/synctest] setup.
//   - [Message] stores the decoded [Format], [Facility], [Severity], header
//     fields, RFC 5424 [SDElement] structured data, deframed [Message.Raw]
//     bytes, and any [Message.ParseErr], returned by [Server.Messages].
//   - [ParseMessage] decodes standalone RFC 5424 and RFC 3164 payloads without
//     starting a server.
package syslogtest
