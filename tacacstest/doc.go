// Package tacacstest provides an in-process TACACS+ server (RFC 8907) and
// TACACS+ over TLS 1.3 server (RFC 9887) for testing AAA clients.
//
// Use [NewServer], [NewTLSServer], or [NewMTLSServer] in loopback tests, or
// [NewUnstartedServer] to inject a [github.com/amikai/antlion/wiretest]
// listener for [testing/synctest] or configure [Server.TLS], [Server.Secret],
// users, delays, or hooks before [Server.Start].
//
//   - [Server] serves TACACS+ authentication, authorization, and accounting
//     sessions over TCP, TLS 1.3, or mTLS against configured user records and
//     enable credentials. See [Server] for supported AAA exchanges and
//     [testing/synctest] setup.
//   - [Exchange] is passed to [Server.SetOnRequest] to inspect decoded requests,
//     send custom status replies or raw frames, inject delays or drops, or
//     close the connection.
//   - [RecordedRequest] entries capture frames for assertions via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests].
//   - [Header], [ParsePacket], [MarshalPacket], and typed Authen, Author, and
//     Acct structs encode and decode TACACS+ wire packets.
package tacacstest
