// Package netconftest provides an in-process NETCONF server (RFC 6241) over the
// SSH "netconf" subsystem (RFC 6242) for testing NETCONF clients.
//
// Use [NewServer] in loopback tests, or [NewUnstartedServer] to inject a
// [github.com/amikai/antlion/wiretest] listener for [testing/synctest] or
// configure [Server.Capabilities], datastores, users, or hooks before
// [Server.Start].
//
//   - [Server] accepts SSH connections on the "netconf" subsystem, manages the
//     [Running], [Candidate], and [Startup] [Datastore] buffers, tracks locks
//     and confirmed commits, and broadcasts RFC 5277 notifications via
//     [Server.Notify]. See [Server] for framing, built-in operations, YANG
//     handler boundaries, and [testing/synctest] constraints.
//   - [Session] describes an active NETCONF session returned by
//     [Server.Sessions].
//   - [Request] is passed to [Server.SetOnRPC] to inspect incoming XML RPCs,
//     answer with [Request.ReplyData], [Request.ReplyOK], or
//     [Request.ReplyError] ([RPCError]), inject delays, send raw bytes, or
//     disconnect the channel.
//   - [RPC] records completed requests for assertions via [Server.RPCs],
//     [Server.WaitForRPC], and [Server.ResetRPCs].
package netconftest
