// Package netconftest provides an in-process NETCONF server (RFC 6241) over the
// SSH "netconf" subsystem (RFC 6242) for testing NETCONF clients.
//
// Use [NewServer] in tests, or [NewUnstartedServer] to configure fields before
// [Server.Start].
//
// # Core concepts
//
//   - [Server] accepts SSH connections on the "netconf" subsystem, manages the
//     [Running], [Candidate], and [Startup] [Datastore] buffers, tracks locks
//     and confirmed commits, and broadcasts RFC 5277 notifications via
//     [Server.Notify].
//   - [Session] describes an active NETCONF session returned by
//     [Server.Sessions].
//   - [Request] is passed to [Server.SetOnRPC] to inspect incoming XML RPCs,
//     answer with [Request.ReplyData], [Request.ReplyOK], or
//     [Request.ReplyError] ([RPCError]), inject delays, send raw bytes, or
//     disconnect the channel.
//   - [RPC] records completed requests for assertions via [Server.RPCs],
//     [Server.WaitForRPC], and [Server.ResetRPCs].
//
// # Sessions and framing
//
// Each SSH channel that requests the "netconf" subsystem starts one NETCONF
// session with a server-wide session-id beginning at 1. The server sends its
// hello immediately and negotiates framing from the client hello. When both
// sides advertise base:1.1, both directions use chunked framing. Otherwise both
// use base:1.0 end-of-message delimiters. A client hello without a common base
// version or with a session-id ends the session.
//
// Replies echo every attribute of the matching <rpc>, including namespace
// declarations, and reuse the request's prefix (<nc:rpc> gets <nc:rpc-reply>).
// Missing message-id, missing operation, or extra operation elements return an
// rpc-error and keep the session open. Malformed XML returns malformed-message
// on base:1.1 and closes the session on base:1.0. Broken framing always closes
// the session. Incoming messages must contain a single root element with
// declared prefixes, unique attributes, and no DTDs or directives
// (RFC 6241 §3.2).
//
// # Scope
//
// Built-in operations cover get, get-config, edit-config, copy-config,
// delete-config, lock, unlock, commit (including RFC 6241 §8.4 confirmed
// commits with confirm-timeout, persist, and persist-id), cancel-commit,
// discard-changes, validate, close-session, kill-session, and
// create-subscription (RFC 5277), gated by [Server.Capabilities]. Unknown
// operations return operation-not-supported. A child element that the operation
// does not define returns unknown-element, and one in another namespace or in
// none returns unknown-namespace, so a misspelled or unqualified parameter
// never passes as if it were absent. Two kinds of extension are accepted and
// ignored: elements in a YANG module namespace listed in
// [Server.Capabilities], and with-defaults (RFC 6243) when that capability is
// listed. An element named like a parameter of the operation is refused even
// in such a namespace. The content of <config> and <filter> is not checked. A handler set
// with [Server.SetOnRPC] sees the request first and may answer it. Locks follow RFC 6241 §7.5 and
// release when the holding session ends or is killed. Locking running fails with
// lock-denied while another session has an ongoing confirmed commit; the session
// that issued the commit may still lock it. Unconfirmed commits roll
// back automatically when confirm-timeout (default 600s) expires or when the
// owning session ends without a persist token. A rollback restores running and
// keeps uncommitted candidate edits.
//
// The server has no YANG schema. Datastores hold opaque XML. Built-in
// edit-config replaces the target datastore when <default-operation>replace</default-operation>
// is used with inline <config> (unless <test-option>test-only</test-option> is
// set), and otherwise checks options, target, and lock without mutating
// datastore content. get and get-config ignore filters and return the whole datastore.
// create-subscription also ignores its <filter>, in the notification or the
// base namespace: it returns <ok/> for any filter, and [Server.Notify] reaches
// the session whether or not the event matches. Use
// [Server.SetOnRPC] to model schema-specific edits, filters, or faults.
//
// # testing/synctest
//
// Inside a [testing/synctest] bubble, use the in-memory transports and
// fault-injection wrappers from [github.com/amikai/antlion/wiretest].
// Construct a [Server] with [NewUnstartedServer], assign a listener from
// wiretest.NewNet (via MustListen) or wiretest.NewPipeListener (optionally
// wrapped with wiretest.WrapListener) to [Server.Listener] before calling
// [Server.Start], and dial through wiretest.Net.DialContext or the listener's
// DialContext method.
//
// Inside [testing/synctest], do not enable outbound
// [github.com/amikai/antlion/wiretest.FaultConn] write delays during the
// [golang.org/x/crypto/ssh] handshake. That restriction applies whenever
// [github.com/amikai/antlion/wiretest.StreamFault] has a positive Delay with
// [github.com/amikai/antlion/wiretest.DirOutbound] or
// [github.com/amikai/antlion/wiretest.DirBoth]. During the SSH handshake,
// [golang.org/x/crypto/ssh] holds a [sync.Mutex] across handshake writes; in
// [testing/synctest], waiting on a [sync.Mutex] while a peer write sleeps
// synchronously on a [github.com/amikai/antlion/wiretest.FaultConn] timer
// stalls the fake clock. Use [github.com/amikai/antlion/wiretest.DirInbound]
// delays instead, or wrap the accepted [net.Conn] with a zero
// [github.com/amikai/antlion/wiretest.StreamFault] and call
// [github.com/amikai/antlion/wiretest.FaultConn.SetFault] after
// [testing/synctest.Wait] confirms the handshake has settled. Do not close the
// peer connection concurrently while an outbound write delay is active.
//
// # YANG schema boundary
//
// netconftest has no YANG parser or schema compiler. It does not validate YANG
// types, constraints, list keys, <edit-config> merge/replace/delete operations,
// subtree or XPath filters, or custom YANG RPC payloads.
//
// When a test requires real YANG schema validation or schema-driven datastore
// edits, plug an external YANG parser (such as github.com/freeconf/yang,
// github.com/openconfig/goyang, or an internal tool) into [Server.SetOnRPC]
// and advertise the module URIs in [Server.Capabilities]:
//
//   - netconftest owns SSH transport, base:1.0 and base:1.1 framing, <hello>
//     exchange, XML <rpc> envelope parsing, session IDs, datastore locks,
//     confirmed commit timers and rollback, RFC 5277 notifications, and RPC
//     recording ([Server.RPCs], [Server.WaitForRPC]).
//   - The external [Server.SetOnRPC] handler owns YANG parsing and validation
//     of [RPC.Body] and [RPC.Message], schema-aware <edit-config> and
//     filter evaluation, and custom YANG RPCs. Update [Server.SetConfig] if
//     built-in <get-config>, <commit>, or rollback should reflect those edits,
//     and return without replying for operations that should fall through to
//     the built-in protocol engine.
package netconftest
