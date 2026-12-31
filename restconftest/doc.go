// Package restconftest provides an in-process HTTP and HTTPS test server shell
// for testing RESTCONF clients (RFC 8040) against a caller-supplied
// [net/http.Handler].
//
// Use [NewServer], [NewTLSServer], or [NewMTLSServer] in loopback tests, or
// [NewUnstartedServer] to inject a [github.com/amikai/antlion/wiretest]
// listener for [testing/synctest] or configure [Server.TLS], credentials, or
// hooks before [Server.Start].
//
//   - [Server] wraps a caller-supplied [net/http.Handler] with HTTP, HTTPS, or
//     mTLS transport, Basic, Bearer, and client-certificate authentication, a
//     10 MiB body limit, and a pre-configured [Server.Client]. See [Server] for
//     the YANG handler boundary and [testing/synctest] setup.
//   - [Exchange] is passed to [Server.SetOnRequest] to inspect the request and
//     staged response, return an RFC 8040 error ([Exchange.RespondError]),
//     delay or drop a reply, or send raw wire bytes ([Exchange.SendRaw]).
//   - [RecordedRequest] entries capture requests for assertions via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests].
//   - [Error] and [WriteError] encode RFC 8040 yang-data+json and yang-data+xml
//     error responses inside custom handlers.
package restconftest
