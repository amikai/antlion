// Package smtptest provides an in-process SMTP server test double (RFC 5321,
// RFC 3030 BDAT, RFC 3207 STARTTLS, RFC 4954 AUTH, and RFC 8314 implicit TLS)
// for testing SMTP clients.
//
// Use [NewServer], [NewSTARTTLSServer], [NewTLSServer], or [NewMTLSServer] in
// loopback tests, or [NewUnstartedServer] to inject a
// [github.com/amikai/antlion/wiretest] listener for [testing/synctest] or
// configure [Server.TLS], [Server.Hostname], or [Server.MaxMessageSize] before
// [Server.Start] or [Server.StartTLS].
//
//   - [Server] accepts plaintext, STARTTLS, or implicit TLS and mTLS SMTP
//     connections, enforces RFC 5321 and BDAT framing, validates optional
//     PLAIN, LOGIN, and CRAM-MD5 users, and logs redacted failure transcripts.
//     See [Server] for command limits, STARTTLS rules, transcript redaction,
//     and [testing/synctest] setup.
//   - [Message] records each accepted transaction's envelope, authentication
//     state, and raw DATA or BDAT payload, queried via [Server.Messages],
//     [Server.Count], [Server.Wait], [Server.WaitFor], and [Server.Reset].
//   - [Exchange] is passed to [Server.SetOnExchange] at each protocol [Stage]
//     to override a [Reply], add latency, write raw bytes, or drop the
//     connection.
package smtptest
