// Package modbustest provides an in-process Modbus TCP and Modbus/TCP Security
// (MBAPS) test double for testing industrial and network management clients.
//
// Use [NewServer], [NewTLSServer], or [NewMTLSServer] in loopback tests, or
// [NewUnstartedServer] to inject a [github.com/amikai/antlion/wiretest]
// listener for [testing/synctest] or configure [Server.TLS],
// [Server.MaxPDULength], data tables, delays, or hooks before [Server.Start].
//
//   - [Server] serves Modbus MBAP requests over TCP, TLS, or mTLS, manages the
//     default coil and register tables, and issues test client certificates
//     ([Server.IssueClientCert], [Server.IssueClientCertWithRole]). See
//     [Server] for supported function codes, gateway addressing, and
//     [testing/synctest] setup.
//   - [Unit] provides isolated per-unit coil and register tables via
//     [Server.Unit] when simulating multi-unit Modbus gateways.
//   - [Exchange] is passed to [Server.SetOnRequest] to inspect the request and
//     mTLS [Exchange.ClientRole], return a Modbus exception
//     ([Exchange.ReplyException]), send a custom PDU or raw bytes
//     ([Exchange.ReplyPDU], [Exchange.SendRaw]), drop or delay a reply, or
//     close the connection.
//   - [RecordedRequest] entries capture requests for assertions via
//     [Server.Requests], [Server.WaitForRequest], and [Server.ResetRequests].
//   - [Frame], [MBAPHeader], and [WordOrder] helpers ([Uint32Registers],
//     [Float64Registers], [PackCoils]) encode and decode wire payloads.
package modbustest
