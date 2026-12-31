// Package snmptest provides in-process SNMPv1, SNMPv2c, and SNMPv3 test doubles
// ([Agent] and [TrapReceiver]) and an ASN.1 BER wire codec using only the Go
// standard library.
//
// Use [NewAgent] and [NewTrapReceiver] in loopback tests, or
// [NewUnstartedAgent] and [NewUnstartedTrapReceiver] to inject
// [github.com/amikai/antlion/wiretest] UDP endpoints for [testing/synctest] or
// configure fields before [Agent.Start] or [TrapReceiver.Start].
//
//   - [Agent] serves an ordered in-memory [OID] tree for SNMPv1, SNMPv2c, and
//     SNMPv3 USM ([V3User]) Get, GetNext, GetBulk, and atomic Set requests over
//     UDP, recording queries as [RecordedRequest] values. See [Agent] for
//     supported USM algorithms, response sizing, and [testing/synctest] setup.
//   - [TrapReceiver] captures SNMPv1, SNMPv2c, and SNMPv3 traps and informs as
//     [Trap] records and acknowledges informs automatically. See [TrapReceiver]
//     for SNMPv3 timeliness tracking and [testing/synctest] setup.
//   - [Value] constructors ([Integer], [OctetString], [Counter64], [ObjectID],
//     and siblings) and [VarBind] build typed MIB objects via [Agent.Set] or
//     dynamic handlers via [Agent.SetFunc].
//   - [Exchange] and [TrapExchange] are passed to [Agent.SetOnPacket] and
//     [TrapReceiver.SetOnTrap] to inspect PDUs, override responses, or inject
//     drops and delays.
//   - [Packet] and [ParsePacket] encode and decode ASN.1 BER SNMP wire frames.
package snmptest
