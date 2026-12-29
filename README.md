# testkit

[![go.dev reference](https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white&style=flat-square)](https://pkg.go.dev/github.com/amikai/testkit)
[![Latest Release](https://img.shields.io/github/v/release/amikai/testkit?style=flat-square)](https://github.com/amikai/testkit/releases/latest)
[![Build Status](https://github.com/amikai/testkit/actions/workflows/main.yml/badge.svg?branch=main)](https://github.com/amikai/testkit/actions/workflows/main.yml)

Deterministic virtual networking and fault injection for Go's `testing/synctest` ([`wiretest`](./wiretest)), plus 11 `httptest`-style network protocol test doubles.

The root module requires Go 1.26+ and depends only on the Go standard library and `golang.org/x`. `wiretest` itself has zero external dependencies.

## Deterministic virtual network (`wiretest`)

[`wiretest`](./wiretest) replaces OS sockets with in-memory TCP and UDP transports built for `testing/synctest`:

- **Millisecond tests.** Virtual time skips idle waits, so 30-second timeouts, multi-minute outages, and retry backoffs finish in milliseconds without containers or `time.Sleep`.
- **Drop-in wiring.** Pass `Net.Dialer` or `Net.DialContext` to standard-library or third-party Go clients with no production code changes.
- **Seeded faults.** One seed gives each client the same packet loss, gray failures, and bimodal tail latency on every run. The seed does not fix the order in which goroutines run. Give links a small delay when a test depends on what arrives first ([details](https://pkg.go.dev/github.com/amikai/testkit/wiretest#hdr-Reproducible_event_order)).

```go
synctest.Test(t, func(t *testing.T) {
	vnet := wiretest.NewNet(42)
	defer vnet.Close()

	// Seeded stream delay, segmentation, and bimodal p95 tail spikes.
	vnet.SetStreamConfig(wiretest.StreamConfig{
		MinDelay:   2 * time.Millisecond,
		TailRate:   0.05,
		TailDelay:  100 * time.Millisecond,
		MaxSegment: 64,
	})

	// Bind a virtual listener and dial from a fixed virtual host IP.
	ln := vnet.MustListen("tcp", "10.0.0.1:8080")
	defer ln.Close()

	client := vnet.Dialer("10.0.0.10")
	tr := &http.Transport{DialContext: client.DialContext}
	defer tr.CloseIdleConnections()

	// Stall one directed path, flush queued traffic in a burst, then blackhole and heal.
	vnet.Hold(client.Addr(), ln.Addr())
	vnet.Release(client.Addr(), ln.Addr())
	vnet.Isolate(client.Addr())
	vnet.HealAll()
})
```

For single-link tests without a full virtual switch, wrap point-to-point endpoints directly with `NewPacketPair`, `NewPipeListener`, `WrapPacketConn`, and `WrapListener`:

```go
srvConn, cliConn := wiretest.NewPacketPair(12301, 12302)
defer cliConn.Close()
pconn := wiretest.WrapPacketConn(srvConn, wiretest.PacketFault{
	DropFirst: 1,
	Delay:     50 * time.Millisecond,
	TailRate:  0.1,
	TailDelay: 200 * time.Millisecond,
})
defer pconn.Close()

ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
	Delay:      20 * time.Millisecond,
	MaxSegment: 8,
})
defer ln.Close()
```

### What `wiretest` simulates

| Capability | APIs |
| --- | --- |
| Multi-endpoint IPv4 and IPv6 switch | `NewNet(seed)`, `Listen`, `MustListen`, `ListenPacket`, `MustListenPacket`, `DialContext`, `DialFromContext`, `Dialer(host)`, `SetResolver` |
| Directed partitions, drops, and gray failures | `SetPartition`, `Isolate`, `PartitionHalves`, `PartitionBridge`, `PartitionMajoritiesRing`, `Rejoin`, partial `Heal`, `HealAll`, `CloseConnections`, `ResetConnections`, `RefuseDials`, `AllowDials`, `SetLinkPacketConfig`, `SetLinkStreamConfig` |
| Microbursts and stalled links | `Hold`, `Release`, `ReleaseAll`, `HeldPackets` |
| Per-packet UDP fault hooks | `SetOnPacket` (`PacketInfo`, `PacketAction`: `Drop`, `Hold`, `Delay`, `Truncate`, `Corrupt`, `Replace`, `Duplicate`) |
| Per-connection TCP accept fault hooks | `SetOnAccept`, `StreamListener.SetOnAccept` (`ConnInfo`, `FaultConn.Fault`, `FaultConn.SetFault`) |
| Seeded packet and stream faults | `Delay`, `Jitter`, `TailRate`, `TailDelay`, `DropRate`, `DupRate`, `TruncateRate`, `CorruptRate`, `MaxSegment`, `DisconnectAfterBytes`, `ResetRate` |
| Point-to-point wrappers | `NewPacketPair`, `NewPipeListener`, `WrapPacketConn`, `WrapConn` (`Fail`, `Stall`, `DropNext`, `Reset` via `Reset`/`SetLinger(0)`), `WrapListener` |

`SetLinkPacketConfig` and `SetLinkStreamConfig` override switch-wide settings on one directed path. `Hold` stalls traffic until `Release` or `ReleaseAll`, and each released UDP packet starts its full flight delay at release time. `Heal` and `HealAll` clear partitions and isolations while leaving holds in place.

![UDP packet routing through wiretest.Net and a three-agent SNMP failover test](docs/wiretest-gray-failure-flow.svg)

## Bugs found in real Go clients

Running third-party Go clients against `wiretest` and the protocol doubles has turned up **216 bugs across 82 Go repositories** (128 reported upstream). Every case is tracked in [`BUGS_FOUND.txt`](./BUGS_FOUND.txt) with regression tests in [`test/upstream`](./test/upstream) (open bugs stay skipped unless `TESTKIT_UPSTREAM_BUGS` is set).

Representative examples:

| Project | Issue | Failure caught | Package |
| --- | --- | --- | --- |
| `kubernetes/client-go` | [#145409](https://github.com/kubernetes/kubernetes/issues/145409) | Partitioned leader with `ReleaseOnCancel` stops only after its lease expires, allowing two leaders at once | `wiretest` |
| `aws/smithy-go` | [#3727](https://github.com/aws/aws-sdk-go-v2/issues/3727) | Event stream cut by a broken connection ends without an error, making partial Bedrock, Kinesis, or S3 Select replies look complete | `wiretest` |
| `scrapli/scrapligo` | [#266](https://github.com/scrapli/scrapligo/issues/266) | NETCONF 1.1 replies containing a `##` line truncate early and panic | `netconftest` |

## Protocol test doubles

Each protocol package follows `net/http/httptest`. `New*(t)` binds loopback ports and registers `t.Cleanup`. `NewUnstarted*(t)` lets you attach `wiretest` listeners or custom TLS before `Start()`. Every server records requests in arrival order (`WaitFor*`) and supports fault hooks (`SetOn*`) to delay, drop, override, or corrupt replies.

| Package | Protocol | Capabilities |
| --- | --- | --- |
| [`dnstest`](./dnstest) | DNS (UDP, TCP, DoT, DoH) | Dual UDP+TCP on one port (`TC=1` fallback), DoT, RFC 8484 DoH (`HTTPClient`), mTLS, A/AAAA/CNAME/PTR/NS/TXT/MX/SRV/SOA/CAA/SVCB/HTTPS, EDNS0, `Resolver`, `WaitForQuery` |
| [`modbustest`](./modbustest) | Modbus TCP and MBAPS | MBAP over TCP, TLS 1.2+, and mTLS (`CertRole` OID), FC `0x01`-`0x06`/`0x0F`/`0x10`/`0x16`/`0x17`, MEI Device ID, per-unit gateway tables, 32/64-bit `WordOrder` codecs, `WaitForRequest` |
| [`netconftest`](./netconftest) | NETCONF over SSH | base:1.0 and 1.1 framing, running/candidate/startup datastores, confirmed commit and rollback, locks, notifications, RPC fault hooks, `WaitForRPC` |
| [`ntptest`](./ntptest) | NTP v1-v4 (UDP) | Clock offset and time jump, propagation delay, symmetric auth (MD5/SHA-1/SHA-2/AES-CMAC), crypto-NAK, Kiss-o'-Death, `WaitForRequest` |
| [`radiustest`](./radiustest) | RADIUS (UDP, TCP, RadSec TLS) | PAP, CHAP, MS-CHAPv2, Accounting, RFC 5176 CoA and Disconnect, RFC 6614 RadSec TLS/mTLS, `Status-Server`, `Message-Authenticator`, `WaitForRequest` |
| [`restconftest`](./restconftest) | RESTCONF (HTTP, HTTPS, mTLS) | `http.Handler` shell wrapping any external YANG handler, 10 MiB body cap, Basic/Bearer/RFC 8040 mTLS auth, streaming `http.Flusher`, fault hooks, `WaitForRequest` |
| [`smtptest`](./smtptest) | SMTP and ESMTP | Plaintext, STARTTLS, implicit TLS and mTLS, `PIPELINING`, `8BITMIME`, `SMTPUTF8`, `CHUNKING`/`BDAT`, PLAIN/LOGIN/CRAM-MD5 AUTH, failure transcripts, `WaitFor` |
| [`snmptest`](./snmptest) | SNMP v1, v2c, and v3 (UDP) | Agent (`Get`, `GetNext`, `GetBulk`, `Set`, `WaitForRequest`), trap and inform receiver (`WaitFor`), USM auth (MD5/SHA-1/SHA-2) and priv (DES/AES-128/192/256) |
| [`sshtest`](./sshtest) | SSH CLI device | Canned output per line, privileged CLI modes with prompts and enable password, shell and exec with exit status, echo control, chunked replies and disconnect hooks, `WaitForCommand` |
| [`syslogtest`](./syslogtest) | Syslog (UDP, TCP, TLS) | RFC 5424 and RFC 3164 collector, TLS and mTLS, auto-framing, preserves `ParseErr` on malformed frames, `WaitFor` |
| [`tacacstest`](./tacacstest) | TACACS+ (TCP and TLS 1.3) | RFC 8907 and RFC 9887 TLS 1.3 and mTLS, MD5 obfuscation, single-connect, Authen (ASCII/PAP/CHAP/Enable), Author, Acct, `WaitForRequest` |

### Quick start

#### `dnstest`

```go
srv := dnstest.NewServer(t) // UDP + TCP on the same port; or NewTLSServer for DoT
srv.AddRecord(dnstest.RecordA("api.example.com", "192.0.2.10", 60))
srv.AddRecord(dnstest.RecordTXT("api.example.com", 60, "v=test1"))

addrs, err := srv.Resolver().LookupHost(ctx, "api.example.com")
```

#### `snmptest`

```go
agent := snmptest.NewAgent(t)
agent.Set("1.3.6.1.2.1.1.5.0", snmptest.OctetString("router-01"))
agent.SetUser(snmptest.V3User{
	Name:         "ops",
	AuthProtocol: snmptest.AuthSHA256,
	AuthPass:     "authpass123",
	PrivProtocol: snmptest.PrivAES128,
	PrivPass:     "privpass123",
})

recv := snmptest.NewTrapReceiver(t)
trap, err := recv.WaitFor(ctx, func(tr snmptest.Trap) bool {
	return tr.TrapOID.String() == "1.3.6.1.6.3.1.1.5.3"
})
```

<details>
<summary>More protocol quick starts (modbustest, netconftest, ntptest, radiustest, restconftest, smtptest, sshtest, syslogtest, tacacstest)</summary>

#### `modbustest`

```go
srv := modbustest.NewServer(t) // or NewTLSServer / NewMTLSServer for MBAPS
regs := modbustest.Float32Registers(modbustest.BigEndian, 24.5)
srv.SetHoldingRegisters(100, regs[:]...)
// Point your Modbus TCP client at srv.Addr, then:

req, err := srv.WaitForRequest(ctx, func(r modbustest.RecordedRequest) bool {
	return r.Request.Function == modbustest.FuncWriteMultipleRegisters
})
```

#### `netconftest`

```go
srv := netconftest.NewServer(t)
srv.SetUser("admin", "admin")
srv.SetConfig(netconftest.Running, `<system xmlns="urn:example:sys"><hostname>r1</hostname></system>`)
// Dial srv.Addr over SSH with srv.ClientConfig("admin", "admin"), then:

rpc, err := srv.WaitForRPC(ctx, func(r netconftest.RPC) bool {
	return r.Operation == "edit-config"
})
```

#### `ntptest`

```go
srv := ntptest.NewServer(t)
srv.SetOffset(5 * time.Second)
// Point your NTP client at srv.Addr and assert it measures +5s.
```

#### `radiustest`

```go
srv := radiustest.NewServer(t, "testing123")
srv.SetUser("alice", "s3cr3t",
	radiustest.StringAttr(radiustest.AttrFilterID, "admins"),
)
// Point your RADIUS client at srv.Addr with shared secret "testing123".
```

#### `restconftest`

```go
srv := restconftest.NewTLSServer(t, myYANGHandler) // or NewServer / NewMTLSServer
srv.SetToken("secret-token")

client := srv.Client() // trusts the generated loopback certificate
// Send requests to srv.URL + "/restconf/data/...", then:
req, err := srv.WaitForRequest(ctx, func(r restconftest.RecordedRequest) bool {
	return r.Method == "PATCH"
})
```

#### `smtptest`

```go
srv := smtptest.NewServer(t) // or NewSTARTTLSServer / NewTLSServer
srv.SetUser("alice", "s3cret")
// Send mail via srv.Addr, then wait without time.Sleep:

msg, err := srv.WaitFor(ctx, func(m smtptest.Message) bool {
	return slices.Contains(m.To, "bob@example.com")
})
```

#### `sshtest`

```go
srv := sshtest.NewServer(t)
srv.SetModes([]sshtest.Mode{
	{Name: "exec", Prompt: "r1>", Next: map[string]string{"enable": "privileged"}},
	{Name: "privileged", Prompt: "r1#", Password: "s3cret",
		Next: map[string]string{"configure terminal": "config"}},
	{Name: "config", Prompt: "r1(config)#", Next: map[string]string{"end": "privileged"}},
})
srv.SetUser("admin", "admin")
srv.SetOutput("show version", "Version 17.9")
// Point your SSH CLI client at srv.Addr, then:

cmd, err := srv.WaitForCommand(ctx, func(c sshtest.Command) bool {
	return c.Mode == "config" && c.Line == "hostname r2"
})
```

#### `syslogtest`

```go
srv := syslogtest.NewUDPServer(t) // or NewTCPServer / NewTLSServer
msg, err := srv.WaitFor(ctx, func(m syslogtest.Message) bool {
	return m.MsgID == "AUTH_LOGIN"
})
```

#### `tacacstest`

```go
srv := tacacstest.NewServer(t, "testing123") // or NewTLSServer(t) for RFC 9887 TLS 1.3
srv.SetUser("alice", "s3cr3t", "service=shell", "cmd=show", "priv-lvl=15")
srv.SetEnablePassword("enablepw")
// Point your TACACS+ client at srv.Addr with shared secret "testing123", then:

req, err := srv.WaitForRequest(ctx, func(r tacacstest.RecordedRequest) bool {
	return r.User == "alice" && r.Authenticated
})
```

</details>

### Combining protocol doubles with `wiretest`

Attach any `NewUnstarted*` server to `wiretest.Net` to run protocol tests under virtual time with network faults:

```go
synctest.Test(t, func(t *testing.T) {
	vnet := wiretest.NewNet(42)
	defer vnet.Close()
	vnet.SetPacketConfig(wiretest.PacketConfig{
		MinDelay:  5 * time.Millisecond,
		TailRate:  0.05,
		TailDelay: 100 * time.Millisecond,
	})

	dns := dnstest.NewUnstartedServer(t)
	dns.PacketConn = vnet.MustListenPacket("udp", "10.0.0.53:53")
	dns.Listener = vnet.MustListen("tcp", "10.0.0.53:53")
	dns.AddRecord(dnstest.RecordA("api.example.com", "10.0.0.10", 60))
	dns.Start()
	vnet.SetResolver(dns.Resolver())

	vnet.Isolate(dns.Listener.Addr())
	vnet.HealAll()
})
```

## Examples

[`docs/examples.md`](./docs/examples.md) indexes two example suites under `test/`:

- **Standalone protocol and fault tests.** [`test/examples/`](./test/examples) holds nine standalone tests that run real Go client and server libraries against `wiretest` or a protocol test double. Run the suite with `go -C test test -v ./examples`.
- **Jepsen-style Raft linearizability suite.** [`test/raft/`](./test/raft) runs a 5-node `hashicorp/raft` key-value store on `wiretest.Net` inside `testing/synctest` and checks histories with Porcupine. Run the suite with `go -C test test -v ./raft`.

## Verification

CI verifies `testkit` itself across four layers (details in [`.agents/verification/README.md`](./.agents/verification/README.md)):

- **Formal models in CI.** 8 TLA+ specifications (39 state invariants, 8 conditional liveness properties, 1 action property, and bounded NETCONF trace replay) plus a FizzBee model (10 assertions) with Go model-based tests against real `wiretest.Net` instances inside `testing/synctest`.
- **Model-to-code drift checks.** AST fact extraction and weekly mutation suites verify that breaking lock-order, wakeup, or teardown guards fails TLC or `fizzbee-mbt`.
- **Concurrency and fuzzing.** Every PR runs `-race`, `go-deadlock` lock-order checks, `rapid` property suites, `testing/synctest` deterministic simulation tests, and differential fuzzers.
- **Real client interop.** The isolated [`test/`](./test) module tests the protocol doubles against real clients and tools (`openssh`, `swaks`, `msmtp`, `chrony`, `freeradius`, `syslog-ng`, `net-snmp`, `ncclient`, `bind9`, and third-party Go client libraries).
