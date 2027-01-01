<p align="center">
  <img src="docs/antlion.svg" width="112" alt="antlion">
</p>

<h1 align="center">antlion</h1>

<p align="center">
  <a href="https://pkg.go.dev/github.com/amikai/antlion"><img src="https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white&style=flat-square" alt="go.dev reference"></a>
  <a href="https://github.com/amikai/antlion/releases/latest"><img src="https://img.shields.io/github/v/release/amikai/antlion?style=flat-square" alt="Latest Release"></a>
  <a href="https://github.com/amikai/antlion/actions/workflows/main.yml"><img src="https://img.shields.io/github/actions/workflow/status/amikai/antlion/main.yml?branch=main&style=flat-square&label=build" alt="Build Status"></a>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue?style=flat-square" alt="MIT License"></a>
</p>

<p align="center">
  <strong>Test multi-hour network outages, timeouts, and retries in milliseconds with Go's <code>testing/synctest</code>.</strong><br>
  Zero-dependency virtual networking and fault injection (<a href="./wiretest"><code>wiretest</code></a>), plus 11 <code>httptest</code>-style protocol test doubles. Verified against 113 Go repositories — <a href="#bugs-found-in-real-go-clients">314 bugs found</a> (172 upstream issues/PRs, 26 fixed).
</p>

**Why `antlion`?** An antlion larva digs a funnel in dry sand and waits quietly at the bottom for prey to slip down. The logo pairs its pincers with an hourglass: `wiretest` turns Go's `testing/synctest` clock into a deterministic hourglass that skips idle waits in milliseconds, while repeatable faults pull client bugs to the bottom.

## Table of Contents

- [Install](#install)
- [Bugs found in real Go clients](#bugs-found-in-real-go-clients)
- [Deterministic virtual network (`wiretest`)](#deterministic-virtual-network-wiretest)
- [Protocol test doubles](#protocol-test-doubles)
- [Guides and runnable examples](#guides-and-runnable-examples)
- [Comparison](#comparison)
- [Verification](#verification)
- [License](#license)

---

## Install

Requires Go 1.26+. The root module depends only on the Go standard library and `golang.org/x`; `wiretest` has zero external dependencies.

```sh
go get github.com/amikai/antlion@latest
```

## Bugs found in real Go clients

Testing third-party Go clients against their documented timeout, cancellation, retry, and recovery contracts using `wiretest` and the protocol doubles has turned up **314 bugs across 113 Go repositories** (172 upstream issues/PRs, 26 fixed). Every case is tracked in [`BUGS_FOUND.txt`](./BUGS_FOUND.txt) with regression tests in [`test/upstream`](./test/upstream) (open bugs stay skipped unless `ANTLION_UPSTREAM_BUGS=1` is set).

Representative fixed examples:

| Project | Issue | Failure caught | Package | Repro |
| --- | --- | --- | --- | --- |
| `seaweedfs/seaweedfs` | [#14992](https://github.com/seaweedfs/seaweedfs/issues/14992) | Two concurrent updates of one file ID both succeed and leave replicas permanently divergent (`Hold`/`ReleaseAll`) | `wiretest` | [`replica_test.go`](./test/upstream/seaweedfs/replica_test.go#L193) (fixed) |
| `aws/aws-sdk-go-v2` | [#3736](https://github.com/aws/aws-sdk-go-v2/issues/3736) | One unanswered STS request blocks `CredentialsCache` refresh forever across virtual-time expiry | `wiretest` | [`sts_test.go`](./test/upstream/credentials/sts_test.go#L53) (fixed) |
| `aws/smithy-go` | [#3727](https://github.com/aws/aws-sdk-go-v2/issues/3727) | Event stream cut by a broken connection ends without an error, making partial Bedrock, Kinesis, or S3 Select replies look complete | `wiretest` | [`bedrock_test.go`](./test/upstream/eventstream/bedrock_test.go#L46) (fixed) |
| `fatedier/frp` | [#5810](https://github.com/fatedier/frp/issues/5810) | One server plugin call that times out leaves the proxy dead until `frpc` restarts | `wiretest` | [`frp_test.go`](./test/upstream/frp/frp_test.go#L328) (fixed) |
| `twmb/franz-go` | [#1682](https://github.com/twmb/franz-go/issues/1682) | `GroupTransactSession` skips `OnPartitionsRevoked`/`OnPartitionsLost` after the first rebalance until the next `End` | `wiretest` | [`franzgo_test.go`](./test/upstream/kafka/franzgo_test.go#L64) (fixed) |
| `scrapli/scrapligo` | [#266](https://github.com/scrapli/scrapligo/issues/266) | NETCONF 1.1 replies containing a `##` line truncate early and panic | `netconftest` | [`scrapligo_test.go`](./test/upstream/netconf/scrapligo_test.go#L22) (fixed) |

## Deterministic virtual network (`wiretest`)

[`wiretest`](./wiretest) replaces OS sockets with in-memory TCP and UDP transports built for `testing/synctest`:

- **Millisecond tests.** Virtual time skips idle waits, so 30-second timeouts, multi-minute outages, and retry backoffs finish in milliseconds without containers or `time.Sleep`.
- **Drop-in wiring.** Pass `Host.DialContext` or `Net.DialContext` to standard-library or third-party Go clients with no production code changes.
- **Seeded faults.** One seed gives each client the same packet loss, gray failures, and bimodal tail latency on every run. The seed does not fix goroutine scheduling order. Give links a small delay when a test depends on what arrives first ([details](https://pkg.go.dev/github.com/amikai/antlion/wiretest#hdr-Reproducible_event_order)).

```go
func TestClientOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(42)
		defer vnet.Close()

		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:   2 * time.Millisecond,
			TailRate:   0.05,
			TailDelay:  100 * time.Millisecond,
			MaxSegment: 64,
		})

		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})}
		go srv.Serve(ln)
		defer srv.Close()

		host := vnet.NewHost("10.0.0.10")
		client := &http.Client{
			Transport: &http.Transport{DialContext: host.DialContext},
			Timeout:   5 * time.Second,
		}
		defer client.CloseIdleConnections()

		// Healthy request succeeds.
		resp, err := client.Get("http://10.0.0.1:8080/")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()

		// Isolate the client: the 5s timeout finishes in milliseconds.
		host.Isolate()
		if _, err := client.Get("http://10.0.0.1:8080/"); err == nil {
			t.Fatal("expected error while isolated")
		}

		// Heal the partition and the next request succeeds.
		vnet.HealAll()
		resp, err = client.Get("http://10.0.0.1:8080/")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	})
}
```

### What `wiretest` simulates

- **Multi-endpoint IPv4 and IPv6 switch.** Virtual TCP and UDP endpoints with fixed host dialers and custom DNS resolution.
- **Directed partitions, drops, and gray failures.** Asymmetric or group partitions (halves, bridges, majority rings), selective or full healing, connection closes and resets, dial refusal, and per-path fault overrides for switch-wide settings.
- **Microbursts and stalled links.** Pause traffic on directed paths and flush queued packets in bursts. Released UDP packets start their full flight delay at release time, and healing clears partitions and isolations while leaving holds in place.
- **Per-packet UDP fault hooks.** Drop, hold, delay, truncate, corrupt, replace, or duplicate individual datagrams.
- **Per-connection TCP accept fault hooks.** Rewrite faults or apply live controls to selected accepted connections.
- **Seeded packet and stream faults.** Delay, jitter, bimodal tail latency, loss, duplication, truncation, corruption, stream segmentation, mid-connection disconnects, and TCP resets.
- **Point-to-point wrappers.** Wrap virtual or real sockets directly in `wiretest` (`WrapConn`, `WrapListener`, `WrapPacketConn` with `StreamFault`/`PacketFault`) for single-link faults (fail, stall, drop next reply, or reset) without a separate package.
- **`wiretest/explore`** (experimental; [source](./wiretest/explore), [guide](./docs/explore.md), [reference](https://pkg.go.dev/github.com/amikai/antlion/wiretest/explore)): automated bounded fault-plan exploration (`explore.Run`), single-line replay (`explore.Replay` / `WIRETEST_EXPLORE_REPLAY`), `Goal` reachability checks, and an out-of-bubble stall watchdog for `testing/synctest`.
- **`wiretest/pcapng`** ([source](./wiretest/pcapng), [reference](https://pkg.go.dev/github.com/amikai/antlion/wiretest/pcapng)): export `wiretest.Net` UDP datagram payloads and synthetic TCP connection lifecycle markers as Wireshark PCAPNG captures.

See the [wiretest package reference](https://pkg.go.dev/github.com/amikai/antlion/wiretest) for the full API and single-link wrapper examples.

![UDP packet routing through wiretest.Net and a three-agent SNMP failover test](docs/wiretest-gray-failure-flow.svg)

*Three-agent SNMP failover test in [`test/examples/snmp_gray_failure_test.go`](./test/examples/snmp_gray_failure_test.go).*

## Protocol test doubles

| Package | Protocol | Capabilities |
| --- | --- | --- |
| [`dnstest`](./dnstest) | DNS (UDP, TCP, DoT, DoH) | Dual UDP and TCP on one port with truncation fallback, DoT, RFC 8484 DoH, mTLS, 12 record types, and EDNS0 |
| [`modbustest`](./modbustest) | Modbus TCP and MBAPS | MBAP over TCP, TLS 1.2+, and mTLS, standard coil and register function codes, MEI Device ID, per-unit gateway tables, and 32/64-bit word-order codecs |
| [`netconftest`](./netconftest) | NETCONF over SSH | base:1.0 and 1.1 framing, running, candidate, and startup datastores, confirmed commit and rollback, locks, notifications, and RPC fault hooks |
| [`ntptest`](./ntptest) | NTP v1-v4 (UDP) | Clock offset and time jump, propagation delay, symmetric auth (MD5, SHA-1, SHA-2, AES-CMAC), crypto-NAK, and Kiss-o'-Death |
| [`radiustest`](./radiustest) | RADIUS (UDP, TCP, RadSec TLS) | PAP, CHAP, MS-CHAPv2, Accounting, RFC 5176 CoA and Disconnect, RFC 6614 RadSec TLS and mTLS, Status-Server, and Message-Authenticator |
| [`restconftest`](./restconftest) | RESTCONF (HTTP, HTTPS, mTLS) | HTTP handler wrapper for any external YANG handler, 10 MiB body cap, Basic, Bearer, and RFC 8040 mTLS auth, streaming flushes, and fault hooks |
| [`smtptest`](./smtptest) | SMTP and ESMTP | Plaintext, STARTTLS, implicit TLS and mTLS, pipelining, 8-bit MIME, UTF-8 addresses, chunking, PLAIN, LOGIN, and CRAM-MD5 auth, and failure transcripts |
| [`snmptest`](./snmptest) | SNMP v1, v2c, and v3 (UDP) | Agent (Get, GetNext, GetBulk, and Set), trap and inform receiver, and USM auth (MD5, SHA-1, SHA-2) and privacy (DES, AES-128, AES-192, and AES-256) |
| [`sshtest`](./sshtest) | SSH CLI device | Canned output per line, privileged CLI modes with prompts and enable password, shell and exec with exit status, echo control, chunked replies, and disconnect hooks |
| [`syslogtest`](./syslogtest) | Syslog (UDP, TCP, TLS) | RFC 5424 and RFC 3164 collector, TLS and mTLS, auto-framing, and preserved parse errors on malformed frames |
| [`tacacstest`](./tacacstest) | TACACS+ (TCP and TLS 1.3) | RFC 8907 and RFC 9887 TLS 1.3 and mTLS, MD5 obfuscation, single-connect, and Authen (ASCII, PAP, CHAP, Enable), Author, and Acct |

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

Runnable GoDoc examples for every package live in each package's `example_test.go` and on [pkg.go.dev](https://pkg.go.dev/github.com/amikai/antlion).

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

## Guides and runnable examples

| Guide / Suite | What it covers |
| --- | --- |
| [`docs/examples.md`](./docs/examples.md) (`test/examples/`) | Standalone client fault suites plus pairings with `pgregory.net/rapid`, `franz-go/pkg/kfake`, `prometheus/promhttp`, `testing/fstest`, and gVisor `netstack` |
| [`docs/explore.md`](./docs/explore.md) | Automated bounded fault-plan exploration, single-line replay, and on-demand `wiretest/pcapng` captures |
| [`docs/nettest.md`](./docs/nettest.md) | Finding `net.Conn` bugs in `zgrab2`, `bfe`, and `mihomo` with `x/net/nettest` and segmented TCP streams |
| [`test/raft/`](./test/raft) | 5-node `hashicorp/raft` linearizability testing under 6 network fault shapes checked with Porcupine |

## Comparison

| Tool | `synctest` virtual time | Unmodified Go clients | Extra runtime / deps | Scope |
| --- | :---: | :---: | --- | --- |
| `net.Pipe` (stdlib) | Yes | Yes | None | Unbuffered point-to-point only |
| `Shopify/toxiproxy`, `tc` | No | Yes | External proxy / kernel | Real sockets, wall-clock waits |
| `gosim`, `go-dst-kit` | Custom | Source translation / rewrite | Custom runtime / primitives | Full DST (scheduler, disk, net) |
| `hmdsefi/faultline` | Yes | `-toolexec` or node API | `faultline-toolexec` / MPL-2.0 | Network, disk (`fsync`), crashes |
| `glycerine/gosimnet` | Yes | Yes | `rpc25519` dependency tree | Virtual `net.Conn` simulator |
| **`antlion/wiretest`** | **Yes** | **Yes (`DialContext`)** | **Zero external deps (package-level)** | **TCP/UDP/DNS switch, explore, PCAPNG, 11 doubles** |

`wiretest` keeps Go's native nondeterministic goroutine scheduler. It pairs naturally with `pgregory.net/rapid`, `anishathalye/porcupine`, and `gvisor.dev/gvisor` ([examples](./docs/examples.md)).

## Verification

CI verifies `antlion` across four layers (full matrix and commands in [`.agents/verification/README.md`](./.agents/verification/README.md)):

- **Formal models.** 8 TLA+ specifications and a FizzBee model with Go model-based tests run against real `wiretest.Net` instances inside `testing/synctest`.
- **Model-to-code drift checks.** AST fact extraction runs on every PR, and weekly mutation suites verify that breaking lock-order, wakeup, or teardown guards fails TLC or `fizzbee-mbt`.
- **Concurrency and fuzzing.** Every PR runs `-race`, `go-deadlock` lock-order checks, `rapid` property tests, and `testing/synctest` simulations. Fuzz targets run weekly and on manual dispatch in [`.github/workflows/fuzz.yml`](./.github/workflows/fuzz.yml).
- **Real client interop.** The isolated [`test/`](./test) module tests the protocol doubles against real clients and tools (`openssh`, `swaks`, `msmtp`, `chrony`, `freeradius`, `syslog-ng`, `net-snmp`, `ncclient`, `bind9`, and third-party Go client libraries).

## License

MIT. See [LICENSE](./LICENSE).
