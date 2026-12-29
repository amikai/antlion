# Examples

The [`test/examples`](../test/examples) package holds eight standalone tests in `package examples_test`. Every test passes without environment flags and runs a real Go client or server library against `wiretest` or a protocol test double.

## Running the examples

Run all examples from the repository root:

```sh
go -C test test -v ./examples
```

Run a single example by test name:

```sh
go -C test test -v -run TestRaftPartitionAndFailover ./examples
```

## Virtual network and fault injection

These five examples run inside `testing/synctest` bubbles on `wiretest.Net`. Virtual time advances across multi-minute waits and timeouts in milliseconds.

| Example | Test | `testkit` APIs | Scenario and bug class |
| --- | --- | --- | --- |
| [`raft_partition_test.go`](../test/examples/raft_partition_test.go) | `TestRaftPartitionAndFailover` | `wiretest.NewNet`, `MustListen`, `Dialer`, `Isolate`, `Rejoin` | Three-node `hashicorp/raft` cluster. Node 3 is isolated during log writes and snapshot creation, rejoins to receive a 1 MiB snapshot, and helps elect a new leader after the old leader is isolated. Related to missing snapshot read deadlines in [hashicorp/raft#779](https://github.com/hashicorp/raft/issues/779). |
| [`k8s_leaderelection_test.go`](../test/examples/k8s_leaderelection_test.go) | `TestK8sLeaderElection` (`PartitionCutOff`, `DelayedRenewReply`, `ReleaseOnCancel`) | `wiretest.NewNet`, `MustListen`, `Dialer`, `Isolate`, `Hold`, `Release`, `HealAll` | `k8s.io/client-go/tools/leaderelection` against an in-file Lease API server. Covers leader partition cutoff, a 2-second delayed renewal reply, and lease release on context cancel. Related to lease expiry under `ReleaseOnCancel` in [kubernetes/kubernetes#145409](https://github.com/kubernetes/kubernetes/issues/145409). |
| [`snmp_gray_failure_test.go`](../test/examples/snmp_gray_failure_test.go) | `TestSNMPGrayFailureMicroburstAndPartialHeal` | `wiretest.NewNet`, `MustListenPacket`, `DialFromContext`, `SetLinkPacketConfig`, `ClearLinkPacketConfig`, `Hold`, `Release`, `SetPartition`, `Isolate`, `Heal`, `PacketStats`, `HeldPackets`, `InFlightPackets`, `snmptest.NewUnstartedAgent` | Three `snmptest` agents and `gosnmp` clients. Covers asymmetric gray failure failover, a held duplicate-packet microburst, and a partial heal. Flow diagram in [wiretest-gray-failure-flow.svg](./wiretest-gray-failure-flow.svg). |
| [`turn_relay_outage_test.go`](../test/examples/turn_relay_outage_test.go) | `TestTURNRelayOutageAndRecovery` | `wiretest.NewNet`, `ListenPacket`, `MustListenPacket`, `Isolate`, `Rejoin` | `pion/turn/v5` server and client over UDP. Verifies relay traffic before, during, and after a 15-second client isolation across two minutes of virtual time. Related to allocation refresh failures after short outages in [pion/turn#641](https://github.com/pion/turn/issues/641). |
| [`aws_sts_outage_test.go`](../test/examples/aws_sts_outage_test.go) | `TestAWSSTSCredentialsSurviveOutage` | `wiretest.NewNet`, `MustListen`, `Dialer`, `ActiveConnections` | AWS SDK v2 `sts`, `stscreds.NewAssumeRoleProvider`, and `aws.NewCredentialsCache`. Survives an HTTP 500 outage during the advisory refresh window, refreshes across two hours of virtual time, and closes idle TCP connections. Related to credential cache refresh stalls during silent STS replies. |

## Stream segmentation

This example wraps a `wiretest.Net` TCP connection inside `testing/synctest` to force single-byte reads.

| Example | Test | `testkit` APIs | Scenario and bug class |
| --- | --- | --- | --- |
| [`jsonrpc_segmentation_test.go`](../test/examples/jsonrpc_segmentation_test.go) | `TestJSONRPCSegmentedStream` | `wiretest.NewNet`, `MustListen`, `Dial`, `WrapConn`, `StreamFault` (`MaxSegment`) | `sourcegraph/jsonrpc2` `VSCodeObjectCodec` reading multiple framed responses with `MaxSegment` set to 0 and 1. Related to framing failures that depend on TCP segment boundaries in [sourcegraph/jsonrpc2#109](https://github.com/sourcegraph/jsonrpc2/issues/109). |

## Protocol test doubles

These two examples run real third-party clients against standalone protocol test doubles on loopback ports.

| Example | Test | `testkit` APIs | Scenario and bug class |
| --- | --- | --- | --- |
| [`netconf_framing_test.go`](../test/examples/netconf_framing_test.go) | `TestNetconfV1Dot1DoubleHashLine` | `netconftest.NewServer`, `SetUser`, `SetConfig`, `netconftest.Running` | `scrapli/scrapligo` reading a NETCONF 1.1 `get-config` reply whose chunk payload contains a standalone `##` line with 1-byte transport reads. Regression for chunk-end framing truncation in [scrapli/scrapligo#266](https://github.com/scrapli/scrapligo/issues/266). |
| [`smtp_starttls_test.go`](../test/examples/smtp_starttls_test.go) | `TestSMTPConcurrentSTARTTLS` | `smtptest.NewSTARTTLSServer`, `SetUser`, `ClientTLSConfig`, `Wait` | Four concurrent `wneessen/go-mail` workers delivering messages over mandatory STARTTLS with opportunistic SCRAM-SHA-256 authentication. Regression for concurrent auth state races in [wneessen/go-mail#691](https://github.com/wneessen/go-mail/issues/691). |

## Related examples and regression suites

Two other locations in the repository hold package examples and upstream bug tests:

- **Root module GoDoc examples.** [`wiretest/example_test.go`](../wiretest/example_test.go) and the `example_test.go` file in each of the 11 protocol packages (`dnstest`, `modbustest`, `netconftest`, `ntptest`, `radiustest`, `restconftest`, `smtptest`, `snmptest`, `sshtest`, `syslogtest`, and `tacacstest`) contain zero-dependency GoDoc examples that use only the standard library and `golang.org/x`.
- **Upstream bug regressions.** [`test/upstream`](../test/upstream) holds the full upstream regression suite, and [`BUGS_FOUND.txt`](../BUGS_FOUND.txt) tracks every reported and unreported bug. Open bugs in `test/upstream` stay skipped unless `TESTKIT_UPSTREAM_BUGS` is set.
