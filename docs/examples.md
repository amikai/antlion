# Examples

The [`test/examples`](../test/examples) package holds nine standalone tests in `package examples_test`. Every test passes without environment flags and runs a real Go client or server library against `wiretest` or a protocol test double.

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

These six examples run inside `testing/synctest` bubbles on `wiretest.Net`. Virtual time advances across multi-minute waits and timeouts in milliseconds.

| Scenario | Test | Issue |
| --- | --- | --- |
| Three-node `hashicorp/raft` snapshot sync and leader failover after partition. | [`TestRaftPartitionAndFailover`](../test/examples/raft_partition_test.go) | [hashicorp/raft#779](https://github.com/hashicorp/raft/issues/779) |
| `client-go` leader election partition cutoff, delayed renew reply, and cancel release. | [`TestK8sLeaderElection`](../test/examples/k8s_leaderelection_test.go) | [kubernetes/kubernetes#145409](https://github.com/kubernetes/kubernetes/issues/145409) |
| Three-node `redsync` and `miniredis` quorum locking with a slow node and node partitions. | [`TestRedsyncQuorumSlowNodeAndPartition`](../test/examples/redsync_quorum_test.go) | [go-redsync/redsync#278](https://github.com/go-redsync/redsync/issues/278) |
| Three-agent `snmptest` and `gosnmp` gray failure failover, duplicate microburst, and partial heal ([diagram](./wiretest-gray-failure-flow.svg)). | [`TestSNMPGrayFailureMicroburstAndPartialHeal`](../test/examples/snmp_gray_failure_test.go) | N/A |
| `pion/turn/v5` UDP relay outage and recovery across two minutes of virtual time. | [`TestTURNRelayOutageAndRecovery`](../test/examples/turn_relay_outage_test.go) | [pion/turn#641](https://github.com/pion/turn/issues/641) |
| AWS SDK v2 `stscreds` refresh across a two-hour STS HTTP 500 outage and idle connection cleanup. | [`TestAWSSTSCredentialsSurviveOutage`](../test/examples/aws_sts_outage_test.go) | Unreported |

## Stream segmentation

This example wraps a `wiretest.Net` TCP connection inside `testing/synctest` to force single-byte reads.

| Scenario | Test | Issue |
| --- | --- | --- |
| `sourcegraph/jsonrpc2` framing over normal and 1-byte segmented TCP streams. | [`TestJSONRPCSegmentedStream`](../test/examples/jsonrpc_segmentation_test.go) | [sourcegraph/jsonrpc2#109](https://github.com/sourcegraph/jsonrpc2/issues/109) |

## Protocol test doubles

These two examples run real third-party clients against standalone protocol test doubles on loopback ports.

| Scenario | Test | Issue |
| --- | --- | --- |
| `netconftest` and `scrapligo` NETCONF 1.1 reply with a `##` line and 1-byte reads. | [`TestNetconfV1Dot1DoubleHashLine`](../test/examples/netconf_framing_test.go) | [scrapli/scrapligo#266](https://github.com/scrapli/scrapligo/issues/266) |
| `smtptest` and `wneessen/go-mail` concurrent STARTTLS delivery with opportunistic auth. | [`TestSMTPConcurrentSTARTTLS`](../test/examples/smtp_starttls_test.go) | [wneessen/go-mail#691](https://github.com/wneessen/go-mail/issues/691) |

## Related examples and regression suites

Two other locations in the repository hold package examples and upstream bug tests:

- **Root module GoDoc examples.** [`wiretest/example_test.go`](../wiretest/example_test.go) and the `example_test.go` file in each of the 11 protocol packages (`dnstest`, `modbustest`, `netconftest`, `ntptest`, `radiustest`, `restconftest`, `smtptest`, `snmptest`, `sshtest`, `syslogtest`, and `tacacstest`) contain zero-dependency GoDoc examples that use only the standard library and `golang.org/x`.
- **Upstream bug regressions.** [`test/upstream`](../test/upstream) holds the full upstream regression suite, and [`BUGS_FOUND.txt`](../BUGS_FOUND.txt) tracks every reported and unreported bug. Open bugs in `test/upstream` stay skipped unless `TESTKIT_UPSTREAM_BUGS` is set.
