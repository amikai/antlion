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

| Test | Scenario | Issue |
| --- | --- | --- |
| [`TestRaftPartitionAndFailover`](../test/examples/raft_partition_test.go) | Three-node `hashicorp/raft` snapshot sync and leader failover after partition. | [hashicorp/raft#779](https://github.com/hashicorp/raft/issues/779) |
| [`TestK8sLeaderElection`](../test/examples/k8s_leaderelection_test.go) | `client-go` leader election partition cutoff, delayed renew reply, and cancel release. | [kubernetes/kubernetes#145409](https://github.com/kubernetes/kubernetes/issues/145409) |
| [`TestSNMPGrayFailureMicroburstAndPartialHeal`](../test/examples/snmp_gray_failure_test.go) | Three-agent `snmptest` and `gosnmp` gray failure failover, duplicate microburst, and partial heal ([diagram](./wiretest-gray-failure-flow.svg)). | None |
| [`TestTURNRelayOutageAndRecovery`](../test/examples/turn_relay_outage_test.go) | `pion/turn/v5` UDP relay outage and recovery across two minutes of virtual time. | [pion/turn#641](https://github.com/pion/turn/issues/641) |
| [`TestAWSSTSCredentialsSurviveOutage`](../test/examples/aws_sts_outage_test.go) | AWS SDK v2 `stscreds` refresh across a two-hour STS HTTP 500 outage and idle connection cleanup. | Unreported |

## Stream segmentation

This example wraps a `wiretest.Net` TCP connection inside `testing/synctest` to force single-byte reads.

| Test | Scenario | Issue |
| --- | --- | --- |
| [`TestJSONRPCSegmentedStream`](../test/examples/jsonrpc_segmentation_test.go) | `sourcegraph/jsonrpc2` framing over normal and 1-byte segmented TCP streams. | [sourcegraph/jsonrpc2#109](https://github.com/sourcegraph/jsonrpc2/issues/109) |

## Protocol test doubles

These two examples run real third-party clients against standalone protocol test doubles on loopback ports.

| Test | Scenario | Issue |
| --- | --- | --- |
| [`TestNetconfV1Dot1DoubleHashLine`](../test/examples/netconf_framing_test.go) | `netconftest` and `scrapligo` NETCONF 1.1 reply with a `##` line and 1-byte reads. | [scrapli/scrapligo#266](https://github.com/scrapli/scrapligo/issues/266) |
| [`TestSMTPConcurrentSTARTTLS`](../test/examples/smtp_starttls_test.go) | `smtptest` and `wneessen/go-mail` concurrent STARTTLS delivery with opportunistic auth. | [wneessen/go-mail#691](https://github.com/wneessen/go-mail/issues/691) |

## Related examples and regression suites

Two other locations in the repository hold package examples and upstream bug tests:

- **Root module GoDoc examples.** [`wiretest/example_test.go`](../wiretest/example_test.go) and the `example_test.go` file in each of the 11 protocol packages (`dnstest`, `modbustest`, `netconftest`, `ntptest`, `radiustest`, `restconftest`, `smtptest`, `snmptest`, `sshtest`, `syslogtest`, and `tacacstest`) contain zero-dependency GoDoc examples that use only the standard library and `golang.org/x`.
- **Upstream bug regressions.** [`test/upstream`](../test/upstream) holds the full upstream regression suite, and [`BUGS_FOUND.txt`](../BUGS_FOUND.txt) tracks every reported and unreported bug. Open bugs in `test/upstream` stay skipped unless `TESTKIT_UPSTREAM_BUGS` is set.
