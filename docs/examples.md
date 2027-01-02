# Examples

The [`test/examples`](../test/examples) package holds standalone tests and fuzz targets in `package examples_test`. Every test passes without environment flags and exercises `wiretest` or a protocol test double with real Go client, server, or testing libraries.

## Running the examples

Run all examples from the repository root:

```sh
go -C test test -v ./examples ./raft
```

Run a single example by test name:

```sh
go -C test test -v -run TestRaftPartitionAndFailover ./examples
```

Run the fuzz target for a fixed time:

```sh
go -C test test -run '^$' -fuzz FuzzRapidFencedLease -fuzztime 10s ./examples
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
| AWS SDK v2 `stscreds` refresh across a two-hour STS HTTP 500 outage and idle connection cleanup. | [`TestAWSSTSCredentialsSurviveOutage`](../test/examples/aws_sts_outage_test.go) | [aws/aws-sdk-go-v2#3736](https://github.com/aws/aws-sdk-go-v2/issues/3736) |

## Multi-fault exploration

[Exploring multi-fault bugs with `wiretest/explore`](./explore.md) walks through the SNMP and MQTT examples below, which run inside `testing/synctest` bubbles with `Goal` reachability checks and `explore.Replay` regressions.

| Scenario | Hooks | Test |
| --- | --- | --- |
| `gosnmp` + `snmptest` primary/backup failover where a 0-retry config survives any single drop but fails on a 2-fault combination across primary and backup; fixed with `Retries: 1`. | `HookPackets` (`WithPacketServers`) | [`TestExploreSNMPFailover`](../test/examples/explore_snmp_failover_test.go) |
| Real `comqtt` v2 broker (includes the fix for [wind-c/comqtt#246](https://github.com/wind-c/comqtt/issues/246)) and `paho.golang/packets` MQTT 5 QoS 2 reconnect under mid-handshake TCP write resets. | `WrapDialContext` (`TransferReset`) | [`TestExploreMQTTQoS2Reconnect`](../test/examples/explore_mqtt_qos2_test.go) |
| External driver adapters (`testing.F`, `rapid`, `homun`, `goptuna`, `go-bandit`) and built-in `explore.NewSwarmStrategy` running the SNMP failover scenario and a 3-fault concurrent quorum scenario that passes default `MaxFaults=2` BFS. | `HookPackets`, `Point` (`WithChooser`, `WithStrategy`, `WithShrink`) | [`TestExploreAdapterTestingF`](../test/examples/explore_adapters_test.go), [`FuzzExploreAdaptersSNMP`](../test/examples/explore_adapters_test.go), [`TestExploreAdapterRapid`](../test/examples/explore_adapters_test.go), [`TestExploreAdapterHomun`](../test/examples/explore_adapters_test.go), [`TestExploreAdapterGoptuna`](../test/examples/explore_adapters_test.go), [`TestExploreAdapterBandit`](../test/examples/explore_adapters_test.go), [`TestExploreAdapterSwarm`](../test/examples/explore_adapters_test.go) |

## Stream segmentation

This example wraps a `wiretest.Net` TCP connection inside `testing/synctest` to force single-byte reads.

| Scenario | Test | Issue |
| --- | --- | --- |
| `sourcegraph/jsonrpc2` framing over normal and 1-byte segmented TCP streams. | [`TestJSONRPCSegmentedStream`](../test/examples/jsonrpc_segmentation_test.go) | [sourcegraph/jsonrpc2#109](https://github.com/sourcegraph/jsonrpc2/issues/109) |

## `net.Conn` conformance

[Finding `net.Conn` bugs with `wiretest` and `nettest`](./nettest.md) goes through four bugs in `zgrab2`, `bfe` and `mihomo`, from easy to hard. Its tests show open bugs, so they are in [`test/upstream/netconn`](../test/upstream/netconn) and are skipped by default.

## Protocol test doubles

These two examples run real third-party clients against standalone protocol test doubles on loopback ports.

| Scenario | Test | Issue |
| --- | --- | --- |
| `netconftest` and `scrapligo` NETCONF 1.1 reply with a `##` line and 1-byte reads. | [`TestNetconfV1Dot1DoubleHashLine`](../test/examples/netconf_framing_test.go) | [scrapli/scrapligo#266](https://github.com/scrapli/scrapligo/issues/266) |
| `smtptest` and `wneessen/go-mail` concurrent STARTTLS delivery with opportunistic auth. | [`TestSMTPConcurrentSTARTTLS`](../test/examples/smtp_starttls_test.go) | [wneessen/go-mail#691](https://github.com/wneessen/go-mail/issues/691) |

## Tool pairings

These five examples run inside `testing/synctest` bubbles on `wiretest.Net` with property-based, cluster, metric, filesystem, and user-space TCP/IP tools.

| Scenario | Partner tool | Test |
| --- | --- | --- |
| Lease fencing state machine that holds a write on `wiretest.Net` until the lease expires. `TestFencedLeaseRejectsHeldStaleWrite` replays the six-step schedule that `rapid` finds when the store skips the fencing check. | `pgregory.net/rapid` | [`TestRapidFencedLeaseSafety`](../test/examples/rapid_fencing_test.go), [`TestFencedLeaseRejectsHeldStaleWrite`](../test/examples/rapid_fencing_test.go), [`FuzzRapidFencedLease`](../test/examples/rapid_fencing_test.go) |
| Three-broker Kafka cluster with one broker and one consumer isolated, group rebalance to the survivor, and recovery after heal with no record delivered twice. | `franz-go/pkg/kfake` and `kgo` | [`TestKafkaKfakeBrokerOutageAndRebalance`](../test/examples/kafka_rebalance_test.go) |
| HTTP failover client checking tail-latency histogram buckets, failover counters, and a connection leaked by an unclosed error body. | `prometheus/promhttp` and `testutil` | [`TestPromHTTPFailoverMetricsAndTailLatency`](../test/examples/promhttp_metrics_test.go), [`TestPromHTTPDetectsUnclosedErrorBodyLeak`](../test/examples/promhttp_metrics_test.go) |
| `pkg/sftp` `io/fs` adapter checked with `fstest.TestFS` over 17-byte TCP segments, plus a planted `ReadDir` bug that misses `io.EOF`. | `testing/fstest` | [`TestSFTPFilesystemConformance`](../test/examples/sftp_fstest_test.go), [`TestSFTPFSTestCatchesReadDirEOFBug`](../test/examples/sftp_fstest_test.go) |
| Cloud & OT showcases over user-space TCP/IP stacks wired on `wiretest.Net` `PacketEndpoint`s: real TCP RTO retransmission across a 5-second partition and Gilbert-Elliott burst loss, HTTP `/health`-green vs `/query`-stalled Path MTU blackhole, IPv4/UDP checksum rejection of corrupted wire frames, a dual-NIC IT/OT Modbus gateway surviving WAN outage and a PLC power-cycle RST without broadcast leakage, and IPv4 multicast (`224.0.0.251:5353`) discovery across one-way IGMP loss. | `gvisor.dev/gvisor` (`netstack`) | [`TestGVisorNetstackCloudTCPPartitionAndBurstLoss`](../test/examples/gvisor_netstack_test.go), [`TestGVisorNetstackCloudPMTUDBlackhole`](../test/examples/gvisor_netstack_test.go), [`TestGVisorNetstackCloudUDPChecksumDropsCorruptWire`](../test/examples/gvisor_netstack_test.go), [`TestGVisorNetstackOTDualNICGatewayAndPLCReboot`](../test/examples/gvisor_netstack_test.go), [`TestGVisorNetstackOTMulticastDiscoveryAndOneWayIGMP`](../test/examples/gvisor_netstack_test.go) |

## Linearizability testing

The [`test/raft`](../test/raft) package runs a Jepsen-style linearizability example in [`linearizability_test.go`](../test/raft/linearizability_test.go) and [`store_test.go`](../test/raft/store_test.go). A 5-node `hashicorp/raft` key-value store serves 5 concurrent clients inside a `testing/synctest` bubble on `wiretest.Net`. Porcupine checks the recorded history against a single-copy register model.

Run the linearizability suite from the repository root:

```sh
go -C test test -v ./raft
```

To keep the HTML timeline that Porcupine writes on a linearizability failure, pass `-artifacts`:

```sh
go -C test test -v -artifacts ./raft
```

| Scenario | Test |
| --- | --- |
| Five-seed linearizability check under six network fault shapes, with a write and a read after the last `HealAll`. | [`TestLinearizable`](../test/raft/linearizability_test.go) |
| Checker validation against two planted bugs (`ackBeforeCommit` and `readFromFollower`). | [`TestCheckerFindsMistakes`](../test/raft/linearizability_test.go) |
| Retry of a committed write whose reply was lost, after another client has written the same key. | [`TestRetryAfterLostReply`](../test/raft/linearizability_test.go) |

During each fault phase, `breakNetwork` picks from six network shapes at random intervals. It waits for a leader before it applies a shape that targets one:

- `PartitionHalves` splits the 5 servers into two disconnected groups.
- `PartitionBridge` splits the servers into two groups joined by one bridge node.
- `PartitionMajoritiesRing` connects the servers in a ring where each node sees a distinct majority.
- `PartitionHalves` isolates the leader from the other 4 servers while clients still reach the leader.
- `SetPartition` blocks one-way traffic from every other server into the leader.
- `SetPartition` blocks traffic from the leader to every client. Replies on open connections are blocked until the partition heals or the client times out, and new connections cannot be made.

`TestCheckerFindsMistakes` plants two bugs in [`store_test.go`](../test/raft/store_test.go). `ackBeforeCommit` acknowledges a write on the leader before Raft commits the log entry. `readFromFollower` serves reads from any server without leader verification.

Two limits apply to this test:

- **Replication pipelining is disabled.** The transport sets `MaxRPCsInFlight: 1` because a partitioned pipeline in `hashicorp/raft` v1.8.0 can hang `Shutdown`.
- **Go goroutine scheduling remains nondeterministic.** `testing/synctest` makes virtual time deterministic, while Go still schedules runnable goroutines in nondeterministic order.

## Related examples and regression suites

Two other locations in the repository hold package examples and upstream bug tests:

- **Root module GoDoc examples.** [`wiretest/example_test.go`](../wiretest/example_test.go) and the `example_test.go` file in each of the 11 protocol packages (`dnstest`, `modbustest`, `netconftest`, `ntptest`, `radiustest`, `restconftest`, `smtptest`, `snmptest`, `sshtest`, `syslogtest`, and `tacacstest`) contain zero-dependency GoDoc examples that use only the standard library and `golang.org/x`.
- **Upstream bug regressions.** [`test/upstream`](../test/upstream) holds the full upstream regression suite, and [`BUGS_FOUND.txt`](../BUGS_FOUND.txt) tracks every reported and unreported bug. Open bugs in `test/upstream` stay skipped unless `ANTLION_UPSTREAM_BUGS` is set.
