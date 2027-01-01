# Exploring multi-fault bugs with `wiretest/explore`

A hand-written fault test picks one moment to break the network. When a client survives that single drop, the test passes even if a second drop on the fallback path breaks it. [`wiretest/explore`](../wiretest/explore) runs the same scenario inside `testing/synctest` bubbles across the 0-fault baseline and bounded 1- and 2-fault plans shortest-first, then reports the smallest plan that fails.

This page walks through two runnable examples in [`test/examples`](../test/examples):

- [`TestExploreSNMPFailover`](../test/examples/explore_snmp_failover_test.go): `gosnmp` + `snmptest` over UDP (`HookPackets`).
- [`TestExploreMQTTQoS2Reconnect`](../test/examples/explore_mqtt_qos2_test.go): `comqtt` v2 + `paho.golang/packets` over TCP (`AttachNet` + `WrapDialContext`).

## When to use `explore`

Use `explore` when you want to check retry, failover, or reconnect logic against every 1- or 2-fault combination without guessing which packet or write to drop:

- **Use `explore`** for bounded, deterministic shortest-first fault search on packet drops, dial failures, accept faults, stream resets, and operation hooks (`Op`, `RunOp`). Every failure yields a single-line plan that replays in one iteration.
- **Use hand-written `wiretest` scripts** for topology scenarios that `explore` does not search yet (multi-node partitions, host crashes, link holds, or exact virtual-time sequences like [`TestK8sLeaderElection`](../test/examples/k8s_leaderelection_test.go)).
- **Use `rapid`** for arbitrary stateful interleavings across concurrent actions and clock advances (like [`TestRapidFencedLeaseSafety`](../test/examples/rapid_fencing_test.go)).

## Attaching hooks

Pick the hook layer that matches the transport you want to fault:

- **UDP datagrams**: `x.HookPackets(vnet, explore.WithPacketServers(primaryAddr, backupAddr))` normalizes ephemeral client ports so retries across fresh sockets share one site key (`udp:<clientIP>-><serverIP:port>`).
- **TCP accept side**: `x.HookAccept(vnet)` or `x.HookListenerAccept(ln)` faults accepted server connections with resets, closes, or outbound/inbound drops.
- **TCP client side**: `x.WrapDialContext(host.DialContext, "dial:mqtt", ...)` faults dials and wraps dialed connections with read/write faults (`TransferReset`, `TransferClose`, `TransferDropSilent`).
- **Trace capture without automatic faults**: `x.AttachNet(vnet)` tracks accepted connections for reply drops and records the `wiretest.Net` trace so a failure flushes `failure.pcapng`.

Register `x.Cleanup(func() { _ = vnet.Close() })` **before** starting servers whose helpers register their own `x.Cleanup(server.Close)`. Cleanups run LIFO, so closing the server before `vnet` avoids spurious `use of closed network connection` errors from receive loops.

## Reading a minimal counterexample

In [`TestExploreSNMPFailover`](../test/examples/explore_snmp_failover_test.go), a `gosnmp` client queries a primary agent and falls back to a backup agent. With `Retries: 0` on both, any single drop succeeds via the backup. `explore.Check` with `WithMaxFaults(2)` runs shortest-first and stops at the first 2-fault failure (0.01s):

```text
explore: TestExploreSNMPFailover/FindsMinimalTwoFaultCounterexample failed on run 3 [assertion] (plan: udp:10.0.0.10->10.0.1.1:16100@1=drop,udp:10.0.0.10->10.0.1.2:16100@1=drop)
  assertion failed at explore_snmp_failover_test.go:70: failover query failed (primaryRetries=0 backupRetries=0): request timeout (after 0 retries): max retries exceeded
  injected faults (2/2 fired):
    [1] t=+0s udp:10.0.0.10->10.0.1.1:16100@1=drop at marshal.go:277 (github.com/gosnmp/gosnmp.(*GoSNMP).sendOneRequest)
    [2] t=+40ms udp:10.0.0.10->10.0.1.2:16100@1=drop at marshal.go:277 (github.com/gosnmp/gosnmp.(*GoSNMP).sendOneRequest)
  recent fault points (2 shown):
    1. t=+0s udp:10.0.0.10->10.0.1.1:16100@1 -> drop (marshal.go:277) [FAULT 1]
    2. t=+40ms udp:10.0.0.10->10.0.1.2:16100@1 -> drop (marshal.go:277) [FAULT 2]
  pcapng: /var/folders/.../run-3/failure.pcapng (pass -artifacts to keep)
  replay (CLI):
    WIRETEST_EXPLORE_REPLAY='udp:10.0.0.10->10.0.1.1:16100@1=drop,udp:10.0.0.10->10.0.1.2:16100@1=drop' go test -v -run '^TestExploreSNMPFailover$/^FindsMinimalTwoFaultCounterexample$'
  replay (Go):
    explore.Replay(t, "udp:10.0.0.10->10.0.1.1:16100@1=drop,udp:10.0.0.10->10.0.1.2:16100@1=drop", fn)
```

In [`TestExploreMQTTQoS2Reconnect`](../test/examples/explore_mqtt_qos2_test.go), a publisher talks to a real `comqtt` v2 broker (which includes the fix for [wind-c/comqtt#246](https://github.com/wind-c/comqtt/issues/246)). A publisher that stops retrying after a mid-handshake reset fails on run 4 with a 1-fault counterexample:

```text
explore: TestExploreMQTTQoS2Reconnect/FindsMinimalOneFaultCounterexample failed on run 4 [assertion] (plan: dial:mqtt:conn@3=reset)
  assertion failed at explore_mqtt_qos2_test.go:129: QoS 2 publish did not complete
  injected faults (1/1 fired):
    [1] t=+0s dial:mqtt:conn@3=reset at net.go:858 (net.(*Buffers).WriteTo)
  recent fault points (4 shown):
    1. t=+0s dial:mqtt@1 -> pass (explore_mqtt_qos2_test.go:85)
    2. t=+0s dial:mqtt:conn@1 -> pass (net.go:858)
    3. t=+0s dial:mqtt:conn@2 -> pass (net.go:858)
    4. t=+0s dial:mqtt:conn@3 -> reset (net.go:858) [FAULT 1]
```

## Replaying a plan

Set `WIRETEST_EXPLORE_REPLAY` to reproduce one plan from the command line, or pin it as a regression test with `explore.Replay`:

```go
explore.Replay(t, "udp:10.0.0.10->10.0.1.1:16100@1=drop,udp:10.0.0.10->10.0.1.2:16100@1=drop", runScenario(0, 1))
```

`Replay` fails with `FailureReplay` if any scheduled step never fires during a passing run. In the SNMP example, setting `primaryRetries=1` recovers from the first drop on primary and never contacts backup, so `udp:10.0.0.10->10.0.1.2:16100@1=drop` goes unfired and `Replay` flags the mismatch instead of silently passing. Pinning `(0, 1)` keeps both steps live: primary drops and fails over, backup drops attempt 1 and succeeds on retry.

## Preventing false greens with `Sometimes` and `Goal`

A passing `explore.Run` only proves no explored plan tripped an assertion. If a retry or failover branch was never reached, the test can pass without exercising recovery. Register `x.Goal("...")` unconditionally at the start of the scenario and call `Reach()` inside the recovery branch:

```go
failedOver := x.Goal("failed-over-to-backup")
retriedPrimary := x.Goal("retried-on-primary")
```

For `TestExploreSNMPFailover/PassesWithRetriesAndFailover` (`WithMaxFaults(2), WithMaxPerSite(2)`), the sweep passes across 7 runs (6 fault plans) with `retried=2` and `failover=4`. For `TestExploreMQTTQoS2Reconnect/PassesWithPersistentQoS2Retry` (`WithMaxFaults(1), WithMaxPerSite(8)`), it passes across 9 runs (8 fault plans) with `retried=8` and `resumedPubrel=2`, exercising resets during CONNECT, PUBLISH, and PUBREL without duplicate delivery. If a goal stays unreached in every passing run, `explore.Run` fails with `FailureSometimes`.

## Inspecting `failure.pcapng` in Wireshark

Whenever a scenario binds a `*wiretest.Net` through `AttachNet`, `HookPackets`, or `HookAccept`, `explore` buffers trace events in memory (capped at 4 MiB per network per iteration) using [`wiretest/pcapng`](../wiretest/pcapng). Passing iterations during full exploration create no directories and write no files.

On any failure (assertion, panic, deadlock, stall, or unfired replay step), `explore` flushes the buffer to `failure.pcapng` outside the `testing/synctest` bubble and prints its path:

- Pass `-artifacts` to keep Go's test artifact directory after `go test` exits:

  ```sh
  go -C test test -v -artifacts -run TestExploreSNMPFailover ./examples
  ```

- Pass `explore.WithPCAPNG("path/to/trace.pcapng")` to write to a fixed path on failures and on replays (even when the replay passes). Relative paths resolve before scenarios run, and when multiple networks are active in one iteration, the primary capture stays at the requested path while additional captures use `-1`, `-2`, and so on (listed in `Failure.PCAPNGs` and `Report.PCAPNGs`).

Open the file directly in Wireshark or inspect it with `tshark`:

```sh
wireshark /path/to/failure.pcapng
tshark -r /path/to/failure.pcapng -V
```

Every block uses `LINKTYPE_RAW` with nanosecond timestamps and an `opt_comment` recording the `wiretest` event kind, sequence number, delay, and reason tag. UDP blocks carry the actual packet payload (for example, SNMPv2c BER frames), and TCP lifecycle events emit synthetic SYN, SYN+ACK, ACK, FIN, and RST frames.

## Current limits

- **No topology fault exploration.** `explore` searches packet, dial, accept, stream transfer, and `Op` faults. It does not automatically explore directed partitions, host crashes, host pauses, or link holds.
- **Plain BFS with occurrence caps.** Exploration runs breadth-first up to `WithMaxFaults` (default 2), capped per site by `WithMaxPerSite` (default 3) and optionally globally by `WithMaxPlans`. Large multi-connection protocols can hit plan explosion without narrow filters (`WithPacketFilter`, `WithAcceptFilter`, `WithTransferFilter`).
- **Stdlib caller resolution on vectored writes.** When a client writes through `net.Buffers.WriteTo` (as `paho.golang/packets` does), injected fault frames report `net.go:858` rather than the caller line in the test or client package.
- **Goroutine scheduling stays nondeterministic.** `testing/synctest` makes virtual time deterministic, while Go still schedules runnable goroutines in nondeterministic order.
