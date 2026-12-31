# Finding `net.Conn` bugs with `wiretest` and `nettest`

Many Go libraries wrap a `net.Conn` in a type of their own to add encryption, a proxy header, or timeouts. [`golang.org/x/net/nettest`](https://pkg.go.dev/golang.org/x/net/nettest) has one function, `TestConn`, that runs 11 checks against such a type. `wiretest` supplies the connection below it, and can deliver the bytes in small pieces.

This page goes through four real bugs, from easy to hard. The code is in [`test/upstream/netconn`](../test/upstream/netconn/netconn_test.go), a module of its own.

## The setup

`nettest` asks for a function that returns two connected ends. Dial over `wiretest`, then put the library under test on both ends:

```go
func makePipe() (c1, c2 net.Conn, stop func(), err error) {
	vnet := wiretest.NewNet(1)
	vnet.SetStreamConfig(cfg) // whole or segmented
	client, server, err := connect(vnet)
	if err != nil {
		vnet.Close()
		return nil, nil, nil, err
	}
	stop = func() { client.Close(); server.Close(); vnet.Close() }
	return wrap(client), wrap(server), stop, nil
}

nettest.TestConn(t, makePipe)
```

`TestNettest` does this on two networks:

- **whole**: `wiretest.StreamConfig{}`, which delivers what was written as it was written.
- **segmented**: `MinDelay: time.Millisecond`, `Bandwidth: 100_000`, `MinSegment: 100`, and `MaxSegment: 100`, which delivers each side's writes in pieces of 100 bytes, one millisecond apart.

Run the check without a library first. If it fails, the network is at fault and not the library:

```sh
go -C test/upstream/netconn test -v -run 'TestNettest/.*/none' .
```

## What it found

Each check ran 10 times in a process of its own. The table lists the checks that failed or hung. The connection without a library passed all of them. The counts for `ConcurrentMethods` change from run to run.

| Library | Whole network | Segmented network |
| --- | --- | --- |
| [`zmap/zgrab2`](https://github.com/zmap/zgrab2) v1.0.0, `TimeoutConnection` | `ReadTimeout`, `WriteTimeout`, `PastTimeout`, `PresentTimeout`, `FutureTimeout`: 10 of 10 | the same |
| [`bfenetworks/bfe`](https://github.com/bfenetworks/bfe) v1.10.0, `bfe_proxy.Conn` | `ReadTimeout`, `FutureTimeout`: 10 of 10 | the same |
| [`MetaCubeX/mihomo`](https://github.com/MetaCubeX/mihomo) v1.19.36, `obfs.HTTPObfs` | none of the four on the right | `PingPong`, `WriteTimeout`, `PastTimeout`, `FutureTimeout`: 10 of 10 |
| `MetaCubeX/mihomo` v1.19.36, `deadline.Conn` | `ConcurrentMethods`: 7 of 10 | `ConcurrentMethods`: 3 of 10 |

`RacyRead` and `ConcurrentMethods` also fail for `bfe_proxy.Conn` and `HTTPObfs`. These two checks call `Read` from many goroutines at once, which few programs do, so this page does not count them as bugs.

A failed check is a lead and not yet a bug. Read the documentation of the library, reduce the failure to one connection, and repeat it on real TCP. The four bugs below went through all three steps.

## Easy: a deadline that does nothing

[`TestZgrab2SetDeadline`](../test/upstream/netconn/netconn_test.go), reported as [zmap/zgrab2#811](https://github.com/zmap/zgrab2/issues/811).

`PastTimeout` sets a deadline in the past and expects `Write` to fail. With `zgrab2` it succeeds. `SetDeadline` passes the deadline to the connection below, and the next `Read` or `Write` replaces it with one made from `ReadTimeout` or `WriteTimeout`.

The small test needs a silent server and one `Read`:

```go
conn := zgrab2.NewTimeoutConnection(ctx, client, 0, 30*time.Second, 0, 1<<20)
conn.SetDeadline(time.Now().Add(time.Second))
conn.Read(buf) // returns after 30s, not 1s
```

Inside `testing/synctest` the 30 seconds take no real time, and the test can require exactly one second.

## Easy: a deadline that disappears

[`TestBfeProxyKeepsReadDeadline`](../test/upstream/netconn/netconn_test.go), not reported yet.

`ReadTimeout` sets a read deadline in the past, and `Read` hangs. The first `Read` of a `bfe_proxy.Conn` looks for a PROXY header. It sets its own deadline for that, and afterwards calls `SetReadDeadline(time.Time{})`, which also removes the deadline of the caller.

The BFE server itself is not affected, because it calls `RemoteAddr` first, and that reads the header before any deadline is set. A program that imports the package can be.

## Hard: only when TCP splits the header

[`TestMihomoHTTPObfsSegmentedHeader`](../test/upstream/netconn/netconn_test.go), fix proposed in [MetaCubeX/mihomo#3311](https://github.com/MetaCubeX/mihomo/pull/3311).

`PingPong` passes on the whole network and always fails on the segmented one. The client reads the HTTP response header with a single `Read` and returns `io.EOF` when the end of the header is not in it. The header is under 200 bytes and nearly always arrives in one piece, so a test on loopback does not notice.

The small test runs the same exchange twice. Only the segment size differs:

| Segments | Result |
| --- | --- |
| whole | `pong` |
| 100 bytes | `io.EOF`, although the connection is healthy |

## Hard: a test that fails only sometimes

[`TestMihomoDeadlineRefresh`](../test/upstream/netconn/netconn_test.go) and [`TestMihomoDeadlineInsideRecord`](../test/upstream/netconn/netconn_test.go), not reported yet.

`ConcurrentMethods` fails in some runs only, which is easy to put down to a flaky test. It calls every method from many goroutines and then sets a deadline far in the future. When it fails, `Read` still reports a timeout.

The cause is a missing method. `deadline.Conn` has its own `SetReadDeadline`, but `SetDeadline` goes to the connection below it. When `SetReadDeadline` came first and expired, `SetDeadline` cannot undo it. In that order it fails every time:

```go
conn.SetReadDeadline(past)
conn.Read(buf)                // timeout, as it should be
conn.SetDeadline(time.Time{}) // no deadline any more
conn.Read(buf)                // still a timeout
```

Then ask what else the missing method breaks. mihomo puts `deadline.Conn` around encrypted connections because a timeout in the middle of a record loses the bytes read so far. `TestMihomoDeadlineInsideRecord` sends one Shadowsocks record in 8-byte segments, 10ms apart, and sets a deadline that ends after 55ms, between two of them. Then it reads again:

| Deadline set with | Second `Read` |
| --- | --- |
| `SetReadDeadline` | `hello` |
| `SetDeadline` | `message authentication failed`, and the connection is lost |

`nettest` finds the missing method. The exact moment comes from `wiretest`.

Before you report such a finding, look for a caller. We found no feature of mihomo that calls `SetDeadline` on this type, so the bug is real but we know of no configuration that triggers it.

## Running the tests

The bugs are open, so their tests are skipped by default. Set `TESTKIT_UPSTREAM_BUGS` to see them fail:

```sh
TESTKIT_UPSTREAM_BUGS=1 go -C test/upstream/netconn test -v -run 'TestZgrab2|TestBfe|TestMihomo' .
```

To see one check of `nettest` fail, name the network, the library and the check:

```sh
TESTKIT_UPSTREAM_BUGS=1 go -C test/upstream/netconn test -v -run 'TestNettest/segmented/mihomo-obfs/PingPong' .
```

Do not run all of `TestNettest` with the variable set. Several checks hang, and `nettest` stops each of them only after a minute.
