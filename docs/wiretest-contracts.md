# `wiretest` Three-Layer Architecture Sketch (`D1`–`D16`, `S1`–`S13`)

Dependency DAG (enforced by Go compiler):
`wiretest/explore` → `wiretest/wrap` → `wiretest` → `wiretest/internal/core`
Shared internal endpoint gate: `wiretest/internal/streamctl` (imported by `wiretest`, `wiretest/wrap`, `wiretest/explore`; no external imports).

## 1. Layer 0: `wiretest/internal/core` (`S1`–`S4`)

Zero policy, zero PRNG, zero IP routing, zero `StreamConfig`/`StreamFault`, zero `Fail`/`Stall`/`DropNext`, zero `explore`/`streamctl`, `internal/lock` only, Go 1.26, zero external dependencies.

### `S1`: `notify.go`
```go
func NotifyChan(ch *chan struct{})
func WaitDeadline(dl time.Time, stop, ch1, ch2, ch3 <-chan struct{}) bool
func WaitDeadline7(dl time.Time, ch1, ch2, ch3, ch4, ch5, ch6, ch7 <-chan struct{})
```

### `S2`: `heap.go` (caller-locked by `Net.mu`, `D13`)
```go
type Event[T any] struct {
    At   time.Time
    Seq  uint64
    Item T
}

type EventHeap[T any] struct { /* items []Event[T], seq uint64 */ }
func (h *EventHeap[T]) Push(at time.Time, item T) (seq uint64, preempted bool)
func (h *EventHeap[T]) Peek() (Event[T], bool)
func (h *EventHeap[T]) Pop() (Event[T], bool)
func (h *EventHeap[T]) Len() int
func (h *EventHeap[T]) Clear()
func (h *EventHeap[T]) DrainDue(now time.Time, fn func(Event[T]))

// Scheduler drives lazy virtual-clock timers for an external lock owner (Net.mu).
type Scheduler struct { /* mu *lock.Mutex, closed *bool, closedCh <-chan struct{}, ... */ }
func NewScheduler(
    mu *lock.Mutex,
    closed *bool,
    closedCh <-chan struct{},
    nextAt func() (time.Time, bool),
    onDueLocked func(now time.Time) (postUnlock func()),
) *Scheduler
func (s *Scheduler) EnsureStartedLocked(hasPending, preempted bool)
func (s *Scheduler) CloseLocked() // caller unlocks mu before calling Wait()
func (s *Scheduler) Wait()
```

### `S3`: `packet_queue.go` (caller-locked)
```go
type PacketQueue[T any] struct { /* buf []T, head, count, cap int */ }
func (q *PacketQueue[T]) Init(capacity int)
func (q *PacketQueue[T]) Len() int
func (q *PacketQueue[T]) Cap() int
func (q *PacketQueue[T]) SetCap(capacity int)
func (q *PacketQueue[T]) TryPush(item T, capLimit int) bool // drop-on-full (switch)
func (q *PacketQueue[T]) Push(item T) bool                  // uses q.cap (pair)
func (q *PacketQueue[T]) Pop() (T, bool)
func (q *PacketQueue[T]) Clear()
```

### `S4`: `pipe.go` (paired bidirectional `NewPipePair`, `D6`, `D7`, `D8`, `D13`)
```go
const DefaultPipeBufSize = 256 << 10 // 256 KiB (D6)

var ErrCanceled = errors.New("wiretest/core: canceled")

type LifeState uint8
const (
    LifeOpen LifeState = iota
    LifeClosed
    LifeDisconnected
)

type PipeStats struct {
    Ready    int
    Inflight int
}

type PipeDirSnapshot struct {
    Closed      bool
    ClosedCh    <-chan struct{}
    Deadline    time.Time
    Wake        <-chan struct{}
}

type PipeSnapshot struct {
    State    LifeState
    ClosedCh <-chan struct{}
    Read     PipeDirSnapshot
    Write    PipeDirSnapshot
}

// NewPipePair creates two paired endpoints sharing cross-half lock order 0 -> 1.
func NewPipePair(bufMax int, onBothClosed func()) (srv, cli *PipeEnd)

type PipeEnd struct { /* r, w *pipeHalf, localClosedCh */ }
func (e *PipeEnd) Read(p []byte, cancel <-chan struct{}) (int, error)
func (e *PipeEnd) AcquireWriter(cancel <-chan struct{}, dl time.Time) error
func (e *PipeEnd) ReleaseWriter()
func (e *PipeEnd) WaitWritable(wantLen int, cancel <-chan struct{}, dl time.Time) (reserved int, err error)
func (e *PipeEnd) CommitWrite(data []byte, deliverAt time.Time) (written int, err error)
func (e *PipeEnd) ReleaseWriteReservation()
func (e *PipeEnd) Close() error
func (e *PipeEnd) CloseRead() error
func (e *PipeEnd) CloseWriteAt(finAt time.Time) error
func (e *PipeEnd) AbortPeer(err error, afterInflight bool) error
func (e *PipeEnd) AbortLocal(err error) error
func (e *PipeEnd) SetWriteBlocked(fwd, rev bool) // freezes/rebases inflight across block transitions
func (e *PipeEnd) RebaseInflight(now time.Time)
func (e *PipeEnd) SetReadBufferSize(size int)
func (e *PipeEnd) SetDeadline(t time.Time) error
func (e *PipeEnd) SetReadDeadline(t time.Time) error
func (e *PipeEnd) SetWriteDeadline(t time.Time) error
func (e *PipeEnd) Stats() PipeStats // inbound {Ready, Inflight}
func (e *PipeEnd) Snapshot() PipeSnapshot
func (e *PipeEnd) HasExplicitClose() bool
```
Key invariants:
- Lock order: `Net.mu` → `pipeHalf[0].mu` → `pipeHalf[1].mu`. `onBothClosed` fires outside all locks.
- Single pool backpressure: `ready + inflight + dead + reserved <= bufMax` (`bufMax = math.MaxInt` when `size < 0`).
- Two-phase reserved write (`D8`): `WaitWritable` reserves `min(wantLen, avail)` bytes so `S6.3` policy runs outside `core.mu` exactly once per chunk; `CommitWrite` releases reservation and clamps `deliverAt >= lastDeliverAt`.
- Blocking-period rebase: on `SetWriteBlocked(true, ...)` or commit while `blocked == true`, each chunk stores `blockedDelay = max(0, deliverAt.Sub(now))` and `pendingBlock = true`; on unblock, `deliverAt = now + blockedDelay` (preserving FIFO with `lastDeliverAt`).
- `Read` checks `explicitClose` (`net.ErrClosed`), `localAbortErr`, then non-blocking `cancel` (`ErrCanceled`) before reading `ready`.
- `AbortLocal(err)` never closes peer `readClosedCh`, discards outbound `inflight` while preserving already-delivered peer `ready`, and explicit `Close()` supersedes `localAbortErr` with `net.ErrClosed`.
- `CloseWriteAt(finAt)` with non-zero `finAt` appends a `chunkFin` sentinel to `inflight` (draining data before `io.EOF` and rebasing across blocks).

## 2. Shared Endpoint Gate: `wiretest/internal/streamctl` (`D10`, `D13`)

Replaces global `streamctl.Resolve`, `dirFault`/`faultGate` duplication, and `explore`'s 450-line parallel `connGate`.
Strict lock order: `streamctl.Gate.mu` is never acquired under `Net.mu` or `core.mu` (`D13`).

```go
type GateState uint8
const (
    GateOpen GateState = iota
    GateClosed
    GateDisconnected
)

type DirSnapshot struct {
    Closed      bool
    ClosedCh    <-chan struct{}
    Failing     bool
    FailErr     error
    Stalled     bool
    PendingDrop uint8
    Deadline    time.Time
    Wake        <-chan struct{}
    CancelCh    <-chan struct{}
}

type Snapshot struct {
    Gate     GateState
    ClosedCh <-chan struct{}
    Read     DirSnapshot
    Write    DirSnapshot
}

type PreTransferFunc func(isRead bool, buf []byte, snap DirSnapshot) (handled bool, n int, err error)
type DropExecFunc func(isRead bool, action uint8, buf []byte) (n int, err error)

type Gate struct { /* mu lock.Mutex, read/write dirState, hooks, key */ }
func NewGate(key any, halfClose bool) *Gate
func (g *Gate) SetCallbacks(inspect func() Snapshot, onClose func(), onDisconnect func())
func (g *Gate) SetPreTransferHook(fn PreTransferFunc)
func (g *Gate) SetLifecycleHooks(onClosed, onDisconnected func())
func (g *Gate) Key() any
func (g *Gate) Fail(isRead bool, err error)       // notifies cancelCh & wake
func (g *Gate) Stall(isRead bool, on bool)        // notifies cancelCh & wake
func (g *Gate) ArmDrop(isRead bool, action uint8) (token uint64, consumed *atomic.Bool) // notifies cancelCh & wake
func (g *Gate) ClearDropIfToken(isRead bool, token uint64)
func (g *Gate) TakeDrop(isRead bool) (action uint8, consumed *atomic.Bool)
func (g *Gate) TakeOutboundDrop(expected uint8) bool
func (g *Gate) MarkClosed()
func (g *Gate) MarkReadClosed()
func (g *Gate) MarkWriteClosed()
func (g *Gate) MarkDisconnected() bool
func (g *Gate) NotifyDeadline(isRead bool)
func (g *Gate) AcquireDir(isRead bool, inspect func() (Snapshot, error)) (DirSnapshot, error)
func (g *Gate) ReleaseDir(isRead bool)
func (g *Gate) Inspect(base Snapshot) Snapshot
func (g *Gate) CancelCh(isRead bool) <-chan struct{}

// GC-safe weak.Pointer + runtime.AddCleanup registry (zero exported method pollution on public conn types).
func Register[T any](owner *T, g *Gate)
func Lookup(c net.Conn) (*Gate, bool)
func RegisterPacketPreflight[T any](owner *T, fn func(connected bool, isWriteTo bool, addr net.Addr) error)
func LookupPacketPreflight(pc net.PacketConn) (func(isWriteTo bool, addr net.Addr) error, bool)
```

Note on deviation from `D10` phrasing: `Register[T]`/`Lookup` uses Go 1.24+ `weak.Pointer` + `runtime.AddCleanup` (generation-tagged to prevent ABA reuse) instead of adding an exported method returning `*streamctl.Gate` on `*StreamConn`/`*wrap.Conn`, keeping public godoc and `surface_test.go` clean while still eliminating the single global `var Resolve func(...)` and init-order coupling.

## 3. Layer 1A: `wiretest` Switch Skeleton & Four Seams (`S5`–`S7`)

- `types.go`: `ErrDisconnected`, `Direction` (`DirBoth`, `DirInbound`, `DirOutbound`), `DropAction` (`DropNone`, `DropSilent`, `DropClose`, `DropReset`).
- `host.go` (`D11`, `D15`): `type hostID uint64`, `type hostAddrPort struct { host hostID; ap netip.AddrPort }`, `type Host struct { net *Net; id hostID; timeout time.Duration }`.
  - `(*Net).NewHost(addrs ...string) *Host` (bare IP defaults to `/32` or `/128`; panics on invalid/unspecified/overlapping non-loopback IP).
  - `(*Host).Addr() net.Addr`, `Addrs() []net.Addr`, `Prefixes() []netip.Prefix`, `WithTimeout(time.Duration) *Host`, `Timeout() time.Duration`.
  - `Dial`, `DialContext`, `Listen`, `MustListen`, `ListenPacket`, `MustListenPacket`.
  - `JoinGroup(netip.Addr) error`, `LeaveGroup(netip.Addr) error`.
  - `Isolate()`, `Rejoin()`, `Pause()`, `Resume()`, `Crash()` (`Crash` resets active conns, discards unsent partitioned queues, synchronously closes & unbinds host's listeners and UDP endpoints, no lingering `RefuseDials`; `Pause` freezes NIC bidirectionally while `WriteTo` stays non-blocking).
- `net.go` (`D14`, `D16`, `S6`):
  - Bounded accept backlog (`DefaultTCPBacklog = 128`, `StreamConfig.Backlog`). On handshake completion into backlog, draw fault/policy seed, run `S6.2` `OnHandshake` outside `Net.mu`, and return `cliConn` from `DialContext`. `ln.Close()` returns `ECONNREFUSED` for `SYN_PENDING` and sends `ECONNRESET` to established backlog conns.
  - `S6.1` Packet Policy Chain (two-phase): `type PacketPolicy interface { PreFanout(PacketInfo) (PacketAction, error); PostFanout(PacketInfo) (PacketAction, bool) }`, `AddPacketPolicy(PacketPolicy) func()`, `AddPacketHook(func(PacketInfo) PacketAction) func()`.
  - `S6.2` Connection Hook Chain: `type ConnHook struct { OnHandshake func(ConnInfo); OnAccept func(ConnInfo) }`, `Net.AddConnHook(ConnHook) func()`, `StreamListener.AddConnHook(ConnHook) func()`.
  - `S6.3` Stream Outbound Policy: `type ChunkPlan struct { Size int; DeliverAt time.Time; Disconnect bool; Reset bool }`, `type StreamOutboundPolicy interface { PlanChunk(now time.Time, chunk []byte) ChunkPlan }`, `type StreamLinkMeta struct { From, To, DialedFrom netip.AddrPort; Seed uint64; IsClientToServer bool }`, `Net.SetStreamPolicyFactory(func(StreamLinkMeta) StreamOutboundPolicy)`.
  - `S6.4` Observer: `TraceKind`, comparable `TraceEvent` (with monotonic `Seq` assigned under `Net.mu`), `type Observer interface { OnEvent(ev TraceEvent, payload []byte) }`, `Net.AddObserver(Observer) func()`. Dispatched in batch after `Net.mu.Unlock()`; zero alloc when no observers.
  - `Net.ForEachActiveStream(func(*StreamConn))` (generic walk for Layer 1B live updates).
  - Removed (`D9`): standalone `NewStreamListener`, `StreamListener.Faults()`, `StreamConn.Fault()`, `StreamConn.SetFault()`, `Net.Dialer`.
- `pipe.go`: `NewPipePair`, `NewPipeListener`, `PipeListener`, `StreamConn` (with `CutAfterBytes(dir Direction, n int64, reset bool)`, `SetMaxSegment(n int)`, `SetKeepAlive`, `SetKeepAlivePeriod`, `SetKeepAliveConfig`, `Fail`, `Stall`, `DropNext`, `Reset`, `SetLinger`, `SetReadBufferSize`, `CloseRead`, `CloseWrite`).
- `packet.go`: `PacketConn`, `NewPacketPair`, `NewPacketPairWithAddrs` over `core.PacketQueue`.

## 4. Layer 1B: Default Policies & Observability (`S8`–`S9`, outside verification hashes)

- `policy.go`: flat `StreamConfig` (adds `Backlog int`, `BlackholeTimeout time.Duration`, `HealReset bool`; `ReadBufferSize: -1` escape hatch), flat `PacketConfig` (adds `BurstLoss GilbertElliottConfig`), independent per-fault `rand.PCG` streams using pure `Uint64()` sampling, live `ReadBufferSize` update via `ForEachActiveStream`, blackhole `ETIMEDOUT` (tracking `lastUnackedWriteSeq`/`lastUnackedWriteAt`) + `HealReset` scheduled on `Net`'s `core.EventHeap`.
- `trace.go`: `TraceBuffer` ring buffer implementing `Observer`, `Net.ConnInfo(net.Conn) (ConnInfo, bool)`.
- `wiretest/pcapng`: optional pure-stdlib `.pcapng` exporter consuming `Observer`.
- Protocol server cleanup: rename `Conn` → `PacketConn` on `ntptest.Server`, `radiustest.Server`, `snmptest.Agent`, `snmptest.TrapReceiver`.

## 5. Layer 2: `wiretest/wrap` & `wiretest/explore` (`S11`–`S12`)

- `wiretest/wrap`: `StreamFault`, `PacketFault`, `Conn`, `Listener`, `PacketConn`, `WrapConn`, `WrapListener`, `WrapPacketConn` (uses `wiretest` + `wiretest/internal/streamctl`).
- `wiretest/explore`: owns `FaultControl` (without `Fault()`/`SetFault()`), replaces 450-line `connGate` with `streamctl.Lookup` + `PreTransferHook` + `LifecycleHooks`, uses `AddPacketPolicy` + `AddConnHook`, delegates plain `net.Conn` to `wrap.WrapConn`, uses `CutAfterBytes`.

## 6. Three-Layer Formal Verification (`S13`)

1. Core TLA+ (`wiretest-synchronization` core models over `wiretest/internal/core/*.go`): `PipePair`, `EventHeap`/`Scheduler`, `PacketQueue`.
2. Switch TLA+ (`WiretestSwitch.tla`, `WiretestDialQueue.tla`, `StreamctlGate.tla`) + FizzBee MBT (`wiretest-fizzbee-mbt`) over `wiretest/net.go` & `wiretest/internal/streamctl/gate.go`.
3. Wrapper Teardown TLA+ (`WiretestFaultTeardown.tla`) over `wiretest/wrap/conn.go`.
4. `waitfor-notification` digests updated for `ntptest`/`radiustest`/`snmptest` `PacketConn` field rename.
