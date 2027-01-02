package uhaha_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/gomodule/redigo/redis"
	"github.com/hashicorp/raft"
	"github.com/tidwall/uhaha"
)

// uhahaTransportMarker is the fixed wire preamble written by uhaha's
// transportStream.Dial and matched by transportInit on the shared server socket.
const uhahaTransportMarker = "8e35747e37d192d9a819021ba2a02909"

type kvData struct {
	Items map[string]string `json:"items"`
}

func TestUhahaHelperProcess(t *testing.T) {
	if os.Getenv("UHAHA_HELPER") != "1" {
		return
	}

	// Reset os.Args so uhaha's confInit executes UseJSONSnapshots setup with
	// default Flag.Custom == false (avoiding Go test flags).
	os.Args = []string{"antlion-uhaha-test"}

	var conf uhaha.Config
	conf.Name = "antlion-uhaha-test"
	conf.Version = "0.14.4"
	conf.NodeID = os.Getenv("UHAHA_NODE_ID")
	conf.Addr = os.Getenv("UHAHA_ADDR")
	conf.DataDir = os.Getenv("UHAHA_DIR")
	conf.LocalTime = true
	conf.LogLevel = "info"
	conf.LogOutput = os.Stderr
	conf.TickDelay = 25 * time.Millisecond
	conf.OpenReads = os.Getenv("UHAHA_OPEN_READS") == "1"
	if os.Getenv("UHAHA_BACKEND") == "memory" {
		conf.Backend = uhaha.Memory
	}
	// Otherwise leave conf.Backend at its zero value (uhaha.LevelDB) and
	// conf.NoSync at false (defaults).
	conf.InitialData = &kvData{Items: map[string]string{}}
	conf.UseJSONSnapshots = true
	conf.ServerReady = func(addr, _ string, _ *tls.Config) {
		fmt.Fprintf(os.Stdout, "UHAHA_READY=%s\n", addr)
	}

	conf.AddWriteCommand("set", func(m uhaha.Machine, args []string) (any, error) {
		if len(args) != 3 {
			return nil, uhaha.ErrWrongNumArgs
		}
		d := m.Data().(*kvData)
		if d.Items == nil {
			d.Items = map[string]string{}
		}
		d.Items[args[1]] = args[2]
		return "OK", nil
	})
	conf.AddReadCommand("get", func(m uhaha.Machine, args []string) (any, error) {
		if len(args) != 2 {
			return nil, uhaha.ErrWrongNumArgs
		}
		d := m.Data().(*kvData)
		return d.Items[args[1]], nil
	})
	conf.AddIntermediateCommand("rawinfo", func(m uhaha.Machine, _ []string) (any, error) {
		var info uhaha.RawMachineInfo
		uhaha.ReadRawMachineInfo(m, &info)
		return fmt.Sprintf("%d:%d", info.TS, info.Seed), nil
	})

	uhaha.Main(conf)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type uhahaProc struct {
	cmd      *exec.Cmd
	addr     string
	stderr   *syncBuffer
	done     chan error
	stopOnce sync.Once
}

func startUhahaProc(t testing.TB, nodeID, addr, dir, backend string, openReads bool) *uhahaProc {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestUhahaHelperProcess$")
	cmd.Env = append(os.Environ(),
		"UHAHA_HELPER=1",
		"UHAHA_NODE_ID="+nodeID,
		"UHAHA_ADDR="+addr,
		"UHAHA_DIR="+dir,
		"UHAHA_BACKEND="+backend,
		"UHAHA_OPEN_READS="+boolEnv(openReads),
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderr syncBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start uhaha helper: %v", err)
	}

	readyCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			if rest, ok := strings.CutPrefix(line, "UHAHA_READY="); ok {
				select {
				case readyCh <- rest:
				default:
				}
			}
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	select {
	case readyAddr := <-readyCh:
		p := &uhahaProc{cmd: cmd, addr: readyAddr, stderr: &stderr, done: done}
		if err := waitRedisReady(readyAddr, 5*time.Second); err != nil {
			p.stop()
			t.Fatalf("uhaha helper %s did not serve Redis PING (%v):\n%s", readyAddr, err, stderr.String())
		}
		return p
	case err := <-done:
		t.Fatalf("uhaha helper exited before ready (%v):\n%s", err, stderr.String())
		return nil
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("timed out waiting for uhaha helper ready:\n%s", stderr.String())
		return nil
	}
}

func (p *uhahaProc) stop() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	p.stopOnce.Do(func() {
		_ = p.cmd.Process.Kill()
		<-p.done
	})
}

func waitRedisReady(addr string, timeout time.Duration) error {
	dl := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(dl) {
		conn, err := uhaha.RedisDial(addr, "", nil)
		if err != nil {
			lastErr = err
			time.Sleep(15 * time.Millisecond)
			continue
		}
		_, err = conn.Do("PING")
		_ = conn.Close()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(15 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("timed out waiting for PING")
	}
	return lastErr
}

func boolEnv(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

type uhahaStreamLayer struct {
	host *wiretest.Host
	ln   net.Listener
}

func (s *uhahaStreamLayer) Accept() (net.Conn, error) { return s.ln.Accept() }
func (s *uhahaStreamLayer) Close() error              { return s.ln.Close() }
func (s *uhahaStreamLayer) Addr() net.Addr            { return s.ln.Addr() }
func (s *uhahaStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx := context.Background()
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	conn, err := s.host.DialContext(ctx, "tcp", string(address))
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write([]byte(uhahaTransportMarker)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// bridgeToTarget exposes a wiretest listener whose accepted connections are
// forwarded bidirectionally to the current real TCP target address.
func bridgeToTarget(x *explore.T, host *wiretest.Host, proxyAddr string, target *atomic.Pointer[string]) {
	ln, err := host.Listen("tcp", proxyAddr)
	if err != nil {
		x.Fatalf("bridge listen %s: %v", proxyAddr, err)
	}
	x.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			src, err := ln.Accept()
			if err != nil {
				return
			}
			dstAddr := target.Load()
			if dstAddr == nil || *dstAddr == "" {
				_ = src.Close()
				continue
			}
			dst, err := net.DialTimeout("tcp", *dstAddr, time.Second)
			if err != nil {
				_ = src.Close()
				continue
			}
			go func() {
				_, _ = io.Copy(dst, src)
				_ = dst.Close()
				_ = src.Close()
			}()
			go func() {
				_, _ = io.Copy(src, dst)
				_ = src.Close()
				_ = dst.Close()
			}()
		}
	}()
}

func waitLeader(addr string, timeout time.Duration) (string, error) {
	dl := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(dl) {
		conn, err := uhaha.RedisDial(addr, "", nil)
		if err != nil {
			lastErr = err
			time.Sleep(25 * time.Millisecond)
			continue
		}
		leader, err := redis.String(conn.Do("RAFT", "LEADER"))
		_ = conn.Close()
		if err == nil && leader != "" {
			return leader, nil
		}
		lastErr = err
		time.Sleep(25 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("leader address remained empty")
	}
	return "", lastErr
}

func readStableJSON(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// tidwall/uhaha Config.Backend GoDoc (uhaha.go:336-339):
// "LevelDB is an on-disk LSM (LSM log-structured merge-tree) database. This
// format is optimized for fast sequential writes, which is ideal for most
// Raft implementations. This is the default format used by Uhaha."
//
// In storeInit (uhaha.go:955-956, 980-985, v0.14.4), uhaha computes
// existingStableStore := detectStableStore(dir, log) and never inspects it.
// On first boot with default Backend: LevelDB (and default NoSync: false),
// uhaha persists Raft's CurrentTerm, LastVoteTerm, and LastVoteCand in
// <dir>/store/stable.json. On restart, existingLogStore == "leveldb" switches
// sstore to the LevelDB instance (which has never stored Raft's stable keys),
// wiping CurrentTerm/LastVoteTerm/LastVoteCand to 0/0/"" and allowing the
// restarted node to grant a conflicting second RequestVote in the same term.
//
// Pinned plan: node:restart@1=restart-isolated
func TestUhahaLevelDBRestartLosesTermVote(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in tidwall/uhaha v0.14.4 (https://github.com/tidwall/uhaha/issues/21): default LevelDB restart drops stable.json, wiping CurrentTerm/LastVoteTerm/LastVoteCand and allowing a conflicting second RequestVote in the same Raft term")
	}

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "node:restart", At: 1, Action: "restart-isolated"}), func(x *explore.T) {
		dir := t.TempDir()
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		const proxyAddr = "10.0.1.1:11001"
		host1 := vnet.NewHost("10.0.1.1")
		var target atomic.Pointer[string]
		bridgeToTarget(x, host1, proxyAddr, &target)

		makePeer := func(ip string) (*wiretest.Host, *raft.NetworkTransport) {
			h := vnet.NewHost(ip)
			ln, err := h.Listen("tcp", ip+":11001")
			if err != nil {
				x.Fatalf("peer listen %s: %v", ip, err)
			}
			tr := raft.NewNetworkTransport(&uhahaStreamLayer{host: h, ln: ln}, 4, 500*time.Millisecond, io.Discard)
			x.Cleanup(func() { _ = tr.Close() })
			return h, tr
		}

		host2, trans2 := makePeer("10.0.1.2")
		host3, trans3 := makePeer("10.0.1.3")

		// First boot with default Backend (LevelDB) and default NoSync=false.
		proc := startUhahaProc(t, "1", "127.0.0.1:0", dir, "", false)
		x.Cleanup(func() { proc.stop() })
		addr := proc.addr
		target.Store(&addr)

		if _, err := waitLeader(proc.addr, 5*time.Second); err != nil {
			x.Fatalf("wait leader: %v\nstderr:\n%s", err, proc.stderr.String())
		}

		// Step node 1 down to Follower in a 3-node configuration so it accepts
		// real RequestVote RPCs from Candidates 2 and 3.
		cfgBytes := raft.EncodeConfiguration(raft.Configuration{
			Servers: []raft.Server{
				{ID: "1", Address: proxyAddr},
				{ID: "2", Address: "10.0.1.2:11001"},
				{ID: "3", Address: "10.0.1.3:11001"},
			},
		})
		initSnap := buildJSONSnapshot(t, 1, 1, 1, "seed")
		var snapResp raft.InstallSnapshotResponse
		if err := trans2.InstallSnapshot("1", proxyAddr, &raft.InstallSnapshotRequest{
			RPCHeader:          raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("2"), Addr: []byte("10.0.1.2:11001")},
			SnapshotVersion:    raft.SnapshotVersionMax,
			Term:               5,
			Leader:             []byte("2"),
			LastLogIndex:       5,
			LastLogTerm:        5,
			Configuration:      cfgBytes,
			ConfigurationIndex: 1,
			Size:               int64(len(initSnap)),
		}, &snapResp, bytes.NewReader(initSnap)); err != nil {
			x.Fatalf("InstallSnapshot setup: %v\nstderr:\n%s", err, proc.stderr.String())
		}

		const targetTerm uint64 = 10
		var respA raft.RequestVoteResponse
		if err := trans2.RequestVote("1", proxyAddr, &raft.RequestVoteRequest{
			RPCHeader:    raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("2"), Addr: []byte("10.0.1.2:11001")},
			Term:         targetTerm,
			Candidate:    []byte("2"),
			LastLogIndex: 10,
			LastLogTerm:  5,
		}, &respA); err != nil {
			x.Fatalf("RequestVote A: %v", err)
		}
		if !respA.Granted {
			x.Fatalf("expected vote for Candidate 2 in term %d to be granted, got %+v", targetTerm, respA)
		}

		var respBPre raft.RequestVoteResponse
		if err := trans3.RequestVote("1", proxyAddr, &raft.RequestVoteRequest{
			RPCHeader:    raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("3"), Addr: []byte("10.0.1.3:11001")},
			Term:         targetTerm,
			Candidate:    []byte("3"),
			LastLogIndex: 10,
			LastLogTerm:  5,
		}, &respBPre); err != nil {
			x.Fatalf("RequestVote B pre-restart: %v", err)
		}
		if respBPre.Granted {
			x.Fatalf("unexpected conflicting vote before restart")
		}

		stablePath := filepath.Join(dir, "antlion-uhaha-test", "1", "store", "stable.json")
		stableBefore, err := readStableJSON(stablePath)
		if err != nil {
			x.Fatalf("expected stable.json after first boot: %v", err)
		}
		t.Logf("BEFORE restart stable.json=%v", stableBefore)

		if x.Point("node:restart", "restart-isolated") == "restart-isolated" {
			vnet.PartitionHalves(
				[]net.Addr{host1.Addr()},
				[]net.Addr{host2.Addr(), host3.Addr()},
			)
			proc.stop()
			restarted := startUhahaProc(t, "1", "127.0.0.1:0", dir, "", false)
			x.Cleanup(func() { restarted.stop() })
			proc = restarted
			newAddr := restarted.addr
			target.Store(&newAddr)
			vnet.HealAll()
		}

		_, trans3Post := makePeer("10.0.1.33")
		var respBPost raft.RequestVoteResponse
		if err := trans3Post.RequestVote("1", proxyAddr, &raft.RequestVoteRequest{
			RPCHeader:    raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("3"), Addr: []byte("10.0.1.3:11001")},
			Term:         targetTerm,
			Candidate:    []byte("3"),
			LastLogIndex: 10,
			LastLogTerm:  5,
		}, &respBPost); err != nil {
			x.Fatalf("RequestVote B post-restart: %v\nstderr:\n%s", err, proc.stderr.String())
		}
		if respBPost.Granted {
			x.Errorf("RAFT ELECTION SAFETY VIOLATED: restarted default-LevelDB node voted for both Candidate 2 and Candidate 3 in Term %d (stderr contains %q)",
				targetTerm, extractStoreLine(proc.stderr.String()))
		}
	}, explore.WithRealTime())
}

func extractStoreLine(stderr string) string {
	for line := range strings.SplitSeq(stderr, "\n") {
		if strings.Contains(line, "using store:") {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

func buildJSONSnapshot(t testing.TB, start, ts, seed int64, val string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	var head [32]byte
	copy(head[:], "SNAP0001")
	binary.LittleEndian.PutUint64(head[8:], uint64(start))
	binary.LittleEndian.PutUint64(head[16:], uint64(ts))
	binary.LittleEndian.PutUint64(head[24:], uint64(seed))
	if _, err := gw.Write(head[:]); err != nil {
		t.Fatalf("write snap head: %v", err)
	}
	payload, err := json.Marshal(kvData{Items: map[string]string{"k": val}})
	if err != nil {
		t.Fatalf("marshal snap body: %v", err)
	}
	if _, err := gw.Write(payload); err != nil {
		t.Fatalf("write snap body: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	return buf.Bytes()
}

// tidwall/uhaha machine.mu invariant (uhaha.go:2216-2230):
// "mu sync.RWMutex // protect all things in group" covering start, ts, seed,
// and data. ReadRawMachineInfo (uhaha.go:2481) acquires m.mu.RLock(), as do
// execOpenRead (uhaha.go:3499) and cmdMACHINE (via Now()).
//
// In (*machine).Restore (uhaha.go:2044-2069, v0.14.4), m.start, m.ts, m.seed,
// and m.data are mutated without holding m.mu.Lock(), racing with concurrent
// readers during InstallSnapshot under both OpenReads=true and default
// OpenReads=false (via ReadRawMachineInfo).
//
// Pinned plan: snapshot:install@1=concurrent-reads
func TestUhahaRestoreDataRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in tidwall/uhaha v0.14.4 (https://github.com/tidwall/uhaha/issues/22): (*machine).Restore mutates m.start/m.ts/m.seed/m.data without m.mu.Lock(), causing a data race during InstallSnapshot")
	}

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "snapshot:install", At: 1, Action: "concurrent-reads"}), func(x *explore.T) {
		dir := t.TempDir()
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		const proxyAddr = "10.0.1.1:11001"
		host1 := vnet.NewHost("10.0.1.1")
		var target atomic.Pointer[string]
		bridgeToTarget(x, host1, proxyAddr, &target)

		proc := startUhahaProc(t, "1", "127.0.0.1:0", dir, "memory", true)
		addr := proc.addr
		target.Store(&addr)

		if _, err := waitLeader(proc.addr, 5*time.Second); err != nil {
			proc.stop()
			x.Fatalf("wait leader: %v\nstderr:\n%s", err, proc.stderr.String())
		}
		// Seed a key and wait for logLoaded so OpenReads serves GET locally.
		conn, err := uhaha.RedisDial(proc.addr, "", nil)
		if err != nil {
			proc.stop()
			x.Fatalf("redis dial: %v", err)
		}
		if _, err := conn.Do("SET", "k", "seed"); err != nil {
			_ = conn.Close()
			proc.stop()
			x.Fatalf("seed SET: %v", err)
		}
		_ = conn.Close()

		h := vnet.NewHost("10.0.1.2")
		ln, err := h.Listen("tcp", "10.0.1.2:11001")
		if err != nil {
			proc.stop()
			x.Fatalf("leader listen: %v", err)
		}
		trans := raft.NewNetworkTransport(&uhahaStreamLayer{host: h, ln: ln}, 4, 500*time.Millisecond, io.Discard)
		x.Cleanup(func() { _ = trans.Close() })

		cfgBytes := raft.EncodeConfiguration(raft.Configuration{
			Servers: []raft.Server{
				{ID: "1", Address: proxyAddr},
				{ID: "2", Address: "10.0.1.2:11001"},
			},
		})

		stop := make(chan struct{})
		var rwg sync.WaitGroup
		if x.Point("snapshot:install", "concurrent-reads") == "concurrent-reads" {
			for range 4 {
				rwg.Go(func() {
					c, err := uhaha.RedisDial(proc.addr, "", nil)
					if err != nil {
						return
					}
					defer c.Close()
					for {
						select {
						case <-stop:
							return
						default:
						}
						_, _ = c.Do("GET", "k")
						_, _ = c.Do("MACHINE")
						_, _ = c.Do("RAWINFO")
					}
				})
			}
		}

		for i := range 25 {
			snap := buildJSONSnapshot(t, 1000+int64(i), 2000+int64(i), 3000+int64(i), fmt.Sprintf("v%d", i))
			var resp raft.InstallSnapshotResponse
			req := &raft.InstallSnapshotRequest{
				RPCHeader:          raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("2"), Addr: []byte("10.0.1.2:11001")},
				SnapshotVersion:    raft.SnapshotVersionMax,
				Term:               10,
				Leader:             []byte("2"),
				LastLogIndex:       uint64(1000 + i*100),
				LastLogTerm:        10,
				Configuration:      cfgBytes,
				ConfigurationIndex: 1,
				Size:               int64(len(snap)),
			}
			if err := trans.InstallSnapshot("1", proxyAddr, req, &resp, bytes.NewReader(snap)); err != nil {
				close(stop)
				rwg.Wait()
				proc.stop()
				x.Fatalf("InstallSnapshot %d failed: %v\nstderr:\n%s", i, err, proc.stderr.String())
			}
		}

		close(stop)
		rwg.Wait()
		proc.stop()

		stderr := proc.stderr.String()
		if idx := strings.Index(stderr, "WARNING: DATA RACE"); idx >= 0 {
			snippet := stderr[idx:]
			if len(snippet) > 2000 {
				snippet = snippet[:2000] + "\n..."
			}
			x.Errorf("DATA RACE detected in uhaha (*machine).Restore during InstallSnapshot:\n%s", snippet)
		}
	}, explore.WithRealTime())
}
