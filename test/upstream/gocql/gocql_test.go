package gocql_test

import (
	"bytes"
	"context"
	"net"
	"os"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/apache/cassandra-gocql-driver/v2"
)

// Apache Cassandra Native Protocol v5 (Section 4.2.5.2, "Rows"):
// RESULT/Rows may carry Metadata_changed (0x0008) with a new_metadata_id after
// schema changes, and UNPREPARED (0x2500) after prepared-statement cache
// eviction or node restart.
//
// In cassandra-gocql-driver/v2 v2.2.0 (conn.go:1713-1737),
// executeQueryWithMetrics reads oldInflight.preparedStatment.id without
// waiting on oldInflight.done or checking preparedStatment != nil. When
// UNPREPARED evicts and re-inserts a fresh in-flight PREPARE entry, it races
// with conn.go:1536 and panics with a nil pointer dereference at conn.go:1723.
func TestGocqlMetadataChangedPanicAndRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in apache/cassandra-gocql-driver v2.2.0 (to be reported): Metadata_changed races with in-flight re-prepare on UNPREPARED and panics with nil pointer dereference")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	ln := vnet.MustListen("tcp", "10.0.1.1:9042")
	defer ln.Close()

	id1 := []byte{1, 2, 3, 4}
	otherID := []byte{9, 9, 9, 9}
	meta1 := []byte{0xaa, 0xaa}
	meta2 := []byte{0xbb, 0xbb}
	meta3 := []byte{0xcc, 0xcc}

	var (
		execCount      atomic.Int32
		prepareCount   atomic.Int32
		q1Arrived      = make(chan struct{})
		releaseQ1      = make(chan struct{})
		reprepArrived  = make(chan struct{})
		releaseReprep  = make(chan struct{})
		shutdownServer = make(chan struct{})
	)
	defer close(shutdownServer)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var wmu sync.Mutex
				modern := false
				for {
					op, stream, body, err := readV5Frame(c, modern)
					if err != nil {
						return
					}
					switch op {
					case opOptions:
						resp := appendStringMultiMap(nil, map[string][]string{
							"PROTOCOL_VERSIONS": {"5/v5"},
						})
						_ = writeV5Frame(c, &wmu, modern, opSupported, stream, resp)
					case opStartup:
						_ = writeV5Frame(c, &wmu, false, opReady, stream, nil)
						modern = true
					case opRegister:
						_ = writeV5Frame(c, &wmu, modern, opReady, stream, nil)
					case opQuery:
						_ = writeV5Frame(c, &wmu, modern, opResult, stream, systemLocalRows())
					case opPrepare:
						if !bytes.Contains(body, []byte("SELECT v FROM ks.t")) {
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, preparedResult(otherID, meta1))
							continue
						}
						if prepareCount.Add(1) == 1 {
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, preparedResult(id1, meta1))
						} else {
							close(reprepArrived)
							select {
							case <-releaseReprep:
							case <-shutdownServer:
								return
							}
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, preparedResult(id1, meta2))
						}
					case opExecute:
						if !bytes.Contains(body, id1) {
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, rowsResult(0, nil))
							continue
						}
						n := execCount.Add(1)
						switch n {
						case 1:
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, rowsResult(1, nil))
						case 2:
							// Hold Query 1's Metadata_changed reply until re-prepare is in flight.
							close(q1Arrived)
							go func(s int16) {
								select {
								case <-releaseQ1:
								case <-shutdownServer:
									return
								}
								_ = writeV5Frame(c, &wmu, modern, opResult, s, rowsResult(2, meta3))
							}(stream)
						case 3:
							// Query 2 gets UNPREPARED, evicting the cache entry and starting a new PREPARE.
							_ = writeV5Frame(c, &wmu, modern, opError, stream, unpreparedError(id1))
						default:
							_ = writeV5Frame(c, &wmu, modern, opResult, stream, rowsResult(n, nil))
						}
					}
				}
			}(conn)
		}
	}()

	cliHost := vnet.NewHost("10.0.0.10")
	cluster := gocql.NewCluster("10.0.1.1")
	cluster.Port = 9042
	cluster.ProtoVersion = 5
	cluster.DisableInitialHostLookup = true
	cluster.NumConns = 1
	cluster.Timeout = 5 * time.Second
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Dialer = hostDialer{host: cliHost}

	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	const stmt = "SELECT v FROM ks.t"

	// 1. Warm up prepared statement cache.
	var v int
	if err := session.Query(stmt).Scan(&v); err != nil {
		t.Fatalf("warmup failed: %v", err)
	}

	// 2. Start Query 1; server holds its Metadata_changed response.
	q1Done := make(chan error, 1)
	go func() {
		var out int
		q1Done <- session.Query(stmt).Scan(&out)
	}()
	<-q1Arrived

	// 3. Start Query 2; UNPREPARED evicts the entry and starts an in-flight PREPARE.
	q2Done := make(chan error, 1)
	go func() {
		var out int
		q2Done <- session.Query(stmt).Scan(&out)
	}()
	select {
	case <-reprepArrived:
	case err := <-q2Done:
		t.Fatalf("q2 finished before re-prepare: %v", err)
	case err := <-q1Done:
		t.Fatalf("q1 finished before re-prepare: %v", err)
	}

	// 4. Release Query 1's Metadata_changed response while re-prepare is in flight.
	close(releaseQ1)
	if err := <-q1Done; err != nil {
		t.Fatalf("q1 failed: %v", err)
	}

	close(releaseReprep)
	if err := <-q2Done; err != nil {
		t.Fatalf("q2 failed: %v", err)
	}
}

type noopBatchObserver struct{}

func (noopBatchObserver) ObserveBatch(context.Context, gocql.ObservedBatch) {}

func startV4BatchNode(t *testing.T, ln net.Listener, onPrepare, onBatch func(net.Conn)) {
	t.Helper()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var wmu sync.Mutex
				for {
					op, stream, _, err := readV4Frame(c)
					if err != nil {
						return
					}
					switch op {
					case opOptions:
						resp := appendStringMultiMap(nil, map[string][]string{
							"PROTOCOL_VERSIONS": {"4/v4"},
						})
						_ = writeV4Frame(c, &wmu, opSupported, stream, resp)
					case opStartup, opRegister:
						_ = writeV4Frame(c, &wmu, opReady, stream, nil)
					case opQuery:
						_ = writeV4Frame(c, &wmu, opResult, stream, systemLocalRows())
					case opPrepare:
						if onPrepare != nil {
							onPrepare(c)
						}
						_ = writeV4Frame(c, &wmu, opResult, stream, preparedInsert())
					case opBatch:
						if onBatch != nil {
							onBatch(c)
						}
						_ = writeV4Frame(c, &wmu, opResult, stream, appendInt(nil, resultKindVoid))
					}
				}
			}(conn)
		}
	}()
}

// Plain fault (data race in allowed public API usage):
// SpeculativeExecutionPolicy runs concurrent attempts for an idempotent Batch.
// In cassandra-gocql-driver/v2 v2.2.0 (conn.go:1886-1905,
// query_executor.go:852-864), internalBatch.{entryKeyspaces,entryTables,
// entryPrepared} are shared across attempts with no synchronization, producing
// 5 data races and corrupting BatchObserver.ObserveBatch metadata.
func TestGocqlBatchObserverSpeculativeRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in apache/cassandra-gocql-driver v2.2.0 (to be reported): speculative execution of idempotent Batch races on internalBatch.{entryKeyspaces,entryTables,entryPrepared} with BatchObserver")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	defer vnet.ReleaseAll()

	ln1 := vnet.MustListen("tcp", "10.0.1.1:9042")
	defer ln1.Close()
	ln2 := vnet.MustListen("tcp", "10.0.1.2:9042")
	defer ln2.Close()

	var (
		batchSeen   atomic.Int32
		holdMu      sync.Mutex
		heldSrvAddr net.Addr
		heldCliAddr net.Addr
		released    bool
	)
	onBatch := func(c net.Conn) {
		if batchSeen.Add(1) == 1 {
			// Hold the first node's response on the virtual wire past
			// SpeculativeExecution.TimeoutDelay so gocql speculates to node 2.
			holdMu.Lock()
			heldSrvAddr = c.LocalAddr()
			heldCliAddr = c.RemoteAddr()
			vnet.Hold(heldSrvAddr, heldCliAddr)
			holdMu.Unlock()
		}
	}
	onPrepare := func(net.Conn) {
		// Release the first node's held BATCH reply once attempt 2 prepares so
		// attempt 1's recordAttempt overlaps with attempt 2's writes.
		if batchSeen.Load() > 0 {
			holdMu.Lock()
			if !released && heldSrvAddr != nil && heldCliAddr != nil {
				released = true
				vnet.Release(heldSrvAddr, heldCliAddr)
			}
			holdMu.Unlock()
		}
	}

	startV4BatchNode(t, ln1, onPrepare, onBatch)
	startV4BatchNode(t, ln2, onPrepare, onBatch)

	cliHost := vnet.NewHost("10.0.0.10")
	cluster := gocql.NewCluster("10.0.1.1", "10.0.1.2")
	cluster.Port = 9042
	cluster.ProtoVersion = 4
	cluster.DisableInitialHostLookup = true
	cluster.NumConns = 1
	cluster.Timeout = 5 * time.Second
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Dialer = hostDialer{host: cliHost}

	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	batch := session.Batch(gocql.LoggedBatch)
	batch.Query("INSERT INTO ks.t (id) VALUES (?)", 42)
	batch.Entries[0].Idempotent = true
	batch.Observer(noopBatchObserver{})
	batch.SpeculativeExecutionPolicy(&gocql.SimpleSpeculativeExecution{
		NumAttempts:  1,
		TimeoutDelay: 20 * time.Millisecond,
	})

	if err := batch.Exec(); err != nil {
		t.Fatalf("batch exec failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
}

// Plain fault (permanent deadlock on Session.Close):
// CQL Native Protocol v4/v5 Section 4.1.6 defines OPTIONS/ERROR responses on
// the control connection, which trigger controlConn.reconnect().
//
// In cassandra-gocql-driver/v2 v2.2.0 (session.go:576-582,
// host_source.go:962-974, control.go:368,622, metadata.go:937), Session.Close
// stops schemaRefresher before calling control.close(). When a reconnecting
// control connection reaches refreshSchemaMetadata() after schemaRefresher has
// stopped, refreshNow() returns a channel nobody will ever close, deadlocking
// both heartBeat() and Session.Close() permanently.
func TestGocqlSessionCloseSchemaRefresherDeadlock(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in apache/cassandra-gocql-driver v2.2.0 (to be reported): Session.Close deadlocks when controlConn.reconnect calls refreshSchemaMetadata after schemaRefresher.stop")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	defer vnet.ReleaseAll()

	ln := vnet.MustListen("tcp", "10.0.1.1:9042")
	defer ln.Close()

	var (
		regCount        atomic.Int32
		sessionReady    atomic.Bool
		inReconnect     = make(chan struct{})
		inReconnectOnce sync.Once
		holdMu          sync.Mutex
		heldSrvAddr     net.Addr
		heldCliAddr     net.Addr
	)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var wmu sync.Mutex
				started := false
				for {
					op, stream, body, err := readV4Frame(c)
					if err != nil {
						return
					}
					switch op {
					case opOptions:
						if started && sessionReady.Load() {
							// Trigger controlConn.heartBeat() -> c.reconnect().
							var eb []byte
							eb = appendInt(eb, errCodeServer)
							eb = appendString(eb, "heartbeat error")
							_ = writeV4Frame(c, &wmu, opError, stream, eb)
							continue
						}
						resp := appendStringMultiMap(nil, map[string][]string{
							"PROTOCOL_VERSIONS": {"4/v4"},
						})
						_ = writeV4Frame(c, &wmu, opSupported, stream, resp)
					case opStartup:
						started = true
						_ = writeV4Frame(c, &wmu, opReady, stream, nil)
					case opRegister:
						if regCount.Add(1) == 2 {
							// Hold the REGISTER reply on the virtual wire so
							// Session.Close stops schemaRefresher before
							// setupConn calls refreshSchemaMetadata.
							holdMu.Lock()
							heldSrvAddr = c.LocalAddr()
							heldCliAddr = c.RemoteAddr()
							vnet.Hold(heldSrvAddr, heldCliAddr)
							holdMu.Unlock()
							inReconnectOnce.Do(func() { close(inReconnect) })
						}
						_ = writeV4Frame(c, &wmu, opReady, stream, nil)
					case opPrepare:
						var pb []byte
						pb = appendInt(pb, resultKindPrepared)
						pb = appendShort(pb, 4)
						pb = append(pb, 1, 2, 3, 4)
						pb = appendInt(pb, 0)
						pb = appendInt(pb, 0)
						pb = appendInt(pb, 0)
						pb = appendInt(pb, 0)
						pb = appendInt(pb, 0)
						_ = writeV4Frame(c, &wmu, opResult, stream, pb)
					case opExecute:
						_ = writeV4Frame(c, &wmu, opResult, stream, emptyRows())
					case opQuery:
						if bytes.Contains(body, []byte("system.local")) {
							_ = writeV4Frame(c, &wmu, opResult, stream, systemLocalRows())
						} else {
							_ = writeV4Frame(c, &wmu, opResult, stream, emptyRows())
						}
					}
				}
			}(conn)
		}
	}()

	cliHost := vnet.NewHost("10.0.0.10")
	cluster := gocql.NewCluster("10.0.1.1")
	cluster.Port = 9042
	cluster.ProtoVersion = 4
	cluster.DisableInitialHostLookup = true
	cluster.NumConns = 1
	cluster.Timeout = 5 * time.Second
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Dialer = hostDialer{host: cliHost}

	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	sessionReady.Store(true)

	// Wait until controlConn.heartBeat() enters reconnect() and sends REGISTER.
	select {
	case <-inReconnect:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for control connection reconnect")
	}

	// Start Session.Close(), which stops schemaRefresher before control.close().
	closeDone := make(chan struct{})
	go func() {
		session.Close()
		close(closeDone)
	}()

	// Give Session.Close() time to stop schemaRefresher and block in control.close().
	time.Sleep(100 * time.Millisecond)

	// Release REGISTER's held READY frame so setupConn() calls refreshSchemaMetadata()
	// on the already-stopped schemaRefresher.
	holdMu.Lock()
	vnet.Release(heldSrvAddr, heldCliAddr)
	holdMu.Unlock()

	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		var buf bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&buf, 2)
		t.Fatalf("Session.Close() deadlocked:\n%s", buf.String())
	}
}
