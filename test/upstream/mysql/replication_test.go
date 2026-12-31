package mysql_test

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/stretchr/testify/require"
)

var serverAddr = &net.TCPAddr{IP: net.IPv4(10, 0, 1, 1)}

const (
	addr       = "10.0.1.1:3306"
	binlogName = "binlog.000001"
	headerLen  = 19 // of a binlog event
)

// binlog is a binary log that a real MySQL 9.7.4 wrote: six transactions with
// one insert each.
//
//go:embed testdata/binlog.000001
var binlog []byte

// source answers the queries of a BinlogSyncer and dumps binlog the way MySQL
// does: a fake rotate event, the format description event, then the events
// from the requested position on.
type source struct {
	server.EmptyReplicationHandler
	conn      *server.Conn
	limit     *atomic.Int64 // end of the binlog for a dump that starts now
	semiSync  bool          // ask for an ACK of each transaction
	heartbeat bool          // send a heartbeat when the binlog has no more events
}

func (*source) UseDB(string) error               { return nil }
func (*source) HandleRegisterSlave([]byte) error { return nil }

func (*source) HandleQuery(query string) (*mysql.Result, error) {
	row := func(name, value string) (*mysql.Result, error) {
		rs, err := mysql.BuildSimpleTextResultset([]string{"Variable_name", "Value"}, [][]any{{name, value}})
		return mysql.NewResult(rs), err
	}
	switch {
	case strings.Contains(query, "BINLOG_CHECKSUM"):
		return row("binlog_checksum", "CRC32")
	case strings.Contains(query, "rpl_semi_sync"):
		return row("rpl_semi_sync_source_enabled", "ON")
	case strings.HasPrefix(query, "SHOW"):
		return row("server_id", "1")
	case strings.HasPrefix(query, "SELECT UNIX_TIMESTAMP()"):
		rs, err := mysql.BuildSimpleTextResultset([]string{"UNIX_TIMESTAMP()"}, [][]any{{time.Now().Unix()}})
		return mysql.NewResult(rs), err
	}
	return nil, nil
}

func (s *source) HandleBinlogDump(pos mysql.Position) (*replication.BinlogStreamer, error) {
	send := func(event []byte, ack bool) {
		packet := []byte{0, 0, 0, 0, mysql.OK_HEADER} // the first four bytes are filled in by WritePacket
		if s.semiSync {
			packet = append(packet, replication.SemiSyncIndicator, 0)
			if ack {
				packet[6] = 1
			}
		}
		_ = s.conn.WritePacket(append(packet, event...))
		if s.semiSync && ack {
			s.conn.Sequence = 1 // MySQL starts again after an event that needs an ACK
		}
	}

	name := []byte(binlogName)
	send(newEvent(replication.ROTATE_EVENT, 0, append(binary.LittleEndian.AppendUint64(nil, uint64(pos.Pos)), name...)), false)

	limit := uint32(s.limit.Load())
	for at := uint32(4); at < limit; {
		size := binary.LittleEndian.Uint32(binlog[at+9:])
		event := append([]byte(nil), binlog[at:at+size]...)
		kind := replication.EventType(event[4])
		if kind == replication.FORMAT_DESCRIPTION_EVENT && pos.Pos > 4 {
			// A dump from the middle of a file gets this event as well, with no
			// position and no creation time.
			clear(event[13:17])
			clear(event[headerLen+2+50 : headerLen+2+50+4])
			binary.LittleEndian.PutUint32(event[size-4:], crc32.ChecksumIEEE(event[:size-4]))
			send(event, false)
		} else if at >= pos.Pos {
			send(event, kind == replication.XID_EVENT)
		}
		at += size
	}
	if s.heartbeat {
		heartbeat := newEvent(replication.HEARTBEAT_EVENT, limit, name)
		binary.LittleEndian.PutUint32(heartbeat[9:], uint32(len(heartbeat)+4))
		send(binary.LittleEndian.AppendUint32(heartbeat, crc32.ChecksumIEEE(heartbeat)), false)
	}
	if err := s.conn.Flush(); err != nil {
		return nil, err
	}
	_, err := io.Copy(io.Discard, s.conn.Conn.Conn) // ACKs, until the connection ends
	return nil, errors.Join(errors.New("dump ended"), err)
}

// newEvent returns an artificial event, one that is not in the binlog, without
// a checksum.
func newEvent(kind replication.EventType, logPos uint32, body []byte) []byte {
	event := make([]byte, headerLen, headerLen+len(body)+4)
	event[4] = byte(kind)
	binary.LittleEndian.PutUint32(event[5:], 1) // server ID
	binary.LittleEndian.PutUint32(event[9:], uint32(headerLen+len(body)))
	binary.LittleEndian.PutUint32(event[13:], logPos)
	if kind == replication.ROTATE_EVENT {
		binary.LittleEndian.PutUint16(event[17:], replication.LOG_EVENT_ARTIFICIAL_F)
	}
	return append(event, body...)
}

// serve runs src on addr until the network closes.
func serve(vnet *wiretest.Net, src source) {
	ln := vnet.MustListen("tcp", addr)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				src := src // one for each connection
				conn, err := server.NewConn(c, "repl", "", &src)
				src.conn = conn
				for err == nil {
					err = conn.HandleCommand()
				}
			}()
		}
	}()
}

func newSyncer(vnet *wiretest.Net, cfg replication.BinlogSyncerConfig) *replication.BinlogSyncer {
	cfg.ServerID = 100
	cfg.Host, cfg.Port = "10.0.1.1", 3306
	cfg.User = "repl"
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return vnet.DialFromContext(ctx, network, "10.0.0.1:0", addr)
	}
	return replication.NewBinlogSyncer(cfg)
}

// backup copies the binlog with StartBackup and returns the copy. If cut is
// set, the connection breaks once, after the first two transactions.
func backup(t *testing.T, cut, heartbeat bool) []byte {
	t.Helper()
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	var limit atomic.Int64
	limit.Store(int64(len(binlog)))
	if cut {
		limit.Store(760) // the end of the second transaction
	}
	serve(vnet, source{limit: &limit, heartbeat: heartbeat})
	syncer := newSyncer(vnet, replication.BinlogSyncerConfig{})
	defer syncer.Close()

	dir := t.TempDir()
	file := filepath.Join(dir, binlogName)
	size := func() int64 {
		fi, err := os.Stat(file)
		if err != nil {
			return 0
		}
		return fi.Size()
	}
	timeout := time.Second
	if cut {
		timeout = 3 * time.Second // the syncer waits a second before it reconnects
	}
	done := make(chan error, 1)
	go func() { done <- syncer.StartBackup(dir, mysql.Position{Name: binlogName, Pos: 4}, timeout) }()
	if cut {
		require.Eventually(t, func() bool { return size() == 760 }, time.Second, 5*time.Millisecond)
		limit.Store(int64(len(binlog)))
		vnet.ResetConnections(serverAddr)
	}
	require.NoError(t, <-done)
	got, err := os.ReadFile(file)
	require.NoError(t, err)
	return got
}

func requireBinlog(t *testing.T, got []byte) {
	t.Helper()
	require.True(t, bytes.Equal(binlog, got), "the backup has %d bytes and differs from the binlog of %d bytes", len(got), len(binlog))
}

func TestBackupHealthy(t *testing.T) {
	requireBinlog(t, backup(t, false, false))
}

// StartBackup "starts the backup process for the binary log and writes to the
// backup directory". When the connection breaks, the syncer reconnects and
// MySQL sends the format description event again. The backup takes it for the
// start of a new file: it opens the same file again and writes the events that
// follow over the transactions at its beginning. StartBackup returns no error,
// and mysqlbinlog cannot read the file.
func TestBackupSurvivesReconnect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in go-mysql-org/go-mysql v1.17.1, https://github.com/go-mysql-org/go-mysql/issues/1308: a reconnect during StartBackup overwrites the start of the backup file")
	}
	requireBinlog(t, backup(t, true, false))
}

// With HeartbeatPeriod set, MySQL sends heartbeat events while it has nothing
// to replicate. They are not part of the binlog, but the backup writes them to
// the file, which mysqlbinlog then cannot read.
func TestBackupLeavesOutHeartbeats(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in go-mysql-org/go-mysql v1.17.1, https://github.com/go-mysql-org/go-mysql/issues/1309: StartBackup writes heartbeat events to the backup file")
	}
	requireBinlog(t, backup(t, false, true))
}

type handlerFunc func(*replication.BinlogEvent) error

func (f handlerFunc) HandleEvent(e *replication.BinlogEvent) error { return f(e) }

// syncOverReset reads the binlog, with a connection that breaks while the
// application handles the first transaction, and returns how many of the six
// transactions arrive.
func syncOverReset(t *testing.T, semiSync bool) (int, error) {
	t.Helper()
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	var limit atomic.Int64
	limit.Store(479) // the end of the first transaction
	serve(vnet, source{limit: &limit, semiSync: semiSync})

	var transactions atomic.Int64
	all := make(chan struct{})
	syncer := newSyncer(vnet, replication.BinlogSyncerConfig{
		SemiSyncEnabled: semiSync,
		SynchronousEventHandler: handlerFunc(func(e *replication.BinlogEvent) error {
			if e.Header.EventType == replication.XID_EVENT {
				switch transactions.Add(1) {
				case 1:
					limit.Store(int64(len(binlog)))
					vnet.ResetConnections(serverAddr)
				case 6:
					close(all)
				}
			}
			return nil
		}),
	})
	defer syncer.Close()
	stream, err := syncer.StartSync(mysql.Position{Name: binlogName, Pos: 4})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		select {
		case <-all:
			cancel()
		case <-ctx.Done():
		}
	}()
	_, err = stream.GetEvent(ctx)
	return int(transactions.Load()), err
}

func TestSyncReconnects(t *testing.T) {
	n, err := syncOverReset(t, false)
	require.Equal(t, 6, n, "transactions received; the stream ended with: %v", err)
}

// MaxReconnectAttempts is the "maximum number of attempts to re-establish a
// broken connection, zero or negative number means infinite retry". With
// semi-sync there is no attempt at all if the connection breaks before the
// syncer has acknowledged an event: the failed ACK ends the stream.
func TestSemiSyncReconnects(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in go-mysql-org/go-mysql v1.17.1, https://github.com/go-mysql-org/go-mysql/issues/1310: a semi-sync ACK on a broken connection ends the stream instead of reconnecting")
	}
	n, err := syncOverReset(t, true)
	require.Equal(t, 6, n, "transactions received; the stream ended with: %v", err)
}
