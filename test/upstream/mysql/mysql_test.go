package mysql_test

import (
	"context"
	"database/sql"
	"encoding/binary"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func skipMySQLBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in go-sql-driver/mysql v1.11.0, " + issue + ": " + symptom)
	}
}

const (
	capLongPassword = 1 << 0
	capProtocol41   = 1 << 9
	capTransactions = 1 << 13
	capSecureConn   = 1 << 15
	capPluginAuth   = 1 << 19
	capDeprecateEOF = 1 << 24
)

type stubServer struct {
	ln        net.Listener
	onQuery   func(c net.Conn, seq *byte, query string)
	mu        sync.Mutex
	conns     []net.Conn
	connCount atomic.Int32
	wg        sync.WaitGroup
}

func startStub(ln net.Listener, onQuery func(c net.Conn, seq *byte, query string)) *stubServer {
	s := &stubServer{ln: ln, onQuery: onQuery}
	s.wg.Go(func() {
		for {
			c, err := s.ln.Accept()
			if err != nil {
				return
			}
			s.connCount.Add(1)
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			s.wg.Go(func() { s.serve(c) })
		}
	})
	return s
}

func (s *stubServer) Close() {
	_ = s.ln.Close()
	s.mu.Lock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func writePacket(c net.Conn, seq *byte, payload []byte) error {
	pkt := make([]byte, 4+len(payload))
	pkt[0], pkt[1], pkt[2] = byte(len(payload)), byte(len(payload)>>8), byte(len(payload)>>16)
	pkt[3] = *seq
	*seq++
	copy(pkt[4:], payload)
	_, err := c.Write(pkt)
	return err
}

func readPacket(c net.Conn) (byte, []byte, error) {
	var hdr [4]byte
	if _, err := readFull(c, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	body := make([]byte, n)
	if _, err := readFull(c, body); err != nil {
		return 0, nil, err
	}
	return hdr[3], body, nil
}

func readFull(c net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := c.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func okPacket() []byte {
	return []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
}

func eofOKPacket() []byte {
	return []byte{0xfe, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
}

func appendLenEncStr(b []byte, s string) []byte {
	b = append(b, byte(len(s)))
	return append(b, s...)
}

func colDef(name string) []byte {
	var b []byte
	b = appendLenEncStr(b, "def")
	b = appendLenEncStr(b, "test")
	b = appendLenEncStr(b, "tbl")
	b = appendLenEncStr(b, "tbl")
	b = appendLenEncStr(b, name)
	b = appendLenEncStr(b, name)
	b = append(b, 0x0c, 0x2d, 0x00, 0xff, 0x00, 0x00, 0x00, 0xfd, 0x00, 0x00, 0x00, 0x00, 0x00)
	return b
}

func (s *stubServer) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	caps := uint32(capLongPassword | capProtocol41 | capTransactions | capSecureConn | capPluginAuth | capDeprecateEOF)
	var hs []byte
	hs = append(hs, 10)
	hs = append(hs, "8.0.36-stub"...)
	hs = append(hs, 0, 1, 0, 0, 0)
	hs = append(hs, "12345678"...)
	hs = append(hs, 0, byte(caps), byte(caps>>8), 45, 0x02, 0x00, byte(caps>>16), byte(caps>>24), 21)
	hs = append(hs, make([]byte, 10)...)
	hs = append(hs, "abcdefghijkl"...)
	hs = append(hs, 0)
	hs = append(hs, "mysql_native_password"...)
	hs = append(hs, 0)

	var seq byte
	if err := writePacket(c, &seq, hs); err != nil {
		return
	}
	rseq, _, err := readPacket(c)
	if err != nil {
		return
	}
	seq = rseq + 1
	if err := writePacket(c, &seq, okPacket()); err != nil {
		return
	}
	for {
		rseq, body, err := readPacket(c)
		if err != nil || len(body) == 0 {
			return
		}
		seq = rseq + 1
		switch body[0] {
		case 0x01: // COM_QUIT
			return
		case 0x0e: // COM_PING
			_ = writePacket(c, &seq, okPacket())
		case 0x03: // COM_QUERY
			if s.onQuery != nil {
				s.onQuery(c, &seq, string(body[1:]))
			}
		case 0x16: // COM_STMT_PREPARE
			var ok [12]byte
			binary.LittleEndian.PutUint32(ok[1:5], 1)
			binary.LittleEndian.PutUint16(ok[5:7], 1)
			_ = writePacket(c, &seq, ok[:])
			_ = writePacket(c, &seq, colDef("val"))
		}
	}
}

func openDB(t *testing.T, vnet *wiretest.Net, addr string, edit func(*mysql.Config)) *sql.DB {
	t.Helper()
	cfg := mysql.NewConfig()
	cfg.User = "u"
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.DBName = "test"
	cfg.DialFunc = vnet.NewHost("10.0.0.2").DialContext
	if edit != nil {
		edit(cfg)
	}
	connector, err := mysql.NewConnector(cfg)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// Unlike Exec and Query, mysqlConn.Prepare converts every writeCommandPacketStr
// error into driver.ErrBadConn instead of calling markBadConn. When a statement
// exceeds maxAllowedPacket, Prepare returns "driver: bad connection" instead
// of ErrPktTooLarge and makes database/sql discard healthy pooled connections.
func TestMySQLBug_PrepareOversizedReturnsErrBadConn(t *testing.T) {
	skipMySQLBug(t, "https://github.com/go-sql-driver/mysql/issues/1891", "Prepare returns \"driver: bad connection\" instead of ErrPktTooLarge for a statement over maxAllowedPacket")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer func() { _ = vnet.Close() }()
		stub := startStub(vnet.MustListen("tcp", "10.0.0.1:3306"), nil)
		defer stub.Close()

		db := openDB(t, vnet, "10.0.0.1:3306", func(cfg *mysql.Config) {
			cfg.MaxAllowedPacket = 1024
		})
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		require.NoError(t, db.PingContext(t.Context()))
		connsBefore := stub.connCount.Load()

		bigQuery := "SELECT '" + strings.Repeat("a", 2048) + "' WHERE 1 = ?"
		_, execErr := db.ExecContext(t.Context(), bigQuery)
		require.ErrorIs(t, execErr, mysql.ErrPktTooLarge)

		_, prepErr := db.PrepareContext(t.Context(), bigQuery)
		require.ErrorIs(t, prepErr, mysql.ErrPktTooLarge, "conns before=%d after=%d", connsBefore, stub.connCount.Load())
	})
}

// mysqlRows.Close calls rows.finish() (stopping the context watcher) before
// calling mc.skipRows() and handleOk.discardResults(). When a caller closes
// rows early while the server stalls sending unread rows, QueryContext's
// deadline is ignored and Close blocks indefinitely.
func TestMySQLBug_RowsCloseIgnoresContextDeadline(t *testing.T) {
	skipMySQLBug(t, "https://github.com/go-sql-driver/mysql/issues/1892", "rows.Close() ignores the QueryContext deadline while it discards unread rows")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(2)
		defer func() { _ = vnet.Close() }()
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		stub := startStub(vnet.MustListen("tcp", "10.0.0.1:3306"), func(c net.Conn, seq *byte, _ string) {
			_ = writePacket(c, seq, []byte{1})
			_ = writePacket(c, seq, colDef("val"))
			_ = writePacket(c, seq, appendLenEncStr(nil, "row1"))
			<-release
			_ = writePacket(c, seq, eofOKPacket())
		})
		defer func() {
			unblock()
			stub.Close()
		}()

		db := openDB(t, vnet, "10.0.0.1:3306", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		rows, err := db.QueryContext(ctx, "SELECT val FROM big_table")
		require.NoError(t, err)
		require.True(t, rows.Next())
		var v string
		require.NoError(t, rows.Scan(&v))

		closed := make(chan error, 1)
		go func() { closed <- rows.Close() }()

		time.Sleep(5 * time.Second)
		synctest.Wait()
		select {
		case <-closed:
		default:
			unblock()
			<-closed
			t.Fatalf("rows.Close() hung >5s past 50ms QueryContext deadline (ctx.Err=%v)", ctx.Err())
		}
	})
}
