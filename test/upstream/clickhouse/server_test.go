package clickhouse_test

import (
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ClickHouse/ch-go/proto"
	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/wrap"
)

const revision = chproto.DBMS_TCP_PROTOCOL_VERSION

// server speaks enough of the ClickHouse native protocol for these tests. It
// has one table with the column n of type UInt64. A SELECT returns the rows 1,
// 2 and 3.
type server struct {
	stored    atomic.Int64 // rows of the INSERTs that the client has finished
	rejecting atomic.Bool  // answer each new INSERT with an exception

	mu      sync.Mutex
	closed  bool
	stalled bool
	conns   map[*wrap.Conn]struct{}

	// answer is what follows the header of a SELECT: the rows and the end of the
	// stream, unless a test sets it.
	answer func(out *proto.Buffer)
}

func newServer(ln net.Listener) *server {
	s := &server{conns: make(map[*wrap.Conn]struct{})}
	s.answer = func(out *proto.Buffer) {
		putBlock(out, chproto.ServerData, 1, 2, 3)
		endOfStream(out)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			fc := wrap.WrapConn(conn, wrap.StreamFault{})
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				_ = fc.Close()
				return
			}
			if s.stalled {
				fc.Stall(wiretest.DirInbound, true)
			}
			s.conns[fc] = struct{}{}
			s.mu.Unlock()
			go func() {
				defer func() {
					s.mu.Lock()
					delete(s.conns, fc)
					s.mu.Unlock()
					fc.Close()
				}()
				_ = s.handle(fc)
			}()
		}
	}()
	return s
}

func (s *server) setStalled(on bool) {
	s.mu.Lock()
	s.stalled = on
	for fc := range s.conns {
		fc.Stall(wiretest.DirInbound, on)
	}
	s.mu.Unlock()
}

func (s *server) Close() {
	s.mu.Lock()
	s.closed = true
	conns := make([]*wrap.Conn, 0, len(s.conns))
	for fc := range s.conns {
		conns = append(conns, fc)
	}
	clear(s.conns)
	s.mu.Unlock()
	for _, fc := range conns {
		_ = fc.Close()
	}
}

func (s *server) handle(conn net.Conn) error {
	r := proto.NewReader(conn)
	for {
		packet, err := r.ReadByte()
		if err != nil {
			return err
		}
		var out proto.Buffer
		switch packet {
		case chproto.ClientHello:
			var hello proto.ClientHello
			if err := hello.Decode(r); err != nil {
				return err
			}
			out.PutByte(chproto.ServerHello)
			out.PutString("ClickHouse")
			out.PutUVarInt(26) // major version
			out.PutUVarInt(11) // minor version
			out.PutUVarInt(revision)
			out.PutString("UTC")
			out.PutString("fake")
			out.PutUVarInt(1) // patch version
			if _, err := conn.Write(out.Buf); err != nil {
				return err
			}
			if _, err := r.Str(); err != nil { // the quota key
				return err
			}
			continue
		case chproto.ClientPing:
			out.PutByte(chproto.ServerPong)
		case chproto.ClientQuery:
			var query proto.Query
			if err := query.DecodeAware(r, revision); err != nil {
				return err
			}
			if _, err := readBlock(r); err != nil { // the end of the external tables
				return err
			}
			switch {
			case !strings.HasPrefix(query.Body, "INSERT"):
				putBlock(&out, chproto.ServerData)
				s.answer(&out)
			case s.rejecting.Load():
				putException(&out, "Too many simultaneous queries")
			default:
				putBlock(&out, chproto.ServerData)
				if _, err := conn.Write(out.Buf); err != nil {
					return err
				}
				out.Reset()
				if err := s.insert(r); err != nil {
					return err
				}
				endOfStream(&out)
			}
		case chproto.ClientData:
			// Data without an INSERT. ClickHouse 26.11 closes the connection.
			return nil
		}
		if _, err := conn.Write(out.Buf); err != nil {
			return err
		}
	}
}

// insert reads the blocks of an INSERT up to the empty one that ends it.
func (s *server) insert(r *proto.Reader) error {
	var total int
	for {
		rows, err := readBlock(r)
		if err != nil {
			return err
		}
		if rows == 0 {
			s.stored.Add(int64(total))
			return nil
		}
		total += rows
	}
}

// readBlock reads a data packet and returns its number of rows.
func readBlock(r *proto.Reader) (rows int, err error) {
	if _, err := r.ReadByte(); err != nil {
		return 0, err
	}
	if _, err := r.Str(); err != nil { // the table name
		return 0, err
	}
	var block chproto.Block
	if err := block.Decode(r, revision); err != nil {
		return 0, err
	}
	return block.Rows(), nil
}

func putBlock(out *proto.Buffer, packet byte, rows ...uint64) {
	block := chproto.NewBlock()
	if err := block.AddColumn("n", "UInt64"); err != nil {
		panic(err)
	}
	for _, n := range rows {
		if err := block.Append(n); err != nil {
			panic(err)
		}
	}
	out.PutByte(packet)
	out.PutString("") // the table name
	if err := block.Encode(out, revision); err != nil {
		panic(err)
	}
}

func putException(out *proto.Buffer, message string) {
	out.PutByte(chproto.ServerException)
	out.PutInt32(202)
	out.PutString("DB::Exception")
	out.PutString(message)
	out.PutString("")  // stack trace
	out.PutBool(false) // no nested exception
}

func endOfStream(out *proto.Buffer) { out.PutByte(chproto.ServerEndOfStream) }
