package mongodb_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/wrap"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const serverAddr = "10.0.1.1:27017"

// Opcodes of the MongoDB wire protocol.
const (
	opReply = 1
	opQuery = 2004
	opMsg   = 2013
)

// errDropReply makes the server close the connection instead of answering.
var errDropReply = errors.New("drop the reply")

// mongod is the primary of a replica set with one member. It carries out the
// commands that the tests in this directory send. A filter matches one field
// by equality, every update is an upsert that matches nothing, and there are no
// indexes besides the one on _id.
type mongod struct {
	vnet              *wiretest.Net
	addr              net.Addr
	maxWriteBatchSize int

	// before, if set, runs before a command is carried out, and after runs
	// between the change and the reply. An error closes the connection.
	before, after func(name string, cmd bson.Raw) error

	mu    sync.Mutex
	colls map[string][]bson.Raw // by namespace, in the order of insertion
	done  map[string]bson.D     // replies to retryable writes, by session and number
}

func startServer(vnet *wiretest.Net, ln net.Listener) *mongod {
	m := &mongod{
		vnet:              vnet,
		addr:              ln.Addr(),
		maxWriteBatchSize: 100_000,
		colls:             map[string][]bson.Raw{},
		done:              map[string]bson.D{},
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				fc := wrap.WrapConn(conn, wrap.StreamFault{})
				defer fc.Close()
				for m.serveOne(fc) == nil {
				}
			}()
		}
	}()
	return m
}

// disconnect closes every connection. The server accepts new ones.
func (m *mongod) disconnect() {
	m.vnet.CloseConnections(m.addr)
}

// insert adds a document unless its _id is taken.
func (m *mongod) insert(ns string, doc bson.Raw) bool {
	for _, other := range m.colls[ns] {
		if other.Lookup("_id").Equal(doc.Lookup("_id")) {
			return false
		}
	}
	m.colls[ns] = append(m.colls[ns], doc)
	return true
}

// docs returns the documents of a namespace.
func (m *mongod) docs(ns string) []bson.Raw {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]bson.Raw(nil), m.colls[ns]...)
}

func (m *mongod) serveOne(conn *wrap.Conn) error {
	var header [16]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	body := make([]byte, binary.LittleEndian.Uint32(header[:])-16)
	if _, err := io.ReadFull(conn, body); err != nil {
		return err
	}
	opcode := binary.LittleEndian.Uint32(header[12:])
	cmd, seqs, err := parseCommand(opcode, body)
	if err != nil {
		return err
	}
	elems, err := cmd.Elements()
	if err != nil {
		return err
	}
	name := elems[0].Key()
	if m.before != nil {
		if err := m.before(name, cmd); err != nil {
			return err
		}
	}
	reply := m.runOnce(name, cmd, seqs)
	dropReply := false
	if m.after != nil {
		if err := m.after(name, cmd); err != nil {
			if !errors.Is(err, errDropReply) {
				return err
			}
			dropReply = true
		}
	}
	doc, err := bson.Marshal(reply)
	if err != nil {
		return err
	}
	// The flags of OP_MSG and the kind of its section, or the flags, cursor
	// and counts of OP_REPLY.
	prefix, replyOp := make([]byte, 5), uint32(opMsg)
	if opcode == opQuery {
		prefix, replyOp = make([]byte, 20), opReply
		prefix[16] = 1
	}
	msg := binary.LittleEndian.AppendUint32(nil, uint32(16+len(prefix)+len(doc)))
	msg = append(msg, 0, 0, 0, 0)
	msg = append(msg, header[4:8]...) // the request that this answers
	msg = binary.LittleEndian.AppendUint32(msg, replyOp)
	msg = append(append(msg, prefix...), doc...)
	if dropReply {
		conn.DropNext(wiretest.DirOutbound, wiretest.DropClose)
	}
	_, err = conn.Write(msg)
	return err
}

// parseCommand returns the command and its document sequences.
func parseCommand(opcode uint32, body []byte) (bson.Raw, map[string][]bson.Raw, error) {
	switch opcode {
	case opQuery: // only the first hello
		end := bytes.IndexByte(body[4:], 0)
		return bson.Raw(body[4+end+1+8:]), nil, nil
	case opMsg:
	default:
		return nil, nil, fmt.Errorf("unexpected opcode %d", opcode)
	}
	var cmd bson.Raw
	seqs := map[string][]bson.Raw{}
	for rest := body[4:]; len(rest) > 0; {
		kind := rest[0]
		size := binary.LittleEndian.Uint32(rest[1:])
		section := rest[1 : 1+size]
		rest = rest[1+size:]
		if kind == 0 {
			cmd = section
			continue
		}
		end := bytes.IndexByte(section[4:], 0)
		name := string(section[4 : 4+end])
		for docs := section[4+end+1:]; len(docs) > 0; {
			n := binary.LittleEndian.Uint32(docs)
			seqs[name] = append(seqs[name], docs[:n])
			docs = docs[n:]
		}
	}
	return cmd, seqs, nil
}

// runOnce carries out cmd. A write that was carried out before, with the same
// session and transaction number, gets the reply of the first time.
func (m *mongod) runOnce(name string, cmd bson.Raw, seqs map[string][]bson.Raw) bson.D {
	m.mu.Lock()
	defer m.mu.Unlock()
	number, err := cmd.LookupErr("txnNumber")
	if err != nil {
		return m.run(name, cmd, seqs)
	}
	key := fmt.Sprintf("%v %v", cmd.Lookup("lsid"), number)
	reply, ok := m.done[key]
	if !ok {
		reply = m.run(name, cmd, seqs)
		m.done[key] = reply
	}
	return reply
}

func (m *mongod) run(name string, cmd bson.Raw, seqs map[string][]bson.Raw) bson.D {
	db, _ := cmd.Lookup("$db").StringValueOK()
	coll, _ := cmd.Lookup(name).StringValueOK()
	ns := db + "." + coll
	ok := bson.E{Key: "ok", Value: 1}
	switch name {
	case "hello", "isMaster", "ismaster":
		return bson.D{
			{Key: "helloOk", Value: true},
			{Key: "isWritablePrimary", Value: true},
			{Key: "ismaster", Value: true},
			{Key: "setName", Value: "rs"},
			{Key: "hosts", Value: bson.A{serverAddr}},
			{Key: "primary", Value: serverAddr},
			{Key: "me", Value: serverAddr},
			{Key: "maxBsonObjectSize", Value: 16 << 20},
			{Key: "maxMessageSizeBytes", Value: 48_000_000},
			{Key: "maxWriteBatchSize", Value: m.maxWriteBatchSize},
			{Key: "logicalSessionTimeoutMinutes", Value: 30},
			{Key: "minWireVersion", Value: 0},
			{Key: "maxWireVersion", Value: 25}, // MongoDB 8.0
			ok,
		}
	case "insert":
		n, writeErrors := 0, bson.A{}
		for i, doc := range seqs["documents"] {
			if !m.insert(ns, doc) {
				writeErrors = append(writeErrors, bson.D{{Key: "index", Value: i}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "duplicate key"}})
				break
			}
			n++
		}
		reply := bson.D{{Key: "n", Value: n}, ok}
		if len(writeErrors) > 0 {
			reply = append(reply, bson.E{Key: "writeErrors", Value: writeErrors})
		}
		return reply
	case "update":
		upserted := bson.A{}
		for i := range seqs["updates"] {
			upserted = append(upserted, bson.D{{Key: "index", Value: i}, {Key: "_id", Value: bson.NewObjectID()}})
		}
		return bson.D{{Key: "n", Value: len(upserted)}, {Key: "nModified", Value: 0}, {Key: "upserted", Value: upserted}, ok}
	case "bulkWrite": // ordered inserts
		inserted, failed, results := 0, 0, bson.A{}
		for i, op := range seqs["ops"] {
			target := seqs["nsInfo"][op.Lookup("insert").AsInt64()].Lookup("ns").StringValue()
			if !m.insert(target, op.Lookup("document").Document()) {
				failed++
				results = append(results, bson.D{{Key: "ok", Value: 0}, {Key: "idx", Value: i}, {Key: "n", Value: 0}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "duplicate key"}})
				break
			}
			inserted++
			results = append(results, bson.D{{Key: "ok", Value: 1}, {Key: "idx", Value: i}, {Key: "n", Value: 1}})
		}
		reply := bson.D{
			{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "firstBatch", Value: results}, {Key: "ns", Value: "admin.$cmd.bulkWrite"}}},
			{Key: "nErrors", Value: failed},
			{Key: "nInserted", Value: inserted},
			ok,
		}
		if w, isInt := cmd.Lookup("writeConcern", "w").AsInt64OK(); isInt && w > 1 {
			reply = append(reply, bson.E{Key: "writeConcernError", Value: bson.D{
				{Key: "code", Value: 100}, {Key: "codeName", Value: "UnsatisfiableWriteConcern"}, {Key: "errmsg", Value: "Not enough data-bearing nodes"},
			}})
		}
		return reply
	case "find":
		batch := bson.A{}
		for _, doc := range m.colls[ns] {
			if matches(doc, cmd.Lookup("filter").Document()) {
				batch = append(batch, doc)
			}
		}
		return bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "firstBatch", Value: batch}, {Key: "ns", Value: ns}}}, ok}
	case "listIndexes":
		return bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "firstBatch", Value: bson.A{}}, {Key: "ns", Value: ns}}}, ok}
	default: // ping, createIndexes, commitTransaction, endSessions, ...
		return bson.D{ok}
	}
}

func matches(doc, filter bson.Raw) bool {
	elems, _ := filter.Elements()
	for _, elem := range elems {
		want := elem.Value()
		if eq, err := filter.LookupErr(elem.Key(), "$eq"); err == nil {
			want = eq
		}
		if !doc.Lookup(elem.Key()).Equal(want) {
			return false
		}
	}
	return true
}
