package pulsar_test

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	_ "github.com/apache/pulsar-client-go/pulsar" // registers the messages of the protocol
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// server speaks enough of the Pulsar binary protocol for these tests. It has
// one subscription for each topic and keeps the entries in memory.
//
// The client has no option for a custom dialer, so the server listens on the
// loopback interface and the tests run on the real clock.
type server struct {
	listener net.Listener
	wg       sync.WaitGroup

	mu        sync.Mutex
	conns     []net.Conn
	topics    map[string]*topic
	refuseAck bool          // answer each ack that asks for a response with an error
	maxDelay  time.Duration // refuse a message with a longer delivery delay, if not 0
}

type topic struct {
	entries  [][]byte // metadata and payload, as the producer sent them
	pending  []int    // entries to deliver, in this order
	consumer *consumer
}

type consumer struct {
	conn    *serverConn
	id      uint64
	permits int
}

// serverConn is one connection of a client.
type serverConn struct {
	net.Conn
	srv       *server
	producers map[uint64]*topic
	consumers map[uint64]*topic
}

func newServer(t *testing.T) *server {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &server{listener: l, topics: map[string]*topic{}}
	s.wg.Go(func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, conn)
			s.mu.Unlock()
			s.wg.Go(func() {
				defer conn.Close()
				(&serverConn{Conn: conn, srv: s, producers: map[uint64]*topic{}, consumers: map[uint64]*topic{}}).serve()
			})
		}
	})
	t.Cleanup(func() {
		l.Close()
		s.mu.Lock()
		for _, c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *server) url() string { return "pulsar://" + s.listener.Addr().String() }

// stored returns the number of messages in a topic.
func (s *server) stored(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.topic(name).entries)
}

func (s *server) topic(name string) *topic {
	if s.topics[name] == nil {
		s.topics[name] = &topic{}
	}
	return s.topics[name]
}

// newMessage returns an empty message of the protocol. The generated types are
// in an internal package of the client, so they are looked up by name.
func newMessage(name protoreflect.FullName) protoreflect.Message {
	typ, err := protoregistry.GlobalTypes.FindMessageByName("pulsar.proto." + name)
	if err != nil {
		panic(err)
	}
	return typ.New()
}

// field returns the value at a path of field names.
func field(m protoreflect.Message, path ...protoreflect.Name) protoreflect.Value {
	for _, name := range path[:len(path)-1] {
		m = m.Get(m.Descriptor().Fields().ByName(name)).Message()
	}
	return m.Get(m.Descriptor().Fields().ByName(path[len(path)-1]))
}

func (c *serverConn) serve() {
	r := bufio.NewReader(c)
	for {
		var size [4]byte
		if _, err := io.ReadFull(r, size[:]); err != nil {
			return
		}
		frame := make([]byte, binary.BigEndian.Uint32(size[:]))
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(frame)
		cmd := newMessage("BaseCommand")
		if err := proto.Unmarshal(frame[4:4+n], cmd.Interface()); err != nil {
			return
		}
		c.srv.mu.Lock()
		c.handle(cmd, frame[4+n:])
		c.srv.mu.Unlock()
	}
}

// send writes a BaseCommand given in the protobuf text format.
func (c *serverConn) send(payload []byte, format string, args ...any) {
	cmd := newMessage("BaseCommand").Interface()
	if err := prototext.Unmarshal(fmt.Appendf(nil, format, args...), cmd); err != nil {
		panic(err)
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		panic(err)
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(4+len(data)+len(payload)))
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(data)))
	c.Write(slices.Concat(frame, data, payload))
}

func (c *serverConn) success(requestID uint64) {
	c.send(nil, `type: SUCCESS success { request_id: %d }`, requestID)
}

func (c *serverConn) handle(cmd protoreflect.Message, payload []byte) {
	s := c.srv
	typ := field(cmd, "type").Enum()
	switch cmd.Descriptor().Fields().ByName("type").Enum().Values().ByNumber(typ).Name() {
	case "CONNECT":
		c.send(nil, `type: CONNECTED connected { server_version: "fake" protocol_version: 21 }`)
	case "PING":
		c.send(nil, `type: PONG pong {}`)
	case "PARTITIONED_METADATA":
		c.send(nil, `type: PARTITIONED_METADATA_RESPONSE partitionMetadataResponse { partitions: 0 request_id: %d response: Success }`,
			field(cmd, "partitionMetadata", "request_id").Uint())
	case "LOOKUP":
		c.send(nil, `type: LOOKUP_RESPONSE lookupTopicResponse { brokerServiceUrl: %q response: Connect request_id: %d authoritative: true }`,
			s.url(), field(cmd, "lookupTopic", "request_id").Uint())
	case "PRODUCER":
		c.producers[field(cmd, "producer", "producer_id").Uint()] = s.topic(field(cmd, "producer", "topic").String())
		c.send(nil, `type: PRODUCER_SUCCESS producer_success { request_id: %d producer_name: "p" }`,
			field(cmd, "producer", "request_id").Uint())
	case "CLOSE_PRODUCER":
		delete(c.producers, field(cmd, "close_producer", "producer_id").Uint())
		c.success(field(cmd, "close_producer", "request_id").Uint())
	case "SEND":
		c.handleSend(field(cmd, "send").Message(), payload)

	case "SUBSCRIBE":
		id := field(cmd, "subscribe", "consumer_id").Uint()
		t := s.topic(field(cmd, "subscribe", "topic").String())
		t.consumer = &consumer{conn: c, id: id}
		c.consumers[id] = t
		c.success(field(cmd, "subscribe", "request_id").Uint())
	case "CLOSE_CONSUMER":
		c.closeConsumer(field(cmd, "close_consumer", "consumer_id").Uint())
		c.success(field(cmd, "close_consumer", "request_id").Uint())
	case "FLOW":
		if t := c.consumers[field(cmd, "flow", "consumer_id").Uint()]; t != nil {
			t.consumer.permits += int(field(cmd, "flow", "messagePermits").Uint())
			t.deliver()
		}
	case "REDELIVER_UNACKNOWLEDGED_MESSAGES":
		m := field(cmd, "redeliverUnacknowledgedMessages").Message()
		if t := c.consumers[field(m, "consumer_id").Uint()]; t != nil {
			for i, ids := 0, field(m, "message_ids").List(); i < ids.Len(); i++ {
				t.pending = append(t.pending, int(field(ids.Get(i).Message(), "entryId").Uint()))
			}
			t.deliver()
		}
	case "ACK":
		m := field(cmd, "ack").Message()
		if id := field(m, "request_id").Uint(); m.Has(m.Descriptor().Fields().ByName("request_id")) {
			result := ""
			if s.refuseAck {
				result = `error: PersistenceError message: "refused"`
			}
			c.send(nil, `type: ACK_RESPONSE ackResponse { consumer_id: %d request_id: %d %s }`,
				field(m, "consumer_id").Uint(), id, result)
		}
	case "SEEK":
		// Like a real broker, move the cursor and close the consumer, which then
		// subscribes again. These tests only seek to the first message.
		id := field(cmd, "seek", "consumer_id").Uint()
		t := c.consumers[id]
		t.pending = nil
		for i := range t.entries {
			t.pending = append(t.pending, i)
		}
		c.closeConsumer(id)
		c.success(field(cmd, "seek", "request_id").Uint())
		c.send(nil, `type: CLOSE_CONSUMER close_consumer { consumer_id: %d request_id: 0 }`, id)
	default:
		panic(fmt.Sprintf("unexpected command: %v", cmd))
	}
}

func (c *serverConn) closeConsumer(id uint64) {
	if t := c.consumers[id]; t != nil {
		t.consumer = nil
		delete(c.consumers, id)
	}
}

func (c *serverConn) handleSend(m protoreflect.Message, payload []byte) {
	producerID, sequenceID := field(m, "producer_id").Uint(), field(m, "sequence_id").Uint()

	// The payload starts with a magic number, a checksum and the metadata.
	metadata := newMessage("MessageMetadata")
	n := binary.BigEndian.Uint32(payload[6:])
	if err := proto.Unmarshal(payload[10:10+n], metadata.Interface()); err != nil {
		panic(err)
	}
	delay := time.Until(time.UnixMilli(field(metadata, "deliver_at_time").Int()))
	if c.srv.maxDelay > 0 && delay > c.srv.maxDelay {
		c.send(nil, `type: SEND_ERROR send_error { producer_id: %d sequence_id: %d error: NotAllowedError message: "Exceeds max allowed delivery delay" }`,
			producerID, sequenceID)
		return
	}

	t := c.producers[producerID]
	entry := len(t.entries)
	t.entries = append(t.entries, payload)
	t.pending = append(t.pending, entry)
	c.send(nil, `type: SEND_RECEIPT send_receipt { producer_id: %d sequence_id: %d message_id { ledgerId: 1 entryId: %d } }`,
		producerID, sequenceID, entry)
	t.deliver()
}

// deliver sends pending entries for as long as the consumer has permits.
func (t *topic) deliver() {
	for t.consumer != nil && t.consumer.permits > 0 && len(t.pending) > 0 {
		entry := t.pending[0]
		t.pending = t.pending[1:]
		t.consumer.permits--
		t.consumer.conn.send(t.entries[entry], `type: MESSAGE message { consumer_id: %d message_id { ledgerId: 1 entryId: %d } }`,
			t.consumer.id, entry)
	}
}
