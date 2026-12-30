package watermill_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/amikai/testkit/wiretest"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// message.Subscriber documents: "Close closes all subscriptions with their output
// channels". While the broker cannot be reached, a subscription waits only for the
// connection, the context, or the close of the connection. Subscriber.Close closes
// the connection last, after it has waited for the subscriptions, so it hangs until
// the broker is back.
func TestAMQPSubscriberCloseDuringOutage(t *testing.T) {
	for _, tt := range []struct {
		name   string
		outage bool
	}{
		{name: "connected"},
		{name: "broker down", outage: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.outage && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-amqp v3.1.0, https://github.com/ThreeDotsLabs/watermill/issues/729: Subscriber.Close hangs while the broker is down")
			}
			synctest.Test(t, func(t *testing.T) {
				broker := newAMQPBroker(t)
				sub, err := amqp.NewSubscriber(broker.config(), watermill.NopLogger{})
				require.NoError(t, err)
				messages, err := sub.Subscribe(t.Context(), "queue")
				require.NoError(t, err)

				if tt.outage {
					broker.down()
					time.Sleep(time.Minute)
				}
				closed := make(chan error, 1)
				go func() { closed <- sub.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
					_, ok := <-messages
					assert.False(t, ok, "the output channel is open after Close")
				case <-time.After(time.Hour):
					t.Error("Close has not returned after an hour")
					broker.up()
					<-closed
				}
			})
		})
	}
}

// A connection that is closed while it reconnects is dialed once more, because the
// reconnect loop looks at the closed flag only after a failed dial. Nothing closes
// the new connection: Close has already returned, and it has closed the old one.
func TestAMQPConnectionCloseDuringOutage(t *testing.T) {
	for _, tt := range []struct {
		name   string
		outage bool
	}{
		{name: "connected"},
		{name: "broker down", outage: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.outage && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-amqp v3.1.0, not reported yet: a connection closed during an outage connects again and stays open")
			}
			synctest.Test(t, func(t *testing.T) {
				broker := newAMQPBroker(t)
				conn, err := amqp.NewConnection(broker.config().Connection, watermill.NopLogger{})
				require.NoError(t, err)

				time.Sleep(time.Second)
				if tt.outage {
					broker.down()
				}
				time.Sleep(10 * time.Second)
				require.NoError(t, conn.Close())
				broker.up()
				time.Sleep(time.Hour)
				assert.Zero(t, broker.vnet.ActiveConnections(), "connections an hour after Close")
			})
		})
	}
}

// message.Subscriber documents: "When the provided ctx is canceled, the subscriber
// closes the subscription and the output channel." A subscription that holds a
// message does not look at the context, neither while it offers the message nor
// while it waits for the ack. If the reader stops with the context, the consumer
// stays registered and keeps its messages away from other consumers.
func TestAMQPSubscribeContextCancel(t *testing.T) {
	for _, tt := range []struct {
		name string
		held int
	}{
		{name: "empty queue"},
		{name: "message waiting", held: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.held > 0 && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-amqp v3.1.0, https://github.com/ThreeDotsLabs/watermill/issues/730: a subscription that holds a message ignores its cancelled context")
			}
			synctest.Test(t, func(t *testing.T) {
				broker := newAMQPBroker(t)
				broker.deliver = tt.held
				sub, err := amqp.NewSubscriber(broker.config(), watermill.NopLogger{})
				require.NoError(t, err)
				defer sub.Close()
				ctx, cancel := context.WithCancel(t.Context())
				_, err = sub.Subscribe(ctx, "queue")
				require.NoError(t, err)

				time.Sleep(time.Minute)
				require.Equal(t, 1, broker.count(&broker.consumers))
				cancel()
				time.Sleep(time.Hour)
				assert.Zero(t, broker.count(&broker.consumers), "consumers an hour after the context was cancelled")
			})
		})
	}
}

// Publish documents: "Publish is blocking until the broker has received and saved the
// message." With Publish.Transactional, an error in the middle rolls back the
// transaction, but the error is then replaced with the result of a commit, which is
// nil. The caller believes that messages were published that the broker threw away.
func TestAMQPTransactionalPublishError(t *testing.T) {
	for _, tt := range []struct {
		name          string
		transactional bool
	}{
		{name: "plain"},
		{name: "transactional", transactional: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.transactional && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-amqp v3.1.0, https://github.com/ThreeDotsLabs/watermill/issues/728: a transactional Publish that was rolled back returns nil")
			}
			synctest.Test(t, func(t *testing.T) {
				broker := newAMQPBroker(t)
				config := broker.config()
				config.Publish.Transactional = tt.transactional
				pub, err := amqp.NewPublisher(config, watermill.NopLogger{})
				require.NoError(t, err)
				defer pub.Close()

				cancelled, cancel := context.WithCancel(t.Context())
				cancel()
				first, second := message.NewMessage("1", nil), message.NewMessage("2", nil)
				second.SetContext(cancelled)
				err = pub.Publish("queue", first, second)
				synctest.Wait()
				assert.ErrorIs(t, err, context.Canceled, "the broker kept %d of 2 messages", broker.count(&broker.stored))
			})
		})
	}
}

// amqpBroker knows just enough for these tests: it opens channels, declares
// anything, counts consumers and stored messages, and supports transactions.
type amqpBroker struct {
	vnet    *wiretest.Net
	host    *wiretest.Dialer // the client's host
	deliver int              // messages sent to each new consumer

	mu        sync.Mutex
	consumers int
	stored    int // published and, in a transaction, committed
}

func newAMQPBroker(t *testing.T) *amqpBroker {
	vnet := wiretest.NewNet(1)
	t.Cleanup(func() {
		time.Sleep(time.Hour) // let a reconnect loop notice that it is closed
		_ = vnet.Close()
	})
	b := &amqpBroker{vnet: vnet, host: vnet.Dialer("10.0.0.1")}
	listener := vnet.MustListen("tcp", "10.0.1.1:5672")
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	return b
}

func (b *amqpBroker) config() amqp.Config {
	config := amqp.NewDurableQueueConfig("amqp://guest:guest@10.0.1.1:5672/")
	config.Connection.AmqpConfig = &amqp091.Config{Dial: b.host.Dial}
	return config
}

func (b *amqpBroker) down() {
	b.vnet.RefuseDials(b.host.Addr())
	b.vnet.ResetConnections(b.host.Addr())
}

func (b *amqpBroker) up() { b.vnet.AllowDials(b.host.Addr()) }

func (b *amqpBroker) count(n *int) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return *n
}

func (b *amqpBroker) add(n *int, delta int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	*n += delta
}

func (b *amqpBroker) serve(c net.Conn) {
	defer c.Close()
	if _, err := io.ReadFull(c, make([]byte, 8)); err != nil { // protocol header
		return
	}
	var writes sync.Mutex
	write := func(frame []byte) {
		writes.Lock()
		defer writes.Unlock()
		_, _ = c.Write(frame)
	}
	reply := func(channel, class, method uint16, args string) {
		payload := binary.BigEndian.AppendUint16(nil, class)
		payload = binary.BigEndian.AppendUint16(payload, method)
		write(amqpFrame(1, channel, append(payload, args...)))
	}
	reply(0, 10, 10, "\x00\x09\x00\x00\x00\x00\x00\x00\x00\x05PLAIN\x00\x00\x00\x05en_US") // connection.start

	done := make(chan struct{})
	defer close(done)
	go func() { // the client gives up on a server that sends nothing
		for {
			select {
			case <-done:
				return
			case <-time.After(3 * time.Second):
				write(amqpFrame(8, 0, nil))
			}
		}
	}()

	consumers := make(map[uint16]int)
	defer func() {
		for _, n := range consumers {
			b.add(&b.consumers, -n)
		}
	}()
	uncommitted := make(map[uint16]int) // has an entry only for transactional channels
	for {
		kind, ch, payload, err := readAMQPFrame(c)
		if err != nil {
			return
		}
		if kind != 1 { // heartbeats and the content of messages
			continue
		}
		switch [2]uint16{binary.BigEndian.Uint16(payload), binary.BigEndian.Uint16(payload[2:])} {
		case [2]uint16{10, 11}: // connection.start-ok
			reply(0, 10, 30, "\x07\xff\x00\x02\x00\x00\x00\x0a") // connection.tune
		case [2]uint16{10, 40}: // connection.open
			reply(0, 10, 41, "\x00")
		case [2]uint16{10, 50}: // connection.close
			reply(0, 10, 51, "")
			return
		case [2]uint16{20, 10}: // channel.open
			reply(ch, 20, 11, "\x00\x00\x00\x00")
		case [2]uint16{20, 40}: // channel.close
			b.add(&b.consumers, -consumers[ch])
			delete(consumers, ch)
			delete(uncommitted, ch)
			reply(ch, 20, 41, "")
		case [2]uint16{50, 10}: // queue.declare
			reply(ch, 50, 11, "\x05queue\x00\x00\x00\x00\x00\x00\x00\x00")
		case [2]uint16{60, 10}: // basic.qos
			reply(ch, 60, 11, "")
		case [2]uint16{60, 20}: // basic.consume
			tag := payload[7+payload[6]:] // after the ticket and the queue
			tag = tag[:1+tag[0]]
			consumers[ch]++
			b.add(&b.consumers, 1)
			reply(ch, 60, 21, string(tag))
			for i := range b.deliver {
				args := binary.BigEndian.AppendUint64(tag[:len(tag):len(tag)], uint64(i+1))
				reply(ch, 60, 60, string(args)+"\x00\x00\x05queue")                 // basic.deliver
				write(amqpFrame(2, ch, append([]byte{0, 60}, make([]byte, 12)...))) // header, no body
			}
		case [2]uint16{60, 40}: // basic.publish
			if _, ok := uncommitted[ch]; ok {
				uncommitted[ch]++
			} else {
				b.add(&b.stored, 1)
			}
		case [2]uint16{90, 10}: // tx.select
			uncommitted[ch] = 0
			reply(ch, 90, 11, "")
		case [2]uint16{90, 20}: // tx.commit
			b.add(&b.stored, uncommitted[ch])
			uncommitted[ch] = 0
			reply(ch, 90, 21, "")
		case [2]uint16{90, 30}: // tx.rollback
			uncommitted[ch] = 0
			reply(ch, 90, 31, "")
		}
	}
}

func amqpFrame(kind byte, channel uint16, payload []byte) []byte {
	frame := binary.BigEndian.AppendUint16([]byte{kind}, channel)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(payload)))
	return append(append(frame, payload...), 0xCE)
}

func readAMQPFrame(r io.Reader) (kind byte, channel uint16, payload []byte, err error) {
	header := make([]byte, 7)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, 0, nil, err
	}
	payload = make([]byte, binary.BigEndian.Uint32(header[3:])+1)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, 0, nil, err
	}
	return header[0], binary.BigEndian.Uint16(header[1:]), payload[:len(payload)-1], nil
}
