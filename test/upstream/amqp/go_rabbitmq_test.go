package amqp_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/require"
	"github.com/wagslane/go-rabbitmq"
)

// ErrPublishBlocked documents: "returned when publishing is paused because the
// server blocked the connection (e.g. a resource alarm). Safe to retry later." A
// publisher learns that the pause is over only from connection.unblocked. When the
// blocked connection drops, that message never comes: the alarm belonged to the old
// connection, and the new one is not blocked. Each Publish then fails without
// sending anything until the publisher is replaced.
func TestGoRabbitMQPublishAfterBlockedConnectionDrops(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wagslane/go-rabbitmq v0.16.1, https://github.com/wagslane/go-rabbitmq/issues/251: a publisher that was blocked when its connection dropped returns ErrPublishBlocked forever")
	}
	synctest.Test(t, func(t *testing.T) {
		broker, conn := newRabbitMQ(t)
		publisher, err := rabbitmq.NewPublisher(conn, silent)
		require.NoError(t, err)
		defer publisher.Close()

		broker.send(0, 10, 60, "\x06memory") // connection.blocked
		synctest.Wait()
		require.ErrorIs(t, publisher.Publish([]byte("m"), []string{"key"}), rabbitmq.ErrPublishBlocked)

		broker.vnet.ResetConnections(broker.host.Addr())
		time.Sleep(time.Minute)
		require.NoError(t, publisher.Publish([]byte("m"), []string{"key"}))
	})
}

// NewPublisher does not close its channel when the exchange cannot be declared, and
// it returns no publisher to close. The channel manager behind it stays alive: the
// broker closes the channel, the manager opens another one and keeps it. A service
// that retries until its exchange exists collects channels until the connection has
// none left (2047 by default in RabbitMQ), which also stops the other publishers and
// consumers on that connection.
//
// The managers left behind cannot be stopped, so this test uses the real clock: a
// synctest bubble would panic instead of reporting the failure.
func TestGoRabbitMQFailedPublisherClosesChannel(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wagslane/go-rabbitmq v0.16.1, https://github.com/wagslane/go-rabbitmq/issues/252: each failed NewPublisher leaves a channel open")
	}
	broker, conn := newRabbitMQ(t)
	broker.refuseExchange.Store(true)
	for range 5 {
		_, err := rabbitmq.NewPublisher(conn, silent,
			rabbitmq.WithPublisherOptionsExchangeName("events"),
			rabbitmq.WithPublisherOptionsExchangeDeclare,
			rabbitmq.WithPublisherOptionsExchangePassive,
		)
		require.Error(t, err)
	}
	time.Sleep(50 * reconnectInterval)
	require.Zero(t, broker.channels.Load(), "open channels without a publisher")
}

// NotifyPublish documents: "NotifyPublish registers a listener for publish
// confirmations." After a reconnect the publisher accepts messages as soon as the
// new channel is open, but it adds the listener only after it has declared the
// exchange again. The confirmations of messages published in between are dropped, so
// an application that waits for them never learns that the broker has the messages.
func TestGoRabbitMQConfirmationsAfterReconnect(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wagslane/go-rabbitmq v0.16.1, not reported yet: confirmations of messages published right after a reconnect never reach NotifyPublish")
	}
	synctest.Test(t, func(t *testing.T) {
		broker, conn := newRabbitMQ(t)
		publisher, err := rabbitmq.NewPublisher(conn, silent,
			rabbitmq.WithPublisherOptionsExchangeName("events"),
			rabbitmq.WithPublisherOptionsExchangeDeclare,
		)
		require.NoError(t, err)
		defer publisher.Close()
		var confirmed atomic.Int64
		publisher.NotifyPublish(func(rabbitmq.Confirmation) { confirmed.Add(1) })

		broker.declareDelay.Store(int64(100 * time.Millisecond))
		broker.vnet.ResetConnections(broker.host.Addr())
		synctest.Wait()
		published := 0
		for start := time.Now(); time.Since(start) < time.Second; time.Sleep(time.Millisecond) {
			if publisher.Publish([]byte("m"), []string{"key"}) == nil {
				published++
			}
		}
		time.Sleep(time.Second)
		require.NotZero(t, published)
		require.EqualValues(t, published, confirmed.Load(), "confirmations")
	})
}

// Confirmation documents: "ReconnectionCount is useful in that each time it
// increments, the DeliveryTag is reset to 0, meaning you can use
// ReconnectionCount+DeliveryTag to ensure uniqueness". The count is read when the
// handler is called, not when the confirmation arrives. A confirmation from before
// the reconnect that waited for a slow handler carries the new count, the same pair
// as a message published later, so an application marks a message as stored that the
// broker may never have received.
func TestGoRabbitMQConfirmationReconnectionCount(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wagslane/go-rabbitmq v0.16.1, not reported yet: a confirmation from before a reconnect is delivered with the new ReconnectionCount")
	}
	synctest.Test(t, func(t *testing.T) {
		broker, conn := newRabbitMQ(t)
		publisher, err := rabbitmq.NewPublisher(conn, silent)
		require.NoError(t, err)
		defer publisher.Close()

		type id struct {
			reconnections int
			tag           uint64
		}
		var mu sync.Mutex
		var got []id
		publisher.NotifyPublish(func(c rabbitmq.Confirmation) {
			mu.Lock()
			got = append(got, id{c.ReconnectionCount, c.DeliveryTag})
			first := len(got) == 1
			mu.Unlock()
			if first {
				time.Sleep(time.Minute) // a slow database, for example
			}
		})

		for range 2 {
			require.NoError(t, publisher.Publish([]byte("m"), []string{"key"}))
			synctest.Wait()
		}
		broker.vnet.ResetConnections(broker.host.Addr())
		time.Sleep(2 * time.Minute)

		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, []id{{0, 1}, {0, 2}}, got, "nothing was published after the reconnect")
	})
}

// Close documents: "It waits for handler to finish before returning by default". It
// waits for the running handler, but a message that the client already holds can
// start the handler again before the consumer counts as closed. Close then returns
// while the handler is running, and its acknowledgment fails, so a message that was
// handled is delivered again.
//
// This is a race, hence the many attempts. They use the real clock, because Close
// waits on a mutex, and that stops the clock of a synctest bubble.
func TestGoRabbitMQCloseWaitsForHandler(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wagslane/go-rabbitmq v0.16.1, https://github.com/wagslane/go-rabbitmq/issues/253: Consumer.Close sometimes returns while a handler is running")
	}
	_, conn := newRabbitMQ(t)
	for attempt := range 1000 {
		consumer, err := rabbitmq.NewConsumer(conn, "queue", rabbitmq.WithConsumerOptionsLogger(silentLogger{}))
		require.NoError(t, err)
		var running atomic.Int64
		started := make(chan struct{}, 10) // one for each message
		go func() {
			_ = consumer.Run(func(rabbitmq.Delivery) rabbitmq.Action {
				running.Add(1)
				defer running.Add(-1)
				started <- struct{}{}
				time.Sleep(time.Millisecond)
				return rabbitmq.Ack
			})
		}()
		<-started
		consumer.Close()
		require.Zero(t, running.Load(), "handlers running after Close, attempt %d", attempt+1)
	}
}

const reconnectInterval = 10 * time.Millisecond

var silent = rabbitmq.WithPublisherOptionsLogger(silentLogger{})

// rabbitMQ is a broker that knows just enough for these tests: it opens channels,
// declares anything, confirms messages, and delivers ten messages to each consumer.
type rabbitMQ struct {
	vnet *wiretest.Net
	host *wiretest.Dialer // the client's host

	refuseExchange atomic.Bool  // answer exchange.declare with 404
	declareDelay   atomic.Int64 // wait before exchange.declare-ok, in nanoseconds
	channels       atomic.Int64 // open channels

	mu   sync.Mutex
	conn net.Conn // the latest connection
}

func newRabbitMQ(t *testing.T) (*rabbitMQ, *rabbitmq.Conn) {
	t.Helper()
	vnet := wiretest.NewNet(1)
	b := &rabbitMQ{vnet: vnet, host: vnet.Dialer("10.0.0.1")}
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
	conn, err := rabbitmq.NewConn("amqp://guest:guest@10.0.1.1:5672/",
		rabbitmq.WithConnectionOptionsLogger(silentLogger{}),
		rabbitmq.WithConnectionOptionsBaseReconnectInterval(reconnectInterval),
		rabbitmq.WithConnectionOptionsConfig(rabbitmq.Config{Dial: b.host.Dial}),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		_ = vnet.Close()
	})
	return b, conn
}

// send writes a method with the given arguments to the latest connection.
func (b *rabbitMQ) send(channel, class, method uint16, args string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	writeMethodFrame(b.conn, channel, class, method, []byte(args))
}

func (b *rabbitMQ) serve(c net.Conn) {
	defer c.Close()
	serveAMQPHandshake(c, 0)
	b.mu.Lock()
	b.conn = c
	b.mu.Unlock()

	var writes sync.Mutex
	reply := func(channel, class, method uint16, args []byte) {
		writes.Lock()
		defer writes.Unlock()
		writeMethodFrame(c, channel, class, method, args)
	}
	done := make(chan struct{})
	defer close(done)
	go func() { // the client gives up on a server that sends nothing
		for {
			select {
			case <-done:
				return
			case <-time.After(5 * time.Second):
				writes.Lock()
				_, _ = c.Write([]byte{8, 0, 0, 0, 0, 0, 0, 0xCE}) // heartbeat
				writes.Unlock()
			}
		}
	}()

	open := make(map[uint16]bool)
	defer func() { b.channels.Add(-int64(len(open))) }()
	confirms := make(map[uint16]bool)
	tags := make(map[uint16]uint64)
	for {
		frame, ch, payload, err := readAMQPFrameFull(c)
		if err != nil {
			return
		}
		if frame != 1 { // the content of a message
			continue
		}
		switch [2]uint16{binary.BigEndian.Uint16(payload), binary.BigEndian.Uint16(payload[2:])} {
		case [2]uint16{10, 50}: // connection.close
			reply(0, 10, 51, nil)
			_, _ = io.Copy(io.Discard, c)
			return
		case [2]uint16{20, 10}: // channel.open
			open[ch] = true
			b.channels.Add(1)
			reply(ch, 20, 11, []byte{0, 0, 0, 0})
		case [2]uint16{20, 40}: // channel.close
			reply(ch, 20, 41, nil)
			b.forget(open, ch)
			delete(confirms, ch)
			delete(tags, ch)
		case [2]uint16{40, 10}: // exchange.declare
			if b.refuseExchange.Load() {
				reply(ch, 20, 40, []byte("\x01\x94\x09NOT_FOUND\x00\x28\x00\x0a")) // channel.close, 404
				b.forget(open, ch)
				continue
			}
			go func() {
				time.Sleep(time.Duration(b.declareDelay.Load()))
				reply(ch, 40, 11, nil)
			}()
		case [2]uint16{60, 10}: // basic.qos
			reply(ch, 60, 11, nil)
		case [2]uint16{50, 10}: // queue.declare
			reply(ch, 50, 11, []byte("\x05queue\x00\x00\x00\x00\x00\x00\x00\x00"))
		case [2]uint16{60, 20}: // basic.consume
			tag := payload[7+payload[6]:] // after the ticket and the queue
			tag = tag[:1+tag[0]]
			reply(ch, 60, 21, tag)
			for i := range uint64(10) {
				args := binary.BigEndian.AppendUint64(bytes.Clone(tag), i+1)
				reply(ch, 60, 60, append(args, "\x00\x00\x05queue"...)) // basic.deliver
				writes.Lock()
				_, _ = c.Write(append([]byte{2, byte(ch >> 8), byte(ch), 0, 0, 0, 14, 0, 60}, "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xCE"...)) // header, no body
				writes.Unlock()
			}
		case [2]uint16{85, 10}: // confirm.select
			confirms[ch] = true
			reply(ch, 85, 11, nil)
		case [2]uint16{60, 40}: // basic.publish
			if confirms[ch] {
				tags[ch]++
				reply(ch, 60, 80, append(binary.BigEndian.AppendUint64(nil, tags[ch]), 0)) // basic.ack
			}
		}
	}
}

func (b *rabbitMQ) forget(open map[uint16]bool, ch uint16) {
	if open[ch] {
		delete(open, ch)
		b.channels.Add(-1)
	}
}

type silentLogger struct{}

func (silentLogger) Fatalf(string, ...any) {}
func (silentLogger) Errorf(string, ...any) {}
func (silentLogger) Warnf(string, ...any)  {}
func (silentLogger) Infof(string, ...any)  {}
func (silentLogger) Debugf(string, ...any) {}
