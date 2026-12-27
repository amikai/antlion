package pulsar_test

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in apache/pulsar-client-go v0.21.0, " + issue + ": " + symptom)
	}
}

const topicName = "persistent://public/default/t"

func newClient(t *testing.T, srv *server) pulsar.Client {
	logger, _ := test.NewNullLogger()
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:              srv.url(),
		OperationTimeout: 3 * time.Second,
		Logger:           log.NewLoggerWithLogrus(logger),
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func newProducer(t *testing.T, client pulsar.Client, options pulsar.ProducerOptions) pulsar.Producer {
	options.DisableBatching = true
	producer, err := client.CreateProducer(options)
	require.NoError(t, err)
	return producer
}

func subscribe(t *testing.T, client pulsar.Client, options pulsar.ConsumerOptions) pulsar.Consumer {
	options.Topic = topicName
	options.SubscriptionName = "s"
	consumer, err := client.Subscribe(options)
	require.NoError(t, err)
	return consumer
}

func send(t *testing.T, producer pulsar.Producer, payload string) {
	t.Helper()
	_, err := producer.Send(t.Context(), &pulsar.ProducerMessage{Payload: []byte(payload)})
	require.NoError(t, err)
}

// receive returns the next n messages, or fewer if none arrives for 3 seconds.
func receive(t *testing.T, consumer pulsar.Consumer, n int) []pulsar.Message {
	var messages []pulsar.Message
	for range n {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		m, err := consumer.Receive(ctx)
		cancel()
		if err != nil {
			break
		}
		messages = append(messages, m)
	}
	return messages
}

// The documentation of Consumer.Seek says: "Seek resets the subscription
// associated with this consumer to a specific message id."
//
// The client drops each message at or before the last cumulative ack as a
// duplicate. Seek forgets that ack only if it has not been sent yet, and it is
// sent after 100ms. After a later Seek to an older message, the broker delivers
// the messages again and the client drops them without a word.
func TestPulsarSeekAfterAckCumulative(t *testing.T) {
	for name, cumulative := range map[string]bool{"AckCumulative": true, "control: Ack": false} {
		t.Run(name, func(t *testing.T) {
			if cumulative {
				skipUpstreamBug(t, "https://github.com/apache/pulsar-client-go/issues/1764", "after AckCumulative and Seek back, the consumer drops the messages up to the ack")
			}
			client := newClient(t, newServer(t))
			consumer := subscribe(t, client, pulsar.ConsumerOptions{Type: pulsar.Exclusive})
			producer := newProducer(t, client, pulsar.ProducerOptions{Topic: topicName})
			for i := range 5 {
				send(t, producer, strconv.Itoa(i))
			}
			messages := receive(t, consumer, 5)
			require.Len(t, messages, 5)
			if cumulative {
				require.NoError(t, consumer.AckCumulative(messages[4]))
			} else {
				for _, m := range messages {
					require.NoError(t, consumer.Ack(m))
				}
			}
			time.Sleep(500 * time.Millisecond) // the ack is sent after 100ms

			require.NoError(t, consumer.SeekByTime(time.Now().Add(-time.Hour)))
			assert.Len(t, receive(t, consumer, 5), 5, "messages after the seek")
		})
	}
}

// A broker refuses a message with a longer delay than its namespace allows. The
// client then forgets the producer, but the producer does not notice. It goes
// on sending, the broker stores the messages, and the client ignores the
// receipts. Each Send fails with a timeout. A reconnect does not help, because
// the client no longer tells the producer that the connection closed.
func TestPulsarProducerUnusableAfterRefusedMessage(t *testing.T) {
	for name, delay := range map[string]time.Duration{"refused": time.Hour, "control: accepted": time.Second} {
		t.Run(name, func(t *testing.T) {
			if delay > time.Minute {
				skipUpstreamBug(t, "https://github.com/apache/pulsar-client-go/issues/1765", "after one refused message, each Send of the producer times out although the message is stored")
			}
			srv := newServer(t)
			srv.maxDelay = time.Minute
			producer := newProducer(t, newClient(t, srv), pulsar.ProducerOptions{Topic: topicName, SendTimeout: time.Second})
			_, err := producer.Send(t.Context(), &pulsar.ProducerMessage{Payload: []byte("delayed"), DeliverAfter: delay})
			require.Equal(t, delay > time.Minute, err != nil, "error of the delayed message: %v", err)

			before := srv.stored(topicName)
			_, err = producer.Send(t.Context(), &pulsar.ProducerMessage{Payload: []byte("next")})
			assert.NoError(t, err)
			assert.Equal(t, before+1, srv.stored(topicName), "stored messages")
		})
	}
}

// ReconsumeLater sends the message to the retry topic and then acks it. The ack
// runs on the goroutine that reads the connection. With AckWithResponse it waits
// there for a response that only this goroutine can read, so nothing on the
// connection moves until OperationTimeout, 30 seconds by default. All producers
// and consumers of a client share one connection to a broker by default.
func TestPulsarReconsumeLaterBlocksConnection(t *testing.T) {
	for name, withResponse := range map[string]bool{"AckWithResponse": true, "control": false} {
		t.Run(name, func(t *testing.T) {
			if withResponse {
				skipUpstreamBug(t, "https://github.com/apache/pulsar-client-go/issues/1766", "with AckWithResponse, each ReconsumeLater blocks the connection until OperationTimeout")
			}
			srv := newServer(t)
			client := newClient(t, srv)
			consumer := subscribe(t, client, pulsar.ConsumerOptions{
				Type:            pulsar.Shared,
				RetryEnable:     true,
				DLQ:             &pulsar.DLQPolicy{MaxDeliveries: 5},
				AckWithResponse: withResponse,
			})
			other := newProducer(t, client, pulsar.ProducerOptions{Topic: "persistent://public/default/other"})
			send(t, newProducer(t, client, pulsar.ProducerOptions{Topic: topicName}), "m")
			messages := receive(t, consumer, 1)
			require.Len(t, messages, 1)

			consumer.ReconsumeLater(messages[0], time.Hour)
			require.Eventually(t, func() bool {
				return srv.stored("persistent://public/default/t-s-RETRY") == 1
			}, 2*time.Second, time.Millisecond)
			time.Sleep(100 * time.Millisecond) // the client has the receipt now
			start := time.Now()
			send(t, other, "unrelated")
			assert.Less(t, time.Since(start), time.Second, "time to send to another topic")
		})
	}
}

// The documentation of AckWithResponse says: "When set to true, the error
// information returned by the Ack method contains the return value of the Ack
// Command processed by the Broker side".
//
// For a message in chunks, Ack only queues the acks of the chunks and returns
// nil. The caller does not learn that the broker refused them or never got them.
func TestPulsarAckWithResponseOfChunkedMessage(t *testing.T) {
	for name, size := range map[string]int{"3 chunks": 250, "control: 1 chunk": 50} {
		t.Run(name, func(t *testing.T) {
			if size > 100 {
				skipUpstreamBug(t, "https://github.com/apache/pulsar-client-go/issues/1768", "with AckWithResponse, Ack of a chunked message returns nil when the broker refuses the ack")
			}
			srv := newServer(t)
			srv.refuseAck = true
			client := newClient(t, srv)
			consumer := subscribe(t, client, pulsar.ConsumerOptions{Type: pulsar.Shared, AckWithResponse: true})
			producer := newProducer(t, client, pulsar.ProducerOptions{Topic: topicName, EnableChunking: true, ChunkMaxMessageSize: 100})
			send(t, producer, string(make([]byte, size)))
			messages := receive(t, consumer, 1)
			require.Len(t, messages, 1)
			assert.ErrorContains(t, consumer.Ack(messages[0]), "refused")
		})
	}
}

// brokenCrypto fails to decrypt until it is repaired.
type brokenCrypto struct{ repaired atomic.Bool }

func (*brokenCrypto) AddPublicKeyCipher([]string, crypto.KeyReader) error { return nil }
func (*brokenCrypto) RemoveKeyCipher(string) bool                         { return true }

func (*brokenCrypto) Encrypt(_ []string, _ crypto.KeyReader, m crypto.MessageMetadataSupplier, payload []byte) ([]byte, error) {
	m.UpsertEncryptionKey(*crypto.NewEncryptionKeyInfo("key", []byte("key"), nil))
	return payload, nil
}

func (c *brokenCrypto) Decrypt(_ crypto.MessageMetadataSupplier, payload []byte, _ crypto.KeyReader) ([]byte, error) {
	if !c.repaired.Load() {
		return nil, errors.New("the key store is down")
	}
	return payload, nil
}

type noKeys struct{ crypto.KeyReader }

// The documentation of ConsumerCryptoFailureActionFail, the default, says: "this
// is the default option to fail consume messages until crypto succeeds."
//
// Each message that cannot be decrypted uses up one place in the receiver queue
// for good, and so does each redelivery. After ReceiverQueueSize failures the
// client asks for no more messages, also when the crypto works again.
func TestPulsarConsumerStopsAfterDecryptionFailures(t *testing.T) {
	for name, queueSize := range map[string]int{"small queue": 5, "control: large queue": 1000} {
		t.Run(name, func(t *testing.T) {
			if queueSize == 5 {
				skipUpstreamBug(t, "https://github.com/apache/pulsar-client-go/issues/1767", "after ReceiverQueueSize decryption failures the consumer receives nothing more")
			}
			client := newClient(t, newServer(t))
			broken := &brokenCrypto{}
			consumer := subscribe(t, client, pulsar.ConsumerOptions{
				Type:                pulsar.Shared,
				ReceiverQueueSize:   queueSize,
				NackRedeliveryDelay: 500 * time.Millisecond,
				Decryption:          &pulsar.MessageDecryptionInfo{KeyReader: noKeys{}, MessageCrypto: broken},
			})
			encrypted := newProducer(t, client, pulsar.ProducerOptions{
				Topic:      topicName,
				Encryption: &pulsar.ProducerEncryptionInfo{KeyReader: noKeys{}, MessageCrypto: broken, Keys: []string{"key"}},
			})
			for range 5 {
				send(t, encrypted, "secret")
			}
			time.Sleep(200 * time.Millisecond) // the consumer has tried each of them
			broken.repaired.Store(true)
			assert.Len(t, receive(t, consumer, 5), 5)
		})
	}
}
