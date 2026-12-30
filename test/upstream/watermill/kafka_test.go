package watermill_test

import (
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
)

// Sarama documents about Consumer.Return: "If they are set to true, you must read from
// them to prevent deadlock." DefaultSaramaSubscriberConfig sets Return.Errors, but a
// subscriber without a consumer group never reads the errors. Each failed attempt to
// reach the broker adds one, and when the channel is full, the partition is blocked
// for good. With the default settings that takes 256 errors, so many short outages or
// one of about twelve minutes. This test uses a smaller channel and shorter waits.
func TestKafkaPartitionAfterOutage(t *testing.T) {
	for _, tt := range []struct {
		name   string
		outage time.Duration
	}{
		{name: "short outage", outage: 200 * time.Millisecond},
		{name: "long outage", outage: 3 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.outage > time.Second && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-kafka v3.1.4, https://github.com/ThreeDotsLabs/watermill/issues/726: a subscriber without a consumer group stops for good once its unread errors fill a channel")
			}
			k := newKafka(t, 1)
			messages := k.subscribe(t, func(config *sarama.Config) {
				config.ChannelBufferSize = 4
				config.Consumer.Retry.Backoff = 100 * time.Millisecond
				config.Metadata.Retry.Max = 0
			})
			k.publish(t, 0, "before")
			assert.Equal(t, "before", nextUUID(messages))

			k.vnet.RefuseDials(k.host.Addr())
			k.vnet.ResetConnections(k.host.Addr())
			time.Sleep(tt.outage)
			k.vnet.AllowDials(k.host.Addr())

			k.publish(t, 0, "after")
			assert.Equal(t, "after", nextUUID(messages))
		})
	}
}

// SubscriberConfig.ConsumerGroup documents: "When empty, all messages from all
// partitions will be returned." Sarama ends a partition whose offset is out of range,
// for example because the consumer fell behind the retention of the topic. The
// subscriber starts again only when all of its partitions have ended, so one partition
// of several stays silent for good. The log only has an error about closing its consumer.
func TestKafkaPartitionOffsetOutOfRange(t *testing.T) {
	for _, tt := range []struct {
		name    string
		deleted int64
	}{
		{name: "in range"},
		{name: "out of range", deleted: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.deleted > 0 && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-kafka v3.1.4, https://github.com/ThreeDotsLabs/watermill/issues/727: a subscriber without a consumer group never consumes a partition again after its offset was out of range")
			}
			k := newKafka(t, 2)
			messages := k.subscribe(t, func(*sarama.Config) {})
			k.publish(t, 0, "read")
			assert.Equal(t, "read", nextUUID(messages))

			k.vnet.RefuseDials(k.host.Addr())
			k.vnet.ResetConnections(k.host.Addr())
			k.publish(t, 0, "expired")
			k.publish(t, 0, "kept")
			if tt.deleted > 0 {
				require.NoError(t, k.admin.DeleteRecords("topic", map[int32]int64{0: tt.deleted}))
			}
			k.vnet.AllowDials(k.host.Addr())
			time.Sleep(10 * time.Second) // more than the backoffs of Sarama and the subscriber

			k.publish(t, 0, "later")
			for uuid := ""; uuid != "later"; {
				uuid = nextUUID(messages)
				if uuid == "nothing" {
					t.Fatal("partition 0 is not consumed any more")
				}
			}
		})
	}
}

// nextUUID acks the next message. It gives up after ten seconds.
func nextUUID(messages <-chan *message.Message) string {
	select {
	case msg := <-messages:
		msg.Ack()
		return msg.UUID
	case <-time.After(10 * time.Second):
		return "nothing"
	}
}

// kafkaBroker is one broker with the topic "topic". Its tests use the real clock,
// because Sarama holds a mutex during I/O, which stops the clock of synctest.
type kafkaBroker struct {
	vnet     *wiretest.Net
	host     *wiretest.Dialer // the subscriber's host
	admin    sarama.ClusterAdmin
	producer sarama.SyncProducer
}

func newKafka(t *testing.T, partitions int32) *kafkaBroker {
	vnet := wiretest.NewNet(1)
	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(partitions, "topic"),
		kfake.ListenFn(func(network, _ string) (net.Listener, error) {
			return vnet.Listen(network, "10.0.1.1:9092")
		}),
	)
	require.NoError(t, err)
	k := &kafkaBroker{vnet: vnet, host: vnet.Dialer("10.0.0.1")}

	config := saramaConfig(sarama.NewConfig(), vnet.Dialer("10.0.0.2"))
	config.Producer.Return.Successes = true
	config.Producer.Partitioner = sarama.NewManualPartitioner
	k.producer, err = sarama.NewSyncProducer([]string{"10.0.1.1:9092"}, config)
	require.NoError(t, err)
	k.admin, err = sarama.NewClusterAdmin([]string{"10.0.1.1:9092"}, config)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, k.producer.Close())
		assert.NoError(t, k.admin.Close())
		cluster.Close()
		_ = vnet.Close()
	})
	return k
}

func saramaConfig(config *sarama.Config, dialer *wiretest.Dialer) *sarama.Config {
	config.Net.Proxy.Enable = true
	config.Net.Proxy.Dialer = dialer
	return config
}

// subscribe subscribes without a consumer group. The settings are the default ones,
// changed by change.
func (k *kafkaBroker) subscribe(t *testing.T, change func(*sarama.Config)) <-chan *message.Message {
	config := saramaConfig(kafka.DefaultSaramaSubscriberConfig(), k.host)
	change(config)
	sub, err := kafka.NewSubscriber(kafka.SubscriberConfig{
		Brokers:               []string{"10.0.1.1:9092"},
		OverwriteSaramaConfig: config,
	}, watermill.NopLogger{})
	require.NoError(t, err)
	messages, err := sub.Subscribe(t.Context(), "topic")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, sub.Close()) })
	time.Sleep(time.Second)
	return messages
}

func (k *kafkaBroker) publish(t *testing.T, partition int32, uuid string) {
	msg, err := kafka.DefaultMarshaler{}.Marshal("topic", message.NewMessage(uuid, []byte(strconv.Itoa(int(partition)))))
	require.NoError(t, err)
	msg.Partition = partition
	_, _, err = k.producer.SendMessage(msg)
	require.NoError(t, err)
}
