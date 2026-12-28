package kafka_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The Sarama tests use the real clock. Sarama holds a mutex while it waits for a
// broker, and that stops the clock of a synctest bubble.

const saramaClientIP = "10.0.0.1"

// saramaTimeout is the dial and read timeout of the clients.
const saramaTimeout = 3 * time.Second

// saramaDialer implements the proxy.Dialer that sarama.Config accepts. Sarama
// does not pass Net.DialTimeout on to it.
type saramaDialer struct{ dialer *wiretest.Dialer }

func (d saramaDialer) Dial(network, addr string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), saramaTimeout)
	defer cancel()
	return d.dialer.DialContext(ctx, network, addr)
}

// saramaCluster runs three mock brokers with the IDs 1 to 3.
type saramaCluster struct {
	t       *testing.T
	vnet    *wiretest.Net
	client  *wiretest.Dialer
	brokers [3]*sarama.MockBroker
}

func saramaBrokerIP(id int32) string { return fmt.Sprintf("10.0.1.%d", id) }

func newSaramaCluster(t *testing.T) *saramaCluster {
	vnet := wiretest.NewNet(1)
	c := &saramaCluster{t: t, vnet: vnet, client: vnet.Dialer(saramaClientIP)}
	t.Cleanup(func() { c.vnet.Close() })
	for id := int32(1); id <= 3; id++ {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, b := range c.brokers {
			if b != nil {
				b.Close()
			}
		}
	})
	return c
}

func (c *saramaCluster) start(id int32) {
	ln := c.vnet.MustListen("tcp", saramaBrokerIP(id)+":9092")
	c.brokers[id-1] = sarama.NewMockBrokerListener(c.t, id, ln)
}

func (c *saramaCluster) stop(id int32) {
	if b := c.brokers[id-1]; b != nil {
		c.brokers[id-1] = nil
		b.Close()
	}
}

func (c *saramaCluster) broker(id int32) *sarama.MockBroker { return c.brokers[id-1] }

func (c *saramaCluster) config() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.ApiVersionsRequest = false // MockBroker advertises only two APIs
	cfg.Net.ReadTimeout = saramaTimeout
	cfg.Net.Proxy.Enable = true
	cfg.Net.Proxy.Dialer = saramaDialer{c.client}
	return cfg
}

// metadata names broker leaders[topic] as the leader of partition 0 of each topic.
func (c *saramaCluster) metadata(leaders map[string]int32) *sarama.MockMetadataResponse {
	res := sarama.NewMockMetadataResponse(c.t).SetController(1)
	for _, b := range c.brokers {
		res.SetBroker(b.Addr(), b.BrokerID())
	}
	for topic, id := range leaders {
		res.SetLeader(topic, 0, id)
	}
	return res
}

func (c *saramaCluster) emptyTopic(topic string) *sarama.MockOffsetResponse {
	return sarama.NewMockOffsetResponse(c.t).
		SetOffset(topic, 0, sarama.OffsetOldest, 0).
		SetOffset(topic, 0, sarama.OffsetNewest, 0)
}

func TestSaramaSendWithAnsweringBrokers(t *testing.T) {
	testSaramaSendDuringFetch(t, false)
}

// Client.LeastLoadedBroker documents that it "retrieves broker that has the least
// responses pending". While one broker owes a reply, the other two have none
// pending, so a metadata refresh must go to one of them. Instead it waits for the
// silent broker, up to Net.ReadTimeout (30 seconds by default), because counting
// the pending responses needs the lock that the waiting request holds. A message
// for a topic that the client has not used yet waits as long, although the leader
// of that topic answers.
func TestSaramaSendWithSilentBroker(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug: https://github.com/IBM/sarama/issues/3938")
	}
	testSaramaSendDuringFetch(t, true)
}

// testSaramaSendDuringFetch consumes from broker 3 and then sends a message to
// broker 1 with the same client.
func testSaramaSendDuringFetch(t *testing.T, silent bool) {
	c := newSaramaCluster(t)
	for _, b := range c.brokers {
		b.SetLatency(10 * time.Millisecond) // the mock does not wait for MaxWaitTime
		b.SetHandlerByMap(map[string]sarama.MockResponse{
			"MetadataRequest": c.metadata(map[string]int32{"consumed": 3, "produced": 1}),
			"OffsetRequest":   c.emptyTopic("consumed"),
			"FetchRequest":    sarama.NewMockFetchResponse(t, 1),
			"ProduceRequest":  sarama.NewMockProduceResponse(t),
		})
	}

	cfg := c.config()
	cfg.Metadata.Full = false // the client learns about a topic when it uses it
	cfg.Producer.Return.Successes = true
	client, err := sarama.NewClient([]string{c.broker(1).Addr()}, cfg)
	require.NoError(t, err)
	defer client.Close()

	consumer, err := sarama.NewConsumerFromClient(client)
	require.NoError(t, err)
	defer consumer.Close()
	partition, err := consumer.ConsumePartition("consumed", 0, sarama.OffsetOldest)
	require.NoError(t, err)
	defer partition.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	require.NoError(t, err)
	defer producer.Close()

	if silent {
		from := &net.TCPAddr{IP: net.ParseIP(saramaBrokerIP(3))}
		to := c.client.Addr()
		c.vnet.Hold(from, to)
		defer c.vnet.Release(from, to)
	}
	time.Sleep(500 * time.Millisecond) // the consumer now has a fetch in flight

	start := time.Now()
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{Topic: "produced", Value: sarama.StringEncoder("hello")})
	require.NoError(t, err)
	assert.Less(t, time.Since(start), saramaTimeout/3, "sending to a healthy broker waited for another broker")
}

// sessionHandler reports the end of a consumer group session.
type sessionHandler struct {
	started chan struct{}
	ended   chan error
}

func (h *sessionHandler) Setup(sarama.ConsumerGroupSession) error {
	h.started <- struct{}{}
	return nil
}

func (h *sessionHandler) Cleanup(s sarama.ConsumerGroupSession) error {
	h.ended <- context.Cause(s.Context())
	return nil
}

func (h *sessionHandler) ConsumeClaim(_ sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for range claim.Messages() {
	}
	return nil
}

func TestSaramaGroupHeartbeat(t *testing.T) {
	testSaramaGroupSession(t, 0)
}

// Metadata.Retry.Max (3 by default) and Metadata.Retry.Backoff (250ms) are the
// retry settings of the heartbeat loop. When the coordinator answers that it has
// moved, the loop waits for the backoff between attempts. When the connection
// fails it does not wait, so it uses up all attempts in about a millisecond.
// The documentation does not say that a connection error skips the backoff. The
// harm: a coordinator that is away for a moment ends the session, although the
// group would keep the member for Consumer.Group.Session.Timeout (10 seconds).
// Every claim stops, and the member has to join again, which rebalances the group.
func TestSaramaGroupHeartbeatCoordinatorRestart(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in IBM/sarama v1.62.0, not reported yet: a coordinator that refuses connections for a moment ends the consumer group session, because heartbeats are retried without a backoff")
	}
	testSaramaGroupSession(t, 300*time.Millisecond)
}

// testSaramaGroupSession joins a group, takes its coordinator away for the given
// time, and expects the session to go on.
func testSaramaGroupSession(t *testing.T, outage time.Duration) {
	c := newSaramaCluster(t)
	c.broker(1).SetLatency(10 * time.Millisecond) // the mock does not wait for MaxWaitTime
	serve := func(b *sarama.MockBroker) {
		b.SetHandlerByMap(map[string]sarama.MockResponse{
			"MetadataRequest": c.metadata(map[string]int32{"topic": 1}),
			"OffsetRequest":   c.emptyTopic("topic"),
			"FetchRequest":    sarama.NewMockFetchResponse(t, 1),
			"FindCoordinatorRequest": sarama.NewMockFindCoordinatorResponse(t).
				SetCoordinator(sarama.CoordinatorGroup, "group", c.broker(2)),
			"JoinGroupRequest": sarama.NewMockJoinGroupResponse(t).
				SetGroupProtocol(sarama.RangeBalanceStrategyName),
			"SyncGroupRequest": sarama.NewMockSyncGroupResponse(t).
				SetMemberAssignment(&sarama.ConsumerGroupMemberAssignment{
					Topics: map[string][]int32{"topic": {0}},
				}),
			"HeartbeatRequest": sarama.NewMockHeartbeatResponse(t),
			"OffsetFetchRequest": sarama.NewMockOffsetFetchResponse(t).
				SetOffset("group", "topic", 0, 0, "", sarama.ErrNoError).
				SetError(sarama.ErrNoError),
			"LeaveGroupRequest": sarama.NewMockLeaveGroupResponse(t),
		})
	}
	for _, b := range c.brokers {
		serve(b)
	}

	cfg := c.config()
	cfg.Consumer.Group.Heartbeat.Interval = 100 * time.Millisecond
	group, err := sarama.NewConsumerGroup([]string{c.broker(1).Addr()}, "group", cfg)
	require.NoError(t, err)
	defer group.Close()

	ctx, cancel := context.WithCancel(t.Context())
	h := &sessionHandler{started: make(chan struct{}, 1), ended: make(chan error, 1)}
	consumed := make(chan error, 1)
	go func() { consumed <- group.Consume(ctx, []string{"topic"}, h) }()
	defer func() {
		cancel()
		<-consumed
	}()
	select {
	case <-h.started:
	case err := <-consumed:
		consumed <- err
		t.Fatalf("Consume returned before the session started: %v", err)
	}

	if outage > 0 {
		c.stop(2)
		time.Sleep(outage)
		c.start(2)
		serve(c.broker(2))
	}
	select {
	case cause := <-h.ended:
		t.Errorf("the session ended: %v", cause)
	case <-time.After(1500 * time.Millisecond):
	}
}
