package examples_test

import (
	"context"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	kafkaTopic = "events"
	kafkaGroup = "workers"
)

func TestKafkaKfakeBrokerOutageAndRebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)

		brokerAddrs := []string{
			"10.0.1.1:9092",
			"10.0.1.2:9092",
			"10.0.1.3:9092",
		}
		var nextBroker atomic.Int32
		cluster, err := kfake.NewCluster(
			kfake.NumBrokers(3),
			kfake.Ports(9092, 9092, 9092),
			kfake.SeedTopics(4, kafkaTopic),
			kfake.ListenFn(func(network, _ string) (net.Listener, error) {
				idx := int(nextBroker.Add(1) - 1)
				return vnet.Listen(network, brokerAddrs[idx])
			}),
		)
		require.NoError(t, err)

		require.Len(t, cluster.PartitionInfos(kafkaTopic), 4)
		require.Equal(t, 3, cluster.TopicInfo(kafkaTopic).NumReplicas)

		tracker := newKafkaOwnershipTracker()
		c1 := newKafkaGroupMember(t, vnet, brokerAddrs, "10.0.0.1", "member-1", tracker)
		c2 := newKafkaGroupMember(t, vnet, brokerAddrs, "10.0.0.2", "member-2", tracker)
		producer := newKafkaProducer(t, vnet, brokerAddrs, "10.0.0.10")

		defer func() {
			vnet.HealAll()
			producer.Close()
			c1.close()
			c2.close()
			cluster.Close()
			_ = vnet.Close()
		}()

		require.True(t, kafkaWaitUntil(30*time.Second, func() bool {
			return len(tracker.ownedBy("member-1")) == 2 && len(tracker.ownedBy("member-2")) == 2
		}))
		assert.Equal(t, []int32{0, 1, 2, 3}, tracker.allOwned())
		require.Empty(t, tracker.overlaps())

		batch1 := kafkaProduceBatch(t, producer, "batch-1", 8)
		require.True(t, kafkaWaitUntil(15*time.Second, func() bool {
			return tracker.receivedAll(batch1)
		}))
		kafkaCommitMember(t, c1.client)
		kafkaCommitMember(t, c2.client)

		vnet.Isolate(&net.IPAddr{IP: net.IPv4(10, 0, 1, 1)})
		vnet.Isolate(&net.IPAddr{IP: net.IPv4(10, 0, 0, 2)})
		// kfake brokers share in-memory state without inter-broker TCP heartbeats, so shift leadership off node 0 alongside Isolate.
		kafkaFailoverIsolatedBroker(t, cluster, 0)

		require.True(t, kafkaWaitUntil(45*time.Second, func() bool {
			return slices.Equal(tracker.ownedBy("member-1"), []int32{0, 1, 2, 3}) &&
				len(tracker.ownedBy("member-2")) == 0
		}))
		require.Empty(t, tracker.overlaps())

		batch2 := kafkaProduceBatch(t, producer, "batch-2", 8)
		require.True(t, kafkaWaitUntil(20*time.Second, func() bool {
			return tracker.memberReceivedAll("member-1", batch2)
		}))
		kafkaCommitMember(t, c1.client)

		vnet.HealAll()
		require.True(t, kafkaWaitUntil(45*time.Second, func() bool {
			return len(tracker.ownedBy("member-1")) == 2 && len(tracker.ownedBy("member-2")) == 2
		}))
		assert.Equal(t, []int32{0, 1, 2, 3}, tracker.allOwned())
		assert.Empty(t, tracker.overlaps())
	})
}

type kafkaOwnershipTracker struct {
	mu           sync.Mutex
	byPartition  map[int32]map[string]bool
	overlapNotes []string
	received     map[string]string
}

func newKafkaOwnershipTracker() *kafkaOwnershipTracker {
	return &kafkaOwnershipTracker{
		byPartition: make(map[int32]map[string]bool),
		received:    make(map[string]string),
	}
}

func (o *kafkaOwnershipTracker) assign(member string, partitions []int32) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, p := range partitions {
		holders := o.byPartition[p]
		if holders == nil {
			holders = make(map[string]bool)
			o.byPartition[p] = holders
		}
		for existing := range holders {
			o.overlapNotes = append(o.overlapNotes, fmt.Sprintf("partition %d owned by %s and %s", p, existing, member))
		}
		holders[member] = true
	}
}

func (o *kafkaOwnershipTracker) release(member string, partitions []int32) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, p := range partitions {
		delete(o.byPartition[p], member)
	}
}

func (o *kafkaOwnershipTracker) recordFetch(member, value string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.received[value] = member
}

func (o *kafkaOwnershipTracker) ownedBy(member string) []int32 {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []int32
	for p, holders := range o.byPartition {
		if holders[member] {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

func (o *kafkaOwnershipTracker) allOwned() []int32 {
	o.mu.Lock()
	defer o.mu.Unlock()
	set := make(map[int32]bool)
	for p, holders := range o.byPartition {
		if len(holders) > 0 {
			set[p] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
}

func (o *kafkaOwnershipTracker) overlaps() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.overlapNotes)
}

func (o *kafkaOwnershipTracker) receivedAll(values []string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, v := range values {
		if _, ok := o.received[v]; !ok {
			return false
		}
	}
	return true
}

func (o *kafkaOwnershipTracker) memberReceivedAll(member string, values []string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, v := range values {
		if o.received[v] != member {
			return false
		}
	}
	return true
}

type kafkaMemberRunner struct {
	client *kgo.Client
	cancel context.CancelFunc
	done   chan struct{}
}

func newKafkaGroupMember(
	t *testing.T,
	vnet *wiretest.Net,
	brokers []string,
	ip, memberName string,
	tracker *kafkaOwnershipTracker,
) *kafkaMemberRunner {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(kafkaGroup),
		kgo.ConsumeTopics(kafkaTopic),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.SessionTimeout(15*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		kgo.RequestTimeoutOverhead(time.Second),
		kgo.RetryTimeout(4*time.Second),
		kgo.RequestRetries(2),
		kgo.FetchMaxWait(time.Second),
		kgo.DisableAutoCommit(),
		kgo.DisableClientMetrics(),
		kgo.Dialer(kafkaDialer(vnet, ip, time.Second)),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			tracker.assign(memberName, assigned[kafkaTopic])
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			tracker.release(memberName, revoked[kafkaTopic])
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			tracker.release(memberName, lost[kafkaTopic])
		}),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			fetches := cl.PollFetches(ctx)
			fetches.EachRecord(func(r *kgo.Record) {
				tracker.recordFetch(memberName, string(r.Value))
			})
		}
	}()
	return &kafkaMemberRunner{client: cl, cancel: cancel, done: done}
}

func (m *kafkaMemberRunner) close() {
	m.cancel()
	m.client.Close()
	<-m.done
}

func newKafkaProducer(t *testing.T, vnet *wiretest.Net, brokers []string, ip string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequestTimeoutOverhead(time.Second),
		kgo.RecordDeliveryTimeout(15*time.Second),
		kgo.DisableClientMetrics(),
		kgo.Dialer(kafkaDialer(vnet, ip, time.Second)),
	)
	require.NoError(t, err)
	return cl
}

func kafkaProduceBatch(t *testing.T, producer *kgo.Client, prefix string, count int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	records := make([]*kgo.Record, count)
	values := make([]string, count)
	for i := range count {
		key := fmt.Sprintf("key-%d", i)
		val := fmt.Sprintf("%s-record-%d", prefix, i)
		values[i] = val
		records[i] = &kgo.Record{
			Topic: kafkaTopic,
			Key:   []byte(key),
			Value: []byte(val),
		}
	}
	require.NoError(t, producer.ProduceSync(ctx, records...).FirstErr())
	return values
}

func kafkaCommitMember(t *testing.T, cl *kgo.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, cl.CommitUncommittedOffsets(ctx))
}

func kafkaFailoverIsolatedBroker(t *testing.T, cluster *kfake.Cluster, isolatedNode int32) {
	t.Helper()
	for p := range int32(4) {
		if cluster.LeaderFor(kafkaTopic, p) == isolatedNode {
			target := 1 + (p % 2)
			require.NoError(t, cluster.MoveTopicPartition(kafkaTopic, p, target))
		}
	}
	for cluster.CoordinatorFor(kafkaGroup) == isolatedNode {
		cluster.RehashCoordinators()
	}
}

// kgo ignores DialTimeout when Dialer is set and passes an unbounded client context.
func kafkaDialer(vnet *wiretest.Net, ip string, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	dialer := vnet.Dialer(ip)
	return func(ctx context.Context, network, host string) (net.Conn, error) {
		dialCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return dialer.DialContext(dialCtx, network, host)
	}
}

func kafkaWaitUntil(timeout time.Duration, cond func() bool) bool {
	for start := time.Now(); time.Since(start) < timeout; time.Sleep(100 * time.Millisecond) {
		if cond() {
			return true
		}
	}
	return cond()
}
