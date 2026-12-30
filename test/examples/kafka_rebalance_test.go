package examples_test

import (
	"context"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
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
		t.Cleanup(func() { _ = vnet.Close() })

		brokers := []string{"10.0.1.1:9092", "10.0.1.2:9092", "10.0.1.3:9092"}
		var listeners []net.Listener
		cluster, err := kfake.NewCluster(
			kfake.NumBrokers(len(brokers)),
			kfake.SeedTopics(4, kafkaTopic),
			kfake.ListenFn(func(network, _ string) (net.Listener, error) {
				ln, err := vnet.Listen(network, brokers[len(listeners)])
				listeners = append(listeners, ln)
				return ln, err
			}),
		)
		require.NoError(t, err)
		t.Cleanup(cluster.Close)

		tracker := &kafkaTracker{owner: map[int32]string{}, receivedBy: map[string]string{}, deliveries: map[string]int{}}
		newKafkaMember(t, vnet, brokers, "10.0.0.1", "member-1", tracker)
		member2 := newKafkaMember(t, vnet, brokers, "10.0.0.2", "member-2", tracker)
		producer := newKafkaClient(t, vnet, brokers, "10.0.0.10", kgo.RecordDeliveryTimeout(15*time.Second))
		t.Cleanup(vnet.HealAll)

		split := func() bool {
			return len(tracker.ownedBy("member-1")) == 2 && len(tracker.ownedBy("member-2")) == 2
		}
		require.Eventually(t, split, 30*time.Second, 100*time.Millisecond)

		batch1 := kafkaProduce(t, producer, "batch-1")
		require.Eventually(t, func() bool { return tracker.received(batch1, "") }, 15*time.Second, 100*time.Millisecond)

		vnet.Isolate(listeners[0].Addr())
		vnet.Isolate(member2.dialer.Addr())
		// kfake brokers share in-memory state without inter-broker TCP heartbeats, so shift leadership off node 0 alongside Isolate.
		for p := range int32(4) {
			if cluster.LeaderFor(kafkaTopic, p) == 0 {
				require.NoError(t, cluster.MoveTopicPartition(kafkaTopic, p, 1+p%2))
			}
		}
		for cluster.CoordinatorFor(kafkaGroup) == 0 {
			cluster.RehashCoordinators()
		}

		require.Eventually(t, func() bool {
			return slices.Equal(tracker.ownedBy("member-1"), []int32{0, 1, 2, 3})
		}, 45*time.Second, 100*time.Millisecond)
		batch2 := kafkaProduce(t, producer, "batch-2")
		require.Eventually(t, func() bool { return tracker.received(batch2, "member-1") }, 20*time.Second, 100*time.Millisecond)

		vnet.HealAll()
		require.Eventually(t, split, 45*time.Second, 100*time.Millisecond)
		batch3 := kafkaProduce(t, producer, "batch-3")
		require.Eventually(t, func() bool { return tracker.received(batch3, "") }, 20*time.Second, 100*time.Millisecond)

		assert.Empty(t, tracker.overlapsSeen())
		assert.Zero(t, tracker.duplicates(), "a record was delivered twice across the rebalances")
	})
}

type kafkaTracker struct {
	mu         sync.Mutex
	owner      map[int32]string
	overlaps   []string
	receivedBy map[string]string
	deliveries map[string]int
}

func (k *kafkaTracker) assign(member string, partitions []int32) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, p := range partitions {
		if prev := k.owner[p]; prev != "" && prev != member {
			k.overlaps = append(k.overlaps, fmt.Sprintf("partition %d owned by %s and %s", p, prev, member))
		}
		k.owner[p] = member
	}
}

func (k *kafkaTracker) release(member string, partitions []int32) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, p := range partitions {
		if k.owner[p] == member {
			delete(k.owner, p)
		}
	}
}

func (k *kafkaTracker) deliver(member, value string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.receivedBy[value] = member
	k.deliveries[value]++
}

func (k *kafkaTracker) ownedBy(member string) []int32 {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []int32
	for _, p := range slices.Sorted(maps.Keys(k.owner)) {
		if k.owner[p] == member {
			out = append(out, p)
		}
	}
	return out
}

func (k *kafkaTracker) received(values []string, member string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, v := range values {
		got, ok := k.receivedBy[v]
		if !ok || (member != "" && got != member) {
			return false
		}
	}
	return true
}

func (k *kafkaTracker) overlapsSeen() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.overlaps)
}

func (k *kafkaTracker) duplicates() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := 0
	for _, count := range k.deliveries {
		n += count - 1
	}
	return n
}

type kafkaMember struct {
	client *kgo.Client
	dialer *wiretest.Dialer
}

func newKafkaMember(t *testing.T, vnet *wiretest.Net, brokers []string, ip, name string, tracker *kafkaTracker) *kafkaMember {
	t.Helper()
	cl := newKafkaClient(t, vnet, brokers, ip,
		kgo.ConsumerGroup(kafkaGroup),
		kgo.ConsumeTopics(kafkaTopic),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.SessionTimeout(15*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		kgo.RetryTimeout(4*time.Second),
		kgo.RequestRetries(2),
		kgo.FetchMaxWait(time.Second),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			tracker.assign(name, assigned[kafkaTopic])
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
			_ = cl.CommitUncommittedOffsets(ctx)
			tracker.release(name, revoked[kafkaTopic])
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			tracker.release(name, lost[kafkaTopic])
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			fetches := cl.PollFetches(ctx)
			fetches.EachRecord(func(r *kgo.Record) { tracker.deliver(name, string(r.Value)) })
			_ = cl.CommitUncommittedOffsets(ctx)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return &kafkaMember{client: cl, dialer: vnet.Dialer(ip)}
}

func newKafkaClient(t *testing.T, vnet *wiretest.Net, brokers []string, ip string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	dialer := vnet.Dialer(ip)
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequestTimeoutOverhead(time.Second),
		kgo.DisableClientMetrics(),
		// kgo ignores DialTimeout when Dialer is set and passes an unbounded client context.
		kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			return dialer.DialContext(ctx, network, host)
		}),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	return cl
}

func kafkaProduce(t *testing.T, producer *kgo.Client, prefix string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var records []*kgo.Record
	var values []string
	for i := range 8 {
		value := fmt.Sprintf("%s-record-%d", prefix, i)
		values = append(values, value)
		records = append(records, &kgo.Record{Topic: kafkaTopic, Key: fmt.Appendf(nil, "key-%d", i), Value: []byte(value)})
	}
	require.NoError(t, producer.ProduceSync(ctx, records...).FirstErr())
	return values
}
