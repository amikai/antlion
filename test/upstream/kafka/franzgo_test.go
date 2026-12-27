package kafka_test

import (
	"context"
	"maps"
	"net"
	"os"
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

// owned holds the partitions that a consumer owns according to its
// OnPartitionsAssigned and OnPartitionsRevoked callbacks, as an application
// does that runs a worker or keeps a cache for each partition.
type owned struct {
	mu         sync.Mutex
	partitions map[int32]bool
	twice      []int32 // assigned while still owned
}

func (o *owned) opts() []kgo.Opt {
	return []kgo.Opt{
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			o.mu.Lock()
			defer o.mu.Unlock()
			for _, p := range assigned["topic"] {
				if o.partitions[p] {
					o.twice = append(o.twice, p)
				}
				o.partitions[p] = true
			}
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			o.mu.Lock()
			defer o.mu.Unlock()
			for _, p := range revoked["topic"] {
				delete(o.partitions, p)
			}
		}),
	}
}

func (o *owned) list() []int32 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Sorted(maps.Keys(o.partitions))
}

// NewGroupTransactSession documents that it "is exactly the same as NewClient,
// but wraps the client's OnPartitionsRevoked / OnPartitionsLost to ensure that
// transactions are correctly aborted whenever necessary". OnPartitionsRevoked
// is "called once this group member has partitions revoked", and "at the end of
// a group session even if there are no partitions being revoked". A session on
// an idle topic must therefore hear of every rebalance, and not only of the
// first one after it was created or after its last End.
func TestFranzGoGroupTransactSessionRevoke(t *testing.T) {
	for _, tt := range []struct {
		name     string
		session  bool
		balancer kgo.GroupOpt
	}{
		{name: "Client/eager", balancer: kgo.Balancers(kgo.RangeBalancer())},
		{name: "Client/cooperative", balancer: kgo.Balancers(kgo.CooperativeStickyBalancer())},
		{name: "Client/server side", balancer: kgo.ServerSideBalancer()},
		{name: "GroupTransactSession/eager", session: true, balancer: kgo.Balancers(kgo.RangeBalancer())},
		{name: "GroupTransactSession/cooperative", session: true, balancer: kgo.Balancers(kgo.CooperativeStickyBalancer())},
		{name: "GroupTransactSession/server side", session: true, balancer: kgo.ServerSideBalancer()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.session && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in twmb/franz-go v1.22.5, not reported yet: GroupTransactSession calls OnPartitionsRevoked only once until the next End")
			}
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				cluster, err := kfake.NewCluster(
					kfake.NumBrokers(1),
					kfake.SeedTopics(4, "topic"),
					kfake.ListenFn(func(network, _ string) (net.Listener, error) {
						return vnet.Listen(network, "10.0.1.1:9092")
					}),
				)
				require.NoError(t, err)
				defer cluster.Close()
				opts := func(ip string) []kgo.Opt {
					return []kgo.Opt{
						kgo.SeedBrokers("10.0.1.1:9092"),
						kgo.ConsumerGroup("group"),
						kgo.ConsumeTopics("topic"),
						tt.balancer,
						kgo.DisableClientMetrics(),
						kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
							return vnet.DialFromContext(ctx, network, ip+":0", addr)
						}),
					}
				}

				own := &owned{partitions: make(map[int32]bool)}
				var client *kgo.Client
				if tt.session {
					session, err := kgo.NewGroupTransactSession(append(append(opts("10.0.0.1"), own.opts()...), kgo.TransactionalID("txn"))...)
					require.NoError(t, err)
					client = session.Client()
				} else {
					client, err = kgo.NewClient(append(opts("10.0.0.1"), own.opts()...)...)
					require.NoError(t, err)
				}
				defer client.Close()
				polled := make(chan struct{})
				go func() {
					defer close(polled)
					client.PollFetches(context.Background()) // the topic is empty, so this ends with Close
				}()
				time.Sleep(time.Minute)
				require.Equal(t, []int32{0, 1, 2, 3}, own.list(), "alone in the group")

				// A second member takes half of the partitions and leaves, twice.
				for round := 1; round <= 2; round++ {
					other, err := kgo.NewClient(opts("10.0.0.2")...)
					require.NoError(t, err)
					time.Sleep(time.Minute)
					assert.Len(t, own.list(), 2, "round %d, with a second member", round)
					other.Close()
					time.Sleep(time.Minute)
					assert.Len(t, own.list(), 4, "round %d, alone again", round)
				}
				client.Close()
				<-polled
				assert.Empty(t, own.list(), "after Close")
				assert.Empty(t, own.twice, "partitions assigned again without being revoked")
			})
		})
	}
}
