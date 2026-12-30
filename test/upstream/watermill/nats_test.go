package watermill_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmjetstream "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/jetstream"
	wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// message.Subscriber documents: "When the provided ctx is canceled, the subscriber
// closes the subscription and the output channel." The jetstream package closes the
// output channel first and drains the consumer afterwards. The drain hands each
// message that the client has buffered to the same handler, whose select then finds
// both a cancelled context and a closed channel, and picks one at random. In a real
// program the panic ends the process, because it happens on a goroutine of nats.go.
func TestJetStreamContextCancelWithBacklog(t *testing.T) {
	for _, tt := range []struct {
		name    string
		backlog int
	}{
		{name: "no backlog", backlog: 1},
		{name: "backlog", backlog: 100},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.backlog > 1 && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-nats v2.2.0, https://github.com/ThreeDotsLabs/watermill/issues/731: cancelling the context of a jetstream subscription with buffered messages panics with a send on a closed channel")
			}
			url := startNATS(t, "topic")
			nc, err := nats.Connect(url)
			require.NoError(t, err)
			defer nc.Close()
			js, err := jetstream.New(nc)
			require.NoError(t, err)
			for i := range tt.backlog {
				_, err := js.Publish(t.Context(), "topic", fmt.Append(nil, i))
				require.NoError(t, err)
			}

			var panics atomic.Pointer[string]
			sub, err := wmjetstream.NewSubscriber(wmjetstream.SubscriberConfig{
				URL:    url,
				Logger: watermill.NopLogger{},
				ResourceInitializer: func(ctx context.Context, js jetstream.JetStream, topic string) (jetstream.Consumer, func(context.Context, watermill.LoggerAdapter), error) {
					consumer, closer, err := wmjetstream.EphemeralConsumer()(ctx, js, topic)
					return recoveringConsumer{consumer, &panics}, closer, err
				},
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			messages, err := sub.Subscribe(ctx, "topic")
			require.NoError(t, err)
			(<-messages).Ack()
			time.Sleep(200 * time.Millisecond) // let the client buffer the rest

			cancel()
			for range messages {
			}
			require.NoError(t, sub.Close())
			time.Sleep(200 * time.Millisecond)
			if p := panics.Load(); p != nil {
				t.Error("panic in the message handler: " + *p)
			}
		})
	}
}

// recoveringConsumer keeps a panic in the handler from ending the test binary.
type recoveringConsumer struct {
	jetstream.Consumer
	panics *atomic.Pointer[string]
}

func (c recoveringConsumer) Consume(handler jetstream.MessageHandler, opts ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	return c.Consumer.Consume(func(msg jetstream.Msg) {
		defer func() {
			if p := recover(); p != nil {
				c.panics.Store(new(fmt.Sprint(p)))
			}
		}()
		handler(msg)
	}, opts...)
}

// message.Publisher documents: "Publish must be thread safe." With TrackMsgID, each
// Publish appends its message ID to the shared PublishOptions slice. If that slice has
// spare capacity, concurrent calls write their IDs to the same place, and one message
// is sent with the ID of another. JetStream drops it as a duplicate, and Publish
// returns nil.
func TestNATSTrackMsgIDConcurrentPublish(t *testing.T) {
	for _, tt := range []struct {
		name  string
		spare int
	}{
		{name: "full slice"},
		{name: "spare capacity", spare: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.spare > 0 && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-nats v2.2.0, not reported yet: concurrent Publish calls mix up their message IDs, and the server drops messages as duplicates")
			}
			url := startNATS(t, "topic")
			options := make([]nats.PubOpt, 0, 1+tt.spare)
			options = append(options, nats.RetryAttempts(2))
			pub, err := wmnats.NewPublisher(wmnats.PublisherConfig{
				URL:       url,
				JetStream: wmnats.JetStreamConfig{TrackMsgID: true, PublishOptions: options},
			}, nil)
			require.NoError(t, err)
			defer pub.Close()

			const publishers, each = 20, 500
			var wg sync.WaitGroup
			for range publishers {
				wg.Go(func() {
					for range each {
						assert.NoError(t, pub.Publish("topic", message.NewMessage(watermill.NewUUID(), nil)))
					}
				})
			}
			wg.Wait()

			nc, err := nats.Connect(url)
			require.NoError(t, err)
			defer nc.Close()
			js, err := nc.JetStream()
			require.NoError(t, err)
			info, err := js.StreamInfo("topic")
			require.NoError(t, err)
			assert.EqualValues(t, publishers*each, info.State.Msgs, "messages in the stream, all published without an error")
		})
	}
}

// Subscriber.Close documents: "Close closes the publisher and the underlying
// connection. It will attempt to wait for in-flight messages to complete." A failed
// Subscribe is counted as a subscription that never ends. Close then waits for
// CloseTimeout (30 seconds by default) with no message in flight, returns an error,
// and leaves the connection open. A second Close does nothing.
func TestNATSCloseAfterFailedSubscribe(t *testing.T) {
	for _, tt := range []struct {
		name  string
		topic string
	}{
		{name: "existing stream", topic: "topic"},
		{name: "missing stream", topic: "missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			missing := tt.topic == "missing"
			if missing && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-nats v2.2.0, not reported yet: after a failed Subscribe, Close times out and leaves the connection open")
			}
			nc, err := nats.Connect(startNATS(t, "topic"))
			require.NoError(t, err)
			defer nc.Close()
			sub, err := wmnats.NewSubscriberWithNatsConn(nc, wmnats.SubscriberSubscriptionConfig{CloseTimeout: 2 * time.Second}, nil)
			require.NoError(t, err)
			_, err = sub.Subscribe(t.Context(), tt.topic)
			require.Equal(t, missing, err != nil, "Subscribe: %v", err)

			assert.NoError(t, sub.Close())
			assert.Eventually(t, nc.IsClosed, 5*time.Second, 10*time.Millisecond, "the connection is open after Close")
		})
	}
}

// startNATS runs a NATS server with one stream and returns its URL.
func startNATS(t *testing.T, stream string) string {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	require.True(t, srv.ReadyForConnections(10*time.Second))
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	defer nc.Close()
	js, err := nc.JetStream()
	require.NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{stream}})
	require.NoError(t, err)
	return srv.ClientURL()
}
