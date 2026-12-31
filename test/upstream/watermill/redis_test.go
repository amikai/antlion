package watermill_test

import (
	"bufio"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/amikai/testkit/wiretest"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Without a consumer group, FanOutOldestId is "$" by default, the last ID at the
// moment of the call. Redis documents: "you should use the $ ID only for the first
// call to XREAD". Until the subscriber has received a message, it sends "$" again with
// each call, so it skips what was published while it was reconnecting. The docs of
// redisstream do not say so. The same subscriber skips nothing once it has received
// its first message.
func TestRedisFanOutReconnect(t *testing.T) {
	for _, tt := range []struct {
		name  string
		first bool // receive a message before the connection breaks
	}{
		{name: "after the first message", first: true},
		{name: "before the first message"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.first && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-redisstream v1.4.5, not reported yet: a fan-out subscriber that has received nothing yet skips the messages published while it reconnects")
			}
			testRedis(t, func(t *testing.T, vnet *wiretest.Net) {
				publisher, subscriber := vnet.NewHost("10.0.0.1"), vnet.NewHost("10.0.0.2")
				pub, err := redisstream.NewPublisher(redisstream.PublisherConfig{Client: redisClient(publisher)}, nil)
				require.NoError(t, err)
				defer pub.Close()
				sub, err := redisstream.NewSubscriber(redisstream.SubscriberConfig{Client: redisClient(subscriber)}, nil)
				require.NoError(t, err)
				messages, err := sub.Subscribe(t.Context(), "topic")
				require.NoError(t, err)
				defer sub.Close()
				time.Sleep(time.Minute)
				if tt.first {
					require.NoError(t, pub.Publish("topic", message.NewMessage("first", nil)))
					require.Equal(t, "first", nextUUID(messages))
				}

				vnet.RefuseDials(subscriber.Addr())
				vnet.ResetConnections(subscriber.Addr())
				require.NoError(t, pub.Publish("topic", message.NewMessage("during", nil)))
				time.Sleep(time.Second)
				vnet.AllowDials(subscriber.Addr())
				time.Sleep(time.Minute)

				require.NoError(t, pub.Publish("topic", message.NewMessage("after", nil)))
				assert.Equal(t, "during", nextUUID(messages), "the first message after the break")
			})
		})
	}
}

// ShouldClaimPendingMessage documents that it is "called to decide whether a pending
// message that has been idle for more than MaxIdleTime should actually be claimed",
// so that slow but healthy consumers keep their messages. Subscribe looks at pending
// messages before it reads new ones, and goes on until a page is not full. If the
// callback refuses a full page (ClaimBatchSize), it gets the same page again and
// again, and the subscriber never reads anything.
func TestRedisRefusedClaims(t *testing.T) {
	const batch = 10
	for _, tt := range []struct {
		name    string
		pending int
	}{
		{name: "less than a page", pending: batch - 1},
		{name: "a full page", pending: batch},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.pending >= batch && os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
				t.Skip("upstream bug in ThreeDotsLabs/watermill-redisstream v1.4.5, https://github.com/ThreeDotsLabs/watermill/issues/732: a new subscriber reads nothing while ShouldClaimPendingMessage refuses a full page of pending messages")
			}
			testRedis(t, func(t *testing.T, vnet *wiretest.Net) {
				client := redisClient(vnet.NewHost("10.0.0.1"))
				pub, err := redisstream.NewPublisher(redisstream.PublisherConfig{Client: client}, nil)
				require.NoError(t, err)
				defer pub.Close()
				require.NoError(t, client.XGroupCreateMkStream(t.Context(), "topic", "group", "0").Err())
				for i := range tt.pending {
					require.NoError(t, pub.Publish("topic", message.NewMessage(strconv.Itoa(i), nil)))
				}
				// Another consumer of the group works on all of them for a long time.
				require.NoError(t, client.XReadGroup(t.Context(), &redis.XReadGroupArgs{
					Group: "group", Consumer: "slow", Streams: []string{"topic", ">"}, Count: batch, Block: -1,
				}).Err())
				time.Sleep(2 * redisstream.DefaultMaxIdleTime)

				sub, err := redisstream.NewSubscriber(redisstream.SubscriberConfig{
					Client:                    redisClient(vnet.NewHost("10.0.0.2")),
					ConsumerGroup:             "group",
					ClaimBatchSize:            batch,
					ShouldClaimPendingMessage: func(redis.XPendingExt) bool { return false },
				}, watermill.NopLogger{})
				require.NoError(t, err)
				messages, err := sub.Subscribe(t.Context(), "topic")
				require.NoError(t, err)
				defer sub.Close()
				require.NoError(t, pub.Publish("topic", message.NewMessage("new", nil)))
				assert.Equal(t, "new", nextUUID(messages))
			})
		})
	}
}

// testRedis runs f with a miniredis at 10.0.1.1:6379.
func testRedis(t *testing.T, f func(t *testing.T, vnet *wiretest.Net)) {
	mr := miniredis.RunT(t) // its own listener is not used and must stay outside the bubble
	mr.Ctx.Done()           // creates the channel outside the bubble, where Close closes it
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		listener := vnet.MustListen("tcp", "10.0.1.1:6379")
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				go serveMiniredis(conn, mr.Server())
			}
		}()
		f(t, vnet)
		time.Sleep(time.Minute) // let blocked commands time out, the clock stops with this function
	})
}

func redisClient(dialer *wiretest.Host) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:            "10.0.1.1:6379",
		Protocol:        2,
		DisableIdentity: true,
		Dialer:          dialer.DialContext,
	})
}

// serveMiniredis does the work of Server.ServeConn, which cannot run in a bubble: it
// uses the WaitGroup of the listener outside.
func serveMiniredis(conn net.Conn, srv *server.Server) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	peer := server.NewPeer(bufio.NewWriter(conn))
	for {
		cmd, err := readRedisCommand(br)
		if err != nil {
			return
		}
		srv.Dispatch(peer, cmd)
		peer.Flush()
	}
}

// readRedisCommand reads one RESP array of bulk strings.
func readRedisCommand(br *bufio.Reader) ([]string, error) {
	length := func() (int, error) { // of an array or a string
		line, err := br.ReadString('\n')
		if err != nil {
			return 0, err
		}
		return strconv.Atoi(strings.TrimSpace(line[1:]))
	}
	n, err := length()
	if err != nil {
		return nil, err
	}
	cmd := make([]string, n)
	for i := range cmd {
		size, err := length()
		if err != nil {
			return nil, err
		}
		arg := make([]byte, size+2) // with the CRLF
		if _, err := io.ReadFull(br, arg); err != nil {
			return nil, err
		}
		cmd[i] = string(arg[:size])
	}
	return cmd, nil
}
