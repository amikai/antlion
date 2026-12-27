package redis_test

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/amikai/testkit/wiretest"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	asynqRedisHost  = &net.IPAddr{IP: net.IPv4(10, 0, 1, 1)}
	asynqClientHost = &net.IPAddr{IP: net.IPv4(10, 0, 0, 1)}
	asynqServerHost = &net.IPAddr{IP: net.IPv4(10, 0, 0, 2)}
)

// testAsynq runs f with a miniredis, which executes the Lua scripts of asynq.
// wrap, if not nil, wraps the connections that Redis accepts.
func testAsynq(t *testing.T, wrap func(net.Conn) net.Conn, f func(t *testing.T, vnet *wiretest.Net)) {
	mr := miniredis.RunT(t) // its own listener is not used and must stay outside the bubble
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", asynqRedisHost.String()+":6379")
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				if wrap != nil {
					conn = wrap(conn)
				}
				go serveMiniredis(conn, mr.Server())
			}
		}()
		f(t, vnet)
	})
}

// serveMiniredis does the work of Server.ServeConn, which cannot run in a
// bubble: it uses the WaitGroup of the listener outside.
func serveMiniredis(conn net.Conn, srv *server.Server) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	peer := server.NewPeer(bufio.NewWriter(conn))
	defer srv.Dispatch(peer, []string{"UNSUBSCRIBE"}) // ends the goroutine of a subscription
	for {
		cmd, err := readCommand(br)
		if err != nil {
			return
		}
		srv.Dispatch(peer, cmd)
		peer.Flush()
	}
}

// asynqRedisClient returns a client on host with the default timeouts of
// go-redis: 5 seconds for a reply, and three retries.
func asynqRedisClient(t *testing.T, vnet *wiretest.Net, host net.Addr) *redis.Client {
	client := redis.NewClient(&redis.Options{
		Addr:            asynqRedisHost.String() + ":6379",
		Protocol:        2,
		DisableIdentity: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return vnet.DialFromContext(ctx, network, host.String()+":0", addr)
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// holdReplies stalls everything that Redis sends to host for d.
func holdReplies(vnet *wiretest.Net, host net.Addr, d time.Duration) {
	vnet.Hold(asynqRedisHost, host)
	time.AfterFunc(d, func() { vnet.Release(asynqRedisHost, host) })
}

// testAsynqEnqueue enqueues one task while the replies of Redis stall.
func testAsynqEnqueue(t *testing.T, stall time.Duration, opts ...asynq.Option) {
	testAsynq(t, nil, func(t *testing.T, vnet *wiretest.Net) {
		client := asynq.NewClientFromRedisClient(asynqRedisClient(t, vnet, asynqClientHost))
		_, err := client.Enqueue(asynq.NewTask("mail", []byte("first")), opts...)
		require.NoError(t, err)

		holdReplies(vnet, asynqClientHost, stall)
		_, err = client.Enqueue(asynq.NewTask("mail", []byte("second")), opts...)

		inspector := asynq.NewInspectorFromRedisClient(asynqRedisClient(t, vnet, asynqServerHost))
		queue, infoErr := inspector.GetQueueInfo("default")
		require.NoError(t, infoErr)
		require.Equal(t, 2, queue.Pending, "both tasks are in the queue")
		assert.NoError(t, err, "Enqueue refused a task that it did enqueue")
	})
}

func TestAsynqEnqueueShortStall(t *testing.T) {
	testAsynqEnqueue(t, 2*time.Second)
	testAsynqEnqueue(t, 2*time.Second, asynq.Unique(time.Hour))
}

// The docs say that ErrTaskIDConflict "indicates that the given task could not
// be enqueued since its task ID already exists", and that ErrDuplicateTask
// "indicates that the given task could not be enqueued since it's a duplicate of
// another task". When the reply to Enqueue takes longer than the read timeout,
// go-redis sends the script again. The second run finds the task or the
// uniqueness lock of the first one, so Enqueue returns one of these errors for a
// task that is in the queue and will run. Here the task ID is a random UUID.
func TestAsynqEnqueueLongStall(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hibiken/asynq v0.26.0, https://github.com/hibiken/asynq/issues/1210: Enqueue returns ErrTaskIDConflict or ErrDuplicateTask for a task that it did enqueue, if Redis stalls for longer than the read timeout")
	}
	t.Run("random ID", func(t *testing.T) { testAsynqEnqueue(t, 6*time.Second) })
	t.Run("unique", func(t *testing.T) { testAsynqEnqueue(t, 6*time.Second, asynq.Unique(time.Hour)) })
}

// testAsynqDequeue enqueues a task while the replies of Redis to an idle server
// stall. The server stays up and gets its connection back.
func testAsynqDequeue(t *testing.T, stall time.Duration) {
	testAsynq(t, nil, func(t *testing.T, vnet *wiretest.Net) {
		var runs atomic.Int64
		server := asynq.NewServerFromRedisClient(asynqRedisClient(t, vnet, asynqServerHost), asynq.Config{
			Concurrency: 1,
			LogLevel:    asynq.FatalLevel,
		})
		require.NoError(t, server.Start(asynq.HandlerFunc(func(context.Context, *asynq.Task) error {
			runs.Add(1)
			return nil
		})))
		defer server.Shutdown()
		// The heartbeat and the other loops of the server use Redis every 5 or 8
		// seconds. The stall starts between them, so that the server asks for the
		// task on a connection that is open and idle.
		time.Sleep(11 * time.Second)

		holdReplies(vnet, asynqServerHost, stall)
		client := asynq.NewClientFromRedisClient(asynqRedisClient(t, vnet, asynqClientHost))
		_, err := client.Enqueue(asynq.NewTask("mail", nil), asynq.MaxRetry(0))
		require.NoError(t, err)

		time.Sleep(10 * time.Minute)
		inspector := asynq.NewInspectorFromRedisClient(asynqRedisClient(t, vnet, asynqClientHost))
		archived, err := inspector.ListArchivedTasks("default")
		require.NoError(t, err)
		for _, task := range archived {
			t.Logf("archived with error %q", task.LastErr)
		}
		assert.EqualValues(t, 1, runs.Load(), "times the task ran within 10 minutes")
	})
}

func TestAsynqDequeueShortStall(t *testing.T) {
	testAsynqDequeue(t, 2*time.Second)
}

// The README promises "Guaranteed at least one execution of a task". When the
// reply to the script that takes a task off the queue is lost, the server does
// not know about the task, and go-redis runs the script again for the next one.
// The first task keeps its lease until the recoverer counts it as failed. With
// MaxRetry(0) it goes to the archive, although its handler never ran. With
// retries left it runs later, but has lost one of them.
func TestAsynqDequeueLongStall(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hibiken/asynq v0.26.0, https://github.com/hibiken/asynq/issues/1209: a task with MaxRetry(0) is archived without ever running, if Redis stalls for longer than the read timeout while a server takes it")
	}
	// An idle server asks for a task every 0.5 to 1.5 seconds, at random. The
	// stall outlasts the read timeout of 5 seconds even after the longest pause.
	testAsynqDequeue(t, 8*time.Second)
}

// silentSubscription is the Redis side of a connection. The reply to the first
// SUBSCRIBE and everything after it on that connection gets lost, but the
// connection stays open. The connections of a server share lost.
type silentSubscription struct {
	net.Conn
	lost   *atomic.Bool
	silent atomic.Bool
}

func (c *silentSubscription) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if bytes.Contains(bytes.ToLower(p[:n]), []byte("\r\nsubscribe\r\n")) && !c.lost.Swap(true) {
		c.silent.Store(true)
	}
	return n, err
}

func (c *silentSubscription) Write(p []byte) (int, error) {
	if c.silent.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

// testAsynqSubscribe cancels a task and shuts the server down.
func testAsynqSubscribe(t *testing.T, wrap func(net.Conn) net.Conn) {
	testAsynq(t, wrap, func(t *testing.T, vnet *wiretest.Net) {
		server := asynq.NewServerFromRedisClient(asynqRedisClient(t, vnet, asynqServerHost), asynq.Config{
			LogLevel: asynq.FatalLevel,
		})
		var canceled atomic.Bool
		require.NoError(t, server.Start(asynq.HandlerFunc(func(ctx context.Context, _ *asynq.Task) error {
			select {
			case <-ctx.Done():
				canceled.Store(true)
			case <-time.After(5 * time.Minute):
			}
			return nil
		})))
		time.Sleep(10 * time.Minute) // Redis has long been reachable again

		client := asynqRedisClient(t, vnet, asynqClientHost)
		info, err := asynq.NewClientFromRedisClient(client).Enqueue(asynq.NewTask("long", nil))
		require.NoError(t, err)
		time.Sleep(time.Minute)
		require.NoError(t, asynq.NewInspectorFromRedisClient(client).CancelProcessing(info.ID))
		time.Sleep(10 * time.Minute)
		assert.True(t, canceled.Load(), "CancelProcessing had no effect")

		done := make(chan struct{})
		go func() {
			server.Shutdown()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Hour):
			assert.Fail(t, "Shutdown still blocks after an hour, with no task running")
			vnet.Close() // unblocks it
			<-done
		}
	})
}

func TestAsynqSubscribe(t *testing.T) {
	testAsynqSubscribe(t, nil)
}

// The docs of Shutdown say: "The server will wait for active workers to finish
// processing tasks for duration specified in Config.ShutdownTimeout." When a
// server starts, it waits for the reply to SUBSCRIBE without a deadline. If the
// peer goes silent at that moment, the server never subscribes again: tasks run
// as usual, but CancelProcessing has no effect and Shutdown blocks.
func TestAsynqSubscribeSilent(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hibiken/asynq v0.26.0, not reported yet: a lost reply to SUBSCRIBE at startup disables CancelProcessing and makes Shutdown block for as long as the connection stays open")
	}
	var lost atomic.Bool
	testAsynqSubscribe(t, func(c net.Conn) net.Conn { return &silentSubscription{Conn: c, lost: &lost} })
}

// The docs say that ErrDuplicateTask "indicates that the given task could not be
// enqueued since it's a duplicate of another task". An Enqueue that fails with
// ErrTaskIDConflict takes the uniqueness lock first and leaves it behind, so the
// next Enqueue is refused although there is no other task with that payload.
func TestAsynqUniqueLockAfterConflict(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hibiken/asynq v0.26.0, https://github.com/hibiken/asynq/issues/1211: an Enqueue that fails with ErrTaskIDConflict leaves its uniqueness lock, which blocks the task until the TTL is over")
	}
	testAsynq(t, nil, func(t *testing.T, vnet *wiretest.Net) {
		client := asynq.NewClientFromRedisClient(asynqRedisClient(t, vnet, asynqClientHost))
		enqueue := func(payload, id string) error {
			_, err := client.Enqueue(asynq.NewTask("report", []byte(payload)), asynq.TaskID(id), asynq.Unique(time.Hour))
			return err
		}
		require.NoError(t, enqueue("monday", "1"))
		require.ErrorIs(t, enqueue("tuesday", "1"), asynq.ErrTaskIDConflict)
		assert.NoError(t, enqueue("tuesday", "2"), "no task with this payload exists")
	})
}
