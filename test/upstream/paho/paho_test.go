package paho_test

import (
	"context"
	"io"
	"net"
	"net/url"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/eclipse/paho.golang/autopaho"
	autorpc "github.com/eclipse/paho.golang/autopaho/extensions/rpc"
	"github.com/eclipse/paho.golang/autopaho/queue"
	"github.com/eclipse/paho.golang/autopaho/queue/memory"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
)

// slowFirstReadQueue wraps memory.Queue (implementing public autopaho/queue.Queue)
// to model disk I/O latency on the first entry.Reader() call inside
// autopaho.managePublishQueue.
type slowFirstReadQueue struct {
	queue.Queue
	x           *explore.T
	armed       atomic.Bool
	enteredRead chan struct{}
	releaseRead chan struct{}
	releaseOnce sync.Once
}

func (q *slowFirstReadQueue) release() {
	q.releaseOnce.Do(func() { close(q.releaseRead) })
}

func (q *slowFirstReadQueue) Peek() (queue.Entry, error) {
	e, err := q.Queue.Peek()
	if err != nil {
		return nil, err
	}
	return &slowReadEntry{Entry: e, parent: q}, nil
}

type slowReadEntry struct {
	queue.Entry
	parent *slowFirstReadQueue
}

func (e *slowReadEntry) Reader() (io.Reader, error) {
	if e.parent.armed.CompareAndSwap(true, false) {
		if e.parent.x.Point("queue:read-drop", "drop") == "drop" {
			close(e.parent.enteredRead)
			<-e.parent.releaseRead
		}
	}
	return e.Entry.Reader()
}

// MQTT v5.0 Section 4.9 (Flow Control) defines ReceiveMaximum as the limit on
// concurrent unacknowledged QoS 1/2 PUBLISH packets on the active connection.
// autopaho.NewConnection shares a single Session state across reconnects, while
// managePublishQueue caches the prior paho.Client across entry.Reader().
//
// In eclipse-paho/paho.golang v0.24.0, paho/session/state/state.go:430-446
// (addToSession) checks s.conn != nil and s.connCtx != connCtx but never checks
// whether the calling paho.Client owns s.conn. When a TCP drop triggers an
// immediate reconnect (DefaultExponentialBackoff returns 0 on attempt 0) while
// managePublishQueue is reading queued-0, the stale paho.Client calls
// AddToSession against the new connection's Session, steals ReceiveMaximum=1
// quota and PacketID=1, writes to the closed conn1, gets
// ErrNetworkErrorAfterStored, and managePublishQueue removes queued-0 without
// ever transmitting it on conn2. Both queued-1 and subsequent direct Publish
// calls then stall/livelock indefinitely on the healthy conn2.
func TestPahoV5StaleClientStealsReceiveMaxLivelock(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in eclipse-paho/paho.golang v0.24.0 (to be reported): stale paho.Client steals ReceiveMaximum quota across reconnects and permanently livelocks autopaho.managePublishQueue")
	}

	wallStart := time.Now()
	var vElapsed time.Duration
	defer func() {
		wall := time.Since(wallStart)
		t.Logf("SPEEDUP [TestPahoV5StaleClientStealsReceiveMaxLivelock]: virtual=%v wall=%v speedup=%.1fx", vElapsed, wall, float64(vElapsed)/float64(wall))
	}()

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "queue:read-drop", At: 1, Action: "drop"}), func(x *explore.T) {
		vStart := time.Now()
		defer func() { vElapsed = time.Since(vStart) }()

		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		ln := vnet.MustListen("tcp", "10.0.1.1:1883")
		brk := startMQTTV5Broker(x, ln, brokerHooks{connRecvMax: 1})
		x.Cleanup(brk.Close)
		host := vnet.NewHost("10.0.0.10")

		sq := &slowFirstReadQueue{
			Queue:       memory.New(),
			x:           x,
			enteredRead: make(chan struct{}),
			releaseRead: make(chan struct{}),
		}
		sq.armed.Store(true)
		x.Cleanup(sq.release)

		var connUpCount atomic.Int32
		conn2Up := make(chan struct{})
		var rawConn1 atomic.Pointer[net.Conn]

		ctx, cancel := context.WithCancel(x.Context())
		x.Cleanup(cancel)

		cm, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{
			ServerUrls:                    []*url.URL{mustURL("mqtt://10.0.1.1:1883")},
			KeepAlive:                     30,
			CleanStartOnInitialConnection: false,
			SessionExpiryInterval:         300,
			ConnectTimeout:                30 * time.Second,
			ReconnectBackoff:              autopaho.DefaultExponentialBackoff(),
			Queue:                         sq,
			OnConnectionUp: func(_ *autopaho.ConnectionManager, _ *paho.Connack) {
				if connUpCount.Add(1) == 2 {
					close(conn2Up)
				}
			},
			AttemptConnection: func(c context.Context, _ autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
				raw, err := host.DialContext(c, "tcp", u.Host)
				if err != nil {
					return nil, err
				}
				if rawConn1.Load() == nil {
					var nc net.Conn = raw
					rawConn1.CompareAndSwap(nil, &nc)
				}
				return packets.NewThreadSafeConn(raw), nil
			},
			ClientConfig: paho.ClientConfig{
				ClientID:      "autopaho-queue-livelock",
				PacketTimeout: 10 * time.Second,
			},
		})
		if err != nil {
			x.Fatalf("NewConnection: %v", err)
		}
		x.Cleanup(func() {
			cancel()
			dctx, dcancel := context.WithTimeout(x.Context(), 5*time.Second)
			defer dcancel()
			_ = cm.Disconnect(dctx)
			<-cm.Done()
		})

		if err := cm.AwaitConnection(ctx); err != nil {
			x.Fatalf("AwaitConnection: %v", err)
		}

		if err := cm.PublishViaQueue(ctx, &autopaho.QueuePublish{
			Publish: &paho.Publish{Topic: "t/q", QoS: 2, Payload: []byte("queued-0")},
		}); err != nil {
			x.Fatalf("PublishViaQueue queued-0: %v", err)
		}
		if err := cm.PublishViaQueue(ctx, &autopaho.QueuePublish{
			Publish: &paho.Publish{Topic: "t/q", QoS: 2, Payload: []byte("queued-1")},
		}); err != nil {
			x.Fatalf("PublishViaQueue queued-1: %v", err)
		}

		// Wait until managePublishQueue has cached cli1 and started reading queued-0.
		<-sq.enteredRead

		// Drop conn1 so autopaho immediately reconnects conn2 on the same Session.
		_ = (*rawConn1.Load()).Close()
		<-conn2Up

		// Resume queued-0 read so managePublishQueue invokes stale cli1.
		sq.release()

		// Advance 2 full virtual minutes of healthy keepalive on conn2.
		time.Sleep(2 * time.Minute)
		pingsOnConn2 := brk.PingCount(2)

		pctx, pcancel := context.WithTimeout(ctx, 15*time.Second)
		_, pubErr := cm.Publish(pctx, &paho.Publish{
			Topic:   "t/live",
			QoS:     2,
			Payload: []byte("live-probe"),
		})
		pcancel()

		q0 := brk.PayloadCount("queued-0")
		q1 := brk.PayloadCount("queued-1")
		live := brk.PayloadCount("live-probe")
		if pingsOnConn2 < 3 {
			x.Errorf("expected conn2 keepalive healthy (>=3 pings), got %d", pingsOnConn2)
		}
		if q0 != 1 || q1 != 1 || live != 1 || pubErr != nil {
			x.Errorf("stale paho.Client stole ReceiveMaximum quota and livelocked managePublishQueue: conn2 pings=%d, queued-0=%d, queued-1=%d, live-probe=%d, cm.Publish err=%v",
				pingsOnConn2, q0, q1, live, pubErr)
		}
	})
}

// autopaho/extensions/rpc.Handler.Request sends a correlated MQTT v5 request
// and waits for the matching reply on ResponseTopic. MQTT v5 allows a broker to
// route the request and deliver the responder's PUBLISH before the requester's
// PUBACK completes h.cm.Publish(ctx, pb).
//
// In eclipse-paho/paho.golang v0.24.0, autopaho/extensions/rpc/rpc.go:85
// allocates an unbuffered rChan := make(chan *paho.Publish) and line 121-126
// sends with a non-blocking select/default (silently dropping any reply that
// arrives before Request enters line 102, hanging until ctx.Done()). Lines
// 97-100 also return early on h.cm.Publish error without removing cID from
// h.correlData, leaking an entry per failed request (PR #329 patched only
// paho/extensions/rpc/rpc.go and missed autopaho/extensions/rpc/rpc.go).
func TestPahoV5AutoRPCUnbufferedDropsReplyAndLeaks(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in eclipse-paho/paho.golang v0.24.0 (to be reported): autopaho/extensions/rpc.Handler.Request drops valid reply arriving before PUBACK and leaks correlData on Publish error")
	}

	wallStart := time.Now()
	var vElapsed time.Duration
	defer func() {
		wall := time.Since(wallStart)
		t.Logf("SPEEDUP [TestPahoV5AutoRPCUnbufferedDropsReplyAndLeaks]: virtual=%v wall=%v speedup=%.1fx", vElapsed, wall, float64(vElapsed)/float64(wall))
	}()

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "rpc:reply-order", At: 1, Action: "fail-before"}), func(x *explore.T) {
		vStart := time.Now()
		defer func() { vElapsed = time.Since(vStart) }()

		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		ln := vnet.MustListen("tcp", "10.0.1.1:1883")

		brk := startMQTTV5Broker(x, ln, brokerHooks{
			onPubQoS1: func(x *explore.T, pub *packets.Publish, commit func(), conn net.Conn) bool {
				commit()
				if pub.Properties == nil || pub.Properties.ResponseTopic == "" {
					return false
				}
				if x.Op("rpc:reply-order") == explore.OpFailBefore {
					// Spec-compliant MQTT v5 broker interleaving: responder PUBLISH
					// arrives before requester's PUBACK completes cm.Publish.
					resp := &packets.Publish{
						Topic:   pub.Properties.ResponseTopic,
						QoS:     0,
						Payload: []byte("pong"),
						Properties: &packets.Properties{
							CorrelationData: pub.Properties.CorrelationData,
						},
					}
					_, _ = resp.WriteTo(conn)
					time.Sleep(100 * time.Millisecond)
					pa := &packets.Puback{PacketID: pub.PacketID, Properties: &packets.Properties{}}
					_, _ = pa.WriteTo(conn)
					return true
				}
				pa := &packets.Puback{PacketID: pub.PacketID, Properties: &packets.Properties{}}
				_, _ = pa.WriteTo(conn)
				return true
			},
		})
		x.Cleanup(brk.Close)
		host := vnet.NewHost("10.0.0.10")

		router := paho.NewStandardRouter()
		ctx, cancel := context.WithCancel(x.Context())
		x.Cleanup(cancel)

		cm, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{
			ServerUrls:       []*url.URL{mustURL("mqtt://10.0.1.1:1883")},
			KeepAlive:        30,
			ConnectTimeout:   30 * time.Second,
			ReconnectBackoff: autopaho.DefaultExponentialBackoff(),
			AttemptConnection: func(c context.Context, _ autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
				raw, err := host.DialContext(c, "tcp", u.Host)
				if err != nil {
					return nil, err
				}
				return packets.NewThreadSafeConn(raw), nil
			},
			ClientConfig: paho.ClientConfig{
				ClientID:      "autopaho-rpc-bug",
				Router:        router,
				PacketTimeout: 10 * time.Second,
			},
		})
		if err != nil {
			x.Fatalf("NewConnection: %v", err)
		}
		x.Cleanup(func() {
			cancel()
			dctx, dcancel := context.WithTimeout(x.Context(), 5*time.Second)
			defer dcancel()
			_ = cm.Disconnect(dctx)
			<-cm.Done()
		})
		if err := cm.AwaitConnection(ctx); err != nil {
			x.Fatalf("AwaitConnection: %v", err)
		}

		h, err := autorpc.NewHandler(ctx, autorpc.HandlerOpts{
			Conn:             cm,
			Router:           router,
			ResponseTopicFmt: "resp/%s",
			ClientID:         "autopaho-rpc-bug",
		})
		if err != nil {
			x.Fatalf("rpc.NewHandler: %v", err)
		}

		rctx, rcancel := context.WithTimeout(ctx, 15*time.Second)
		resp, err := h.Request(rctx, &paho.Publish{
			Topic:   "req/ping",
			QoS:     1,
			Payload: []byte("ping"),
		})
		rcancel()
		if err != nil {
			x.Errorf("autopaho/extensions/rpc dropped valid response arriving before PUBACK: %v", err)
		} else if string(resp.Payload) != "pong" {
			x.Errorf("unexpected payload: %q", string(resp.Payload))
		}

		// Trigger a Publish error (empty topic without TopicAlias -> ErrInvalidArguments).
		_, pubErr := h.Request(ctx, &paho.Publish{
			Topic:   "",
			QoS:     1,
			Payload: []byte("bad"),
		})
		if pubErr == nil {
			x.Fatalf("expected Publish error for empty topic")
		}
		if correlLen := reflect.ValueOf(h).Elem().FieldByName("correlData").Len(); correlLen != 0 {
			x.Errorf("autopaho/extensions/rpc leaked %d correlData entries after Publish error (%v)", correlLen, pubErr)
		}
	})
}
