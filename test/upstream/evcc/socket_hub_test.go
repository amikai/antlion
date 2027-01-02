package evcc_test

import (
	"fmt"
	"iter"
	"net"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/coder/websocket"
	"github.com/evcc-io/evcc/server"
	"github.com/evcc-io/evcc/util"
)

type manyShards struct {
	n   int
	pad string
}

var _ util.Sharder = manyShards{}

func (m manyShards) AllShards() iter.Seq2[string, any] {
	return func(yield func(string, any) bool) {
		for i := range m.n {
			if !yield(fmt.Sprintf("s%04d", i), m.pad) {
				return
			}
		}
	}
}

func (m manyShards) ModifiedShards() iter.Seq2[string, any] {
	return func(yield func(string, any) bool) {}
}

// TestSocketHubWelcomeDeadlock proves that SocketHub.Run permanently deadlocks
// inside welcome() when a client disconnects before draining subscriber.send (cap 1024).
// welcome() performs blocking channel sends (`subscriber.send <- b` at server/socket.go:134,142)
// on the single hub goroutine without checking client teardown, wedging the entire hub forever.
func TestSocketHubWelcomeDeadlock(t *testing.T) {
	skipUpstreamBug(t, "server.SocketHub permanently deadlocks in welcome() when client disconnects before draining send buffer")

	wnet := wiretest.NewNet(1)
	defer wnet.Close()
	wnet.SetStreamConfig(wiretest.StreamConfig{ReadBuffer: wiretest.BufferBytes(4096)})

	ln := wnet.MustListen("tcp", "10.0.0.1:8080")
	defer ln.Close()

	hub := server.NewSocketHub()
	cache := util.NewParamCache()
	// 1100 shards (> subscriber.send cap of 1024) of 256B each (> 4KB PipeConn buffer).
	cache.Add("shards", util.Param{Key: "shards", Val: manyShards{n: 1100, pad: strings.Repeat("x", 256)}})

	in := make(chan util.Param, 16)
	go hub.Run(in, cache)

	srv := &http.Server{Handler: http.HandlerFunc(hub.ServeWebsocket)}
	go srv.Serve(ln)
	defer srv.Close()

	dial := func(srcIP string) *websocket.Conn {
		hc := &http.Client{
			Transport: &http.Transport{
				DialContext: wnet.NewHost(srcIP).DialContext,
			},
		}
		c, _, err := websocket.Dial(t.Context(), "ws://10.0.0.1:8080/", &websocket.DialOptions{
			HTTPClient: hc,
		})
		if err != nil {
			t.Fatalf("dial %s: %v", srcIP, err)
		}
		return c
	}

	// Dial client 1 and immediately close it without ever reading so its subscribe()
	// goroutine exits while welcome() is still sending 1101 messages into c1.send (cap 1024).
	c1 := dial("10.0.0.2")
	c1.CloseNow()

	// Give subscribe() a moment to exit on EOF and welcome() to block on c1.send <- b.
	time.Sleep(50 * time.Millisecond)

	// Connect a healthy client 2. Because SocketHub.Run is permanently blocked
	// on `subscriber.send <- b` inside welcome(c1), c2 never receives its welcome
	// message and SocketHub.Run can never process `in` again.
	c2 := dial("10.0.0.3")
	defer c2.CloseNow()

	readDone := make(chan error, 1)
	go func() {
		_, _, err := c2.Read(t.Context())
		readDone <- err
	}()

	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("c2 read error: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("SocketHub.Run permanently deadlocked in welcome() after c1 disconnected; healthy client c2 never received welcome")
	}
}

// TestSocketHubSlowClientStallsHub proves that a single stalled/blackholed
// WebSocket client stalls SocketHub.broadcast() while holding h.mu.RLock()
// because s.closeSlow() calls conn.Close(StatusPolicyViolation, ...) synchronously,
// stalling delivery to all healthy clients for 5s (the WebSocket close handshake timeout).
func TestSocketHubSlowClientStallsHub(t *testing.T) {
	skipUpstreamBug(t, "server.SocketHub broadcast calls blocking conn.Close under h.mu.RLock stalling healthy clients 5s")

	synctest.Test(t, func(t *testing.T) {
		wnet := wiretest.NewNet(2)
		defer wnet.Close()
		wnet.SetStreamConfig(wiretest.StreamConfig{ReadBuffer: wiretest.BufferBytes(4096)})

		ln := wnet.MustListen("tcp", "10.0.0.1:8080")
		defer ln.Close()

		hub := server.NewSocketHub()
		cache := util.NewParamCache()
		in := make(chan util.Param)

		go hub.Run(in, cache)
		defer close(in)

		srv := &http.Server{Handler: http.HandlerFunc(hub.ServeWebsocket)}
		go srv.Serve(ln)
		defer srv.Close()

		dial := func(srcIP string) *websocket.Conn {
			hc := &http.Client{
				Transport: &http.Transport{
					DialContext: wnet.NewHost(srcIP).DialContext,
				},
			}
			c, _, err := websocket.Dial(t.Context(), "ws://10.0.0.1:8080/", &websocket.DialOptions{
				HTTPClient: hc,
			})
			if err != nil {
				t.Fatalf("dial from %s: %v", srcIP, err)
			}
			return c
		}

		// Connect healthy client (10.0.0.2) and slow/blackholed client (10.0.0.3).
		healthy := dial("10.0.0.2")
		defer healthy.CloseNow()
		slow := dial("10.0.0.3")
		defer slow.CloseNow()

		// Drain initial welcome message on both.
		if _, _, err := healthy.Read(t.Context()); err != nil {
			t.Fatalf("healthy welcome: %v", err)
		}
		if _, _, err := slow.Read(t.Context()); err != nil {
			t.Fatalf("slow welcome: %v", err)
		}

		// Continuously read from healthy client and record when "sentinel" arrives.
		healthySentinelAt := make(chan time.Time, 1)
		go func() {
			for {
				_, b, err := healthy.Read(t.Context())
				if err != nil {
					return
				}
				if strings.Contains(string(b), `"sentinel"`) {
					healthySentinelAt <- time.Now()
				}
			}
		}()

		// Blackhole traffic to the slow client: its server-side conn.Write now blocks
		// until socketWriteTimeout (10s virtual time).
		wnet.Isolate(&net.IPAddr{IP: net.ParseIP("10.0.0.3")})

		// First broadcast triggers slow's subscribe() to enter conn.Write and block
		// on the blackholed PipeConn.
		payload := strings.Repeat("A", 8192)
		in <- util.Param{Key: "k", Val: payload}
		synctest.Wait()

		// Fill slow's 1024-slot send channel. On message #1025, broadcast() hits
		// `default: s.closeSlow()` synchronously under h.mu.RLock(), blocking on
		// slow's conn.Close() write lock for 5s virtual time!
		t0 := time.Now()
		for range 1025 {
			in <- util.Param{Key: "k", Val: payload}
		}
		// Immediately send sentinel for the healthy client.
		in <- util.Param{Key: "sentinel", Val: "ok"}

		sentinelAt := <-healthySentinelAt
		stall := sentinelAt.Sub(t0)

		// Heal and close so synctest bubble exits cleanly.
		wnet.HealAll()
		slow.CloseNow()
		healthy.CloseNow()

		t.Logf("healthy client broadcast stall caused by one blackholed client: %v (virtual time)", stall)
		if stall >= 4*time.Second {
			t.Fatalf("one blackholed client stalled SocketHub.broadcast() for %v (expected < 1s) because s.closeSlow() calls conn.Close() synchronously under h.mu.RLock()", stall)
		}
	})
}
