package ssm_test

import (
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/aws/amazon-ssm-agent/agent/appconfig"
	"github.com/aws/amazon-ssm-agent/agent/context"
	"github.com/aws/amazon-ssm-agent/agent/log"
	contextmocks "github.com/aws/amazon-ssm-agent/agent/mocks/context"
	"github.com/aws/amazon-ssm-agent/agent/session/contracts"
	"github.com/aws/amazon-ssm-agent/agent/session/controlchannel"
	"github.com/aws/amazon-ssm-agent/agent/session/datachannel"
	"github.com/aws/amazon-ssm-agent/agent/session/service"
	"github.com/aws/amazon-ssm-agent/agent/task"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, issue int, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in aws/amazon-ssm-agent 3.3.6133.0, https://github.com/aws/amazon-ssm-agent/issues/%d: %s", issue, symptom)
	}
}

// startGateway serves handler over TLS in place of the message gateway service.
// The agent opens its own sockets, so this uses real loopback, and faults are
// injected on the side of the server.
func startGateway(t *testing.T, handler http.HandlerFunc) context.T {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = wiretest.WrapListener(srv.Listener, wiretest.StreamFault{})
	srv.StartTLS()
	t.Cleanup(srv.Close)

	ca := filepath.Join(t.TempDir(), "ca.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(ca, cert, 0o600))
	t.Setenv("SSL_CERT_FILE", ca)

	cfg := appconfig.DefaultConfig()
	cfg.Mgs.Region = "us-east-1"
	cfg.Mgs.Endpoint = srv.URL
	return contextmocks.NewMockDefaultWithConfig(cfg)
}

func writeToken(w http.ResponseWriter) {
	w.WriteHeader(http.StatusCreated)
	io.WriteString(w, "<Response><TokenValue>token</TokenValue></Response>")
}

// client is the other end of a session: it sends the input of the user, and like
// the Session Manager plugin it sends each message again until the agent
// acknowledges it.
type client struct {
	log         log.T
	input       []string
	resetBefore bool          // reset the first connection before the acknowledgements
	processing  chan struct{} // closed when the agent has the first message
	ready       chan struct{} // closed when the agent accepts input; it drops earlier input
	broken      chan struct{} // closed when the first connection is reset, if it is

	mu    sync.Mutex
	conns int
	acked map[int64]bool
	done  chan struct{} // closed when everything is acknowledged
}

func (c *client) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		writeToken(w)
		return
	}
	ws, err := new(websocket.Upgrader).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	if _, _, err := ws.ReadMessage(); err != nil { // the token
		return
	}
	<-c.ready
	c.mu.Lock()
	c.conns++
	first := c.conns == 1
	acked := make([]bool, len(c.input))
	for i := range acked {
		acked[i] = c.acked[int64(i)]
	}
	c.mu.Unlock()
	for i, line := range c.input {
		if acked[i] {
			continue
		}
		msg := contracts.AgentMessage{
			MessageType:    contracts.InputStreamDataMessage,
			SchemaVersion:  1,
			CreatedDate:    uint64(time.Now().UnixMilli()),
			SequenceNumber: int64(i),
			MessageId:      uuid.New(),
			PayloadType:    uint32(contracts.Output),
			Payload:        []byte(line),
		}
		b, err := msg.Serialize(c.log)
		if err != nil {
			panic(err)
		}
		if ws.WriteMessage(websocket.BinaryMessage, b) != nil {
			return
		}
	}
	if first && c.resetBefore {
		<-c.processing
		tcp := ws.NetConn().(interface{ NetConn() net.Conn }).NetConn()
		tcp.(*wiretest.FaultConn).Reset()
		close(c.broken)
		return
	}
	for {
		_, b, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var msg contracts.AgentMessage
		if msg.Deserialize(c.log, b) != nil || msg.MessageType != contracts.AcknowledgeMessage {
			continue
		}
		var ack contracts.AcknowledgeContent
		if json.Unmarshal(msg.Payload, &ack) != nil {
			continue
		}
		c.mu.Lock()
		c.acked[ack.SequenceNumber] = true
		if len(c.acked) == len(c.input) {
			close(c.done)
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
}

// The agent numbers the messages of a session to process each one once. For a
// message that it gets again it only does "Resending acknowledge for already
// processed message" (handleStreamDataMessage).
//
// But it counts a message as processed only after the acknowledgement is sent. If
// the connection breaks after the input reached the shell or the forwarded port,
// and before the acknowledgement is written, the client sends the message again on
// the next connection, and the agent processes it a second time: a command runs
// twice, or a forwarded stream gets the same bytes twice.
func TestSSMAgentProcessesInputTwice(t *testing.T) {
	skipUpstreamBug(t, 696, "input is processed twice when the connection breaks before the acknowledgement")
	for _, test := range []struct {
		name  string
		reset bool
	}{
		{"control without a fault", false},
		{"reset before the acknowledgement", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &client{
				input:       []string{"echo one >> file\n", "echo two >> file\n"},
				resetBefore: test.reset,
				ready:       make(chan struct{}),
				processing:  make(chan struct{}),
				broken:      make(chan struct{}),
				acked:       map[int64]bool{},
				done:        make(chan struct{}),
			}
			ctx := startGateway(t, c.serve)
			c.log = ctx.Log()

			var once sync.Once
			var mu sync.Mutex
			var processed []string
			process := func(_ log.T, msg contracts.AgentMessage) error {
				once.Do(func() {
					close(c.processing)
					if test.reset {
						<-c.broken
						time.Sleep(20 * time.Millisecond) // the reset reaches the agent
					}
				})
				mu.Lock()
				defer mu.Unlock()
				processed = append(processed, string(msg.Payload))
				return nil
			}
			dc, err := datachannel.NewDataChannel(ctx, "session", "client", process, task.NewChanneledCancelFlag())
			require.NoError(t, err)
			defer dc.Close(ctx.Log())
			dc.SkipHandshake(ctx.Log())
			close(c.ready)

			select {
			case <-c.done:
			case <-time.After(20 * time.Second):
				t.Fatal("the input was not acknowledged")
			}
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, c.input, processed)
		})
	}
}

// The control channel is meant to reconnect with an exponential backoff: the
// attempts of one loop start 0 to 2.5 seconds after the failure, then at least 5,
// 10, 20 seconds apart (ControlChannelRetryInitialDelayMillis, RetryGeometricRatio).
// The control, where the service refuses the websocket, shows that.
//
// The token is requested after the websocket is open. If the websocket breaks
// during that request, its listener starts a reconnect loop of its own, with no
// backoff, while the loop that opened the websocket goes on as well. Each attempt
// can leave one more endless loop behind, so the agent sends more and more requests
// to a service that is in trouble. After the outage, the loops that are left close
// the healthy connections of each other.
func TestSSMAgentMultipliesReconnectLoops(t *testing.T) {
	skipUpstreamBug(t, 697, "each control channel that breaks while the token is requested adds a reconnect loop")
	const outage = 20 * time.Second
	for _, test := range []struct {
		name   string
		refuse bool
	}{
		{"control with refused websockets", true},
		{"websockets that break", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var down atomic.Bool
			var mu sync.Mutex
			var attempts []time.Duration
			var start time.Time
			closeFirst := make(chan struct{})
			ctx := startGateway(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					if down.Load() {
						time.Sleep(time.Second)
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					writeToken(w)
					return
				}
				if down.Load() {
					mu.Lock()
					attempts = append(attempts, time.Since(start).Round(100*time.Millisecond))
					mu.Unlock()
					if test.refuse {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				ws, err := new(websocket.Upgrader).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				if down.Load() {
					time.Sleep(100 * time.Millisecond)
					return
				}
				<-closeFirst
			})

			svc := service.NewService(ctx, ctx.AppConfig().Mgs)
			cc := new(controlchannel.ControlChannel)
			cc.Initialize(ctx, svc, "i-0123456789abcdef0", make(chan contracts.AgentMessage, 1))
			require.NoError(t, cc.SetWebSocket(ctx, svc, nil))
			require.NoError(t, cc.Open(ctx, nil))
			defer cc.Close(ctx.Log())

			start = time.Now()
			down.Store(true)
			close(closeFirst)
			time.Sleep(outage)

			mu.Lock()
			defer mu.Unlock()
			// One loop makes at most 4 attempts: at 0, 5 and 15 seconds, and a spare one.
			assert.LessOrEqual(t, len(attempts), 4, "attempts in %v: %v", outage, attempts)
		})
	}
}
