package hollywood_test

import (
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/anthdm/hollywood/actor"
	"github.com/anthdm/hollywood/remote"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

// Hollywood opens its own listeners and uses their address as the name of the
// node, so these tests use loopback.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().String()
}

func newEngine(t *testing.T) *actor.Engine {
	t.Helper()
	r := remote.New(freeAddr(t), remote.NewConfig())
	engine, err := actor.NewEngine(actor.NewEngineConfig().WithRemote(r))
	require.NoError(t, err)
	t.Cleanup(func() { r.Stop().Wait() })
	return engine
}

// inbox is an actor that keeps what it receives. The tests send *actor.Ping
// because it is a Protobuf message that is registered already.
type inbox struct {
	mu   sync.Mutex
	msgs []received
}

type received struct{ body, sender string }

func (in *inbox) Receive(c *actor.Context) {
	ping, ok := c.Message().(*actor.Ping)
	if !ok {
		return
	}
	msg := received{body: ping.GetFrom().GetID()}
	if c.Sender() != nil {
		msg.sender = c.Sender().ID
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	in.msgs = append(in.msgs, msg)
}

func (in *inbox) all() []received {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]received(nil), in.msgs...)
}

func (in *inbox) spawn(engine *actor.Engine, name string) *actor.PID {
	return engine.Spawn(func() actor.Receiver { return in }, name)
}

func text(s string) *actor.Ping { return &actor.Ping{From: actor.NewPID("body", s)} }

// Messages to one node travel in batches. A message without a sender gets the
// sender of another message in its batch, so Context.Respond answers an actor
// that never asked. The comment on Context.Sender says:
//
//	Sender, when available, returns the PID of the process that sent the
//	current received message.
func TestHollywoodRemoteMessageWithoutSenderGetsAnother(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in anthdm/hollywood v1.0.5, https://github.com/anthdm/hollywood/issues/219: a message without a sender arrives with the sender of another message")
	}
	from, to := newEngine(t), newEngine(t)
	in := &inbox{}
	target := in.spawn(to, "target")
	alice := actor.NewPID(from.Address(), "alice")

	const n = 100
	for range n {
		from.SendWithSender(target, text("from alice"), alice)
		from.Send(target, text("without a sender"))
	}
	require.Eventually(t, func() bool { return len(in.all()) == 2*n }, 10*time.Second, 10*time.Millisecond)

	wrong := 0
	for _, msg := range in.all() {
		if msg.body == "without a sender" && msg.sender != "" {
			wrong++
		}
	}
	require.Zero(t, wrong, "of %d messages sent without a sender, these arrived with alice as their sender", n)
}

// A message that cannot be encoded, here because of a string that is not valid
// UTF-8, is not left out of its batch. The other node reads its empty place as
// an empty message for the first actor in the batch. The docs do not cover this
// case. The harm is that an actor handles a message that nobody sent to it.
func TestHollywoodRemoteUnencodableMessageReachesAnotherActor(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in anthdm/hollywood v1.0.5, not reported yet: a message that cannot be encoded arrives as an empty message at another actor")
	}
	from, to := newEngine(t), newEngine(t)
	bank, notes := &inbox{}, &inbox{}
	bankPID, notesPID := bank.spawn(to, "bank"), notes.spawn(to, "notes")

	// Warm up the remote stream before bursting so bank and notes reliably
	// share batches even under -race.
	from.Send(bankPID, text("ready"))
	require.Eventually(t, func() bool { return len(bank.all()) > 0 }, 10*time.Second, 10*time.Millisecond)

	const n = 500
	for range n {
		from.Send(bankPID, text("pay"))
		from.Send(notesPID, text("not UTF-8: \xff"))
	}
	from.Send(bankPID, text("last"))
	require.Eventually(t, func() bool {
		msgs := bank.all()
		return len(msgs) > 0 && msgs[len(msgs)-1].body == "last"
	}, 10*time.Second, 10*time.Millisecond)

	empty := 0
	for _, msg := range bank.all() {
		if msg.body == "" {
			empty++
		}
	}
	require.Zero(t, empty, "messages that bank received but nobody sent to it")
}
