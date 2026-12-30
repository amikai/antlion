package nats_test

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startNATSServer runs a real nats-server inside the test process.
func startNATSServer(t *testing.T, opts natsserver.Options) *natsserver.Server {
	t.Helper()
	opts.Host, opts.JetStream = "127.0.0.1", true
	opts.NoLog, opts.NoSigs = true, true
	s, err := natsserver.NewServer(&opts)
	require.NoError(t, err)
	s.Start()
	t.Cleanup(func() { stopNATSServer(s) })
	require.True(t, s.ReadyForConnections(10*time.Second), "server %q did not start", opts.ServerName)
	return s
}

func stopNATSServer(s *natsserver.Server) {
	s.Shutdown()
	s.WaitForShutdown()
}

// killNATSServer imitates kill -9: it returns a copy of the store as the
// running server left it, without anything that a normal stop writes.
func killNATSServer(t *testing.T, s *natsserver.Server, store string) string {
	t.Helper()
	left := t.TempDir()
	require.NoError(t, os.CopyFS(left, os.DirFS(store)))
	stopNATSServer(s)
	return left
}

func connectJetStream(t *testing.T, urls string) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(urls, nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc, jetstream.WithDefaultTimeout(2*time.Second))
	require.NoError(t, err)
	return nc, js
}

// storedMessages returns the messages of a stream in order, as subject=data.
func storedMessages(t *testing.T, js jetstream.JetStream, stream string) []string {
	t.Helper()
	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	var msgs []string
	state := s.CachedInfo().State
	for seq := state.FirstSeq; seq <= state.LastSeq; seq++ {
		m, err := s.GetMsg(t.Context(), seq)
		if err != nil {
			require.ErrorIs(t, err, jetstream.ErrMsgNotFound)
			continue
		}
		msgs = append(msgs, m.Subject+"="+string(m.Data))
	}
	return msgs
}

// MaxMsgs is documented as "the maximum number of messages the stream will
// store. After reaching the limit, stream adheres to the discard policy", and
// DiscardOld "will remove older messages to return to the limits". The stream
// below never holds more than MaxMsgs messages, so nothing may be removed. After
// kill -9 the server finds the replaced messages of p.x again, applies MaxMsgs
// while they still count, and only then MaxMsgsPerSubject: the confirmed
// messages p.a, p.b and p.c are gone for good.
func TestNATSServerLosesMessagesWithinLimitsAfterKill(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in nats-io/nats-server v2.15.4, https://github.com/nats-io/nats-server/issues/9139: after kill -9, a stream with MaxMsgs and MaxMsgsPerSubject loses confirmed messages that are within both limits")
	}
	store := t.TempDir()
	s := startNATSServer(t, natsserver.Options{Port: natsserver.RANDOM_PORT, StoreDir: store})
	_, js := connectJetStream(t, s.ClientURL())
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "P", Subjects: []string{"p.*"}, MaxMsgs: 5, MaxMsgsPerSubject: 1,
	})
	require.NoError(t, err)
	for i, subject := range []string{"p.a", "p.b", "p.c", "p.d", "p.x", "p.x", "p.x", "p.x"} {
		_, err := js.Publish(t.Context(), subject, fmt.Append(nil, i+1))
		require.NoError(t, err)
	}
	want := []string{"p.a=1", "p.b=2", "p.c=3", "p.d=4", "p.x=8"}
	require.Equal(t, want, storedMessages(t, js, "P"))

	s = startNATSServer(t, natsserver.Options{Port: natsserver.RANDOM_PORT, StoreDir: killNATSServer(t, s, store)})
	_, js = connectJetStream(t, s.ClientURL())
	assert.Equal(t, want, storedMessages(t, js, "P"), "messages within the limits must survive a restart")
}

// The comment of the feature flag js_snapshot_sources says that it exists
// because a replica without the sourcing state "would resume sourcing from an
// earlier position once it becomes leader". With the flag, that is what happens:
// a restarted replica replaces the position it recovered from its own messages
// with the older one of its Raft snapshot, and copies everything after that
// again when it becomes the leader. The flag is off in v2.15 and on by default
// on the main branch (2.16).
func TestNATSServerSourcesMessagesTwiceAfterLeaderChange(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in nats-io/nats-server v2.15.4 with js_snapshot_sources (the default on main), https://github.com/nats-io/nats-server/issues/9140: a replica that restarts and becomes the leader copies messages from a source a second time")
	}
	const before, after = 10, 100
	names := []string{"n0", "n1", "n2"}
	servers, stores := map[string]*natsserver.Server{}, map[string]string{}
	opts := map[string]natsserver.Options{}
	var routes []*url.URL
	for _, name := range names {
		port := freeTCPPort(t)
		routes = append(routes, &url.URL{Scheme: "nats", Host: fmt.Sprintf("127.0.0.1:%d", port)})
		opts[name] = natsserver.Options{
			ServerName:   name,
			Port:         freeTCPPort(t),
			Cluster:      natsserver.ClusterOpts{Name: "C", Host: "127.0.0.1", Port: port},
			FeatureFlags: map[string]bool{"js_snapshot_sources": true},
		}
		stores[name] = t.TempDir()
	}
	start := func(name string) {
		o := opts[name]
		o.Routes, o.StoreDir = routes, stores[name]
		servers[name] = startNATSServer(t, o)
	}
	urls := ""
	for _, name := range names {
		start(name)
		urls += fmt.Sprintf("nats://127.0.0.1:%d,", opts[name].Port)
	}
	nc, js := connectJetStream(t, urls)
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "ORIGIN", Subjects: []string{"o"}, Replicas: 3},
		{Name: "COPY", Sources: []*jetstream.StreamSource{{Name: "ORIGIN"}}, Replicas: 3},
	} {
		retryFor(t, "create "+cfg.Name, func(ctx context.Context) error {
			_, err := js.CreateOrUpdateStream(ctx, cfg)
			return err
		})
	}
	published := 0
	publish := func(n int) {
		for range n {
			published++
			id := fmt.Sprint(published) // a retry is stored only once
			retryFor(t, "publish", func(ctx context.Context) error {
				_, err := js.Publish(ctx, "o", []byte(id), jetstream.WithMsgID(id))
				return err
			})
		}
	}
	// replicated waits until all three replicas of COPY have every message.
	replicated := func() (cluster *jetstream.ClusterInfo) {
		retryFor(t, "replication", func(ctx context.Context) error {
			s, err := js.Stream(ctx, "COPY")
			if err != nil {
				return err
			}
			info := s.CachedInfo()
			cluster = info.Cluster
			if cluster == nil || cluster.Leader == "" || len(cluster.Replicas) != 2 || info.State.Msgs < uint64(published) {
				return fmt.Errorf("COPY has %d of %d messages", info.State.Msgs, published)
			}
			for _, r := range cluster.Replicas {
				if !r.Current || r.Offline || r.Lag > 0 {
					return fmt.Errorf("replica %+v is behind", *r)
				}
			}
			return nil
		})
		return cluster
	}

	publish(before)
	follower := replicated().Replicas[0].Name
	stopNATSServer(servers[follower]) // a normal stop saves a Raft snapshot with the position so far
	start(follower)
	publish(after)
	replicated()

	stores[follower] = killNATSServer(t, servers[follower], stores[follower])
	start(follower)
	retryFor(t, "moving the leader to "+follower, func(ctx context.Context) error {
		if leader := replicated().Leader; leader != follower {
			_, err := nc.RequestWithContext(ctx, "$JS.API.STREAM.LEADER.STEPDOWN.COPY",
				fmt.Appendf(nil, `{"placement":{"preferred":%q}}`, follower))
			return fmt.Errorf("leader is %s, step down: %v", leader, err)
		}
		return nil
	})

	copied := func() uint64 {
		var n uint64
		retryFor(t, "stream info", func(ctx context.Context) error {
			s, err := js.Stream(ctx, "COPY")
			if err == nil {
				n = s.CachedInfo().State.Msgs
			}
			return err
		})
		return n
	}
	assert.Never(t, func() bool { return copied() > uint64(published) }, 5*time.Second, 200*time.Millisecond,
		"ORIGIN has %d messages, COPY must not have more", published)
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// retryFor repeats op until it succeeds, because a cluster without a leader
// refuses requests or leaves them unanswered.
func retryFor(t *testing.T, what string, op func(context.Context) error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := op(ctx)
		cancel()
		if err == nil {
			return
		}
		require.True(t, time.Now().Before(deadline), "%s: %v", what, err)
		time.Sleep(200 * time.Millisecond)
	}
}
