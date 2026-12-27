package consul_test

import (
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/hashicorp/consul/api"
	"github.com/hashicorp/consul/api/watch"
	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/consul/api v1.35.1, " + issue + ": " + symptom)
	}
}

const agentAddr = "10.0.1.1:8500"

// newClient returns an agent on vnet and a client of it.
func newClient(t *testing.T, vnet *wiretest.Net) (*agent, *api.Client, *http.Transport) {
	t.Helper()
	a := newAgent(vnet.MustListen("tcp", agentAddr))
	a.ErrorLog = log.New(io.Discard, "", 0)
	cfg := api.DefaultConfig()
	cfg.Address = agentAddr
	cfg.Transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return vnet.DialFromContext(ctx, network, "10.0.0.1:0", addr)
	}
	client, err := api.NewClient(cfg)
	require.NoError(t, err)
	return a, client, cfg.Transport
}

// run calls f in a synctest bubble with an agent and a client of it.
func run(t *testing.T, f func(t *testing.T, a *agent, client *api.Client)) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		a, client, transport := newClient(t, vnet)
		defer time.Sleep(5 * time.Minute) // lets timers and retries end
		defer vnet.Close()
		defer a.Close()
		defer transport.CloseIdleConnections()
		f(t, a, client)
	})
}

// LockOptions documents SessionOpts as "options to use when creating a
// session", and SessionTTL as "ignored if SessionOpts is given". Lock still
// renews the session by SessionTTL, which is 15s by default. Without a TTL in
// SessionOpts, the renewal reads the server's empty TTL as zero and ends after
// the first round. Nobody is left to destroy the session at Unlock, and since
// it has no TTL, it stays for good.
func TestLockSessionWithoutTTL(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/hashicorp/consul/issues/24296", "the session of a lock with SessionOpts but no TTL stays after Unlock")
	for _, tt := range []struct {
		name string
		opts api.LockOptions
	}{
		{"default session", api.LockOptions{SessionName: "lock"}},
		{"SessionOpts with TTL", api.LockOptions{SessionOpts: &api.SessionEntry{Name: "lock", TTL: "15s"}}},
		{"SessionOpts without TTL", api.LockOptions{SessionOpts: &api.SessionEntry{Name: "lock"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// No synctest: a renewal every zero seconds stops a virtual clock.
			t.Parallel()
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			a, client, _ := newClient(t, vnet)
			defer a.Close()
			tt.opts.Key = "key"
			lock, err := client.LockOpts(&tt.opts)
			require.NoError(t, err)
			lost, err := lock.Lock(nil)
			require.NoError(t, err)
			require.NotNil(t, lost)
			require.Len(t, a.sessionIDs("lock"), 1)

			time.Sleep(8 * time.Second) // the first renewal is after 7.5s
			require.NoError(t, lock.Unlock())
			assert.Eventually(t, func() bool { return len(a.sessionIDs("lock")) == 0 },
				5*time.Second, 50*time.Millisecond, "the session is still there after Unlock")
		})
	}
}

// MonitorRetries lets a lock "ride out a brief Consul unavailability", and a
// session lives at least as long as its TTL. When the TTL is in SessionOpts,
// the renewal does not use it and gives up after SessionTTL, 15s by default.
// After an outage of 20 seconds, the session of 40 seconds is still there, but
// nobody renews it any more, and the lock is lost later on a healthy network.
func TestLockOutageShorterThanTTL(t *testing.T) {
	for _, tt := range []struct {
		name string
		opts api.LockOptions
		bug  bool
	}{
		{"TTL in SessionTTL", api.LockOptions{SessionTTL: "40s"}, false},
		{"TTL in SessionOpts", api.LockOptions{SessionOpts: &api.SessionEntry{TTL: "40s"}}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.bug {
				skipUpstreamBug(t, "https://github.com/hashicorp/consul/issues/24296", "Lock ignores the TTL of SessionOpts and stops renewing the session during a short outage")
			}
			run(t, func(t *testing.T, a *agent, client *api.Client) {
				tt.opts.Key = "key"
				tt.opts.MonitorRetries = 30
				lock, err := client.LockOpts(&tt.opts)
				require.NoError(t, err)
				lost, err := lock.Lock(nil)
				require.NoError(t, err)

				a.startOutage()
				time.Sleep(20 * time.Second)
				a.setFault(nil)
				healed := time.Now()
				select {
				case <-lost:
					t.Errorf("the lock was lost %v after the end of an outage of 20s, with a TTL of 40s", time.Since(healed))
				case <-time.After(10 * time.Minute):
				}
				assert.NoError(t, lock.Unlock())
			})
		})
	}
}

// Acquire documents: "On success, a channel is returned that represents our
// slot." While it waits, its session can end, for example because the node
// failed its health check for a moment. Acquire does not notice. Once a slot is
// free, it writes the dead session into the list of holders and returns
// success. Every other contender ignores that entry and takes the same slot.
func TestSemaphoreAcquireWithDeadSession(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/hashicorp/consul/issues/24297", "Semaphore.Acquire succeeds with a session that ended while it waited")
	run(t, func(t *testing.T, a *agent, client *api.Client) {
		holder, err := client.SemaphorePrefix("sem", 1)
		require.NoError(t, err)
		_, err = holder.Acquire(nil)
		require.NoError(t, err)

		waiter, err := client.SemaphoreOpts(&api.SemaphoreOptions{Prefix: "sem", Limit: 1, SessionName: "waiter"})
		require.NoError(t, err)
		type result struct {
			slot <-chan struct{}
			err  error
		}
		acquired := make(chan result, 1)
		go func() {
			slot, err := waiter.Acquire(nil)
			acquired <- result{slot, err}
		}()
		time.Sleep(time.Second)
		ids := a.sessionIDs("waiter")
		require.Len(t, ids, 1)
		a.destroySession(ids[0])
		time.Sleep(time.Minute)

		require.NoError(t, holder.Release())
		select {
		case res := <-acquired:
			if res.err == nil && res.slot != nil {
				assert.NotEmpty(t, a.sessionIDs("waiter"), "Acquire returned a slot, but its session ended a minute ago")
			}
		case <-time.After(time.Minute):
			t.Error("Acquire still waits for a free slot")
		}
	})
}

// A semaphore can use a session of the caller. If the network fails during
// Release, or after Acquire has taken the slot, the slot stays with that
// session. Release then says that the semaphore is not held, and Acquire waits
// for a free slot without seeing that it owns one. With a limit of one, it
// waits as long as the session lives. Lock recovers from the same fault,
// because it checks whether its own session already holds the key. The
// documentation does not mention this case.
func TestSemaphoreBlocksOnOwnSlot(t *testing.T) {
	for _, tt := range []struct {
		name  string
		fault func(t *testing.T, a *agent, sem *api.Semaphore)
		bug   bool
	}{
		{"no fault", func(t *testing.T, a *agent, sem *api.Semaphore) {
			_, err := sem.Acquire(nil)
			require.NoError(t, err)
			require.NoError(t, sem.Release())
		}, false},
		{"Release during an outage", func(t *testing.T, a *agent, sem *api.Semaphore) {
			_, err := sem.Acquire(nil)
			require.NoError(t, err)
			a.startOutage()
			require.Error(t, sem.Release())
			a.setFault(nil)
			_ = sem.Release() // a retry
		}, true},
		{"reply to Acquire lost", func(t *testing.T, a *agent, sem *api.Semaphore) {
			a.setFault(func(r *http.Request) fault {
				if r.URL.Query().Has("cas") {
					return loseReply
				}
				return noFault
			})
			_, err := sem.Acquire(nil)
			require.Error(t, err)
			a.setFault(nil)
		}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.bug {
				skipUpstreamBug(t, "not reported yet", "after a network error, a semaphore with the caller's session blocks on its own slot")
			}
			run(t, func(t *testing.T, a *agent, client *api.Client) {
				session, _, err := client.Session().Create(nil, nil)
				require.NoError(t, err)
				sem, err := client.SemaphoreOpts(&api.SemaphoreOptions{Prefix: "sem", Limit: 1, Session: session})
				require.NoError(t, err)
				tt.fault(t, a, sem)

				acquired := make(chan error, 1)
				go func() {
					_, err := sem.Acquire(nil)
					acquired <- err
				}()
				select {
				case err := <-acquired:
					assert.NoError(t, err)
				case <-time.After(time.Hour):
					t.Error("Acquire is still blocked after an hour, and the only holder is its own session")
				}
			})
		})
	}
}

// MonitorRetries makes the monitor of a lock "ride out a brief Consul
// unavailability". IsRetryableError "returns true for 500 errors from the
// Consul servers, and network connection errors". A connection that closes in
// the middle of a reply gives io.ErrUnexpectedEOF, which does not count, so the
// lock is reported as lost although its session still holds it.
func TestLockMonitorRetriesAfterCutReply(t *testing.T) {
	for _, tt := range []struct {
		name  string
		fault fault
		bug   bool
	}{
		{"closed before the reply", loseReply, false},
		{"closed in the middle of the reply", truncateReply, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.bug {
				skipUpstreamBug(t, "not reported yet", "MonitorRetries does not cover a reply that is cut in the middle")
			}
			run(t, func(t *testing.T, a *agent, client *api.Client) {
				lock, err := client.LockOpts(&api.LockOptions{Key: "key", MonitorRetries: 5})
				require.NoError(t, err)
				lost, err := lock.Lock(nil)
				require.NoError(t, err)
				time.Sleep(time.Second)

				a.startOutage()
				a.setFault(func(r *http.Request) fault {
					switch {
					case r.Method != http.MethodGet:
						return noFault
					case r.URL.Query().Has("index"):
						return refuse // net/http sends the interrupted query again
					default:
						return tt.fault // the retry of the monitor
					}
				})
				time.Sleep(5 * time.Second)
				a.setFault(nil)
				select {
				case <-lost:
					t.Error("the lock was reported as lost after a disconnect, with five retries left")
				case <-time.After(time.Minute):
				}
				assert.NoError(t, lock.Unlock())
			})
		})
	}
}

// An event watch passes "only the new events" to its handler, as a comment in
// its source says. After an error it forgets the last event that it has seen,
// so once the agent answers again, the handler gets all recent events a second
// time. The documentation does not mention this.
func TestEventWatchReplaysAfterOutage(t *testing.T) {
	for _, outage := range []bool{false, true} {
		name := "no outage"
		if outage {
			name = "outage"
		}
		t.Run(name, func(t *testing.T) {
			if outage {
				skipUpstreamBug(t, "not reported yet", "an event watch hands old events to its handler again after an error")
			}
			run(t, func(t *testing.T, a *agent, client *api.Client) {
				plan, err := watch.Parse(map[string]any{"type": "event", "name": "deploy"})
				require.NoError(t, err)
				var mu sync.Mutex
				var got []string
				plan.Handler = func(_ uint64, v any) {
					mu.Lock()
					defer mu.Unlock()
					for _, e := range v.([]*api.UserEvent) {
						got = append(got, string(e.Payload))
					}
				}
				go plan.RunWithClientAndHclog(client, hclog.NewNullLogger())
				defer plan.Stop()
				time.Sleep(time.Second)

				a.fire("deploy", "one")
				time.Sleep(time.Second)
				a.fire("deploy", "two")
				time.Sleep(time.Second)
				if outage {
					a.startOutage()
					time.Sleep(time.Second)
					a.setFault(nil)
				}
				time.Sleep(time.Minute)
				a.fire("deploy", "three")
				time.Sleep(time.Second)

				mu.Lock()
				defer mu.Unlock()
				assert.Equal(t, "one two three", strings.Join(got, " "))
			})
		})
	}
}

// Monitor documents: "Providing a non-nil stopCh can be used to close the
// connection and stop the log stream." After stopCh is closed, it first reads
// the reply to its end, and the reply of a running agent has no end. The
// connection and a goroutine stay, and the agent goes on sending its log.
func TestAgentMonitorStop(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/hashicorp/consul/issues/24298", "Agent.Monitor keeps its connection and goroutine after stopCh is closed")
	run(t, func(t *testing.T, a *agent, client *api.Client) {
		stop := make(chan struct{})
		logs, err := client.Agent().Monitor("debug", stop, nil)
		require.NoError(t, err)
		require.Equal(t, "a log line", <-logs)
		require.Equal(t, 1, a.openMonitors())

		close(stop)
		for range logs { // until Monitor closes it
		}
		time.Sleep(time.Hour)
		assert.Zero(t, a.openMonitors(), "log streams still open one hour after stopCh was closed")
	})
}
