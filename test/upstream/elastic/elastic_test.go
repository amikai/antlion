package elastic_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/elastic/elastic-transport-go/v8/elastictransport"
)

func skipElasticBug(t *testing.T, issueURL, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in elastic/elastic-transport-go v8.11.0 (" + issueURL + "): " + symptom)
	}
}

func mustParseURLs(t testing.TB, raw ...string) []*url.URL {
	t.Helper()
	urls := make([]*url.URL, len(raw))
	for i, s := range raw {
		u, err := url.Parse(s)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", s, err)
		}
		urls[i] = u
	}
	return urls
}

func startESNode(x *explore.T, vnet *wiretest.Net, addr string, h http.Handler) {
	ln := vnet.MustListen("tcp", addr)
	srv := &http.Server{Handler: h}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	x.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
}

func makeReplayTransport(x *explore.T, cliHost *wiretest.Host) *http.Transport {
	tr := &http.Transport{
		DialContext: x.WrapDialContext(
			cliHost.DialContext,
			"dial:es",
			explore.WithDialFaults(explore.DialRefused()),
			explore.WithDialSite(func(info explore.DialInfo) (string, bool) {
				return "dial:" + info.Address, true
			}),
		),
	}
	x.Cleanup(func() {
		synctest.Wait()
		tr.CloseIdleConnections()
		synctest.Wait()
	})
	return tr
}

func clusterNodesJSON(includeN3 bool) []byte {
	if includeN3 {
		return []byte(`{"nodes":{` +
			`"n1":{"name":"n1","http":{"publish_address":"10.0.1.1:9200"},"roles":["data"]},` +
			`"n2":{"name":"n2","http":{"publish_address":"10.0.1.2:9200"},"roles":["data"]},` +
			`"n3":{"name":"n3","http":{"publish_address":"10.0.1.3:9200"},"roles":["data"]}` +
			`}}`)
	}
	return []byte(`{"nodes":{` +
		`"n1":{"name":"n1","http":{"publish_address":"10.0.1.1:9200"},"roles":["data"]},` +
		`"n2":{"name":"n2","http":{"publish_address":"10.0.1.2:9200"},"roles":["data"]}` +
		`}}`)
}

// Contract (elastictransport/connection.go, statusConnectionPool.Update & scheduleResurrect):
// "Update merges the existing live and dead connections with the latest nodes discovered from
// the cluster." Removing a host must remove it from both live and dead sets without letting a
// pending 60s scheduleResurrect timer re-append the removed *Connection into cp.live (serving
// traffic to a decommissioned node or producing duplicate live entries if re-added).
//
// Also violated by OnFailure (connection.go:334-347), which calls markAsDead() and
// scheduleResurrect() before checking cp.live membership.
func TestElasticPoolZombieResurrectionAndDuplicates(t *testing.T) {
	skipElasticBug(t, "https://github.com/elastic/elastic-transport-go/issues/116", "statusConnectionPool.Update/OnFailure leaves scheduleResurrect timer running, resurrecting removed nodes and creating duplicate live URLs after 60s")

	plan := explore.MustPlan(explore.Step{Site: "dial:10.0.1.3:9200", At: 1, Action: "refused"})

	t.Run("RemovedWhileDead", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() {
			wall := time.Since(wallStart)
			t.Logf("plan=%s virtual=%v wall=%v speedup=%.1fx", plan, virt, wall, float64(virt)/float64(max(wall, 1)))
		}()

		explore.Replay(t, plan, func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(101)
			x.Cleanup(func() { _ = vnet.Close() })

			var topoMu sync.Mutex
			includeN3 := true
			var removed atomic.Bool
			var n3Hits atomic.Int64

			mkHandler := func(name string) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					if name == "n3" && removed.Load() {
						n3Hits.Add(1)
					}
					w.Header().Set("X-Elastic-Product", "Elasticsearch")
					w.Header().Set("Content-Type", "application/json")
					if r.URL.Path == "/_nodes/http" {
						topoMu.Lock()
						inc := includeN3
						topoMu.Unlock()
						_, _ = w.Write(clusterNodesJSON(inc))
						return
					}
					_, _ = fmt.Fprintf(w, `{"node":"%s"}`, name)
				}
			}

			startESNode(x, vnet, "10.0.1.1:9200", mkHandler("n1"))
			startESNode(x, vnet, "10.0.1.2:9200", mkHandler("n2"))
			startESNode(x, vnet, "10.0.1.3:9200", mkHandler("n3"))

			cliHost := vnet.NewHost("10.0.0.10")
			client, err := elastictransport.New(elastictransport.Config{
				URLs: mustParseURLs(x,
					"http://10.0.1.1:9200",
					"http://10.0.1.2:9200",
					"http://10.0.1.3:9200",
				),
				Transport:  makeReplayTransport(x, cliHost),
				MaxRetries: 2,
			})
			if err != nil {
				x.Fatalf("elastictransport.New: %v", err)
			}
			x.Cleanup(func() { _ = client.Close(context.Background()) })

			// Hit all 3 nodes so 10.0.1.3:9200 fails and schedules the real 60s resurrection timer.
			for range 3 {
				req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
				if res, err := client.Perform(req); err == nil {
					_, _ = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
				}
			}

			// Decommission n3 via discovery while its 60s resurrect timer is pending.
			topoMu.Lock()
			includeN3 = false
			topoMu.Unlock()
			if err := client.DiscoverNodes(); err != nil {
				x.Fatalf("DiscoverNodes: %v", err)
			}
			removed.Store(true)

			// Advance virtual clock past default ResurrectTimeoutInitial (60s).
			time.Sleep(61 * time.Second)

			for _, u := range client.URLs() {
				if u.Host == "10.0.1.3:9200" {
					x.Errorf("removed node resurrected into URLs=%v at t=61s", client.URLs())
				}
			}
			for range 3 {
				req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
				if res, err := client.Perform(req); err == nil {
					_, _ = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
				}
			}
			if h := n3Hits.Load(); h > 0 {
				x.Errorf("removed node received %d live requests after resurrection", h)
			}
		}, explore.WithStallTimeout(5*time.Second))
	})

	t.Run("DuplicateAfterReAdd", func(t *testing.T) {
		wallStart := time.Now()
		var virt time.Duration
		defer func() {
			wall := time.Since(wallStart)
			t.Logf("plan=%s virtual=%v wall=%v speedup=%.1fx", plan, virt, wall, float64(virt)/float64(max(wall, 1)))
		}()

		explore.Replay(t, plan, func(x *explore.T) {
			vStart := time.Now()
			defer func() { virt = time.Since(vStart) }()

			vnet := wiretest.NewNet(102)
			x.Cleanup(func() { _ = vnet.Close() })

			var topoMu sync.Mutex
			includeN3 := true
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				if r.URL.Path == "/_nodes/http" {
					topoMu.Lock()
					inc := includeN3
					topoMu.Unlock()
					_, _ = w.Write(clusterNodesJSON(inc))
					return
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			})

			startESNode(x, vnet, "10.0.1.1:9200", h)
			startESNode(x, vnet, "10.0.1.2:9200", h)
			startESNode(x, vnet, "10.0.1.3:9200", h)

			cliHost := vnet.NewHost("10.0.0.10")
			client, err := elastictransport.New(elastictransport.Config{
				URLs: mustParseURLs(x,
					"http://10.0.1.1:9200",
					"http://10.0.1.2:9200",
					"http://10.0.1.3:9200",
				),
				Transport:  makeReplayTransport(x, cliHost),
				MaxRetries: 2,
			})
			if err != nil {
				x.Fatalf("elastictransport.New: %v", err)
			}
			x.Cleanup(func() { _ = client.Close(context.Background()) })

			for range 3 {
				req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
				if res, err := client.Perform(req); err == nil {
					_, _ = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
				}
			}

			// Remove n3 while dead, then re-add it 10s later before the old 60s timer fires.
			topoMu.Lock()
			includeN3 = false
			topoMu.Unlock()
			if err := client.DiscoverNodes(); err != nil {
				x.Fatalf("DiscoverNodes (remove n3): %v", err)
			}

			time.Sleep(10 * time.Second)

			topoMu.Lock()
			includeN3 = true
			topoMu.Unlock()
			if err := client.DiscoverNodes(); err != nil {
				x.Fatalf("DiscoverNodes (re-add n3): %v", err)
			}

			time.Sleep(51 * time.Second)

			counts := map[string]int{}
			urls := client.URLs()
			for _, u := range urls {
				counts[u.Host]++
				if counts[u.Host] > 1 {
					x.Errorf("host %s appears %d times in URLs=%v at t=61s", u.Host, counts[u.Host], urls)
				}
			}
		}, explore.WithStallTimeout(5*time.Second))
	})
}

// Contract (elastictransport/connection.go, statusConnectionPool.Next & scheduleResurrect):
// When all connections are dead, Next() force-resurrects one dead connection via resurrect(c, false)
// without stopping its prior 60s timer goroutine. On the next failure (Failures=2 -> 120s backoff,
// up to 1920s), scheduleResurrect spawns a second goroutine; the stale 60s timer fires early and
// bypasses exponential backoff while leaking sleeping timer goroutines on every failed retry.
func TestElasticPoolDuplicateResurrectBypassesBackoff(t *testing.T) {
	skipElasticBug(t, "https://github.com/elastic/elastic-transport-go/issues/116", "Next() force-revival leaves prior 60s scheduleResurrect timer active, bypassing 120s backoff and leaking timer goroutines")

	plan := explore.MustPlan(explore.Step{Site: "dial:10.0.1.1:9200", At: 1, Action: "refused"}, explore.Step{Site: "dial:10.0.1.2:9200", At: 1, Action: "refused"})
	wallStart := time.Now()
	var virt time.Duration
	defer func() {
		wall := time.Since(wallStart)
		t.Logf("plan=%s virtual=%v wall=%v speedup=%.1fx", plan, virt, wall, float64(virt)/float64(max(wall, 1)))
	}()

	explore.Replay(t, plan, func(x *explore.T) {
		vStart := time.Now()
		defer func() { virt = time.Since(vStart) }()

		vnet := wiretest.NewNet(103)
		x.Cleanup(func() { _ = vnet.Close() })

		// Neither 10.0.1.1:9200 nor 10.0.1.2:9200 has a listener, so after the pinned
		// first-dial fault steps fire, subsequent retries continue to hit real connection refused.
		cliHost := vnet.NewHost("10.0.0.10")
		client, err := elastictransport.New(elastictransport.Config{
			URLs: mustParseURLs(x,
				"http://10.0.1.1:9200",
				"http://10.0.1.2:9200",
			),
			Transport:  makeReplayTransport(x, cliHost),
			MaxRetries: 0,
		})
		if err != nil {
			x.Fatalf("elastictransport.New: %v", err)
		}
		x.Cleanup(func() { _ = client.Close(context.Background()) })

		// t=0s: both nodes fail once (Failures=1 -> 60s timers).
		for range 2 {
			req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
			_, _ = client.Perform(req)
		}

		// t=10s: all nodes are dead -> Next() force-resurrects one dead node, which fails again
		// (Failures=2 -> expected 120s backoff until t=130s).
		time.Sleep(10 * time.Second)
		req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
		_, _ = client.Perform(req)

		// t=61s: only 51s after Failures=2 failure; node must not be resurrected yet.
		time.Sleep(51 * time.Second)
		if live := client.URLs(); len(live) >= 2 {
			x.Errorf("node with Failures=2 resurrected at t=61s (expected >= t=130s): live=%v", live)
		}

		// Repeated failures during outage must not accumulate duplicate timer goroutines.
		base := runtime.NumGoroutine()
		for range 10 {
			time.Sleep(1 * time.Second)
			req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
			_, _ = client.Perform(req)
		}
		if delta := runtime.NumGoroutine() - base; delta > 2 {
			x.Errorf("leaked +%d scheduleResurrect timer goroutines for 2 dead nodes", delta)
		}
	}, explore.WithStallTimeout(5*time.Second))
}

// Contract (elastictransport/connection.go, statusConnectionPool.Close & OnFailure):
// "Close closes the connection pool. After which it is no longer possible to use the pool.
// It will wait until all pending resurrection routines have successfully been cancelled."
//
// Close() calls resurrectWaitGroup.Wait() without holding cp.Lock(), while OnFailure() holds
// cp.Lock() without checking whether the pool is closed and calls scheduleResurrect() ->
// resurrectWaitGroup.Add(1). This violates sync.WaitGroup's concurrent Add/Wait contract,
// triggering a deterministic -race data race and potential WaitGroup reuse panic.
func TestElasticPoolCloseOnFailureWaitGroupRace(t *testing.T) {
	skipElasticBug(t, "https://github.com/elastic/elastic-transport-go/issues/117", "statusConnectionPool.Close() races with OnFailure()/scheduleResurrect() on resurrectWaitGroup (DATA RACE / WaitGroup reuse panic)")

	plan := explore.MustPlan(explore.Step{Site: "dial:10.0.1.2:9200", At: 1, Action: "refused"})
	wallStart := time.Now()
	var virt time.Duration
	defer func() {
		wall := time.Since(wallStart)
		t.Logf("plan=%s virtual=%v wall=%v", plan, virt, wall)
	}()

	explore.Replay(t, plan, func(x *explore.T) {
		vStart := time.Now()
		defer func() { virt = time.Since(vStart) }()

		vnet := wiretest.NewNet(104)
		x.Cleanup(func() { _ = vnet.Close() })
		cliHost := vnet.NewHost("10.0.0.10")

		for i := range 30 {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once

			baseDial := x.WrapDialContext(
				cliHost.DialContext,
				"dial:es",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialSite(func(info explore.DialInfo) (string, bool) {
					return "dial:" + info.Address, true
				}),
			)
			tr := &http.Transport{
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					once.Do(func() { close(entered) })
					<-release
					return baseDial(ctx, network, addr)
				},
			}

			client, err := elastictransport.New(elastictransport.Config{
				URLs: mustParseURLs(x,
					"http://10.0.1.1:9200",
					"http://10.0.1.2:9200",
				),
				Transport:  tr,
				MaxRetries: 0,
			})
			if err != nil {
				x.Fatalf("iteration %d: elastictransport.New: %v", i, err)
			}

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequestWithContext(x.Context(), "GET", "/", nil)
				_, _ = client.Perform(req)
			}()
			<-entered
			go func() {
				defer wg.Done()
				_ = client.Close(context.Background())
			}()
			close(release)
			wg.Wait()
			synctest.Wait()
			tr.CloseIdleConnections()
			synctest.Wait()
		}
	}, explore.WithStallTimeout(5*time.Second))
}
