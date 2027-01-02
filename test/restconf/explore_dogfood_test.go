package restconf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/restconftest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedRestconfDialFailPlan   = explore.MustPlan(explore.Step{Site: "dial:restconf", At: 1, Action: "refused"})
	pinnedRestconfReadStallPlan  = explore.MustPlan(explore.Step{Site: "dial:restconf:conn:read", At: 1, Action: "stall"})
	pinnedRestconfAcceptCutPlan  = explore.MustPlan(explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:8080", At: 1, Action: "cut-out:24:reset"})
	pinnedRestconfPutBeforePlan  = explore.MustPlan(explore.Step{Site: "restconf:put", At: 1, Action: "fail-before"})
	pinnedRestconfPutAfterPlan   = explore.MustPlan(explore.Step{Site: "restconf:put", At: 1, Action: "fail-after"})
	restconfInterfaceResourceURI = "/restconf/data/example:interface=eth0"
)

type restconfIfDoc struct {
	MTU int `json:"mtu"`
}

func TestExploreDogfoodRESTCONFEtagRetry(t *testing.T) {
	runScenario := func(maxAttempts int, regetOn412 bool) func(x *explore.T) {
		return func(x *explore.T) {
			recoveredDial := x.Goal("recovered-after-dial-fault")
			recoveredAccept := x.Goal("recovered-after-accept-fault")
			recoveredStreamReset := x.Goal("recovered-after-stream-reset")
			recoveredReadStall := x.Goal("recovered-after-read-stall")
			recoveredPutBefore := x.Goal("recovered-after-put-fail-before")
			recoveredPutAfter := x.Goal("recovered-after-put-fail-after")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			x.HookAccept(
				vnet,
				explore.WithAcceptFilter(func(info wiretest.ConnInfo) bool {
					return info.ServerAddr != nil && info.ServerAddr.String() == ln.Addr().String()
				}),
				explore.WithAcceptFaults(
					explore.AcceptReset(),
					explore.AcceptClose(),
					explore.AcceptCutAfterBytes(wiretest.DirOutbound, 24, true),
				),
			)

			var (
				mu           sync.Mutex
				mtu          = 1500
				etagSeq      = 1
				dropAfterReq = make(map[string]bool)
				putBeforeHit bool
				putAfterHit  bool
			)
			currentETag := func() string {
				return fmt.Sprintf(`"%d"`, etagSeq)
			}

			mux := http.NewServeMux()
			mux.HandleFunc(restconfInterfaceResourceURI, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					mu.Lock()
					doc := restconfIfDoc{MTU: mtu}
					etag := currentETag()
					mu.Unlock()
					w.Header().Set("Content-Type", restconftest.MediaTypeJSON)
					w.Header().Set("ETag", etag)
					_ = json.NewEncoder(w).Encode(doc)

				case http.MethodPut:
					reqID := r.Header.Get("X-Req-ID")
					body, err := io.ReadAll(r.Body)
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					var doc restconfIfDoc
					if err := json.Unmarshal(body, &doc); err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					ifMatch := r.Header.Get("If-Match")

					act := x.RunOp("restconf:put", func() {
						mu.Lock()
						defer mu.Unlock()
						if ifMatch != currentETag() {
							w.WriteHeader(http.StatusPreconditionFailed)
							return
						}
						mtu = doc.MTU
						etagSeq++
						w.Header().Set("ETag", currentETag())
						w.WriteHeader(http.StatusNoContent)
					})
					switch act {
					case explore.OpFailBefore:
						mu.Lock()
						putBeforeHit = true
						mu.Unlock()
						w.Header().Set("Retry-After", "0")
						w.WriteHeader(http.StatusServiceUnavailable)
					case explore.OpFailAfter:
						mu.Lock()
						putAfterHit = true
						if reqID != "" {
							dropAfterReq[reqID] = true
						}
						mu.Unlock()
					}

				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			})

			var droppedReqCount atomic.Int64
			srv := restconftest.NewUnstartedServer(x, mux)
			srv.Listener = ln
			srv.SetOnRequest(func(ex *restconftest.Exchange) {
				vals := ex.Headers["X-Req-Id"]
				if len(vals) == 0 {
					return
				}
				mu.Lock()
				drop := dropAfterReq[vals[0]]
				delete(dropAfterReq, vals[0])
				mu.Unlock()
				if drop {
					droppedReqCount.Add(1)
					ex.Drop()
				}
			})
			srv.Start()

			var clientResetCount atomic.Int64
			cliHost := vnet.NewHost("10.0.0.10")
			rawDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := cliHost.DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &restconfObsConn{Conn: c, resetCount: &clientResetCount}, nil
			}
			dial := x.WrapDialContext(
				rawDial,
				"dial:restconf",
				explore.WithDialFaults(explore.DialRefused()),
				explore.WithDialStreamOptions(
					explore.WithWriteFaults(explore.TransferReset()),
					explore.WithReadFaults(explore.TransferStall(), explore.TransferReset()),
				),
			)

			tr := &http.Transport{
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return dial(ctx, network, addr)
				},
				DisableKeepAlives: false,
			}
			x.Cleanup(tr.CloseIdleConnections)

			cli := &http.Client{
				Transport: tr,
				Timeout:   150 * time.Millisecond,
			}

			var (
				etag           string
				sawDialErr     bool
				sawStreamReset bool
				sawReadStall   bool
				sawAcceptErr   bool
				converged      bool
			)
			for attempt := 1; attempt <= maxAttempts; attempt++ {
				if etag == "" {
					getReq, err := http.NewRequestWithContext(x.Context(), http.MethodGet, srv.URL+restconfInterfaceResourceURI, nil)
					if err != nil {
						x.Fatal(err)
					}
					getReq.Header.Set("Accept", restconftest.MediaTypeJSON)
					resetsBefore := clientResetCount.Load()
					start := time.Now()
					resp, err := cli.Do(getReq)
					if err != nil {
						switch {
						case errors.Is(err, syscall.ECONNREFUSED):
							sawDialErr = true
						case clientResetCount.Load() > resetsBefore:
							sawStreamReset = true
						case time.Since(start) >= 150*time.Millisecond:
							sawReadStall = true
						default:
							sawAcceptErr = true
						}
						continue
					}
					var doc restconfIfDoc
					decodeErr := json.NewDecoder(resp.Body).Decode(&doc)
					_ = resp.Body.Close()
					if decodeErr != nil || resp.StatusCode != http.StatusOK {
						if clientResetCount.Load() > resetsBefore {
							sawStreamReset = true
						} else {
							sawAcceptErr = true
						}
						continue
					}
					if doc.MTU == 9000 {
						converged = true
						break
					}
					etag = resp.Header.Get("ETag")
					if etag == "" {
						x.Fatal("GET response missing ETag")
					}
				}

				payload := []byte(`{"mtu":9000}`)
				putReq, err := http.NewRequestWithContext(x.Context(), http.MethodPut, srv.URL+restconfInterfaceResourceURI, bytes.NewReader(payload))
				if err != nil {
					x.Fatal(err)
				}
				putReq.Header.Set("Content-Type", restconftest.MediaTypeJSON)
				putReq.Header.Set("If-Match", etag)
				putReq.Header.Set("X-Req-ID", strconv.Itoa(attempt))

				resetsBefore := clientResetCount.Load()
				dropsBefore := droppedReqCount.Load()
				start := time.Now()
				resp, err := cli.Do(putReq)
				if err != nil {
					switch {
					case errors.Is(err, syscall.ECONNREFUSED):
						sawDialErr = true
					case clientResetCount.Load() > resetsBefore:
						sawStreamReset = true
					case time.Since(start) >= 150*time.Millisecond:
						sawReadStall = true
					case droppedReqCount.Load() > dropsBefore:
						// Post-commit ex.Drop() is tracked via putAfterHit.
					default:
						sawAcceptErr = true
					}
					continue
				}
				_ = resp.Body.Close()

				switch resp.StatusCode {
				case http.StatusNoContent:
					converged = true
				case http.StatusServiceUnavailable:
				case http.StatusPreconditionFailed:
					if regetOn412 {
						etag = ""
					}
				default:
					x.Fatalf("unexpected PUT status %d", resp.StatusCode)
				}
				if converged {
					break
				}
			}

			if !converged {
				x.Fatalf("RESTCONF PUT did not converge within %d attempts (regetOn412=%v)", maxAttempts, regetOn412)
			}
			mu.Lock()
			gotMTU := mtu
			beforeHit := putBeforeHit
			afterHit := putAfterHit
			mu.Unlock()
			if gotMTU != 9000 {
				x.Fatalf("final MTU = %d, want 9000", gotMTU)
			}

			recoveredDial.ReachIf(sawDialErr)
			recoveredAccept.ReachIf(sawAcceptErr)
			recoveredStreamReset.ReachIf(sawStreamReset)
			recoveredReadStall.ReachIf(sawReadStall)
			recoveredPutBefore.ReachIf(beforeHit)
			recoveredPutAfter.ReachIf(afterHit)
		}
	}

	t.Run("FindsMinimalOneFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1, true), explore.WithMaxFaults(1))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 1, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedRestconfDialFailPlan), "got plan %s, want %s", f.Plan, pinnedRestconfDialFailPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Without re-GET on 412, a post-commit reply drop leaves the client
		// retrying with a stale ETag until attempts are exhausted.
		_, err := explore.Check(t, runScenario(4, false), explore.WithReplay(pinnedRestconfPutAfterPlan))
		require.Error(t, err)

		for _, tc := range []struct {
			plan explore.Plan
			goal string
		}{
			{pinnedRestconfReadStallPlan, "recovered-after-read-stall"},
			{pinnedRestconfAcceptCutPlan, "recovered-after-accept-fault"},
			{pinnedRestconfPutBeforePlan, "recovered-after-put-fail-before"},
			{pinnedRestconfPutAfterPlan, "recovered-after-put-fail-after"},
		} {
			rep := explore.Replay(t, tc.plan, runScenario(4, true))
			assert.True(t, rep.Replay, "plan %s", tc.plan)
			assert.Equal(t, 1, rep.Runs, "plan %s", tc.plan)
			assert.Greater(t, rep.Sometimes[tc.goal].TrueCount, 0, "plan %s goal %s", tc.plan, tc.goal)
		}
	})

	t.Run("PassesWithEtagRetry", func(t *testing.T) {
		rep := explore.Run(t, runScenario(4, true), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"recovered-after-dial-fault",
			"recovered-after-accept-fault",
			"recovered-after-stream-reset",
			"recovered-after-read-stall",
			"recovered-after-put-fail-before",
			"recovered-after-put-fail-after",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

type restconfObsConn struct {
	net.Conn
	resetCount *atomic.Int64
}

func (c *restconfObsConn) Reset() error {
	c.resetCount.Add(1)
	if r, ok := c.Conn.(interface{ Reset() error }); ok {
		return r.Reset()
	}
	return c.Conn.Close()
}
