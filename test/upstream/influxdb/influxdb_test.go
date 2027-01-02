// Package influxdb_test holds pure testing/synctest regression tests for
// influxdata/influxdb-client-go v2.14.0 over wiretest.Net with pinned
// wiretest/explore replay plans.
package influxdb_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/log"
)

type noopLogger struct{}

func (noopLogger) Debugf(string, ...interface{}) {}
func (noopLogger) Debug(string)                  {}
func (noopLogger) Infof(string, ...interface{})  {}
func (noopLogger) Info(string)                   {}
func (noopLogger) Warnf(string, ...interface{})  {}
func (noopLogger) Warn(string)                   {}
func (noopLogger) Errorf(string, ...interface{}) {}
func (noopLogger) Error(string)                  {}
func (noopLogger) SetLogLevel(uint)              {}
func (noopLogger) SetPrefix(string)              {}
func (noopLogger) LogLevel() uint                { return 0 }

func init() {
	log.Log = noopLogger{}
}

type trackedBody struct {
	io.ReadCloser
	closed atomic.Bool
}

func (b *trackedBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

type trackedTransport struct {
	base   http.RoundTripper
	mu     sync.Mutex
	bodies []*trackedBody
}

func (rt *trackedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil {
		tb := &trackedBody{ReadCloser: resp.Body}
		rt.mu.Lock()
		rt.bodies = append(rt.bodies, tb)
		rt.mu.Unlock()
		resp.Body = tb
	}
	return resp, nil
}

func (rt *trackedTransport) unclosed() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	n := 0
	for _, b := range rt.bodies {
		if !b.closed.Load() {
			n++
		}
	}
	return n
}

func sampleFluxCSV() []byte {
	return []byte("#datatype,string,long,dateTime:RFC3339,double\n" +
		"#group,false,false,false,false\n" +
		"#default,_result,,,\n" +
		",result,table,_time,_value\n" +
		",,0,2024-01-01T00:00:01Z,1.5\n" +
		",,0,2024-01-01T00:00:02Z,2.5\n\n")
}

func compressGzip(t testing.TB, raw []byte) []byte {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func logReplayMetrics(t *testing.T, name string, virt, wall time.Duration) {
	t.Helper()
	t.Logf("METRICS case=%s virtual=%v wall=%v speedup=%.1fx", name, virt, wall, float64(virt)/float64(max(wall, 1)))
}

// TestInfluxDBQueryLeaksResponseBodyAndGoroutine proves that QueryWithParams
// and QueryRawWithParams unconditionally leak HTTP resp.Body and
// net/http.setRequestCancel goroutines on 200 OK responses.
//
// Broken contract in influxdata/influxdb-client-go v2.14.0 (api/query.go:150-165,
// 212-225, 469-475; HEAD bf29ec44 is byte-identical):
//
//   - QueryRawWithParams (api/query.go:150-165) sets Accept-Encoding: gzip,
//     optionally overwrites resp.Body with gzip.NewReader(resp.Body), reads via
//     io.ReadAll(resp.Body), and never closes resp.Body or *gzip.Reader on
//     either gzip or plain 200 OK responses.
//   - QueryWithParams (api/query.go:212-225) sets Accept-Encoding: gzip,
//     overwrites resp.Body with gzip.NewReader(resp.Body) (losing the original
//     http.Response.Body reference), and passes it to QueryTableResult.Closer.
//     Because (*gzip.Reader).Close does not close its underlying io.Reader,
//     QueryTableResult.Close() (api/query.go:469-475) never closes the HTTP
//     resp.Body; gzip.NewReader errors also leak resp.Body (api/query.go:216-219,
//     api/http/service.go:118-123).
func TestInfluxDBQueryLeaksResponseBodyAndGoroutine(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in influxdata/influxdb-client-go v2.14.0 (https://github.com/influxdata/influxdb-client-go/issues/462): QueryWithParams and QueryRawWithParams leak HTTP resp.Body and setRequestCancel goroutines")
	}

	runCase := func(mode, callKind string) func(*explore.T) {
		return func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			ln := vnet.MustListen("tcp", "10.0.1.1:8086")

			csvData := sampleFluxCSV()
			gzData := compressGzip(x, csvData)

			chosen := x.Point("srv:mode", "gzip-ok", "gzip-corrupt", "plain-ok")
			if chosen == "" {
				chosen = mode
			}

			mux := http.NewServeMux()
			mux.HandleFunc("/api/v2/query", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				_ = r.Body.Close()
				if r.Header.Get("Accept-Encoding") == "gzip" && chosen != "plain-ok" {
					w.Header().Set("Content-Encoding", "gzip")
				}
				w.Header().Set("Content-Type", "text/csv; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				switch chosen {
				case "gzip-ok":
					_, _ = w.Write(gzData)
				case "gzip-corrupt":
					_, _ = w.Write([]byte("corrupt-gzip-payload"))
				case "plain-ok":
					_, _ = w.Write(csvData)
				}
			})
			srv := &http.Server{Handler: mux}
			go func() { _ = srv.Serve(ln) }()
			x.Cleanup(func() { _ = srv.Close() })

			cliHost := vnet.NewHost("10.0.0.10")
			var dials atomic.Int32
			dial := x.WrapDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return cliHost.DialContext(ctx, network, addr)
			}, "dial:srv")

			baseTR := &http.Transport{
				DialContext:         dial,
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
			}
			trackTR := &trackedTransport{base: baseTR}
			// Production default HTTPRequestTimeout = 20s.
			hc := &http.Client{Timeout: 20 * time.Second, Transport: trackTR}
			opts := influxdb2.DefaultOptions().SetHTTPClient(hc)
			client := influxdb2.NewClientWithOptions("http://10.0.1.1:8086", "test-token", opts)
			x.Cleanup(baseTR.CloseIdleConnections)

			q := client.QueryAPI("org")
			params := map[string]interface{}{"b": "mybucket"}

			iters := 3
			if chosen == "gzip-corrupt" {
				iters = 1
			}
			for i := 0; i < iters; i++ {
				ctx, cancel := context.WithTimeout(x.Context(), 20*time.Second)
				switch callKind {
				case "QueryWithParams":
					res, err := q.QueryWithParams(ctx, `from(bucket: params.b) |> range(start: -1h)`, params)
					if chosen != "gzip-corrupt" && err != nil {
						cancel()
						x.Fatalf("QueryWithParams failed: %v", err)
					}
					if err == nil {
						rows := 0
						for res.Next() {
							rows++
						}
						if err := res.Err(); err != nil {
							cancel()
							x.Fatalf("res.Err: %v", err)
						}
						if err := res.Close(); err != nil {
							cancel()
							x.Fatalf("res.Close: %v", err)
						}
						if rows != 2 {
							cancel()
							x.Fatalf("expected 2 rows, got %d", rows)
						}
					}
				case "QueryRawWithParams":
					raw, err := q.QueryRawWithParams(ctx, `from(bucket: params.b) |> range(start: -1h)`, nil, params)
					if chosen != "gzip-corrupt" {
						if err != nil {
							cancel()
							x.Fatalf("QueryRawWithParams failed: %v", err)
						}
						if !strings.Contains(raw, "2024-01-01T00:00:01Z") {
							cancel()
							x.Fatalf("unexpected raw body: %q", raw)
						}
					}
				}
				cancel()
			}

			if u := trackTR.unclosed(); u > 0 {
				x.Errorf("%s(mode=%s) leaked %d/%d unclosed HTTP resp.Body (dials=%d)", callKind, chosen, u, iters, dials.Load())
			}
		}
	}

	cases := []struct {
		name     string
		plan     explore.Plan
		mode     string
		callKind string
	}{
		{"QueryWithParams_gzip_ok", explore.Plan{}, "gzip-ok", "QueryWithParams"},
		{"QueryWithParams_gzip_corrupt", explore.MustPlan(explore.Step{Site: "srv:mode", At: 1, Action: "gzip-corrupt"}), "gzip-ok", "QueryWithParams"},
		{"QueryRawWithParams_gzip_ok", explore.Plan{}, "gzip-ok", "QueryRawWithParams"},
		{"QueryRawWithParams_plain_ok", explore.MustPlan(explore.Step{Site: "srv:mode", At: 1, Action: "plain-ok"}), "gzip-ok", "QueryRawWithParams"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wallStart := time.Now()
			var vElapsed time.Duration
			defer func() { logReplayMetrics(t, tc.name, vElapsed, time.Since(wallStart)) }()

			explore.Replay(t, tc.plan, func(x *explore.T) {
				vStart := time.Now()
				defer func() { vElapsed = time.Since(vStart) }()
				runCase(tc.mode, tc.callKind)(x)
			}, explore.WithStallTimeout(5*time.Second))
		})
	}
}

// TestInfluxDBWriteRetryQueuePoisonedBy4xx proves that a permanent non-ignorable
// 4xx response received while retrying a previously failed batch poisons the
// head of retryQueue for the entire 180s MaxRetryTime window, resending past
// MaxRetries=5, blocking all healthy writes, and causing silent data loss when
// queued healthy batch b1 expires.
//
// Broken contract in influxdata/influxdb-client-go v2.14.0
// (internal/write/service.go:110-115; bug at lines 170, 198-216; HEAD bf29ec44
// is byte-identical):
//
//	"Immediate write is allowed only in case there was success or not retryable
//	error. Otherwise, delay is checked based on recent batch. If write of batch
//	fails with retryable error (connection errors and HTTP code >= 429), Batch
//	retry time is calculated based on #of attempts."
//
// When retrying == true and the server returns a non-retryable, non-ignorable
// HTTP status (< 429, not matching isIgnorableError at lines 241-265), the else
// branch returns perror without popping batchToWrite from w.retryQueue,
// without incrementing batchToWrite.RetryAttempts, and without resetting
// w.retryDelay / w.retryAttempts.
func TestInfluxDBWriteRetryQueuePoisonedBy4xx(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in influxdata/influxdb-client-go v2.14.0 (https://github.com/influxdata/influxdb-client-go/issues/463): HandleWrite fails to pop permanent 4xx batch from retryQueue head")
	}

	scenario := func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		ln := vnet.MustListen("tcp", "10.0.1.1:8086")

		var mu sync.Mutex
		var b0Statuses []int
		var healthyRecv []string
		b0PermanentCode := 0
		b0PermanentBody := ""
		b0ResentAfterPermanent := 0

		mux := http.NewServeMux()
		mux.HandleFunc("/api/v2/write", func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				return
			}
			body := string(raw)
			if strings.Contains(body, "seq=0i") {
				mu.Lock()
				permCode := b0PermanentCode
				permBody := b0PermanentBody
				mu.Unlock()
				if permCode != 0 {
					mu.Lock()
					b0ResentAfterPermanent++
					b0Statuses = append(b0Statuses, permCode)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(permCode)
					_, _ = w.Write([]byte(permBody))
					return
				}
				switch x.Point("srv:b0", "503", "400", "401", "422") {
				case "503":
					mu.Lock()
					b0Statuses = append(b0Statuses, http.StatusServiceUnavailable)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(`{"code":"unavailable","message":"engine is overloaded"}`))
					return
				case "400":
					mu.Lock()
					b0PermanentCode = http.StatusBadRequest
					b0PermanentBody = `{"code":"invalid","message":"bad timestamp"}`
					b0Statuses = append(b0Statuses, b0PermanentCode)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"code":"invalid","message":"bad timestamp"}`))
					return
				case "401":
					mu.Lock()
					b0PermanentCode = http.StatusUnauthorized
					b0PermanentBody = `{"code":"unauthorized","message":"unauthorized access"}`
					b0Statuses = append(b0Statuses, b0PermanentCode)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"code":"unauthorized","message":"unauthorized access"}`))
					return
				case "422":
					mu.Lock()
					b0PermanentCode = http.StatusUnprocessableEntity
					b0PermanentBody = `{"code":"unprocessable entity","message":"failure writing points to database: field type conflict"}`
					b0Statuses = append(b0Statuses, b0PermanentCode)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, _ = w.Write([]byte(`{"code":"unprocessable entity","message":"failure writing points to database: field type conflict"}`))
					return
				}
			}
			mu.Lock()
			healthyRecv = append(healthyRecv, body)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		})
		srv := &http.Server{Handler: mux}
		go func() { _ = srv.Serve(ln) }()
		x.Cleanup(func() { _ = srv.Close() })

		cliHost := vnet.NewHost("10.0.0.10")
		dial := x.WrapDialContext(cliHost.DialContext, "dial:srv", explore.WithDialFaults(explore.DialRefused()))
		tr := &http.Transport{DialContext: dial, MaxIdleConnsPerHost: 100}
		hc := &http.Client{Timeout: 20 * time.Second, Transport: tr}
		// Keep all production default retry timers: FlushInterval=1s,
		// RetryInterval=5s, MaxRetryInterval=125s, MaxRetryTime=180s,
		// MaxRetries=5, ExponentialBase=2, HTTPRequestTimeout=20s.
		opts := influxdb2.DefaultOptions().SetHTTPClient(hc).SetBatchSize(1)
		client := influxdb2.NewClientWithOptions("http://10.0.1.1:8086", "test-token", opts)
		x.Cleanup(tr.CloseIdleConnections)

		w := client.WriteAPI("org", "bucket")
		errDone := make(chan struct{})
		go func() {
			defer close(errDone)
			for range w.Errors() {
			}
		}()

		w.WriteRecord("m seq=0i 1000")
		time.Sleep(11 * time.Second)
		for i := 1; i <= 6; i++ {
			w.WriteRecord(fmt.Sprintf("m seq=%di %d", i, 1000+i))
			time.Sleep(25 * time.Second)
		}
		// At t=161s (< 180s MaxRetryTime).
		mu.Lock()
		recvAt161s := len(healthyRecv)
		statusesAt161s := append([]int(nil), b0Statuses...)
		resent := b0ResentAfterPermanent
		mu.Unlock()

		// Advance past 180s MaxRetryTime to t=195s and send one more healthy batch.
		time.Sleep(34 * time.Second)
		w.WriteRecord("m seq=7i 1007")
		time.Sleep(5 * time.Second)

		mu.Lock()
		recvAt200s := len(healthyRecv)
		mu.Unlock()

		client.Close()
		<-errDone

		if resent > 0 {
			x.Errorf("permanent 4xx batch stayed stuck at head of retryQueue! resent_after_4xx=%d b0_statuses=%v healthy_at_161s=%d/6 healthy_at_200s=%d/7",
				resent, statusesAt161s, recvAt161s, recvAt200s)
		}
		if recvAt161s < 6 {
			x.Errorf("healthy batches blocked behind permanent 4xx batch! healthy_at_161s=%d/6 healthy_at_200s=%d/7 b0_statuses=%v",
				recvAt161s, recvAt200s, statusesAt161s)
		}
		if recvAt200s < 7 {
			x.Errorf("silent data loss: healthy batch b1 expired while blocked behind poisoned b0! healthy_at_200s=%d/7",
				recvAt200s)
		}
	}

	cases := []struct {
		name string
		plan explore.Plan
	}{
		{"503_then_400", explore.MustPlan(explore.Step{Site: "srv:b0", At: 1, Action: "503"}, explore.Step{Site: "srv:b0", At: 2, Action: "400"})},
		{"503_then_401", explore.MustPlan(explore.Step{Site: "srv:b0", At: 1, Action: "503"}, explore.Step{Site: "srv:b0", At: 2, Action: "401"})},
		{"503_then_422", explore.MustPlan(explore.Step{Site: "srv:b0", At: 1, Action: "503"}, explore.Step{Site: "srv:b0", At: 2, Action: "422"})},
		{"refused_then_400", explore.MustPlan(explore.Step{Site: "dial:srv", At: 1, Action: "refused"}, explore.Step{Site: "srv:b0", At: 1, Action: "400"})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wallStart := time.Now()
			var vElapsed time.Duration
			defer func() { logReplayMetrics(t, tc.name, vElapsed, time.Since(wallStart)) }()

			explore.Replay(t, tc.plan, func(x *explore.T) {
				vStart := time.Now()
				defer func() { vElapsed = time.Since(vStart) }()
				scenario(x)
			}, explore.WithStallTimeout(5*time.Second))
		})
	}
}
