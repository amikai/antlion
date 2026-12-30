package examples_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	promPrimaryAddr = "10.0.1.1:8080"
	promBackupAddr  = "10.0.1.2:8080"
	promClientIP    = "10.0.0.10"
)

func TestPromHTTPFailoverMetricsAndTailLatency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		var primaryFail503 atomic.Bool
		primaryStop := promStartServer(vnet, promPrimaryAddr, func(w http.ResponseWriter, r *http.Request) {
			if primaryFail503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "primary unavailable\n")
				return
			}
			_, _ = io.WriteString(w, "primary-ok")
		})
		defer primaryStop()

		backupStop := promStartServer(vnet, promBackupAddr, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "backup-ok")
		})
		defer backupStop()

		clientHost := &net.IPAddr{IP: net.ParseIP(promClientIP)}
		primaryHost := &net.IPAddr{IP: net.ParseIP("10.0.1.1")}
		backupHost := &net.IPAddr{IP: net.ParseIP("10.0.1.2")}

		vnet.SetLinkStreamConfig(clientHost, primaryHost, wiretest.StreamConfig{
			MinDelay:  5 * time.Millisecond,
			Direction: wiretest.DirOutbound,
		})
		vnet.SetLinkStreamConfig(clientHost, backupHost, wiretest.StreamConfig{
			MinDelay:  5 * time.Millisecond,
			Direction: wiretest.DirOutbound,
		})

		fc := newPromFailoverClient(vnet, false)
		defer fc.transport.CloseIdleConnections()

		body, err := fc.get(t.Context(), "/health")
		require.NoError(t, err)
		assert.Equal(t, "primary-ok", body)

		fc.transport.CloseIdleConnections()
		synctest.Wait()
		vnet.SetLinkStreamConfig(clientHost, primaryHost, wiretest.StreamConfig{
			MinDelay:  5 * time.Millisecond,
			TailRate:  1.0,
			TailDelay: 500 * time.Millisecond,
			Direction: wiretest.DirOutbound,
		})

		start := time.Now()
		body, err = fc.get(t.Context(), "/health")
		require.NoError(t, err)
		assert.Equal(t, "primary-ok", body)
		assert.InDelta(t, 0.505, time.Since(start).Seconds(), 0.05)

		vnet.SetLinkStreamConfig(clientHost, primaryHost, wiretest.StreamConfig{
			MinDelay:  5 * time.Millisecond,
			Direction: wiretest.DirOutbound,
		})
		fc.transport.CloseIdleConnections()
		synctest.Wait()

		primaryFail503.Store(true)
		body, err = fc.get(t.Context(), "/health")
		require.NoError(t, err)
		assert.Equal(t, "backup-ok", body)

		primaryFail503.Store(false)
		fc.transport.CloseIdleConnections()
		time.Sleep(10 * time.Millisecond)
		vnet.Isolate(primaryHost)
		start = time.Now()
		body, err = fc.get(t.Context(), "/health")
		require.NoError(t, err)
		assert.Equal(t, "backup-ok", body)
		assert.GreaterOrEqual(t, time.Since(start), 2*time.Second)

		expected := `
# HELP http_client_failovers_total Failovers from primary to backup upstream.
# TYPE http_client_failovers_total counter
http_client_failovers_total 2
# HELP http_client_in_flight_requests In-flight HTTP client RoundTrip calls.
# TYPE http_client_in_flight_requests gauge
http_client_in_flight_requests 0
# HELP http_client_requests_total Completed HTTP client responses by status code and method.
# TYPE http_client_requests_total counter
http_client_requests_total{code="200",method="get"} 4
http_client_requests_total{code="503",method="get"} 1
`
		require.NoError(t, testutil.GatherAndCompare(
			fc.registry,
			strings.NewReader(expected),
			"http_client_failovers_total",
			"http_client_in_flight_requests",
			"http_client_requests_total",
		))

		buckets := promHistogramBuckets(t, fc.registry, "http_client_request_duration_seconds", "200", "get")
		assert.Equal(t, uint64(3), buckets[0.05])
		assert.Equal(t, uint64(3), buckets[0.25])
		assert.Equal(t, uint64(4), buckets[1.0])
		assert.Equal(t, uint64(4), buckets[5.0])

		vnet.HealAll()
		fc.transport.CloseIdleConnections()
		time.Sleep(10 * time.Millisecond)
		assert.Zero(t, vnet.ActiveConnections())
		assert.Equal(t, 5.0, testutil.ToFloat64(fc.gotConn))
		assert.Equal(t, 5.0, testutil.ToFloat64(fc.putIdleConn))
	})
}

func TestPromHTTPDetectsUnclosedErrorBodyLeak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		primaryStop := promStartServer(vnet, promPrimaryAddr, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, strings.Repeat("error-payload-", 64))
		})
		defer primaryStop()

		backupStop := promStartServer(vnet, promBackupAddr, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "backup-ok")
		})
		defer backupStop()

		primaryHost := &net.IPAddr{IP: net.ParseIP("10.0.1.1")}
		backupHost := &net.IPAddr{IP: net.ParseIP("10.0.1.2")}

		fc := newPromFailoverClient(vnet, true)
		defer fc.transport.CloseIdleConnections()

		body, err := fc.get(t.Context(), "/items")
		require.NoError(t, err)
		assert.Equal(t, "backup-ok", body)

		fc.transport.CloseIdleConnections()
		synctest.Wait()

		// InstrumentRoundTripperInFlight decrements when RoundTrip returns headers, so inFlight alone drops to 0 while Trace and wiretest expose the leaked 503 body connection.
		assert.Equal(t, 0.0, testutil.ToFloat64(fc.inFlight))
		assert.Equal(t, 2.0, testutil.ToFloat64(fc.gotConn))
		assert.Equal(t, 1.0, testutil.ToFloat64(fc.putIdleConn))
		assert.Equal(t, 1, vnet.ActiveConnections(primaryHost))
		assert.Equal(t, 0, vnet.ActiveConnections(backupHost))
	})
}

type promFailoverClient struct {
	registry    *prometheus.Registry
	transport   *http.Transport
	httpClient  *http.Client
	inFlight    prometheus.Gauge
	requests    *prometheus.CounterVec
	durations   *prometheus.HistogramVec
	failovers   prometheus.Counter
	gotConn     prometheus.Counter
	putIdleConn prometheus.Counter
	leakErrBody bool
}

func newPromFailoverClient(vnet *wiretest.Net, leakErrorBody bool) *promFailoverClient {
	reg := prometheus.NewRegistry()
	inFlight := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "http_client_in_flight_requests",
		Help: "In-flight HTTP client RoundTrip calls.",
	})
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "http_client_requests_total",
		Help: "Completed HTTP client responses by status code and method.",
	}, []string{"code", "method"})
	durations := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_client_request_duration_seconds",
		Help:    "HTTP client RoundTrip latency distribution.",
		Buckets: []float64{0.05, 0.25, 1.0, 5.0},
	}, []string{"code", "method"})
	failovers := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "http_client_failovers_total",
		Help: "Failovers from primary to backup upstream.",
	})
	gotConn := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "http_client_got_conn_total",
		Help: "Connections acquired by HTTP requests.",
	})
	putIdleConn := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "http_client_put_idle_conn_total",
		Help: "Connections returned cleanly to the HTTP idle pool.",
	})
	reg.MustRegister(inFlight, requests, durations, failovers, gotConn, putIdleConn)

	dialer := vnet.Dialer(promClientIP)
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			return dialer.DialContext(dialCtx, network, addr)
		},
		ResponseHeaderTimeout: 2 * time.Second,
	}
	trace := &promhttp.InstrumentTrace{
		GotConn:     func(float64) { gotConn.Inc() },
		PutIdleConn: func(float64) { putIdleConn.Inc() },
	}
	var rt http.RoundTripper = transport
	rt = promhttp.InstrumentRoundTripperTrace(trace, rt)
	rt = promhttp.InstrumentRoundTripperDuration(durations, rt)
	rt = promhttp.InstrumentRoundTripperCounter(requests, rt)
	rt = promhttp.InstrumentRoundTripperInFlight(inFlight, rt)

	return &promFailoverClient{
		registry:    reg,
		transport:   transport,
		httpClient:  &http.Client{Transport: rt},
		inFlight:    inFlight,
		requests:    requests,
		durations:   durations,
		failovers:   failovers,
		gotConn:     gotConn,
		putIdleConn: putIdleConn,
		leakErrBody: leakErrorBody,
	}
}

func (c *promFailoverClient) get(ctx context.Context, path string) (string, error) {
	body, status, err := c.doAttempt(ctx, "http://"+promPrimaryAddr+path)
	if err == nil && status < 500 {
		return body, nil
	}
	c.failovers.Inc()
	body, status, err = c.doAttempt(ctx, "http://"+promBackupAddr+path)
	if err != nil {
		return "", err
	}
	if status >= 500 {
		return "", fmt.Errorf("backup status %d", status)
	}
	return body, nil
}

func (c *promFailoverClient) doAttempt(ctx context.Context, url string) (string, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	if resp.StatusCode >= 500 && c.leakErrBody {
		return "", resp.StatusCode, nil
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", resp.StatusCode, err
	}
	return string(data), resp.StatusCode, nil
}

func promStartServer(vnet *wiretest.Net, addr string, handler http.HandlerFunc) func() {
	ln := vnet.MustListen("tcp", addr)
	srv := &http.Server{Handler: handler}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	return func() {
		_ = srv.Close()
		<-done
	}
}

func promHistogramBuckets(
	t *testing.T,
	gatherer prometheus.Gatherer,
	metricName, code, method string,
) map[float64]uint64 {
	t.Helper()
	families, err := gatherer.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			if !promHasLabels(m, map[string]string{"code": code, "method": method}) {
				continue
			}
			out := make(map[float64]uint64, len(m.GetHistogram().GetBucket()))
			for _, b := range m.GetHistogram().GetBucket() {
				out[b.GetUpperBound()] = b.GetCumulativeCount()
			}
			return out
		}
	}
	t.Fatalf("histogram %s{code=%q,method=%q} not found", metricName, code, method)
	return nil
}

func promHasLabels(m *dto.Metric, want map[string]string) bool {
	matched := 0
	for _, lp := range m.GetLabel() {
		if v, ok := want[lp.GetName()]; ok && v == lp.GetValue() {
			matched++
		}
	}
	return matched == len(want)
}
