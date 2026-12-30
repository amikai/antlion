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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	promPrimaryAddr = "10.0.1.1:8080"
	promBackupAddr  = "10.0.1.2:8080"
)

func TestPromHTTPFailoverMetricsAndTailLatency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })

		var primaryDown atomic.Bool
		primary := promStartServer(t, vnet, promPrimaryAddr, func(w http.ResponseWriter, r *http.Request) {
			if primaryDown.Load() {
				http.Error(w, "primary unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "primary-ok")
		})
		backup := promStartServer(t, vnet, promBackupAddr, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "backup-ok")
		})
		fc := newPromFailoverClient(t, vnet)

		link := func(cfg wiretest.StreamConfig) {
			cfg.MinDelay = 5 * time.Millisecond
			cfg.Direction = wiretest.DirOutbound
			vnet.SetLinkStreamConfig(fc.addr, primary, cfg)
		}
		link(wiretest.StreamConfig{})
		vnet.SetLinkStreamConfig(fc.addr, backup, wiretest.StreamConfig{MinDelay: 5 * time.Millisecond, Direction: wiretest.DirOutbound})

		assert.Equal(t, "primary-ok", fc.mustGet(t))

		fc.closeIdle()
		link(wiretest.StreamConfig{TailRate: 1, TailDelay: 500 * time.Millisecond})
		start := time.Now()
		assert.Equal(t, "primary-ok", fc.mustGet(t))
		assert.Equal(t, 505*time.Millisecond, time.Since(start))

		fc.closeIdle()
		link(wiretest.StreamConfig{})
		primaryDown.Store(true)
		assert.Equal(t, "backup-ok", fc.mustGet(t))

		primaryDown.Store(false)
		fc.closeIdle()
		vnet.Isolate(primary)
		start = time.Now()
		assert.Equal(t, "backup-ok", fc.mustGet(t))
		assert.GreaterOrEqual(t, time.Since(start), 2*time.Second)

		require.NoError(t, testutil.GatherAndCompare(fc.registry, strings.NewReader(`
# HELP http_client_failovers_total Failovers from primary to backup.
# TYPE http_client_failovers_total counter
http_client_failovers_total 2
# HELP http_client_got_conn_total Connections handed to requests.
# TYPE http_client_got_conn_total counter
http_client_got_conn_total 5
# HELP http_client_in_flight_requests In-flight RoundTrip calls.
# TYPE http_client_in_flight_requests gauge
http_client_in_flight_requests 0
# HELP http_client_put_idle_conn_total Connections returned to the idle pool.
# TYPE http_client_put_idle_conn_total counter
http_client_put_idle_conn_total 5
# HELP http_client_request_duration_seconds RoundTrip latency.
# TYPE http_client_request_duration_seconds histogram
http_client_request_duration_seconds_bucket{code="200",method="get",le="0.05"} 3
http_client_request_duration_seconds_bucket{code="200",method="get",le="0.25"} 3
http_client_request_duration_seconds_bucket{code="200",method="get",le="1"} 4
http_client_request_duration_seconds_bucket{code="200",method="get",le="5"} 4
http_client_request_duration_seconds_bucket{code="200",method="get",le="+Inf"} 4
http_client_request_duration_seconds_sum{code="200",method="get"} 0.52
http_client_request_duration_seconds_count{code="200",method="get"} 4
http_client_request_duration_seconds_bucket{code="503",method="get",le="0.05"} 1
http_client_request_duration_seconds_bucket{code="503",method="get",le="0.25"} 1
http_client_request_duration_seconds_bucket{code="503",method="get",le="1"} 1
http_client_request_duration_seconds_bucket{code="503",method="get",le="5"} 1
http_client_request_duration_seconds_bucket{code="503",method="get",le="+Inf"} 1
http_client_request_duration_seconds_sum{code="503",method="get"} 0.005
http_client_request_duration_seconds_count{code="503",method="get"} 1
# HELP http_client_requests_total Responses by status code and method.
# TYPE http_client_requests_total counter
http_client_requests_total{code="200",method="get"} 4
http_client_requests_total{code="503",method="get"} 1
`)))

		vnet.HealAll()
		fc.closeIdle()
		assert.Zero(t, vnet.ActiveConnections())
	})
}

func TestPromHTTPDetectsUnclosedErrorBodyLeak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		t.Cleanup(func() { _ = vnet.Close() })

		primary := promStartServer(t, vnet, promPrimaryAddr, func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, strings.Repeat("error-payload-", 64), http.StatusServiceUnavailable)
		})
		backup := promStartServer(t, vnet, promBackupAddr, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "backup-ok")
		})
		fc := newPromFailoverClient(t, vnet)
		fc.leakErrBody = true

		assert.Equal(t, "backup-ok", fc.mustGet(t))
		fc.closeIdle()

		// InstrumentRoundTripperInFlight decrements when RoundTrip returns headers, so the gauge cannot see a body that is never closed.
		assert.Zero(t, testutil.ToFloat64(fc.inFlight))
		assert.Equal(t, 2.0, testutil.ToFloat64(fc.gotConn))
		assert.Equal(t, 1.0, testutil.ToFloat64(fc.putIdleConn))
		assert.Equal(t, 1, vnet.ActiveConnections(primary))
		assert.Zero(t, vnet.ActiveConnections(backup))
	})
}

type promFailoverClient struct {
	addr        net.Addr
	registry    *prometheus.Registry
	transport   *http.Transport
	client      *http.Client
	inFlight    prometheus.Gauge
	failovers   prometheus.Counter
	gotConn     prometheus.Counter
	putIdleConn prometheus.Counter
	leakErrBody bool
}

func newPromFailoverClient(t *testing.T, vnet *wiretest.Net) *promFailoverClient {
	t.Helper()
	inFlight := prometheus.NewGauge(prometheus.GaugeOpts{Name: "http_client_in_flight_requests", Help: "In-flight RoundTrip calls."})
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "http_client_requests_total", Help: "Responses by status code and method."}, []string{"code", "method"})
	durations := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_client_request_duration_seconds",
		Help:    "RoundTrip latency.",
		Buckets: []float64{0.05, 0.25, 1, 5},
	}, []string{"code", "method"})
	failovers := prometheus.NewCounter(prometheus.CounterOpts{Name: "http_client_failovers_total", Help: "Failovers from primary to backup."})
	gotConn := prometheus.NewCounter(prometheus.CounterOpts{Name: "http_client_got_conn_total", Help: "Connections handed to requests."})
	putIdleConn := prometheus.NewCounter(prometheus.CounterOpts{Name: "http_client_put_idle_conn_total", Help: "Connections returned to the idle pool."})
	reg := prometheus.NewRegistry()
	reg.MustRegister(inFlight, requests, durations, failovers, gotConn, putIdleConn)

	dialer := vnet.Dialer("10.0.0.10")
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			return dialer.DialContext(ctx, network, addr)
		},
		ResponseHeaderTimeout: 2 * time.Second,
	}
	t.Cleanup(transport.CloseIdleConnections)

	var rt http.RoundTripper = transport
	rt = promhttp.InstrumentRoundTripperTrace(&promhttp.InstrumentTrace{
		GotConn:     func(float64) { gotConn.Inc() },
		PutIdleConn: func(float64) { putIdleConn.Inc() },
	}, rt)
	rt = promhttp.InstrumentRoundTripperDuration(durations, rt)
	rt = promhttp.InstrumentRoundTripperCounter(requests, rt)
	rt = promhttp.InstrumentRoundTripperInFlight(inFlight, rt)

	return &promFailoverClient{
		addr:        dialer.Addr(),
		registry:    reg,
		transport:   transport,
		client:      &http.Client{Transport: rt},
		inFlight:    inFlight,
		failovers:   failovers,
		gotConn:     gotConn,
		putIdleConn: putIdleConn,
	}
}

func (c *promFailoverClient) mustGet(t *testing.T) string {
	t.Helper()
	body, err := c.attempt(t.Context(), promPrimaryAddr)
	if err == nil {
		return body
	}
	c.failovers.Inc()
	body, err = c.attempt(t.Context(), promBackupAddr)
	require.NoError(t, err)
	return body
}

func (c *promFailoverClient) attempt(ctx context.Context, addr string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/", nil)
	if err != nil {
		return "", err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 500 && c.leakErrBody {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 500 {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	return string(data), nil
}

func (c *promFailoverClient) closeIdle() {
	c.transport.CloseIdleConnections()
	time.Sleep(10 * time.Millisecond)
}

func promStartServer(t *testing.T, vnet *wiretest.Net, addr string, handler http.HandlerFunc) net.Addr {
	t.Helper()
	ln := vnet.MustListen("tcp", addr)
	srv := &http.Server{Handler: handler}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
	return ln.Addr()
}
