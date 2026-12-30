package http_test

import (
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	restyv2 "github.com/go-resty/resty/v2"
	"github.com/stretchr/testify/require"
)

func skipRestyV2Bug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in go-resty/resty v2.17.2, " + issue + ": " + symptom)
	}
}

// With the default SetContentLength(false), resty v2 passes an io.Reader body
// directly to each retry attempt without buffering or rewinding it. The first
// attempt drains the reader, so the retry sends an empty body.
func TestRestyV2IOReaderBodyEmptyOnRetry(t *testing.T) {
	skipRestyV2Bug(t, "https://github.com/go-resty/resty/issues/1339", "a retry sends an empty body when SetBody was given an io.Reader")

	synctest.Test(t, func(t *testing.T) {
		const payload = "important request body"
		var attempts atomic.Int32
		var bodies []string
		tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			bodies = append(bodies, string(b))
			if attempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		})

		c := restyv2.New().
			SetTransport(tr).
			SetRetryCount(1).
			SetRetryWaitTime(time.Millisecond).
			AddRetryCondition(func(r *restyv2.Response, err error) bool {
				return err != nil || r.StatusCode() == http.StatusServiceUnavailable
			})

		resp, err := c.R().SetBody(strings.NewReader(payload)).Post(reqURL)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode())
		require.Len(t, bodies, 2)
		require.Equal(t, payload, bodies[1], "retry sent empty or corrupted body (attempt1=%q, attempt2=%q)", bodies[0], bodies[1])
	})
}

// With SetDoNotParseResponse(true), resty v2 skips closing intermediate
// responses that are discarded for retries. The caller only receives the last
// response, so every retry leaks one open connection.
func TestRestyV2DoNotParseRetryLeaksConnections(t *testing.T) {
	skipRestyV2Bug(t, "https://github.com/go-resty/resty/issues/1340", "each retry leaks a connection when SetDoNotParseResponse(true) is set")

	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		tr, vnet, ln := newVirtualHTTPTransport(t, func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) <= 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "busy")
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok")
		})

		c := restyv2.New().
			SetTransport(tr).
			SetTimeout(time.Minute).
			SetDoNotParseResponse(true).
			SetRetryCount(3).
			SetRetryWaitTime(time.Millisecond).
			AddRetryCondition(func(r *restyv2.Response, err error) bool {
				return err != nil || r.StatusCode() == http.StatusServiceUnavailable
			})

		resp, err := c.R().Get(reqURL)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.RawBody())
		_ = resp.RawBody().Close()
		synctest.Wait()

		open := vnet.ActiveConnections(ln.Addr())
		// Advance past client timeout so leaked connections close before the bubble exits.
		time.Sleep(time.Minute + time.Second)
		require.LessOrEqual(t, open, 1, "active connections after closing the last response")
	})
}
