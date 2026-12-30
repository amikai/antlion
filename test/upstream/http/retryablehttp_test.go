package http_test

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/stretchr/testify/require"
)

type trackingReadCloser struct {
	r      io.Reader
	closed atomic.Int32
}

func (r *trackingReadCloser) Read(p []byte) (int, error) { return r.r.Read(p) }
func (r *trackingReadCloser) Close() error               { r.closed.Add(1); return nil }

// RoundTripper.RoundTrip implements http.RoundTripper, which requires RoundTrip
// to always close req.Body. getBodyReaderAndContentLength wraps io.ReadSeeker
// values (such as *os.File) in io.NopCloser and reads io.Reader values with
// io.ReadAll without closing them, so StandardClient never closes the body.
func TestRetryableHTTPStandardClientNeverClosesBody(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/go-retryablehttp v0.7.8, https://github.com/hashicorp/go-retryablehttp/issues/314: StandardClient and RoundTripper never close the request body")
	}

	t.Run("ReadCloser", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusOK)
			})
			rc := retryablehttp.NewClient()
			rc.Logger = nil
			rc.HTTPClient = &http.Client{Transport: tr}

			body := &trackingReadCloser{r: strings.NewReader("payload")}
			req, err := http.NewRequest(http.MethodPost, reqURL, body)
			require.NoError(t, err)
			resp, err := rc.StandardClient().Do(req)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()

			require.Equal(t, int32(1), body.closed.Load(), "StandardClient().Do never closed req.Body")
		})
	})

	t.Run("osFile", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "payload.txt")
		require.NoError(t, os.WriteFile(path, []byte("file payload"), 0o600))

		synctest.Test(t, func(t *testing.T) {
			tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusOK)
			})
			rc := retryablehttp.NewClient()
			rc.Logger = nil
			rc.HTTPClient = &http.Client{Transport: tr}

			f, err := os.Open(path)
			require.NoError(t, err)
			t.Cleanup(func() { _ = f.Close() })

			req, err := http.NewRequest(http.MethodPost, reqURL, f)
			require.NoError(t, err)
			resp, err := rc.StandardClient().Do(req)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()

			var buf [1]byte
			_, readErr := f.Read(buf[:])
			require.ErrorIs(t, readErr, os.ErrClosed, "StandardClient().Do never closed *os.File req.Body")
		})
	})
}
