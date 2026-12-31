package http_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/failsafehttp"
	"github.com/failsafe-go/failsafe-go/hedgepolicy"
	"github.com/failsafe-go/failsafe-go/timeout"
	"github.com/stretchr/testify/require"
)

func skipFailsafeBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in failsafe-go/failsafe-go v0.9.9, " + issue + ": " + symptom)
	}
}

func newVirtualHTTPTransport(t *testing.T, handler http.HandlerFunc) (*http.Transport, *wiretest.Net, *wiretest.StreamListener) {
	t.Helper()
	vnet := wiretest.NewNet(1)
	ln := vnet.MustListen("tcp", "10.0.1.1:80")
	srv := &http.Server{Handler: handler}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ln)
	}()
	tr := &http.Transport{DialContext: vnet.NewHost("10.0.0.1").DialContext}
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		_ = srv.Close()
		<-serveDone
		_ = vnet.Close()
	})
	return tr, vnet, ln
}

func newVirtualHTTPSTransport(t *testing.T, handler http.HandlerFunc) *http.Transport {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("10.0.1.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}

	vnet := wiretest.NewNet(1)
	ln := vnet.MustListen("tcp", "10.0.1.1:443")
	tlsLn := tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}})
	srv := &http.Server{Handler: handler}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(tlsLn)
	}()
	tr := &http.Transport{
		DialContext:     vnet.NewHost("10.0.0.1").DialContext,
		TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool()},
	}
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		_ = srv.Close()
		<-serveDone
		_ = vnet.Close()
	})
	return tr
}

// requestBodyReader wraps an io.ReadSeeker (such as *os.File) by seeking to 0
// and returning the same reader for every attempt. When HedgePolicy runs two
// attempts concurrently, both read and seek the shared file descriptor at once,
// so the server can receive a truncated, empty, or oversized body with no error.
func TestFailsafeHTTPHedgeFileBody(t *testing.T) {
	skipFailsafeBug(t, "https://github.com/failsafe-go/failsafe-go/issues/167", "a HedgePolicy can send a truncated or empty body when the request body is a file")

	want := bytes.Repeat([]byte("0123456789abcdef"), 1<<17) // 2 MiB
	path := filepath.Join(t.TempDir(), "body")
	require.NoError(t, os.WriteFile(path, want, 0o600))

	var attempt atomic.Int32
	var damaged atomic.Int32
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		var got bytes.Buffer
		buf := make([]byte, 4096)
		for {
			k, rerr := r.Body.Read(buf)
			if k > 0 {
				got.Write(buf[:k])
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if n%2 == 1 {
				time.Sleep(2 * time.Millisecond)
			}
		}
		if !bytes.Equal(got.Bytes(), want) {
			damaged.Add(1)
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		w.WriteHeader(http.StatusOK)
	})}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ln)
	}()
	tr := &http.Transport{}
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		_ = srv.Close()
		<-serveDone
	})

	hp := hedgepolicy.NewBuilderWithDelay[*http.Response](time.Millisecond).WithMaxHedges(1).Build()
	client := &http.Client{Transport: failsafehttp.NewRoundTripper(tr, hp)}

	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "http://"+ln.Addr().String(), f)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	require.Zero(t, damaged.Load(), "server received a corrupted body during hedged *os.File upload")
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// NewRetryPolicyBuilder intends not to retry x509.UnknownAuthorityError, but
// only checks for a direct x509.UnknownAuthorityError inside *url.Error. On
// Go 1.20+ crypto/tls wraps it in *tls.CertificateVerificationError, and
// RoundTripper receives that error without *url.Error.
func TestFailsafeHTTPRetriesUntrustedCert(t *testing.T) {
	skipFailsafeBug(t, "https://github.com/failsafe-go/failsafe-go/issues/168", "the default RetryPolicy retries when the server certificate is signed by an unknown authority")

	for _, mode := range []string{"RoundTripper", "Request"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := newVirtualHTTPSTransport(t, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
				})
				var retries atomic.Int32
				rp := failsafehttp.NewRetryPolicyBuilder().
					WithMaxRetries(2).
					WithDelay(time.Millisecond).
					OnRetry(func(_ failsafe.ExecutionEvent[*http.Response]) {
						retries.Add(1)
					}).
					Build()

				req, err := http.NewRequest(http.MethodGet, "https://10.0.1.1:443", nil)
				require.NoError(t, err)
				if mode == "RoundTripper" {
					_, err = failsafehttp.NewRoundTripper(tr, rp).RoundTrip(req)
				} else {
					_, err = failsafehttp.NewRequest(req, &http.Client{Transport: tr}, rp).Do()
				}
				var uaErr x509.UnknownAuthorityError
				require.ErrorAs(t, err, &uaErr)
				require.Zero(t, retries.Load(), "expected no retries on x509.UnknownAuthorityError, err=%v", err)
			})
		})
	}
}

// http.RoundTripper requires RoundTrip to always close req.Body. For an
// io.ReadSeeker such as *os.File, failsafehttp wraps it with io.NopCloser and
// never closes the underlying file.
func TestFailsafeHTTPFileBodyNotClosed(t *testing.T) {
	skipFailsafeBug(t, "https://github.com/failsafe-go/failsafe-go/issues/169", "the request body is not closed when it is an *os.File")

	path := filepath.Join(t.TempDir(), "payload.txt")
	require.NoError(t, os.WriteFile(path, []byte("file payload"), 0o600))

	synctest.Test(t, func(t *testing.T) {
		tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		})
		rp := failsafehttp.NewRetryPolicyBuilder().WithMaxRetries(1).WithDelay(0).Build()
		client := &http.Client{Transport: failsafehttp.NewRoundTripper(tr, rp)}

		f, err := os.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = f.Close() })

		req, err := http.NewRequest(http.MethodPost, reqURL, f)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		var buf [1]byte
		_, readErr := f.Read(buf[:])
		require.ErrorIs(t, readErr, os.ErrClosed, "expected *os.File request body to be closed by RoundTrip")
	})
}

// DelayFunc parses Retry-After with strconv.Atoi only, ignoring RFC 9110
// HTTP-date values such as "Wed, 21 Oct 2015 07:28:00 GMT".
func TestFailsafeHTTPRetryAfterDateIgnored(t *testing.T) {
	skipFailsafeBug(t, "https://github.com/failsafe-go/failsafe-go/issues/170", "DelayFunc ignores a Retry-After header that contains a date")

	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", time.Now().UTC().Add(5*time.Second).Format(http.TimeFormat))
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		rp := failsafehttp.NewRetryPolicyBuilder().WithDelay(10 * time.Millisecond).Build()
		req, err := http.NewRequest(http.MethodGet, reqURL, nil)
		require.NoError(t, err)

		start := time.Now()
		resp, err := failsafehttp.NewRoundTripper(tr, rp).RoundTrip(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		require.GreaterOrEqual(t, time.Since(start), 4*time.Second, "HTTP-date Retry-After was ignored")
	})
}

// With a Timeout around a RetryPolicy, doRequest calls DeferCancel for each
// response. When retries are exceeded on an error status, the last response is
// discarded without clearing deferCancel or calling cancelFn, so Timeout's
// child context stays attached to the parent context until the parent ends.
func TestFailsafeHTTPTimeoutRetryLeaksContext(t *testing.T) {
	skipFailsafeBug(t, "https://github.com/failsafe-go/failsafe-go/issues/171", "Timeout with a RetryPolicy leaks a context for each request that exceeds its retries")

	synctest.Test(t, func(t *testing.T) {
		tr, _, _ := newVirtualHTTPTransport(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "busy")
		})
		var capturedCtx context.Context
		captureRT := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			capturedCtx = r.Context()
			return tr.RoundTrip(r)
		})
		to := timeout.New[*http.Response](time.Minute)
		rp := failsafehttp.NewRetryPolicyBuilder().WithMaxRetries(1).WithDelay(0).Build()
		rt := failsafehttp.NewRoundTripper(captureRT, to, rp)

		parentCtx, parentCancel := context.WithCancel(context.Background())
		defer parentCancel()

		req, err := http.NewRequestWithContext(parentCtx, http.MethodGet, reqURL, nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.Error(t, err)
		require.NotNil(t, capturedCtx)
		require.True(t, errors.Is(capturedCtx.Err(), context.Canceled), "Timeout's child context was not cancelled after retries exceeded (ctx.Err=%v)", capturedCtx.Err())
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
