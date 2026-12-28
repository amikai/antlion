package http_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/imroc/req/v3"
	"github.com/stretchr/testify/require"
)

const reqURL = "http://10.0.1.1:80/file"

// SetRetryCount documents: "SetRetryCount enables retry and set the maximum retry
// count." OnAfterResponse on the same request turns that off for network errors:
// Request.do assigns the middleware's nil result to the variable that holds the
// round trip error, and then decides from it whether to retry. SetDigestAuth
// installs such a middleware, so it has the same effect.
func TestReqRetryWithAfterResponse(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, https://github.com/imroc/req/issues/560: OnAfterResponse on a request disables its retries after a network error")
	}
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int64
		client, _, _ := newReqClient(t, func(w http.ResponseWriter, _ *http.Request) {
			if requests.Add(1) == 1 {
				panic(http.ErrAbortHandler) // drop the connection without a response
			}
			_, _ = io.WriteString(w, "ok")
		})

		// The transport itself never repeats a POST, so only SetRetryCount can.
		resp, err := client.R().
			SetRetryCount(3).
			OnAfterResponse(func(*req.Client, *req.Response) error { return nil }).
			Post(reqURL)
		require.NoError(t, err)
		require.Equal(t, "ok", resp.String())
	})
}

// A retry drops the previous response without closing its body. The caller never
// gets that response, so nobody can close it, and each retry holds one more
// connection until the client's timeout ends the request (2 minutes by default,
// never with SetTimeout(0)). With MaxConnsPerHost the retries wait for each other.
func TestReqRetryClosesPreviousResponse(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, not reported yet: a retry leaks the connection of the previous response when the body is not read automatically")
	}
	synctest.Test(t, func(t *testing.T) {
		client, vnet, host := newReqClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "busy")
		})

		resp, err := client.R().
			DisableAutoReadResponse().
			SetRetryCount(5).
			SetRetryCondition(func(resp *req.Response, err error) bool {
				return err != nil || resp.StatusCode == http.StatusServiceUnavailable
			}).
			Get(reqURL)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		synctest.Wait()

		open := vnet.ActiveConnections(host.Addr())
		time.Sleep(time.Minute) // the client's timeout ends what still waits for a body
		require.LessOrEqual(t, open, 1, "open connections after the last body was closed")
	})
}

// SetOutput documents: "SetOutput set the io.Writer that response Body will be
// downloaded to." When the connection breaks in the middle of the body, the retry
// appends the whole body to the part already written, and Get reports success. The
// output is then neither the response body nor marked as broken. (An *os.File
// fails in another way: the first attempt closes it, so no retry can succeed.)
func TestReqRetryDownloadToWriter(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, https://github.com/imroc/req/issues/558: a retried download to SetOutput keeps the bytes of the failed attempt and returns no error")
	}
	synctest.Test(t, func(t *testing.T) {
		const body = "0123456789"
		var requests atomic.Int64
		client, _, _ := newReqClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			if requests.Add(1) == 1 {
				_, _ = io.WriteString(w, body[:4])
				_ = http.NewResponseController(w).Flush()
				panic(http.ErrAbortHandler)
			}
			_, _ = io.WriteString(w, body)
		})

		var out bytes.Buffer
		_, err := client.R().SetRetryCount(3).SetOutput(&out).Get(reqURL)
		if err == nil { // giving up with an error would be fine too
			require.Equal(t, body, out.String())
		}
	})
}

// SetCommonDigestAuth documents what happens if a server "responds with 401 and
// sends a Digest challenge". For a 401 without one, such as an expired bearer
// token at a gateway, the response is returned after its body was closed, so the
// caller gets "http: read on closed response body" and never the server's reason.
func TestReqDigestAuthOtherChallenge(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, not reported yet: with SetCommonDigestAuth a 401 without a Digest challenge becomes a read error")
	}
	synctest.Test(t, func(t *testing.T) {
		client, _, _ := newReqClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "token expired")
		})
		client.SetCommonDigestAuth("user", "password")

		resp, err := client.R().Get(reqURL)
		require.NoError(t, err)
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		require.Equal(t, "token expired", resp.String())
	})
}

// EnableAutoDecode documents: "enable auto-detect charset and decode to utf-8
// (enabled by default)". Only the first read of the body is searched for the
// <meta charset> tag. A page whose first bytes arrive alone, because the server
// flushes early or the network splits them, is returned undecoded.
func TestReqAutoDecodeSplitBody(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, not reported yet: a page is not decoded to UTF-8 when its <meta charset> is not in the first read")
	}
	synctest.Test(t, func(t *testing.T) {
		client, _, _ := newReqClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, "<!doctype html>")
			_ = http.NewResponseController(w).Flush()
			time.Sleep(time.Millisecond)
			_, _ = io.WriteString(w, "<meta charset=\"gbk\"><p>\xd6\xd0\xb9\xfa")
		})

		resp, err := client.R().Get(reqURL)
		require.NoError(t, err)
		require.Equal(t, "<!doctype html><meta charset=\"gbk\"><p>中国", resp.String())
	})
}

// ParallelDownload.Do takes a context, but it can outlive it forever. Each worker
// that fails waits until Do reads its error, and Do reads errors only after it has
// handed out every segment. Once all workers have failed, as they do when the
// context ends, a download with segments left never returns.
//
// The blocked goroutines cannot be released, so this test uses the real clock: a
// synctest bubble would panic instead of reporting the failure.
func TestReqParallelDownloadContext(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in imroc/req v3.61.0, https://github.com/imroc/req/issues/559: ParallelDownload.Do hangs when its context ends before all segments are handed out")
	}
	content := strings.NewReader("0123456789")
	client, _, _ := newReqClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			<-r.Context().Done() // a download that is still running when the context ends
			return
		}
		http.ServeContent(w, r, "file", time.Time{}, content)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.NewParallelDownload(reqURL).
			SetConcurrency(2).
			SetSegmentSize(1).
			SetTempRootDir(t.TempDir()).
			SetOutput(io.Discard).
			Do(ctx)
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Error("Do is still blocked 3 seconds after its context ended")
	}
}

// newReqClient returns a client that reaches handler over a virtual network, and
// the virtual host it dials from.
func newReqClient(t *testing.T, handler http.HandlerFunc) (*req.Client, *wiretest.Net, *wiretest.Dialer) {
	t.Helper()
	vnet := wiretest.NewNet(1)
	server := &http.Server{Handler: handler}
	listener := vnet.MustListen("tcp", "10.0.1.1:80")
	go func() { _ = server.Serve(listener) }()

	host := vnet.Dialer("10.0.0.1")
	client := req.C().SetProxy(nil).SetLogger(nil).SetTimeout(10 * time.Second).SetDial(host.DialContext)
	t.Cleanup(func() {
		client.CloseIdleConnections()
		_ = server.Close()
		_ = vnet.Close()
	})
	return client, vnet, host
}
