package wiretest_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func runHTTP2PostSynctest(t *testing.T, useTLS bool, seed uint64, cfg wiretest.StreamConfig, bodySize int, drainBody bool, wantStatus int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(seed)
		defer vnet.Close()
		vnet.SetStreamConfig(cfg)

		ln := vnet.MustListen("tcp", "127.0.0.1:443")

		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if drainBody {
				n, err := io.Copy(io.Discard, r.Body)
				if err != nil || n != int64(bodySize) {
					t.Errorf("drain r.Body (tls=%v seed=%d) = (%d, %v), want (%d, nil)", useTLS, seed, n, err, bodySize)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			}
			w.WriteHeader(wantStatus)
		})

		var (
			client *http.Client
			url    string
		)
		if useTLS {
			srv := httptest.NewUnstartedServer(handler)
			_ = srv.Listener.Close()
			srv.Listener = ln
			srv.EnableHTTP2 = true
			srv.StartTLS()
			defer srv.Close()

			client = srv.Client()
			tr := client.Transport.(*http.Transport).Clone()
			tr.ForceAttemptHTTP2 = true
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				return vnet.DialContext(ctx, network, addr)
			}
			client.Transport = tr
			defer tr.CloseIdleConnections()
			url = srv.URL + "/upload"
		} else {
			defer ln.Close()
			var srvProtos http.Protocols
			srvProtos.SetUnencryptedHTTP2(true)
			srv := &http.Server{
				Protocols: &srvProtos,
				Handler:   handler,
			}
			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				_ = srv.Serve(ln)
			}()
			defer func() {
				_ = srv.Close()
				<-srvDone
			}()

			var cliProtos http.Protocols
			cliProtos.SetUnencryptedHTTP2(true)
			tr := &http.Transport{
				Protocols: &cliProtos,
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return vnet.DialContext(ctx, network, addr)
				},
			}
			defer tr.CloseIdleConnections()
			client = &http.Client{Transport: tr}
			url = "http://127.0.0.1:443/upload"
		}

		body := bytes.Repeat([]byte("A"), bodySize)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do (tls=%v seed=%d): %v", useTLS, seed, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.ProtoMajor != 2 {
			t.Fatalf("ProtoMajor (tls=%v seed=%d) = %d, want 2", useTLS, seed, resp.ProtoMajor)
		}
		if resp.StatusCode != wantStatus {
			t.Fatalf("status (tls=%v seed=%d) = %d, want %d", useTLS, seed, resp.StatusCode, wantStatus)
		}
	})
}

func TestHTTP2SynctestNoHang(t *testing.T) {
	seeds := []uint64{1, 7, 42}

	for _, mode := range []struct {
		name   string
		useTLS bool
	}{
		{name: "TLS", useTLS: true},
		{name: "H2C", useTLS: false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Run("200KB_401NoRead_SmallReadBuffers_Delay", func(t *testing.T) {
				for _, bufSize := range []int{32 << 10, 64 << 10} {
					for _, seed := range seeds {
						t.Run(fmt.Sprintf("buf=%d/seed=%d", bufSize, seed), func(t *testing.T) {
							runHTTP2PostSynctest(t, mode.useTLS, seed, wiretest.StreamConfig{
								MinDelay:   time.Millisecond,
								MaxDelay:   50 * time.Millisecond,
								ReadBuffer: wiretest.BufferBytes(bufSize),
							}, 200*1024, false, http.StatusUnauthorized)
						})
					}
				}
			})

			t.Run("DefaultUnlimited_Delay", func(t *testing.T) {
				for _, bodySize := range []int{512 * 1024, 1024 * 1024} {
					for _, seed := range seeds {
						t.Run(fmt.Sprintf("body=%d/seed=%d", bodySize, seed), func(t *testing.T) {
							runHTTP2PostSynctest(t, mode.useTLS, seed, wiretest.StreamConfig{
								MinDelay: time.Millisecond,
								MaxDelay: 50 * time.Millisecond,
							}, bodySize, false, http.StatusUnauthorized)
						})
					}
				}
			})

			t.Run("512KB_Explicit256KiB_DelayAndJitter", func(t *testing.T) {
				for _, seed := range seeds {
					t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
						runHTTP2PostSynctest(t, mode.useTLS, seed, wiretest.StreamConfig{
							MinDelay:   time.Millisecond,
							MaxDelay:   50 * time.Millisecond,
							MaxJitter:  10 * time.Millisecond,
							ReadBuffer: wiretest.BufferBytes(256 << 10),
						}, 512*1024, false, http.StatusUnauthorized)
					})
				}
			})

			t.Run("512KB_Explicit256KiB_Bandwidth", func(t *testing.T) {
				for _, tc := range []struct {
					name   string
					drain  bool
					status int
				}{
					{name: "401NoRead", drain: false, status: http.StatusUnauthorized},
					{name: "200DrainBody", drain: true, status: http.StatusOK},
				} {
					t.Run(tc.name, func(t *testing.T) {
						for _, seed := range seeds {
							t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
								runHTTP2PostSynctest(t, mode.useTLS, seed, wiretest.StreamConfig{
									Bandwidth:  100_000,
									ReadBuffer: wiretest.BufferBytes(256 << 10),
								}, 512*1024, tc.drain, tc.status)
							})
						}
					})
				}
			})
		})
	}
}
