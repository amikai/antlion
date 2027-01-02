package restconftest

import (
	"bytes"
	"encoding/base64"
	"io"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestExchangeDelayPrepopulatedAndFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewPipeListener()
		srv := NewUnstartedServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", MediaTypeJSON)
			if r.URL.Path == "/stream" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("chunk1"))
				w.(http.Flusher).Flush()
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		srv.Listener = ln
		srv.SetDelay(100 * time.Millisecond)

		var sawInitial []time.Duration
		srv.SetOnRequest(func(ex *Exchange) {
			sawInitial = append(sawInitial, ex.Delay)
			switch ex.RawQuery {
			case "clear":
				ex.Delay = 0
			case "override":
				ex.Delay = 40 * time.Millisecond
			case "add":
				ex.Delay += 50 * time.Millisecond
			case "neg":
				ex.Delay = -time.Second
			}
		})
		srv.Start()
		defer srv.Close()

		cli := srv.Client()
		for _, tc := range []struct {
			path string
			want time.Duration
		}{
			{"/data?clear", 0},
			{"/data?override", 40 * time.Millisecond},
			{"/data?add", 150 * time.Millisecond},
			{"/data?neg", 0},
			{"/stream?clear", 0},
			{"/stream?override", 40 * time.Millisecond},
		} {
			t0 := time.Now()
			resp, err := cli.Get(srv.URL + tc.path)
			if err != nil {
				t.Fatalf("GET %s: %v", tc.path, err)
			}
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			if got := time.Since(t0); got != tc.want {
				t.Fatalf("GET %s elapsed = %v, want %v", tc.path, got, tc.want)
			}
		}
		for i, d := range sawInitial {
			if d != 100*time.Millisecond {
				t.Fatalf("call %d initial ex.Delay = %v, want 100ms", i, d)
			}
		}
	})
}

func TestOnRequestMutationDoesNotCorruptRecordedRequest(t *testing.T) {
	t.Parallel()

	srv := NewServer(t, okJSONHandler(`{"ok":true}`))
	srv.SetOnRequest(func(ex *Exchange) {
		ex.Seq = 999
		ex.Method = "DELETE"
		ex.Path = "/mutated"
		ex.RawQuery = "mutated=1"
		ex.RemoteAddr = "mutated:0"
		ex.Headers["X-Custom"] = []string{"mutated"}
		ex.Headers["X-Injected"] = []string{"bad"}
		ex.Body[0] = 'X'
		ex.Body = []byte("mutated-body")
		ex.Authenticated = false
		ex.StatusCode = http.StatusAccepted
	})

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/restconf/data/item?depth=2", bytes.NewBufferString("orig-body"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Custom", "orig-val")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}

	reqs := srv.Requests()
	if len(reqs) != 1 {
		t.Fatalf("len(Requests) = %d, want 1", len(reqs))
	}
	got := reqs[0]
	if got.Seq != 1 || got.Method != http.MethodPost || got.Path != "/restconf/data/item" || got.RawQuery != "depth=2" {
		t.Fatalf("RecordedRequest fields corrupted: %+v", got)
	}
	if got.RemoteAddr == "mutated:0" || got.RemoteAddr == "" {
		t.Fatalf("RecordedRequest.RemoteAddr corrupted: %q", got.RemoteAddr)
	}
	if !slices.Equal(got.Headers["X-Custom"], []string{"orig-val"}) || len(got.Headers["X-Injected"]) != 0 {
		t.Fatalf("RecordedRequest.Headers corrupted: %v", got.Headers)
	}
	if string(got.Body) != "orig-body" || !got.Authenticated || got.StatusCode != http.StatusAccepted {
		t.Fatalf("RecordedRequest body/auth/status = (%q, %v, %d)", got.Body, got.Authenticated, got.StatusCode)
	}
}

func TestAuthorizationEdgeCasesWWWAuthenticateAndHostMeta(t *testing.T) {
	t.Parallel()

	srv := NewServer(t, okJSONHandler(`{"ok":true}`))
	srv.SetUser("admin", "s3cret")
	srv.SetToken("tok-1")

	basicVal := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:s3cret"))

	// 1. Both Basic and Bearer configured -> WWW-Authenticate emits BOTH.
	resp, err := srv.Client().Get(srv.URL + "/restconf/data")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", resp.StatusCode)
	}
	wwwAuths := resp.Header.Values("WWW-Authenticate")
	if !slices.Contains(wwwAuths, `Basic realm="restconf"`) || !slices.Contains(wwwAuths, `Bearer realm="restconf"`) {
		t.Fatalf("WWW-Authenticate = %q, want both Basic and Bearer", wwwAuths)
	}

	// 2. Multiple Authorization headers deterministically rejected with 401.
	for range 20 {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/restconf/data", nil)
		req.Header["Authorization"] = []string{"Bearer tok-1"}
		req.Header["authorization"] = []string{"Bearer wrong"}
		r, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("duplicate Authorization status = %d, want 401", r.StatusCode)
		}
	}
	reqDup, _ := http.NewRequest(http.MethodGet, srv.URL+"/restconf/data", nil)
	reqDup.Header.Add("Authorization", "Bearer tok-1")
	reqDup.Header.Add("Authorization", basicVal)
	if r, err := srv.Client().Do(reqDup); err != nil {
		t.Fatal(err)
	} else {
		r.Body.Close()
		if r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("two Authorization values status = %d, want 401", r.StatusCode)
		}
	}

	// 3. 1*SP allowed, tab separator rejected.
	for _, tc := range []struct {
		hdr  string
		want int
	}{
		{"Bearer   tok-1   ", http.StatusOK},
		{"Bearer\ttok-1", http.StatusUnauthorized},
		{"Bearer \ttok-1", http.StatusUnauthorized},
		{"Basic   " + base64.StdEncoding.EncodeToString([]byte("admin:s3cret")) + "   ", http.StatusOK},
		{"Basic\t" + base64.StdEncoding.EncodeToString([]byte("admin:s3cret")), http.StatusUnauthorized},
		{"Basic \t" + base64.StdEncoding.EncodeToString([]byte("admin:s3cret")), http.StatusUnauthorized},
	} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/restconf/data", nil)
		req.Header.Set("Authorization", tc.hdr)
		r, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != tc.want {
			t.Errorf("Authorization %q status = %d, want %d", tc.hdr, r.StatusCode, tc.want)
		}
	}

	// 4. /.well-known/host-meta unauthenticated bypass restricted to GET and HEAD.
	for _, tc := range []struct {
		method string
		want   int
	}{
		{http.MethodGet, http.StatusOK},
		{http.MethodHead, http.StatusOK},
		{http.MethodPost, http.StatusUnauthorized},
		{http.MethodPut, http.StatusUnauthorized},
		{http.MethodDelete, http.StatusUnauthorized},
	} {
		req, _ := http.NewRequest(tc.method, srv.URL+"/.well-known/host-meta", nil)
		r, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != tc.want {
			t.Errorf("%s /.well-known/host-meta status = %d, want %d", tc.method, r.StatusCode, tc.want)
		}
	}
}
