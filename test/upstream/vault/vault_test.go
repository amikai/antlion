package vault_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/hashicorp/vault/api"
)

func newRedirectCluster(x *explore.T, point, fault string, onActive func(*http.Request, []byte)) *api.Client {
	vnet := wiretest.NewNet(1)
	x.Cleanup(func() { _ = vnet.Close() })

	activeLn := vnet.MustListen("tcp", "10.0.1.2:8200")
	activeSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if onActive != nil {
				onActive(r, bytes.Clone(b))
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"request_id":"ok","data":{"received":true}}`))
		}),
	}
	go func() { _ = activeSrv.Serve(activeLn) }()
	x.Cleanup(func() {
		_ = activeSrv.Close()
		_ = activeLn.Close()
	})

	standbyLn := vnet.MustListen("tcp", "10.0.1.1:8200")
	standbySrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			_ = r.Body.Close()
			if x.Point(point, fault) == fault {
				w.Header().Set("Location", "http://10.0.1.2:8200"+r.URL.RequestURI())
				w.WriteHeader(http.StatusTemporaryRedirect)
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"request_id":"ok","data":{"received":true}}`))
		}),
	}
	go func() { _ = standbySrv.Serve(standbyLn) }()
	x.Cleanup(func() {
		_ = standbySrv.Close()
		_ = standbyLn.Close()
	})

	cliHost := vnet.NewHost("10.0.0.10")
	dial := x.WrapDialContext(cliHost.DialContext, "dial:vault")
	tr := &http.Transport{DialContext: dial}
	cfg := &api.Config{
		Address: "http://10.0.1.1:8200",
		HttpClient: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Timeout:    2 * time.Second,
		MaxRetries: 1,
	}
	cli, err := api.NewClient(cfg)
	if err != nil {
		x.Fatalf("NewClient: %v", err)
	}
	cli.SetToken("s.testtoken123")
	return cli
}

// Vault api/request.go Request.BodyBytes GoDoc:
// "When possible, use BodyBytes as it is more efficient due to how the
// retry logic works"
//
// WriteRawWithContext, WriteBytesWithContext, and PatchRawWithContext assign
// Request.BodyBytes directly while leaving Request.Obj == nil. On an HTTP
// 301/302/307 standby-to-active redirect, rawRequestWithContext calls
// ResetJSONBody(), which calls SetJSONBody(r.Obj) whenever r.BodyBytes != nil
// and silently overwrites r.BodyBytes with []byte("null").
func TestVaultBodyBytesCorruptedToNullOnRedirect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/vault/api v1.23.0 (https://github.com/hashicorp/vault/issues/32281): ResetJSONBody overwrites Request.BodyBytes with \"null\" on 307 redirect when Request.Obj is nil")
	}

	plan := explore.MustPlan(explore.Step{Site: "standby:route", At: 1, Action: "307-abs"})

	explore.Replay(t, plan, func(x *explore.T) {
		var mu sync.Mutex
		gotBodies := map[string][]byte{}

		cli := newRedirectCluster(x, "standby:route", "307-abs", func(r *http.Request, body []byte) {
			mu.Lock()
			gotBodies[r.URL.Path] = body
			mu.Unlock()
		})

		payload := []byte(`{"secret":"top-secret-value"}`)
		ctx, cancel := context.WithTimeout(x.Context(), 2*time.Second)
		defer cancel()

		resp, err := cli.Logical().WriteRawWithContext(ctx, "secret/writeraw", payload)
		if resp != nil {
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
		if err != nil {
			x.Fatalf("WriteRawWithContext: %v", err)
		}

		mu.Lock()
		got := gotBodies["/v1/secret/writeraw"]
		mu.Unlock()
		if !bytes.Equal(got, payload) {
			x.Fatalf("active node received corrupted body after 307 redirect: got %q, want %q", got, payload)
		}
	})
}

// Vault api/sys_raft.go RaftLoadLocalSnapshotWithContext GoDoc:
// "RaftLoadLocalSnapshotWithContext loads a snapshot into the raft cluster.
// It accepts a reader that reads the snapshot file data."
//
// RaftLoadLocalSnapshotWithContext sets r.Body = snapReader and calls
// rawRequestWithContext. On an HTTP 301/302/307 standby-to-active redirect,
// rawRequestWithContext jumps to `goto START` and calls r.toRetryableHTTP()
// a second time with the same r.Body. When snapReader is non-seekable,
// retryablehttp drains it via io.ReadAll on attempt 1, so the redirected
// request silently sends an empty body to the active node.
func TestVaultRaftLoadLocalSnapshotLostOnRedirect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/vault/api v1.23.0 (https://github.com/hashicorp/vault/issues/32282): non-seekable Request.Body in RaftLoadLocalSnapshotWithContext is drained on attempt 1 and sent empty on 307 redirect")
	}

	plan := explore.MustPlan(explore.Step{Site: "standby:body", At: 1, Action: "307-abs"})

	explore.Replay(t, plan, func(x *explore.T) {
		var mu sync.Mutex
		var gotBody []byte

		cli := newRedirectCluster(x, "standby:body", "307-abs", func(_ *http.Request, body []byte) {
			mu.Lock()
			gotBody = body
			mu.Unlock()
		})

		payload := `{"snapshot":"raft-payload-bytes"}`
		ctx, cancel := context.WithTimeout(x.Context(), 2*time.Second)
		defer cancel()

		_, err := cli.Sys().RaftLoadLocalSnapshotWithContext(ctx, io.NopCloser(strings.NewReader(payload)))
		if err != nil {
			x.Fatalf("RaftLoadLocalSnapshotWithContext: %v", err)
		}

		mu.Lock()
		got := string(gotBody)
		mu.Unlock()
		if got != payload {
			x.Fatalf("active node received empty/corrupted snapshot body after 307 redirect: got %q, want %q", got, payload)
		}
	})
}

// RFC 9110 Section 7.2 (Host and :authority):
// "A client MUST send a Host header field in all HTTP/1.1 request messages."
// The field value must match the authority component of the target URI.
//
// On an HTTP 301/302/307 redirect, api/client.go rawRequestWithContext updates
// r.URL = respLoc without updating r.Host. On `goto START`, api/request.go
// toRetryableHTTP assigns req.Host = r.Host, sending the original standby's
// stale Host header to the active node.
func TestVaultStaleHostHeaderOnRedirect(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in hashicorp/vault/api v1.23.0 (https://github.com/hashicorp/vault/issues/32283): rawRequestWithContext updates r.URL on 307 redirect without updating r.Host, sending a stale Host header to the active node")
	}

	plan := explore.MustPlan(explore.Step{Site: "standby:hdr", At: 1, Action: "307-same-path"})

	explore.Replay(t, plan, func(x *explore.T) {
		var mu sync.Mutex
		var gotHost string

		cli := newRedirectCluster(x, "standby:hdr", "307-same-path", func(r *http.Request, _ []byte) {
			mu.Lock()
			gotHost = r.Host
			mu.Unlock()
		})

		ctx, cancel := context.WithTimeout(x.Context(), 2*time.Second)
		defer cancel()

		_, err := cli.Logical().WriteWithContext(ctx, "secret/json", map[string]any{"k": "v"})
		if err != nil {
			x.Fatalf("WriteWithContext: %v", err)
		}

		mu.Lock()
		host := gotHost
		mu.Unlock()
		if host != "10.0.1.2:8200" {
			x.Fatalf("307 redirect sent stale Host header to active node: got %q, want %q", host, "10.0.1.2:8200")
		}
	})
}
