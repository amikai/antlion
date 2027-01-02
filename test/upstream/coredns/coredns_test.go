package coredns_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest/explore"
	"github.com/coredns/coredns/plugin/forward"
	"github.com/coredns/coredns/plugin/pkg/dnstest"
	"github.com/coredns/coredns/plugin/pkg/doh"
	"github.com/coredns/coredns/plugin/pkg/proxy"
	"github.com/coredns/coredns/plugin/pkg/transport"
	"github.com/coredns/coredns/plugin/test"
	"github.com/miekg/dns"
)

// CoreDNS plugin/pkg/proxy/proxy.go (*Proxy).SetTLSConfig GoDoc:
// "SetTLSConfig sets the TLS config in the lower p.transport and in the
// healthchecking client."
//
// (*Proxy).SetTLSConfig and (*dohHc).SetTLSConfig store the caller's *tls.Config
// pointer directly without cloning (and plugin/forward/setup.go passes the
// shared f.tlsConfig to every DoH proxy). When concurrent DoH requests or a
// failed request (e.g., CoreDNS's own HTTP 500 "No response\n" from
// core/dnsserver/server_https.go:281) triggers health checking alongside a
// retry, the two http.Transports race inside configureHTTP2/adjustNextProtos
// (writing TLSClientConfig.NextProtos) vs tls.(*Config).Clone/makeClientHello.
func TestCoreDNSDoHTLSConfigRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in coredns/coredns v1.15.0 (https://github.com/coredns/coredns/issues/9045): DoH SetTLSConfig shares a mutable *tls.Config across http.Transports, causing a data race under -race")
	}

	plan := explore.MustPlan(explore.Step{Site: "u1:http", At: 1, Action: "500-text"})

	explore.Replay(t, plan, func(x *explore.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			msg, err := doh.RequestToMsg(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if x.Point("u1:http", "500-text") == "500-text" {
				w.Header().Set("Connection", "close")
				// Matches CoreDNS's own core/dnsserver/server_https.go:281.
				http.Error(w, "No response", http.StatusInternalServerError)
				return
			}
			resp := new(dns.Msg)
			resp.SetReply(msg)
			resp.Answer = []dns.RR{test.A("doh.example.org. 60 IN A 192.0.2.1")}
			buf, _ := resp.Pack()
			w.Header().Set("Content-Type", doh.MimeType)
			_, _ = w.Write(buf)
		}))
		x.Cleanup(srv.Close)

		for range 10 {
			sharedTLS := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			f := forward.New()
			for range 2 {
				p := proxy.NewProxy("forward", srv.URL, transport.HTTPS)
				p.SetHTTPClient(&http.Client{
					Transport: http.DefaultTransport.(*http.Transport).Clone(),
					Timeout:   2 * time.Second,
				})
				p.SetTLSConfig(sharedTLS)
				f.SetProxy(p)
			}

			start := make(chan struct{})
			done := make(chan struct{}, 4)
			for range 4 {
				go func() {
					defer func() { done <- struct{}{} }()
					<-start
					req := new(dns.Msg)
					req.SetQuestion("doh.example.org.", dns.TypeA)
					rec := dnstest.NewRecorder(&test.ResponseWriter{})
					ctx, cancel := context.WithTimeout(x.Context(), 500*time.Millisecond)
					_, _ = f.ServeDNS(ctx, rec, req)
					cancel()
				}()
			}
			close(start)
			for range 4 {
				<-done
			}
			_ = f.OnShutdown()
		}
	}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
}

// RFC 8484 Section 4.2.1 (Handling DNS and HTTP Errors):
// A successful DNS response over DoH requires an HTTP 2xx status code; non-2xx
// status codes indicate HTTP errors and must not be accepted as valid DNS
// responses.
//
// plugin/pkg/doh/doh.go ResponseToMsg unpacks resp.Body without checking
// resp.StatusCode. Both plugin/pkg/proxy/connect.go lookupDoH and
// plugin/pkg/proxy/health.go (*dohHc).send call doh.ResponseToMsg directly,
// accepting HTTP 500/503 responses carrying DNS-shaped bodies as NOERROR
// answers / healthy probes (and core/dnsserver/server_https.go:281 itself
// returns HTTP 500 with the 12-byte body "No response\n", which we also check).
func TestCoreDNSDoHNon2xxAccepted(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in coredns/coredns v1.15.0 (https://github.com/coredns/coredns/issues/9046): doh.ResponseToMsg ignores HTTP status code, accepting non-2xx responses as valid DNS answers and healthy probes")
	}

	t.Run("forward_client_500_dns_body", func(t *testing.T) {
		explore.Replay(t, explore.MustPlan(explore.Step{Site: "u1:http", At: 1, Action: "500-dns-noerror"}), func(x *explore.T) {
			var saw500 atomic.Bool
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				msg, err := doh.RequestToMsg(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if x.Point("u1:http", "500-dns-noerror") == "500-dns-noerror" {
					saw500.Store(true)
					resp := new(dns.Msg)
					resp.SetReply(msg)
					resp.Answer = []dns.RR{test.A("bad.example.org. 60 IN A 198.51.100.1")}
					buf, _ := resp.Pack()
					w.Header().Set("Content-Type", doh.MimeType)
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write(buf)
					return
				}
				resp := new(dns.Msg)
				resp.SetReply(msg)
				resp.Answer = []dns.RR{test.A("doh.example.org. 60 IN A 192.0.2.1")}
				buf, _ := resp.Pack()
				w.Header().Set("Content-Type", doh.MimeType)
				_, _ = w.Write(buf)
			}))
			x.Cleanup(srv.Close)

			f := forward.New()
			p := proxy.NewProxy("forward", srv.URL, transport.HTTPS)
			p.SetHTTPClient(srv.Client())
			p.GetHealthchecker().SetTLSConfig(srv.Client().Transport.(*http.Transport).TLSClientConfig)
			f.SetProxy(p)
			x.Cleanup(func() { _ = f.OnShutdown() })

			req := new(dns.Msg)
			req.SetQuestion("doh.example.org.", dns.TypeA)
			rec := dnstest.NewRecorder(&test.ResponseWriter{})
			ctx, cancel := context.WithTimeout(x.Context(), 500*time.Millisecond)
			_, err := f.ServeDNS(ctx, rec, req)
			cancel()

			if err == nil && rec.Msg != nil && saw500.Load() && len(rec.Msg.Answer) > 0 {
				for _, rr := range rec.Msg.Answer {
					if rr.Header().Name == "bad.example.org." {
						x.Errorf("forward DoH accepted HTTP 500 response as NOERROR DNS answer: %v", rec.Msg.Answer)
					}
				}
			}
		}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
	})

	t.Run("healthcheck_503_dns_body", func(t *testing.T) {
		explore.Replay(t, explore.MustPlan(explore.Step{Site: "doh:hc", At: 1, Action: "503-dns-body"}), func(x *explore.T) {
			var status atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				msg, err := doh.RequestToMsg(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				resp := new(dns.Msg)
				resp.SetReply(msg)
				buf, _ := resp.Pack()
				if x.Point("doh:hc", "503-dns-body") == "503-dns-body" {
					status.Store(http.StatusServiceUnavailable)
					w.Header().Set("Content-Type", doh.MimeType)
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write(buf)
					return
				}
				status.Store(http.StatusOK)
				w.Header().Set("Content-Type", doh.MimeType)
				_, _ = w.Write(buf)
			}))
			x.Cleanup(srv.Close)

			p := proxy.NewProxy("forward", srv.URL, transport.HTTPS)
			hc := p.GetHealthchecker()
			hc.SetTLSConfig(srv.Client().Transport.(*http.Transport).TLSClientConfig)

			err := hc.Check(p)
			if status.Load() >= 400 && err == nil {
				x.Errorf("doh health check reported HTTP %d as healthy (err=nil)", status.Load())
			}
		}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
	})

	t.Run("healthcheck_500_no_response_body", func(t *testing.T) {
		explore.Replay(t, explore.MustPlan(explore.Step{Site: "doh:hc", At: 1, Action: "500-no-response"}), func(x *explore.T) {
			var status atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				msg, err := doh.RequestToMsg(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if x.Point("doh:hc", "500-no-response") == "500-no-response" {
					status.Store(http.StatusInternalServerError)
					// Exact error emitted by CoreDNS core/dnsserver/server_https.go:281.
					http.Error(w, "No response", http.StatusInternalServerError)
					return
				}
				status.Store(http.StatusOK)
				resp := new(dns.Msg)
				resp.SetReply(msg)
				buf, _ := resp.Pack()
				w.Header().Set("Content-Type", doh.MimeType)
				_, _ = w.Write(buf)
			}))
			x.Cleanup(srv.Close)

			p := proxy.NewProxy("forward", srv.URL, transport.HTTPS)
			hc := p.GetHealthchecker()
			hc.SetTLSConfig(srv.Client().Transport.(*http.Transport).TLSClientConfig)

			err := hc.Check(p)
			if status.Load() >= 400 && err == nil {
				x.Errorf("doh health check reported HTTP %d (\"No response\\n\") as healthy (err=nil)", status.Load())
			}
		}, explore.WithRealTime(), explore.WithStallTimeout(5*time.Second))
	})
}
