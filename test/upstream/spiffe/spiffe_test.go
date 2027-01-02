package spiffe_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/spiffe/go-spiffe/v2/proto/spiffe/workload"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fastBO struct{}

func (fastBO) NewBackoff() workloadapi.Backoff { return fastBO{} }
func (fastBO) Next() time.Duration             { return 5 * time.Millisecond }
func (fastBO) Reset()                          {}

func makeTestX509Resps() (v1, v2 *workload.X509SVIDResponse, ser2 *big.Int) {
	td := spiffeid.RequireTrustDomainFromString("example.org")
	id := spiffeid.RequireFromPath(td, "/workload")
	now := time.Now().Add(-time.Hour)
	exp := now.Add(24 * time.Hour)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ca"},
		NotBefore:             now,
		NotAfter:              exp,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		URIs:                  []*url.URL{td.ID().URL()},
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		panic(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		panic(err)
	}

	makeSVID := func(serial int64) (*workload.X509SVIDResponse, *big.Int) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			panic(err)
		}
		ser := big.NewInt(serial)
		tmpl := &x509.Certificate{
			SerialNumber: ser,
			NotBefore:    now,
			NotAfter:     exp,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			URIs:         []*url.URL{id.URL()},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			panic(err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			panic(err)
		}
		return &workload.X509SVIDResponse{
			Svids: []*workload.X509SVID{{
				SpiffeId:    id.String(),
				X509Svid:    der,
				X509SvidKey: keyDER,
				Bundle:      caDER,
			}},
		}, ser
	}
	v1, _ = makeSVID(10)
	v2, ser2 = makeSVID(20)
	return v1, v2, ser2
}

type cancelServer struct {
	workload.UnimplementedSpiffeWorkloadAPIServer
	x        *explore.T
	v1       *workload.X509SVIDResponse
	mu       sync.Mutex
	cur      *workload.X509SVIDResponse
	notifyCh chan struct{}
	closedCh chan struct{}
	closed   bool
}

func (s *cancelServer) FetchX509SVID(_ *workload.X509SVIDRequest, stream workload.SpiffeWorkloadAPI_FetchX509SVIDServer) error {
	if s.x.Point("srv:x509:sc", "cancel-after-v1") == "cancel-after-v1" {
		_ = stream.Send(s.v1)
		return status.Error(codes.Canceled, "server canceled stream during restart")
	}
	for {
		s.mu.Lock()
		resp := s.cur
		ch := s.notifyCh
		s.mu.Unlock()
		if err := stream.Send(resp); err != nil {
			return err
		}
		select {
		case <-ch:
		case <-s.closedCh:
			return status.Error(codes.Unavailable, "server closed")
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// SPIFFE Workload Endpoint specification Section 6 / Appendix A designates only
// InvalidArgument (missing security header) and Unimplemented (optional WIT
// profile) as non-retryable error codes; Canceled is not a terminal server
// error code. Within go-spiffe itself, exp/brokerapi/watch.go checks
// `ctx.Err() != nil` rather than `status.Code(err) == codes.Canceled`.
//
// In workloadapi/client.go handleWatchError checks `status.Code(err) == codes.Canceled`
// instead of `ctx.Err() != nil`. A server-sent codes.Canceled while the caller's
// context is still active permanently terminates the background watch goroutine
// and leaves X509Source (and sibling sources) silently returning stale SVIDs
// with err == nil.
func TestSpiffeServerCanceledFreezesX509Source(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in spiffe/go-spiffe v2.11.0 (https://github.com/spiffe/go-spiffe/issues/484): handleWatchError treats server-sent codes.Canceled as terminal and silently freezes X509Source")
	}

	v1, v2, ser2 := makeTestX509Resps()
	plan := explore.MustPlan(explore.Step{Site: "srv:x509:sc", At: 1, Action: "cancel-after-v1"})

	explore.Replay(t, plan, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		ln := vnet.MustListen("tcp", "10.0.1.1:8081")
		srv := &cancelServer{
			x:        x,
			v1:       v1,
			cur:      v1,
			notifyCh: make(chan struct{}),
			closedCh: make(chan struct{}),
		}
		gs := grpc.NewServer()
		workload.RegisterSpiffeWorkloadAPIServer(gs, srv)
		go func() { _ = gs.Serve(ln) }()
		x.Cleanup(func() {
			srv.mu.Lock()
			if !srv.closed {
				srv.closed = true
				close(srv.closedCh)
			}
			srv.mu.Unlock()
			gs.Stop()
			_ = ln.Close()
		})

		cliHost := vnet.NewHost("10.0.0.10")
		initCtx, initCancel := context.WithTimeout(x.Context(), 200*time.Millisecond)
		src, err := workloadapi.NewX509Source(
			initCtx,
			workloadapi.WithClientOptions(
				workloadapi.WithAddr("tcp://10.0.1.1:8081"),
				workloadapi.WithBackoffStrategy(fastBO{}),
				workloadapi.WithDialOptions(grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
					return cliHost.DialContext(ctx, "tcp", addr)
				})),
			),
		)
		initCancel()
		if err != nil {
			x.Fatalf("NewX509Source failed: %v", err)
		}
		x.Cleanup(func() { _ = src.Close() })

		srv.mu.Lock()
		srv.cur = v2
		close(srv.notifyCh)
		srv.notifyCh = make(chan struct{})
		srv.mu.Unlock()

		deadline := time.Now().Add(300 * time.Millisecond)
		for time.Now().Before(deadline) {
			svid, err := src.GetX509SVID()
			if err == nil && svid.Certificates[0].SerialNumber.Cmp(ser2) == 0 {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		svid, err := src.GetX509SVID()
		var gotSerial *big.Int
		if svid != nil && len(svid.Certificates) > 0 {
			gotSerial = svid.Certificates[0].SerialNumber
		}
		x.Errorf("X509Source stuck on stale SVID serial=%v (err=%v) after server rotation to %v",
			gotSerial, err, ser2)
	}, explore.WithRealTime())
}
