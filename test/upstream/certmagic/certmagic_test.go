package certmagic_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/caddyserver/certmagic"
)

func makeCertChainWithOCSP(t *testing.T, ocspURL string) (certPEM, keyPEM []byte) {
	t.Helper()
	now := time.Now().Add(-time.Hour)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             now,
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "example.com"},
		DNSNames:     []string{"example.com"},
		NotBefore:    now,
		NotAfter:     now.Add(90 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		OCSPServer:   []string{ocspURL},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	certPEM = append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})...,
	)
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

// stallAcceptListener wraps accepted connections in *wiretest.FaultConn so the
// test can stall outbound HTTP responses once background maintenance begins.
type stallAcceptListener struct {
	*wiretest.FaultListener
	stallNew   atomic.Bool
	stalled    chan struct{}
	stallOnce  sync.Once
	mu         sync.Mutex
	faultConns []*wiretest.FaultConn
}

func (l *stallAcceptListener) Accept() (net.Conn, error) {
	c, err := l.FaultListener.Accept()
	if err != nil {
		return nil, err
	}
	fc := c.(*wiretest.FaultConn)
	l.mu.Lock()
	l.faultConns = append(l.faultConns, fc)
	l.mu.Unlock()
	if l.stallNew.Load() {
		fc.Stall(wiretest.DirOutbound, true)
		l.stallOnce.Do(func() { close(l.stalled) })
	}
	return fc, nil
}

func (l *stallAcceptListener) releaseAll() {
	l.mu.Lock()
	conns := append([]*wiretest.FaultConn(nil), l.faultConns...)
	l.mu.Unlock()
	for _, fc := range conns {
		fc.Stall(wiretest.DirOutbound, false)
	}
}

// Cache.Stop GoDoc (cache.go:153-156):
// "Stop stops the maintenance goroutine for certificates in certCache. It blocks
// until stopping is complete."
//
// In caddyserver/certmagic v0.25.6, getOCSPForCert uses http.DefaultClient
// (Timeout: 0, no context) when OCSPConfig.HTTPProxy is nil, unlike the
// HTTPProxy != nil branch which sets Timeout: 30 * time.Second. When an OCSP
// responder accepts TCP and stalls outbound bytes, maintainAssets blocks
// indefinitely inside updateOCSPStaples and Cache.Stop() deadlocks past the
// 30s proxy timeout.
func TestCertmagicOCSPStallDeadlocksCacheStop(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in caddyserver/certmagic v0.25.6 (https://github.com/caddyserver/certmagic/issues/470): getOCSPForCert uses http.DefaultClient with no timeout or context, so a stalled OCSP responder deadlocks Cache.Stop()")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		cliHost := vnet.NewHost("10.0.0.1")
		srvHost := vnet.NewHost("10.0.0.2")

		baseLn := srvHost.MustListen("tcp", "10.0.0.2:80")
		ln := &stallAcceptListener{
			FaultListener: wiretest.WrapListener(baseLn, wiretest.StreamFault{}),
			stalled:       make(chan struct{}),
		}

		origTransport := http.DefaultClient.Transport
		http.DefaultClient.Transport = &http.Transport{
			DialContext:       cliHost.DialContext,
			DisableKeepAlives: true,
		}
		defer func() {
			http.DefaultClient.Transport = origTransport
		}()

		var reqCount atomic.Int32
		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reqCount.Add(1) == 1 {
					// First request happens during CacheUnmanagedCertificatePEMBytes.
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer func() {
			ln.releaseAll()
			_ = srv.Close()
		}()

		certPEM, keyPEM := makeCertChainWithOCSP(t, "http://10.0.0.2/ocsp")

		var cfg *certmagic.Config
		cache := certmagic.NewCache(certmagic.CacheOptions{
			GetConfigForCert: func(certmagic.Certificate) (*certmagic.Config, error) {
				return cfg, nil
			},
			OCSPCheckInterval:  20 * time.Millisecond,
			RenewCheckInterval: 20 * time.Millisecond,
		})
		cfg = certmagic.New(cache, certmagic.Config{
			Storage: &certmagic.FileStorage{Path: t.TempDir()},
			OCSP:    certmagic.OCSPConfig{}, // default: HTTPProxy == nil
		})

		if _, err := cfg.CacheUnmanagedCertificatePEMBytes(context.Background(), certPEM, keyPEM, nil); err != nil {
			t.Fatal(err)
		}

		// Stall outbound responses from the OCSP responder for all subsequent
		// background maintenance connections.
		ln.stallNew.Store(true)

		select {
		case <-ln.stalled:
		case <-time.After(5 * time.Second):
			t.Fatal("background OCSP check never connected to responder")
		}

		stopped := make(chan struct{})
		go func() {
			cache.Stop()
			close(stopped)
		}()

		select {
		case <-stopped:
			t.Log("cache.Stop() returned promptly")
		case <-time.After(35 * time.Second):
			t.Errorf("cache.Stop() deadlocked >35s waiting on stalled OCSP request (http.DefaultClient has no timeout and ignores context)")
		}
	})
}
