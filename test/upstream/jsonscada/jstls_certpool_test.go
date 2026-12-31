package jsonscada_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/riclolsen/json-scada/src/go-common/jstls"
)

type bundleCert struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	der  []byte
}

func makeCert(t *testing.T, now time.Time, cn string, serial int64, parent *bundleCert, isCA bool, dns string) *bundleCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  isCA,
	}
	if dns != "" {
		tmpl.DNSNames = []string{dns}
	}
	signer, signerKey := tmpl, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &bundleCert{cert: c, key: key, der: der}
}

func handshakeOverWiretest(t *testing.T, srvCfg, cliCfg *tls.Config) error {
	t.Helper()
	wn := wiretest.NewNet(1)
	defer wn.Close()

	ln, err := wn.Listen("tcp", "10.0.0.1:8883")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srvErr := make(chan error, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			srvErr <- err
			return
		}
		defer raw.Close()
		srvErr <- tls.Server(raw, srvCfg).HandshakeContext(context.Background())
	}()

	rawCli, err := wn.DialContext(context.Background(), "tcp", "10.0.0.1:8883")
	if err != nil {
		t.Fatal(err)
	}
	defer rawCli.Close()

	cliErr := tls.Client(rawCli, cliCfg).HandshakeContext(context.Background())
	<-srvErr
	return cliErr
}

// TestJSTLSCertPoolDropsSecondCAInBundle reproduces the bug in go-common/jstls.CertPool
// (used by mqtt-go, sparkplugb-go, ftp-sftp-go, iec61850_client, iec61850_server):
// CertPool calls LoadCert instead of LoadCerts, silently dropping all CA certificates
// after the first in a multi-CA PEM bundle (e.g., CA rotation or multi-CA trust store).
func TestJSTLSCertPoolDropsSecondCAInBundle(t *testing.T) {
	skipUpstreamBug(t, "go-common/jstls CertPool loads only the first certificate in a multi-CA PEM bundle")

	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		ca1 := makeCert(t, now, "Old-Root-CA", 1, nil, true, "")
		ca2 := makeCert(t, now, "New-Root-CA", 2, nil, true, "")
		srvByCA1 := makeCert(t, now, "broker1.local", 3, ca1, false, "broker.local")
		srvByCA2 := makeCert(t, now, "broker2.local", 4, ca2, false, "broker.local")

		var bundlePEM []byte
		bundlePEM = append(bundlePEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca1.der})...)
		bundlePEM = append(bundlePEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca2.der})...)

		bundlePath := filepath.Join(t.TempDir(), "ca-bundle.pem")
		if err := os.WriteFile(bundlePath, bundlePEM, 0o600); err != nil {
			t.Fatal(err)
		}

		pool, err := jstls.CertPool(bundlePath)
		if err != nil {
			t.Fatalf("jstls.CertPool failed: %v", err)
		}

		cliTLSCfg := &tls.Config{
			ServerName: "broker.local",
			RootCAs:    pool,
		}

		// Positive control: server signed by 1st CA in bundle succeeds.
		srv1Cfg := &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{srvByCA1.der}, PrivateKey: srvByCA1.key}},
		}
		if err := handshakeOverWiretest(t, srv1Cfg, cliTLSCfg); err != nil {
			t.Fatalf("positive control (1st CA in bundle) unexpectedly failed: %v", err)
		}

		// Bug: server signed by 2nd CA in the exact same bundle fails with unknown authority.
		srv2Cfg := &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{srvByCA2.der}, PrivateKey: srvByCA2.key}},
		}
		if err := handshakeOverWiretest(t, srv2Cfg, cliTLSCfg); err != nil {
			t.Fatalf("DROPPED CA IN BUNDLE: TLS handshake with server signed by 2nd CA in ca-bundle.pem failed: %v", err)
		}
	})
}
