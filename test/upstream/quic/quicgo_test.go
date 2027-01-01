package quic_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func generateTLSConfig(t *testing.T, proto string) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("10.0.1.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	srvTLS := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		NextProtos:   []string{proto},
	}
	cliTLS := &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		NextProtos: []string{proto},
	}
	return srvTLS, cliTLS
}

// nonConcurrentBody models an ordinary io.ReadCloser that is not safe for
// concurrent Read and Close calls.
type nonConcurrentBody struct {
	r          *bytes.Reader
	closed     bool
	closeCount atomic.Int64
}

func (b *nonConcurrentBody) Read(p []byte) (int, error) {
	if b.closed {
		return 0, io.ErrClosedPipe
	}
	// Feed data slowly so ReadResponse fails while sendRequestBody is still reading.
	time.Sleep(2 * time.Millisecond)
	if len(p) > 16 {
		p = p[:16]
	}
	return b.r.Read(p)
}

func (b *nonConcurrentBody) Close() error {
	b.closed = true
	b.closeCount.Add(1)
	return nil
}

// Go stdlib net/http.RoundTripper documents:
// "RoundTrip must always close the body, including on errors, but depending on
// the implementation may do so in a separate goroutine even after RoundTrip
// returns."
//
// When the server resets an HTTP/3 request stream while Request.Body is still
// uploading, Transport.RoundTripOpt calls req.Body.Close() concurrently with
// ClientConn.sendRequestBody reading and defer-closing req.Body, causing a data
// race and calling Close twice.
func TestQuicGoHTTP3RoundTripBodyRaceAndDoubleClose(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in quic-go/quic-go v0.67.0 (https://github.com/quic-go/quic-go/issues/6621): Transport.RoundTripOpt races Request.Body.Close with async sendRequestBody Read and closes the body twice")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	srvPC := vnet.MustListenPacket("udp", "10.0.1.1:4433")
	cliHost := vnet.NewHost("10.0.0.10")
	cliPC := cliHost.MustListenPacket("udp", "10.0.0.10:0")

	srvTLS, cliTLS := generateTLSConfig(t, http3.NextProtoH3)
	srvTLS = http3.ConfigureTLSConfig(srvTLS)

	srv := &http3.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			str := w.(http3.HTTPStreamer).HTTPStream()
			str.CancelRead(quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
			str.CancelWrite(quic.StreamErrorCode(http3.ErrCodeRequestCanceled))
		}),
	}
	defer srv.Close()

	srvTr := &quic.Transport{Conn: srvPC}
	defer srvTr.Close()
	ln, err := srvTr.ListenEarly(srvTLS, &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.ServeListener(ln) }()

	cliTr := &quic.Transport{Conn: cliPC}
	defer cliTr.Close()

	tr := &http3.Transport{
		TLSClientConfig: cliTLS,
		Dial: func(ctx context.Context, addr string, tlsCfg *tls.Config, cfg *quic.Config) (*quic.Conn, error) {
			return cliTr.DialEarly(ctx, srvPC.LocalAddr(), tlsCfg, cfg)
		},
	}
	defer tr.Close()

	body := &nonConcurrentBody{r: bytes.NewReader(make([]byte, 4096))}
	req, err := http.NewRequest(http.MethodPost, "https://10.0.1.1:4433/upload", body)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tr.RoundTrip(req)
	if err == nil {
		t.Fatal("expected RoundTrip error after server reset stream")
	}
	// Give sendRequestBody time to finish racing Read/Close.
	time.Sleep(100 * time.Millisecond)

	if got := body.closeCount.Load(); got != 1 {
		t.Fatalf("Request.Body.Close called %d times, want 1", got)
	}
}
