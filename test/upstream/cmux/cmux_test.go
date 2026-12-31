package cmux_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/soheilhy/cmux"
	"github.com/stretchr/testify/require"
)

func skipCMuxBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in soheilhy/cmux v0.1.5, " + issue + ": " + symptom)
	}
}

func selfSignedTLS(t *testing.T) (tls.Certificate, *x509.CertPool) {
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
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, pool
}

// When cmux runs on a TLS listener and a TLS 1.2 client sends a message and
// closes the connection, crypto/tls can return the data and io.EOF from the
// same Read while HTTP1() sniffs. bufferedReader.Read returns lastErr on every
// partial read from s.buffer, so io.ReadAll stops after its initial 512-byte
// slice with no error and silently drops the rest of the message.
func TestCMuxBug_TLS12SendAndCloseTruncates(t *testing.T) {
	skipCMuxBug(t, "https://github.com/soheilhy/cmux/issues/110", "data silently truncated when a TLS 1.2 client sends a message and closes the connection")

	cert, pool := selfSignedTLS(t)
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	tlsLn := tls.NewListener(rawLn, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MaxVersion:   tls.VersionTLS12,
	})
	m := cmux.New(tlsLn)
	_ = m.Match(cmux.HTTP1())
	anyLn := m.Match(cmux.Any())
	go func() { _ = m.Serve() }()
	t.Cleanup(func() {
		m.Close()
		_ = tlsLn.Close()
	})

	payload := bytes.Repeat([]byte("X"), 1024)
	type result struct {
		got []byte
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		c, aerr := anyLn.Accept()
		if aerr != nil {
			resCh <- result{err: aerr}
			return
		}
		defer func() { _ = c.Close() }()
		got, rerr := io.ReadAll(c)
		resCh <- result{got: got, err: rerr}
	}()

	cli, err := tls.Dial("tcp", rawLn.Addr().String(), &tls.Config{
		RootCAs:    pool,
		MaxVersion: tls.VersionTLS12,
	})
	require.NoError(t, err)
	_, err = cli.Write(payload)
	require.NoError(t, err)
	require.NoError(t, cli.Close())

	res := <-resCh
	require.NoError(t, res.err)
	require.Equal(t, len(payload), len(res.got), "TLS 1.2 message was silently truncated by cmux bufferedReader")
}

// newPatriciaTree sets maxDepth to max+1 and matchPrefix calls io.ReadFull
// for maxDepth bytes before walking the trie. HTTP1Fast (maxDepth 8) therefore
// blocks on a 4-byte non-HTTP greeting like "XXXX" instead of falling through
// to Any(), and PrefixMatcher("PING") blocks on an exact "PING".
func TestCMuxBug_HTTP1FastBlocksShortMessage(t *testing.T) {
	skipCMuxBug(t, "https://github.com/soheilhy/cmux/issues/111", "HTTP1Fast and PrefixMatcher block on short messages that they could already decide")

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer func() { _ = vnet.Close() }()

		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		m := cmux.New(ln)
		_ = m.Match(cmux.HTTP1Fast())
		anyLn := m.Match(cmux.Any())
		go func() { _ = m.Serve() }()
		defer func() {
			m.Close()
			_ = ln.Close()
		}()

		cli, err := vnet.NewHost("10.0.0.1").DialContext(t.Context(), "tcp", "10.0.1.1:8080")
		require.NoError(t, err)
		defer func() { _ = cli.Close() }()

		_, err = cli.Write([]byte("XXXX"))
		require.NoError(t, err)

		accepted := make(chan net.Conn, 1)
		go func() {
			if c, aerr := anyLn.Accept(); aerr == nil {
				accepted <- c
			}
		}()

		time.Sleep(time.Second)
		select {
		case c := <-accepted:
			_ = c.Close()
		default:
			// Close client so cmux's blocked io.ReadFull exits cleanly.
			_ = cli.Close()
			t.Fatal("HTTP1Fast blocked on 4-byte non-HTTP greeting \"XXXX\" instead of falling through to Any()")
		}
	})
}
