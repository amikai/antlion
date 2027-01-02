package tlstest

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"io"
	"math/big"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func makeSelfSignedClientCert(t *testing.T, cn string) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(99),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             CertNotBefore,
		NotAfter:              CertNotAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

func TestSetupServerDecoupledPKIMatrix(t *testing.T) {
	t.Parallel()

	pkiNil, err := SetupServer("pkgtest", nil)
	if err != nil || pkiNil != nil {
		t.Fatalf("SetupServer(nil) = (%v, %v), want (nil, nil)", pkiNil, err)
	}
	if pkiNil.Certificate() != nil || pkiNil.CertPool() != nil || pkiNil.ClientTLSConfig("", 0) != nil {
		t.Fatal("nil *PKI must return nil Certificate, CertPool, and ClientTLSConfig")
	}

	assertIssuePanics := func(name string, p *PKI) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("%s: expected IssueClientCert panic", name)
			}
			if s, ok := r.(string); !ok || !strings.HasPrefix(s, "pkgtest: IssueClientCert") {
				t.Fatalf("%s: unexpected panic value %v", name, r)
			}
		}()
		_ = p.IssueClientCert("pkgtest", "alice")
	}
	assertIssuePanics("nil_pki", pkiNil)

	// 1. Single-way generated server cert: ServerAuth cert generated, no Client CA.
	oneWayCfg := &tls.Config{}
	pkiOneWay, err := SetupServer("pkgtest", oneWayCfg)
	if err != nil || pkiOneWay == nil {
		t.Fatalf("SetupServer(one-way) = (%v, %v)", pkiOneWay, err)
	}
	if !oneWayCfg.SessionTicketsDisabled || len(oneWayCfg.Certificates) != 1 || oneWayCfg.ClientCAs != nil {
		t.Fatalf("unexpected oneWayCfg state: %+v", oneWayCfg)
	}
	if pkiOneWay.Certificate() == nil || pkiOneWay.CertPool() == nil {
		t.Fatal("expected generated Certificate and CertPool")
	}
	cliOneWay := pkiOneWay.ClientTLSConfig("", tls.VersionTLS13)
	if cliOneWay == nil || cliOneWay.ServerName != "localhost" || cliOneWay.MinVersion != tls.VersionTLS13 || len(cliOneWay.Certificates) != 0 {
		t.Fatalf("unexpected cliOneWay: %+v", cliOneWay)
	}
	assertIssuePanics("one_way_pki", pkiOneWay)

	// 2. Non-verifying modes (RequestClientCert & RequireAnyClientCert) must NOT
	// populate cfg.ClientCAs, so Go TLS clients can send self-signed certificates
	// whose Issuer DN differs from "antlion client CA".
	selfSignedClient := makeSelfSignedClientCert(t, "self-signed-alice")
	for _, mode := range []tls.ClientAuthType{tls.RequestClientCert, tls.RequireAnyClientCert} {
		anyCfg := &tls.Config{ClientAuth: mode}
		pkiAny, err := SetupServer("pkgtest", anyCfg)
		if err != nil || pkiAny == nil {
			t.Fatalf("SetupServer(mode=%v) = (%v, %v)", mode, pkiAny, err)
		}
		if anyCfg.ClientCAs != nil {
			t.Fatalf("mode=%v must leave cfg.ClientCAs nil so AcceptableCAs is empty", mode)
		}
		assertIssuePanics("non_verifying_mode", pkiAny)

		sPipe, cPipe := net.Pipe()
		errCh := make(chan error, 1)
		var srvState tls.ConnectionState
		go func() {
			sc := tls.Server(sPipe, anyCfg)
			herr := sc.Handshake()
			srvState = sc.ConnectionState()
			errCh <- herr
		}()
		cliCfg := pkiAny.ClientTLSConfig("localhost", 0)
		cliCfg.Certificates = []tls.Certificate{selfSignedClient}
		cc := tls.Client(cPipe, cliCfg)
		if err := cc.Handshake(); err != nil {
			_ = sPipe.Close()
			_ = cPipe.Close()
			t.Fatalf("mode=%v client handshake with self-signed cert failed: %v", mode, err)
		}
		if err := <-errCh; err != nil {
			_ = sPipe.Close()
			_ = cPipe.Close()
			t.Fatalf("mode=%v server handshake with self-signed cert failed: %v", mode, err)
		}
		_ = sPipe.Close()
		_ = cPipe.Close()
		if len(srvState.PeerCertificates) != 1 || srvState.PeerCertificates[0].Subject.CommonName != "self-signed-alice" || len(srvState.VerifiedChains) != 0 {
			t.Fatalf("mode=%v unexpected server PeerCertificates/VerifiedChains: %+v", mode, srvState)
		}
	}

	// 3. Verifying modes (VerifyClientCertIfGiven & RequireAndVerifyClientCert) generate Client CA.
	mtlsCfg := &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert}
	pkiMTLS, err := SetupServer("pkgtest", mtlsCfg)
	if err != nil || pkiMTLS == nil {
		t.Fatalf("SetupServer(mTLS) = (%v, %v)", pkiMTLS, err)
	}
	if mtlsCfg.ClientCAs == nil || len(mtlsCfg.Certificates) != 1 {
		t.Fatalf("expected generated server cert and ClientCAs: %+v", mtlsCfg)
	}
	cliMTLS := pkiMTLS.ClientTLSConfig("127.0.0.1", tls.VersionTLS12)
	if cliMTLS == nil || cliMTLS.ServerName != "127.0.0.1" || len(cliMTLS.Certificates) != 1 {
		t.Fatalf("unexpected cliMTLS: %+v", cliMTLS)
	}
	if cliMTLS.Certificates[0].Leaf.Subject.CommonName != "client" {
		t.Fatalf("default client cert CN = %q, want client", cliMTLS.Certificates[0].Leaf.Subject.CommonName)
	}
	cliMTLS.Certificates[0].Certificate[0][0] ^= 0xff
	cliMTLS.Certificates[0].Leaf.Subject.CommonName = "tampered"
	freshMTLS := pkiMTLS.ClientTLSConfig("127.0.0.1", tls.VersionTLS12)
	if freshMTLS.Certificates[0].Leaf.Subject.CommonName != "client" {
		t.Fatal("mutating ClientTLSConfig().Certificates[0].Leaf corrupted internal defaultClientCert")
	}

	emptyCNCert := pkiMTLS.IssueClientCert("pkgtest", "")
	if emptyCNCert.Leaf == nil || emptyCNCert.Leaf.Subject.CommonName != "" {
		t.Fatalf("IssueClientCert(\"\") Leaf = %+v, want empty CN", emptyCNCert.Leaf)
	}

	// 4. Custom server cert + generated Client CA (skips unused defaultClientCert, supports IssueClientCert).
	customSrvCert, customSrvLeaf, err := GenerateLoopbackCert("pkgtest")
	if err != nil {
		t.Fatal(err)
	}
	customSrvMTLS := &tls.Config{
		Certificates: []tls.Certificate{customSrvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	pkiCustomSrv, err := SetupServer("pkgtest", customSrvMTLS)
	if err != nil || pkiCustomSrv == nil {
		t.Fatalf("SetupServer(custom server cert + mTLS) = (%v, %v)", pkiCustomSrv, err)
	}
	if pkiCustomSrv.Certificate() != nil || pkiCustomSrv.CertPool() != nil || pkiCustomSrv.ClientTLSConfig("localhost", 0) != nil {
		t.Fatal("custom server cert must still return nil Certificate, CertPool, and ClientTLSConfig")
	}
	if len(pkiCustomSrv.defaultClientCert.Certificate) != 0 {
		t.Fatal("expected defaultClientCert not to be minted when server cert was caller-supplied")
	}
	if customSrvMTLS.ClientCAs == nil {
		t.Fatal("custom server cert with RequireAndVerifyClientCert and nil ClientCAs must generate ClientCAs")
	}
	issuedOnCustom := pkiCustomSrv.IssueClientCert("pkgtest", "custom-srv-client")
	sPipe, cPipe := net.Pipe()
	defer sPipe.Close()
	defer cPipe.Close()
	errCh := make(chan error, 1)
	go func() {
		sc := tls.Server(sPipe, customSrvMTLS)
		errCh <- sc.Handshake()
	}()
	rootPool := x509.NewCertPool()
	rootPool.AddCert(customSrvLeaf)
	cc := tls.Client(cPipe, &tls.Config{
		RootCAs:      rootPool,
		ServerName:   "localhost",
		Certificates: []tls.Certificate{issuedOnCustom},
	})
	if err := cc.Handshake(); err != nil {
		t.Fatalf("client handshake with custom server cert + IssueClientCert failed: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("server handshake with custom server cert + IssueClientCert failed: %v", err)
	}

	// 5. Generated server cert + caller-supplied ClientCAs.
	callerPool := x509.NewCertPool()
	callerPool.AddCert(customSrvLeaf)
	customCACfg := &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  callerPool,
	}
	pkiCustomCA, err := SetupServer("pkgtest", customCACfg)
	if err != nil || pkiCustomCA == nil {
		t.Fatalf("SetupServer(custom ClientCAs) = (%v, %v)", pkiCustomCA, err)
	}
	if customCACfg.ClientCAs != callerPool {
		t.Fatal("SetupServer overwrote caller-supplied ClientCAs")
	}
	if pkiCustomCA.Certificate() == nil || pkiCustomCA.ClientTLSConfig("localhost", 0) == nil {
		t.Fatal("expected generated server cert helpers when only ClientCAs was caller-supplied")
	}
	if len(pkiCustomCA.ClientTLSConfig("localhost", 0).Certificates) != 0 {
		t.Fatal("expected empty ClientTLSConfig.Certificates when caller supplied custom ClientCAs")
	}
	assertIssuePanics("custom_client_ca", pkiCustomCA)

	// 6. Custom server cert + RequireAnyClientCert (non-verifying) returns (nil, nil).
	customAny, err := SetupServer("pkgtest", &tls.Config{
		Certificates: []tls.Certificate{customSrvCert},
		ClientAuth:   tls.RequireAnyClientCert,
	})
	if err != nil || customAny != nil {
		t.Fatalf("SetupServer(custom server cert + RequireAnyClientCert) = (%v, %v), want (nil, nil)", customAny, err)
	}
}

func TestSetupServerMinVersionExceedsMaxVersionPanics(t *testing.T) {
	t.Parallel()

	customCert, _, err := GenerateLoopbackCert("pkgtest")
	if err != nil {
		t.Fatal(err)
	}

	assertPanics := func(name string, cfg *tls.Config) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("%s: expected panic for MinVersion > MaxVersion", name)
				}
				if s, ok := r.(string); !ok || !strings.HasPrefix(s, "pkgtest: ") {
					t.Fatalf("%s: unexpected panic value %v", name, r)
				}
			}()
			_, _ = SetupServer("pkgtest", cfg)
		})
	}

	assertPanics("generated_cert", &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS12,
	})
	assertPanics("custom_certificates", &tls.Config{
		Certificates: []tls.Certificate{customCert},
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS12,
	})
	assertPanics("custom_get_certificate", &tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &customCert, nil },
		MinVersion:     tls.VersionTLS13,
		MaxVersion:     tls.VersionTLS12,
	})
	assertPanics("custom_get_config_for_client", &tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil },
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS11,
	})

	// Valid bounds must succeed (equal bounds, MaxVersion unset, MinVersion < MaxVersion).
	for _, cfg := range []*tls.Config{
		{Certificates: []tls.Certificate{customCert}, MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13},
		{Certificates: []tls.Certificate{customCert}, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS13},
		{Certificates: []tls.Certificate{customCert}, MinVersion: tls.VersionTLS13, MaxVersion: 0},
	} {
		if _, err := SetupServer("pkgtest", cfg); err != nil {
			t.Fatalf("SetupServer(valid %+v) err = %v", cfg, err)
		}
	}
}

func TestCloneConnectionStateDeepCopiesCertsAndSlices(t *testing.T) {
	t.Parallel()

	if CloneConnectionState(nil) != nil {
		t.Fatal("CloneConnectionState(nil) != nil")
	}

	_, realCert, err := GenerateLoopbackCert("pkgtest")
	if err != nil {
		t.Fatal(err)
	}
	oidA, err := x509.ParseOID("1.2.3.4")
	if err != nil {
		t.Fatal(err)
	}
	oidB, err := x509.ParseOID("1.2.3.5")
	if err != nil {
		t.Fatal(err)
	}
	oidC, err := x509.ParseOID("1.2.3.6")
	if err != nil {
		t.Fatal(err)
	}
	synthCert := &x509.Certificate{
		Raw:          []byte{0x01, 0x02},
		SerialNumber: big.NewInt(12345),
		Subject: pkix.Name{
			CommonName:   "synthetic",
			Organization: []string{"OrigOrg"},
			Names: []pkix.AttributeTypeAndValue{
				{Type: asn1.ObjectIdentifier{2, 5, 4, 3}, Value: "synthetic"},
			},
			ExtraNames: []pkix.AttributeTypeAndValue{
				{Type: asn1.ObjectIdentifier{2, 5, 4, 10}, Value: []byte("ExtraBytes")},
			},
		},
		Issuer: pkix.Name{
			Country: []string{"TW"},
			Names: []pkix.AttributeTypeAndValue{
				{Type: asn1.ObjectIdentifier{2, 5, 4, 6}, Value: "TW"},
			},
		},
		Extensions: []pkix.Extension{
			{Id: asn1.ObjectIdentifier{2, 5, 29, 17}, Value: []byte{0xaa, 0xbb}},
		},
		DNSNames:    []string{"synth.local"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		PolicyMappings: []x509.PolicyMapping{
			{IssuerDomainPolicy: oidA, SubjectDomainPolicy: oidB},
		},
	}

	origRealDER := bytes.Clone(realCert.Raw)
	src := &tls.ConnectionState{
		Version:                     tls.VersionTLS13,
		HandshakeComplete:           true,
		PeerCertificates:            []*x509.Certificate{realCert, synthCert},
		VerifiedChains:              [][]*x509.Certificate{{realCert}},
		SignedCertificateTimestamps: [][]byte{{0x11, 0x22}},
		OCSPResponse:                []byte{0x33, 0x44},
		TLSUnique:                   []byte{0x55, 0x66},
	}

	cp := CloneConnectionState(src)
	if cp == src || cp.PeerCertificates[0] == realCert || cp.PeerCertificates[1] == synthCert || cp.VerifiedChains[0][0] == realCert {
		t.Fatal("CloneConnectionState aliased *x509.Certificate pointers")
	}

	clonedSynth := cp.PeerCertificates[1]
	if len(clonedSynth.Subject.Names) != 1 ||
		!clonedSynth.Subject.Names[0].Type.Equal(asn1.ObjectIdentifier{2, 5, 4, 3}) ||
		clonedSynth.Subject.Names[0].Value != "synthetic" {
		t.Fatalf("cloned Subject.Names lost values: %+v", clonedSynth.Subject.Names)
	}
	if len(clonedSynth.Subject.ExtraNames) != 1 ||
		!clonedSynth.Subject.ExtraNames[0].Type.Equal(asn1.ObjectIdentifier{2, 5, 4, 10}) ||
		string(clonedSynth.Subject.ExtraNames[0].Value.([]byte)) != "ExtraBytes" {
		t.Fatalf("cloned Subject.ExtraNames lost values: %+v", clonedSynth.Subject.ExtraNames)
	}
	if len(clonedSynth.Issuer.Names) != 1 ||
		!clonedSynth.Issuer.Names[0].Type.Equal(asn1.ObjectIdentifier{2, 5, 4, 6}) ||
		clonedSynth.Issuer.Names[0].Value != "TW" {
		t.Fatalf("cloned Issuer.Names lost values: %+v", clonedSynth.Issuer.Names)
	}
	if len(clonedSynth.PolicyMappings) != 1 ||
		!clonedSynth.PolicyMappings[0].IssuerDomainPolicy.Equal(oidA) ||
		!clonedSynth.PolicyMappings[0].SubjectDomainPolicy.Equal(oidB) {
		t.Fatalf("cloned PolicyMappings = %+v", clonedSynth.PolicyMappings)
	}

	cp.PeerCertificates[0].Subject.CommonName = "evil-real"
	cp.PeerCertificates[0].Raw[0] ^= 0xff
	clonedSynth.Subject.CommonName = "evil-synth"
	clonedSynth.Subject.Organization[0] = "MutatedOrg"
	clonedSynth.Subject.Names[0].Type[0] = 99
	clonedSynth.Subject.Names[0].Value = "mutated"
	clonedSynth.Subject.ExtraNames[0].Type[0] = 99
	clonedSynth.Subject.ExtraNames[0].Value.([]byte)[0] = 'X'
	clonedSynth.Issuer.Country[0] = "US"
	clonedSynth.Issuer.Names[0].Type[0] = 99
	clonedSynth.Issuer.Names[0].Value = "US"
	clonedSynth.SerialNumber.SetInt64(99999)
	clonedSynth.Extensions[0].Value[0] = 0x00
	clonedSynth.Raw[0] ^= 0xff
	clonedSynth.DNSNames[0] = "mutated.local"
	clear(clonedSynth.IPAddresses[0])
	clonedSynth.PolicyMappings[0] = x509.PolicyMapping{IssuerDomainPolicy: oidC, SubjectDomainPolicy: oidC}
	cp.VerifiedChains[0][0].Subject.CommonName = "evil-chain"
	cp.SignedCertificateTimestamps[0][0] = 0
	cp.OCSPResponse[0] = 0
	cp.TLSUnique[0] = 0

	if realCert.Subject.CommonName != "localhost" || !bytes.Equal(realCert.Raw, origRealDER) {
		t.Fatal("in-place mutation of cloned real *x509.Certificate mutated original")
	}
	if synthCert.Subject.CommonName != "synthetic" ||
		synthCert.Subject.Organization[0] != "OrigOrg" ||
		synthCert.Subject.Names[0].Type[0] != 2 ||
		synthCert.Subject.Names[0].Value != "synthetic" ||
		synthCert.Subject.ExtraNames[0].Type[0] != 2 ||
		string(synthCert.Subject.ExtraNames[0].Value.([]byte)) != "ExtraBytes" ||
		synthCert.Issuer.Country[0] != "TW" ||
		synthCert.Issuer.Names[0].Type[0] != 2 ||
		synthCert.Issuer.Names[0].Value != "TW" ||
		synthCert.SerialNumber.Int64() != 12345 ||
		synthCert.Extensions[0].Value[0] != 0xaa ||
		synthCert.Raw[0] != 0x01 ||
		synthCert.DNSNames[0] != "synth.local" ||
		!synthCert.IPAddresses[0].Equal(net.IPv4(127, 0, 0, 1)) ||
		!synthCert.PolicyMappings[0].IssuerDomainPolicy.Equal(oidA) {
		t.Fatalf("in-place mutation of cloned synthetic *x509.Certificate mutated original: %+v", synthCert)
	}
	if src.SignedCertificateTimestamps[0][0] != 0x11 || src.OCSPResponse[0] != 0x33 || src.TLSUnique[0] != 0x55 {
		t.Fatal("byte slice mutation on cloned ConnectionState mutated original")
	}
}

func TestIssueClientCertWithExtensions(t *testing.T) {
	t.Parallel()

	cfg := &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert}
	pki, err := SetupServer("pkgtest", cfg)
	if err != nil || pki == nil {
		t.Fatalf("SetupServer: (%v, %v)", pki, err)
	}
	roleOID := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 50316, 802, 1}
	roleDER, err := asn1.MarshalWithParams("Operator", "utf8")
	if err != nil {
		t.Fatal(err)
	}
	ext := pkix.Extension{Id: roleOID, Value: bytes.Clone(roleDER)}
	cert := pki.IssueClientCertWithExtensions("pkgtest", "plc-hmi-01", ext)
	ext.Value[0] ^= 0xff // mutating input slice after call must not affect issued cert
	if cert.Leaf == nil || cert.Leaf.Subject.CommonName != "plc-hmi-01" {
		t.Fatalf("unexpected Leaf: %+v", cert.Leaf)
	}
	found := false
	for _, e := range cert.Leaf.Extensions {
		if e.Id.Equal(roleOID) && bytes.Equal(e.Value, roleDER) {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing role extension on issued client cert: %+v", cert.Leaf.Extensions)
	}
}

type customSANAddr string

func (a customSANAddr) Network() string { return "tcp" }
func (a customSANAddr) String() string  { return string(a) }

func TestSetupServerWithAddrsVerifiesCustomIPAndDNSSANs(t *testing.T) {
	t.Parallel()

	srvCfg := &tls.Config{}
	var typedNilTCP *net.TCPAddr
	pki, err := SetupServerWithAddrs(
		"pkgtest",
		srvCfg,
		nil,
		typedNilTCP,
		&net.TCPAddr{IP: net.IPv4zero, Port: 8443},
		&net.TCPAddr{IP: net.IPv6unspecified, Port: 8443},
		&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 8443},
		&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Zone: "eth0", Port: 8443},
		customSANAddr("[::ffff:10.0.0.1]:9443"),
		customSANAddr("10.0.0.1%eth0:9443"),
		customSANAddr("pipe::not-a-hostname"),
		customSANAddr("bad..virtual.test:8443"),
		customSANAddr("virtual.test:8443"),
		customSANAddr("fqdn.virtual.test.:8443"),
		customSANAddr("VIRTUAL.TEST:9443"),
		customSANAddr("localhost.:8443"),
		customSANAddr("LOCALHOST:8443"),
		&net.UnixAddr{Name: "/tmp/non-san.sock", Net: "unix"},
	)
	if err != nil || pki == nil {
		t.Fatalf("SetupServerWithAddrs = (%v, %v)", pki, err)
	}

	leaf := pki.Certificate()
	if !slices.Equal(leaf.DNSNames, []string{"localhost", "virtual.test", "fqdn.virtual.test"}) {
		t.Fatalf("DNSNames = %v; want [localhost virtual.test fqdn.virtual.test]", leaf.DNSNames)
	}
	wantIPs := []net.IP{
		net.IPv4(127, 0, 0, 1),
		net.IPv6loopback,
		net.IPv4(10, 0, 0, 1),
	}
	if len(leaf.IPAddresses) != len(wantIPs) {
		t.Fatalf("IPAddresses = %v; want %v", leaf.IPAddresses, wantIPs)
	}
	for i, want := range wantIPs {
		if !leaf.IPAddresses[i].Equal(want) {
			t.Fatalf("IPAddresses[%d] = %v; want %v", i, leaf.IPAddresses[i], want)
		}
	}

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		rawLn, err = net.Listen("tcp6", "[::1]:0")
	}
	if err != nil {
		t.Fatalf("listen loopback: %v", err)
	}
	defer rawLn.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}),
	}
	defer srv.Close()
	go func() { _ = srv.Serve(tls.NewListener(rawLn, srvCfg)) }()

	targetAddr := rawLn.Addr().String()
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, targetAddr)
		},
		TLSClientConfig: &tls.Config{
			RootCAs: pki.CertPool(),
		},
	}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr}

	for _, url := range []string{
		"https://10.0.0.1:8443/",
		"https://virtual.test:8443/",
		"https://fqdn.virtual.test:8443/",
		"https://127.0.0.1:8443/",
		"https://[::1]:8443/",
		"https://localhost:8443/",
	} {
		resp, err := client.Get(url)
		if err != nil {
			t.Fatalf("GET %s failed TLS verification: %v", url, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || string(body) != "ok" {
			t.Fatalf("GET %s body = (%q, %v); want ok", url, body, err)
		}
	}

	for _, untrustedURL := range []string{
		"https://10.0.0.2:8443/",
		"https://unlisted.test:8443/",
	} {
		if resp, err := client.Get(untrustedURL); err == nil {
			_ = resp.Body.Close()
			t.Fatalf("GET %s unexpectedly succeeded without matching SAN", untrustedURL)
		}
	}
}

func TestCloneConnectionStateFieldInventory(t *testing.T) {
	t.Parallel()

	accountedExportedRefs := map[string]bool{
		"PeerCertificates":            true,
		"VerifiedChains":              true,
		"SignedCertificateTimestamps": true,
		"OCSPResponse":                true,
		"TLSUnique":                   true,
		"LocalCertificate":            true,
	}
	accountedUnexportedRefs := map[string]reflect.Kind{
		"ekm": reflect.Func,
	}

	csType := reflect.TypeFor[tls.ConnectionState]()
	var src tls.ConnectionState
	srcVal := reflect.ValueOf(&src).Elem()

	for i := range csType.NumField() {
		f := csType.Field(i)
		if !typeContainsReference(f.Type) {
			continue
		}
		if !f.IsExported() {
			if wantKind, ok := accountedUnexportedRefs[f.Name]; !ok || f.Type.Kind() != wantKind {
				t.Fatalf("unaccounted unexported reference field tls.ConnectionState.%s (%v); review CloneConnectionState", f.Name, f.Type)
			}
			continue
		}
		if !accountedExportedRefs[f.Name] {
			t.Fatalf("unaccounted exported reference field tls.ConnectionState.%s (%v); update CloneConnectionState and TestCloneConnectionStateFieldInventory", f.Name, f.Type)
		}

		fv := srcVal.Field(i)
		switch f.Name {
		case "PeerCertificates":
			fv.Set(reflect.ValueOf([]*x509.Certificate{{Raw: []byte{1, 2}}}))
		case "VerifiedChains":
			fv.Set(reflect.ValueOf([][]*x509.Certificate{{{Raw: []byte{3, 4}}}}))
		case "SignedCertificateTimestamps", "LocalCertificate":
			fv.Set(reflect.ValueOf([][]byte{{0xaa, 0xbb}}))
		case "OCSPResponse", "TLSUnique":
			fv.Set(reflect.ValueOf([]byte{0xcc, 0xdd}))
		default:
			t.Fatalf("populate test fixture for tls.ConnectionState.%s", f.Name)
		}
	}

	cp := CloneConnectionState(&src)
	cpVal := reflect.ValueOf(cp).Elem()
	for i := range csType.NumField() {
		f := csType.Field(i)
		if !f.IsExported() || !typeContainsReference(f.Type) {
			continue
		}
		sv := srcVal.Field(i)
		cv := cpVal.Field(i)
		if sv.IsZero() || cv.IsZero() {
			t.Fatalf("field tls.ConnectionState.%s was zero in CloneConnectionState check", f.Name)
		}
		switch sv.Kind() {
		case reflect.Slice, reflect.Map, reflect.Pointer, reflect.Chan, reflect.UnsafePointer:
			if sv.Pointer() == cv.Pointer() {
				t.Fatalf("CloneConnectionState aliased backing storage for tls.ConnectionState.%s", f.Name)
			}
		default:
			t.Fatalf("add aliasing check for reference kind %v on tls.ConnectionState.%s", sv.Kind(), f.Name)
		}
	}
}

func typeContainsReference(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String:
		return false
	case reflect.Array:
		return typeContainsReference(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeContainsReference(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return true
	}
}
