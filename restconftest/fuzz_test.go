package restconftest

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func FuzzNegotiateAcceptAndAuth(f *testing.F) {
	f.Add("application/yang-data+json;q=0.4", "application/yang-data+xml;q=0.9", "Bearer tok-alpha", "cert-ops", uint8(7))
	f.Add("text/xml;q=0.8, application/json;q=0.8", "*/*;q=1.0", "Basic YWRtaW46czNjcmV0", "untrusted", uint8(3))
	f.Add("", "", "", "", uint8(0))
	f.Add("application/*;q=0.5", "text/xml;q=0.500", "basic "+base64.StdEncoding.EncodeToString([]byte("admin:s3cret")), "", uint8(1))
	f.Add("invalid/media;q=1", "application/yang-data+xml;q=0.000", "Bearer   tok-alpha  ", "cert-ops", uint8(15))

	f.Fuzz(func(t *testing.T, accept1, accept2, authHdr, certCN string, flags uint8) {
		if len(accept1)+len(accept2)+len(authHdr)+len(certCN) > 16<<10 {
			return
		}

		// 1. Multi-header Accept equivalence and WriteError GET vs HEAD contract.
		joined := accept1
		if accept2 != "" {
			if joined != "" {
				joined += ", " + accept2
			} else {
				joined = accept2
			}
		}
		wantFmt := negotiateAccept(joined)

		errEntry := Error{
			ErrorType:    "protocol",
			ErrorTag:     "invalid-value",
			ErrorMessage: "bad input",
		}
		getReq := httptest.NewRequest(http.MethodGet, "http://example.test/restconf/data", nil)
		headReq := httptest.NewRequest(http.MethodHead, "http://example.test/restconf/data", nil)
		if accept1 != "" || flags&1 != 0 {
			getReq.Header.Add("Accept", accept1)
			headReq.Header.Add("Accept", accept1)
		}
		if accept2 != "" {
			getReq.Header.Add("Accept", accept2)
			headReq.Header.Add("Accept", accept2)
		}

		getRec := httptest.NewRecorder()
		WriteError(getRec, getReq, http.StatusBadRequest, errEntry)
		if getRec.Code != http.StatusBadRequest {
			t.Fatalf("WriteError GET status = %d, want 400", getRec.Code)
		}
		if gotCT := getRec.Header().Get("Content-Type"); gotCT != wantFmt.mediaType() {
			t.Fatalf("WriteError GET Content-Type = %q, want %q (accept=%q/%q)", gotCT, wantFmt.mediaType(), accept1, accept2)
		}
		if wantFmt == formatXML {
			var env xmlErrorEnvelope
			if err := xml.Unmarshal(getRec.Body.Bytes(), &env); err != nil || len(env.Error) != 1 || env.Error[0] != errEntry {
				t.Fatalf("WriteError XML decode failed: err=%v env=%+v body=%q", err, env, getRec.Body.String())
			}
		} else {
			var env jsonErrorEnvelope
			if err := json.Unmarshal(getRec.Body.Bytes(), &env); err != nil || len(env.Errors.Error) != 1 || env.Errors.Error[0] != errEntry {
				t.Fatalf("WriteError JSON decode failed: err=%v env=%+v body=%q", err, env, getRec.Body.String())
			}
		}

		headRec := httptest.NewRecorder()
		WriteError(headRec, headReq, http.StatusBadRequest, errEntry)
		if headRec.Code != http.StatusBadRequest || headRec.Header().Get("Content-Type") != wantFmt.mediaType() || headRec.Body.Len() != 0 {
			t.Fatalf("WriteError HEAD = (%d, %q, len=%d)", headRec.Code, headRec.Header().Get("Content-Type"), headRec.Body.Len())
		}

		// 2. Authentication state machine (Basic, Bearer, DeleteToken, mTLS CN).
		srv := NewUnstartedServer(nil, nil)
		hasBasic := flags&1 != 0
		hasBearer := flags&2 != 0
		hasCert := flags&4 != 0
		verifiedTLS := flags&8 != 0

		if hasBasic {
			srv.SetUser("admin", "s3cret")
		}
		if hasBearer {
			srv.SetToken("tok-alpha")
			srv.SetToken("tok-revoked")
			srv.DeleteToken("tok-revoked")
		}
		if hasCert {
			srv.SetClientCertUser("cert-ops")
		}

		var tlsState *tls.ConnectionState
		if certCN != "" || verifiedTLS {
			leaf := &x509.Certificate{Subject: pkix.Name{CommonName: certCN}}
			tlsState = &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{leaf},
			}
			if verifiedTLS {
				tlsState.VerifiedChains = [][]*x509.Certificate{{leaf}}
			}
		}

		hdrs := http.Header{}
		if authHdr != "" {
			hdrs.Set("Authorization", authHdr)
		}

		srv.mu.Lock()
		gotAuth := srv.checkAuthLocked(hdrs, tlsState)
		srv.mu.Unlock()

		wantAuth := !hasBasic && !hasBearer && !hasCert
		if !wantAuth && hasCert && verifiedTLS && certCN == "cert-ops" {
			wantAuth = true
		}
		if !wantAuth && authHdr != "" {
			if scheme, param, ok := strings.Cut(strings.TrimSpace(authHdr), " "); ok {
				param = strings.TrimSpace(param)
				switch {
				case strings.EqualFold(scheme, "Basic") && hasBasic:
					if dec, err := base64.StdEncoding.DecodeString(param); err == nil && string(dec) == "admin:s3cret" {
						wantAuth = true
					}
				case strings.EqualFold(scheme, "Bearer") && hasBearer:
					if param == "tok-alpha" {
						wantAuth = true
					}
				}
			}
		}

		if gotAuth != wantAuth {
			t.Fatalf("checkAuthLocked = %v, want %v (flags=%d auth=%q certCN=%q)", gotAuth, wantAuth, flags, authHdr, certCN)
		}
	})
}
