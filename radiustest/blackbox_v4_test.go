package radiustest

import (
	"context"
	"crypto/md5"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestMixedEAPAccessRequestRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		srv := NewUnstartedServer(t)
		srv.Secret = "testing123"
		srv.PacketConn = n.MustListenPacket("udp", "127.0.0.1:1812")
		srv.SetUser("alice", "secret")
		srv.Start()
		defer srv.Close()

		auth := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		send := func(req Packet) Packet {
			t.Helper()
			wire, err := req.MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary: %v", err)
			}
			conn, err := srv.Dial(context.Background())
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer conn.Close()
			if _, err := conn.Write(wire); err != nil {
				t.Fatalf("Write: %v", err)
			}
			buf := make([]byte, 4096)
			rn, err := conn.Read(buf)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			resp, err := ParsePacket(buf[:rn])
			if err != nil {
				t.Fatalf("ParsePacket: %v", err)
			}
			return resp
		}

		eapAttr := Attribute{Type: attrEAPMessage, Value: []byte{0x02, 0x01, 0x00, 0x05, 0x01}}

		// PAP + EAP-Message -> Access-Reject
		encPW, err := EncryptUserPassword("secret", auth, srv.Secret)
		if err != nil {
			t.Fatalf("EncryptUserPassword: %v", err)
		}
		respPAP := send(Packet{
			Code:          CodeAccessRequest,
			Identifier:    1,
			Authenticator: auth,
			Attributes: []Attribute{
				StringAttr(AttrUserName, "alice"),
				{Type: AttrUserPassword, Value: encPW},
				eapAttr,
			},
		})
		if respPAP.Code != CodeAccessReject {
			t.Fatalf("PAP+EAP returned %v, want Access-Reject", respPAP.Code)
		}

		// CHAP + EAP-Message -> Access-Reject
		chapIdent := byte(7)
		h := md5.New()
		h.Write([]byte{chapIdent})
		h.Write([]byte("secret"))
		h.Write(auth[:])
		chapVal := append([]byte{chapIdent}, h.Sum(nil)...)
		respCHAP := send(Packet{
			Code:          CodeAccessRequest,
			Identifier:    2,
			Authenticator: auth,
			Attributes: []Attribute{
				StringAttr(AttrUserName, "alice"),
				{Type: AttrCHAPPassword, Value: chapVal},
				eapAttr,
			},
		})
		if respCHAP.Code != CodeAccessReject {
			t.Fatalf("CHAP+EAP returned %v, want Access-Reject", respCHAP.Code)
		}

		// MS-CHAPv2 + EAP-Message -> Access-Reject
		peerChallenge := [16]byte{1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8}
		authChallenge := [16]byte{9, 9, 8, 8, 7, 7, 6, 6, 5, 5, 4, 4, 3, 3, 2, 2}
		ntResp := generateNTResponse(authChallenge[:], peerChallenge[:], []byte("alice"), []byte("secret"))
		var msResp [50]byte
		msResp[0] = 1
		copy(msResp[2:18], peerChallenge[:])
		copy(msResp[26:50], ntResp[:])
		vsa := VSA(VendorMicrosoft,
			VendorAttribute{Type: msAttrCHAPChallenge, Value: authChallenge[:]},
			VendorAttribute{Type: msAttrCHAP2Response, Value: msResp[:]},
		)
		respMS := send(Packet{
			Code:          CodeAccessRequest,
			Identifier:    3,
			Authenticator: auth,
			Attributes: []Attribute{
				StringAttr(AttrUserName, "alice"),
				vsa,
				eapAttr,
			},
		})
		if respMS.Code != CodeAccessReject {
			t.Fatalf("MS-CHAPv2+EAP returned %v, want Access-Reject", respMS.Code)
		}

		// Pure EAP-only -> Access-Reject with AuthMethod == AuthNone
		respPure := send(Packet{
			Code:          CodeAccessRequest,
			Identifier:    4,
			Authenticator: auth,
			Attributes: []Attribute{
				StringAttr(AttrUserName, "alice"),
				eapAttr,
			},
		})
		if respPure.Code != CodeAccessReject {
			t.Fatalf("pure EAP returned %v, want Access-Reject", respPure.Code)
		}
		reqs := srv.Requests()
		if len(reqs) != 4 || reqs[3].AuthMethod != AuthNone || reqs[3].Authenticated {
			t.Fatalf("pure EAP recorded = %+v", reqs)
		}
	})
}

func TestSynctestStreamUnsignableReplySkipsDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := wiretest.NewNet(1)
		defer n.Close()

		errTimeCh := make(chan time.Time, 1)
		spy := &radiusSpyTB{
			TB: t,
			onErrorf: func(string, ...any) {
				select {
				case errTimeCh <- time.Now():
				default:
				}
			},
		}
		srv := NewUnstartedServer(spy)
		srv.Secret = "testing123"
		srv.Listener = n.MustListen("tcp", "127.0.0.1:2083")
		srv.SetUser("alice", "secret")
		srv.SetOnPacket(func(ex *Exchange) {
			ex.Delay = 5 * time.Second
			ex.Response.Add(Attribute{Type: AttrReplyMessage, Value: make([]byte, 300)})
		})
		srv.Start()
		defer srv.Close()

		start := time.Now()
		auth := [16]byte{9, 8, 7, 6}
		encPW, err := EncryptUserPassword("secret", auth, srv.Secret)
		if err != nil {
			t.Fatalf("EncryptUserPassword: %v", err)
		}
		wire, err := (Packet{
			Code:          CodeAccessRequest,
			Identifier:    1,
			Authenticator: auth,
			Attributes: []Attribute{
				StringAttr(AttrUserName, "alice"),
				{Type: AttrUserPassword, Value: encPW},
			},
		}).MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		conn, err := srv.Dial(context.Background())
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer conn.Close()
		if _, err := conn.Write(wire); err != nil {
			t.Fatalf("Write: %v", err)
		}

		errAt := <-errTimeCh
		if elapsed := errAt.Sub(start); elapsed >= time.Second {
			t.Fatalf("stream unsignable reply slept %v before reporting error, want 0", elapsed)
		}
		reqs := srv.Requests()
		if len(reqs) != 1 || !reqs[0].Dropped {
			t.Fatalf("Requests = %+v, want 1 dropped request", reqs)
		}
	})
}
