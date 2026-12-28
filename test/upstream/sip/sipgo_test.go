package sip_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/stretchr/testify/require"
)

// RFC 4320, 4.1 lets a server answer a slow non-INVITE request with "100 Trying"
// first, and RFC 3261, 17.1.2.2 keeps the transaction open until the final
// response. Bye takes the 100 as the final answer: it returns an error and leaves
// the dialog confirmed, although the peer accepts the BYE.
func TestSipgoByeAfterTrying(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in emiago/sipgo v1.7.6, not reported yet: Bye fails when the peer sends 100 Trying before 200 OK")
	}
	phone, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer phone.Close()
	go func() {
		buf := make([]byte, 65535)
		for {
			n, from, err := phone.ReadFrom(buf)
			if err != nil {
				return
			}
			msg, err := sip.ParseMessage(buf[:n])
			req, ok := msg.(*sip.Request)
			if err != nil || !ok || req.IsAck() {
				continue
			}
			req.To().Params.Add("tag", "phone")
			if req.Method == sip.BYE {
				_, _ = phone.WriteTo([]byte(sip.NewResponseFromRequest(req, 100, "Trying", nil).String()), from)
				time.Sleep(100 * time.Millisecond)
			}
			res := sip.NewResponseFromRequest(req, 200, "OK", nil)
			res.AppendHeader(&sip.ContactHeader{Address: phoneURI(phone)})
			_, _ = phone.WriteTo([]byte(res.String()), from)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	session, err := dialogUA(t).Invite(ctx, phoneURI(phone), nil)
	require.NoError(t, err)
	require.NoError(t, session.WaitAnswer(ctx, sipgo.AnswerOptions{}))
	require.NoError(t, session.Ack(ctx))
	require.NoError(t, session.Bye(ctx))
}

// RFC 3261, 13.3.1.4, for a 200 OK without an ACK: it is sent again "with an
// interval that starts at T1 seconds and doubles for each retransmission until it
// reaches T2 seconds". With T1 = 0.5 s and T2 = 4 s that is 0.5, 1, 2, 4. The
// second interval is already 4 seconds, so a call on a lossy network is answered
// seconds late.
func TestSipgoAnswerRetransmissions(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in emiago/sipgo v1.7.6, https://github.com/emiago/sipgo/issues/426: a lost 200 OK for an INVITE is sent again after 0.5 s and then only every 4 s")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		serverConn := vnet.MustListenPacket("udp", "10.0.0.1:5060")
		caller := vnet.MustListenPacket("udp", "10.0.0.2:5060")

		ua, err := sipgo.NewUA()
		require.NoError(t, err)
		defer ua.Close()
		server, err := sipgo.NewServer(ua)
		require.NoError(t, err)
		dialogs := dialogUA(t)
		server.OnInvite(func(req *sip.Request, tx sip.ServerTransaction) {
			session, err := dialogs.ReadInvite(req, tx)
			if err == nil {
				_ = session.Respond(200, "OK", nil)
			}
		})
		go func() { _ = server.ServeUDP(serverConn) }()
		defer time.Sleep(time.Minute) // Respond gives up after 32 seconds

		invite := strings.Join([]string{
			"INVITE sip:bob@10.0.0.1 SIP/2.0",
			"Via: SIP/2.0/UDP 10.0.0.2:5060;branch=z9hG4bK1",
			"From: <sip:alice@10.0.0.2>;tag=1",
			"To: <sip:bob@10.0.0.1>",
			"Call-ID: 1",
			"CSeq: 1 INVITE",
			"Contact: <sip:alice@10.0.0.2>",
			"Max-Forwards: 70",
			"Content-Length: 0",
		}, "\r\n") + "\r\n\r\n"
		_, err = caller.WriteTo([]byte(invite), serverConn.LocalAddr())
		require.NoError(t, err)

		var last time.Time
		var intervals []time.Duration
		buf := make([]byte, 65535)
		for range 5 {
			require.NoError(t, caller.SetReadDeadline(time.Now().Add(time.Minute)))
			n, _, err := caller.ReadFrom(buf)
			require.NoError(t, err)
			require.Contains(t, string(buf[:n]), "SIP/2.0 200 OK")
			if !last.IsZero() {
				intervals = append(intervals, time.Since(last))
			}
			last = time.Now()
		}
		require.Equal(t, []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second}, intervals)
	})
}

func dialogUA(t *testing.T) *sipgo.DialogUA {
	t.Helper()
	ua, err := sipgo.NewUA()
	require.NoError(t, err)
	t.Cleanup(func() { ua.Close() })
	client, err := sipgo.NewClient(ua, sipgo.WithClientHostname("127.0.0.1"))
	require.NoError(t, err)
	return &sipgo.DialogUA{Client: client, ContactHDR: sip.ContactHeader{Address: sip.Uri{Scheme: "sip", User: "alice", Host: "127.0.0.1", Port: 5060}}}
}

func phoneURI(phone net.PacketConn) sip.Uri {
	var uri sip.Uri
	if err := sip.ParseUri(fmt.Sprintf("sip:bob@%s", phone.LocalAddr()), &uri); err != nil {
		panic(err)
	}
	return uri
}
