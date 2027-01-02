package radius_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"layeh.com/radius"
	"layeh.com/radius/rfc2865"

	"github.com/amikai/antlion/radiustest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedRADIUSTwoDropPlan = explore.MustPlan(
		explore.Step{Site: "udp:10.0.0.10->10.0.1.1:1812", At: 1, Action: "drop"},
		explore.Step{Site: "udp:10.0.0.10->10.0.1.2:1812", At: 1, Action: "drop"},
	)
	pinnedRADIUSCorruptAuthPlan = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:1812->10.0.0.10", At: 1, Action: "corrupt:4:0xff"})
	pinnedRADIUSDupPlan         = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:1812->10.0.0.10", At: 1, Action: "dup:2ms"})
)

func TestExploreDogfoodRadiusFailover(t *testing.T) {
	// NOTE: layeh.com/radius.Client embeds a concrete net.Dialer struct rather than
	// a DialContext callback, so we use radius.Packet.Encode, radius.IsAuthenticResponse,
	// and radius.Parse directly over a wiretest.Net UDP socket with matching retry logic.
	runScenario := func(primaryAttempts, backupAttempts int) func(x *explore.T) {
		return func(x *explore.T) {
			retriedPrimary := x.Goal("succeeded-on-primary-after-fault")
			failedOver := x.Goal("failed-over-to-backup")
			rejectedBadAuth := x.Goal("rejected-corrupt-authenticator")
			survivedDup := x.Goal("survived-duplicate-packet")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			startServer := func(addr, replyMsg string) *wiretest.PacketEndpoint {
				conn := vnet.MustListenPacket("udp", addr)
				srv := radiustest.NewUnstartedServer(x)
				srv.Secret = testSecret
				srv.PacketConn = conn
				srv.SetUser(testUser, testPass, radiustest.StringAttr(radiustest.AttrReplyMessage, replyMsg))
				srv.Start()
				return conn
			}

			primaryConn := startServer("10.0.1.1:1812", "from-primary")
			backupConn := startServer("10.0.1.2:1812", "from-backup")

			cliHost := vnet.NewHost("10.0.0.10")

			x.HookPackets(vnet,
				explore.WithPacketServers(primaryConn.LocalAddr(), backupConn.LocalAddr()),
				explore.WithPacketFaults(
					explore.PacketDrop(),
					// Byte 4 is inside the 16-byte Authenticator field, forcing
					// IsAuthenticResponse to reject the packet.
					explore.PacketCorrupt(4, 0xff),
					explore.PacketDuplicate(2*time.Millisecond),
				),
			)

			newReq := func(id byte) *radius.Packet {
				req := radius.New(radius.CodeAccessRequest, []byte(testSecret))
				req.Identifier = id
				if err := rfc2865.UserName_SetString(req, testUser); err != nil {
					x.Fatalf("set User-Name: %v", err)
				}
				if err := rfc2865.UserPassword_SetString(req, testPass); err != nil {
					x.Fatalf("set User-Password: %v", err)
				}
				return req
			}

			res, err := radiusDogfoodExchangePairWithFailover(
				x.Context(),
				cliHost.DialContext,
				newReq(1),
				newReq(2),
				primaryConn.LocalAddr().String(),
				backupConn.LocalAddr().String(),
				primaryAttempts,
				backupAttempts,
			)
			if err != nil {
				x.Fatalf("RADIUS failover failed (primary=%d backup=%d): %v", primaryAttempts, backupAttempts, err)
			}
			for i, resp := range []*radius.Packet{res.first, res.second} {
				if resp.Code != radius.CodeAccessAccept {
					x.Fatalf("RADIUS response %d code = %v, want Access-Accept", i+1, resp.Code)
				}
				gotMsg, err := rfc2865.ReplyMessage_LookupString(resp)
				if err != nil {
					x.Fatalf("lookup Reply-Message %d: %v", i+1, err)
				}
				wantMsg := "from-" + res.source
				if gotMsg != wantMsg {
					x.Fatalf("Reply-Message %d = %q, want %q", i+1, gotMsg, wantMsg)
				}
			}

			rejectedBadAuth.ReachIf(res.sawBadAuth)
			survivedDup.ReachIf(res.sawStaleDup && vnet.PacketStats().Duplicated > 0 && vnet.InFlightPackets() == 0)
			if res.source == "primary" {
				retriedPrimary.ReachIf(res.sawPrimaryRetry || res.sawStaleDup)
				return
			}
			failedOver.Reach()
		}
	}

	t.Run("FindsMinimalTwoFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(1, 1), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 2, f.Plan.Len())
		assert.True(t, f.Plan.Equal(pinnedRADIUSTwoDropPlan), "got plan %s, want %s", f.Plan, pinnedRADIUSTwoDropPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Single attempt per server fails on the pinned 2-drop plan.
		_, err := explore.Check(t, runScenario(1, 1), explore.WithReplay(pinnedRADIUSTwoDropPlan))
		require.Error(t, err)

		// Adding one retry on backup recovers after primary drops.
		repFailover := explore.Replay(t, pinnedRADIUSTwoDropPlan, runScenario(1, 2))
		assert.True(t, repFailover.Replay)
		assert.Equal(t, 1, repFailover.Runs)
		assert.Greater(t, repFailover.Sometimes["failed-over-to-backup"].TrueCount, 0)

		// Single attempt with no backup fails when the Response Authenticator is corrupted.
		_, err = explore.Check(t, runScenario(1, 0), explore.WithReplay(pinnedRADIUSCorruptAuthPlan))
		require.Error(t, err)

		// Corrupt Response Authenticator must be rejected and recovered via retry/failover.
		repCorrupt := explore.Replay(t, pinnedRADIUSCorruptAuthPlan, runScenario(2, 1))
		assert.True(t, repCorrupt.Replay)
		assert.Equal(t, 1, repCorrupt.Runs)
		assert.Greater(t, repCorrupt.Sometimes["rejected-corrupt-authenticator"].TrueCount, 0)

		// Delayed duplicate of reply #1 lands before request #2; the client must
		// discard the stale Identifier and match reply #2.
		repDup := explore.Replay(t, pinnedRADIUSDupPlan, runScenario(2, 1))
		assert.True(t, repDup.Replay)
		assert.Equal(t, 1, repDup.Runs)
		assert.Greater(t, repDup.Sometimes["survived-duplicate-packet"].TrueCount, 0)
	})

	t.Run("PassesWithRetryAndFailover", func(t *testing.T) {
		rep := explore.Run(t, runScenario(2, 2), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		for _, goal := range []string{
			"succeeded-on-primary-after-fault",
			"failed-over-to-backup",
			"rejected-corrupt-authenticator",
			"survived-duplicate-packet",
		} {
			assert.Greater(t, rep.Sometimes[goal].TrueCount, 0, "goal %q was never reached", goal)
		}
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

type radiusPairResult struct {
	first           *radius.Packet
	second          *radius.Packet
	source          string
	sawBadAuth      bool
	sawStaleDup     bool
	sawPrimaryRetry bool
}

func radiusDogfoodExchangePairWithFailover(
	ctx context.Context,
	dial explore.DialFunc,
	req1 *radius.Packet,
	req2 *radius.Packet,
	primaryAddr string,
	backupAddr string,
	primaryAttempts int,
	backupAttempts int,
) (radiusPairResult, error) {
	wire1, err := req1.Encode()
	if err != nil {
		return radiusPairResult{}, err
	}
	wire2, err := req2.Encode()
	if err != nil {
		return radiusPairResult{}, err
	}

	targets := []struct {
		name     string
		addr     string
		attempts int
	}{
		{name: "primary", addr: primaryAddr, attempts: primaryAttempts},
		{name: "backup", addr: backupAddr, attempts: backupAttempts},
	}

	var out radiusPairResult
	var lastErr error
	for _, tgt := range targets {
		if tgt.attempts <= 0 {
			continue
		}
		conn, derr := dial(ctx, "udp", tgt.addr)
		if derr != nil {
			lastErr = derr
			continue
		}

		first, badAuth1, stale1, retried1, err1 := radiusDogfoodExchangeOnConn(conn, req1.Identifier, wire1, req1.Secret, tgt.attempts)
		if badAuth1 {
			out.sawBadAuth = true
		}
		if stale1 {
			out.sawStaleDup = true
		}
		if err1 != nil {
			_ = conn.Close()
			lastErr = err1
			continue
		}

		// Let any 2ms delayed duplicate of reply #1 arrive in the UDP receive
		// queue before issuing request #2 on the same socket.
		time.Sleep(3 * time.Millisecond)

		second, badAuth2, stale2, retried2, err2 := radiusDogfoodExchangeOnConn(conn, req2.Identifier, wire2, req2.Secret, tgt.attempts)
		_ = conn.Close()
		if badAuth2 {
			out.sawBadAuth = true
		}
		if stale2 {
			out.sawStaleDup = true
		}
		if err2 != nil {
			lastErr = err2
			continue
		}

		out.first = first
		out.second = second
		out.source = tgt.name
		if tgt.name == "primary" && (retried1 || retried2) {
			out.sawPrimaryRetry = true
		}
		return out, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no RADIUS servers attempted")
	}
	return out, lastErr
}

func radiusDogfoodExchangeOnConn(
	conn net.Conn,
	wantID byte,
	reqWire []byte,
	secret []byte,
	attempts int,
) (resp *radius.Packet, sawBadAuth, sawStaleDup, retried bool, err error) {
	var buf [radius.MaxPacketLength]byte
	var lastErr error
	for attempt := range attempts {
		if attempt > 0 {
			retried = true
		}
		if _, werr := conn.Write(reqWire); werr != nil {
			lastErr = werr
			continue
		}
		deadline := time.Now().Add(40 * time.Millisecond)
		_ = conn.SetReadDeadline(deadline)

		for {
			n, rerr := conn.Read(buf[:])
			if rerr != nil {
				lastErr = rerr
				break
			}
			// Discard stale replies whose RADIUS Identifier does not match the active request.
			if n >= 2 && buf[1] != wantID {
				sawStaleDup = true
				continue
			}
			if !radius.IsAuthenticResponse(buf[:n], reqWire, secret) {
				sawBadAuth = true
				lastErr = &radius.NonAuthenticResponseError{}
				break
			}
			pkt, perr := radius.Parse(buf[:n], secret)
			if perr != nil {
				sawBadAuth = true
				lastErr = perr
				break
			}
			return pkt, sawBadAuth, sawStaleDup, retried, nil
		}
	}
	return nil, sawBadAuth, sawStaleDup, retried, lastErr
}
