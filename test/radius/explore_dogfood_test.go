package radius_test

import (
	"context"
	"errors"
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

const (
	pinnedRADIUSTwoDropPlan     = "udp:10.0.0.10->10.0.1.1:1812@1=drop,udp:10.0.0.10->10.0.1.2:1812@1=drop"
	pinnedRADIUSCorruptAuthPlan = "udp:10.0.1.1:1812->10.0.0.10@1=corrupt:4:0xff"
	pinnedRADIUSDupPlan         = "udp:10.0.1.1:1812->10.0.0.10@1=dup:2ms"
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

			req := radius.New(radius.CodeAccessRequest, []byte(testSecret))
			if err := rfc2865.UserName_SetString(req, testUser); err != nil {
				x.Fatalf("set User-Name: %v", err)
			}
			if err := rfc2865.UserPassword_SetString(req, testPass); err != nil {
				x.Fatalf("set User-Password: %v", err)
			}

			resp, source, sawBadAuth, err := radiusDogfoodExchangeWithFailover(
				x.Context(),
				cliHost.DialContext,
				req,
				primaryConn.LocalAddr().String(),
				backupConn.LocalAddr().String(),
				primaryAttempts,
				backupAttempts,
			)
			if err != nil {
				x.Fatalf("RADIUS failover failed (primary=%d backup=%d): %v", primaryAttempts, backupAttempts, err)
			}
			if resp.Code != radius.CodeAccessAccept {
				x.Fatalf("RADIUS response code = %v, want Access-Accept", resp.Code)
			}
			gotMsg, err := rfc2865.ReplyMessage_LookupString(resp)
			if err != nil {
				x.Fatalf("lookup Reply-Message: %v", err)
			}
			wantMsg := "from-" + source
			if gotMsg != wantMsg {
				x.Fatalf("Reply-Message = %q, want %q", gotMsg, wantMsg)
			}

			rejectedBadAuth.ReachIf(sawBadAuth)
			survivedDup.ReachIf(vnet.PacketStats().Duplicated > 0)
			if source == "primary" {
				retriedPrimary.ReachIf(x.InjectedFaults() > 0)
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
		assert.Equal(t, pinnedRADIUSTwoDropPlan, f.Plan.String())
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

		// Duplicate reply must be handled cleanly without corrupting the response.
		repDup := explore.Replay(t, pinnedRADIUSDupPlan, runScenario(2, 1))
		assert.True(t, repDup.Replay)
		assert.Equal(t, 1, repDup.Runs)
		assert.Greater(t, repDup.Sometimes["survived-duplicate-packet"].TrueCount, 0)
	})

	t.Run("PassesWithRetryAndFailover", func(t *testing.T) {
		rep := explore.Run(t, runScenario(1, 2), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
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

func radiusDogfoodExchangeWithFailover(
	ctx context.Context,
	dial explore.DialFunc,
	req *radius.Packet,
	primaryAddr string,
	backupAddr string,
	primaryAttempts int,
	backupAttempts int,
) (resp *radius.Packet, source string, sawBadAuth bool, err error) {
	reqWire, err := req.Encode()
	if err != nil {
		return nil, "", false, err
	}

	targets := []struct {
		name     string
		addr     string
		attempts int
	}{
		{name: "primary", addr: primaryAddr, attempts: primaryAttempts},
		{name: "backup", addr: backupAddr, attempts: backupAttempts},
	}

	var lastErr error
	for _, tgt := range targets {
		for range tgt.attempts {
			r, badAuth, exErr := radiusDogfoodExchangeOnce(ctx, dial, tgt.addr, reqWire, req.Secret)
			if badAuth {
				sawBadAuth = true
			}
			if exErr == nil {
				return r, tgt.name, sawBadAuth, nil
			}
			lastErr = exErr
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no RADIUS servers attempted")
	}
	return nil, "", sawBadAuth, lastErr
}

func radiusDogfoodExchangeOnce(
	ctx context.Context,
	dial explore.DialFunc,
	addr string,
	reqWire []byte,
	secret []byte,
) (resp *radius.Packet, sawBadAuth bool, err error) {
	qCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()

	conn, err := dial(qCtx, "udp", addr)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.Write(reqWire); err != nil {
		return nil, false, err
	}
	_ = conn.SetReadDeadline(time.Now().Add(40 * time.Millisecond))

	var buf [radius.MaxPacketLength]byte
	n, rerr := conn.Read(buf[:])
	if rerr != nil {
		return nil, false, rerr
	}
	if !radius.IsAuthenticResponse(buf[:n], reqWire, secret) {
		return nil, true, &radius.NonAuthenticResponseError{}
	}
	pkt, perr := radius.Parse(buf[:n], secret)
	if perr != nil {
		return nil, true, perr
	}
	return pkt, false, nil
}
