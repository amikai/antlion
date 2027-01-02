package ice_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/pion/ice/v5"
	"github.com/pion/stun/v5"
)

func gatherAndCollect(t *testing.T, a *ice.Agent) []ice.Candidate {
	t.Helper()
	done := make(chan struct{})
	var cands []ice.Candidate
	if err := a.OnCandidate(func(c ice.Candidate) {
		if c == nil {
			close(done)
			return
		}
		cands = append(cands, c)
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.Gather(ice.WithNetworkTypes([]ice.NetworkType{ice.NetworkTypeUDP4})); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("gather timeout")
	}
	return cands
}

func isBindingSuccess(pkt []byte) bool {
	if !stun.IsMessage(pkt) {
		return false
	}
	m := &stun.Message{Raw: append([]byte(nil), pkt...)}
	if err := m.Decode(); err != nil {
		return false
	}
	return m.Type == stun.BindingSuccess
}

func isUseCandidateRequest(pkt []byte) bool {
	if !stun.IsMessage(pkt) {
		return false
	}
	m := &stun.Message{Raw: append([]byte(nil), pkt...)}
	if err := m.Decode(); err != nil {
		return false
	}
	return m.Type == stun.BindingRequest && m.Contains(stun.AttrUseCandidate)
}

func findCandidateByIP(t *testing.T, cands []ice.Candidate, ip string) ice.Candidate {
	t.Helper()
	for _, c := range cands {
		if c.Address() == ip {
			return c
		}
	}
	t.Fatalf("no candidate gathered for IP %s (got %d candidates)", ip, len(cands))
	return nil
}

// draft-thatcher-ice-renomination-01 requires "last nomination wins" so both
// agents converge on the most recently nominated candidate pair.
//
// In pion/ice v5.0.0-rc.12, controlledSelector.shouldAcceptNomination advances
// lastNomination immediately, and HandleBindingRequest sets
// nominateOnBindingSuccess without recording the nomination value when the
// target pair is not yet Succeeded. When the triggered check later succeeds,
// HandleSuccessResponse silently discards the nomination if the new pair has
// lower priority than the previously selected pair, leaving controlling on P2
// and controlled permanently stuck on P1 even after the network heals.
func TestPionICERenominationSplitBrain(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in pion/ice v5.0.0-rc.12 (https://github.com/pion/ice/issues/1095): renomination to a lower-priority unsucceeded pair causes permanent selected-pair split-brain even after healing")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	ctrlHost := vnet.NewHost("10.0.0.1")
	peerHost := vnet.NewHost("10.0.0.2", "10.0.0.3")
	peerP2IP := netip.MustParseAddr("10.0.0.3")

	// Drop STUN BindingSuccess responses from ctrl -> peer on P2 (10.0.0.3)
	// so peer's triggered check for P2 stays unsucceeded when renomination arrives.
	var dropP2Success atomic.Bool
	var dropped atomic.Int32
	dropP2Success.Store(true)
	removeHook := vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		if dropP2Success.Load() && info.To.Addr() == peerP2IP && isBindingSuccess(info.Data) {
			dropped.Add(1)
			return wiretest.PacketAction{}.Drop()
		}
		return wiretest.PacketAction{}
	})
	defer removeHook()

	ctrl, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(ctrlHost, "10.0.0.1")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithCheckInterval(50*time.Millisecond),
		ice.WithRenomination(ice.DefaultNominationValueGenerator()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctrl.Close() })

	peer, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(peerHost, "10.0.0.2", "10.0.0.3")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithCheckInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	ctrlCands := gatherAndCollect(t, ctrl)
	peerCands := gatherAndCollect(t, peer)
	peerP1 := findCandidateByIP(t, peerCands, "10.0.0.2")
	peerP2 := findCandidateByIP(t, peerCands, "10.0.0.3")

	ctrlUfrag, ctrlPwd, err := ctrl.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}
	peerUfrag, peerPwd, err := peer.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}

	for _, c := range ctrlCands {
		if err := peer.AddRemoteCandidate(c); err != nil {
			t.Fatal(err)
		}
	}
	// Give ctrl only P1 initially so both agents establish P1 first.
	if err := ctrl.AddRemoteCandidate(peerP1); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctrlDone := make(chan error, 1)
	peerDone := make(chan error, 1)
	go func() {
		_, err := ctrl.Dial(ctx, peerUfrag, peerPwd)
		ctrlDone <- err
	}()
	go func() {
		_, err := peer.Accept(ctx, ctrlUfrag, ctrlPwd)
		peerDone <- err
	}()
	if err := <-ctrlDone; err != nil {
		t.Fatalf("ctrl dial: %v", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatalf("peer accept: %v", err)
	}

	p1Ctrl, err := ctrl.GetSelectedCandidatePair()
	if err != nil || p1Ctrl == nil {
		t.Fatalf("ctrl selected pair: %v %v", p1Ctrl, err)
	}
	p1Peer, err := peer.GetSelectedCandidatePair()
	if err != nil || p1Peer == nil {
		t.Fatalf("peer selected pair: %v %v", p1Peer, err)
	}
	t.Logf("initial P1 ctrl=(%s:%d -> %s:%d) peer=(%s:%d -> %s:%d)",
		p1Ctrl.Local.Address(), p1Ctrl.Local.Port(), p1Ctrl.Remote.Address(), p1Ctrl.Remote.Port(),
		p1Peer.Local.Address(), p1Peer.Local.Port(), p1Peer.Remote.Address(), p1Peer.Remote.Port())

	// Add P2 as a lower-priority srflx remote candidate on ctrl.
	altRemote, err := ice.NewCandidateServerReflexive(&ice.CandidateServerReflexiveConfig{
		Network:   "udp",
		Address:   peerP2.Address(),
		Port:      peerP2.Port(),
		Component: ice.ComponentRTP,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ctrl.AddRemoteCandidate(altRemote); err != nil {
		t.Fatal(err)
	}

	pairReady := func() bool {
		cands, err := ctrl.GetRemoteCandidates()
		if err != nil {
			return false
		}
		for _, c := range cands {
			if c.Address() == peerP2.Address() && c.Port() == peerP2.Port() {
				return true
			}
		}
		return false
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !pairReady() {
		time.Sleep(10 * time.Millisecond)
	}
	if !pairReady() {
		t.Fatal("altRemote was not registered on ctrl")
	}

	// Wait until wiretest drops at least one BindingSuccess from ctrl -> peer on P2.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if dropped.Load() > 0 {
			break
		}
		_ = ctrl.RenominateCandidate(p1Ctrl.Local, altRemote)
		time.Sleep(80 * time.Millisecond)
	}
	if dropped.Load() == 0 {
		t.Fatal("wiretest never dropped a BindingSuccess from ctrl->peer on P2")
	}

	// Renominate P2 while peer's P2 state is still not Succeeded.
	if err := ctrl.RenominateCandidate(p1Ctrl.Local, altRemote); err != nil {
		t.Fatal(err)
	}

	ctrlSwitched := false
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		sel, err := ctrl.GetSelectedCandidatePair()
		if err != nil {
			t.Fatal(err)
		}
		if sel != nil && sel.Remote.Address() == peerP2.Address() {
			ctrlSwitched = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ctrlSwitched {
		t.Fatal("controlling agent did not switch to P2 after renomination")
	}

	// Heal P2 completely and wait for convergence.
	dropP2Success.Store(false)
	time.Sleep(1 * time.Second)

	finalCtrl, err := ctrl.GetSelectedCandidatePair()
	if err != nil || finalCtrl == nil {
		t.Fatalf("final ctrl pair: %v %v", finalCtrl, err)
	}
	finalPeer, err := peer.GetSelectedCandidatePair()
	if err != nil || finalPeer == nil {
		t.Fatalf("final peer pair: %v %v", finalPeer, err)
	}
	t.Logf("final ctrl remote=%s:%d (local=%s:%d)",
		finalCtrl.Remote.Address(), finalCtrl.Remote.Port(),
		finalCtrl.Local.Address(), finalCtrl.Local.Port())
	t.Logf("final peer remote=%s:%d (local=%s:%d)",
		finalPeer.Remote.Address(), finalPeer.Remote.Port(),
		finalPeer.Local.Address(), finalPeer.Local.Port())

	if finalPeer.Local.Address() != peerP2.Address() {
		t.Fatalf("SPLIT-BRAIN: controlling switched to P2 (%s:%d), but controlled stayed on P1 (%s:%d) even after network healed",
			finalCtrl.Remote.Address(), finalCtrl.Remote.Port(),
			finalPeer.Local.Address(), finalPeer.Local.Port())
	}
}

// RFC 8445 §7.2.5.2.3 requires a binding request that exhausts retransmissions
// to mark the candidate pair Failed so the agent can proceed with remaining
// valid pairs.
//
// In pion/ice v5.0.0-rc.12, controllingSelector.ContactCandidates retries
// s.nominatedPair unconditionally without checking consentRevoked or
// CandidatePairStateFailed, and nominatePair never increments
// bindingRequestCount or clears s.nominatedPair after maxBindingRequests.
// Blackholing P1 right when USE-CANDIDATE is sent causes ctrl.Dial to fail
// even though lower-priority P2 is healthy and in CandidatePairStateSucceeded.
func TestPionICENominatedPairNoFallback(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in pion/ice v5.0.0-rc.12 (https://github.com/pion/ice/issues/1096): controllingSelector never falls back from an unresponsive or failed nominatedPair despite a healthy alternate pair")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	ctrlHost := vnet.NewHost("10.0.0.1")
	peerHost := vnet.NewHost("10.0.0.2", "10.0.0.3")
	ctrlIP := netip.MustParseAddr("10.0.0.1")
	peerP1IP := netip.MustParseAddr("10.0.0.2")
	ctrlIPAddr := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
	peerP1IPAddr := &net.IPAddr{IP: net.ParseIP("10.0.0.2")}

	// Forward P1 normally until USE-CANDIDATE is sent, then partition P1 in both
	// directions while P2 (10.0.0.3) stays completely healthy.
	var tripped atomic.Bool
	removeHook := vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		if info.From.Addr() == ctrlIP && info.To.Addr() == peerP1IP && isUseCandidateRequest(info.Data) {
			if tripped.CompareAndSwap(false, true) {
				vnet.SetPartition(ctrlIPAddr, peerP1IPAddr, true)
				vnet.SetPartition(peerP1IPAddr, ctrlIPAddr, true)
			}
			return wiretest.PacketAction{}.Drop()
		}
		return wiretest.PacketAction{}
	})
	defer removeHook()

	ctrl, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(ctrlHost, "10.0.0.1")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithCheckInterval(50*time.Millisecond),
		ice.WithDisconnectedTimeout(500*time.Millisecond),
		ice.WithFailedTimeout(500*time.Millisecond),
		ice.WithMaxBindingRequests(3),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctrl.Close() })

	peer, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(peerHost, "10.0.0.2", "10.0.0.3")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithCheckInterval(50*time.Millisecond),
		ice.WithDisconnectedTimeout(500*time.Millisecond),
		ice.WithFailedTimeout(500*time.Millisecond),
		ice.WithMaxBindingRequests(3),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	stateCh := make(chan ice.ConnectionState, 16)
	if err := ctrl.OnConnectionStateChange(func(s ice.ConnectionState) {
		stateCh <- s
	}); err != nil {
		t.Fatal(err)
	}

	ctrlCands := gatherAndCollect(t, ctrl)
	peerCands := gatherAndCollect(t, peer)
	peerP1 := findCandidateByIP(t, peerCands, "10.0.0.2")
	peerP2 := findCandidateByIP(t, peerCands, "10.0.0.3")

	ctrlUfrag, ctrlPwd, err := ctrl.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}
	peerUfrag, peerPwd, err := peer.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}

	p2Remote, err := ice.NewCandidateServerReflexive(&ice.CandidateServerReflexiveConfig{
		Network:   "udp",
		Address:   peerP2.Address(),
		Port:      peerP2.Port(),
		Component: ice.ComponentRTP,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, c := range ctrlCands {
		if err := peer.AddRemoteCandidate(c); err != nil {
			t.Fatal(err)
		}
	}
	if err := ctrl.AddRemoteCandidate(peerP1); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.AddRemoteCandidate(p2Remote); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	go func() {
		_, _ = peer.Accept(ctx, ctrlUfrag, ctrlPwd)
	}()

	_, dialErr := ctrl.Dial(ctx, peerUfrag, peerPwd)

	var states []ice.ConnectionState
	for {
		select {
		case s := <-stateCh:
			states = append(states, s)
		default:
			goto doneStates
		}
	}
doneStates:
	t.Logf("p1 partitioned on USE-CANDIDATE: %v", tripped.Load())
	t.Logf("ctrl states: %v", states)
	for _, st := range ctrl.GetCandidatePairsStats() {
		t.Logf("pair local=%s remote=%s state=%s reqSent=%d respRecv=%d",
			st.LocalCandidateID, st.RemoteCandidateID, st.State, st.RequestsSent, st.ResponsesReceived)
	}
	if dialErr != nil {
		t.Fatalf("ctrl.Dial failed despite healthy P2 (%s:%d): %v",
			p2Remote.Address(), p2Remote.Port(), dialErr)
	}
}

// Go stdlib net.Conn.SetWriteDeadline and pion/ice's exported
// Conn.SetWriteDeadline contract require Write calls after the deadline to fail
// with an error wrapping os.ErrDeadlineExceeded.
//
// In pion/ice v5.0.0-rc.12, candidateBase.writeTo only propagates
// io.ErrClosedPipe and logs and swallows all other write errors including
// os.ErrDeadlineExceeded, causing Conn.Write to drop the packet and return
// (0, nil).
func TestPionICEWriteDeadlineSwallowed(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in pion/ice v5.0.0-rc.12 (https://github.com/pion/ice/issues/1097): candidateBase.writeTo swallows os.ErrDeadlineExceeded so Conn.Write returns (0, nil)")
	}

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	aHost := vnet.NewHost("10.0.0.1")
	bHost := vnet.NewHost("10.0.0.2")

	a, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(aHost, "10.0.0.1")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })

	b, err := ice.NewAgent(
		ice.WithNet(newWiretestNet(bHost, "10.0.0.2")),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })

	aCands := gatherAndCollect(t, a)
	bCands := gatherAndCollect(t, b)
	aUfrag, aPwd, err := a.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}
	bUfrag, bPwd, err := b.GetLocalUserCredentials()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range aCands {
		if err := b.AddRemoteCandidate(c); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range bCands {
		if err := a.AddRemoteCandidate(c); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connACh := make(chan *ice.Conn, 1)
	connBCh := make(chan *ice.Conn, 1)
	errCh := make(chan error, 2)
	go func() {
		c, err := a.Dial(ctx, bUfrag, bPwd)
		if err != nil {
			errCh <- err
			return
		}
		connACh <- c
	}()
	go func() {
		c, err := b.Accept(ctx, aUfrag, aPwd)
		if err != nil {
			errCh <- err
			return
		}
		connBCh <- c
	}()

	var connA, connB *ice.Conn
	for connA == nil || connB == nil {
		select {
		case err := <-errCh:
			t.Fatal(err)
		case connA = <-connACh:
		case connB = <-connBCh:
		}
	}

	if err := connA.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline returned error: %v", err)
	}

	n, writeErr := connA.Write([]byte("should-timeout"))

	_ = connB.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	buf := make([]byte, 64)
	rn, readErr := connB.Read(buf)

	t.Logf("Write returned: n=%d err=%v", n, writeErr)
	t.Logf("Peer Read returned: n=%d err=%v", rn, readErr)

	if writeErr == nil {
		t.Fatalf("Conn.Write returned (%d, nil) after expired SetWriteDeadline; peer read (%d, %v)", n, rn, readErr)
	}
	if !errors.Is(writeErr, os.ErrDeadlineExceeded) {
		t.Fatalf("expected os.ErrDeadlineExceeded, got %v", writeErr)
	}
}
