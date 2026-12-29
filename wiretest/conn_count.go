package wiretest

import (
	"net"
	"net/netip"
)

// ActiveConnections returns the number of accepted live TCP streams on n
// touching any address in addrs, without closing, resetting, or mutating any
// stream or network state. With no addresses, it returns the total number of
// accepted live TCP streams across all hosts on n (matching
// [Net.InFlightPackets] and [Net.HeldPackets]).
//
// Address selectors match [Net.CloseConnections]: pass a [*net.TCPAddr],
// [*net.UDPAddr], or host:port [net.Addr] to match one ip:port, or port 0 or
// [*net.IPAddr] to match all ports on that virtual IP. Each stream is counted
// at most once even when multiple selectors match or when both endpoints match
// (such as loopback or same-host self-connections).
//
// Unaccepted pending dials and streams claimed by [StreamListener.Accept] that
// have not finished accept finalization (including an active [Net.SetOnAccept]
// or [StreamListener.SetOnAccept] hook) are not counted. A stream remains
// counted after a half-close or single-side close until both endpoints have
// closed (matching [Net.CloseConnections]). Unlike [StreamStats], which records
// cumulative counters such as Accepted and Dialed, ActiveConnections reports
// the current count of live accepted streams.
//
// ActiveConnections returns 0 when n is closed, and panics if any address is
// nil or invalid, even when n is already closed.
func (n *Net) ActiveConnections(addrs ...net.Addr) int {
	var sels []netip.AddrPort
	if len(addrs) > 0 {
		sels = mustAddrSelectors("ActiveConnections", addrs)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return 0
	}

	count := 0
	for _, st := range n.streams {
		if !st.accepted {
			continue
		}
		if len(sels) == 0 || matchesAnySelector(sels, st.srvAP) || matchesAnySelector(sels, st.cliAP) {
			count++
		}
	}
	return count
}
