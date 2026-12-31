package wiretest

import (
	"net"
	"net/netip"
)

// ActiveConnections returns the number of accepted live TCP streams on n
// touching any address in addrs (or all accepted live TCP streams when addrs
// is empty).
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
	for _, st := range n.sortedStreamsLocked() {
		if !st.accepted || st.cliCrashed || st.srvCrashed {
			continue
		}
		if len(sels) == 0 || matchesAnySelector(sels, st.srvAP) || matchesAnySelector(sels, st.cliAP) {
			count++
		}
	}
	return count
}
