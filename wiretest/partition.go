package wiretest

import (
	"fmt"
	"net"
	"net/netip"
)

// PartitionHalves adds symmetric directed [Net.SetPartition] rules blocking all
// UDP and TCP traffic between every address in a and every address in b,
// leaving traffic within each group allowed. Pass a [*net.UDPAddr],
// [*net.TCPAddr], or host:port [net.Addr] to match one ip:port, or port 0 or
// [*net.IPAddr] to match all ports on that virtual IP. Because rules apply
// pairwise to both source and destination selectors, TCP peers that dial from
// ephemeral ports (for example via [Net.Dialer]) should pass host-wide
// selectors such as [Dialer.Addr], [*net.IPAddr], or port 0 rather than
// listener ip:port addresses.
//
// Rules are additive: unrelated partitions, [Net.Hold] rules, and
// [Net.RefuseDials] rules remain active. Rules are cleared by [Net.Heal] and
// [Net.HealAll], and individual directed links can be toggled with
// [Net.SetPartition].
//
// PartitionHalves panics without modifying rules if either group is empty, if
// any address is nil or invalid, or if any two selectors across a and b
// overlap. Valid calls on a closed [Net] are no-ops.
func (n *Net) PartitionHalves(a, b []net.Addr) {
	if len(a) == 0 || len(b) == 0 {
		panic("wiretest: PartitionHalves requires non-empty groups")
	}
	allAddrs := make([]net.Addr, 0, len(a)+len(b))
	allAddrs = append(allAddrs, a...)
	allAddrs = append(allAddrs, b...)
	allSels := mustAddrSelectors("PartitionHalves", allAddrs)
	validateDisjointSelectors("PartitionHalves", allAddrs, allSels)
	n.applyPartitions(crossGroupLinks(allSels[:len(a)], allSels[len(a):]))
}

// PartitionBridge adds symmetric directed [Net.SetPartition] rules blocking all
// UDP and TCP traffic between every address in a and every address in b while
// leaving bridge able to communicate with both groups. Pass a [*net.UDPAddr],
// [*net.TCPAddr], or host:port [net.Addr] to match one ip:port, or port 0 or
// [*net.IPAddr] to match all ports on that virtual IP. Because rules apply
// pairwise to both source and destination selectors, TCP peers that dial from
// ephemeral ports (for example via [Net.Dialer]) should pass host-wide
// selectors such as [Dialer.Addr], [*net.IPAddr], or port 0 rather than
// listener ip:port addresses.
//
// Rules are additive: unrelated partitions, [Net.Hold] rules, and
// [Net.RefuseDials] rules remain active. Rules are cleared by [Net.Heal] and
// [Net.HealAll], and individual directed links can be toggled with
// [Net.SetPartition].
//
// PartitionBridge panics without modifying rules if bridge is nil or invalid,
// if either group is empty, if any address in a or b is nil or invalid, or if
// any two selectors across {bridge} ∪ a ∪ b overlap. Valid calls on a closed
// [Net] are no-ops.
func (n *Net) PartitionBridge(bridge net.Addr, a, b []net.Addr) {
	bridgeSel := mustAddrSelector("PartitionBridge", bridge)
	if len(a) == 0 || len(b) == 0 {
		panic("wiretest: PartitionBridge requires non-empty groups")
	}
	allAddrs := make([]net.Addr, 0, 1+len(a)+len(b))
	allAddrs = append(allAddrs, bridge)
	allAddrs = append(allAddrs, a...)
	allAddrs = append(allAddrs, b...)
	allSels := make([]netip.AddrPort, len(allAddrs))
	allSels[0] = bridgeSel
	for i, addr := range allAddrs[1:] {
		allSels[1+i] = mustAddrSelector("PartitionBridge", addr)
	}
	validateDisjointSelectors("PartitionBridge", allAddrs, allSels)
	n.applyPartitions(crossGroupLinks(allSels[1:1+len(a)], allSels[1+len(a):]))
}

// PartitionMajoritiesRing adds symmetric directed [Net.SetPartition] rules
// forming a ring topology across nodes in which every node can reach at least a
// majority (n/2 + 1, including itself) and every node sees a distinct reachable
// set. Pass a [*net.UDPAddr], [*net.TCPAddr], or host:port [net.Addr] to match
// one ip:port, or port 0 or [*net.IPAddr] to match all ports on that virtual
// IP. Because rules apply pairwise to both source and destination selectors,
// TCP peers that dial from ephemeral ports (for example via [Net.Dialer])
// should pass host-wide selectors such as [Dialer.Addr], [*net.IPAddr], or
// port 0 rather than listener ip:port addresses.
//
// For n % 4 == 3 (including n = 3), the handshaking lemma forbids an
// (n/2)-regular graph on n vertices, so nodes[n/2] reaches n/2 + 2 nodes
// (including itself) while every other node reaches n/2 + 1. For all other
// n >= 4, every node reaches strictly n/2 + 1 nodes (including itself).
//
// Rules are additive: unrelated partitions, [Net.Hold] rules, and
// [Net.RefuseDials] rules remain active. Rules are cleared by [Net.Heal] and
// [Net.HealAll], and individual directed links can be toggled with
// [Net.SetPartition].
//
// PartitionMajoritiesRing panics without modifying rules if fewer than 3 nodes
// are provided, if any address is nil or invalid, or if any two selectors
// overlap. Valid calls on a closed [Net] are no-ops.
func (n *Net) PartitionMajoritiesRing(nodes ...net.Addr) {
	if len(nodes) < 3 {
		panic(fmt.Sprintf("wiretest: PartitionMajoritiesRing requires at least 3 nodes, got %d", len(nodes)))
	}
	sels := mustAddrSelectors("PartitionMajoritiesRing", nodes)
	validateDisjointSelectors("PartitionMajoritiesRing", nodes, sels)
	n.applyPartitions(majoritiesRingLinks(sels))
}

func validateDisjointSelectors(method string, addrs []net.Addr, sels []netip.AddrPort) {
	for i := range sels {
		for j := i + 1; j < len(sels); j++ {
			if selectorCovers(sels[i], sels[j]) || selectorCovers(sels[j], sels[i]) {
				panic(fmt.Sprintf("wiretest: %s has overlapping addresses %v and %v", method, addrs[i], addrs[j]))
			}
		}
	}
}

func crossGroupLinks(a, b []netip.AddrPort) []linkKey {
	links := make([]linkKey, 0, 2*len(a)*len(b))
	for _, x := range a {
		for _, y := range b {
			links = append(links,
				linkKey{from: x, to: y},
				linkKey{from: y, to: x},
			)
		}
	}
	return links
}

func majoritiesRingLinks(sels []netip.AddrPort) []linkKey {
	n := len(sels)
	k := n / 2
	r := k / 2
	allow := make([][]bool, n)
	for i := range allow {
		allow[i] = make([]bool, n)
	}
	connect := func(i, j int) {
		allow[i][j] = true
		allow[j][i] = true
	}
	for i := range n {
		for d := 1; d <= r; d++ {
			connect(i, (i+d)%n)
		}
	}
	if k%2 == 1 {
		if n%2 == 0 {
			for i := range k {
				connect(i, (i+k)%n)
			}
		} else {
			for j := range k {
				connect(j, j+k)
			}
			connect(2*k, k)
		}
	}
	var links []linkKey
	for i := range n {
		for j := i + 1; j < n; j++ {
			if !allow[i][j] {
				links = append(links,
					linkKey{from: sels[i], to: sels[j]},
					linkKey{from: sels[j], to: sels[i]},
				)
			}
		}
	}
	return links
}

func (n *Net) applyPartitions(links []linkKey) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	for _, lk := range links {
		n.partitions[lk] = true
	}
	n.syncActiveStreamsLocked()
	n.mu.Unlock()
}
