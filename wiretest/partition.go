package wiretest

import (
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/amikai/antlion/wiretest/internal/core"
)

// PartitionHalves adds symmetric directed [Net.SetPartition] rules blocking all
// UDP and TCP traffic between every address in a and every address in b,
// leaving traffic within each group allowed. Panics if either group is empty,
// any selector is nil, invalid, or an unspecified port-0 wildcard, or any two
// selectors overlap.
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
// traffic between a and b while leaving bridge able to reach both groups.
// Panics if either group is empty, any selector is nil, invalid, or an
// unspecified port-0 wildcard, or any two selectors (including bridge) overlap.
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
// forming a ring topology where every node reaches at least a majority. Panics
// if fewer than 3 nodes are provided, any selector is nil, invalid, or an
// unspecified port-0 wildcard, or any two selectors overlap.
func (n *Net) PartitionMajoritiesRing(nodes ...net.Addr) {
	if len(nodes) < 3 {
		panic(fmt.Sprintf("wiretest: PartitionMajoritiesRing requires at least 3 nodes, got %d", len(nodes)))
	}
	sels := mustAddrSelectors("PartitionMajoritiesRing", nodes)
	validateDisjointSelectors("PartitionMajoritiesRing", nodes, sels)
	n.applyPartitions(majoritiesRingLinks(sels))
}

func selectorsOverlap(a, b netip.AddrPort) bool {
	if a.Addr().Is4() != b.Addr().Is4() {
		return false
	}
	if a.Addr() != b.Addr() && !a.Addr().IsUnspecified() && !b.Addr().IsUnspecified() {
		return false
	}
	return a.Port() == b.Port() || a.Port() == 0 || b.Port() == 0
}

func validateDisjointSelectors(method string, addrs []net.Addr, sels []netip.AddrPort) {
	for i := range sels {
		if sels[i].Addr().IsUnspecified() && sels[i].Port() == 0 {
			panic(fmt.Sprintf("wiretest: %s received invalid address %v", method, addrs[i]))
		}
	}
	for i := range sels {
		for j := i + 1; j < len(sels); j++ {
			if selectorsOverlap(sels[i], sels[j]) {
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
		n.recordTraceLocked(TraceEvent{
			At:     time.Now(),
			Kind:   TracePartitionChanged,
			From:   lk.from,
			To:     lk.to,
			Reason: "partition",
		}, nil)
	}
	healResets := n.syncActiveStreamsLocked()
	core.NotifyChan(&n.partWake)
	n.mu.Unlock()
	n.applyHealResets(healResets)
	n.dispatchTrace()
}
