package wiretest

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"testing"
)

// SetPartition, HealAll, CloseConnections, and Close wake blocked goroutines
// one stream or listener at a time. Map order would make a seed run differently
// each time.
func TestNetWakeOrderIsStable(t *testing.T) {
	n := NewNet(1)
	defer n.Close()

	const count = 20
	var want []string
	for i := count; i > 0; i-- { // not the order of the addresses
		srv := fmt.Sprintf("10.0.0.%d:80", i)
		cli := fmt.Sprintf("10.0.1.%d:1000", count+1-i)
		ln := n.MustListen("tcp", srv)
		accepted := make(chan error, 1)
		go func() {
			_, err := ln.Accept()
			accepted <- err
		}()
		if _, err := n.DialFromContext(context.Background(), "tcp", cli, srv); err != nil {
			t.Fatalf("dial %s from %s: %v", srv, cli, err)
		}
		if err := <-accepted; err != nil {
			t.Fatalf("Accept on %s: %v", srv, err)
		}
		want = append(want, cli+" "+srv)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	var streams []string
	for _, st := range n.sortedStreamsLocked() {
		streams = append(streams, st.cliAP.String()+" "+st.srvAP.String())
	}
	if !slices.Equal(streams, want) {
		t.Errorf("stream order = %v, want %v", streams, want)
	}
	var listeners []netip.AddrPort
	for _, ln := range sortedValues(n.tcpListeners) {
		listeners = append(listeners, ln.ap)
	}
	if len(listeners) != count || !slices.IsSortedFunc(listeners, netip.AddrPort.Compare) {
		t.Errorf("listener order = %v, want %d sorted addresses", listeners, count)
	}
}
