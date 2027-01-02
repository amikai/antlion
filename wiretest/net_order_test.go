package wiretest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest/internal/streamctl"
)

// SetPartition, HealAll, CloseConnections, and Close wake blocked goroutines
// one stream, listener, or UDP endpoint at a time. Map order would make a seed run differently
// each time.
func TestNetWakeOrderIsStable(t *testing.T) {
	fset := token.NewFileSet()
	matches, err := filepath.Glob("net*.go")
	if err != nil {
		t.Fatalf("glob net*.go: %v", err)
	}
	parsed := 0
	for _, name := range matches {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		parsed++
		ast.Inspect(file, func(node ast.Node) bool {
			rs, ok := node.(*ast.RangeStmt)
			if !ok {
				return true
			}
			sel, ok := rs.X.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch sel.Sel.Name {
			case "streams", "tcpListeners", "udpEndpoints":
				t.Errorf("%s: direct range over %s; use sortedStreamsLocked or valuesByAddr", fset.Position(rs.Pos()), sel.Sel.Name)
			}
			return true
		})
	}
	if parsed == 0 {
		t.Fatal("parsed zero net*.go files")
	}

	n := NewNet(1)
	defer n.Close()

	const count = 20
	var want []string
	var wantAPs []netip.AddrPort
	for i := count; i > 0; i-- { // against the order of the addresses
		srv := fmt.Sprintf("10.0.0.%d:80", i)
		cli := fmt.Sprintf("10.0.1.%d:1000", i)
		n.MustListenPacket("udp", srv)
		ln := n.MustListen("tcp", srv)
		accepted := make(chan error, 1)
		go func() {
			_, err := ln.Accept()
			accepted <- err
		}()
		if _, err := n.DialFromContext(t.Context(), "tcp", cli, srv); err != nil {
			t.Fatalf("dial %s from %s: %v", srv, cli, err)
		}
		if err := <-accepted; err != nil {
			t.Fatalf("Accept on %s: %v", srv, err)
		}
		want = append(want, cli+" "+srv)
		wantAPs = append(wantAPs, netip.MustParseAddrPort(srv))
	}

	slices.Reverse(want)
	slices.Reverse(wantAPs)

	n.mu.Lock()
	defer n.mu.Unlock()
	var streams []string
	for _, st := range n.sortedStreamsLocked() {
		streams = append(streams, st.cliAP.String()+" "+st.srvAP.String())
	}
	if !slices.Equal(streams, want) {
		t.Errorf("stream order = %v, want %v", streams, want)
	}
	var listeners, endpoints []netip.AddrPort
	for _, ln := range valuesByAddr(n.tcpListeners) {
		listeners = append(listeners, ln.ap)
	}
	for _, ep := range valuesByAddr(n.udpEndpoints) {
		endpoints = append(endpoints, ep.ap)
	}
	if !slices.Equal(listeners, wantAPs) {
		t.Errorf("listener order = %v, want %v", listeners, wantAPs)
	}
	if !slices.Equal(endpoints, wantAPs) {
		t.Errorf("UDP endpoint order = %v, want %v", endpoints, wantAPs)
	}
}

func TestNetCutConnectionsOrderIsStable(t *testing.T) {
	for _, tc := range []struct {
		name string
		cut  func(*Net, ...net.Addr) int
	}{
		{name: "CloseConnections", cut: (*Net).CloseConnections},
		{name: "ResetConnections", cut: (*Net).ResetConnections},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := NewNet(1)
			defer n.Close()

			const count = 20
			srvAP := netip.AddrPortFrom(netip.MustParseAddr("10.0.0.1"), 80)
			cliHost := netip.MustParseAddr("10.0.1.1")
			var got, want []uint16
			n.mu.Lock()
			for i := count; i > 0; i-- {
				seq := uint64(i)
				cliAP := netip.AddrPortFrom(cliHost, uint16(1000+i))
				port := cliAP.Port()
				var srv, cli *StreamConn
				srv, cli = newAddressedPipePair(UnlimitedBuffer.coreSize(), UnlimitedBuffer.coreSize(), tcpAddrFromAddrPort(srvAP), tcpAddrFromAddrPort(cliAP), func() {
					got = append(got, port)
					n.removeStream(srv, defaultHostID, cliAP, seq)
				})
				n.streams[srv] = &activeStream{
					seq:      seq,
					accepted: true,
					cliHost:  defaultHostID,
					srvHost:  defaultHostID,
					dialedAP: cliAP,
					cliAP:    cliAP,
					srvAP:    srvAP,
					srvConn:  srv,
					cliConn:  cli,
				}
				n.tcpClientPorts[hostAddrPort{host: defaultHostID, ap: cliAP}] = seq
				want = append(want, port)
			}
			n.mu.Unlock()
			slices.Reverse(want)

			if nCut := tc.cut(n, &net.IPAddr{IP: net.ParseIP("10.0.0.1")}, &net.IPAddr{IP: net.ParseIP("10.0.1.1")}); nCut != count {
				t.Fatalf("%s cut %d connections, want %d", tc.name, nCut, count)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s teardown order = %v, want %v", tc.name, got, want)
			}
		})
	}
}

func TestStreamConnDisconnectResetHook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := NewNet(2143)
		defer vnet.Close()
		vnet.SetStreamConfig(StreamConfig{MinDelay: 10 * time.Millisecond})
		ln := vnet.MustListen("tcp", "10.0.1.3:8080")
		defer ln.Close()

		cli, err := vnet.Dial("tcp", "10.0.1.3:8080")
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer cli.Close()
		srv, err := ln.Accept()
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
		defer srv.Close()

		if _, err := cli.Write([]byte("1234")); err != nil {
			t.Fatalf("cli.Write: %v", err)
		}
		gate, ok := streamctl.Lookup(cli)
		if !ok {
			t.Fatal("streamctl.Lookup(cli) = false, want true")
		}
		if err := gate.DisconnectReset(); err != nil {
			t.Fatalf("gate.DisconnectReset() = %v, want nil", err)
		}
		if _, err := cli.Write([]byte("x")); !errors.Is(err, ErrDisconnected) {
			t.Fatalf("cli.Write after DisconnectReset = %v, want ErrDisconnected", err)
		}
		if got := gate.Inspect(cli.(*StreamConn).inspectBase()).Gate; got != streamctl.GateDisconnected {
			t.Fatalf("gate state = %v, want GateDisconnected", got)
		}
		got, rerr := io.ReadAll(srv)
		if string(got) != "1234" || !errors.Is(rerr, syscall.ECONNRESET) {
			t.Fatalf("srv ReadAll after DisconnectReset = (%q, %v), want (1234, ECONNRESET)", got, rerr)
		}
	})
}
