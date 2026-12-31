package wiretest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

type partitionNode struct {
	addr net.Addr // selector passed to partition helpers
	host string
	ep   *wiretest.PacketEndpoint
	ln   *wiretest.StreamListener
}

type partitionCluster struct {
	vnet  *wiretest.Net
	nodes []partitionNode
	wg    sync.WaitGroup
}

func newHostCluster(t *testing.T, hosts []string) *partitionCluster {
	t.Helper()
	vnet := wiretest.NewNet(1)
	c := &partitionCluster{
		vnet:  vnet,
		nodes: make([]partitionNode, len(hosts)),
	}
	for i, h := range hosts {
		ip := net.ParseIP(h)
		if ip == nil {
			t.Fatalf("invalid host IP %q", h)
		}
		udpNet, tcpNet := "udp4", "tcp4"
		if ip.To4() == nil {
			udpNet, tcpNet = "udp6", "tcp6"
		}
		ep := vnet.MustListenPacket(udpNet, net.JoinHostPort(h, "9000"))
		ln := vnet.MustListen(tcpNet, net.JoinHostPort(h, "8000"))
		c.nodes[i] = partitionNode{
			addr: &net.IPAddr{IP: ip},
			host: h,
			ep:   ep,
			ln:   ln,
		}
		c.wg.Add(1)
		go func(l *wiretest.StreamListener) {
			defer c.wg.Done()
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				_ = conn.Close()
			}
		}(ln)
	}
	return c
}

func (c *partitionCluster) close() {
	_ = c.vnet.Close()
	c.wg.Wait()
}

func (c *partitionCluster) addrs(idxs ...int) []net.Addr {
	out := make([]net.Addr, len(idxs))
	for i, idx := range idxs {
		out[i] = c.nodes[idx].addr
	}
	return out
}

func (c *partitionCluster) udpOpen(t *testing.T, from, to int) bool {
	t.Helper()
	payload := fmt.Sprintf("%d->%d", from, to)
	if _, err := c.nodes[from].ep.WriteTo([]byte(payload), c.nodes[to].ep.LocalAddr()); err != nil {
		t.Fatalf("UDP WriteTo %d->%d: %v", from, to, err)
	}
	synctest.Wait()
	buf := make([]byte, 32)
	n, _, ok := c.nodes[to].ep.TryReadFrom(buf)
	if !ok {
		return false
	}
	if got := string(buf[:n]); got != payload {
		t.Fatalf("UDP %d->%d delivered %q, want %q", from, to, got, payload)
	}
	return true
}

func (c *partitionCluster) tcpOpen(t *testing.T, from, to int) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	tcpNet := "tcp4"
	if net.ParseIP(c.nodes[to].host).To4() == nil {
		tcpNet = "tcp6"
	}
	conn, err := c.vnet.DialFromContext(ctx, tcpNet, net.JoinHostPort(c.nodes[from].host, "0"), c.nodes[to].ln.Addr().String())
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		t.Fatalf("TCP Dial %d->%d unexpected error: %v", from, to, err)
	}
	_ = conn.Close()
	return true
}

func assertMatrix(t *testing.T, c *partitionCluster, want func(i, j int) bool) {
	t.Helper()
	n := len(c.nodes)
	for i := range n {
		for j := range n {
			if i == j {
				continue
			}
			w := want(i, j)
			if got := c.udpOpen(t, i, j); got != w {
				t.Fatalf("UDP %d->%d open = %v, want %v", i, j, got, w)
			}
			if got := c.tcpOpen(t, i, j); got != w {
				t.Fatalf("TCP %d->%d open = %v, want %v", i, j, got, w)
			}
		}
	}
}

func hostsV4(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("10.0.0.%d", i+1)
	}
	return out
}

func TestPartitionHalvesMatrices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		hosts []string
		split int
	}{
		{name: "1v1", hosts: hostsV4(2), split: 1},
		{name: "2v2", hosts: hostsV4(4), split: 2},
		{name: "2v3", hosts: hostsV4(5), split: 2},
		{name: "ipv6_2v2", hosts: []string{"fd00::1", "fd00::2", "fd00::3", "fd00::4"}, split: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := newHostCluster(t, tc.hosts)
				defer c.close()

				var a, b []net.Addr
				for i := range c.nodes {
					if i < tc.split {
						a = append(a, c.nodes[i].addr)
					} else {
						b = append(b, c.nodes[i].addr)
					}
				}
				c.vnet.PartitionHalves(a, b)
				assertMatrix(t, c, func(i, j int) bool {
					return (i < tc.split) == (j < tc.split)
				})
			})
		})
	}
}

func TestPartitionHalvesMultiPortSameHost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ports := []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003", "127.0.0.1:8004"}
		eps := make([]*wiretest.PacketEndpoint, len(ports))
		addrs := make([]net.Addr, len(ports))
		for i, p := range ports {
			eps[i] = vnet.MustListenPacket("udp4", p)
			addrs[i] = eps[i].LocalAddr()
		}
		vnet.PartitionHalves(addrs[:2], addrs[2:])

		// Full UDP matrix across the four ports on 127.0.0.1.
		for i := range ports {
			for j := range ports {
				if i == j {
					continue
				}
				want := (i < 2) == (j < 2)
				if _, err := eps[i].WriteTo([]byte("x"), eps[j].LocalAddr()); err != nil {
					t.Fatalf("UDP %s->%s: %v", ports[i], ports[j], err)
				}
				synctest.Wait()
				_, _, got := eps[j].TryReadFrom(make([]byte, 4))
				if got != want {
					t.Fatalf("UDP %s->%s open = %v, want %v", ports[i], ports[j], got, want)
				}
			}
		}

		// TCP matrix using the exact same source/destination ports.
		checkTCPDirection := func(serverIdxs []int) {
			t.Helper()
			var wg sync.WaitGroup
			lns := make([]*wiretest.StreamListener, len(ports))
			isServer := make([]bool, len(ports))
			for _, s := range serverIdxs {
				isServer[s] = true
				ln := vnet.MustListen("tcp4", ports[s])
				lns[s] = ln
				wg.Add(1)
				go func(l *wiretest.StreamListener) {
					defer wg.Done()
					for {
						conn, err := l.Accept()
						if err != nil {
							return
						}
						_ = conn.Close()
					}
				}(ln)
			}
			for i := range ports {
				if isServer[i] {
					continue
				}
				for _, j := range serverIdxs {
					want := (i < 2) == (j < 2)
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
					conn, err := vnet.DialFromContext(ctx, "tcp4", ports[i], ports[j])
					cancel()
					got := err == nil
					if conn != nil {
						_ = conn.Close()
						synctest.Wait()
					} else if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("TCP %s->%s unexpected error: %v", ports[i], ports[j], err)
					}
					if got != want {
						t.Fatalf("TCP %s->%s open = %v, want %v", ports[i], ports[j], got, want)
					}
				}
			}
			for _, ln := range lns {
				if ln != nil {
					_ = ln.Close()
				}
			}
			wg.Wait()
		}

		checkTCPDirection([]int{1, 2, 3})
		checkTCPDirection([]int{0, 2, 3})
		checkTCPDirection([]int{0, 1, 3})
		checkTCPDirection([]int{0, 1, 2})
	})
}

func TestPartitionBridgeMatrices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		aEnd  int // group a is [1, aEnd]
		total int // group b is [aEnd+1, total-1]; bridge is 0
	}{
		{name: "1_1_1", aEnd: 1, total: 3},
		{name: "1_2_2", aEnd: 2, total: 5},
		{name: "1_1_3", aEnd: 1, total: 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := newHostCluster(t, hostsV4(tc.total))
				defer c.close()

				var a, b []net.Addr
				for i := 1; i < tc.total; i++ {
					if i <= tc.aEnd {
						a = append(a, c.nodes[i].addr)
					} else {
						b = append(b, c.nodes[i].addr)
					}
				}
				c.vnet.PartitionBridge(c.nodes[0].addr, a, b)
				assertMatrix(t, c, func(i, j int) bool {
					if i == 0 || j == 0 {
						return true
					}
					return (i <= tc.aEnd) == (j <= tc.aEnd)
				})
			})
		})
	}
}

func TestPartitionMajoritiesRingMatrices(t *testing.T) {
	t.Parallel()
	for n := 3; n <= 9; n++ {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c := newHostCluster(t, hostsV4(n))
				defer c.close()

				all := make([]net.Addr, n)
				for i := range n {
					all[i] = c.nodes[i].addr
				}
				c.vnet.PartitionMajoritiesRing(all...)

				udpAdj := make([][]bool, n)
				tcpAdj := make([][]bool, n)
				for i := range n {
					udpAdj[i] = make([]bool, n)
					tcpAdj[i] = make([]bool, n)
					udpAdj[i][i] = true
					tcpAdj[i][i] = true
				}
				for i := range n {
					for j := range n {
						if i == j {
							continue
						}
						udpAdj[i][j] = c.udpOpen(t, i, j)
						tcpAdj[i][j] = c.tcpOpen(t, i, j)
						if udpAdj[i][j] != tcpAdj[i][j] {
							t.Fatalf("UDP/TCP mismatch for %d->%d: udp=%v tcp=%v", i, j, udpAdj[i][j], tcpAdj[i][j])
						}
					}
				}

				seenSets := make(map[string]int, n)
				extraCount := 0
				for i := range n {
					size := 0
					var sig strings.Builder
					for j := range n {
						if udpAdj[i][j] != udpAdj[j][i] {
							t.Fatalf("asymmetric reachability between %d and %d", i, j)
						}
						if udpAdj[i][j] {
							size++
							sig.WriteByte('1')
						} else {
							sig.WriteByte('0')
						}
					}
					if prev, dup := seenSets[sig.String()]; dup {
						t.Fatalf("nodes %d and %d share identical reachable set %s", prev, i, sig.String())
					}
					seenSets[sig.String()] = i

					wantMin := n/2 + 1
					if size < wantMin {
						t.Fatalf("node %d reaches %d nodes, want >= %d", i, size, wantMin)
					}
					if n%4 == 3 {
						if size == wantMin+1 {
							extraCount++
						} else if size != wantMin {
							t.Fatalf("n=%d node %d reaches %d nodes, want %d or %d", n, i, size, wantMin, wantMin+1)
						}
					} else if size != wantMin {
						t.Fatalf("n=%d node %d reaches %d nodes, want strictly %d", n, i, size, wantMin)
					}
				}
				if n%4 == 3 && extraCount != 1 {
					t.Fatalf("n=%d extra-reachability node count = %d, want 1", n, extraCount)
				}
			})
		})
	}
}

func TestPartitionActiveStreamsAndStats(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		addrBridge := &net.IPAddr{IP: net.ParseIP("10.0.0.1")}
		addrA := &net.IPAddr{IP: net.ParseIP("10.0.0.2")}
		addrB := &net.IPAddr{IP: net.ParseIP("10.0.0.3")}

		lnBridge := vnet.MustListen("tcp4", "10.0.0.1:8000")
		lnB := vnet.MustListen("tcp4", "10.0.0.3:8000")

		dialAccept := func(fromHost string, ln *wiretest.StreamListener) (cli, srv net.Conn) {
			t.Helper()
			srvCh := make(chan net.Conn, 1)
			go func() {
				sc, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept %s: %v", ln.Addr(), err)
				}
				srvCh <- sc
			}()
			cc, err := vnet.DialFromContext(context.Background(), "tcp4", fromHost+":0", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial %s->%s: %v", fromHost, ln.Addr(), err)
			}
			sc := <-srvCh
			return cc, sc
		}

		abCli, abSrv := dialAccept("10.0.0.2", lnB)
		defer abCli.Close()
		defer abSrv.Close()
		openCli, openSrv := dialAccept("10.0.0.2", lnBridge)
		defer openCli.Close()
		defer openSrv.Close()

		vnet.PartitionBridge(addrBridge, []net.Addr{addrA}, []net.Addr{addrB})

		// Allowed stream continues streaming freely.
		if _, err := openCli.Write([]byte("open-msg")); err != nil {
			t.Fatalf("open Write: %v", err)
		}
		buf := make([]byte, 16)
		n, err := openSrv.Read(buf)
		if err != nil || string(buf[:n]) != "open-msg" {
			t.Fatalf("open Read = (%q, %v), want (\"open-msg\", nil)", buf[:n], err)
		}

		// Partitioned stream hides buffered bytes and EOF until healed.
		if _, err := abCli.Write([]byte("hidden")); err != nil {
			t.Fatalf("partitioned Write: %v", err)
		}
		if err := abCli.Close(); err != nil {
			t.Fatalf("partitioned Close: %v", err)
		}
		if err := abSrv.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		if n, err := abSrv.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("partitioned Read = (%q, %v), want deadline exceeded", buf[:n], err)
		}

		// Pending TCP dial across the partition blocks and records StreamStats.Partitioned.
		before := vnet.StreamStats().Partitioned
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if conn, err := vnet.DialFromContext(ctx, "tcp4", "10.0.0.2:0", lnB.Addr().String()); err == nil {
			_ = conn.Close()
			t.Fatal("partitioned TCP dial unexpectedly succeeded")
		} else if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("partitioned TCP dial err = %v, want DeadlineExceeded", err)
		}
		if got := vnet.StreamStats().Partitioned; got != before+1 {
			t.Fatalf("StreamStats.Partitioned = %d, want %d", got, before+1)
		}

		// Healing delivers buffered bytes followed by EOF.
		vnet.HealAll()
		if err := abSrv.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
			t.Fatalf("clear/set deadline: %v", err)
		}
		data, err := io.ReadAll(abSrv)
		if err != nil || string(data) != "hidden" {
			t.Fatalf("post-heal ReadAll = (%q, %v), want (\"hidden\", nil)", data, err)
		}
	})
}

func TestPartitionSetPartitionHealAndComposition(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newHostCluster(t, []string{
			"10.0.1.1", "10.0.1.2", "10.0.1.3", "10.0.1.4",
			"10.0.2.1", "10.0.2.2", "10.0.2.3",
		})
		defer c.close()

		// PartitionHalves writes standard directional rules compatible with SetPartition.
		c.vnet.PartitionHalves(c.addrs(0, 1), c.addrs(2, 3))
		// Compose a disjoint PartitionBridge on the second sub-cluster.
		c.vnet.PartitionBridge(c.nodes[4].addr, c.addrs(5), c.addrs(6))

		// Both shapes and cross-cluster traffic remain intact.
		if c.udpOpen(t, 0, 2) || c.udpOpen(t, 1, 3) || c.udpOpen(t, 5, 6) {
			t.Fatal("composed partition shapes did not preserve blocked pairs")
		}
		if !c.udpOpen(t, 0, 1) || !c.udpOpen(t, 4, 5) || !c.udpOpen(t, 4, 6) || !c.udpOpen(t, 0, 4) {
			t.Fatal("composed partition shapes blocked allowed or cross-cluster traffic")
		}

		// SetPartition(0, 2, false) clears only 0->2; 2->0 stays blocked (and TCP needs both).
		c.vnet.SetPartition(c.nodes[0].addr, c.nodes[2].addr, false)
		if !c.udpOpen(t, 0, 2) {
			t.Fatal("UDP 0->2 remained blocked after SetPartition(0, 2, false)")
		}
		if c.udpOpen(t, 2, 0) {
			t.Fatal("UDP 2->0 unexpectedly opened after clearing only 0->2")
		}
		if c.tcpOpen(t, 0, 2) {
			t.Fatal("TCP 0->2 unexpectedly opened with reverse direction still partitioned")
		}

		// Selective Heal(0) restores all rules touching 0, leaving 1<->3 and 5<->6 blocked.
		c.vnet.Heal(c.nodes[0].addr)
		if !c.udpOpen(t, 2, 0) || !c.tcpOpen(t, 0, 2) || !c.tcpOpen(t, 0, 3) {
			t.Fatal("Heal(0) did not restore rules touching node 0")
		}
		if c.udpOpen(t, 1, 3) || c.tcpOpen(t, 1, 3) || c.udpOpen(t, 5, 6) || c.tcpOpen(t, 5, 6) {
			t.Fatal("Heal(0) unexpectedly cleared rules on unrelated nodes")
		}

		// HealAll clears remaining partitions while leaving Hold and RefuseDials intact.
		c.vnet.Hold(c.nodes[0].addr, c.nodes[1].addr)
		c.vnet.RefuseDials(c.nodes[2].addr)
		if c.udpOpen(t, 0, 1) {
			t.Fatal("Hold(0, 1) did not hold UDP packet")
		}
		if got := c.vnet.HeldPackets(); got != 1 {
			t.Fatalf("HeldPackets = %d, want 1", got)
		}

		c.vnet.HealAll()
		if !c.udpOpen(t, 1, 3) || !c.tcpOpen(t, 1, 3) || !c.udpOpen(t, 5, 6) || !c.tcpOpen(t, 5, 6) {
			t.Fatal("HealAll did not restore all partitioned pairs")
		}
		if got := c.vnet.HeldPackets(); got != 1 {
			t.Fatalf("HealAll cleared held packet: HeldPackets = %d, want 1", got)
		}
		conn, err := c.vnet.DialFromContext(context.Background(), "tcp4", c.nodes[0].host+":0", c.nodes[2].ln.Addr().String())
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("post-HealAll Dial to refused node = %v, want ECONNREFUSED", err)
		}
	})
}

func assertPanicsWith(t *testing.T, name, wantSubstr string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("%s: expected panic containing %q, got none", name, wantSubstr)
		}
		msg := fmt.Sprint(r)
		if !strings.Contains(msg, wantSubstr) {
			t.Fatalf("%s: panic %q does not contain %q", name, msg, wantSubstr)
		}
	}()
	fn()
}

func TestPartitionValidationAndClosedNet(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newHostCluster(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"})
		defer c.close()

		// Install a sentinel partition that must survive every panicking call.
		c.vnet.SetPartition(c.nodes[0].addr, c.nodes[1].addr, true)
		c.vnet.SetPartition(c.nodes[1].addr, c.nodes[0].addr, true)

		var typedNilTCP *net.TCPAddr
		badIP := &net.TCPAddr{IP: net.IP{1, 2, 3}, Port: 80}
		a1 := rawStringAddr("10.0.0.10:8080")
		a2 := rawStringAddr("10.0.0.11:8080")
		a3 := rawStringAddr("10.0.0.12:8080")
		hostIP := &net.IPAddr{IP: net.ParseIP("10.0.0.10")}

		cases := []struct {
			name string
			want string
			fn   func()
		}{
			{"halves_empty_a", "PartitionHalves requires non-empty groups", func() {
				c.vnet.PartitionHalves(nil, []net.Addr{a1})
			}},
			{"halves_empty_b", "PartitionHalves requires non-empty groups", func() {
				c.vnet.PartitionHalves([]net.Addr{a1}, []net.Addr{})
			}},
			{"halves_both_empty", "PartitionHalves requires non-empty groups", func() {
				c.vnet.PartitionHalves(nil, nil)
			}},
			{"halves_nil_addr", "PartitionHalves received nil address", func() {
				c.vnet.PartitionHalves([]net.Addr{nil}, []net.Addr{a1})
			}},
			{"halves_typed_nil", "PartitionHalves received invalid TCPAddr", func() {
				c.vnet.PartitionHalves([]net.Addr{typedNilTCP}, []net.Addr{a1})
			}},
			{"halves_bad_ip", "PartitionHalves received invalid TCPAddr", func() {
				c.vnet.PartitionHalves([]net.Addr{badIP}, []net.Addr{a1})
			}},
			{"halves_malformed", "PartitionHalves received invalid address", func() {
				c.vnet.PartitionHalves([]net.Addr{rawStringAddr("not-an-addr")}, []net.Addr{a1})
			}},
			{"halves_unspecified_zero", "PartitionHalves received invalid address", func() {
				c.vnet.PartitionHalves([]net.Addr{rawStringAddr("0.0.0.0:0")}, []net.Addr{a1})
			}},
			{"halves_dup_exact", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{a1}, []net.Addr{a1})
			}},
			{"halves_dup_within_group", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{a1, a1}, []net.Addr{a2})
			}},
			{"halves_localhost_equiv", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{rawStringAddr("localhost:8080")}, []net.Addr{rawStringAddr("127.0.0.1:8080")})
			}},
			{"halves_ipaddr_vs_port0", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{hostIP}, []net.Addr{rawStringAddr("10.0.0.10:0")})
			}},
			{"halves_v4mapped_v6", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{rawStringAddr("::ffff:10.0.0.10")}, []net.Addr{rawStringAddr("10.0.0.10")})
			}},
			{"halves_wildcard_covers_port", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{rawStringAddr("10.0.0.10:0")}, []net.Addr{a1})
			}},
			{"halves_port_covered_by_wildcard", "PartitionHalves has overlapping addresses", func() {
				c.vnet.PartitionHalves([]net.Addr{a1}, []net.Addr{hostIP})
			}},
			{"bridge_nil", "PartitionBridge received nil address", func() {
				c.vnet.PartitionBridge(nil, []net.Addr{a1}, []net.Addr{a2})
			}},
			{"bridge_empty_a", "PartitionBridge requires non-empty groups", func() {
				c.vnet.PartitionBridge(a1, nil, []net.Addr{a2})
			}},
			{"bridge_empty_b", "PartitionBridge requires non-empty groups", func() {
				c.vnet.PartitionBridge(a1, []net.Addr{a2}, nil)
			}},
			{"bridge_invalid_member", "PartitionBridge received invalid address", func() {
				c.vnet.PartitionBridge(a1, []net.Addr{rawStringAddr("0.0.0.0:0")}, []net.Addr{a2})
			}},
			{"bridge_overlap_a", "PartitionBridge has overlapping addresses", func() {
				c.vnet.PartitionBridge(a1, []net.Addr{a1}, []net.Addr{a2})
			}},
			{"bridge_overlap_b_wildcard", "PartitionBridge has overlapping addresses", func() {
				c.vnet.PartitionBridge(hostIP, []net.Addr{a2}, []net.Addr{a1})
			}},
			{"ring_0", "PartitionMajoritiesRing requires at least 3 nodes, got 0", func() {
				c.vnet.PartitionMajoritiesRing()
			}},
			{"ring_1", "PartitionMajoritiesRing requires at least 3 nodes, got 1", func() {
				c.vnet.PartitionMajoritiesRing(a1)
			}},
			{"ring_2", "PartitionMajoritiesRing requires at least 3 nodes, got 2", func() {
				c.vnet.PartitionMajoritiesRing(a1, a2)
			}},
			{"ring_nil", "PartitionMajoritiesRing received nil address", func() {
				c.vnet.PartitionMajoritiesRing(a1, nil, a3)
			}},
			{"ring_overlap", "PartitionMajoritiesRing has overlapping addresses", func() {
				c.vnet.PartitionMajoritiesRing(a1, a2, hostIP)
			}},
		}
		for _, tc := range cases {
			assertPanicsWith(t, tc.name, tc.want, tc.fn)
		}

		// Sentinel partition remained intact; unrelated pair remained open.
		if c.udpOpen(t, 0, 1) || c.udpOpen(t, 1, 0) {
			t.Fatal("panicking call altered sentinel partition")
		}
		if !c.udpOpen(t, 0, 2) || !c.udpOpen(t, 2, 0) {
			t.Fatal("panicking call blocked unrelated pair")
		}

		// On a closed Net, valid calls are no-ops and invalid calls still panic.
		c.close()
		c.vnet.PartitionHalves([]net.Addr{a1}, []net.Addr{a2})
		c.vnet.PartitionBridge(a3, []net.Addr{a1}, []net.Addr{a2})
		c.vnet.PartitionMajoritiesRing(a1, a2, a3)
		assertPanicsWith(t, "closed_halves_empty", "PartitionHalves requires non-empty groups", func() {
			c.vnet.PartitionHalves(nil, []net.Addr{a1})
		})
		assertPanicsWith(t, "closed_bridge_nil", "PartitionBridge received nil address", func() {
			c.vnet.PartitionBridge(nil, []net.Addr{a1}, []net.Addr{a2})
		})
		assertPanicsWith(t, "closed_ring_2", "PartitionMajoritiesRing requires at least 3 nodes, got 2", func() {
			c.vnet.PartitionMajoritiesRing(a1, a2)
		})
	})
}

func TestPartitionConcurrentRace(t *testing.T) {
	t.Parallel()
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	hosts := hostsV4(5)
	addrs := make([]net.Addr, len(hosts))
	eps := make([]*wiretest.PacketEndpoint, len(hosts))
	lns := make([]*wiretest.StreamListener, len(hosts))
	var acceptWG sync.WaitGroup
	for i, h := range hosts {
		addrs[i] = &net.IPAddr{IP: net.ParseIP(h)}
		eps[i] = vnet.MustListenPacket("udp4", h+":9000")
		lns[i] = vnet.MustListen("tcp4", h+":8000")
		acceptWG.Add(1)
		go func(l *wiretest.StreamListener) {
			defer acceptWG.Done()
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				_ = conn.Close()
			}
		}(lns[i])
	}

	const iters = 40
	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		defer wg.Done()
		for range iters {
			vnet.PartitionHalves(addrs[:2], addrs[2:])
		}
	}()
	go func() {
		defer wg.Done()
		for range iters {
			vnet.PartitionBridge(addrs[0], addrs[1:3], addrs[3:])
		}
	}()
	go func() {
		defer wg.Done()
		for range iters {
			vnet.PartitionMajoritiesRing(addrs...)
		}
	}()
	go func() {
		defer wg.Done()
		for range iters {
			vnet.HealAll()
		}
	}()
	go func() {
		defer wg.Done()
		buf := make([]byte, 8)
		for i := range iters {
			from := i % len(hosts)
			to := (i + 1) % len(hosts)
			_, _ = eps[from].WriteTo([]byte("m"), eps[to].LocalAddr())
			_, _, _ = eps[to].TryReadFrom(buf)
			ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
			if conn, err := vnet.DialFromContext(ctx, "tcp4", hosts[from]+":0", lns[to].Addr().String()); err == nil {
				_ = conn.Close()
			}
			cancel()
		}
	}()
	wg.Wait()
	_ = vnet.Close()
	acceptWG.Wait()
}
