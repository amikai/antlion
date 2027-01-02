//go:build e2e_testing

// Package nebula_test holds wiretest.Net regression tests for slackhq/nebula v1.12.0.
package nebula_test

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
	"github.com/slackhq/nebula"
	"github.com/slackhq/nebula/cert"
	"github.com/slackhq/nebula/cert_test"
	"github.com/slackhq/nebula/config"
	"github.com/slackhq/nebula/header"
	"github.com/slackhq/nebula/udp"
	"go.yaml.in/yaml/v3"
)

type cfgMap = map[string]any

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type wireNode struct {
	name    string
	vpnAddr netip.Addr
	privAP  netip.AddrPort
	pubIP   netip.Addr
	ctrl    *nebula.Control
	ep      *wiretest.PacketEndpoint
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	logs    *syncBuffer
}

type meshEnv struct {
	vnet  *wiretest.Net
	ca    cert.Certificate
	caKey []byte
	caPEM string
	nodes []*wireNode
}

func newMeshEnv(t testing.TB, seed uint64) *meshEnv {
	t.Helper()
	ca, _, caKey, _ := cert_test.NewTestCaCert(
		cert.Version2,
		cert.Curve_CURVE25519,
		time.Now().Add(-time.Minute),
		time.Now().Add(time.Hour),
		nil, nil, []string{},
	)
	caPEM, err := ca.MarshalPEM()
	if err != nil {
		t.Fatalf("marshal ca: %v", err)
	}
	return &meshEnv{
		vnet:  wiretest.NewNet(seed),
		ca:    ca,
		caKey: caKey,
		caPEM: string(caPEM),
	}
}

func (e *meshEnv) addNode(t testing.TB, name, vpnCIDR, pubIPStr string, port uint16, extraCfg cfgMap) *wireNode {
	t.Helper()
	vpnNet := netip.MustParsePrefix(vpnCIDR)
	pubIP := netip.MustParseAddr(pubIPStr)
	privAP := netip.AddrPortFrom(pubIP, port)

	_, _, privKey, certPEM := cert_test.NewTestCert(
		cert.Version2,
		cert.Curve_CURVE25519,
		e.ca, e.caKey,
		name,
		time.Now().Add(-time.Minute),
		time.Now().Add(30*time.Minute),
		[]netip.Prefix{vpnNet},
		nil,
		[]string{},
	)

	mc := cfgMap{
		"pki": cfgMap{
			"ca":   e.caPEM,
			"cert": string(certPEM),
			"key":  string(privKey),
		},
		"listen": cfgMap{
			"host": pubIP.String(),
			"port": port,
		},
		"firewall": cfgMap{
			"outbound": []cfgMap{{"proto": "any", "port": "any", "host": "any"}},
			"inbound":  []cfgMap{{"proto": "any", "port": "any", "host": "any"}},
		},
		"logging": cfgMap{
			"level": "debug",
		},
	}
	mergeCfg(mc, extraCfg)

	cb, err := yaml.Marshal(mc)
	if err != nil {
		t.Fatalf("marshal cfg %s: %v", name, err)
	}
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := config.NewC(logger)
	if err := c.LoadString(string(cb)); err != nil {
		t.Fatalf("load cfg %s: %v", name, err)
	}
	ctrl, err := nebula.Main(c, false, "test", logger, nil)
	if err != nil {
		t.Fatalf("nebula.Main %s: %v", name, err)
	}
	ctrl.SetLocalAddrsFn(func(*nebula.LocalAllowList) []netip.Addr { return []netip.Addr{pubIP} })

	host := e.vnet.NewHost(pubIP.String())
	ep, err := host.ListenPacket("udp", privAP.String())
	if err != nil {
		t.Fatalf("listen %s %s: %v", name, privAP, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	wn := &wireNode{
		name:    name,
		vpnAddr: vpnNet.Addr(),
		privAP:  privAP,
		pubIP:   pubIP,
		ctrl:    ctrl,
		ep:      ep,
		ctx:     ctx,
		cancel:  cancel,
		logs:    logs,
	}

	txCh := ctrl.GetUDPTxChan()
	wn.wg.Add(1)
	go func() {
		defer wn.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case pkt := <-txCh:
				if pkt == nil {
					return
				}
				dst := pkt.To
				data := bytes.Clone(pkt.Data)
				pkt.Release()
				_, _ = ep.WriteTo(data, &net.UDPAddr{IP: dst.Addr().AsSlice(), Port: int(dst.Port())})
			}
		}
	}()

	wn.wg.Add(1)
	go func() {
		defer wn.wg.Done()
		buf := make([]byte, 9200)
		for {
			n, fromAddr, err := ep.ReadFrom(buf)
			if err != nil {
				return
			}
			ua, ok := fromAddr.(*net.UDPAddr)
			if !ok || n < 16 {
				continue
			}
			fromIP, ok := netip.AddrFromSlice(ua.IP)
			if !ok {
				continue
			}
			ctrl.InjectUDPPacket(&udp.Packet{
				From: netip.AddrPortFrom(fromIP.Unmap(), uint16(ua.Port)),
				To:   privAP,
				Data: bytes.Clone(buf[:n]),
			})
		}
	}()

	e.nodes = append(e.nodes, wn)
	return wn
}

func (e *meshEnv) startAll(t testing.TB) {
	t.Helper()
	for _, n := range e.nodes {
		if err := n.ctrl.Start(); err != nil {
			t.Fatalf("start %s: %v", n.name, err)
		}
	}
}

func (e *meshEnv) closeAll() {
	for _, n := range e.nodes {
		n.cancel()
		_ = n.ep.Close()
	}
	for _, n := range e.nodes {
		n.ctrl.Stop()
	}
	_ = e.vnet.Close()
	for _, n := range e.nodes {
		n.wg.Wait()
	}
}

func partitionPair(vnet *wiretest.Net, a, b *wireNode, blocked bool) {
	aIP := &net.IPAddr{IP: a.pubIP.AsSlice()}
	bIP := &net.IPAddr{IP: b.pubIP.AsSlice()}
	vnet.SetPartition(aIP, bIP, blocked)
	vnet.SetPartition(bIP, aIP, blocked)
}

func mergeCfg(dst, src cfgMap) {
	for k, v := range src {
		if sm, ok := v.(cfgMap); ok {
			if dm, ok := dst[k].(cfgMap); ok {
				mergeCfg(dm, sm)
				continue
			}
		}
		dst[k] = v
	}
}

func buildUDPPacket(srcIP netip.Addr, srcPort uint16, dstIP netip.Addr, dstPort uint16, payload []byte) []byte {
	ip := &layers.IPv4{
		Version:  4,
		IHL:      5,
		TTL:      64,
		Protocol: layers.IPProtocolUDP,
		SrcIP:    srcIP.AsSlice(),
		DstIP:    dstIP.AsSlice(),
	}
	udpLayer := &layers.UDP{
		SrcPort: layers.UDPPort(srcPort),
		DstPort: layers.UDPPort(dstPort),
	}
	_ = udpLayer.SetNetworkLayerForChecksum(ip)
	buf := gopacket.NewSerializeBuffer()
	opts := gopacket.SerializeOptions{FixLengths: true, ComputeChecksums: true}
	if err := gopacket.SerializeLayers(buf, opts, ip, udpLayer, gopacket.Payload(payload)); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func waitTunPayload(n *wireNode, timeout time.Duration) ([]byte, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case pkt := <-n.ctrl.GetTunTxChan():
		return pkt, true
	case <-timer.C:
		return nil, false
	}
}

func extractUDPPayload(ipPkt []byte) ([]byte, bool) {
	p := gopacket.NewPacket(ipPkt, layers.LayerTypeIPv4, gopacket.Default)
	if ul := p.Layer(layers.LayerTypeUDP); ul != nil {
		return ul.(*layers.UDP).Payload, true
	}
	return nil, false
}

func filterLines(s string, substrs ...string) string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		for _, sub := range substrs {
			if strings.Contains(line, sub) {
				out = append(out, line)
				break
			}
		}
	}
	return strings.Join(out, "\n")
}

// Public contract (examples/config.yml:508-510):
//
//	"Handshakes are sent to all known addresses at each interval with a linear backoff,
//	Wait try_interval after the 1st attempt, 2 * try_interval after the 2nd, etc, until
//	the handshake is older than timeout. A 100ms interval with the default 10 retries
//	will give a handshake 5.5 seconds to resolve before timing out"
//
// In v1.12.0 (handshake_manager.go:303,325,353,410), an unchanged HostQueryReply
// increments hh.counter before returning early, burning retries and skipping backoff,
// and a relay-only reply skips StartRelays.
func TestMultiLighthouseBurnsRetriesAndRelayOnlyDelay(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in slackhq/nebula v1.12.0 (https://github.com/slackhq/nebula/issues/2177): unchanged lighthouse HostQueryReply burns handshakes.retries and skips relay-only StartRelays")
	}

	t.Run("multi_lighthouse_burns_retries", func(t *testing.T) {
		env := newMeshEnv(t, 101)
		defer env.closeAll()

		lh1 := env.addNode(t, "lh1", "10.128.0.10/24", "198.51.100.10", 4242, cfgMap{
			"lighthouse": cfgMap{"am_lighthouse": true},
		})
		lh2 := env.addNode(t, "lh2", "10.128.0.11/24", "198.51.100.11", 4242, cfgMap{
			"lighthouse": cfgMap{"am_lighthouse": true},
		})
		nodeA := env.addNode(t, "a", "10.128.0.1/24", "198.51.100.1", 4242, cfgMap{
			"static_host_map": cfgMap{
				"10.128.0.10": []string{"198.51.100.10:4242"},
				"10.128.0.11": []string{"198.51.100.11:4242"},
			},
			"lighthouse": cfgMap{
				"hosts":    []string{"10.128.0.10", "10.128.0.11"},
				"interval": 60,
			},
			"handshakes": cfgMap{
				"try_interval": "100ms",
				"retries":      5,
			},
		})
		nodeB := env.addNode(t, "b", "10.128.0.2/24", "198.51.100.2", 4242, cfgMap{
			"static_host_map": cfgMap{
				"10.128.0.10": []string{"198.51.100.10:4242"},
				"10.128.0.11": []string{"198.51.100.11:4242"},
			},
			"lighthouse": cfgMap{
				"hosts":    []string{"10.128.0.10", "10.128.0.11"},
				"interval": 60,
			},
		})

		env.startAll(t)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if nodeA.ctrl.HasTunnel(lh1.vpnAddr) && nodeA.ctrl.HasTunnel(lh2.vpnAddr) &&
				nodeB.ctrl.HasTunnel(lh1.vpnAddr) && nodeB.ctrl.HasTunnel(lh2.vpnAddr) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !nodeA.ctrl.HasTunnel(lh1.vpnAddr) || !nodeB.ctrl.HasTunnel(lh1.vpnAddr) ||
			!nodeA.ctrl.HasTunnel(lh2.vpnAddr) || !nodeB.ctrl.HasTunnel(lh2.vpnAddr) {
			t.Fatalf("failed to establish tunnels to both lighthouses")
		}
		time.Sleep(150 * time.Millisecond)

		partitionPair(env.vnet, nodeA, nodeB, true)
		env.vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			if info.From == lh2.privAP && info.To == nodeA.privAP {
				var h header.H
				if err := h.Parse(info.Data); err == nil && h.Type == header.LightHouse {
					return wiretest.PacketAction{}.Delay(20 * time.Millisecond)
				}
			}
			return wiretest.PacketAction{}
		})

		nodeA.ctrl.InjectTunPacket(buildUDPPacket(nodeA.vpnAddr, 12345, nodeB.vpnAddr, 80, []byte("ping")))

		deadline = time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(nodeA.logs.String(), "Handshake timed out") {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		sentLines := 0
		for _, line := range strings.Split(nodeA.logs.String(), "\n") {
			if strings.Contains(line, `vpnAddrs=[10.128.0.2]`) &&
				strings.Contains(line, `msg="Handshake message sent"`) {
				sentLines++
			}
		}
		if sentLines < 5 {
			t.Errorf("handshake sent only %d stage-1 packets despite retries=5", sentLines)
		}
	})

	t.Run("relay_only_skips_immediate_trigger", func(t *testing.T) {
		env := newMeshEnv(t, 102)
		defer env.closeAll()

		lh := env.addNode(t, "lh", "10.128.0.10/24", "198.51.100.10", 4242, cfgMap{
			"lighthouse": cfgMap{"am_lighthouse": true},
			"relay":      cfgMap{"am_relay": true, "use_relays": false},
		})
		aNode := env.addNode(t, "a", "10.128.0.1/24", "198.51.100.1", 4242, cfgMap{
			"static_host_map": cfgMap{"10.128.0.10": []string{"198.51.100.10:4242"}},
			"lighthouse": cfgMap{
				"hosts":    []string{"10.128.0.10"},
				"interval": 60,
				"remote_allow_list": cfgMap{
					"0.0.0.0/0":        false,
					"198.51.100.10/32": true,
				},
			},
			"relay": cfgMap{"use_relays": true},
			"handshakes": cfgMap{
				"try_interval": "500ms",
				"retries":      5,
			},
		})
		cNode := env.addNode(t, "c", "10.128.0.2/24", "198.51.100.2", 4242, cfgMap{
			"static_host_map": cfgMap{"10.128.0.10": []string{"198.51.100.10:4242"}},
			"lighthouse": cfgMap{
				"hosts":    []string{"10.128.0.10"},
				"interval": 60,
			},
			"relay": cfgMap{"use_relays": true, "relays": []string{"10.128.0.10"}},
		})

		env.startAll(t)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if aNode.ctrl.HasTunnel(lh.vpnAddr) && cNode.ctrl.HasTunnel(lh.vpnAddr) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !aNode.ctrl.HasTunnel(lh.vpnAddr) || !cNode.ctrl.HasTunnel(lh.vpnAddr) {
			t.Fatalf("failed to connect to lighthouse")
		}
		time.Sleep(150 * time.Millisecond)

		start := time.Now()
		aNode.ctrl.InjectTunPacket(buildUDPPacket(aNode.vpnAddr, 1111, cNode.vpnAddr, 2222, []byte("via-relay")))
		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(aNode.logs.String(), "Attempt to relay through hosts") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		elapsed := time.Since(start)
		if elapsed >= 450*time.Millisecond {
			t.Errorf("relay-only HostQueryReply did not trigger StartRelays immediately (waited %v)", elapsed)
		}
	})
}

// Plain fault + invariant (relay_manager_test.go:104-106):
// A legitimate delayed/retransmitted CreateRelayRequest arriving after relay R has
// already marked C's ForwardingType relay Established unconditionally resets it back
// to Requested (relay_manager.go:558), dropping live A->R->C traffic at
// outside.go:219 -> hostmap.go:623 ("unable to find host with relay").
func TestRelayRetransmitDowngradesEstablished(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in slackhq/nebula v1.12.0 (https://github.com/slackhq/nebula/issues/2178): delayed CreateRelayRequest downgrades Established forwarding relay back to Requested and drops live traffic")
	}

	env := newMeshEnv(t, 202)
	defer env.closeAll()

	rNode := env.addNode(t, "r", "10.128.0.128/24", "198.51.100.128", 4242, cfgMap{
		"relay": cfgMap{"am_relay": true, "use_relays": false},
	})
	aNode := env.addNode(t, "a", "10.128.0.1/24", "198.51.100.1", 4242, cfgMap{
		"relay": cfgMap{"use_relays": true, "relays": []string{"10.128.0.128"}},
		"handshakes": cfgMap{
			"try_interval": "100ms",
			"retries":      10,
		},
	})
	cNode := env.addNode(t, "c", "10.128.0.2/24", "198.51.100.2", 4242, cfgMap{
		"relay": cfgMap{"use_relays": true, "relays": []string{"10.128.0.128"}},
	})

	aNode.ctrl.InjectLightHouseAddr(rNode.vpnAddr, rNode.privAP)
	cNode.ctrl.InjectLightHouseAddr(rNode.vpnAddr, rNode.privAP)
	aNode.ctrl.InjectRelays(cNode.vpnAddr, []netip.Addr{rNode.vpnAddr})
	partitionPair(env.vnet, aNode, cNode, true)

	var rToACtrl, aToRCtrl, rToCCtrl atomic.Int32
	env.vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		var h header.H
		if err := h.Parse(info.Data); err != nil || h.Type != header.Control {
			return wiretest.PacketAction{}
		}
		if info.From == rNode.privAP && info.To == aNode.privAP {
			if rToACtrl.Add(1) == 1 {
				return wiretest.PacketAction{}.Delay(350 * time.Millisecond)
			}
		}
		if info.From == aNode.privAP && info.To == rNode.privAP {
			if aToRCtrl.Add(1) == 2 {
				return wiretest.PacketAction{}.Delay(500 * time.Millisecond)
			}
		}
		if info.From == rNode.privAP && info.To == cNode.privAP {
			if rToCCtrl.Add(1) == 2 {
				return wiretest.PacketAction{}.Delay(600 * time.Millisecond)
			}
		}
		return wiretest.PacketAction{}
	})

	env.startAll(t)

	aNode.ctrl.InjectTunPacket(buildUDPPacket(aNode.vpnAddr, 1000, rNode.vpnAddr, 2000, []byte("warmA")))
	cNode.ctrl.InjectTunPacket(buildUDPPacket(cNode.vpnAddr, 1000, rNode.vpnAddr, 2000, []byte("warmC")))
	waitTunPayload(rNode, 2*time.Second)
	waitTunPayload(rNode, 2*time.Second)

	aNode.ctrl.InjectTunPacket(buildUDPPacket(aNode.vpnAddr, 1111, cNode.vpnAddr, 2222, []byte("before-reorder")))
	if _, ok := waitTunPayload(cNode, 2*time.Second); !ok {
		t.Fatalf("C never received initial relayed packet")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Count(rNode.logs.String(), "msg=handleCreateRelayRequest") >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if strings.Count(rNode.logs.String(), "msg=handleCreateRelayRequest") < 2 {
		t.Fatalf("delayed CreateRelayRequest #2 did not reach R (aToRCtrl=%d)", aToRCtrl.Load())
	}

	aNode.ctrl.InjectTunPacket(buildUDPPacket(aNode.vpnAddr, 1111, cNode.vpnAddr, 2222, []byte("during-downgrade")))
	gotDuring := false
	if p, ok := waitTunPayload(cNode, 250*time.Millisecond); ok {
		if pl, ok := extractUDPPayload(p); ok && bytes.Contains(pl, []byte("during-downgrade")) {
			gotDuring = true
		}
	}

	rLogs := filterLines(rNode.logs.String(), "CreateRelay", "unable to find host with relay", "Failed")
	if !gotDuring || strings.Contains(rLogs, "unable to find host with relay") {
		t.Errorf("live A->R->C packet dropped (gotDuring=%v) after delayed CreateRelayRequest #2 downgraded Established forwarding relay:\n%s", gotDuring, rLogs)
	}
}
