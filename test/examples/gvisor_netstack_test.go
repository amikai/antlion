package examples_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/modbustest"
	"github.com/amikai/antlion/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gvisor.dev/gvisor/pkg/buffer"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/channel"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/icmp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
	"gvisor.dev/gvisor/pkg/waiter"
)

const netstackWirePort = 9000

// Cloud showcase 1: real TCP RTO retransmission across a 5-second partition
// plus 32 KiB streaming through Gilbert-Elliott burst packet loss.
func TestGVisorNetstackCloudTCPPartitionAndBurstLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(7)
		t.Cleanup(func() { _ = vnet.Close() })
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 10 * time.Millisecond,
		})

		srv := newNetstackNode(t)
		srvNIC, srvIP, _ := srv.addNIC(t, vnet, "10.0.1.1/24", true)
		cli := newNetstackNode(t)
		_, cliIP, _ := cli.addNIC(t, vnet, "10.0.1.2/24", true)

		srvAddr := tcpip.FullAddress{NIC: srvNIC, Addr: srvIP, Port: 8080}
		ln, err := gonet.ListenTCP(srv.stack, srvAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		var srvWG sync.WaitGroup
		t.Cleanup(srvWG.Wait)
		srvWG.Go(func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = io.Copy(conn, conn)
		})

		conn, err := gonet.DialContextTCP(t.Context(), cli.stack, srvAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		// Phase 1: 5-second bidirectional partition mid-connection. Unlike a
		// synthetic HealReset, real TCP retransmits across RTO and survives.
		srvNetIP := &net.IPAddr{IP: srvIP.AsSlice()}
		cliNetIP := &net.IPAddr{IP: cliIP.AsSlice()}
		vnet.SetPartition(cliNetIP, srvNetIP, true)
		vnet.SetPartition(srvNetIP, cliNetIP, true)

		partMsg := []byte("survives-partition-via-real-tcp-retransmit")
		_, err = conn.Write(partMsg)
		require.NoError(t, err)

		time.Sleep(5 * time.Second)
		vnet.HealAll()

		gotPart := make([]byte, len(partMsg))
		_, err = io.ReadFull(conn, gotPart)
		require.NoError(t, err)
		assert.Equal(t, partMsg, gotPart)
		assert.Positive(t, vnet.PacketStats().Partitioned, "expected TCP retransmissions to hit the partition")
		assert.Positive(t, cli.stack.Stats().TCP.Retransmits.Value(), "expected real TCP RTO retransmissions")

		// Phase 2: Gilbert-Elliott burst loss and packet reordering on the
		// underlying wire while streaming 32 KiB over the same TCP connection.
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 25 * time.Millisecond,
			BurstLoss: wiretest.GilbertElliottConfig{
				GoodToBad:    0.15,
				BadToGood:    0.50,
				GoodDropRate: 0.02,
				BadDropRate:  0.40,
			},
		})

		payload := make([]byte, 32<<10)
		for i := range payload {
			payload[i] = byte((i*31 + 17) % 251)
		}

		writeErr := make(chan error, 1)
		go func() {
			_, werr := conn.Write(payload)
			writeErr <- werr
		}()

		echoed := make([]byte, len(payload))
		_, err = io.ReadFull(conn, echoed)
		require.NoError(t, err)
		require.NoError(t, <-writeErr)
		assert.Equal(t, payload, echoed)
		assert.Positive(t, vnet.PacketStats().Dropped, "expected wire packet drops during burst loss")

		require.NoError(t, conn.Close())
		require.NoError(t, ln.Close())
	})
}

// Cloud showcase 2: Path MTU Discovery (PMTUD) blackhole — small /health HTTP
// probes stay green while an 8 KiB /query response silently stalls in flight
// because middlebox packets over 1000 bytes are dropped without ICMP feedback.
func TestGVisorNetstackCloudPMTUDBlackhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(19)
		t.Cleanup(func() { _ = vnet.Close() })
		vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: 2 * time.Millisecond})

		srv := newNetstackNode(t)
		srvNIC, srvIP, _ := srv.addNIC(t, vnet, "10.0.2.1/24", true)
		cli := newNetstackNode(t)
		_, _, _ = cli.addNIC(t, vnet, "10.0.2.2/24", true)

		srvAddr := tcpip.FullAddress{NIC: srvNIC, Addr: srvIP, Port: 80}
		ln, err := gonet.ListenTCP(srv.stack, srvAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)

		bigBody := bytes.Repeat([]byte("row=ok\n"), 1200) // ~8.4 KiB -> forces full ~1500B IP packets
		mux := http.NewServeMux()
		mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		})
		mux.HandleFunc("/query", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(bigBody)
		})
		httpSrv := &http.Server{Handler: mux}
		var srvWG sync.WaitGroup
		srvWG.Go(func() { _ = httpSrv.Serve(ln) })
		t.Cleanup(func() {
			_ = httpSrv.Close()
			_ = ln.Close()
			srvWG.Wait()
		})

		httpClient := &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
					ap := netip.MustParseAddrPort(addr)
					return gonet.DialContextTCP(ctx, cli.stack, tcpip.FullAddress{
						Addr: ap.Addr(),
						Port: ap.Port(),
					}, ipv4.ProtocolNumber)
				},
			},
		}
		t.Cleanup(httpClient.CloseIdleConnections)

		// Install a silent 1000-byte PMTUD blackhole on the wire.
		removePMTUD := vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
			if len(info.Data) > 1000 {
				return wiretest.PacketAction{}.Drop()
			}
			return wiretest.PacketAction{}
		})

		// /health fits well under 1000 bytes -> stays completely healthy!
		healthCtx, cancelHealth := context.WithTimeout(t.Context(), time.Second)
		defer cancelHealth()
		req, err := http.NewRequestWithContext(healthCtx, http.MethodGet, "http://10.0.2.1:80/health", nil)
		require.NoError(t, err)
		resp, err := httpClient.Do(req)
		require.NoError(t, err)
		healthBody, err := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		assert.Equal(t, "ok", string(healthBody))

		// /query emits full-MSS IP packets (>1000 bytes) -> silently blackholed until timeout.
		queryCtx, cancelQuery := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancelQuery()
		qReq, err := http.NewRequestWithContext(queryCtx, http.MethodGet, "http://10.0.2.1:80/query", nil)
		require.NoError(t, err)
		qResp, err := httpClient.Do(qReq)
		if err == nil {
			_, err = io.ReadAll(qResp.Body)
			_ = qResp.Body.Close()
		}
		require.Error(t, err)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Positive(t, vnet.PacketStats().Dropped, "expected oversized IP packets to be blackholed")
		assert.Positive(t, srv.stack.Stats().TCP.Retransmits.Value(), "expected server TCP to retransmit blackholed segments")

		// Lift the MTU blackhole; the exact same /query now succeeds intact.
		removePMTUD()
		httpClient.CloseIdleConnections()

		okCtx, cancelOK := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancelOK()
		qReq2, err := http.NewRequestWithContext(okCtx, http.MethodGet, "http://10.0.2.1:80/query", nil)
		require.NoError(t, err)
		qResp2, err := httpClient.Do(qReq2)
		require.NoError(t, err)
		gotBig, err := io.ReadAll(qResp2.Body)
		require.NoError(t, qResp2.Body.Close())
		require.NoError(t, err)
		assert.Equal(t, bigBody, gotBig)
	})
}

// Cloud showcase 3: wire bit-flips are rejected by real IPv4/UDP checksum
// validation in netstack rather than delivered as corrupted application bytes.
func TestGVisorNetstackCloudUDPChecksumDropsCorruptWire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(42)
		t.Cleanup(func() { _ = vnet.Close() })
		vnet.SetPacketConfig(wiretest.PacketConfig{
			MinDelay:    time.Millisecond,
			CorruptRate: 1.0,
		})

		srv := newNetstackNode(t)
		srvNIC, srvIP, _ := srv.addNIC(t, vnet, "10.0.1.1/24", true)
		cli := newNetstackNode(t)
		_, _, _ = cli.addNIC(t, vnet, "10.0.1.2/24", true)

		srvAddr := tcpip.FullAddress{NIC: srvNIC, Addr: srvIP, Port: 5000}
		srvConn, err := gonet.DialUDP(srv.stack, &srvAddr, nil, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = srvConn.Close() })

		cliConn, err := gonet.DialUDP(cli.stack, nil, &srvAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cliConn.Close() })

		for range 4 {
			_, err = cliConn.Write([]byte("integrity-protected-datagram"))
			require.NoError(t, err)
		}

		require.NoError(t, srvConn.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		buf := make([]byte, 128)
		_, _, err = srvConn.ReadFrom(buf)
		require.Error(t, err)
		var ne net.Error
		require.ErrorAs(t, err, &ne)
		assert.True(t, ne.Timeout(), "expected read timeout after checksum drops, got %v", err)
		assert.Equal(t, uint64(4), vnet.PacketStats().Corrupted)

		ipMalformed := srv.stack.Stats().IP.MalformedPacketsReceived.Value()
		udpBadSum := srv.stack.Stats().UDP.ChecksumErrors.Value()
		assert.Positive(t, ipMalformed+udpBadSum, "expected netstack IP/UDP checksum validation to reject corrupted packets")

		vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: time.Millisecond})
		want := []byte("clean-datagram")
		_, err = cliConn.Write(want)
		require.NoError(t, err)

		require.NoError(t, srvConn.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		n, _, err := srvConn.ReadFrom(buf)
		require.NoError(t, err)
		assert.Equal(t, want, buf[:n])
	})
}

// OT showcase 1: dual-NIC industrial gateway bridging physically isolated IT
// and OT networks, surviving IT outage while polling a real Modbus TCP PLC,
// handling a real TCP RST when the PLC power-cycles and loses TCP state, and
// confirming OT broadcasts never leak onto the IT network.
func TestGVisorNetstackOTDualNICGatewayAndPLCReboot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		itNet := wiretest.NewNet(101)
		t.Cleanup(func() { _ = itNet.Close() })
		itNet.SetPacketConfig(wiretest.PacketConfig{MinDelay: 5 * time.Millisecond})

		otNet := wiretest.NewNet(202)
		t.Cleanup(func() { _ = otNet.Close() })
		otNet.SetPacketConfig(wiretest.PacketConfig{MinDelay: time.Millisecond})

		// Dual-NIC gateway: NIC 1 on IT (10.10.0.1/24), NIC 2 on OT (192.168.10.1/24).
		gateway := newNetstackNode(t)
		_, gwITIP, _ := gateway.addNIC(t, itNet, "10.10.0.1/24", false)
		_, _, _ = gateway.addNIC(t, otNet, "192.168.10.1/24", false)

		// Cloud collector on IT network.
		cloud := newNetstackNode(t)
		cloudNIC, cloudIP, _ := cloud.addNIC(t, itNet, "10.10.0.10/24", false)

		// Start PLC on OT network backed by antlion's modbustest.Server.
		plcHost := otNet.NewHost("192.168.10.20/24")
		startPLC := func(regVal uint16) (*netstackNode, *modbustest.Server) {
			node := newNetstackNode(t)
			nic, ip, _ := node.attachHost(t, otNet, plcHost, "192.168.10.20/24", false)
			ln, err := gonet.ListenTCP(node.stack, tcpip.FullAddress{NIC: nic, Addr: ip, Port: 502}, ipv4.ProtocolNumber)
			require.NoError(t, err)
			mb := modbustest.NewUnstartedServer(t)
			mb.Listener = ln
			mb.SetHoldingRegisters(0, regVal)
			mb.Start()
			return node, mb
		}

		plc1, mb1 := startPLC(2450) // 24.50 C before reboot
		plcAddr := tcpip.FullAddress{Addr: netip.MustParseAddr("192.168.10.20"), Port: 502}

		// Gateway opens persistent Modbus TCP connection to PLC.
		mbConn, err := gonet.DialContextTCP(t.Context(), gateway.stack, plcAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = mbConn.Close() })

		// 1) Cut the IT network completely (WAN/4G outage): OT Modbus control keeps working.
		itNet.SetPartition(&net.IPAddr{IP: gwITIP.AsSlice()}, &net.IPAddr{IP: cloudIP.AsSlice()}, true)
		itNet.SetPartition(&net.IPAddr{IP: cloudIP.AsSlice()}, &net.IPAddr{IP: gwITIP.AsSlice()}, true)

		reg, err := modbusReadSingleHoldingReg(mbConn, 1, 0)
		require.NoError(t, err)
		assert.Equal(t, uint16(2450), reg)

		// 2) Power-cycle the PLC: disconnect its virtual cable first so no FIN
		// escapes to the gateway, stop the old Modbus server and stack, then
		// boot a fresh stack on the same IP.
		plc1.disconnectWire()
		mb1.Close()
		plc1.close()
		plc2, mb2 := startPLC(2610) // 26.10 C after reboot
		t.Cleanup(func() {
			mb2.Close()
			plc2.close()
		})

		// Polling on the Gateway's stale connection hits the rebooted PLC's fresh
		// TCP stack, which emits a genuine TCP RST (ECONNRESET) without synthetic Reset().
		_, err = modbusReadSingleHoldingReg(mbConn, 2, 0)
		require.Error(t, err)
		assert.True(t,
			errors.Is(err, syscall.ECONNRESET) || strings.Contains(err.Error(), "reset"),
			"expected real TCP RST from rebooted PLC stack, got %v", err,
		)
		_ = mbConn.Close()

		// Gateway reconnects cleanly and reads the post-reboot register value.
		mbConn2, err := gonet.DialContextTCP(t.Context(), gateway.stack, plcAddr, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = mbConn2.Close() })

		regAfter, err := modbusReadSingleHoldingReg(mbConn2, 3, 0)
		require.NoError(t, err)
		assert.Equal(t, uint16(2610), regAfter)

		// 3) Verify physical IT/OT isolation: an OT subnet broadcast (with real
		// SO_BROADCAST enabled) reaches PLC2 on otNet and never leaks to IT.
		itNet.HealAll()
		cloudUDPAddr := tcpip.FullAddress{NIC: cloudNIC, Port: 47808}
		cloudUDP, err := gonet.DialUDP(cloud.stack, &cloudUDPAddr, nil, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cloudUDP.Close() })

		plcUDPAddr := tcpip.FullAddress{NIC: 1, Port: 47808}
		plcUDP, err := gonet.DialUDP(plc2.stack, &plcUDPAddr, nil, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = plcUDP.Close() })

		var gwWQ waiter.Queue
		gwEP, tcpipErr := gateway.stack.NewEndpoint(udp.ProtocolNumber, ipv4.ProtocolNumber, &gwWQ)
		require.Nil(t, tcpipErr)
		gwEP.SocketOptions().SetBroadcast(true)
		require.Nil(t, gwEP.Bind(tcpip.FullAddress{NIC: 2, Addr: netip.MustParseAddr("192.168.10.1")}))
		gwOTUDP := gonet.NewUDPConn(&gwWQ, gwEP)
		t.Cleanup(func() { _ = gwOTUDP.Close() })

		_, err = gwOTUDP.WriteTo([]byte("bacnet-who-is"), &net.UDPAddr{IP: net.IPv4(192, 168, 10, 255), Port: 47808})
		require.NoError(t, err)

		buf := make([]byte, 64)
		require.NoError(t, plcUDP.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		n, _, err := plcUDP.ReadFrom(buf)
		require.NoError(t, err)
		assert.Equal(t, "bacnet-who-is", string(buf[:n]))

		require.NoError(t, cloudUDP.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
		_, _, err = cloudUDP.ReadFrom(buf)
		require.Error(t, err)
		var ne net.Error
		require.ErrorAs(t, err, &ne)
		assert.True(t, ne.Timeout(), "OT broadcast must not leak onto IT network")
	})
}

// OT showcase 2: real IPv4 multicast (224.0.0.251:5353) device discovery over
// netstack + wiretest, simulating broken switch IGMP snooping (one-way reply
// drop from PLC-B) and full recovery after heal.
func TestGVisorNetstackOTMulticastDiscoveryAndOneWayIGMP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(303)
		t.Cleanup(func() { _ = vnet.Close() })
		vnet.SetPacketConfig(wiretest.PacketConfig{MinDelay: 2 * time.Millisecond})

		mcastGroup := netip.MustParseAddr("224.0.0.251")
		const mcastPort = 5353

		startDevice := func(ipCIDR, name string) (netip.Addr, func()) {
			node := newNetstackNode(t)
			nic, ip, host := node.addNIC(t, vnet, ipCIDR, true)
			node.joinMulticast(t, nic, host, mcastGroup)

			conn, err := gonet.DialUDP(node.stack, &tcpip.FullAddress{NIC: nic, Port: mcastPort}, nil, ipv4.ProtocolNumber)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Go(func() {
				buf := make([]byte, 256)
				mcastDst := &net.UDPAddr{IP: mcastGroup.AsSlice(), Port: mcastPort}
				for {
					n, _, err := conn.ReadFrom(buf)
					if err != nil {
						return
					}
					if string(buf[:n]) == "DISCOVER?_opcua-tcp" {
						_, _ = conn.WriteTo([]byte("ANNOUNCE:"+name), mcastDst)
					}
				}
			})
			return ip, func() {
				_ = conn.Close()
				wg.Wait()
			}
		}

		plcAIP, stopA := startDevice("192.168.20.11/24", "plc-line1.local")
		t.Cleanup(stopA)
		plcBIP, stopB := startDevice("192.168.20.12/24", "plc-line2.local")
		t.Cleanup(stopB)

		scanner := newNetstackNode(t)
		scanNIC, scanIP, scanHost := scanner.addNIC(t, vnet, "192.168.20.50/24", true)
		scanner.joinMulticast(t, scanNIC, scanHost, mcastGroup)

		scanConn, err := gonet.DialUDP(scanner.stack, &tcpip.FullAddress{NIC: scanNIC, Port: mcastPort}, nil, ipv4.ProtocolNumber)
		require.NoError(t, err)
		t.Cleanup(func() { _ = scanConn.Close() })

		discover := func() []string {
			mcastDst := &net.UDPAddr{IP: mcastGroup.AsSlice(), Port: mcastPort}
			_, err := scanConn.WriteTo([]byte("DISCOVER?_opcua-tcp"), mcastDst)
			require.NoError(t, err)

			require.NoError(t, scanConn.SetReadDeadline(time.Now().Add(150*time.Millisecond)))
			var found []string
			buf := make([]byte, 256)
			for {
				n, _, err := scanConn.ReadFrom(buf)
				if err != nil {
					break
				}
				if name, ok := strings.CutPrefix(string(buf[:n]), "ANNOUNCE:"); ok && !slices.Contains(found, name) {
					found = append(found, name)
				}
			}
			slices.Sort(found)
			return found
		}

		// Simulate broken switch IGMP snooping: PLC-B hears the query, but its
		// multicast replies are dropped on the return path to the scanner.
		_ = plcAIP
		vnet.SetPartition(&net.IPAddr{IP: plcBIP.AsSlice()}, &net.IPAddr{IP: scanIP.AsSlice()}, true)

		assert.Equal(t, []string{"plc-line1.local"}, discover())

		// Fix the switch rule: both PLCs are now discovered over real IPv4 multicast.
		vnet.HealAll()
		assert.Equal(t, []string{"plc-line1.local", "plc-line2.local"}, discover())
	})
}

func modbusReadSingleHoldingReg(conn net.Conn, txID, addr uint16) (uint16, error) {
	req := modbustest.Frame{
		Header: modbustest.MBAPHeader{
			TransactionID: txID,
			ProtocolID:    modbustest.ProtocolIDModbus,
			UnitID:        1,
		},
		Function: modbustest.FuncReadHoldingRegisters,
		Data:     []byte{byte(addr >> 8), byte(addr), 0x00, 0x01},
	}
	raw, err := req.MarshalBinary()
	if err != nil {
		return 0, err
	}
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(raw); err != nil {
		return 0, err
	}
	var hdrBuf [modbustest.MBAPHeaderLength]byte
	if _, err := io.ReadFull(conn, hdrBuf[:]); err != nil {
		return 0, err
	}
	hdr, err := modbustest.ParseMBAPHeader(hdrBuf[:])
	if err != nil {
		return 0, err
	}
	body := make([]byte, int(hdr.Length)-1)
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, err
	}
	resp, err := modbustest.ParseFrame(append(hdrBuf[:], body...))
	if err != nil {
		return 0, err
	}
	if resp.IsException() || len(resp.Data) != 3 || resp.Data[0] != 2 {
		return 0, fmt.Errorf("unexpected modbus reply: func=0x%02x data=%x", resp.Function, resp.Data)
	}
	return binary.BigEndian.Uint16(resp.Data[1:3]), nil
}

type netstackNode struct {
	stack   *stack.Stack
	nextNIC tcpip.NICID
	routes  []tcpip.Route
	stopFns []func()
	closed  bool
}

func newNetstackNode(t *testing.T) *netstackNode {
	t.Helper()
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol, icmp.NewProtocol4},
		Clock:              tcpip.NewStdClock(),
	})
	node := &netstackNode{stack: s, nextNIC: 1}
	t.Cleanup(node.close)
	return node
}

func (n *netstackNode) addNIC(t *testing.T, vnet *wiretest.Net, cidr string, defaultRoute bool) (tcpip.NICID, netip.Addr, *wiretest.Host) {
	t.Helper()
	host := vnet.NewHost(cidr)
	return n.attachHost(t, vnet, host, cidr, defaultRoute)
}

func (n *netstackNode) attachHost(t *testing.T, vnet *wiretest.Net, host *wiretest.Host, cidr string, defaultRoute bool) (tcpip.NICID, netip.Addr, *wiretest.Host) {
	t.Helper()
	prefix := netip.MustParsePrefix(cidr)
	ip := prefix.Addr()
	nicID := n.nextNIC
	n.nextNIC++

	wireEP := host.MustListenPacket("udp", netip.AddrPortFrom(ip, netstackWirePort).String())
	linkEP := channel.New(256, 1500, "")
	require.Nil(t, n.stack.CreateNIC(nicID, linkEP))
	require.Nil(t, n.stack.AddProtocolAddress(nicID, tcpip.ProtocolAddress{
		Protocol:          ipv4.ProtocolNumber,
		AddressWithPrefix: prefix,
	}, stack.AddressProperties{}))

	n.routes = append(n.routes, tcpip.Route{Destination: prefix.Masked(), NIC: nicID})
	if defaultRoute {
		n.routes = append(n.routes, tcpip.Route{Destination: header.IPv4EmptySubnet, NIC: nicID})
	}
	n.stack.SetRouteTable(n.routes)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// Outbound: netstack raw IPv4 packets -> wiretest PacketEndpoint.
	wg.Go(func() {
		for {
			pkt := linkEP.ReadContext(ctx)
			if pkt == nil {
				return
			}
			view := pkt.ToView()
			raw := view.AsSlice()
			pkt.DecRef()
			if len(raw) >= header.IPv4MinimumSize && header.IPVersion(raw) == header.IPv4Version {
				dst := netip.AddrFrom4([4]byte(raw[16:20]))
				_, _ = wireEP.WriteTo(raw, &net.UDPAddr{IP: dst.AsSlice(), Port: netstackWirePort})
			}
			view.Release()
		}
	})

	// Inbound: wiretest PacketEndpoint -> netstack LinkEndpoint.
	wg.Go(func() {
		buf := make([]byte, 65536)
		for {
			nBytes, _, err := wireEP.ReadFrom(buf)
			if err != nil {
				return
			}
			if nBytes < header.IPv4MinimumSize {
				continue
			}
			pkt := stack.NewPacketBuffer(stack.PacketBufferOptions{
				Payload: buffer.MakeWithData(bytes.Clone(buf[:nBytes])),
			})
			linkEP.InjectInbound(header.IPv4ProtocolNumber, pkt)
			pkt.DecRef()
		}
	})

	n.stopFns = append(n.stopFns, func() {
		cancel()
		_ = wireEP.Close()
		linkEP.Close()
		wg.Wait()
	})
	return nicID, ip, host
}

func (n *netstackNode) joinMulticast(t *testing.T, nicID tcpip.NICID, host *wiretest.Host, group netip.Addr) {
	t.Helper()
	require.NoError(t, host.JoinGroup(group))
	require.Nil(t, n.stack.JoinGroup(ipv4.ProtocolNumber, nicID, group))
}

func (n *netstackNode) disconnectWire() {
	for _, stop := range n.stopFns {
		stop()
	}
	n.stopFns = nil
}

func (n *netstackNode) close() {
	if n.closed {
		return
	}
	n.closed = true
	n.disconnectWire()
	n.stack.Close()
	n.stack.Wait()
}
