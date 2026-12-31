package explore_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/dnstest"
	"github.com/amikai/antlion/internal/leaktest"
	"github.com/amikai/antlion/modbustest"
	"github.com/amikai/antlion/snmptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

func TestModbusTCPFailBeforeVsFailAfterAndArmedConnDrop(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	readHoldingReg0 := func(conn net.Conn, txID uint16) (uint16, error) {
		pdu := []byte{0x00, 0x00, 0x00, 0x01}
		req := modbustest.Frame{
			Header: modbustest.MBAPHeader{
				TransactionID: txID,
				ProtocolID:    0,
				Length:        uint16(1 + 1 + len(pdu)),
				UnitID:        1,
			},
			Function: modbustest.FuncReadHoldingRegisters,
			Data:     pdu,
		}
		wire, err := req.MarshalBinary()
		if err != nil {
			return 0, err
		}
		if _, err := conn.Write(wire); err != nil {
			return 0, err
		}
		resp, _, err := modbustest.ReadFrame(conn, modbustest.MaxPDULength)
		if err != nil {
			return 0, err
		}
		if resp.IsException() || len(resp.Data) < 3 {
			return 0, fmt.Errorf("unexpected read response: %+v", resp)
		}
		return binary.BigEndian.Uint16(resp.Data[1:3]), nil
	}

	writeSingleReg0 := func(conn net.Conn, txID, val uint16) error {
		var pdu [4]byte
		binary.BigEndian.PutUint16(pdu[0:2], 0)
		binary.BigEndian.PutUint16(pdu[2:4], val)
		req := modbustest.Frame{
			Header: modbustest.MBAPHeader{
				TransactionID: txID,
				ProtocolID:    0,
				Length:        uint16(1 + 1 + len(pdu)),
				UnitID:        1,
			},
			Function: modbustest.FuncWriteSingleRegister,
			Data:     pdu[:],
		}
		wire, err := req.MarshalBinary()
		if err != nil {
			return err
		}
		if _, err := conn.Write(wire); err != nil {
			return err
		}
		resp, _, err := modbustest.ReadFrame(conn, modbustest.MaxPDULength)
		if err != nil {
			return err
		}
		if resp.IsException() {
			return fmt.Errorf("modbus exception: %v", resp.Exception())
		}
		return nil
	}

	runScenario := func(x *explore.T, idempotent bool) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		x.AttachNet(vnet)

		rawLn := vnet.MustListen("tcp", "10.0.0.2:502")
		srv := modbustest.NewUnstartedServer(x)
		srv.Listener = x.WrapListener(rawLn, "srv:write")
		srv.SetHoldingRegisters(0, 5)

		hitBefore := x.Goal("modbus-write-fail-before")
		hitAfter := x.Goal("modbus-write-fail-after")

		srv.SetOnRequest(func(ex *modbustest.Exchange) {
			if ex.Request.Function != modbustest.FuncWriteSingleRegister {
				return
			}
			switch x.Op("modbus:write") {
			case explore.OpFailBefore:
				hitBefore.Reach()
				ex.Drop()
				ex.CloseConn = true
			case explore.OpFailAfter:
				hitAfter.Reach()
				x.DropReplyConn(ex.RemoteAddr, wiretest.DropReset)
			}
		})
		srv.Start()

		dial := vnet.NewHost("10.0.0.10")
		var txID uint16

		var targetVal uint16
		haveTarget := false

		var lastErr error
		for attempt := range 4 {
			conn, err := dial.DialContext(x.Context(), "tcp", srv.Addr)
			if err != nil {
				lastErr = err
				continue
			}
			if !idempotent || !haveTarget {
				txID++
				cur, rErr := readHoldingReg0(conn, txID)
				if rErr != nil {
					_ = conn.Close()
					lastErr = rErr
					continue
				}
				targetVal = cur + 10
				haveTarget = true
			}
			txID++
			wErr := writeSingleReg0(conn, txID, targetVal)
			_ = conn.Close()
			if wErr == nil {
				lastErr = nil
				break
			}
			lastErr = fmt.Errorf("attempt %d: %w", attempt+1, wErr)
		}
		if lastErr != nil {
			x.Fatalf("modbus client exhausted retries: %v", lastErr)
		}
		got := srv.HoldingRegisters(0, 1)[0]
		if got != 15 {
			x.Fatalf("holding register[0] = %d, want 15", got)
		}
	}

	_, err := explore.Check(t, func(x *explore.T) {
		runScenario(x, false)
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("buggy modbus client err = %v, want *explore.Error", err)
	}
	f := expErr.Failures[0]
	if f.Plan.String() != "modbus:write@1=fail-after" {
		t.Fatalf("buggy modbus Plan = %q, want \"modbus:write@1=fail-after\"\n%s", f.Plan, expErr)
	}
	srvWrites := 0
	for _, ev := range f.Trace {
		if ev.Site == "srv:write" {
			srvWrites++
		}
	}
	if srvWrites != 3 {
		t.Fatalf("srv:write trace count = %d, want 3 (4th dropped reply skipped by armedConnDrop); trace=%+v", srvWrites, f.Trace)
	}

	repReplay, errReplay := explore.Check(t, func(x *explore.T) {
		runScenario(x, false)
	}, explore.WithReplay("modbus:write@1=fail-after"))
	if errReplay == nil || repReplay.Runs != 1 {
		t.Fatalf("replay = (runs=%d, err=%v), want 1 failing run", repReplay.Runs, errReplay)
	}

	repFixed := explore.Run(t, func(x *explore.T) {
		runScenario(x, true)
	})
	if repFixed.Sometimes["modbus-write-fail-before"].TrueCount == 0 ||
		repFixed.Sometimes["modbus-write-fail-after"].TrueCount == 0 {
		t.Fatalf("Sometimes stats = %+v, want both FailBefore and FailAfter goals reached", repFixed.Sometimes)
	}
}

func TestSNMPUDPFailBeforeVsFailAfterAndDropReplyPacketDedup(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	const targetOID = "1.3.6.1.2.1.1.5.0"

	sendSNMP := func(ctx context.Context, dial *wiretest.Host, addr string, pkt snmptest.Packet) (snmptest.Packet, error) {
		conn, err := dial.DialContext(ctx, "udp", addr)
		if err != nil {
			return snmptest.Packet{}, err
		}
		defer conn.Close()

		wire, err := pkt.MarshalBinary()
		if err != nil {
			return snmptest.Packet{}, err
		}
		_ = conn.SetDeadline(time.Now().Add(100 * time.Millisecond))
		if _, err := conn.Write(wire); err != nil {
			return snmptest.Packet{}, err
		}
		var buf [2048]byte
		n, err := conn.Read(buf[:])
		if err != nil {
			return snmptest.Packet{}, err
		}
		return snmptest.ParsePacket(buf[:n])
	}

	runSNMP := func(x *explore.T, reconcileOnTimeout bool) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		agentConn := vnet.MustListenPacket("udp", "10.0.0.3:161")
		x.HookPackets(vnet, explore.WithPacketServers(agentConn.LocalAddr()))

		agent := snmptest.NewUnstartedAgent(x)
		agent.PacketConn = agentConn
		agent.Set(targetOID, snmptest.OctetString("init"))

		reconciledAfterDrop := x.Goal("snmp-reconciled-after-reply-loss")

		agent.SetOnPacket(func(ex *snmptest.Exchange) {
			if ex.Request.PDUType != snmptest.PDUSetRequest {
				return
			}
			switch x.Op("snmp:set") {
			case explore.OpFailBefore:
				ex.Drop()
			case explore.OpFailAfter:
				x.DropReplyPacket(ex.RemoteAddr)
			}
		})
		agent.Start()

		dial := vnet.NewHost("10.0.0.10")
		reqID := int32(1)

		desired := "gen-1"
		applied := false
		for attempt := range 5 {
			if attempt > 0 && reconcileOnTimeout {
				reqID++
				getResp, gErr := sendSNMP(x.Context(), dial, agent.Addr, snmptest.Packet{
					Version:   snmptest.Version2c,
					Community: "public",
					PDUType:   snmptest.PDUGetRequest,
					RequestID: reqID,
					VarBinds:  []snmptest.VarBind{{OID: snmptest.MustParseOID(targetOID), Value: snmptest.Null()}},
				})
				if gErr == nil && len(getResp.VarBinds) == 1 {
					if b, ok := getResp.VarBinds[0].Value.Bytes(); ok && string(b) == desired {
						reconciledAfterDrop.Reach()
						applied = true
						break
					}
				}
			} else if attempt > 0 && !reconcileOnTimeout {
				desired = fmt.Sprintf("gen-%d", attempt+1)
			}

			reqID++
			_, sErr := sendSNMP(x.Context(), dial, agent.Addr, snmptest.Packet{
				Version:   snmptest.Version2c,
				Community: "private",
				PDUType:   snmptest.PDUSetRequest,
				RequestID: reqID,
				VarBinds:  []snmptest.VarBind{{OID: snmptest.MustParseOID(targetOID), Value: snmptest.OctetString(desired)}},
			})
			if sErr == nil {
				applied = true
				break
			}
		}

		if !applied {
			x.Fatal("SNMP SET exhausted all retries")
		}
		gotVal, ok := agent.Get(targetOID)
		gotBytes, hasBytes := gotVal.Bytes()
		if !ok || !hasBytes || string(gotBytes) != "gen-1" {
			x.Fatalf("MIB sysName = %q, want \"gen-1\"", string(gotBytes))
		}
	}

	_, err := explore.Check(t, func(x *explore.T) {
		runSNMP(x, false)
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("buggy SNMP client err = %v, want *explore.Error", err)
	}
	if expErr.Failures[0].Plan.Len() != 1 {
		t.Fatalf("expected 1-fault counterexample, got %s", expErr.Failures[0].Plan)
	}

	_, replayErr := explore.Check(t, func(x *explore.T) {
		runSNMP(x, false)
	}, explore.WithReplay("snmp:set@1=fail-after"))
	if !errors.As(replayErr, &expErr) {
		t.Fatalf("Replay(\"snmp:set@1=fail-after\") err = %v, want *explore.Error", replayErr)
	}
	replySites := 0
	for _, ev := range expErr.Failures[0].Trace {
		if ev.Site == "udp:10.0.0.3:161->10.0.0.10" {
			replySites++
		}
	}
	if replySites != 1 {
		t.Fatalf("HookPackets reply site count = %d, want 1 (dropped FailAfter reply suppressed); trace=%+v",
			replySites, expErr.Failures[0].Trace)
	}

	rep := explore.Run(t, func(x *explore.T) {
		runSNMP(x, true)
	})
	if rep.Sometimes["snmp-reconciled-after-reply-loss"].TrueCount == 0 {
		t.Fatalf("expected snmp-reconciled-after-reply-loss goal to be satisfied: %+v", rep.Sometimes)
	}
}

func TestDNSTestUDPToTCPFallbackRetryOnlySecondFault(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	buildQuery := func(txID uint16) []byte {
		msg := dnstest.Message{
			Header: dnstest.Header{
				ID:               txID,
				RecursionDesired: true,
			},
			Questions: []dnstest.Question{{
				Name:  "svc.example.test.",
				Type:  dnstest.TypeA,
				Class: dnstest.ClassIN,
			}},
		}
		wire, err := msg.MarshalBinary()
		if err != nil {
			panic(err)
		}
		return wire
	}

	queryUDP := func(ctx context.Context, dial *wiretest.Host, addr string, wire []byte) (dnstest.Message, error) {
		conn, err := dial.DialContext(ctx, "udp", addr)
		if err != nil {
			return dnstest.Message{}, err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(50 * time.Millisecond))
		if _, err := conn.Write(wire); err != nil {
			return dnstest.Message{}, err
		}
		var buf [512]byte
		n, err := conn.Read(buf[:])
		if err != nil {
			return dnstest.Message{}, err
		}
		msg, err := dnstest.ParseMessage(buf[:n])
		if err != nil {
			return dnstest.Message{}, err
		}
		if msg.Header.Truncated || len(msg.Answers) == 0 {
			return dnstest.Message{}, errors.New("truncated or empty UDP answer")
		}
		return msg, nil
	}

	queryTCP := func(ctx context.Context, dial *wiretest.Host, addr string, wire []byte) (dnstest.Message, error) {
		conn, err := dial.DialContext(ctx, "tcp", addr)
		if err != nil {
			return dnstest.Message{}, err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(100 * time.Millisecond))

		var frame []byte
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(wire)))
		frame = append(frame, wire...)
		if _, err := conn.Write(frame); err != nil {
			return dnstest.Message{}, err
		}
		var lenBuf [2]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return dnstest.Message{}, err
		}
		respBuf := make([]byte, binary.BigEndian.Uint16(lenBuf[:]))
		if _, err := io.ReadFull(conn, respBuf); err != nil {
			return dnstest.Message{}, err
		}
		return dnstest.ParseMessage(respBuf)
	}

	runDNS := func(x *explore.T, tcpAttempts int) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		udpConn := vnet.MustListenPacket("udp", "10.0.0.53:53")
		tcpLn := vnet.MustListen("tcp", "10.0.0.53:53")

		x.HookPackets(vnet,
			explore.WithPacketServers(udpConn.LocalAddr()),
			explore.WithPacketFaults(explore.PacketDrop(), explore.PacketTruncate(8)),
		)
		x.HookAccept(vnet,
			explore.WithAcceptFaults(explore.AcceptReset()),
		)

		srv := dnstest.NewUnstartedServer(x)
		srv.PacketConn = udpConn
		srv.Listener = tcpLn
		srv.SetRecords("svc.example.test.", dnstest.RecordA("svc.example.test.", "10.0.0.99", 60))
		srv.Start()

		tcpRecovered := x.Goal("dns-tcp-fallback-after-reset")
		dial := vnet.NewHost("10.0.0.10")
		wire := buildQuery(0x4242)

		msg, err := queryUDP(x.Context(), dial, srv.Addr, wire)
		if err != nil {
			for attempt := range tcpAttempts {
				msg, err = queryTCP(x.Context(), dial, srv.Addr, wire)
				if err == nil {
					if attempt > 0 {
						tcpRecovered.Reach()
					}
					break
				}
			}
		}
		if err != nil {
			x.Fatalf("DNS lookup failed: %v", err)
		}
		if len(msg.Answers) != 1 || net.IP(msg.Answers[0].Data).String() != "10.0.0.99" {
			x.Fatalf("unexpected DNS answers: %+v", msg.Answers)
		}
	}

	_, err := explore.Check(t, func(x *explore.T) {
		runDNS(x, 1)
	})
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("DNS 1-attempt TCP fallback err = %v, want *explore.Error", err)
	}
	failPlan := expErr.Failures[0].Plan
	if failPlan.Len() != 2 {
		t.Fatalf("failPlan = %s, want 2-fault UDP + TCP fallback plan", failPlan)
	}
	if !strings.Contains(failPlan.String(), "tcp:10.0.0.10->10.0.0.53:53@1=reset") {
		t.Fatalf("failPlan = %s, want retry-only tcp accept reset step", failPlan)
	}

	rep := explore.Run(t, func(x *explore.T) {
		runDNS(x, 2)
	})
	if rep.Sometimes["dns-tcp-fallback-after-reset"].TrueCount == 0 {
		t.Fatalf("expected dns-tcp-fallback-after-reset goal to be reached: %+v", rep.Sometimes)
	}
}

func TestCustomBatchServerCatchesInjectedTwoFaultRetryBug(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	runBatchScenario := func(x *explore.T, preserveIDOnSecondFault bool) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })
		x.AttachNet(vnet)

		ln := vnet.MustListen("tcp", "10.0.0.20:9000")
		x.Cleanup(func() { _ = ln.Close() })

		var (
			docs    []string
			seenIDs = make(map[string]bool)
		)

		type rpcReq struct {
			clientAP netip.AddrPort
			line     string
			replyCh  chan string
		}
		reqCh := make(chan rpcReq)
		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			for req := range reqCh {
				fields := strings.Fields(req.line)
				if len(fields) != 2 {
					req.replyCh <- "ERR\n"
					continue
				}
				cmd, id := fields[0], fields[1]
				switch cmd {
				case "INSERT":
					op := x.BeginOp("op:insert")
					if op.FailBefore() {
						req.replyCh <- ""
						continue
					}
					if !seenIDs[id] {
						seenIDs[id] = true
						docs = append(docs, id)
					}
					if op.FailAfter() {
						x.DropReplyConn(req.clientAP, wiretest.DropReset)
					}
					req.replyCh <- "OK\n"

				case "CHECK":
					if x.Op("op:check", explore.ReadOnly()) == explore.OpFailBefore {
						req.replyCh <- ""
						continue
					}
					if seenIDs[id] {
						req.replyCh <- "FOUND\n"
					} else {
						req.replyCh <- "MISSING\n"
					}
				}
			}
		}()

		acceptDone := make(chan struct{})
		go func() {
			defer close(acceptDone)
			defer close(reqCh)
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				clientAP := netip.MustParseAddrPort(conn.RemoteAddr().String())
				sc := bufio.NewScanner(conn)
				for sc.Scan() {
					replyCh := make(chan string, 1)
					reqCh <- rpcReq{clientAP: clientAP, line: sc.Text(), replyCh: replyCh}
					resp := <-replyCh
					if resp == "" {
						_ = conn.Close()
						break
					}
					if _, wErr := conn.Write([]byte(resp)); wErr != nil {
						_ = conn.Close()
						break
					}
				}
				_ = conn.Close()
			}
		}()
		x.Cleanup(func() {
			_ = ln.Close()
			<-acceptDone
			<-srvDone
		})

		dialFn := x.WrapDialContext(
			vnet.NewHost("10.0.0.10").DialContext,
			"client:dial",
			explore.WithDialFaults(explore.DialRefused(), explore.DialTimeout()),
		)

		callRPC := func(line string) (string, error) {
			conn, err := dialFn(x.Context(), "tcp", "10.0.0.20:9000")
			if err != nil {
				return "", err
			}
			defer conn.Close()
			if _, err := conn.Write([]byte(line + "\n")); err != nil {
				return "", err
			}
			r := bufio.NewReader(conn)
			resp, err := r.ReadString('\n')
			if err != nil {
				return "", err
			}
			return strings.TrimSpace(resp), nil
		}

		docID := "order-100"
		succeeded := false
		needReconcile := false

		for attempt := range 4 {
			if needReconcile {
				chk, cErr := callRPC("CHECK " + docID)
				if cErr == nil {
					if chk == "FOUND" {
						succeeded = true
						break
					}
					needReconcile = false
				} else if !preserveIDOnSecondFault {
					docID = fmt.Sprintf("order-100-fallback-%d", attempt)
					needReconcile = false
				} else {
					continue
				}
			}

			resp, err := callRPC("INSERT " + docID)
			if err == nil && resp == "OK" {
				succeeded = true
				break
			}
			needReconcile = true
		}

		if !succeeded {
			x.Fatal("batch client failed to complete insert")
		}
		if len(docs) != 1 {
			x.Fatalf("duplicate documents inserted: %v (want exactly 1)", docs)
		}
	}

	explore.Run(t, func(x *explore.T) {
		runBatchScenario(x, false)
	}, explore.WithMaxFaults(1))

	_, err := explore.Check(t, func(x *explore.T) {
		runBatchScenario(x, false)
	}, explore.WithMaxFaults(2))
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("expected 2-fault bug caught, got err=%v", err)
	}
	f := expErr.Failures[0]
	if f.Plan.Len() != 2 {
		t.Fatalf("counterexample plan = %s, want 2-fault plan\n%s", f.Plan, expErr)
	}

	repReplay, errReplay := explore.Check(t, func(x *explore.T) {
		runBatchScenario(x, false)
	}, explore.WithReplayPlan(f.Plan))
	if errReplay == nil || repReplay.Runs != 1 {
		t.Fatalf("WithReplayPlan(%s) = (runs=%d, err=%v), want 1 failing run", f.Plan, repReplay.Runs, errReplay)
	}

	explore.Run(t, func(x *explore.T) {
		runBatchScenario(x, true)
	}, explore.WithMaxFaults(2))
}

func TestPacketAcceptStreamAndDialFaultVariants(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("udp_packet_variants_and_custom_site", func(t *testing.T) {
		rep := explore.Run(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			srv := vnet.MustListenPacket("udp", "10.0.0.2:7000")
			cli := vnet.MustListenPacket("udp", "10.0.0.1:40001")
			x.Cleanup(func() {
				_ = cli.Close()
				_ = srv.Close()
			})

			x.HookPackets(vnet,
				explore.WithPacketFilter(func(info wiretest.PacketInfo) bool {
					return info.To.Port() == 7000
				}),
				explore.WithPacketSite(func(wiretest.PacketInfo) (string, bool) {
					return "udp:req", true
				}),
				explore.WithPacketFaults(
					explore.PacketDelay(5*time.Millisecond),
					explore.PacketCorrupt(0, 0xff),
					explore.PacketDuplicate(2*time.Millisecond),
					explore.PacketHold(),
					explore.PacketCustom("replace-ping", func(wiretest.PacketInfo) wiretest.PacketAction {
						return wiretest.PacketAction{}.Replace([]byte("ALT!"))
					}),
				),
			)

			if _, err := cli.WriteTo([]byte("PING"), srv.LocalAddr()); err != nil {
				x.Fatalf("WriteTo: %v", err)
			}
			stopRelease := make(chan struct{})
			releaseDone := make(chan struct{})
			go func() {
				defer close(releaseDone)
				select {
				case <-time.After(10 * time.Millisecond):
					vnet.ReleaseAll()
				case <-stopRelease:
				}
			}()

			var buf [16]byte
			_ = srv.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			n, _, err := srv.ReadFrom(buf[:])
			close(stopRelease)
			<-releaseDone
			if err != nil || n == 0 {
				x.Fatalf("ReadFrom = (%d, %v)", n, err)
			}
		}, explore.WithMaxFaults(1))

		if rep.FaultPlans != 5 {
			t.Fatalf("UDP FaultPlans = %d, want 5", rep.FaultPlans)
		}
	})

	t.Run("listener_accept_variants_track_lifo_and_standalone_pipe", func(t *testing.T) {
		rep := explore.Run(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.0.2:8080")
			x.Cleanup(func() { _ = ln.Close() })

			x.HookListenerAccept(ln,
				explore.WithAcceptFilter(func(info wiretest.ConnInfo) bool {
					return info.Seq == 1
				}),
				explore.WithAcceptSite(func(wiretest.ConnInfo) (string, bool) {
					return "tcp:accept", true
				}),
				explore.WithAcceptFaults(
					explore.AcceptClose(),
					explore.AcceptDropInbound(wiretest.DropClose),
					explore.AcceptCutAfterBytes(wiretest.DirOutbound, 2, true),
					explore.AcceptStall(wiretest.DirOutbound),
					explore.AcceptCustom("custom-rst", func(info wiretest.ConnInfo) {
						_ = info.Conn.Reset()
					}),
				),
			)

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(25 * time.Millisecond))
				var in [4]byte
				if _, err := conn.Read(in[:]); err != nil {
					return
				}
				clientAP := netip.MustParseAddrPort(conn.RemoteAddr().String())
				if fc, ok := x.ConnFor(clientAP); !ok || fc == nil {
					x.Errorf("ConnFor(%s) missing tracked connection", clientAP)
				}
				_, _ = conn.Write([]byte("PONG"))
			}()

			conn, err := vnet.DialContext(x.Context(), "tcp", "10.0.0.2:8080")
			if err == nil {
				_ = conn.SetDeadline(time.Now().Add(25 * time.Millisecond))
				_, _ = conn.Write([]byte("PING"))
				var out [4]byte
				_, _ = io.ReadFull(conn, out[:])
				_ = conn.Close()
			}
			<-srvDone
		}, explore.WithMaxFaults(1))

		if rep.FaultPlans != 5 {
			t.Fatalf("Accept FaultPlans = %d, want 5", rep.FaultPlans)
		}

		explore.Run(t, func(x *explore.T) {
			pipeLn := wiretest.NewPipeListener()
			wrappedLn := x.WrapListener(pipeLn, "pipe:srv", explore.WithWriteFaults())
			x.Cleanup(func() { _ = wrappedLn.Close() })

			done := make(chan struct{})
			go func() {
				defer close(done)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				if x.Fault("drop-pipe-reply") {
					x.DropReplyAddr(sc.RemoteAddr().String(), wiretest.DropClose)
				}
				_, _ = sc.Write([]byte("OK"))
			}()

			cc, err := wrappedLn.DialContext(x.Context(), "tcp", "pipe")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			var buf [2]byte
			n, rErr := cc.Read(buf[:])
			if x.Plan().IsBaseline() {
				if rErr != nil || string(buf[:n]) != "OK" {
					x.Fatalf("baseline Read = (%q, %v), want (\"OK\", nil)", buf[:n], rErr)
				}
			} else if !errors.Is(rErr, io.EOF) || n != 0 {
				x.Fatalf("faulted Read = (%d, %v), want (0, io.EOF)", n, rErr)
			}
			_ = cc.Close()
			<-done
		}, explore.WithMaxFaults(1))
	})

	t.Run("wrap_conn_methods_read_write_faults_and_wrap_dial_context", func(t *testing.T) {
		customErr := errors.New("custom stream failure")
		customDialErr := errors.New("custom dial failure")

		rep := explore.Run(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			ln := vnet.MustListen("tcp", "10.0.0.2:9100")
			x.TrackListenerAccept(ln)
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := ln.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				_ = sc.SetDeadline(time.Now().Add(30 * time.Millisecond))
				var req [6]byte
				if _, err := io.ReadFull(sc, req[:]); err != nil {
					return
				}
				_, _ = sc.Write([]byte("ANSWER"))
			}()

			dial := x.WrapDialContext(
				vnet.NewHost("10.0.0.10").DialContext,
				"cli:dial",
				explore.WithDialFilter(func(info explore.DialInfo) bool {
					return info.Address == "10.0.0.2:9100"
				}),
				explore.WithDialFaults(
					explore.DialRefused(),
					explore.DialTimeout(),
					explore.DialCustom("custom", func(context.Context, explore.DialInfo) error {
						return customDialErr
					}),
				),
				explore.WithDialStreamOptions(
					explore.WithTransferFilter(func(info explore.TransferInfo) bool {
						return info.BufLen > 0
					}),
					explore.WithWriteFaults(
						explore.TransferClose(),
						explore.TransferDropSilent(),
						explore.TransferPartialReset(2),
						explore.TransferStall(),
						explore.TransferFail("boom", customErr),
						explore.TransferCustom("custom-write", func(fc explore.FaultControl, _ []byte, _ wiretest.Direction) (int, error) {
							_ = fc.Reset()
							return 0, wiretest.ErrDisconnected
						}),
					),
					explore.WithReadFaults(
						explore.TransferReset(),
					),
				),
			)

			rawConn, err := dial(x.Context(), "tcp", "10.0.0.2:9100")
			if err != nil {
				switch x.Plan().String() {
				case "cli:dial@1=refused":
					if !errors.Is(err, syscall.ECONNREFUSED) {
						x.Fatalf("DialRefused err = %v, want ECONNREFUSED", err)
					}
				case "cli:dial@1=timeout":
					var ne net.Error
					if !errors.As(err, &ne) || !ne.Timeout() ||
						!errors.Is(err, context.DeadlineExceeded) ||
						!errors.Is(err, os.ErrDeadlineExceeded) {
						x.Fatalf("DialTimeout err = %v, want timeout matching DeadlineExceeded", err)
					}
				case "cli:dial@1=custom":
					if !errors.Is(err, customDialErr) {
						x.Fatalf("DialCustom err = %v, want customDialErr", err)
					}
				}
				_ = ln.Close()
				<-srvDone
				return
			}

			ec := rawConn.(*explore.Conn)
			if ec.FaultConn() == nil || ec.LocalAddr() == nil || ec.RemoteAddr() == nil {
				x.Fatal("WrapConn returned nil FaultConn or address")
			}
			if err := ec.SetReadBufferSize(32 << 10); err != nil {
				x.Fatalf("SetReadBufferSize: %v", err)
			}
			_ = ec.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
			_ = ec.SetWriteDeadline(time.Now().Add(30 * time.Millisecond))
			_ = ec.SetDeadline(time.Now().Add(30 * time.Millisecond))

			if _, wErr := ec.Write([]byte("HELLO!")); wErr == nil {
				var resp [6]byte
				_, _ = io.ReadFull(ec, resp[:])
				_ = ec.CloseWrite()
				_ = ec.CloseRead()
			}
			if x.Plan().IsBaseline() {
				_ = ec.Close()
			} else {
				_ = ec.Reset()
			}
			_ = ln.Close()
			<-srvDone
		}, explore.WithMaxFaults(1))

		if rep.FaultPlans != 10 {
			t.Fatalf("FaultPlans = %d, want 10", rep.FaultPlans)
		}
	})
}

func TestConnSerializesConcurrentDirectionalTransfers(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("delayed_write_does_not_steal_second_write_drop_next", func(t *testing.T) {
		explore.Replay(t, "stream:out@2=drop-silent", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     20 * time.Millisecond,
				Direction: wiretest.DirOutbound,
			})
			ec := x.WrapConn(fc, "stream:out", explore.WithWriteFaults(explore.TransferDropSilent()))

			w1Done := make(chan error, 1)
			go func() {
				_, err := ec.Write([]byte("FIRST\n"))
				w1Done <- err
			}()
			time.Sleep(5 * time.Millisecond)

			w2Done := make(chan error, 1)
			go func() {
				_, err := ec.Write([]byte("SECOND\n"))
				w2Done <- err
			}()

			if err := <-w1Done; err != nil {
				x.Fatalf("first Write err = %v, want nil", err)
			}
			if err := <-w2Done; err != nil {
				x.Fatalf("second Write err = %v, want nil", err)
			}
			_ = ec.Close()

			got, err := io.ReadAll(srv)
			if err != nil {
				x.Fatalf("ReadAll err = %v", err)
			}
			if string(got) != "FIRST\n" {
				x.Fatalf("peer received %q, want %q", string(got), "FIRST\n")
			}
		})
	})

	t.Run("blocked_read_does_not_steal_second_read_drop_next", func(t *testing.T) {
		explore.Replay(t, "stream:in@2=drop-silent", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "stream:in",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferDropSilent()),
			)

			type readRes struct {
				data string
				err  error
			}
			r1Ch := make(chan readRes, 1)
			go func() {
				var buf [16]byte
				n, err := ec.Read(buf[:])
				r1Ch <- readRes{data: string(buf[:n]), err: err}
			}()
			time.Sleep(5 * time.Millisecond)

			r2Ch := make(chan readRes, 1)
			go func() {
				var buf [16]byte
				n, err := ec.Read(buf[:])
				r2Ch <- readRes{data: string(buf[:n]), err: err}
			}()
			time.Sleep(5 * time.Millisecond)

			if _, err := srv.Write([]byte("MSG1")); err != nil {
				x.Fatalf("srv Write MSG1: %v", err)
			}
			r1 := <-r1Ch
			if r1.err != nil || r1.data != "MSG1" {
				x.Fatalf("first Read = (%q, %v), want (\"MSG1\", nil)", r1.data, r1.err)
			}

			if _, err := srv.Write([]byte("MSG2")); err != nil {
				x.Fatalf("srv Write MSG2: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
			if _, err := srv.Write([]byte("MSG3")); err != nil {
				x.Fatalf("srv Write MSG3: %v", err)
			}
			r2 := <-r2Ch
			if r2.err != nil || r2.data != "MSG3" {
				x.Fatalf("second Read = (%q, %v), want (\"MSG3\", nil)", r2.data, r2.err)
			}
		})
	})

	t.Run("queued_writer_wakes_on_deadline_without_consuming_fault_point", func(t *testing.T) {
		explore.Replay(t, "stream:out@3=reset", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				Delay:     50 * time.Millisecond,
				Direction: wiretest.DirOutbound,
			})
			ec := x.WrapConn(fc, "stream:out", explore.WithWriteFaults(explore.TransferReset()))

			w1Done := make(chan error, 1)
			go func() {
				_, err := ec.Write([]byte("ONE\n"))
				w1Done <- err
			}()
			time.Sleep(5 * time.Millisecond)

			w2Done := make(chan error, 1)
			go func() {
				_, err := ec.Write([]byte("TWO\n"))
				w2Done <- err
			}()
			time.Sleep(time.Millisecond)

			if err := ec.SetWriteDeadline(time.Now().Add(4 * time.Millisecond)); err != nil {
				x.Fatalf("SetWriteDeadline: %v", err)
			}
			if err := <-w1Done; !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("w1 err = %v, want os.ErrDeadlineExceeded", err)
			}
			if err := <-w2Done; !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("w2 err = %v, want os.ErrDeadlineExceeded", err)
			}

			if err := ec.SetWriteDeadline(time.Time{}); err != nil {
				x.Fatalf("clear SetWriteDeadline: %v", err)
			}
			if _, err := ec.Write([]byte("THREE\n")); err != nil {
				x.Fatalf("third Write err = %v, want nil (at=2 pass)", err)
			}
			got := make([]byte, 6)
			n, err := io.ReadFull(srv, got)
			if err != nil || string(got[:n]) != "THREE\n" {
				x.Fatalf("peer ReadFull = (%q, %v), want (\"THREE\\n\", nil)", string(got[:n]), err)
			}
			if _, err := ec.Write([]byte("FOUR\n")); !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("fourth Write err = %v, want wiretest.ErrDisconnected (at=3 reset)", err)
			}
		})
	})
}

func TestTransferPartialResetFallsBackToCloseWhenResetUnsupported(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("write_partial_reset_on_net_pipe_closes_connection", func(t *testing.T) {
		explore.Replay(t, "pipe:write@1=partial-reset:2", func(x *explore.T) {
			c1, c2 := net.Pipe()
			x.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			ec := x.WrapConn(c1, "pipe:write", explore.WithWriteFaults(explore.TransferPartialReset(2)))

			if err := ec.Reset(); !errors.Is(err, errors.ErrUnsupported) {
				x.Fatalf("direct Reset() on net.Pipe = %v, want errors.ErrUnsupported", err)
			}

			peerCh := make(chan []byte, 1)
			go func() {
				data, _ := io.ReadAll(c2)
				peerCh <- data
			}()

			n, err := ec.Write([]byte("ABCDEF"))
			if n != 2 || !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("first Write = (%d, %v), want (2, wiretest.ErrDisconnected)", n, err)
			}
			n2, err2 := ec.Write([]byte("XY"))
			if n2 != 0 || !errors.Is(err2, wiretest.ErrDisconnected) {
				x.Fatalf("subsequent Write after partial-reset = (%d, %v), want (0, wiretest.ErrDisconnected)", n2, err2)
			}
			got := <-peerCh
			if string(got) != "AB" {
				x.Fatalf("peer received %q, want %q", string(got), "AB")
			}
		})
	})

	t.Run("read_zero_partial_reset_on_net_pipe_closes_connection", func(t *testing.T) {
		explore.Replay(t, "pipe:read@1=partial-reset:0", func(x *explore.T) {
			c1, c2 := net.Pipe()
			x.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			ec := x.WrapConn(c1, "pipe:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferPartialReset(0)),
			)

			var buf [8]byte
			n, err := ec.Read(buf[:])
			if n != 0 || !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("first Read = (%d, %v), want (0, wiretest.ErrDisconnected)", n, err)
			}
			n2, err2 := ec.Read(buf[:])
			if n2 != 0 || !errors.Is(err2, wiretest.ErrDisconnected) {
				x.Fatalf("subsequent Read after partial-reset = (%d, %v), want (0, wiretest.ErrDisconnected)", n2, err2)
			}
			if _, wErr := c2.Write([]byte("PING")); !errors.Is(wErr, io.ErrClosedPipe) {
				x.Fatalf("peer Write after partial-reset = %v, want io.ErrClosedPipe", wErr)
			}
		})
	})
}

func TestDropReplyQueuesOnWrappedConnAndRejectsUnwrappedOverlap(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("pipelined_reply_drops_on_wrapped_listener_drain_fifo", func(t *testing.T) {
		rep := explore.Run(t, func(x *explore.T) {
			pipeLn := wiretest.NewPipeListener()
			wrappedLn := x.WrapListener(pipeLn, "srv:write", explore.WithWriteFaults(explore.TransferDropSilent()))
			x.Cleanup(func() { _ = wrappedLn.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()

				x.DropReplyAddr(sc.RemoteAddr().String(), wiretest.DropSilent)
				x.DropReplyAddr(sc.RemoteAddr().String(), wiretest.DropSilent)

				if _, err := sc.Write([]byte("REP1\n")); err != nil {
					x.Errorf("Write REP1: %v", err)
				}
				if _, err := sc.Write([]byte("REP2\n")); err != nil {
					x.Errorf("Write REP2: %v", err)
				}
				if _, err := sc.Write([]byte("REP3\n")); err != nil {
					x.Errorf("Write REP3: %v", err)
				}
			}()

			cc, err := wrappedLn.DialContext(x.Context(), "tcp", "pipe")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil {
				x.Fatalf("ReadAll: %v", rErr)
			}

			if x.Plan().IsBaseline() {
				if string(got) != "REP3\n" {
					x.Fatalf("baseline client received %q, want only %q after two DropSilent replies", string(got), "REP3\n")
				}
			} else {
				if len(got) != 0 {
					x.Fatalf("faulted client received %q, want empty when 3rd write is also dropped", string(got))
				}
			}
		}, explore.WithMaxFaults(1))

		if rep.FaultPlans != 1 {
			t.Fatalf("FaultPlans = %d, want 1 (only 3rd write explored)", rep.FaultPlans)
		}
	})

	t.Run("overlapping_reply_drop_on_unwrapped_fault_conn_fails_explicitly", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9400")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				defer sc.Close()
				clientAP := netip.MustParseAddrPort(sc.RemoteAddr().String())
				x.DropReplyConn(clientAP, wiretest.DropSilent)
				x.DropReplyConn(clientAP, wiretest.DropReset)
			}()

			cc, dErr := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9400")
			if dErr != nil {
				x.Fatalf("DialContext: %v", dErr)
			}
			_ = cc.Close()
			<-srvDone
		}, explore.WithAllowNoFaults())

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureAssertion {
			t.Fatalf("overlapping unwrapped DropReplyConn err = %v, want FailureAssertion", err)
		}
		if !strings.Contains(expErr.Error(), "second outbound reply drop armed on unwrapped FaultControl") {
			t.Fatalf("unexpected error message:\n%s", expErr.Error())
		}
	})

	t.Run("accept_drop_outbound_migrates_into_wrapped_listener_queue", func(t *testing.T) {
		explore.Replay(t, "tcp:10.0.0.10->10.0.0.2:9401@1=drop-out:silent", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.HookAccept(vnet, explore.WithAcceptFaults(explore.AcceptDropOutbound(wiretest.DropSilent)))

			rawLn := vnet.MustListen("tcp", "10.0.0.2:9401")
			wrappedLn := x.WrapListener(rawLn, "srv:write")
			x.Cleanup(func() { _ = wrappedLn.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				clientAP := netip.MustParseAddrPort(sc.RemoteAddr().String())
				x.DropReplyConn(clientAP, wiretest.DropSilent)

				_, _ = sc.Write([]byte("DROP1\n"))
				_, _ = sc.Write([]byte("DROP2\n"))
				_, _ = sc.Write([]byte("KEEP3\n"))
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9401")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil {
				x.Fatalf("ReadAll: %v", rErr)
			}
			if string(got) != "KEEP3\n" {
				x.Fatalf("client received %q, want %q", string(got), "KEEP3\n")
			}
		})
	})
}

func TestUnwrappedConnSingleDropLifetimeAndLateWrapConnNoDoubleDrop(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("late_standalone_wrap_conn_after_unwrapped_accept_drop_does_not_drop_twice", func(t *testing.T) {
		explore.Replay(t, "tcp:10.0.0.10->10.0.0.2:9410@1=drop-out:silent", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.HookAccept(vnet, explore.WithAcceptFaults(explore.AcceptDropOutbound(wiretest.DropSilent)))

			ln := vnet.MustListen("tcp", "10.0.0.2:9410")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				rawConn, err := ln.Accept()
				if err != nil {
					return
				}
				_, _ = rawConn.Write([]byte("FIRST\n"))
				wrapped := x.WrapConn(rawConn, "srv:write", explore.WithWriteFaults())
				_, _ = wrapped.Write([]byte("SECOND\n"))
				_ = wrapped.Close()
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9410")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil {
				x.Fatalf("ReadAll: %v", rErr)
			}
			if string(got) != "SECOND\n" {
				x.Fatalf("client received %q, want %q", string(got), "SECOND\n")
			}
		})
	})

	t.Run("second_sequential_reply_drop_on_unwrapped_persistent_conn_fails_with_lifetime_message", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9411")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				defer sc.Close()
				clientAP := netip.MustParseAddrPort(sc.RemoteAddr().String())
				x.DropReplyConn(clientAP, wiretest.DropSilent)
				_, _ = sc.Write([]byte("REP1\n"))
				x.DropReplyConn(clientAP, wiretest.DropSilent)
			}()

			cc, dErr := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9411")
			if dErr != nil {
				x.Fatalf("DialContext: %v", dErr)
			}
			_ = cc.Close()
			<-srvDone
		}, explore.WithAllowNoFaults())

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureAssertion {
			t.Fatalf("second unwrapped DropReplyConn err = %v, want FailureAssertion", err)
		}
		if !strings.Contains(expErr.Error(), "at most one outbound drop per connection lifetime") {
			t.Fatalf("unexpected error message:\n%s", expErr.Error())
		}
	})

	t.Run("wrapped_persistent_conn_explores_two_fault_drop_silent_retries", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			rawLn := vnet.MustListen("tcp", "10.0.0.2:9412")
			wrappedLn := x.WrapListener(rawLn, "srv:write", explore.WithWriteFaults())
			x.Cleanup(func() { _ = wrappedLn.Close() })

			applied := make(map[string]int)
			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				clientAP := netip.MustParseAddrPort(sc.RemoteAddr().String())
				scScanner := bufio.NewScanner(sc)
				for scScanner.Scan() {
					tx := scScanner.Text()
					op := x.BeginOp("rpc:apply")
					if op.FailBefore() {
						continue
					}
					applied[tx] = 1
					if op.FailAfter() {
						x.DropReplyConn(clientAP, wiretest.DropSilent)
					}
					_, _ = sc.Write([]byte("OK\n"))
				}
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9412")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			reader := bufio.NewReader(cc)
			acked := false
			for range 3 {
				if _, wErr := cc.Write([]byte("tx-1\n")); wErr != nil {
					x.Fatalf("client Write: %v", wErr)
				}
				_ = cc.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
				line, rErr := reader.ReadString('\n')
				if rErr == nil && strings.TrimSpace(line) == "OK" {
					acked = true
					break
				}
			}
			_ = cc.Close()
			<-srvDone
			if !acked || applied["tx-1"] != 1 {
				x.Fatalf("acked=%v applied=%d, want true and 1", acked, applied["tx-1"])
			}
		}, explore.WithMaxFaults(2))

		if !slices.Contains(executedPlans, "rpc:apply@1=fail-after,rpc:apply@2=fail-after") {
			t.Fatalf("missing 2-fault persistent DropSilent retry plan in %v", executedPlans)
		}
	})
}

func TestConnDisarmsUnconsumedDropNextOnTimeoutAndEOF(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("read_timeout_disarms_drop_silent_before_next_passing_read", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "cli:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferDropSilent()),
			)

			_ = ec.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
			var buf [16]byte
			if n, err := ec.Read(buf[:]); !errors.Is(err, os.ErrDeadlineExceeded) || n != 0 {
				x.Fatalf("timed-out Read = (%d, %v), want (0, os.ErrDeadlineExceeded)", n, err)
			}
			_ = ec.SetReadDeadline(time.Time{})

			if _, err := srv.Write([]byte("KEEP")); err != nil {
				x.Fatalf("srv Write: %v", err)
			}
			_ = ec.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			n, err := ec.Read(buf[:])
			if err != nil || string(buf[:n]) != "KEEP" {
				x.Fatalf("second Read = (%q, %v), want (\"KEEP\", nil)", string(buf[:n]), err)
			}
		}, explore.WithReplay("cli:read@1=drop-silent"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay for unconsumed drop-silent", err)
		}
	})

	t.Run("read_zero_byte_eof_disarms_drop_close_before_next_passing_read", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(&eofOnceConn{Conn: cli}, "cli:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferClose()),
			)

			var buf [16]byte
			if n, err := ec.Read(buf[:]); !errors.Is(err, io.EOF) || n != 0 {
				x.Fatalf("EOF Read = (%d, %v), want (0, io.EOF)", n, err)
			}
			if _, err := srv.Write([]byte("AFTER_EOF")); err != nil {
				x.Fatalf("srv Write: %v", err)
			}
			n, err := ec.Read(buf[:])
			if err != nil || string(buf[:n]) != "AFTER_EOF" {
				x.Fatalf("second Read after 0-byte EOF = (%q, %v), want (\"AFTER_EOF\", nil)", string(buf[:n]), err)
			}
		}, explore.WithReplay("cli:read@1=close"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay for unconsumed drop-close", err)
		}
	})

	t.Run("write_timeout_disarms_drop_silent_before_next_passing_write", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "cli:write", explore.WithWriteFaults(explore.TransferDropSilent()))

			fc.Stall(wiretest.DirOutbound, true)
			_ = ec.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
			if n, err := ec.Write([]byte("STALLED")); !errors.Is(err, os.ErrDeadlineExceeded) || n != 0 {
				x.Fatalf("timed-out Write = (%d, %v), want (0, os.ErrDeadlineExceeded)", n, err)
			}

			fc.Stall(wiretest.DirOutbound, false)
			_ = ec.SetWriteDeadline(time.Time{})
			if _, err := ec.Write([]byte("DELIVER")); err != nil {
				x.Fatalf("second Write = %v, want nil", err)
			}
			_ = ec.Close()

			got, err := io.ReadAll(srv)
			if err != nil || string(got) != "DELIVER" {
				x.Fatalf("srv ReadAll = (%q, %v), want (\"DELIVER\", nil)", string(got), err)
			}
		}, explore.WithReplay("cli:write@1=drop-silent"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay for unconsumed stalled write drop-silent", err)
		}
	})
}

func TestDeadConnTransitionsStateAndStopsProposingTransferFaults(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("write_disconnect_stops_subsequent_transfer_fault_discovery", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "cli:write",
				explore.WithWriteFaults(explore.TransferReset(), explore.TransferClose()),
			)
			_, _ = ec.Write([]byte("MSG1"))
			_, _ = ec.Write([]byte("MSG2"))
			_ = ec.Close()
		}, explore.WithMaxFaults(2))

		for _, p := range executedPlans {
			if strings.HasPrefix(p, "cli:write@1=reset,") || strings.HasPrefix(p, "cli:write@1=close,") {
				t.Fatalf("dead connection after write disconnect proposed 2-fault plan %q in %v", p, executedPlans)
			}
		}
	})

	t.Run("read_disconnect_stops_subsequent_transfer_fault_discovery", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			_, _ = srv.Write([]byte("A"))
			_, _ = srv.Write([]byte("B"))
			ec := x.WrapConn(cli, "cli:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferReset(), explore.TransferClose()),
			)
			var b [1]byte
			_, _ = ec.Read(b[:])
			_, err2 := ec.Read(b[:])
			if !x.Plan().IsBaseline() && x.Plan().Steps()[0].At == 1 && !errors.Is(err2, wiretest.ErrDisconnected) {
				x.Fatalf("second Read after disconnect = %v, want wiretest.ErrDisconnected", err2)
			}
		}, explore.WithMaxFaults(2))

		for _, p := range executedPlans {
			if strings.HasPrefix(p, "cli:read@1=reset,") || strings.HasPrefix(p, "cli:read@1=close,") {
				t.Fatalf("dead connection after read disconnect proposed 2-fault plan %q in %v", p, executedPlans)
			}
		}
	})

	t.Run("drop_reply_conn_disconnect_stops_subsequent_wrapped_write_fault_discovery", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			rawLn := vnet.MustListen("tcp", "10.0.0.2:9510")
			wrappedLn := x.WrapListener(rawLn, "srv:write", explore.WithWriteFaults(explore.TransferReset()))
			x.Cleanup(func() { _ = wrappedLn.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				clientAP := netip.MustParseAddrPort(sc.RemoteAddr().String())
				if x.Op("rpc:op") == explore.OpFailAfter {
					x.DropReplyConn(clientAP, wiretest.DropReset)
				}
				_, _ = sc.Write([]byte("REP1\n"))
				_, _ = sc.Write([]byte("REP2\n"))
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9510")
			if err == nil {
				_, _ = io.ReadAll(cc)
				_ = cc.Close()
			}
			<-srvDone
		}, explore.WithMaxFaults(2))

		for _, p := range executedPlans {
			if strings.HasPrefix(p, "rpc:op@1=fail-after,srv:write@") {
				t.Fatalf("dead connection after DropReplyConn proposed 2-fault plan %q in %v", p, executedPlans)
			}
		}
	})

	t.Run("accept_reset_and_close_with_wrap_listener_do_not_propose_stream_faults", func(t *testing.T) {
		var executedPlans []string
		rep := explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.HookAccept(vnet, explore.WithAcceptFaults(explore.AcceptReset(), explore.AcceptClose()))

			rawLn := vnet.MustListen("tcp", "10.0.0.2:9511")
			wrappedLn := x.WrapListener(rawLn, "srv:write", explore.WithWriteFaults(explore.TransferReset()))
			x.Cleanup(func() { _ = wrappedLn.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				sc, err := wrappedLn.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				_, _ = sc.Write([]byte("WELCOME\n"))
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9511")
			if err == nil {
				_, _ = io.ReadAll(cc)
				_ = cc.Close()
			}
			<-srvDone
		}, explore.WithMaxFaults(2))

		if rep.FaultPlans != 3 {
			t.Fatalf("FaultPlans = %d (plans=%v), want 3 without stream faults on pre-closed accept connections",
				rep.FaultPlans, executedPlans)
		}
	})
}

func TestWithPacketServersBracketsIPv6Hosts(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	var executedPlans []string
	explore.Run(t, func(x *explore.T) {
		executedPlans = append(executedPlans, x.Plan().String())
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		srv := vnet.MustListenPacket("udp", "[2001:db8::53]:5353")
		x.Cleanup(func() { _ = srv.Close() })
		x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()))

		srvDone := make(chan struct{})
		go func() {
			defer close(srvDone)
			var buf [16]byte
			_ = srv.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
			n, addr, err := srv.ReadFrom(buf[:])
			if err != nil || n == 0 {
				return
			}
			_, _ = srv.WriteTo([]byte("PONG"), addr)
		}()

		cli, err := vnet.NewHost("2001:db8::10").DialContext(x.Context(), "udp", "[2001:db8::53]:5353")
		if err != nil {
			x.Fatalf("DialContext: %v", err)
		}
		_ = cli.SetDeadline(time.Now().Add(25 * time.Millisecond))
		_, _ = cli.Write([]byte("PING"))
		var out [16]byte
		_, _ = cli.Read(out[:])
		_ = cli.Close()
		<-srvDone
	}, explore.WithMaxFaults(1))

	for _, want := range []string{
		"udp:[2001:db8::10]->[2001:db8::53]:5353@1=drop",
		"udp:[2001:db8::53]:5353->[2001:db8::10]@1=drop",
	} {
		if !slices.Contains(executedPlans, want) {
			t.Fatalf("executedPlans %v missing bracketed IPv6 site %q", executedPlans, want)
		}
	}
}

type eofOnceConn struct {
	net.Conn
	returnedEOF atomic.Bool
}

func (c *eofOnceConn) Read(b []byte) (int, error) {
	if c.returnedEOF.CompareAndSwap(false, true) {
		return 0, io.EOF
	}
	return c.Conn.Read(b)
}

func TestRewrappedConnSharesDirectionalSerialization(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	explore.Replay(t, "second@1=drop-silent", func(x *explore.T) {
		srv, cli := wiretest.NewPipePair()
		x.Cleanup(func() {
			_ = srv.Close()
			_ = cli.Close()
		})
		fc := wiretest.WrapConn(cli, wiretest.StreamFault{
			Delay:     time.Second,
			Direction: wiretest.DirOutbound,
		})
		first := x.WrapConn(fc, "first")
		second := x.WrapConn(first, "second", explore.WithWriteFaults(explore.TransferDropSilent()))

		w1 := make(chan error, 1)
		go func() {
			_, err := first.Write([]byte("FIRST"))
			w1 <- err
		}()
		synctest.Wait()

		if _, err := second.Write([]byte("SECOND")); err != nil {
			x.Fatalf("second Write err = %v, want nil", err)
		}
		if err := <-w1; err != nil {
			x.Fatalf("first Write err = %v, want nil", err)
		}
		_ = second.Close()

		got, err := io.ReadAll(srv)
		if err != nil {
			x.Fatalf("ReadAll err = %v", err)
		}
		if string(got) != "FIRST" {
			x.Fatalf("peer received %q, want %q", string(got), "FIRST")
		}
	})

	explore.Replay(t, "second:in@1=drop-silent", func(x *explore.T) {
		srv, cli := wiretest.NewPipePair()
		x.Cleanup(func() {
			_ = srv.Close()
			_ = cli.Close()
		})
		fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
		first := x.WrapConn(fc, "first:in", explore.WithWriteFaults(), explore.WithReadFaults(explore.TransferDropSilent()))
		second := x.WrapConn(first, "second:in", explore.WithWriteFaults(), explore.WithReadFaults(explore.TransferDropSilent()))

		type readRes struct {
			data string
			err  error
		}
		r1Ch := make(chan readRes, 1)
		go func() {
			var buf [16]byte
			n, err := first.Read(buf[:])
			r1Ch <- readRes{data: string(buf[:n]), err: err}
		}()
		synctest.Wait()

		r2Ch := make(chan readRes, 1)
		go func() {
			var buf [16]byte
			n, err := second.Read(buf[:])
			r2Ch <- readRes{data: string(buf[:n]), err: err}
		}()
		synctest.Wait()

		if _, err := srv.Write([]byte("MSG1")); err != nil {
			x.Fatalf("srv Write MSG1: %v", err)
		}
		r1 := <-r1Ch
		if r1.err != nil || r1.data != "MSG1" {
			x.Fatalf("first Read = (%q, %v), want (\"MSG1\", nil)", r1.data, r1.err)
		}

		if _, err := srv.Write([]byte("MSG2")); err != nil {
			x.Fatalf("srv Write MSG2: %v", err)
		}
		synctest.Wait()
		if _, err := srv.Write([]byte("MSG3")); err != nil {
			x.Fatalf("srv Write MSG3: %v", err)
		}
		r2 := <-r2Ch
		if r2.err != nil || r2.data != "MSG3" {
			x.Fatalf("second Read = (%q, %v), want (\"MSG3\", nil)", r2.data, r2.err)
		}
	})
}

func TestDirectWrapConnBeforeFirstWritePreservesPendingReplyDrop(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("direct_wrap_after_drop_reply_does_not_double_count_or_overwrite", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9520")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				if x.FailAfter("rpc") {
					x.DropReplyAddr(raw.RemoteAddr().String(), wiretest.DropSilent)
				}
				c := x.WrapConn(raw, "srv")
				_, _ = c.Write([]byte("reply"))
				_ = c.Close()
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9520")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone

			switch x.Plan().String() {
			case "none":
				if rErr != nil || string(got) != "reply" {
					x.Fatalf("baseline ReadAll = (%q, %v), want (\"reply\", nil)", string(got), rErr)
				}
			case "rpc@1=fail-after":
				if rErr != nil || len(got) != 0 {
					x.Fatalf("fail-after ReadAll = (%q, %v), want (\"\", nil) for DropSilent", string(got), rErr)
				}
			}
		}, explore.WithMaxFaults(2))

		for _, p := range executedPlans {
			if strings.Contains(p, "rpc@1=fail-after") && strings.Contains(p, "srv@1=") {
				t.Fatalf("direct WrapConn double-counted reply drop into plan %q in %v", p, executedPlans)
			}
		}
	})

	t.Run("two_pending_silent_drops_across_direct_wrap_stay_two", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9521")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				addr := raw.RemoteAddr().String()
				x.DropReplyAddr(addr, wiretest.DropSilent)
				c := x.WrapConn(raw, "srv", explore.WithWriteFaults())
				x.DropReplyAddr(addr, wiretest.DropSilent)
				_, _ = c.Write([]byte("DROP1\n"))
				_, _ = c.Write([]byte("DROP2\n"))
				_, _ = c.Write([]byte("KEEP3\n"))
				_ = c.Close()
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9521")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil || string(got) != "KEEP3\n" {
				x.Fatalf("client ReadAll = (%q, %v), want (\"KEEP3\\n\", nil)", string(got), rErr)
			}
		})
	})
}

func TestStreamFaultsOnlyCreditEffectiveInjections(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("reset_under_persistent_fail_remains_unfired", func(t *testing.T) {
		sentinel := errors.New("persistent outbound fail")
		var injectedAfterSecond int
		rep, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "stream", explore.WithWriteFaults(
				explore.TransferFail("fail", sentinel),
				explore.TransferReset(),
			))

			if _, err1 := ec.Write([]byte("ONE")); !errors.Is(err1, sentinel) {
				x.Fatalf("write 1 err = %v, want sentinel", err1)
			}
			if _, err2 := ec.Write([]byte("TWO")); !errors.Is(err2, sentinel) {
				x.Fatalf("write 2 err = %v, want sentinel", err2)
			}
			injectedAfterSecond = x.InjectedFaults()
			x.Sometimes("two-faults-injected", injectedAfterSecond == 2)

			ec.FaultConn().Fail(wiretest.DirOutbound, nil)
			if _, err3 := ec.Write([]byte("THREE")); err3 != nil {
				x.Fatalf("write 3 after clearing Fail err = %v, want nil", err3)
			}
			_ = ec.Close()
			got, rErr := io.ReadAll(srv)
			if rErr != nil || string(got) != "THREE" {
				x.Fatalf("peer ReadAll = (%q, %v), want (\"THREE\", nil)", string(got), rErr)
			}
		}, explore.WithReplay("stream@1=err:fail,stream@2=reset"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay for inapplicable stream@2=reset", err)
		}
		if injectedAfterSecond != 1 {
			t.Fatalf("InjectedFaults() after second write = %d, want 1", injectedAfterSecond)
		}
		if rep.Sometimes["two-faults-injected"].TrueCount != 0 {
			t.Fatalf("Sometimes TrueCount = %d, want 0", rep.Sometimes["two-faults-injected"].TrueCount)
		}
	})

	t.Run("reset_on_already_disconnected_after_bytes_remains_unfired", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				DisconnectAfterBytes: 1,
				Direction:            wiretest.DirOutbound,
			})
			ec := x.WrapConn(fc, "write", explore.WithWriteFaults(explore.TransferReset()))

			if n, err1 := ec.Write([]byte("A")); n != 1 || err1 != nil {
				x.Fatalf("write 1 = (%d, %v), want (1, nil)", n, err1)
			}
			if _, err2 := ec.Write([]byte("B")); !errors.Is(err2, wiretest.ErrDisconnected) {
				x.Fatalf("write 2 = %v, want ErrDisconnected", err2)
			}
		}, explore.WithReplay("write@2=reset"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay for write@2=reset on disconnected transport", err)
		}

		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{
				DisconnectAfterBytes: 1,
				Direction:            wiretest.DirOutbound,
			})
			ec := x.WrapConn(fc, "write", explore.WithWriteFaults(explore.TransferReset()))
			_, _ = ec.Write([]byte("A"))
			_, _ = ec.Write([]byte("B"))
		}, explore.WithMaxFaults(1))
		if slices.Contains(executedPlans, "write@2=reset") {
			t.Fatalf("Run discovered write@2=reset on disconnected transport: %v", executedPlans)
		}
	})
}

func TestReadCloseProbePreservesCallerInboundFailAndFailStaysDirectional(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("inbound_fail_eof_is_not_cleared_by_read_close_replay", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			fc.Fail(wiretest.DirInbound, io.EOF)
			if _, wErr := srv.Write([]byte("DATA")); wErr != nil {
				x.Fatalf("srv Write: %v", wErr)
			}
			ec := x.WrapConn(fc, "in",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferClose()),
			)

			var buf [16]byte
			if n, err1 := ec.Read(buf[:]); n != 0 || !errors.Is(err1, io.EOF) {
				x.Fatalf("first Read = (%d, %v), want (0, io.EOF)", n, err1)
			}
			if n, err2 := ec.Read(buf[:]); n != 0 || !errors.Is(err2, io.EOF) {
				x.Fatalf("second Read = (%q, %v), want (0, io.EOF) with caller Fail preserved", string(buf[:n]), err2)
			}
		}, explore.WithReplay("in@1=close"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay when inbound Fail blocks in@1=close", err)
		}
	})

	t.Run("outbound_fail_net_err_closed_keeps_inbound_read_and_recovery_working", func(t *testing.T) {
		explore.Replay(t, "out@1=err:closed", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			if _, wErr := srv.Write([]byte("DATA")); wErr != nil {
				x.Fatalf("srv Write: %v", wErr)
			}
			ec := x.WrapConn(cli, "out",
				explore.WithWriteFaults(explore.TransferFail("closed", net.ErrClosed)),
			)

			if _, wErr := ec.Write([]byte("FAIL")); !errors.Is(wErr, net.ErrClosed) {
				x.Fatalf("Write 1 err = %v, want net.ErrClosed", wErr)
			}

			var buf [16]byte
			n, rErr := ec.Read(buf[:])
			if rErr != nil || string(buf[:n]) != "DATA" {
				x.Fatalf("Read after outbound Fail(net.ErrClosed) = (%q, %v), want (\"DATA\", nil)", string(buf[:n]), rErr)
			}

			ec.FaultConn().Fail(wiretest.DirOutbound, nil)
			if _, wErr := ec.Write([]byte("OK")); wErr != nil {
				x.Fatalf("Write after clearing Fail err = %v, want nil", wErr)
			}
			_ = ec.Close()

			got, err := io.ReadAll(srv)
			if err != nil || string(got) != "OK" {
				x.Fatalf("srv ReadAll = (%q, %v), want (\"OK\", nil)", string(got), err)
			}
		})
	})

	t.Run("read_drop_silent_credits_on_consumption_for_retry_discovery_and_deadlock_attribution", func(t *testing.T) {
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "cli:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferDropSilent()),
			)

			acked := make(chan struct{})
			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				_, _ = srv.Write([]byte("MSG1"))
				select {
				case <-acked:
					return
				case <-time.After(10 * time.Millisecond):
				}
				if x.Fault("srv:retransmit") {
					_, _ = srv.Write([]byte("MSG2"))
					return
				}
				_, _ = srv.Write([]byte("MSG1"))
			}()

			var buf [16]byte
			n, err := ec.Read(buf[:])
			close(acked)
			<-srvDone
			if err != nil || n == 0 {
				x.Fatalf("Read = (%d, %v), want non-empty payload", n, err)
			}
		}, explore.WithMaxFaults(2))

		if !slices.Contains(executedPlans, "cli:read@1=drop-silent,srv:retransmit@1=fault") {
			t.Fatalf("Run missed retry-only 2-fault plan after inbound DropSilent; executed=%v", executedPlans)
		}

		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			x.OnStall(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "cli:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferDropSilent()),
			)
			_, _ = srv.Write([]byte("ONLY"))
			var buf [16]byte
			_, _ = ec.Read(buf[:])
		},
			explore.WithRealTime(),
			explore.WithStallTimeout(25*time.Millisecond),
			explore.WithReplay("cli:read@1=drop-silent"),
		)

		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) == 0 || expErr.Failures[0].Kind != explore.FailureStall {
			t.Fatalf("err = %v, want FailureStall when inbound DropSilent drops sole message", err)
		}
		if got := len(expErr.Failures[0].Injected); got != 1 {
			t.Fatalf("FailureStall Injected len = %d, want 1 (drop-silent consumed before stall): %+v", got, expErr.Failures[0].Injected)
		}
	})

	t.Run("pre_armed_inbound_drop_prevents_double_credit_and_overwrite", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			fc.DropNext(wiretest.DirInbound, wiretest.DropReset)
			_, _ = srv.Write([]byte("DATA"))

			ec := x.WrapConn(fc, "srv:read",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferReset(), explore.TransferDropSilent()),
			)
			var buf [16]byte
			if _, rErr := ec.Read(buf[:]); !errors.Is(rErr, syscall.ECONNRESET) {
				x.Fatalf("Read err = %v, want ECONNRESET from pre-armed DropReset", rErr)
			}
		}, explore.WithReplay("srv:read@1=drop-silent"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay when pre-armed inbound drop blocks srv:read@1=drop-silent", err)
		}
	})

	t.Run("direct_fault_conn_close_transitions_disconnected_gate_to_closed", func(t *testing.T) {
		explore.Replay(t, "write@1=reset", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "write", explore.WithWriteFaults(explore.TransferReset()))
			if _, err := ec.Write([]byte("A")); !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("Write 1 err = %v, want ErrDisconnected", err)
			}
			_ = ec.FaultConn().Close()
			if _, err := ec.Write([]byte("B")); !errors.Is(err, net.ErrClosed) {
				x.Fatalf("Write 2 after direct fc.Close() err = %v, want net.ErrClosed", err)
			}
		})
	})

	t.Run("direct_fault_conn_close_after_partial_reset_transitions_to_closed", func(t *testing.T) {
		explore.Replay(t, "write@1=partial-reset:0", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "write", explore.WithWriteFaults(explore.TransferPartialReset(0)))
			if _, err := ec.Write([]byte("A")); !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("Write 1 err = %v, want ErrDisconnected", err)
			}
			if _, err := ec.Write([]byte("B")); !errors.Is(err, wiretest.ErrDisconnected) {
				x.Fatalf("Write 2 before fc.Close() err = %v, want ErrDisconnected", err)
			}
			_ = ec.FaultConn().Close()
			if _, err := ec.Write([]byte("C")); !errors.Is(err, net.ErrClosed) {
				x.Fatalf("Write 3 after direct fc.Close() err = %v, want net.ErrClosed", err)
			}
		})
	})
}

type dynamicUncomparableErr struct {
	v any
}

func (dynamicUncomparableErr) Error() string { return "dynamic uncomparable error" }

func TestStreamFaultEdgeCasesFromPR114Review(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("disarmed_drop_while_stalled_is_not_credited_and_new_caller_drop_is_preserved", func(t *testing.T) {
		var injected int
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "out", explore.WithWriteFaults(explore.TransferDropSilent()))

			fc.Stall(wiretest.DirOutbound, true)
			wDone := make(chan error, 1)
			go func() {
				_, wErr := ec.Write([]byte("HELLO"))
				wDone <- wErr
			}()
			synctest.Wait()

			fc.DropNext(wiretest.DirOutbound, wiretest.DropNone)
			fc.Stall(wiretest.DirOutbound, false)
			if wErr := <-wDone; wErr != nil {
				x.Fatalf("Write err = %v, want nil", wErr)
			}
			injected = x.InjectedFaults()
			_ = ec.Close()

			got, rErr := io.ReadAll(srv)
			if rErr != nil || string(got) != "HELLO" {
				x.Fatalf("peer ReadAll = (%q, %v), want (\"HELLO\", nil)", string(got), rErr)
			}
		}, explore.WithReplay("out@1=drop-silent"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay when drop was disarmed", err)
		}
		if injected != 0 {
			t.Fatalf("InjectedFaults() = %d, want 0 for disarmed drop", injected)
		}

		_, err2 := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "out", explore.WithWriteFaults(explore.TransferDropSilent()))

			fc.Stall(wiretest.DirOutbound, true)
			_ = ec.SetWriteDeadline(time.Now().Add(5 * time.Millisecond))
			wDone := make(chan error, 1)
			go func() {
				_, wErr := ec.Write([]byte("FIRST"))
				wDone <- wErr
			}()
			synctest.Wait()

			// Replace the pending drop with a caller-armed DropReset before timeout.
			fc.DropNext(wiretest.DirOutbound, wiretest.DropReset)
			if wErr := <-wDone; !errors.Is(wErr, os.ErrDeadlineExceeded) {
				x.Fatalf("Write 1 err = %v, want ErrDeadlineExceeded", wErr)
			}

			fc.Stall(wiretest.DirOutbound, false)
			_ = ec.SetWriteDeadline(time.Time{})
			if _, wErr := ec.Write([]byte("SECOND")); !errors.Is(wErr, wiretest.ErrDisconnected) {
				x.Fatalf("Write 2 err = %v, want ErrDisconnected from preserved caller DropReset", wErr)
			}
		}, explore.WithReplay("out@1=drop-silent"))

		if !errors.As(err2, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err2 = %v, want FailureReplay when caller replaced drop before timeout", err2)
		}
	})

	t.Run("filter_refreshes_deadline_and_drop_state_before_selecting_fault", func(t *testing.T) {
		forced := errors.New("forced outbound fail")
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "out",
				explore.WithWriteFaults(explore.TransferFail("forced", forced)),
				explore.WithTransferFilter(func(explore.TransferInfo) bool {
					time.Sleep(2 * time.Millisecond)
					return true
				}),
			)
			_ = ec.SetWriteDeadline(time.Now().Add(time.Millisecond))
			if _, wErr := ec.Write([]byte("A")); !errors.Is(wErr, os.ErrDeadlineExceeded) {
				x.Fatalf("Write err = %v, want os.ErrDeadlineExceeded", wErr)
			}
		}, explore.WithReplay("out@1=err:forced"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay when deadline expired inside filter", err)
		}

		_, errDrop := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "out",
				explore.WithWriteFaults(explore.TransferDropSilent()),
				explore.WithTransferFilter(func(explore.TransferInfo) bool {
					fc.DropNext(wiretest.DirOutbound, wiretest.DropReset)
					return true
				}),
			)
			if _, wErr := ec.Write([]byte("A")); !errors.Is(wErr, wiretest.ErrDisconnected) {
				x.Fatalf("Write err = %v, want ErrDisconnected from filter-armed DropReset", wErr)
			}
		}, explore.WithReplay("out@1=drop-silent"))

		if !errors.As(errDrop, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("errDrop = %v, want FailureReplay when filter armed DropReset", errDrop)
		}
	})

	t.Run("closing_underlying_pipe_closes_both_wrapper_directions", func(t *testing.T) {
		boom := errors.New("inbound boom")
		_, err := explore.Check(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			ec := x.WrapConn(cli, "both",
				explore.WithWriteFaults(explore.TransferReset()),
				explore.WithReadFaults(explore.TransferFail("boom", boom)),
			)
			_ = cli.Close()
			if _, wErr := ec.Write([]byte("A")); !errors.Is(wErr, net.ErrClosed) {
				x.Fatalf("Write on closed PipeConn err = %v, want net.ErrClosed", wErr)
			}
			var buf [8]byte
			if _, rErr := ec.Read(buf[:]); !errors.Is(rErr, net.ErrClosed) {
				x.Fatalf("Read on closed PipeConn err = %v, want net.ErrClosed", rErr)
			}
		}, explore.WithReplay("both:read@1=err:boom"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("err = %v, want FailureReplay on closed underlying PipeConn", err)
		}
	})

	t.Run("queued_writer_wakes_on_direct_fault_conn_deadline", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			releaseFilter := make(chan struct{})
			inFilter := make(chan struct{})
			first := x.WrapConn(fc, "first",
				explore.WithTransferFilter(func(explore.TransferInfo) bool {
					close(inFilter)
					<-releaseFilter
					return true
				}),
			)
			second := x.WrapConn(first, "second")

			w1Done := make(chan error, 1)
			go func() {
				_, err := first.Write([]byte("ONE"))
				w1Done <- err
			}()
			<-inFilter

			w2Done := make(chan error, 1)
			go func() {
				_, err := second.Write([]byte("TWO"))
				w2Done <- err
			}()
			synctest.Wait()

			if err := fc.SetWriteDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
				x.Fatalf("fc.SetWriteDeadline: %v", err)
			}
			if err := <-w2Done; !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("queued second.Write err = %v, want ErrDeadlineExceeded before filter release", err)
			}

			_ = fc.SetWriteDeadline(time.Time{})
			close(releaseFilter)
			if err := <-w1Done; err != nil {
				x.Fatalf("first.Write err = %v, want nil", err)
			}
		})
	})

	t.Run("dynamic_uncomparable_error_value_does_not_panic", func(t *testing.T) {
		uncompErr := dynamicUncomparableErr{v: []byte("payload")}
		explore.Run(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			fc.Fail(wiretest.DirOutbound, uncompErr)
			ec := x.WrapConn(fc, "out",
				explore.WithWriteFaults(explore.TransferFail("uncomp", uncompErr)),
			)
			_, _ = ec.Write([]byte("A"))
		}, explore.WithMaxFaults(1))
	})

	t.Run("invalid_drop_action_does_not_strand_net_mu", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9530")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				addr := raw.RemoteAddr().String()
				var recovered any
				func() {
					defer func() { recovered = recover() }()
					x.DropReplyAddr(addr, wiretest.DropAction(255))
				}()
				if recovered == nil {
					x.Errorf("expected panic for invalid DropAction(255)")
				}
				// Verify netMu was not stranded by performing follow-up calls.
				x.DropReplyAddr(addr, wiretest.DropSilent)
				c := x.WrapConn(raw, "srv", explore.WithWriteFaults())
				_, _ = c.Write([]byte("DROP"))
				_, _ = c.Write([]byte("KEEP"))
				_ = c.Close()
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9530")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil || string(got) != "KEEP" {
				x.Fatalf("client ReadAll = (%q, %v), want (\"KEEP\", nil)", string(got), rErr)
			}
		})
	})

	t.Run("migrated_reply_drop_is_owned_by_next_write_and_disarmed_on_failure", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			x.AttachNet(vnet)

			ln := vnet.MustListen("tcp", "10.0.0.2:9531")
			x.Cleanup(func() { _ = ln.Close() })

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				x.DropReplyAddr(raw.RemoteAddr().String(), wiretest.DropSilent)
				c := x.WrapConn(raw, "srv", explore.WithWriteFaults())

				c.FaultConn().Stall(wiretest.DirOutbound, true)
				_ = c.SetWriteDeadline(time.Now().Add(5 * time.Millisecond))
				if _, wErr := c.Write([]byte("FAILED_FIRST")); !errors.Is(wErr, os.ErrDeadlineExceeded) {
					x.Errorf("first Write err = %v, want ErrDeadlineExceeded", wErr)
				}
				c.FaultConn().Stall(wiretest.DirOutbound, false)
				_ = c.SetWriteDeadline(time.Time{})
				if _, wErr := c.Write([]byte("RETRY_OK")); wErr != nil {
					x.Errorf("retry Write err = %v, want nil", wErr)
				}
				_ = c.Close()
			}()

			cc, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9531")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			got, rErr := io.ReadAll(cc)
			_ = cc.Close()
			<-srvDone
			if rErr != nil || string(got) != "RETRY_OK" {
				x.Fatalf("client ReadAll = (%q, %v), want (\"RETRY_OK\", nil)", string(got), rErr)
			}
		})
	})

	t.Run("concurrent_writes_same_shared_slice", func(t *testing.T) {
		explore.Run(t, func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})

			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				_, _ = io.Copy(io.Discard, srv)
			}()

			ec := x.WrapConn(cli, "shared-write",
				explore.WithWriteFaults(
					explore.TransferPartialReset(2),
					explore.TransferCustom("nested-write", func(fc explore.FaultControl, buf []byte, _ wiretest.Direction) (int, error) {
						return fc.Write(buf)
					}),
				),
			)

			shared := []byte("HELLO!")
			start := make(chan struct{})
			errs := make(chan error, 2)
			for range 2 {
				go func() {
					<-start
					_, err := ec.Write(shared)
					errs <- err
				}()
			}
			close(start)

			for i := range 2 {
				if err := <-errs; err != nil && strings.Contains(err.Error(), "deferred transfer fault") {
					x.Errorf("write %d leaked internal deferred sentinel: %v", i, err)
				}
			}
			_ = ec.Close()
			_ = srv.Close()
			<-readDone
		}, explore.WithMaxFaults(1))
	})

	t.Run("wrap_conn_on_wrap_packet_conn_does_not_panic", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			pc := wiretest.WrapPacketConn(vnet.MustListenPacket("udp", "10.0.0.1:9601"), wiretest.PacketFault{})
			x.Cleanup(func() { _ = pc.Close() })

			ec := x.WrapConn(pc, "udp-conn")
			if ec == nil {
				x.Fatal("WrapConn returned nil for *wiretest.FaultPacketConn")
			}
		})
	})
}

var _ explore.FaultControl = (*explore.Conn)(nil)

type resettablePipeConn struct {
	net.Conn
	lingerCalls atomic.Int32
	lastLinger  atomic.Int32
}

func (c *resettablePipeConn) SetLinger(sec int) error {
	c.lingerCalls.Add(1)
	c.lastLinger.Store(int32(sec))
	return nil
}

type plainListener struct {
	ln net.Listener
}

func (p plainListener) Accept() (net.Conn, error) { return p.ln.Accept() }
func (p plainListener) Close() error              { return p.ln.Close() }
func (p plainListener) Addr() net.Addr            { return p.ln.Addr() }

type deadlineOnceConn struct {
	net.Conn
	firstEntered chan struct{}
	releaseFirst chan struct{}
	calls        atomic.Int32
	secondData   []byte
}

func (c *deadlineOnceConn) Read(b []byte) (int, error) {
	if c.calls.Add(1) == 1 {
		close(c.firstEntered)
		<-c.releaseFirst
		return 0, os.ErrDeadlineExceeded
	}
	n := copy(b, c.secondData)
	return n, nil
}

func TestTransferPartialResetUsesDisconnectReset(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("delayed_stream_conn_returns_err_disconnected_and_drains_partial_bytes_before_rst", func(t *testing.T) {
		explore.Replay(t, "stream:write@1=partial-reset:2", func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay: 10 * time.Millisecond,
				MaxDelay: 10 * time.Millisecond,
			})

			ln := vnet.MustListen("tcp", "10.0.0.2:9701")
			x.Cleanup(func() { _ = ln.Close() })

			type peerResult struct {
				data []byte
				err  error
			}
			peerCh := make(chan peerResult, 1)
			go func() {
				srv, err := ln.Accept()
				if err != nil {
					peerCh <- peerResult{err: err}
					return
				}
				defer srv.Close()
				var all []byte
				var buf [16]byte
				for {
					n, rErr := srv.Read(buf[:])
					if n > 0 {
						all = append(all, buf[:n]...)
					}
					if rErr != nil {
						peerCh <- peerResult{data: all, err: rErr}
						return
					}
				}
			}()

			cli, err := vnet.NewHost("10.0.0.10").DialContext(x.Context(), "tcp", "10.0.0.2:9701")
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			x.Cleanup(func() { _ = cli.Close() })

			ec := x.WrapConn(cli, "stream:write", explore.WithWriteFaults(explore.TransferPartialReset(2)))
			n, wErr := ec.Write([]byte("ABCDEF"))
			if n != 2 || !errors.Is(wErr, wiretest.ErrDisconnected) {
				x.Fatalf("first Write = (%d, %v), want (2, wiretest.ErrDisconnected)", n, wErr)
			}
			if errors.Is(wErr, net.ErrClosed) {
				x.Fatalf("first Write returned net.ErrClosed instead of ErrDisconnected: %v", wErr)
			}

			n2, wErr2 := ec.Write([]byte("XY"))
			if n2 != 0 || !errors.Is(wErr2, wiretest.ErrDisconnected) {
				x.Fatalf("subsequent Write = (%d, %v), want (0, wiretest.ErrDisconnected)", n2, wErr2)
			}
			if errors.Is(wErr2, net.ErrClosed) {
				x.Fatalf("subsequent Write returned net.ErrClosed instead of ErrDisconnected: %v", wErr2)
			}

			peer := <-peerCh
			if string(peer.data) != "AB" {
				x.Fatalf("peer drained %q, want %q before reset (err=%v)", string(peer.data), "AB", peer.err)
			}
			if !errors.Is(peer.err, syscall.ECONNRESET) {
				x.Fatalf("peer Read err = %v, want syscall.ECONNRESET", peer.err)
			}
		})
	})

	t.Run("wrap_conn_resettable_tcp_style_conn_returns_err_disconnected", func(t *testing.T) {
		explore.Replay(t, "tcpstyle:write@1=partial-reset:2", func(x *explore.T) {
			c1, c2 := net.Pipe()
			x.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			rc := &resettablePipeConn{Conn: c1}
			fc := wiretest.WrapConn(rc, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "tcpstyle:write", explore.WithWriteFaults(explore.TransferPartialReset(2)))

			peerCh := make(chan []byte, 1)
			go func() {
				data, _ := io.ReadAll(c2)
				peerCh <- data
			}()

			n, wErr := ec.Write([]byte("ABCDEF"))
			if n != 2 || !errors.Is(wErr, wiretest.ErrDisconnected) {
				x.Fatalf("first Write = (%d, %v), want (2, wiretest.ErrDisconnected)", n, wErr)
			}
			if rc.lingerCalls.Load() != 1 || rc.lastLinger.Load() != 0 {
				x.Fatalf("SetLinger calls = (%d, last=%d), want (1, 0)", rc.lingerCalls.Load(), rc.lastLinger.Load())
			}

			n2, wErr2 := ec.Write([]byte("XY"))
			if n2 != 0 || !errors.Is(wErr2, wiretest.ErrDisconnected) {
				x.Fatalf("subsequent Write = (%d, %v), want (0, wiretest.ErrDisconnected)", n2, wErr2)
			}
			if errors.Is(wErr2, net.ErrClosed) {
				x.Fatalf("subsequent Write returned net.ErrClosed instead of ErrDisconnected: %v", wErr2)
			}

			if got := <-peerCh; string(got) != "AB" {
				x.Fatalf("peer received %q, want %q", string(got), "AB")
			}
		})
	})
}

func TestWrapConnFaultAttributionSkipsWiretestSubpackages(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	_, err := explore.Check(t, func(x *explore.T) {
		c1, c2 := net.Pipe()
		x.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})
		fc := wiretest.WrapConn(c1, wiretest.StreamFault{})
		ec := x.WrapConn(fc, "out", explore.WithWriteFaults(explore.TransferReset()))
		if _, wErr := ec.Write([]byte("HELLO")); wErr != nil {
			x.Fatalf("write failed: %v", wErr)
		}
	}, explore.WithReplay("out@1=reset"))

	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) == 0 || len(expErr.Failures[0].Injected) == 0 {
		t.Fatalf("Check err = %v, want *explore.Error with injected trace event", err)
	}
	ev := expErr.Failures[0].Injected[0]
	if !strings.HasSuffix(ev.File, "net_stream_test.go") {
		t.Fatalf("injected fault attributed to %s:%d (%s), want net_stream_test.go", ev.File, ev.Line, ev.Func)
	}
	if strings.HasPrefix(ev.Func, "github.com/amikai/antlion/wiretest.") ||
		strings.HasPrefix(ev.Func, "github.com/amikai/antlion/wiretest/internal/") {
		t.Fatalf("injected fault blamed internal wiretest frame %q", ev.Func)
	}
}

func TestConnImplementsFaultControlAndListenerForwardsSetDeadline(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("conn_forwards_fault_control_and_set_linger", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			c1, c2 := net.Pipe()
			x.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			rc := &resettablePipeConn{Conn: c1}
			var fc explore.FaultControl = x.WrapConn(rc, "ctrl", explore.WithWriteFaults())

			if err := fc.SetLinger(3); err != nil {
				x.Fatalf("SetLinger(3): %v", err)
			}
			if rc.lingerCalls.Load() != 1 || rc.lastLinger.Load() != 3 {
				x.Fatalf("SetLinger calls = (%d, last=%d), want (1, 3)", rc.lingerCalls.Load(), rc.lastLinger.Load())
			}

			sentinel := errors.New("forwarded fail")
			fc.Fail(wiretest.DirOutbound, sentinel)
			if _, err := fc.Write([]byte("X")); !errors.Is(err, sentinel) {
				x.Fatalf("Write after Fail err = %v, want %v", err, sentinel)
			}
			fc.Fail(wiretest.DirOutbound, nil)

			fc.Stall(wiretest.DirOutbound, true)
			_ = fc.SetWriteDeadline(time.Now().Add(5 * time.Millisecond))
			if _, err := fc.Write([]byte("X")); !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("Write while Stalled err = %v, want os.ErrDeadlineExceeded", err)
			}
			fc.Stall(wiretest.DirOutbound, false)
			_ = fc.SetWriteDeadline(time.Time{})

			peerCh := make(chan []byte, 1)
			go func() {
				data, _ := io.ReadAll(c2)
				peerCh <- data
			}()

			fc.DropNext(wiretest.DirOutbound, wiretest.DropSilent)
			if n, err := fc.Write([]byte("DROP")); err != nil || n != 4 {
				x.Fatalf("dropped Write = (%d, %v), want (4, nil)", n, err)
			}
			if n, err := fc.Write([]byte("KEEP")); err != nil || n != 4 {
				x.Fatalf("kept Write = (%d, %v), want (4, nil)", n, err)
			}
			_ = fc.Close()
			if got := <-peerCh; string(got) != "KEEP" {
				x.Fatalf("peer received %q, want %q", string(got), "KEEP")
			}

			p1, p2 := net.Pipe()
			x.Cleanup(func() {
				_ = p1.Close()
				_ = p2.Close()
			})
			plainConn := x.WrapConn(p1, "plain", explore.WithWriteFaults())
			if err := plainConn.SetLinger(0); !errors.Is(err, errors.ErrUnsupported) {
				x.Fatalf("SetLinger on net.Pipe = %v, want errors.ErrUnsupported", err)
			}
		})
	})

	t.Run("listener_forwards_set_deadline", func(t *testing.T) {
		explore.Replay(t, "none", func(x *explore.T) {
			pipeLn := wiretest.NewPipeListener()
			x.Cleanup(func() { _ = pipeLn.Close() })
			wrapped := x.WrapListener(pipeLn, "ln")

			if err := wrapped.SetDeadline(time.Now().Add(-time.Second)); err != nil {
				x.Fatalf("wrapped.SetDeadline(past): %v", err)
			}
			if _, err := wrapped.Accept(); !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("wrapped.Accept after expired SetDeadline = %v, want os.ErrDeadlineExceeded", err)
			}

			pipeLn2 := wiretest.NewPipeListener()
			x.Cleanup(func() { _ = pipeLn2.Close() })
			wrappedPlain := x.WrapListener(plainListener{ln: pipeLn2}, "plain-ln")
			if err := wrappedPlain.SetDeadline(time.Now().Add(time.Second)); !errors.Is(err, errors.ErrUnsupported) {
				x.Fatalf("wrappedPlain.SetDeadline = %v, want errors.ErrUnsupported", err)
			}
		})
	})
}

func TestWithPacketServersUnspecifiedAndZonedIPv6(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	runUDPExchange := func(t *testing.T, serverAddrs []net.Addr, bindAddr, clientHost, targetAddr string) []string {
		t.Helper()
		var executedPlans []string
		explore.Run(t, func(x *explore.T) {
			executedPlans = append(executedPlans, x.Plan().String())
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			srv := vnet.MustListenPacket("udp", bindAddr)
			x.Cleanup(func() { _ = srv.Close() })
			x.HookPackets(vnet, explore.WithPacketServers(serverAddrs...))

			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				var buf [16]byte
				_ = srv.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
				n, addr, err := srv.ReadFrom(buf[:])
				if err != nil || n == 0 {
					return
				}
				_, _ = srv.WriteTo([]byte("PONG"), addr)
			}()

			cli, err := vnet.NewHost(clientHost).DialContext(x.Context(), "udp", targetAddr)
			if err != nil {
				x.Fatalf("DialContext: %v", err)
			}
			_ = cli.SetDeadline(time.Now().Add(25 * time.Millisecond))
			_, _ = cli.Write([]byte("PING"))
			var out [16]byte
			_, _ = cli.Read(out[:])
			_ = cli.Close()
			<-srvDone
		}, explore.WithMaxFaults(1))
		return executedPlans
	}

	t.Run("unspecified_ipv4_matches_ipv4_only", func(t *testing.T) {
		v4Plans := runUDPExchange(
			t,
			[]net.Addr{&net.UDPAddr{IP: net.IPv4zero, Port: 5353}},
			"10.0.0.2:5353",
			"10.0.0.10",
			"10.0.0.2:5353",
		)
		for _, want := range []string{
			"udp:10.0.0.10->10.0.0.2:5353@1=drop",
			"udp:10.0.0.2:5353->10.0.0.10@1=drop",
		} {
			if !slices.Contains(v4Plans, want) {
				t.Fatalf("v4Plans %v missing %q", v4Plans, want)
			}
		}

		v6Plans := runUDPExchange(
			t,
			[]net.Addr{&net.UDPAddr{IP: net.IPv4zero, Port: 5353}},
			"[2001:db8::2]:5353",
			"2001:db8::10",
			"[2001:db8::2]:5353",
		)
		if slices.Contains(v6Plans, "udp:[2001:db8::10]->[2001:db8::2]:5353@1=drop") {
			t.Fatalf("0.0.0.0:5353 unexpectedly matched IPv6 server: %v", v6Plans)
		}
	})

	t.Run("unspecified_ipv6_matches_ipv4_and_ipv6", func(t *testing.T) {
		anyAddr := []net.Addr{&net.UDPAddr{IP: net.IPv6unspecified, Port: 5353}}

		v4Plans := runUDPExchange(t, anyAddr, "10.0.0.2:5353", "10.0.0.10", "10.0.0.2:5353")
		for _, want := range []string{
			"udp:10.0.0.10->10.0.0.2:5353@1=drop",
			"udp:10.0.0.2:5353->10.0.0.10@1=drop",
		} {
			if !slices.Contains(v4Plans, want) {
				t.Fatalf("v4Plans %v missing %q", v4Plans, want)
			}
		}

		v6Plans := runUDPExchange(t, anyAddr, "[2001:db8::2]:5353", "2001:db8::10", "[2001:db8::2]:5353")
		for _, want := range []string{
			"udp:[2001:db8::10]->[2001:db8::2]:5353@1=drop",
			"udp:[2001:db8::2]:5353->[2001:db8::10]@1=drop",
		} {
			if !slices.Contains(v6Plans, want) {
				t.Fatalf("v6Plans %v missing %q", v6Plans, want)
			}
		}
	})

	t.Run("zoned_ipv6_server_strips_zone", func(t *testing.T) {
		zoned := []net.Addr{&net.UDPAddr{IP: net.ParseIP("fe80::53"), Port: 5353, Zone: "eth0"}}
		plans := runUDPExchange(t, zoned, "[fe80::53]:5353", "fe80::10", "[fe80::53]:5353")
		for _, want := range []string{
			"udp:[fe80::10]->[fe80::53]:5353@1=drop",
			"udp:[fe80::53]:5353->[fe80::10]@1=drop",
		} {
			if !slices.Contains(plans, want) {
				t.Fatalf("zoned IPv6 plans %v missing %q", plans, want)
			}
		}
	})
}

func TestExpiredDeadlineTransferDoesNotLeakPendingDropToQueuedCaller(t *testing.T) {
	base := leaktest.Snapshot()
	defer func() {
		if leaked := leaktest.Check(base); leaked != "" {
			t.Fatalf("leaked goroutines:\n%s", leaked)
		}
	}()

	t.Run("transfer_drop_cleared_atomically_on_release_before_waking_queued_reader", func(t *testing.T) {
		_, err := explore.Check(t, func(x *explore.T) {
			c1, c2 := net.Pipe()
			x.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			dc := &deadlineOnceConn{
				Conn:         c1,
				firstEntered: make(chan struct{}),
				releaseFirst: make(chan struct{}),
				secondData:   []byte("OK"),
			}
			fc := wiretest.WrapConn(dc, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "in",
				explore.WithWriteFaults(),
				explore.WithReadFaults(explore.TransferReset()),
			)

			r1Err := make(chan error, 1)
			go func() {
				var buf [8]byte
				_, err := ec.Read(buf[:])
				r1Err <- err
			}()
			<-dc.firstEntered

			type readRes struct {
				data string
				err  error
			}
			r2Ch := make(chan readRes, 1)
			go func() {
				var buf [8]byte
				n, err := fc.Read(buf[:])
				r2Ch <- readRes{data: string(buf[:n]), err: err}
			}()
			synctest.Wait()

			close(dc.releaseFirst)

			if err := <-r1Err; !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("first Read err = %v, want os.ErrDeadlineExceeded", err)
			}
			r2 := <-r2Ch
			if r2.err != nil || r2.data != "OK" {
				x.Fatalf("queued second Read = (%q, %v), want (\"OK\", nil) without leaked PendingDrop", r2.data, r2.err)
			}
		}, explore.WithReplay("in@1=reset"))

		var expErr *explore.Error
		if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureReplay {
			t.Fatalf("Check err = %v, want FailureReplay when expired Read cleared its armed drop", err)
		}
	})

	t.Run("partial_reset_zero_cleared_on_expired_write_deadline", func(t *testing.T) {
		explore.Replay(t, "out@1=partial-reset:0", func(x *explore.T) {
			srv, cli := wiretest.NewPipePair()
			x.Cleanup(func() {
				_ = srv.Close()
				_ = cli.Close()
			})
			fc := wiretest.WrapConn(cli, wiretest.StreamFault{})
			ec := x.WrapConn(fc, "out", explore.WithWriteFaults(explore.TransferPartialReset(0)))

			fc.Stall(wiretest.DirOutbound, true)
			_ = ec.SetWriteDeadline(time.Now().Add(5 * time.Millisecond))
			if _, err := ec.Write([]byte("FIRST")); !errors.Is(err, os.ErrDeadlineExceeded) {
				x.Fatalf("first Write err = %v, want os.ErrDeadlineExceeded", err)
			}

			fc.Stall(wiretest.DirOutbound, false)
			_ = ec.SetWriteDeadline(time.Time{})

			peerCh := make(chan []byte, 1)
			go func() {
				data, _ := io.ReadAll(srv)
				peerCh <- data
			}()

			if n, err := fc.Write([]byte("SECOND")); err != nil || n != 6 {
				x.Fatalf("second Write after expired partial-reset:0 = (%d, %v), want (6, nil)", n, err)
			}
			_ = ec.Close()
			if got := <-peerCh; string(got) != "SECOND" {
				x.Fatalf("peer received %q, want %q", string(got), "SECOND")
			}
		})
	})
}
