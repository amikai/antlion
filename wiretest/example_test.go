package wiretest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/ntptest"
	"github.com/amikai/antlion/syslogtest"
	"github.com/amikai/antlion/wiretest"
)

func Example_virtualNetwork() {
	vnet := wiretest.NewNet(42)
	defer vnet.Close()

	srvHost := vnet.NewHost("10.0.0.1")
	ln := srvHost.MustListen("tcp", "10.0.0.1:8080")
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok")
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	cliHost := vnet.NewHost("10.0.0.2")
	client := &http.Client{
		Transport: &http.Transport{DialContext: cliHost.DialContext},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://10.0.0.1:8080/health")
	if err != nil {
		panic(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	cliHost.Isolate()
	outageCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(outageCtx, http.MethodGet, "http://10.0.0.1:8080/health", nil)
	if err != nil {
		panic(err)
	}
	_, outageErr := client.Do(req)

	vnet.HealAll()
	resp2, err := client.Get("http://10.0.0.1:8080/health")
	if err != nil {
		panic(err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	fmt.Println("healthy:", string(body))
	fmt.Println("isolated failed:", outageErr != nil)
	fmt.Println("healed:", string(body2))
	// Output:
	// healthy: ok
	// isolated failed: true
	// healed: ok
}

func Example_synctest() {
	var t testing.T
	synctest.Test(&t, func(t *testing.T) {
		vnet := wiretest.NewNet(42)
		defer vnet.Close()

		srv := vnet.NewHost("10.0.0.1")
		ln := srv.MustListen("tcp", "10.0.0.1:9000")
		defer ln.Close()

		cli := vnet.NewHost("10.0.0.2")
		cli.Isolate()

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err := cli.DialContext(ctx, "tcp", "10.0.0.1:9000")

		fmt.Println("virtual elapsed:", time.Since(start), "timeout:", errors.Is(err, context.DeadlineExceeded))
	})
	// Output:
	// virtual elapsed: 30s timeout: true
}

func Example_pointToPoint() {
	ln := wiretest.NewPipeListener()
	defer ln.Close()

	go func() {
		srv, err := ln.Accept()
		if err != nil {
			return
		}
		defer srv.Close()
		var req [16]byte
		n, err := srv.Read(req[:])
		if err != nil {
			return
		}
		_, _ = io.WriteString(srv, "echo:"+string(req[:n]))
	}()

	raw, err := ln.DialContext(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}
	cli := raw.(*wiretest.StreamConn)
	defer cli.Close()

	cli.DropNext(wiretest.DirOutbound, wiretest.DropSilent)
	_, _ = io.WriteString(cli, "dropped")
	_, _ = io.WriteString(cli, "hello")

	reply, err := io.ReadAll(cli)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(reply))
	// Output:
	// echo:hello
}

func Example_faultWrapper() {
	srvConn, cliConn := wiretest.NewPacketPair(9100, 9101)
	defer srvConn.Close()

	faulty := wiretest.WrapPacketConn(cliConn, wiretest.PacketFault{
		DropFirst:  1,
		TruncateAt: 4,
		Direction:  wiretest.DirOutbound,
	})
	defer faulty.Close()

	_, _ = faulty.Write([]byte("dropped-first"))
	_, _ = faulty.Write([]byte("truncated-second"))

	faulty.SetFault(wiretest.PacketFault{})
	_, _ = faulty.Write([]byte("full-third"))

	var buf [32]byte
	n1, err := srvConn.Read(buf[:])
	if err != nil {
		panic(err)
	}
	first := string(buf[:n1])
	n2, err := srvConn.Read(buf[:])
	if err != nil {
		panic(err)
	}
	second := string(buf[:n2])
	fmt.Println("pkt1:", first, "pkt2:", second)
	// Output:
	// pkt1: trun pkt2: full-third
}

func Example_linkFaultsAndTrace() {
	vnet := wiretest.NewNet(7)
	defer vnet.Close()

	tb := wiretest.NewTraceBuffer(16)
	defer vnet.AddObserver(tb)()

	primary := vnet.MustListenPacket("udp", "10.0.0.1:9000")
	backup := vnet.MustListenPacket("udp", "10.0.0.2:9000")
	cli := vnet.MustListenPacket("udp", "10.0.0.10:40000")

	vnet.SetLinkPacketConfig(cli.LocalAddr(), primary.LocalAddr(), wiretest.PacketConfig{
		DropRate: 1.0,
	})
	vnet.Hold(cli.LocalAddr(), backup.LocalAddr())

	_, _ = cli.WriteTo([]byte("to-primary"), primary.LocalAddr())
	_, _ = cli.WriteTo([]byte("to-backup"), backup.LocalAddr())
	held := vnet.HeldPackets()
	released := vnet.ReleaseAll()

	var buf [16]byte
	_, _, primaryOK := primary.TryReadFrom(buf[:])
	n, _, backupOK := backup.TryReadFrom(buf[:])
	fmt.Println("primary:", primaryOK, "held->released:", held, released, "backup:", backupOK, string(buf[:n]), "traced:", len(tb.Events()) > 0)
	// Output:
	// primary: false held->released: 1 1 backup: true to-backup traced: true
}

func ExampleHost() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	nodeA := vnet.NewHost("10.0.0.1")
	nodeB := vnet.NewHost("10.0.0.2")

	loopA := nodeA.MustListenPacket("udp", "127.0.0.1:7000")
	loopB := nodeB.MustListenPacket("udp", "127.0.0.1:7000")
	defer loopA.Close()
	defer loopB.Close()

	ln := nodeA.MustListen("tcp", "10.0.0.1:8000")
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	conn, err := nodeB.Dial("tcp", "10.0.0.1:8000")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	<-accepted

	nodeA.Crash()

	var buf [16]byte
	_, readErr := conn.Read(buf[:])
	rebound := nodeA.MustListen("tcp", "10.0.0.1:8000")
	defer rebound.Close()

	fmt.Println("peer reset on crash:", errors.Is(readErr, syscall.ECONNRESET))
	fmt.Println("rebound:", rebound.Addr().String())
	// Output:
	// peer reset on crash: true
	// rebound: 10.0.0.1:8000
}

func ExampleWrapListener() {
	ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
		MaxSegment: 8,
	})
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "hello from wiretest")
	}()

	cli, err := ln.DialContext(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	body, err := io.ReadAll(cli)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(body))
	// Output:
	// hello from wiretest
}

func ExampleWrapPacketConn_syslogClient() {
	srvConn, cliConn := wiretest.NewPacketPair(5140, 5141)
	defer cliConn.Close()

	srv := syslogtest.NewUnstartedServer(nil)
	srv.PacketConn = srvConn
	srv.Start()
	defer srv.Close()

	// Drop the first syslog datagram and truncate subsequent ones mid-frame
	// so the collector receives a malformed RFC 5424 message.
	faulty := wiretest.WrapPacketConn(cliConn, wiretest.PacketFault{
		DropFirst:  1,
		TruncateAt: 55,
		Direction:  wiretest.DirOutbound,
	})

	wire := `<34>1 2026-12-02T19:40:00Z host authd 42 LOGIN [auth@32473 user="alice"] ok`
	if _, err := faulty.WriteTo([]byte(wire), srvConn.LocalAddr()); err != nil {
		panic(err)
	}
	if _, err := faulty.WriteTo([]byte(wire), srvConn.LocalAddr()); err != nil {
		panic(err)
	}

	// Clear the fault and resend a clean datagram.
	faulty.SetFault(wiretest.PacketFault{})
	if _, err := faulty.WriteTo([]byte(wire), srvConn.LocalAddr()); err != nil {
		panic(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msgs, err := srv.Wait(ctx, 2)
	if err != nil {
		panic(err)
	}
	fmt.Println("msg1 malformed:", msgs[0].ParseErr != nil, "len:", len(msgs[0].Raw))
	fmt.Println("msg2 malformed:", msgs[1].ParseErr != nil, "msg:", msgs[1].Msg)
	// Output:
	// msg1 malformed: true len: 55
	// msg2 malformed: false msg: ok
}

func ExampleWrapPacketConn_syslogDropRate() {
	srvConn, cliConn := wiretest.NewPacketPair(5142, 5143)
	defer cliConn.Close()

	srv := syslogtest.NewUnstartedServer(nil)
	srv.PacketConn = srvConn
	srv.Start()
	defer srv.Close()

	// Drop 50% of outbound syslog datagrams reproducibly with a fixed Seed.
	faulty := wiretest.WrapPacketConn(cliConn, wiretest.PacketFault{
		DropRate:  0.5,
		Direction: wiretest.DirOutbound,
		Seed:      42,
	})

	for i := range 10 {
		wire := fmt.Sprintf("<14>1 2026-12-02T19:40:00Z host app - MSG%d - event %d", i, i)
		if _, err := faulty.WriteTo([]byte(wire), srvConn.LocalAddr()); err != nil {
			panic(err)
		}
	}

	// Clear faults and send a sentinel so we know all surviving packets arrived.
	faulty.SetFault(wiretest.PacketFault{})
	sentinel := `<14>1 2026-12-02T19:40:01Z host app - DONE - sentinel`
	if _, err := faulty.WriteTo([]byte(sentinel), srvConn.LocalAddr()); err != nil {
		panic(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := srv.WaitFor(ctx, func(m syslogtest.Message) bool {
		return m.MsgID == "DONE"
	}); err != nil {
		panic(err)
	}
	fmt.Println("delivered before sentinel:", srv.Count()-1)
	// Output:
	// delivered before sentinel: 7
}

func ExampleWrapPacketConn_ntpTruncatedReply() {
	srvConn, cliConn := wiretest.NewPacketPair(12301, 12302)
	defer cliConn.Close()

	// Truncate outbound NTP server replies to 24 bytes (shorter than the 48-byte header).
	srv := ntptest.NewUnstartedServer(nil)
	srv.PacketConn = wiretest.WrapPacketConn(srvConn, wiretest.PacketFault{
		TruncateAt: 24,
		Direction:  wiretest.DirOutbound,
	})
	srv.Start()
	defer srv.Close()

	req, err := (ntptest.Packet{
		Version:      4,
		Mode:         ntptest.ModeClient,
		TransmitTime: 0x1234,
	}).MarshalBinary()
	if err != nil {
		panic(err)
	}
	if _, err := cliConn.Write(req); err != nil {
		panic(err)
	}

	buf := make([]byte, ntptest.HeaderSize)
	n, err := cliConn.Read(buf)
	if err != nil {
		panic(err)
	}
	_, err = ntptest.ParsePacket(buf[:n])
	fmt.Println("bytes:", n, "too short:", errors.Is(err, ntptest.ErrPacketTooShort))
	// Output:
	// bytes: 24 too short: true
}

func ExampleWrapListener_httpTruncatedBody() {
	// Cut off server-to-client writes mid-response so the HTTP client receives
	// headers with Content-Length: 1024 followed by an unexpected EOF.
	ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
		DisconnectAfterBytes: 256,
		Direction:            wiretest.DirOutbound,
	})
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1024")
			_, _ = io.WriteString(w, strings.Repeat("a", 1024))
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://pipe/download")
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	fmt.Println("status:", resp.StatusCode, "partial:", len(body) > 0 && len(body) < 1024, "unexpected EOF:", errors.Is(err, io.ErrUnexpectedEOF))
	// Output:
	// status: 200 partial: true unexpected EOF: true
}

func ExampleWrapListener_httpResetOnDisconnect() {
	// Abort the connection with a simulated TCP RST (ECONNRESET) while the
	// server is writing the response headers.
	ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
		DisconnectAfterBytes: 16,
		ResetOnDisconnect:    true,
		Direction:            wiretest.DirOutbound,
	})
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1024")
			_, _ = io.WriteString(w, strings.Repeat("b", 1024))
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}
	defer client.CloseIdleConnections()

	_, err := client.Get("http://pipe/download")
	fmt.Println("conn reset:", errors.Is(err, syscall.ECONNRESET))
	// Output:
	// conn reset: true
}

func ExampleWrapListener_httpSegmented() {
	// Split every read and write into 7-byte segments across HTTP headers and body.
	ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
		MaxSegment: 7,
	})
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "segmented response payload")
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://pipe/health")
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		panic(err)
	}
	fmt.Println(resp.StatusCode, string(body))
	// Output:
	// 200 segmented response payload
}

func ExampleWrapListener_httpTimeout() {
	// Delay server responses long enough to trigger the HTTP client's timeout;
	// wiretest.FaultConn wakes immediately when the client closes the timed-out conn.
	ln := wiretest.WrapListener(wiretest.NewPipeListener(), wiretest.StreamFault{
		Delay:     5 * time.Second,
		Direction: wiretest.DirOutbound,
	})
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "too late")
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	client := &http.Client{
		Timeout: 20 * time.Millisecond,
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}
	defer client.CloseIdleConnections()

	_, err := client.Get("http://pipe/slow")
	var netErr net.Error
	fmt.Println("timeout:", errors.As(err, &netErr) && netErr.Timeout())
	// Output:
	// timeout: true
}

func ExampleWrapConn_syslogTCPDisconnect() {
	ln := wiretest.NewPipeListener()
	srv := syslogtest.NewUnstartedServer(nil)
	srv.Listener = ln
	srv.Start()
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rawConn, err := ln.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}

	payload := `<14>1 2026-12-02T19:40:00Z host app - ID1 - first`
	frame1 := fmt.Sprintf("%d %s", len(payload), payload)
	payload2 := `<14>1 2026-12-02T19:40:01Z host app - ID2 - second`
	frame2 := fmt.Sprintf("%d %s", len(payload2), payload2)

	// Deliver frame1 in 16-byte TCP segments, then disconnect halfway through frame2.
	conn := wiretest.WrapConn(rawConn, wiretest.StreamFault{
		MaxSegment:           16,
		DisconnectAfterBytes: int64(len(frame1) + 20),
		Direction:            wiretest.DirOutbound,
	})
	defer conn.Close()

	if _, err := io.WriteString(conn, frame1); err != nil {
		panic(err)
	}
	_, writeErr := io.WriteString(conn, frame2)

	msgs, err := srv.Wait(ctx, 1)
	if err != nil {
		panic(err)
	}
	fmt.Println("frame1:", msgs[0].MsgID, msgs[0].Msg)
	fmt.Println("frame2 disconnected:", errors.Is(writeErr, wiretest.ErrDisconnected))
	// Output:
	// frame1: ID1 first
	// frame2 disconnected: true
}

func ExampleNewPipePair() {
	srv, cli := wiretest.NewPipePair()
	defer srv.Close()
	defer cli.Close()

	cli.DropNext(wiretest.DirOutbound, wiretest.DropSilent)
	if _, err := cli.Write([]byte("lost-attempt")); err != nil {
		panic(err)
	}
	if _, err := cli.Write([]byte("delivered-retry")); err != nil {
		panic(err)
	}

	buf := make([]byte, 32)
	n, err := srv.Read(buf)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(buf[:n]))
	// Output:
	// delivered-retry
}

func ExampleStreamConn_Reset() {
	srv, cli := wiretest.NewPipePair()
	defer srv.Close()
	defer cli.Close()

	// Write unread data into the client's buffer, then abort with Reset.
	if _, err := srv.Write([]byte("unread-bytes")); err != nil {
		panic(err)
	}
	if err := srv.Reset(); err != nil {
		panic(err)
	}

	buf := make([]byte, 32)
	n, err := cli.Read(buf)
	fmt.Println("read bytes:", n, "conn reset:", errors.Is(err, syscall.ECONNRESET))
	// Output:
	// read bytes: 0 conn reset: true
}

func ExampleNet() {
	vnet := wiretest.NewNet(42)
	defer vnet.Close()

	ln := vnet.MustListen("tcp", "127.0.0.1:8080")
	udpSrv := vnet.MustListenPacket("udp", "127.0.0.1:8080")

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = io.WriteString(conn, "tcp-ok")
			_ = conn.Close()
		}
	}()

	vnet.Isolate(ln.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	_, blockedErr := vnet.DialContext(ctx, "tcp", "127.0.0.1:8080")
	cancel()

	vnet.HealAll()

	tcpCli, err := vnet.Dial("tcp", "127.0.0.1:8080")
	if err != nil {
		panic(err)
	}
	tcpBody, err := io.ReadAll(tcpCli)
	if err != nil {
		panic(err)
	}
	_ = tcpCli.Close()

	udpCli, err := vnet.Dial("udp", "127.0.0.1:8080")
	if err != nil {
		panic(err)
	}
	defer udpCli.Close()
	if _, err := udpCli.Write([]byte("udp-ok")); err != nil {
		panic(err)
	}
	var pkt [16]byte
	n, _, err := udpSrv.ReadFrom(pkt[:])
	if err != nil {
		panic(err)
	}

	fmt.Println("blocked timeout:", errors.Is(blockedErr, context.DeadlineExceeded))
	fmt.Println("healed:", string(tcpBody), string(pkt[:n]))
	// Output:
	// blocked timeout: true
	// healed: tcp-ok udp-ok
}

func ExampleNet_grayFailureAndHoldRelease() {
	vnet := wiretest.NewNet(7)
	defer vnet.Close()

	primary := vnet.MustListenPacket("udp", "127.0.0.1:9001")
	secondary := vnet.MustListenPacket("udp", "127.0.0.2:9001")
	client := vnet.MustListenPacket("udp", "127.0.0.10:40000")

	// Degrade only the client -> primary path (100% drop), leaving secondary healthy.
	vnet.SetLinkPacketConfig(client.LocalAddr(), primary.LocalAddr(), wiretest.PacketConfig{
		DropRate: 1.0,
	})
	_, _ = client.WriteTo([]byte("req-primary"), primary.LocalAddr())
	_, _ = client.WriteTo([]byte("req-secondary"), secondary.LocalAddr())

	var buf [32]byte
	_, _, primaryOK := primary.TryReadFrom(buf[:])
	n, _, secondaryOK := secondary.TryReadFrom(buf[:])
	firstMsg := string(buf[:n])

	// Hold client -> secondary datagrams in flight, then release them as a burst.
	vnet.Hold(client.LocalAddr(), secondary.LocalAddr())
	_, _ = client.WriteTo([]byte("burst-1"), secondary.LocalAddr())
	_, _ = client.WriteTo([]byte("burst-2"), secondary.LocalAddr())
	heldBefore := vnet.HeldPackets()
	released := vnet.Release(client.LocalAddr(), secondary.LocalAddr())

	n1, _, _ := secondary.TryReadFrom(buf[:])
	m1 := string(buf[:n1])
	n2, _, _ := secondary.TryReadFrom(buf[:])
	m2 := string(buf[:n2])

	fmt.Println("primary:", primaryOK, "secondary:", secondaryOK, firstMsg)
	fmt.Println("held:", heldBefore, "released:", released, "burst:", m1, m2)
	// Output:
	// primary: false secondary: true req-secondary
	// held: 2 released: 2 burst: burst-1 burst-2
}

func ExampleNet_PartitionHalves() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	n1 := vnet.MustListenPacket("udp", "10.0.0.1:9000")
	n2 := vnet.MustListenPacket("udp", "10.0.0.2:9000")
	n3 := vnet.MustListenPacket("udp", "10.0.0.3:9000")

	vnet.PartitionHalves(
		[]net.Addr{n1.LocalAddr(), n2.LocalAddr()},
		[]net.Addr{n3.LocalAddr()},
	)

	_, _ = n1.WriteTo([]byte("quorum"), n2.LocalAddr())
	_, _ = n1.WriteTo([]byte("blocked"), n3.LocalAddr())

	var buf [16]byte
	_, _, n2Got := n2.TryReadFrom(buf[:])
	_, _, n3Got := n3.TryReadFrom(buf[:])
	fmt.Println("n1->n2:", n2Got, "n1->n3:", n3Got)
	// Output:
	// n1->n2: true n1->n3: false
}

func ExampleNet_AddPacketHook() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	srv := vnet.MustListenPacket("udp", "10.0.0.1:5300")
	cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")

	remove := vnet.AddPacketHook(func(info wiretest.PacketInfo) wiretest.PacketAction {
		if info.Seq == 1 {
			return wiretest.PacketAction{}.Drop()
		}
		return wiretest.PacketAction{}
	})
	defer remove()

	_, _ = cli.WriteTo([]byte("try-1"), srv.LocalAddr())
	_, _ = cli.WriteTo([]byte("try-2"), srv.LocalAddr())

	var buf [16]byte
	n, _, ok := srv.TryReadFrom(buf[:])
	fmt.Println("delivered:", ok, string(buf[:n]), "dropped:", vnet.PacketStats().Dropped)
	// Output:
	// delivered: true try-2 dropped: 1
}

func ExampleTraceBuffer() {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	tb := wiretest.NewTraceBuffer(16)
	remove := vnet.AddObserver(tb)
	defer remove()

	srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
	cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
	_, _ = cli.WriteTo([]byte("ping"), srv.LocalAddr())

	events := tb.Events()
	fmt.Println("events:", len(events),
		events[0].Kind == wiretest.TracePacketSent,
		events[1].Kind == wiretest.TracePacketDelivered)
	// Output:
	// events: 2 true true
}
