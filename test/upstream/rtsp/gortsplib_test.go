package rtsp_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/wrap"
	"github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/conn"
	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/bluenviron/gortsplib/v5/pkg/headers"
	"github.com/bluenviron/gortsplib/v5/pkg/rtpreceiver"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
)

// tcpAddrConn wraps a wiretest net.Conn to guarantee LocalAddr/RemoteAddr are *net.TCPAddr
// if needed, since gortsplib type-asserts *net.TCPAddr.
type tcpAddrConn struct {
	net.Conn
}

func asTCPAddr(a net.Addr) net.Addr {
	if ta, ok := a.(*net.TCPAddr); ok {
		return ta
	}
	host, portStr, err := net.SplitHostPort(a.String())
	if err != nil {
		return a
	}
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return &net.TCPAddr{IP: net.ParseIP(host), Port: port}
}

func (c tcpAddrConn) LocalAddr() net.Addr  { return asTCPAddr(c.Conn.LocalAddr()) }
func (c tcpAddrConn) RemoteAddr() net.Addr { return asTCPAddr(c.Conn.RemoteAddr()) }

type tcpAddrListener struct {
	net.Listener
}

func (l tcpAddrListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return tcpAddrConn{c}, nil
}

func (l tcpAddrListener) Addr() net.Addr { return asTCPAddr(l.Listener.Addr()) }

// TestBug1_InterleavedChannelOverflowServer verifies that Server accepts
// out-of-range TCP interleaved channel IDs (> 255), causing silent 8-bit
// truncation and cross-track channel collision on the wire.
func TestGortsplibInterleavedChannelOverflowServer(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: server accepts interleaved channel IDs > 255 and truncates to uint8")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		media0 := &description.Media{
			Type:    description.MediaTypeVideo,
			Formats: []format.Format{&format.H264{PayloadTyp: 96}},
		}
		media1 := &description.Media{
			Type:    description.MediaTypeAudio,
			Formats: []format.Format{&format.G711{PayloadTyp: 0, MULaw: true, SampleRate: 8000, ChannelCount: 1}},
		}
		desc := &description.Session{Medias: []*description.Media{media0, media1}}

		var stream *gortsplib.ServerStream
		srv := &gortsplib.Server{
			RTSPAddress: "127.0.0.1:8554",
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrListener{ln}, nil
			},
		}
		srv.Handler = &simpleHandler{
			onDescribe: func(ctx *gortsplib.ServerHandlerOnDescribeCtx) (*base.Response, *gortsplib.ServerStream, error) {
				return &base.Response{StatusCode: base.StatusOK}, stream, nil
			},
			onSetup: func(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
				return &base.Response{StatusCode: base.StatusOK}, stream, nil
			},
			onPlay: func(ctx *gortsplib.ServerHandlerOnPlayCtx) (*base.Response, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil
			},
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		stream = &gortsplib.ServerStream{Server: srv, Desc: desc}
		if err := stream.Initialize(); err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		nc, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8554")
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()

		rc := conn.NewConn(bufio.NewReader(nc), nc)
		u0, _ := base.ParseURL("rtsp://127.0.0.1:8554/stream/trackID=0")
		u1, _ := base.ParseURL("rtsp://127.0.0.1:8554/stream/trackID=1")
		uBase, _ := base.ParseURL("rtsp://127.0.0.1:8554/stream")

		// SETUP media0 on interleaved=0-1
		if err := rc.WriteRequest(&base.Request{
			Method: base.Setup,
			URL:    u0,
			Header: base.Header{
				"CSeq":      {"1"},
				"Transport": {"RTP/AVP/TCP;unicast;interleaved=0-1"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		res0, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		var sx headers.Session
		if err := sx.Unmarshal(res0.Header["Session"]); err != nil {
			t.Fatal(err)
		}

		// SETUP media1 on interleaved=256-257 (outside 8-bit channel space 0..255!)
		if err := rc.WriteRequest(&base.Request{
			Method: base.Setup,
			URL:    u1,
			Header: base.Header{
				"CSeq":      {"2"},
				"Session":   {sx.Session},
				"Transport": {"RTP/AVP/TCP;unicast;interleaved=256-257"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		res1, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("SETUP media1 interleaved=256-257 status=%d Transport=%v", res1.StatusCode, res1.Header["Transport"])
		if res1.StatusCode != base.StatusOK {
			return
		}

		// PLAY
		if err := rc.WriteRequest(&base.Request{
			Method: base.Play,
			URL:    uBase,
			Header: base.Header{
				"CSeq":    {"3"},
				"Session": {sx.Session},
			},
		}); err != nil {
			t.Fatal(err)
		}
		resPlay, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		if resPlay.StatusCode != base.StatusOK {
			t.Fatalf("PLAY failed: %d", resPlay.StatusCode)
		}

		// Write an RTP packet on media1 (audio, PT=0, negotiated channel 256).
		if err := stream.WritePacketRTP(media1, &rtp.Packet{
			Header:  rtp.Header{Version: 2, PayloadType: 0, SequenceNumber: 42, Timestamp: 100},
			Payload: []byte{0xaa, 0xbb, 0xcc, 0xdd},
		}); err != nil {
			t.Fatal(err)
		}

		fr, err := rc.ReadInterleavedFrame()
		if err != nil {
			t.Fatal(err)
		}
		t.Errorf("BUG: server accepted interleaved=256-257 and sent media1 RTP packet on wire channel %d (collides with media0 channel 0!)", fr.Channel)
	})
}

// TestBug1b_InterleavedChannelOverflowClient verifies that Client accepts a server's
// Transport response with interleaved=256-257 and blackholes incoming packets.
func TestGortsplibInterleavedChannelOverflowClient(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: client accepts interleaved channel IDs > 255")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln, err := vnet.Listen("tcp", "127.0.0.1:8555")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		go func() {
			sc, err := ln.Accept()
			if err != nil {
				return
			}
			defer sc.Close()
			rc := conn.NewConn(bufio.NewReader(sc), sc)
			for {
				req, err := rc.ReadRequest()
				if err != nil {
					return
				}
				switch req.Method {
				case base.Options:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Public": {"DESCRIBE, SETUP, PLAY, TEARDOWN"}}})
				case base.Setup:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"sess1"}, "Transport": {"RTP/AVP/TCP;unicast;interleaved=256-257"}}})
				case base.Play:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"sess1"}}})
				case base.Teardown:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"]}})
					return
				}
			}
		}()

		proto := gortsplib.ProtocolTCP
		c := &gortsplib.Client{
			Scheme:   "rtsp",
			Host:     "127.0.0.1:8555",
			Protocol: &proto,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				nc, err := vnet.DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrConn{nc}, nil
			},
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		u, _ := base.ParseURL("rtsp://127.0.0.1:8555/stream")
		m := &description.Media{
			Type:    description.MediaTypeVideo,
			Control: "trackID=0",
			Formats: []format.Format{&format.H264{PayloadTyp: 96}},
		}
		res, err := c.Setup(u, m, 0, 0)
		if err != nil {
			t.Logf("Client properly rejected invalid interleaved=256-257: %v", err)
			return
		}
		t.Errorf("BUG: client accepted interleaved=256-257 (status=%d, Transport=%v)", res.StatusCode, res.Header["Transport"])
	})
}

// TestBug2_ServerConnReaderSessionStateRace triggers the data race between
// serverConnReader.readFuncStandard reading cr.sc.session.state without a lock
// and ServerSession mutating ss.state under ss.propsMutex via a second connection
// from the same IP.
func TestGortsplibServerConnReaderSessionStateRace(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: data race reading ServerSession.state in serverConnReader.readFuncStandard")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		// Stub UDP listeners so UDP SETUP succeeds inside synctest without real sockets.
		media0 := &description.Media{
			Type:    description.MediaTypeVideo,
			Formats: []format.Format{&format.H264{PayloadTyp: 96, PacketizationMode: 1}},
		}
		desc := &description.Session{Medias: []*description.Media{media0}}

		var stream *gortsplib.ServerStream
		srv := &gortsplib.Server{
			RTSPAddress:    "127.0.0.1:8556",
			UDPRTPAddress:  "127.0.0.1:8000",
			UDPRTCPAddress: "127.0.0.1:8001",
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrListener{ln}, nil
			},
			ListenPacket: func(network, address string) (net.PacketConn, error) {
				ep, err := vnet.ListenPacket(network, address)
				if err != nil {
					return nil, err
				}
				return fakePacketConn{PacketConn: ep}, nil
			},
		}
		srv.Handler = &simpleHandler{
			onSetup: func(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
				return &base.Response{StatusCode: base.StatusOK}, stream, nil
			},
			onPlay: func(ctx *gortsplib.ServerHandlerOnPlayCtx) (*base.Response, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil
			},
			onPause: func(ctx *gortsplib.ServerHandlerOnPauseCtx) (*base.Response, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil
			},
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		stream = &gortsplib.ServerStream{Server: srv, Desc: desc}
		if err := stream.Initialize(); err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		nc1, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8556")
		if err != nil {
			t.Fatal(err)
		}
		defer nc1.Close()
		rc1 := conn.NewConn(bufio.NewReader(nc1), nc1)

		u0, _ := base.ParseURL("rtsp://127.0.0.1:8556/stream/trackID=0")
		uBase, _ := base.ParseURL("rtsp://127.0.0.1:8556/stream")

		if err := rc1.WriteRequest(&base.Request{
			Method: base.Setup,
			URL:    u0,
			Header: base.Header{
				"CSeq":      {"1"},
				"Transport": {"RTP/AVP;unicast;client_port=10000-10001"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := rc1.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		var sx headers.Session
		if err := sx.Unmarshal(res.Header["Session"]); err != nil {
			t.Fatal(err)
		}

		nc2, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8556")
		if err != nil {
			t.Fatal(err)
		}
		defer nc2.Close()
		rc2 := conn.NewConn(bufio.NewReader(nc2), nc2)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 2; i < 42; i++ {
				_ = rc1.WriteRequest(&base.Request{
					Method: base.GetParameter,
					URL:    uBase,
					Header: base.Header{"CSeq": {fmt.Sprintf("%d", i)}, "Session": {sx.Session}},
				})
				_, err := rc1.ReadResponse()
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 1; i < 41; i++ {
				m := base.Play
				if i%2 == 0 {
					m = base.Pause
				}
				_ = rc2.WriteRequest(&base.Request{
					Method: m,
					URL:    uBase,
					Header: base.Header{"CSeq": {fmt.Sprintf("%d", i)}, "Session": {sx.Session}},
				})
				_, err := rc2.ReadResponse()
				if err != nil {
					return
				}
			}
		}()
		wg.Wait()
	})
}

// TestBug3_ClientStatsRaceWithClose triggers the data race (and possible nil deref)
// when Client.Stats() runs concurrently with Client.Close().
func TestGortsplibClientStatsRaceWithClose(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: data race between Client.Stats and Client.Close")
	}
	for iter := 0; iter < 5; iter++ {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			ln, err := vnet.Listen("tcp", "127.0.0.1:8557")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()

			go func() {
				sc, err := ln.Accept()
				if err != nil {
					return
				}
				defer sc.Close()
				rc := conn.NewConn(bufio.NewReader(sc), sc)
				for {
					req, err := rc.ReadRequest()
					if err != nil {
						return
					}
					switch req.Method {
					case base.Options:
						rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Public": {"SETUP, PLAY, TEARDOWN"}}})
					case base.Setup:
						rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}, "Transport": {"RTP/AVP/TCP;unicast;interleaved=0-1"}}})
					case base.Play:
						rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}}})
					case base.Teardown:
						rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"]}})
						return
					}
				}
			}()

			proto := gortsplib.ProtocolTCP
			c := &gortsplib.Client{
				Scheme:   "rtsp",
				Host:     "127.0.0.1:8557",
				Protocol: &proto,
				DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
					nc, err := vnet.DialContext(ctx, network, address)
					if err != nil {
						return nil, err
					}
					return tcpAddrConn{nc}, nil
				},
			}
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			u, _ := base.ParseURL("rtsp://127.0.0.1:8557/stream")
			m := &description.Media{
				Type:    description.MediaTypeVideo,
				Control: "trackID=0",
				Formats: []format.Format{&format.H264{PayloadTyp: 96}},
			}
			if _, err := c.Setup(u, m, 0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Play(nil); err != nil {
				t.Fatal(err)
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 0; i < 200; i++ {
					_ = c.Stats()
				}
			}()
			c.Close()
			<-done
		})
	}
}

// TestBug7_RTPReceiverWrapAndTCPUnderflow checks jitter explosion on 32-bit RTP timestamp
// wraparound and uint16 loss underflow on duplicate/reordered packet over TCP.
func TestGortsplibRTPReceiverWrapAndTCPUnderflow(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: rtpreceiver uint16 loss underflow and 32-bit RTP timestamp wrap jitter spike")
	}
	rr := &rtpreceiver.Receiver{
		ClockRate:            90000,
		LocalSSRC:            1,
		UnrealiableTransport: false,
		Period:               time.Hour,
		WritePacketRTCP:      func(rtcp.Packet) {},
	}
	if err := rr.Initialize(); err != nil {
		t.Fatal(err)
	}
	defer rr.Close()

	t0 := time.Unix(1000, 0)
	// First packet right before 32-bit timestamp wraparound.
	rr.ProcessPacket2(&rtp.Packet{Header: rtp.Header{SequenceNumber: 10, Timestamp: 0xFFFFFFF0, SSRC: 9}}, t0, true)
	// Duplicate sequence number (10 again) + timestamp wrapped by +32 ticks.
	_, lost := rr.ProcessPacket2(&rtp.Packet{Header: rtp.Header{SequenceNumber: 10, Timestamp: 0x00000010, SSRC: 9}}, t0.Add(time.Duration(32)*time.Second/90000), true)
	st := rr.Stats()
	t.Logf("TCP dup seq=10 + 32-tick wrap -> lost=%d, jitter=%v", lost, st.Jitter)
	if lost > 0 {
		t.Errorf("BUG (TCP underflow): duplicate seq 10 reported lost=%d", lost)
	}
	if st.Jitter > 1000 {
		t.Errorf("BUG (32-bit TS wrap jitter): 32-tick wrap produced jitter=%v", st.Jitter)
	}
}

// TestBug9_ClientCloseBlocksOnStalledPeer checks how long Client.Close() blocks when the
// server stops reading TCP after PLAY.
func TestGortsplibClientCloseBlocksOnStalledPeer(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: Client.Close blocks for full WriteTimeout on stalled peer")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln, err := vnet.Listen("tcp", "127.0.0.1:8561")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		var serverConn atomic.Pointer[wrap.Conn]
		ready := make(chan struct{})
		stopSrv := make(chan struct{})
		defer close(stopSrv)
		go func() {
			sc, err := ln.Accept()
			if err != nil {
				return
			}
			defer sc.Close()
			rc := conn.NewConn(bufio.NewReader(sc), sc)
			for {
				req, err := rc.ReadRequest()
				if err != nil {
					return
				}
				switch req.Method {
				case base.Options:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Public": {"SETUP, PLAY, TEARDOWN"}}})
				case base.Setup:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}, "Transport": {"RTP/AVP/TCP;unicast;interleaved=0-1"}}})
				case base.Play:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}}})
					close(ready)
					// Stop reading until test ends!
					<-stopSrv
					return
				}
			}
		}()

		proto := gortsplib.ProtocolTCP
		c := &gortsplib.Client{
			Scheme:       "rtsp",
			Host:         "127.0.0.1:8561",
			Protocol:     &proto,
			WriteTimeout: 5 * time.Second,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				nc, err := vnet.DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				fc := wrap.WrapConn(nc, wrap.StreamFault{})
				serverConn.Store(fc)
				return tcpAddrConn{fc}, nil
			},
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		u, _ := base.ParseURL("rtsp://127.0.0.1:8561/stream")
		m := &description.Media{
			Type:    description.MediaTypeVideo,
			Control: "trackID=0",
			Formats: []format.Format{&format.H264{PayloadTyp: 96}},
		}
		if _, err := c.Setup(u, m, 0, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Play(nil); err != nil {
			t.Fatal(err)
		}
		<-ready
		// Stall outbound writes from client to simulate a blackholed/full-window peer.
		serverConn.Load().Stall(wiretest.DirOutbound, true)
		start := time.Now()
		c.Close()
		elapsed := time.Since(start)
		t.Logf("Client.Close() took %v (WriteTimeout=5s) on stalled peer (virtual clock)", elapsed)
		if elapsed >= 4*time.Second {
			t.Errorf("BUG: Client.Close() blocked for %v waiting for TEARDOWN write on stalled peer", elapsed)
		}
	})
}

// TestBug10_ClientDoPlayUDPWriteErrorCorruptsState checks that when the UDP firewall-opening
// packet write fails inside doPlay, Client fails to clean up state/writer/UDP listeners.
func TestGortsplibClientDoPlayUDPWriteErrorCorruptsState(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: Client.doPlay leaves client stuck in play state on UDP write error")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln, err := vnet.Listen("tcp", "127.0.0.1:8562")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		go func() {
			sc, err := ln.Accept()
			if err != nil {
				return
			}
			defer sc.Close()
			rc := conn.NewConn(bufio.NewReader(sc), sc)
			for {
				req, err := rc.ReadRequest()
				if err != nil {
					return
				}
				switch req.Method {
				case base.Options:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Public": {"SETUP, PLAY, PAUSE, TEARDOWN"}}})
				case base.Setup:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}, "Transport": {"RTP/AVP;unicast;client_port=10000-10001;server_port=20000-20001"}}})
				case base.Play:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"], "Session": {"s1"}}})
				case base.Teardown:
					rc.WriteResponse(&base.Response{StatusCode: base.StatusOK, Header: base.Header{"CSeq": req.Header["CSeq"]}})
					return
				}
			}
		}()

		var failFirstWrite atomic.Bool
		failFirstWrite.Store(true)
		proto := gortsplib.ProtocolUDP
		c := &gortsplib.Client{
			Scheme:   "rtsp",
			Host:     "127.0.0.1:8562",
			Protocol: &proto,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				nc, err := vnet.DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrConn{nc}, nil
			},
			ListenPacket: func(network, address string) (net.PacketConn, error) {
				ep, err := vnet.ListenPacket(network, address)
				if err != nil {
					return nil, err
				}
				return fakePacketConn{PacketConn: ep, failWrite: &failFirstWrite}, nil
			},
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		u, _ := base.ParseURL("rtsp://127.0.0.1:8562/stream")
		m := &description.Media{
			Type:    description.MediaTypeVideo,
			Control: "trackID=0",
			Formats: []format.Format{&format.H264{PayloadTyp: 96, PacketizationMode: 1}},
		}
		if _, err := c.Setup(u, m, 10000, 10001); err != nil {
			t.Fatal(err)
		}
		_, err = c.Play(nil)
		if err == nil {
			t.Fatal("expected first Play to fail on UDP write error")
		}
		t.Logf("First Play failed as expected: %v", err)
		failFirstWrite.Store(false)
		// Retry Play — should succeed if state was rolled back to prePlay!
		_, err2 := c.Play(nil)
		if err2 != nil {
			t.Errorf("BUG: retry Play failed because first Play left client stuck in state=play: %v", err2)
		}
	})
}

// TestBug11_ServerUDPPlayWriteErrorLeaksSession checks whether a UDP write error during
// PLAY leaves the server session stuck in state=play with emptyTimer(), leaking it forever.
func TestGortsplibServerUDPPlayWriteErrorLeaksSession(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: server UDP RECORD session leaks forever when sm.start fails")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		media0 := &description.Media{
			Type:    description.MediaTypeVideo,
			Formats: []format.Format{&format.H264{PayloadTyp: 96, PacketizationMode: 1}},
		}
		desc := &description.Session{Medias: []*description.Media{media0}}

		var stream *gortsplib.ServerStream
		var failWrite atomic.Bool
		var opened, closed atomic.Int32
		var firstSess atomic.Pointer[gortsplib.ServerSession]

		srv := &gortsplib.Server{
			RTSPAddress:    "127.0.0.1:8563",
			UDPRTPAddress:  "127.0.0.1:8010",
			UDPRTCPAddress: "127.0.0.1:8011",
			IdleTimeout:    2 * time.Second,
			ReadTimeout:    2 * time.Second,
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrListener{ln}, nil
			},
			ListenPacket: func(network, address string) (net.PacketConn, error) {
				ep, err := vnet.ListenPacket(network, address)
				if err != nil {
					return nil, err
				}
				return fakePacketConn{PacketConn: ep, failWrite: &failWrite}, nil
			},
		}
		srv.Handler = &simpleHandler{
			onSessionOpen:  func(ctx *gortsplib.ServerHandlerOnSessionOpenCtx) { opened.Add(1); firstSess.Store(ctx.Session) },
			onSessionClose: func(ctx *gortsplib.ServerHandlerOnSessionCloseCtx) { closed.Add(1) },
			onAnnounce: func(ctx *gortsplib.ServerHandlerOnAnnounceCtx) (*base.Response, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil
			},
			onSetup: func(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil, nil
			},
			onRecord: func(ctx *gortsplib.ServerHandlerOnRecordCtx) (*base.Response, error) {
				return &base.Response{StatusCode: base.StatusOK}, nil
			},
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		stream = &gortsplib.ServerStream{Server: srv, Desc: desc}
		if err := stream.Initialize(); err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		// Use RECORD because sm.start() writes firewall-opening UDP packets on RECORD.
		nc, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8563")
		if err != nil {
			t.Fatal(err)
		}
		rc := conn.NewConn(bufio.NewReader(nc), nc)
		uBase, _ := base.ParseURL("rtsp://127.0.0.1:8563/pub")
		u0, _ := base.ParseURL("rtsp://127.0.0.1:8563/pub/trackID=0")
		desc.Medias[0].Control = "trackID=0"
		sdpBytes, _ := desc.Marshal()

		rc.WriteRequest(&base.Request{
			Method: base.Announce,
			URL:    uBase,
			Header: base.Header{"CSeq": {"1"}, "Content-Type": {"application/sdp"}},
			Body:   sdpBytes,
		})
		if _, err := rc.ReadResponse(); err != nil {
			t.Fatal(err)
		}
		rc.WriteRequest(&base.Request{
			Method: base.Setup,
			URL:    u0,
			Header: base.Header{"CSeq": {"2"}, "Transport": {"RTP/AVP;unicast;client_port=12000-12001;mode=record"}},
		})
		resSetup, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		var sx headers.Session
		if err := sx.Unmarshal(resSetup.Header["Session"]); err != nil {
			t.Fatalf("SETUP failed: %d %v", resSetup.StatusCode, err)
		}

		failWrite.Store(true)
		rc.WriteRequest(&base.Request{
			Method: base.Record,
			URL:    uBase,
			Header: base.Header{"CSeq": {"3"}, "Session": {sx.Session}},
		})
		resRec, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("RECORD status=%d (expected 400)", resRec.StatusCode)
		nc.Close()

		// Wait far beyond ReadTimeout and IdleTimeout (virtual clock!).
		time.Sleep(10 * time.Second)
		synctest.Wait()

		t.Logf("After 10s (ReadTimeout=2s, IdleTimeout=2s): opened=%d closed=%d state=%v", opened.Load(), closed.Load(), firstSess.Load().State())
		if closed.Load() == 0 {
			t.Errorf("BUG: UDP RECORD session leaked forever after sm.start() write error (state=%v, never timed out!)", firstSess.Load().State())
		}
	})
}

// TestBug14_HTTPTunnelBase64CRLF checks whether HTTP tunnel server handles standard
// line-wrapped base64 from clients.
func TestGortsplibHTTPTunnelBase64CRLF(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: HTTP tunnel server fails on CRLF-wrapped base64 POST stream")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		var closeErrs []string
		var mu sync.Mutex
		srv := &gortsplib.Server{
			RTSPAddress: "127.0.0.1:8565",
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrListener{ln}, nil
			},
			Handler: &connCloseHandler{onClose: func(err error) {
				mu.Lock()
				closeErrs = append(closeErrs, err.Error())
				mu.Unlock()
			}},
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		gconn, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8565")
		if err != nil {
			t.Fatal(err)
		}
		defer gconn.Close()
		fmt.Fprintf(gconn, "GET / HTTP/1.1\r\nHost: 127.0.0.1:8565\r\nX-Sessioncookie: sess123\r\nAccept: application/x-rtsp-tunnelled\r\n\r\n")
		gres, err := http.ReadResponse(bufio.NewReader(gconn), nil)
		if err != nil {
			t.Fatal(err)
		}
		gres.Body.Close()

		pconn, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8565")
		if err != nil {
			t.Fatal(err)
		}
		defer pconn.Close()
		fmt.Fprintf(pconn, "POST / HTTP/1.1\r\nHost: 127.0.0.1:8565\r\nX-Sessioncookie: sess123\r\nContent-Type: application/x-rtsp-tunnelled\r\nContent-Length: 30000\r\n\r\n")
		// First base64 chunk with trailing CRLF (4 chars + "\r\n" = 6 bytes), followed by more base64.
		// "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\n\r\n" -> base64 "T1BUSU9OUyAqIFJUU1AvMS4wDQpDU2VxOiAxDQoNCg=="
		// Send "T1BU\r\n" then rest.
		pconn.Write([]byte("T1BU\r\n"))
		time.Sleep(10 * time.Millisecond)
		pconn.Write([]byte("SU9OUyAqIFJUU1AvMS4wDQpDU2VxOiAxDQoNCg=="))

		gconn.SetReadDeadline(time.Now().Add(time.Second))
		buf := make([]byte, 512)
		n, err := gconn.Read(buf)
		if err != nil {
			mu.Lock()
			t.Errorf("BUG: HTTP tunnel server failed on CRLF-wrapped base64: client_err=%v server_close_errs=%v", err, closeErrs)
			mu.Unlock()
			return
		}
		t.Logf("HTTP tunnel response: %q", string(buf[:n]))
	})
}

type fakePacketConn struct {
	net.PacketConn
	failWrite *atomic.Bool
}

func (f fakePacketConn) SyscallConn() (syscall.RawConn, error) { return nil, errors.New("unused") }
func (f fakePacketConn) SetReadBuffer(int) error               { return nil }
func (f fakePacketConn) LocalAddr() net.Addr {
	if ua, ok := f.PacketConn.LocalAddr().(*net.UDPAddr); ok {
		return ua
	}
	host, portStr, _ := net.SplitHostPort(f.PacketConn.LocalAddr().String())
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return &net.UDPAddr{IP: net.ParseIP(host), Port: port}
}
func (f fakePacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, a, err := f.PacketConn.ReadFrom(p)
	if err != nil {
		return n, a, err
	}
	if ua, ok := a.(*net.UDPAddr); ok {
		return n, ua, nil
	}
	host, portStr, _ := net.SplitHostPort(a.String())
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return n, &net.UDPAddr{IP: net.ParseIP(host), Port: port}, nil
}
func (f fakePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if f.failWrite != nil && f.failWrite.Load() {
		return 0, errors.New("injected UDP write error")
	}
	return f.PacketConn.WriteTo(p, addr)
}

type connCloseHandler struct {
	simpleHandler
	onClose func(error)
}

func (h *connCloseHandler) OnConnClose(ctx *gortsplib.ServerHandlerOnConnCloseCtx) {
	if h.onClose != nil {
		h.onClose(ctx.Error)
	}
}

type simpleHandler struct {
	onSessionOpen  func(*gortsplib.ServerHandlerOnSessionOpenCtx)
	onSessionClose func(*gortsplib.ServerHandlerOnSessionCloseCtx)
	onDescribe     func(*gortsplib.ServerHandlerOnDescribeCtx) (*base.Response, *gortsplib.ServerStream, error)
	onAnnounce     func(*gortsplib.ServerHandlerOnAnnounceCtx) (*base.Response, error)
	onSetup        func(*gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error)
	onPlay         func(*gortsplib.ServerHandlerOnPlayCtx) (*base.Response, error)
	onRecord       func(*gortsplib.ServerHandlerOnRecordCtx) (*base.Response, error)
	onPause        func(*gortsplib.ServerHandlerOnPauseCtx) (*base.Response, error)
}

func (h *simpleHandler) OnSessionOpen(ctx *gortsplib.ServerHandlerOnSessionOpenCtx) {
	if h.onSessionOpen != nil {
		h.onSessionOpen(ctx)
	}
}
func (h *simpleHandler) OnSessionClose(ctx *gortsplib.ServerHandlerOnSessionCloseCtx) {
	if h.onSessionClose != nil {
		h.onSessionClose(ctx)
	}
}
func (h *simpleHandler) OnDescribe(ctx *gortsplib.ServerHandlerOnDescribeCtx) (*base.Response, *gortsplib.ServerStream, error) {
	if h.onDescribe != nil {
		return h.onDescribe(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotFound}, nil, nil
}
func (h *simpleHandler) OnAnnounce(ctx *gortsplib.ServerHandlerOnAnnounceCtx) (*base.Response, error) {
	if h.onAnnounce != nil {
		return h.onAnnounce(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotImplemented}, nil
}
func (h *simpleHandler) OnSetup(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
	if h.onSetup != nil {
		return h.onSetup(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotImplemented}, nil, nil
}
func (h *simpleHandler) OnPlay(ctx *gortsplib.ServerHandlerOnPlayCtx) (*base.Response, error) {
	if h.onPlay != nil {
		return h.onPlay(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotImplemented}, nil
}
func (h *simpleHandler) OnRecord(ctx *gortsplib.ServerHandlerOnRecordCtx) (*base.Response, error) {
	if h.onRecord != nil {
		return h.onRecord(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotImplemented}, nil
}
func (h *simpleHandler) OnPause(ctx *gortsplib.ServerHandlerOnPauseCtx) (*base.Response, error) {
	if h.onPause != nil {
		return h.onPause(ctx)
	}
	return &base.Response{StatusCode: base.StatusNotImplemented}, nil
}
