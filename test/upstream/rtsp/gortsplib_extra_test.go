package rtsp_test

import (
	"bufio"
	"context"
	"net"
	"os"
	"sync/atomic"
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
	"github.com/pion/rtp"
)

// TestBug1c_ClientPortOverflowServer checks whether Server accepts out-of-range
// UDP client_port values (e.g. 70000-70001).
func TestGortsplibClientPortOverflowServer(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: server accepts UDP client_port > 65535")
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
		srv := &gortsplib.Server{
			RTSPAddress:    "127.0.0.1:8600",
			UDPRTPAddress:  "127.0.0.1:8200",
			UDPRTCPAddress: "127.0.0.1:8201",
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

		nc, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8600")
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		rc := conn.NewConn(bufio.NewReader(nc), nc)
		u0, _ := base.ParseURL("rtsp://127.0.0.1:8600/stream/trackID=0")

		if err := rc.WriteRequest(&base.Request{
			Method: base.Setup,
			URL:    u0,
			Header: base.Header{
				"CSeq":      {"1"},
				"Transport": {"RTP/AVP;unicast;client_port=70000-70001"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		res, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode == base.StatusOK {
			t.Errorf("BUG: server accepted out-of-range UDP client_port=70000-70001: status=%d Transport=%v", res.StatusCode, res.Header["Transport"])
		} else {
			t.Logf("Properly rejected client_port=70000-70001: status=%d", res.StatusCode)
		}
	})
}

// TestBug1d_Interleaved255WrapsRTCPToChannel0 checks interleaved=255-256 colliding RTCP with media0 channel 0.
func TestGortsplibInterleaved255WrapsRTCPToChannel0(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: server accepts interleaved=255-256 alongside 0-1")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		media0 := &description.Media{
			Type:    description.MediaTypeVideo,
			Formats: []format.Format{&format.H264{PayloadTyp: 96, PacketizationMode: 1}},
		}
		media1 := &description.Media{
			Type:    description.MediaTypeAudio,
			Formats: []format.Format{&format.G711{PayloadTyp: 0, MULaw: true, SampleRate: 8000, ChannelCount: 1}},
		}
		desc := &description.Session{Medias: []*description.Media{media0, media1}}

		var stream *gortsplib.ServerStream
		srv := &gortsplib.Server{
			RTSPAddress: "127.0.0.1:8601",
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return tcpAddrListener{ln}, nil
			},
		}
		srv.Handler = &simpleHandler{
			onSetup: func(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
				return &base.Response{StatusCode: base.StatusOK}, stream, nil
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

		nc, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8601")
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		rc := conn.NewConn(bufio.NewReader(nc), nc)
		u0, _ := base.ParseURL("rtsp://127.0.0.1:8601/stream/trackID=0")
		u1, _ := base.ParseURL("rtsp://127.0.0.1:8601/stream/trackID=1")

		rc.WriteRequest(&base.Request{
			Method: base.Setup, URL: u0,
			Header: base.Header{"CSeq": {"1"}, "Transport": {"RTP/AVP/TCP;unicast;interleaved=0-1"}},
		})
		res0, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		var sx headers.Session
		if err := sx.Unmarshal(res0.Header["Session"]); err != nil {
			t.Fatal(err)
		}
		rc.WriteRequest(&base.Request{
			Method: base.Setup, URL: u1,
			Header: base.Header{"CSeq": {"2"}, "Session": {sx.Session}, "Transport": {"RTP/AVP/TCP;unicast;interleaved=255-256"}},
		})
		res1, err := rc.ReadResponse()
		if err != nil {
			t.Fatal(err)
		}
		if res1.StatusCode == base.StatusOK {
			t.Errorf("BUG: server accepted interleaved=255-256 alongside 0-1 (RTCP ch 256 truncates to 0): Transport=%v", res1.Header["Transport"])
		} else {
			t.Logf("Properly rejected 255-256: status=%d", res1.StatusCode)
		}
	})
}

// TestBug20_ServerCloseBlocksOnStalledPeer checks whether Server.Close() blocks for
// WriteTimeout when a client stops reading during an in-flight response.
func TestGortsplibServerCloseBlocksOnStalledPeer(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in bluenviron/gortsplib/v5 e6753c8, not reported yet: Server.Close blocks for full WriteTimeout on stalled peer")
	}
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		var acceptedConn atomic.Pointer[wrap.Conn]
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := &gortsplib.Server{
			RTSPAddress:  "127.0.0.1:8605",
			WriteTimeout: 5 * time.Second,
			Listen: func(network, address string) (net.Listener, error) {
				ln, err := vnet.Listen(network, address)
				if err != nil {
					return nil, err
				}
				return &acceptWrapListener{ln, func(c net.Conn) net.Conn {
					fc := wrap.WrapConn(c, wrap.StreamFault{})
					acceptedConn.Store(fc)
					return tcpAddrConn{fc}
				}}, nil
			},
			Handler: &simpleHandler{
				onDescribe: func(ctx *gortsplib.ServerHandlerOnDescribeCtx) (*base.Response, *gortsplib.ServerStream, error) {
					close(entered)
					<-release
					return &base.Response{StatusCode: base.StatusOK, Body: []byte("v=0\r\n")}, nil, nil
				},
			},
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}

		nc, err := vnet.DialContext(context.Background(), "tcp", "127.0.0.1:8605")
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()

		nc.Write([]byte("DESCRIBE rtsp://127.0.0.1:8605/s RTSP/1.0\r\nCSeq: 1\r\n\r\n"))
		<-entered
		acceptedConn.Load().Stall(wiretest.DirOutbound, true)
		close(release)
		synctest.Wait()

		start := time.Now()
		srv.Close()
		elapsed := time.Since(start)
		t.Logf("Server.Close() took %v (WriteTimeout=5s) on stalled peer (virtual)", elapsed)
		if elapsed >= 4*time.Second {
			t.Errorf("BUG: Server.Close() blocked for %v waiting for response write on stalled peer", elapsed)
		}
	})
}

type acceptWrapListener struct {
	net.Listener
	wrap func(net.Conn) net.Conn
}

func (l *acceptWrapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.wrap(c), nil
}

func (l *acceptWrapListener) Addr() net.Addr { return asTCPAddr(l.Listener.Addr()) }

// unused import guard
var _ = rtp.Packet{}
