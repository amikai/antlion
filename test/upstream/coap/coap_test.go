package coap_test

import (
	"bytes"
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	coapNet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/net/blockwise"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpClient "github.com/plgd-dev/go-coap/v3/udp/client"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
	"github.com/stretchr/testify/require"
)

func skipCoAPBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in plgd-dev/go-coap v3.10.0, " + issue + ": " + symptom)
	}
}

func fastPeriodicRunner(t *testing.T) options.PeriodicRunnerOpt {
	t.Helper()
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	return options.WithPeriodicRunner(func(f func(now time.Time) bool) {
		go func() {
			for f(time.Now()) {
				select {
				case <-stop:
					return
				case <-time.After(15 * time.Millisecond):
				}
			}
		}()
	})
}

// When a Block1 continuation (block 1+) exhausts MAX_RETRANSMIT while the
// request context is still live, handleResponseWriteError does not treat
// ErrMessageNotAcknowledged as a dropped response and closes the entire UDP
// client connection, breaking every other exchange and observation on it.
func TestCoAPBug_Block1LostClosesConnection(t *testing.T) {
	skipCoAPBug(t, "https://github.com/plgd-dev/go-coap/issues/943", "a lost Block1 upload closes the whole client connection")

	srvConn, err := coapNet.NewListenUDP("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	srv := udpServer.New(
		options.WithHandlerFunc(func(w *responsewriter.ResponseWriter[*udpClient.Conn], r *pool.Message) {
			body, _ := r.ReadBody()
			_ = w.SetResponse(codes.Content, message.TextPlain, bytes.NewReader(body))
		}),
		options.WithBlockwise(true, blockwise.SZX64, 5*time.Second),
	)
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvConn) }()
	t.Cleanup(func() {
		srv.Stop()
		<-srvDone
	})

	proxyCli, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxyCli.Close() })
	proxySrv, err := net.DialUDP("udp4", nil, srvConn.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxySrv.Close() })

	var cliAddr atomic.Pointer[net.UDPAddr]
	var c2sCount atomic.Int32
	go func() {
		buf := make([]byte, 4096)
		for {
			n, a, rerr := proxyCli.ReadFrom(buf)
			if rerr != nil {
				return
			}
			cliAddr.Store(a.(*net.UDPAddr))
			if c2sCount.Add(1) >= 2 {
				continue // drop block 1 and all its retransmissions
			}
			_, _ = proxySrv.Write(buf[:n])
		}
	}()
	go func() {
		buf := make([]byte, 4096)
		for {
			n, rerr := proxySrv.Read(buf)
			if rerr != nil {
				return
			}
			if a := cliAddr.Load(); a != nil {
				_, _ = proxyCli.WriteTo(buf[:n], a)
			}
		}
	}()

	co, err := udp.Dial(proxyCli.LocalAddr().String(),
		options.WithTransmission(1, 30*time.Millisecond, 2, 1.0),
		options.WithBlockwise(true, blockwise.SZX64, 5*time.Second),
		fastPeriodicRunner(t),
	)
	require.NoError(t, err)
	defer func() { _ = co.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("X"), 200)
	_, postErr := co.Post(ctx, "/upload", message.TextPlain, bytes.NewReader(payload))
	require.Error(t, postErr)
	require.NoError(t, co.Context().Err(), "Block1 timeout closed the whole UDP client connection (postErr=%v)", postErr)
}

// When the ACK for one Block1 block arrives twice, continueBlock1 classifies
// the second ACK as block1AckRepeated and sends the next block a second time
// with a new message ID while the original copy is still pending. Every
// following block is then sent twice. With NSTART > 1, the second final block
// gets 4.08 Request Entity Incomplete after the handler has already run, and
// Post can return 4.08 for an upload that succeeded.
func TestCoAPBug_Block1DupACKSendsEveryBlockTwice(t *testing.T) {
	skipCoAPBug(t, "https://github.com/plgd-dev/go-coap/issues/944", "one duplicated ACK makes the client send every following Block1 block twice, and Post can return 4.08 for an upload that succeeded")

	srvConn, err := coapNet.NewListenUDP("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	var handlerCalls atomic.Int32
	srv := udpServer.New(
		options.WithHandlerFunc(func(w *responsewriter.ResponseWriter[*udpClient.Conn], r *pool.Message) {
			body, _ := r.ReadBody()
			handlerCalls.Add(1)
			time.Sleep(100 * time.Millisecond)
			_ = w.SetResponse(codes.Changed, message.TextPlain, bytes.NewReader(body))
		}),
		options.WithBlockwise(true, blockwise.SZX64, 5*time.Second),
	)
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvConn) }()
	t.Cleanup(func() {
		srv.Stop()
		<-srvDone
	})

	proxyCli, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxyCli.Close() })
	proxySrv, err := net.DialUDP("udp4", nil, srvConn.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxySrv.Close() })

	var cliAddr atomic.Pointer[net.UDPAddr]
	var c2sCount, s2cCount atomic.Int32
	go func() {
		buf := make([]byte, 4096)
		for {
			n, a, rerr := proxyCli.ReadFrom(buf)
			if rerr != nil {
				return
			}
			cliAddr.Store(a.(*net.UDPAddr))
			c2sCount.Add(1)
			_, _ = proxySrv.Write(buf[:n])
		}
	}()
	go func() {
		buf := make([]byte, 4096)
		for {
			n, rerr := proxySrv.Read(buf)
			if rerr != nil {
				return
			}
			seq := s2cCount.Add(1)
			pkt := bytes.Clone(buf[:n])
			a := cliAddr.Load()
			if a == nil {
				continue
			}
			_, _ = proxyCli.WriteTo(pkt, a)
			if seq == 1 {
				// Duplicate the first 2.31 Continue ACK once; drop nothing.
				time.AfterFunc(10*time.Millisecond, func() {
					_, _ = proxyCli.WriteTo(pkt, a)
				})
			}
		}
	}()

	co, err := udp.Dial(proxyCli.LocalAddr().String(),
		options.WithTransmission(2, 2*time.Second, 4),
		options.WithBlockwise(true, blockwise.SZX64, 5*time.Second),
		fastPeriodicRunner(t),
	)
	require.NoError(t, err)
	defer func() { _ = co.Close() }()

	payload := bytes.Repeat([]byte("A"), 200) // 4 blocks of 64 bytes
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := co.Post(ctx, "/upload", message.TextPlain, bytes.NewReader(payload))
	require.NoError(t, err)
	got, err := resp.ReadBody()
	require.NoError(t, err)
	// Give any duplicated trailing block a moment to arrive.
	time.Sleep(150 * time.Millisecond)

	require.Equal(t, codes.Changed, resp.Code(), "Post returned %v after server ran handler %d time(s)", resp.Code(), handlerCalls.Load())
	require.Equal(t, payload, got)
	require.Equal(t, int32(4), c2sCount.Load(), "expected 4 Block1 datagrams, but duplicated ACK caused extra sends")
}
