package wiretest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
)

type oracleErrClass string

const (
	errClassNil                 oracleErrClass = "nil"
	errClassEOF                 oracleErrClass = "EOF"
	errClassClosed              oracleErrClass = "ErrClosed"
	errClassDeadlineExceeded    oracleErrClass = "DeadlineExceeded"
	errClassEPIPE               oracleErrClass = "EPIPE"
	errClassECONNRESET          oracleErrClass = "ECONNRESET"
	errClassBrokenConn          oracleErrClass = "BrokenConn"
	errClassEDESTADDRREQ        oracleErrClass = "EDESTADDRREQ"
	errClassErrWriteToConnected oracleErrClass = "ErrWriteToConnected"
)

type oracleErrObs struct {
	Class      oracleErrClass
	HasOpError bool
	Op         string
	Timeout    bool
}

func normalizeOracleErr(t *testing.T, step string, err error, collapseBrokenConn bool) oracleErrObs {
	t.Helper()
	if err == nil {
		return oracleErrObs{Class: errClassNil}
	}
	var obs oracleErrObs
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		obs.HasOpError = true
		obs.Op = opErr.Op
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		obs.Timeout = netErr.Timeout()
	}
	switch {
	case errors.Is(err, io.EOF):
		obs.Class = errClassEOF
	case errors.Is(err, net.ErrClosed):
		obs.Class = errClassClosed
	case errors.Is(err, os.ErrDeadlineExceeded):
		obs.Class = errClassDeadlineExceeded
	case collapseBrokenConn && (errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)):
		obs.Class = errClassBrokenConn
	case errors.Is(err, syscall.ECONNRESET):
		obs.Class = errClassECONNRESET
	case errors.Is(err, syscall.EPIPE):
		obs.Class = errClassEPIPE
	case errors.Is(err, syscall.EDESTADDRREQ):
		obs.Class = errClassEDESTADDRREQ
	case errors.Is(err, net.ErrWriteToConnected):
		obs.Class = errClassErrWriteToConnected
	default:
		t.Fatalf("%s: unexpected error %T (%v)", step, err, err)
	}
	return obs
}

type streamStepObs struct {
	Step    string
	N       int
	Payload string
	Err     oracleErrObs
}

func compareStreamTraces(t *testing.T, oracleName string, want []streamStepObs, gotName string, got []streamStepObs, exactOpError bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s vs %s step count = %d, want %d\ngot:  %+v\nwant: %+v", gotName, oracleName, len(got), len(want), got, want)
	}
	for i := range want {
		w, g := want[i], got[i]
		if exactOpError {
			if !reflect.DeepEqual(g, w) {
				t.Fatalf("%s vs %s step %d (%s) mismatch:\n got: %+v\nwant: %+v", gotName, oracleName, i, w.Step, g, w)
			}
			continue
		}
		if g.Step != w.Step || g.N != w.N || g.Payload != w.Payload || g.Err.Class != w.Err.Class || g.Err.Timeout != w.Err.Timeout {
			t.Fatalf("%s vs %s step %d (%s) semantic mismatch:\n got: %+v\nwant: %+v", gotName, oracleName, i, w.Step, g, w)
		}
		if g.Err.HasOpError && w.Err.HasOpError && g.Err.Op != w.Err.Op {
			t.Fatalf("%s vs %s step %d (%s) OpError.Op = %q, want %q", gotName, oracleName, i, w.Step, g.Err.Op, w.Err.Op)
		}
	}
}

type streamBackend struct {
	name        string
	isFaultWrap bool
	openPair    func(t *testing.T) (srv, cli net.Conn)
}

func openOSLoopbackTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	type acceptRes struct {
		conn *net.TCPConn
		err  error
	}
	srvCh := make(chan acceptRes, 1)
	go func() {
		c, aerr := ln.AcceptTCP()
		srvCh <- acceptRes{conn: c, err: aerr}
	}()

	cli, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	res := <-srvCh
	if res.err != nil {
		_ = cli.Close()
		t.Fatalf("AcceptTCP: %v", res.err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
		_ = res.conn.Close()
	})
	return res.conn, cli
}

func openNetTCPPair(t *testing.T) (*wiretest.StreamConn, *wiretest.StreamConn) {
	t.Helper()
	vnet := wiretest.NewNet(20261229)
	t.Cleanup(func() { _ = vnet.Close() })

	ln := vnet.MustListen("tcp", "127.0.0.1:9000")
	t.Cleanup(func() { _ = ln.Close() })

	type acceptRes struct {
		conn net.Conn
		err  error
	}
	srvCh := make(chan acceptRes, 1)
	go func() {
		c, aerr := ln.Accept()
		srvCh <- acceptRes{conn: c, err: aerr}
	}()

	cli, err := vnet.Dial("tcp", "127.0.0.1:9000")
	if err != nil {
		t.Fatalf("Net.Dial: %v", err)
	}
	res := <-srvCh
	if res.err != nil {
		_ = cli.Close()
		t.Fatalf("StreamListener.Accept: %v", res.err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
		_ = res.conn.Close()
	})
	return res.conn.(*wiretest.StreamConn), cli.(*wiretest.StreamConn)
}

func streamOracleBackends() []streamBackend {
	return []streamBackend{
		{
			name: "OSLoopbackTCP",
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				return openOSLoopbackTCPPair(t)
			},
		},
		{
			name: "PipePair",
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				srv, cli := wiretest.NewPipePair()
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
		{
			name: "NetTCP",
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				return openNetTCPPair(t)
			},
		},
		{
			name:        "FaultConnOSLoopback",
			isFaultWrap: true,
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				rawSrv, rawCli := openOSLoopbackTCPPair(t)
				fault := wiretest.StreamFault{MaxSegment: 3}
				srv := wiretest.WrapConn(rawSrv, fault)
				cli := wiretest.WrapConn(rawCli, fault)
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
		{
			name:        "FaultConnPipe",
			isFaultWrap: true,
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				rawSrv, rawCli := openNetTCPPair(t)
				srv := wiretest.WrapConn(rawSrv, wiretest.StreamFault{})
				cli := wiretest.WrapConn(rawCli, wiretest.StreamFault{})
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
		{
			name:        "FaultConnPipeSegmented",
			isFaultWrap: true,
			openPair: func(t *testing.T) (net.Conn, net.Conn) {
				rawSrv, rawCli := openNetTCPPair(t)
				fault := wiretest.StreamFault{MaxSegment: 3}
				srv := wiretest.WrapConn(rawSrv, fault)
				cli := wiretest.WrapConn(rawCli, fault)
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
	}
}

func recordReadFull(t *testing.T, trace *[]streamStepObs, step string, c net.Conn, size int) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("%s: SetReadDeadline: %v", step, err)
	}
	defer func() { _ = c.SetReadDeadline(time.Time{}) }()
	buf := make([]byte, size)
	n, err := io.ReadFull(c, buf)
	*trace = append(*trace, streamStepObs{
		Step:    step,
		N:       n,
		Payload: string(buf[:n]),
		Err:     normalizeOracleErr(t, step, err, false),
	})
}

func recordSingleRead(t *testing.T, trace *[]streamStepObs, step string, c net.Conn, size int, applySafetyDeadline bool) {
	t.Helper()
	if applySafetyDeadline {
		if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatalf("%s: SetReadDeadline: %v", step, err)
		}
		defer func() { _ = c.SetReadDeadline(time.Time{}) }()
	}
	buf := make([]byte, size)
	n, err := c.Read(buf)
	*trace = append(*trace, streamStepObs{
		Step:    step,
		N:       n,
		Payload: string(buf[:n]),
		Err:     normalizeOracleErr(t, step, err, false),
	})
}

func recordWrite(t *testing.T, trace *[]streamStepObs, step string, c net.Conn, data string, collapseBrokenConn bool) {
	t.Helper()
	n, err := c.Write([]byte(data))
	*trace = append(*trace, streamStepObs{
		Step: step,
		N:    n,
		Err:  normalizeOracleErr(t, step, err, collapseBrokenConn),
	})
}

func recordErrStep(t *testing.T, trace *[]streamStepObs, step string, err error) {
	t.Helper()
	*trace = append(*trace, streamStepObs{
		Step: step,
		Err:  normalizeOracleErr(t, step, err, false),
	})
}

// establishPostPeerCloseEPIPE transitions an OS socket in CLOSE_WAIT past the
// initial outbound data probe that elicits the peer kernel's RST so subsequent
// writes observe steady-state EPIPE. On PipeConn, the first probe immediately
// returns EPIPE.
func establishPostPeerCloseEPIPE(t *testing.T, c net.Conn) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := c.Write([]byte("p"))
		if err != nil {
			if errors.Is(err, syscall.EPIPE) {
				return
			}
			if errors.Is(err, syscall.ECONNRESET) {
				// Consume transient sk_err so the next write observes steady-state EPIPE.
				return
			}
			t.Fatalf("establishPostPeerCloseEPIPE: unexpected write error: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("establishPostPeerCloseEPIPE: timed out waiting for peer RST after Close")
}

func TestLoopbackOracleStream(t *testing.T) {
	type halfReadCloser interface{ CloseRead() error }
	type halfWriteCloser interface{ CloseWrite() error }
	type lingerSetter interface{ SetLinger(int) error }

	scripts := []struct {
		name string
		run  func(t *testing.T, srv, cli net.Conn) []streamStepObs
	}{
		{
			name: "FullDuplexMultiChunkFIFOAndCleanCloseEOF",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				for i, chunk := range []string{"alpha-", "bravo-", "charlie"} {
					recordWrite(t, &trace, fmt.Sprintf("cli.Write[%d]", i), cli, chunk, false)
				}
				for i, chunk := range []string{"1111", "22222", "333"} {
					recordWrite(t, &trace, fmt.Sprintf("srv.Write[%d]", i), srv, chunk, false)
				}
				recordReadFull(t, &trace, "srv.ReadFull", srv, len("alpha-bravo-charlie"))
				recordReadFull(t, &trace, "cli.ReadFull", cli, len("111122222333"))

				recordErrStep(t, &trace, "cli.Close", cli.Close())
				recordSingleRead(t, &trace, "srv.ReadEOF", srv, 8, true)

				recordErrStep(t, &trace, "srv.Close", srv.Close())
				recordSingleRead(t, &trace, "cli.ReadAfterClose", cli, 8, false)
				return trace
			},
		},
		{
			name: "HalfCloseWriteDrainsAndPreservesReverseDirection",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordWrite(t, &trace, "cli.WriteBeforeFIN", cli, "request-payload", false)
				recordErrStep(t, &trace, "cli.CloseWrite", cli.(halfWriteCloser).CloseWrite())

				future := time.Now().Add(2 * time.Second)
				recordErrStep(t, &trace, "cli.SetReadDeadlineAfterCloseWrite", cli.SetReadDeadline(future))
				recordErrStep(t, &trace, "cli.ClearDeadlineAfterCloseWrite", cli.SetDeadline(time.Time{}))

				recordReadFull(t, &trace, "srv.ReadPayload", srv, len("request-payload"))
				recordSingleRead(t, &trace, "srv.ReadEOF", srv, 8, true)

				recordWrite(t, &trace, "srv.WriteReverse", srv, "response-after-fin", false)
				recordReadFull(t, &trace, "cli.ReadReverse", cli, len("response-after-fin"))

				recordErrStep(t, &trace, "srv.Close", srv.Close())
				recordSingleRead(t, &trace, "cli.ReadFinalEOF", cli, 8, true)
				return trace
			},
		},
		{
			name: "HalfCloseReadKeepsDeadlinesAndOutboundWritesOpen",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordErrStep(t, &trace, "cli.CloseRead", cli.(halfReadCloser).CloseRead())

				future := time.Now().Add(2 * time.Second)
				recordErrStep(t, &trace, "cli.SetReadDeadline", cli.SetReadDeadline(future))
				recordErrStep(t, &trace, "cli.SetWriteDeadline", cli.SetWriteDeadline(future))
				recordErrStep(t, &trace, "cli.ClearDeadline", cli.SetDeadline(time.Time{}))

				recordWrite(t, &trace, "cli.WriteAfterCloseRead", cli, "still-writable", false)
				recordReadFull(t, &trace, "srv.ReadFromHalfClosedPeer", srv, len("still-writable"))
				return trace
			},
		},
		{
			name: "PastDeadlinesDirectionIndependenceAndClearRecovery",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				past := time.Now().Add(-time.Second)

				recordErrStep(t, &trace, "cli.SetReadDeadline(past)", cli.SetReadDeadline(past))
				recordSingleRead(t, &trace, "cli.ReadExpired", cli, 8, false)
				recordWrite(t, &trace, "cli.WriteWhileReadExpired", cli, "ok-write", false)
				recordReadFull(t, &trace, "srv.ReadOkWrite", srv, len("ok-write"))

				recordErrStep(t, &trace, "cli.ClearReadDeadline", cli.SetReadDeadline(time.Time{}))
				recordErrStep(t, &trace, "cli.SetWriteDeadline(past)", cli.SetWriteDeadline(past))
				recordWrite(t, &trace, "cli.WriteExpired", cli, "blocked", false)
				recordWrite(t, &trace, "srv.WriteWhileCliWriteExpired", srv, "ok-read", false)
				recordReadFull(t, &trace, "cli.ReadOkRead", cli, len("ok-read"))

				recordErrStep(t, &trace, "cli.SetDeadline(past)", cli.SetDeadline(past))
				recordSingleRead(t, &trace, "cli.ReadBothExpired", cli, 8, false)
				recordWrite(t, &trace, "cli.WriteBothExpired", cli, "x", false)

				recordErrStep(t, &trace, "cli.SetDeadline(zero)", cli.SetDeadline(time.Time{}))
				recordWrite(t, &trace, "cli.WriteRecovered", cli, "recovered", false)
				recordReadFull(t, &trace, "srv.ReadRecovered", srv, len("recovered"))
				recordWrite(t, &trace, "srv.WriteAck", srv, "ack", false)
				recordReadFull(t, &trace, "cli.ReadAck", cli, len("ack"))
				return trace
			},
		},
		{
			name: "PostCloseOperationsReturnOpErrorWrappingErrClosed",
			run: func(t *testing.T, _, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordErrStep(t, &trace, "cli.Close", cli.Close())
				recordSingleRead(t, &trace, "cli.ReadAfterClose", cli, 8, false)
				recordWrite(t, &trace, "cli.WriteAfterClose", cli, "x", false)
				recordErrStep(t, &trace, "cli.SetDeadlineAfterClose", cli.SetDeadline(time.Now().Add(time.Second)))
				recordErrStep(t, &trace, "cli.SetReadDeadlineAfterClose", cli.SetReadDeadline(time.Time{}))
				recordErrStep(t, &trace, "cli.SetWriteDeadlineAfterClose", cli.SetWriteDeadline(time.Time{}))
				return trace
			},
		},
		{
			name: "PostCloseSetLingerReturnsOpErrorWrappingErrClosed",
			run: func(t *testing.T, _, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordErrStep(t, &trace, "cli.Close", cli.Close())
				recordErrStep(t, &trace, "cli.SetLingerZeroAfterClose", cli.(lingerSetter).SetLinger(0))
				recordErrStep(t, &trace, "cli.SetLingerNegAfterClose", cli.(lingerSetter).SetLinger(-1))
				return trace
			},
		},
		{
			name: "SteadyStateEPIPEAfterPeerClose",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordWrite(t, &trace, "srv.WriteBeforeClose", srv, "fin-data", false)
				recordErrStep(t, &trace, "srv.Close", srv.Close())
				recordReadFull(t, &trace, "cli.DrainBeforeEOF", cli, len("fin-data"))
				recordSingleRead(t, &trace, "cli.ReadEOF", cli, 8, true)

				establishPostPeerCloseEPIPE(t, cli)
				recordWrite(t, &trace, "cli.SteadyWrite1", cli, "broken-1", false)
				recordWrite(t, &trace, "cli.SteadyWrite2", cli, "broken-2", false)
				return trace
			},
		},
		{
			name: "AbortiveResetDeliversPeerECONNRESETAndBrokenWrite",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				recordErrStep(t, &trace, "srv.AbortPrep", srv.(lingerSetter).SetLinger(0))
				recordErrStep(t, &trace, "srv.AbortExec", srv.Close())
				recordSingleRead(t, &trace, "cli.ReadAfterPeerRST", cli, 16, true)
				recordWrite(t, &trace, "cli.WriteAfterPeerRST", cli, "after-rst", true)
				return trace
			},
		},
		{
			name: "SetLingerZeroRevertedToNegativeOrPositiveSendsGracefulFIN",
			run: func(t *testing.T, srv, cli net.Conn) []streamStepObs {
				var trace []streamStepObs
				ls := srv.(lingerSetter)
				recordErrStep(t, &trace, "srv.SetLinger(0)", ls.SetLinger(0))
				recordErrStep(t, &trace, "srv.SetLinger(-1)", ls.SetLinger(-1))
				recordErrStep(t, &trace, "srv.SetLinger(0)Again", ls.SetLinger(0))
				recordErrStep(t, &trace, "srv.SetLinger(5)", ls.SetLinger(5))
				recordWrite(t, &trace, "srv.WriteGraceful", srv, "linger-reverted", false)
				recordErrStep(t, &trace, "srv.Close", srv.Close())
				recordReadFull(t, &trace, "cli.ReadGraceful", cli, len("linger-reverted"))
				recordSingleRead(t, &trace, "cli.ReadEOF", cli, 8, true)
				return trace
			},
		},
	}

	backends := streamOracleBackends()
	for _, sc := range scripts {
		t.Run(sc.name, func(t *testing.T) {
			var (
				rawOracle   []streamStepObs
				faultOracle []streamStepObs
			)
			for _, b := range backends {
				srv, cli := b.openPair(t)
				got := sc.run(t, srv, cli)
				switch b.name {
				case "OSLoopbackTCP":
					rawOracle = got
				case "FaultConnOSLoopback":
					faultOracle = got
					compareStreamTraces(t, "OSLoopbackTCP", rawOracle, b.name, got, false)
				default:
					if b.isFaultWrap {
						compareStreamTraces(t, "FaultConnOSLoopback", faultOracle, b.name, got, true)
						compareStreamTraces(t, "OSLoopbackTCP", rawOracle, b.name, got, false)
					} else {
						compareStreamTraces(t, "OSLoopbackTCP", rawOracle, b.name, got, true)
					}
				}
			}
		})
	}
}

// TestLoopbackOracleLocalHalfCloseReadWriteBoundary documents the local-side
// error boundary after CloseRead / CloseWrite while the socket descriptor is
// still open:
//   - POSIX shutdown(SHUT_RD) causes subsequent local Read on *net.TCPConn to
//     return (0, io.EOF), and shutdown(SHUT_WR) causes subsequent local Write
//     to return *net.OpError{Op:"write", Err:syscall.EPIPE}.
//   - PipeConn (verified by WiretestSync.tla HalfCloseAndResetSemantics) and
//     FaultConn (even when wrapping *net.TCPConn) report local directional
//     shutdown via net.ErrClosed.
func TestLoopbackOracleLocalHalfCloseReadWriteBoundary(t *testing.T) {
	_, osCli := openOSLoopbackTCPPair(t)
	if err := osCli.CloseRead(); err != nil {
		t.Fatal(err)
	}
	if n, err := osCli.Read(make([]byte, 4)); n != 0 || err != io.EOF {
		t.Fatalf("OS TCP Read after local CloseRead = (%d, %v), want (0, io.EOF)", n, err)
	}
	if err := osCli.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_, osWriteErr := osCli.Write([]byte("x"))
	var opErr *net.OpError
	if !errors.Is(osWriteErr, syscall.EPIPE) || !errors.As(osWriteErr, &opErr) || opErr.Op != "write" {
		t.Fatalf("OS TCP Write after local CloseWrite = %#v, want *net.OpError{Op:\"write\", Err:EPIPE}", osWriteErr)
	}

	for _, name := range []string{"PipePair", "NetTCP"} {
		t.Run(name, func(t *testing.T) {
			var cli *wiretest.StreamConn
			if name == "PipePair" {
				srv, c := wiretest.NewPipePair()
				t.Cleanup(func() { _ = srv.Close(); _ = c.Close() })
				cli = c
			} else {
				_, cli = openNetTCPPair(t)
			}
			if err := cli.CloseRead(); err != nil {
				t.Fatal(err)
			}
			_, rerr := cli.Read(make([]byte, 4))
			if !errors.Is(rerr, net.ErrClosed) || !errors.As(rerr, &opErr) || opErr.Op != "read" {
				t.Fatalf("%s Read after local CloseRead = %#v, want *net.OpError{Op:\"read\", Err:ErrClosed}", name, rerr)
			}
			if err := cli.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			_, werr := cli.Write([]byte("x"))
			if !errors.Is(werr, net.ErrClosed) || !errors.As(werr, &opErr) || opErr.Op != "write" {
				t.Fatalf("%s Write after local CloseWrite = %#v, want *net.OpError{Op:\"write\", Err:ErrClosed}", name, werr)
			}
		})
	}

	for _, wrapOS := range []bool{true, false} {
		label := "FaultConnPipe"
		if wrapOS {
			label = "FaultConnOSLoopback"
		}
		t.Run(label, func(t *testing.T) {
			var rawCli net.Conn
			if wrapOS {
				_, rawCli = openOSLoopbackTCPPair(t)
			} else {
				_, rawCli = openNetTCPPair(t)
			}
			fc := wiretest.WrapConn(rawCli, wiretest.StreamFault{})
			t.Cleanup(func() { _ = fc.Close() })

			if err := fc.CloseRead(); err != nil {
				t.Fatal(err)
			}
			if _, rerr := fc.Read(make([]byte, 4)); !errors.Is(rerr, net.ErrClosed) {
				t.Fatalf("%s Read after local CloseRead = %v, want net.ErrClosed", label, rerr)
			}
			if err := fc.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if _, werr := fc.Write([]byte("x")); !errors.Is(werr, net.ErrClosed) {
				t.Fatalf("%s Write after local CloseWrite = %v, want net.ErrClosed", label, werr)
			}
		})
	}
}

// TestLoopbackOracleCloseWaitFirstWriteBoundary documents the 1st-write
// boundary after peer graceful Close: an OS TCP socket in CLOSE_WAIT accepts
// the first write onto the wire (which elicits an asynchronous RST from the
// closed peer) and returns EPIPE on subsequent writes, whereas PipeConn knows
// synchronously under pipeHalf.mu that the peer reader closed and returns EPIPE
// on the first write.
func TestLoopbackOracleCloseWaitFirstWriteBoundary(t *testing.T) {
	osSrv, osCli := openOSLoopbackTCPPair(t)
	if err := osSrv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := osCli.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := osCli.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("OS TCP Read after peer Close = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := osCli.Write([]byte("probe")); n != 5 || err != nil {
		t.Fatalf("OS TCP 1st Write in CLOSE_WAIT = (%d, %v), want (5, nil)", n, err)
	}
	establishPostPeerCloseEPIPE(t, osCli)
	_, osSteadyErr := osCli.Write([]byte("after"))
	if !errors.Is(osSteadyErr, syscall.EPIPE) {
		t.Fatalf("OS TCP steady-state Write err = %v, want syscall.EPIPE", osSteadyErr)
	}

	pipeSrv, pipeCli := openNetTCPPair(t)
	if err := pipeSrv.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := pipeCli.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("PipeConn Read after peer Close = (%d, %v), want (0, io.EOF)", n, err)
	}
	_, pipeFirstErr := pipeCli.Write([]byte("probe"))
	var opErr *net.OpError
	if !errors.Is(pipeFirstErr, syscall.EPIPE) || !errors.As(pipeFirstErr, &opErr) || opErr.Op != "write" {
		t.Fatalf("PipeConn 1st Write after peer Close = %#v, want *net.OpError{Op:\"write\", Err:EPIPE}", pipeFirstErr)
	}
}

// TestLoopbackOracleCloseWithUnreadInboundBoundary documents the deliberate
// Close-with-unread-inbound-data boundary between OS TCP sockets and
// wiretest.PipeConn:
//   - OS TCP emits RST (ECONNRESET) when Close runs while unread bytes remain
//     in SO_RCVBUF (RFC 2525 section 2.17).
//   - PipeConn.Close sends graceful FIN unless SetLinger(0) was set, so replies
//     written into the shared outbound pipeHalf buffer and
//     StreamFault.DisconnectAfterBytes with ResetOnDisconnect false drain
//     cleanly before io.EOF.
//   - SetLinger(0) + Close() (or Reset()) emits ECONNRESET on both OS TCP and
//     PipeConn.
func TestLoopbackOracleCloseWithUnreadInboundBoundary(t *testing.T) {
	t.Run("DefaultCloseWithUnreadInbound", func(t *testing.T) {
		osSrv, osCli := openOSLoopbackTCPPair(t)
		if _, err := osCli.Write([]byte("Xunread-request")); err != nil {
			t.Fatal(err)
		}
		if err := osSrv.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		// Read 1 byte to prove the remaining 14 bytes are queued in SO_RCVBUF.
		one := make([]byte, 1)
		if _, err := io.ReadFull(osSrv, one); err != nil || one[0] != 'X' {
			t.Fatalf("osSrv 1-byte sync read = (%q, %v), want \"X\"", one, err)
		}
		if _, err := osSrv.Write([]byte("final-reply")); err != nil {
			t.Fatal(err)
		}
		if err := osSrv.Close(); err != nil {
			t.Fatal(err)
		}
		if err := osCli.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		_, osErr := io.ReadAll(osCli)
		if !errors.Is(osErr, syscall.ECONNRESET) {
			t.Fatalf("OS TCP ReadAll after peer Close with unread SO_RCVBUF = %v, want ECONNRESET", osErr)
		}

		pipeSrv, pipeCli := openNetTCPPair(t)
		if _, err := pipeCli.Write([]byte("Xunread-request")); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(pipeSrv, one); err != nil || one[0] != 'X' {
			t.Fatalf("pipeSrv 1-byte sync read = (%q, %v), want \"X\"", one, err)
		}
		if _, err := pipeSrv.Write([]byte("final-reply")); err != nil {
			t.Fatal(err)
		}
		if err := pipeSrv.Close(); err != nil {
			t.Fatal(err)
		}
		got, pipeErr := io.ReadAll(pipeCli)
		if pipeErr != nil || string(got) != "final-reply" {
			t.Fatalf("PipeConn ReadAll after peer Close with unread inbound = (%q, %v), want (\"final-reply\", nil)", got, pipeErr)
		}
	})

	t.Run("SetLingerZeroCloseEmitsECONNRESETOnBoth", func(t *testing.T) {
		osSrv, osCli := openOSLoopbackTCPPair(t)
		if err := osSrv.SetLinger(0); err != nil {
			t.Fatal(err)
		}
		if err := osSrv.Close(); err != nil {
			t.Fatal(err)
		}
		if err := osCli.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		_, osErr := osCli.Read(make([]byte, 16))
		if !errors.Is(osErr, syscall.ECONNRESET) {
			t.Fatalf("OS TCP Read after SetLinger(0)+Close = %v, want ECONNRESET", osErr)
		}

		pipeSrv, pipeCli := openNetTCPPair(t)
		if _, err := pipeSrv.Write([]byte("discarded-outbound")); err != nil {
			t.Fatal(err)
		}
		if err := pipeSrv.SetLinger(0); err != nil {
			t.Fatal(err)
		}
		if err := pipeSrv.Close(); err != nil {
			t.Fatal(err)
		}
		n, pipeErr := pipeCli.Read(make([]byte, 32))
		if n != 0 || !errors.Is(pipeErr, syscall.ECONNRESET) {
			t.Fatalf("PipeConn Read after SetLinger(0)+Close = (%d, %v), want (0, ECONNRESET)", n, pipeErr)
		}
	})
}

type packetConnReadWriter interface {
	net.PacketConn
	io.Reader
	io.Writer
	RemoteAddr() net.Addr
}

type packetStepObs struct {
	Step        string
	N           int
	Payload     string
	FromMatches bool
	HasRemote   bool
	RemoteMatch bool
	Err         oracleErrObs
}

func comparePacketTraces(t *testing.T, oracleName string, want []packetStepObs, gotName string, got []packetStepObs, exactOpError bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s vs %s step count = %d, want %d\ngot:  %+v\nwant: %+v", gotName, oracleName, len(got), len(want), got, want)
	}
	for i := range want {
		w, g := want[i], got[i]
		if exactOpError {
			if !reflect.DeepEqual(g, w) {
				t.Fatalf("%s vs %s step %d (%s) mismatch:\n got: %+v\nwant: %+v", gotName, oracleName, i, w.Step, g, w)
			}
			continue
		}
		if g.Step != w.Step || g.N != w.N || g.Payload != w.Payload ||
			g.FromMatches != w.FromMatches || g.HasRemote != w.HasRemote || g.RemoteMatch != w.RemoteMatch ||
			g.Err.Class != w.Err.Class || g.Err.Timeout != w.Err.Timeout {
			t.Fatalf("%s vs %s step %d (%s) semantic mismatch:\n got: %+v\nwant: %+v", gotName, oracleName, i, w.Step, g, w)
		}
		if g.Err.HasOpError && w.Err.HasOpError && g.Err.Op != w.Err.Op {
			t.Fatalf("%s vs %s step %d (%s) OpError.Op = %q, want %q", gotName, oracleName, i, w.Step, g.Err.Op, w.Err.Op)
		}
	}
}

type packetBackend struct {
	name        string
	isFaultWrap bool
	openUnconn  func(t *testing.T) (srv, cli packetConnReadWriter)
	openConn    func(t *testing.T) (srv, connCli packetConnReadWriter)
}

func openOSUDPUnconnected(t *testing.T) (*net.UDPConn, *net.UDPConn) {
	t.Helper()
	srv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP srv: %v", err)
	}
	cli, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		_ = srv.Close()
		t.Fatalf("ListenUDP cli: %v", err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
		_ = srv.Close()
	})
	return srv, cli
}

func openOSUDPConnected(t *testing.T) (*net.UDPConn, *net.UDPConn) {
	t.Helper()
	srv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP srv: %v", err)
	}
	cli, err := net.DialUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}, srv.LocalAddr().(*net.UDPAddr))
	if err != nil {
		_ = srv.Close()
		t.Fatalf("DialUDP cli: %v", err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
		_ = srv.Close()
	})
	return srv, cli
}

func packetOracleBackends() []packetBackend {
	return []packetBackend{
		{
			name: "OSLoopbackUDP",
			openUnconn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				return openOSUDPUnconnected(t)
			},
			openConn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				return openOSUDPConnected(t)
			},
		},
		{
			name: "PacketEndpoint",
			openUnconn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				vnet := wiretest.NewNet(20261230)
				t.Cleanup(func() { _ = vnet.Close() })
				srv := vnet.MustListenPacket("udp", "127.0.0.1:9100")
				cli := vnet.MustListenPacket("udp", "127.0.0.1:9101")
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
			openConn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				vnet := wiretest.NewNet(20261231)
				t.Cleanup(func() { _ = vnet.Close() })
				srv := vnet.MustListenPacket("udp", "127.0.0.1:9100")
				cliConn, err := vnet.Dial("udp", "127.0.0.1:9100")
				if err != nil {
					t.Fatalf("Net.Dial udp: %v", err)
				}
				cli := cliConn.(*wiretest.PacketEndpoint)
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
		{
			name:        "FaultPacketConnOSLoopback",
			isFaultWrap: true,
			openUnconn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				rawSrv, rawCli := openOSUDPUnconnected(t)
				srv := wiretest.WrapPacketConn(rawSrv, wiretest.PacketFault{})
				cli := wiretest.WrapPacketConn(rawCli, wiretest.PacketFault{})
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
			openConn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				rawSrv, rawCli := openOSUDPConnected(t)
				srv := wiretest.WrapPacketConn(rawSrv, wiretest.PacketFault{})
				cli := wiretest.WrapPacketConn(rawCli, wiretest.PacketFault{})
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
		{
			name:        "FaultPacketConnNet",
			isFaultWrap: true,
			openUnconn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				vnet := wiretest.NewNet(20261232)
				t.Cleanup(func() { _ = vnet.Close() })
				rawSrv := vnet.MustListenPacket("udp", "127.0.0.1:9100")
				rawCli := vnet.MustListenPacket("udp", "127.0.0.1:9101")
				srv := wiretest.WrapPacketConn(rawSrv, wiretest.PacketFault{})
				cli := wiretest.WrapPacketConn(rawCli, wiretest.PacketFault{})
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
			openConn: func(t *testing.T) (packetConnReadWriter, packetConnReadWriter) {
				vnet := wiretest.NewNet(20261233)
				t.Cleanup(func() { _ = vnet.Close() })
				rawSrv := vnet.MustListenPacket("udp", "127.0.0.1:9100")
				rawCliConn, err := vnet.Dial("udp", "127.0.0.1:9100")
				if err != nil {
					t.Fatalf("Net.Dial udp: %v", err)
				}
				srv := wiretest.WrapPacketConn(rawSrv, wiretest.PacketFault{})
				cli := wiretest.WrapPacketConn(rawCliConn.(*wiretest.PacketEndpoint), wiretest.PacketFault{})
				t.Cleanup(func() {
					_ = cli.Close()
					_ = srv.Close()
				})
				return srv, cli
			},
		},
	}
}

func addrEqual(a, b net.Addr) bool {
	return a != nil && b != nil && a.Network() == b.Network() && a.String() == b.String()
}

func TestLoopbackOracleUDP(t *testing.T) {
	scripts := []struct {
		name      string
		connected bool
		run       func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs
	}{
		{
			name: "UnconnectedWriteToReadFromFIFOAndShortBufferTruncation",
			run: func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs {
				var trace []packetStepObs
				trace = append(trace, packetStepObs{
					Step:      "cli.RemoteAddr",
					HasRemote: cli.RemoteAddr() != nil,
				})

				for i, msg := range []string{"dgram-1", "dgram-2", "dgram-3"} {
					step := fmt.Sprintf("cli.WriteTo[%d]", i)
					n, err := cli.WriteTo([]byte(msg), srv.LocalAddr())
					trace = append(trace, packetStepObs{
						Step: step,
						N:    n,
						Err:  normalizeOracleErr(t, step, err, false),
					})
				}
				for i := range 3 {
					step := fmt.Sprintf("srv.ReadFrom[%d]", i)
					if err := srv.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
						t.Fatal(err)
					}
					buf := make([]byte, 32)
					n, from, err := srv.ReadFrom(buf)
					_ = srv.SetReadDeadline(time.Time{})
					trace = append(trace, packetStepObs{
						Step:        step,
						N:           n,
						Payload:     string(buf[:n]),
						FromMatches: addrEqual(from, cli.LocalAddr()),
						Err:         normalizeOracleErr(t, step, err, false),
					})
				}

				// Short-buffer truncation discards trailing bytes of the datagram.
				n, err := cli.WriteTo([]byte("abcdef"), srv.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "cli.WriteToLong",
					N:    n,
					Err:  normalizeOracleErr(t, "cli.WriteToLong", err, false),
				})
				n2, err2 := cli.WriteTo([]byte("next"), srv.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "cli.WriteToNext",
					N:    n2,
					Err:  normalizeOracleErr(t, "cli.WriteToNext", err2, false),
				})

				if err := srv.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				shortBuf := make([]byte, 3)
				rn1, from1, rerr1 := srv.ReadFrom(shortBuf)
				if runtime.GOOS == "windows" {
					// Winsock WSARecvFrom returns the truncated prefix with WSAEMSGSIZE (10040)
					// and may omit the sender address; see $GOROOT/src/net/udpsock_test.go.
					const wsaEMSGSIZE = syscall.Errno(10040)
					if rerr1 != nil && !errors.Is(rerr1, wsaEMSGSIZE) {
						t.Fatalf("srv.ReadFromTruncated: unexpected error %T (%v)", rerr1, rerr1)
					}
					if rerr1 == nil && !addrEqual(from1, cli.LocalAddr()) {
						t.Fatalf("srv.ReadFromTruncated: from = %v, want %v", from1, cli.LocalAddr())
					}
					trace = append(trace, packetStepObs{
						Step:    "srv.ReadFromTruncated",
						N:       rn1,
						Payload: string(shortBuf[:rn1]),
					})
				} else {
					trace = append(trace, packetStepObs{
						Step:        "srv.ReadFromTruncated",
						N:           rn1,
						Payload:     string(shortBuf[:rn1]),
						FromMatches: addrEqual(from1, cli.LocalAddr()),
						Err:         normalizeOracleErr(t, "srv.ReadFromTruncated", rerr1, false),
					})
				}
				nextBuf := make([]byte, 16)
				rn2, from2, rerr2 := srv.ReadFrom(nextBuf)
				_ = srv.SetReadDeadline(time.Time{})
				trace = append(trace, packetStepObs{
					Step:        "srv.ReadFromFollowing",
					N:           rn2,
					Payload:     string(nextBuf[:rn2]),
					FromMatches: addrEqual(from2, cli.LocalAddr()),
					Err:         normalizeOracleErr(t, "srv.ReadFromFollowing", rerr2, false),
				})
				return trace
			},
		},
		{
			name:      "ConnectedWriteReadAndRemoteAddr",
			connected: true,
			run: func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs {
				var trace []packetStepObs
				rem := cli.RemoteAddr()
				trace = append(trace, packetStepObs{
					Step:        "cli.RemoteAddr",
					HasRemote:   rem != nil,
					RemoteMatch: addrEqual(rem, srv.LocalAddr()),
				})

				wn, werr := cli.Write([]byte("ping"))
				trace = append(trace, packetStepObs{
					Step: "cli.Write",
					N:    wn,
					Err:  normalizeOracleErr(t, "cli.Write", werr, false),
				})

				if err := srv.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, 16)
				rn, from, rerr := srv.ReadFrom(buf)
				_ = srv.SetReadDeadline(time.Time{})
				trace = append(trace, packetStepObs{
					Step:        "srv.ReadFrom",
					N:           rn,
					Payload:     string(buf[:rn]),
					FromMatches: addrEqual(from, cli.LocalAddr()),
					Err:         normalizeOracleErr(t, "srv.ReadFrom", rerr, false),
				})

				wn2, werr2 := srv.WriteTo([]byte("pong"), cli.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "srv.WriteTo",
					N:    wn2,
					Err:  normalizeOracleErr(t, "srv.WriteTo", werr2, false),
				})

				if err := cli.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				rbuf := make([]byte, 16)
				rn2, rerr2 := cli.Read(rbuf)
				_ = cli.SetReadDeadline(time.Time{})
				trace = append(trace, packetStepObs{
					Step:    "cli.Read",
					N:       rn2,
					Payload: string(rbuf[:rn2]),
					Err:     normalizeOracleErr(t, "cli.Read", rerr2, false),
				})
				return trace
			},
		},
		{
			name: "UnconnectedWriteReturnsEDESTADDRREQ",
			run: func(t *testing.T, _, cli packetConnReadWriter) []packetStepObs {
				n, err := cli.Write([]byte("no-dest"))
				return []packetStepObs{{
					Step: "cli.WriteUnconnected",
					N:    n,
					Err:  normalizeOracleErr(t, "cli.WriteUnconnected", err, false),
				}}
			},
		},
		{
			name:      "ConnectedWriteToReturnsErrWriteToConnected",
			connected: true,
			run: func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs {
				n, err := cli.WriteTo([]byte("connected"), srv.LocalAddr())
				return []packetStepObs{{
					Step: "cli.WriteToConnected",
					N:    n,
					Err:  normalizeOracleErr(t, "cli.WriteToConnected", err, false),
				}}
			},
		},
		{
			name: "PastDeadlinesTimeoutAndClearRecovery",
			run: func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs {
				var trace []packetStepObs
				past := time.Now().Add(-time.Second)

				trace = append(trace, packetStepObs{
					Step: "srv.SetReadDeadline(past)",
					Err:  normalizeOracleErr(t, "srv.SetReadDeadline(past)", srv.SetReadDeadline(past), false),
				})
				rn, from, rerr := srv.ReadFrom(make([]byte, 8))
				trace = append(trace, packetStepObs{
					Step:        "srv.ReadFromExpired",
					N:           rn,
					FromMatches: from != nil,
					Err:         normalizeOracleErr(t, "srv.ReadFromExpired", rerr, false),
				})
				trace = append(trace, packetStepObs{
					Step: "srv.SetReadDeadline(zero)",
					Err:  normalizeOracleErr(t, "srv.SetReadDeadline(zero)", srv.SetReadDeadline(time.Time{}), false),
				})

				trace = append(trace, packetStepObs{
					Step: "cli.SetWriteDeadline(past)",
					Err:  normalizeOracleErr(t, "cli.SetWriteDeadline(past)", cli.SetWriteDeadline(past), false),
				})
				wn, werr := cli.WriteTo([]byte("expired"), srv.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "cli.WriteToExpired",
					N:    wn,
					Err:  normalizeOracleErr(t, "cli.WriteToExpired", werr, false),
				})

				trace = append(trace, packetStepObs{
					Step: "srv.SetDeadline(past)",
					Err:  normalizeOracleErr(t, "srv.SetDeadline(past)", srv.SetDeadline(past), false),
				})
				rnBoth, fromBoth, rerrBoth := srv.ReadFrom(make([]byte, 8))
				trace = append(trace, packetStepObs{
					Step:        "srv.ReadFromBothExpired",
					N:           rnBoth,
					FromMatches: fromBoth != nil,
					Err:         normalizeOracleErr(t, "srv.ReadFromBothExpired", rerrBoth, false),
				})
				wnBoth, werrBoth := srv.WriteTo([]byte("both-expired"), cli.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "srv.WriteToBothExpired",
					N:    wnBoth,
					Err:  normalizeOracleErr(t, "srv.WriteToBothExpired", werrBoth, false),
				})

				trace = append(trace, packetStepObs{
					Step: "srv.SetDeadline(zero)",
					Err:  normalizeOracleErr(t, "srv.SetDeadline(zero)", srv.SetDeadline(time.Time{}), false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetDeadline(zero)",
					Err:  normalizeOracleErr(t, "cli.SetDeadline(zero)", cli.SetDeadline(time.Time{}), false),
				})
				wn2, werr2 := cli.WriteTo([]byte("recovered"), srv.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "cli.WriteToRecovered",
					N:    wn2,
					Err:  normalizeOracleErr(t, "cli.WriteToRecovered", werr2, false),
				})

				watchdog := time.AfterFunc(3*time.Second, func() { _ = srv.Close() })
				buf := make([]byte, 16)
				rn2, from2, rerr2 := srv.ReadFrom(buf)
				watchdog.Stop()
				trace = append(trace, packetStepObs{
					Step:        "srv.ReadFromRecovered",
					N:           rn2,
					Payload:     string(buf[:rn2]),
					FromMatches: addrEqual(from2, cli.LocalAddr()),
					Err:         normalizeOracleErr(t, "srv.ReadFromRecovered", rerr2, false),
				})

				wn3, werr3 := srv.WriteTo([]byte("ack"), cli.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "srv.WriteToRecovered",
					N:    wn3,
					Err:  normalizeOracleErr(t, "srv.WriteToRecovered", werr3, false),
				})
				cliWatchdog := time.AfterFunc(3*time.Second, func() { _ = cli.Close() })
				ackBuf := make([]byte, 16)
				rn3, from3, rerr3 := cli.ReadFrom(ackBuf)
				cliWatchdog.Stop()
				trace = append(trace, packetStepObs{
					Step:        "cli.ReadFromRecovered",
					N:           rn3,
					Payload:     string(ackBuf[:rn3]),
					FromMatches: addrEqual(from3, srv.LocalAddr()),
					Err:         normalizeOracleErr(t, "cli.ReadFromRecovered", rerr3, false),
				})
				return trace
			},
		},
		{
			name: "PostCloseUnconnectedReadFromAndWriteToReturnErrClosed",
			run: func(t *testing.T, srv, cli packetConnReadWriter) []packetStepObs {
				var trace []packetStepObs
				trace = append(trace, packetStepObs{
					Step: "cli.Close",
					Err:  normalizeOracleErr(t, "cli.Close", cli.Close(), false),
				})
				rn, from, rerr := cli.ReadFrom(make([]byte, 8))
				trace = append(trace, packetStepObs{
					Step:        "cli.ReadFromAfterClose",
					N:           rn,
					FromMatches: from != nil,
					Err:         normalizeOracleErr(t, "cli.ReadFromAfterClose", rerr, false),
				})
				wn, werr := cli.WriteTo([]byte("closed"), srv.LocalAddr())
				trace = append(trace, packetStepObs{
					Step: "cli.WriteToAfterClose",
					N:    wn,
					Err:  normalizeOracleErr(t, "cli.WriteToAfterClose", werr, false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetDeadlineAfterClose", cli.SetDeadline(time.Now().Add(time.Second)), false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetReadDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetReadDeadlineAfterClose", cli.SetReadDeadline(time.Time{}), false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetWriteDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetWriteDeadlineAfterClose", cli.SetWriteDeadline(time.Time{}), false),
				})
				return trace
			},
		},
		{
			name:      "PostCloseConnectedWriteReturnsErrClosed",
			connected: true,
			run: func(t *testing.T, _, cli packetConnReadWriter) []packetStepObs {
				var trace []packetStepObs
				trace = append(trace, packetStepObs{
					Step: "cli.Close",
					Err:  normalizeOracleErr(t, "cli.Close", cli.Close(), false),
				})
				wn, werr := cli.Write([]byte("closed"))
				trace = append(trace, packetStepObs{
					Step: "cli.WriteAfterClose",
					N:    wn,
					Err:  normalizeOracleErr(t, "cli.WriteAfterClose", werr, false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetDeadlineAfterClose", cli.SetDeadline(time.Now().Add(time.Second)), false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetReadDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetReadDeadlineAfterClose", cli.SetReadDeadline(time.Time{}), false),
				})
				trace = append(trace, packetStepObs{
					Step: "cli.SetWriteDeadlineAfterClose",
					Err:  normalizeOracleErr(t, "cli.SetWriteDeadlineAfterClose", cli.SetWriteDeadline(time.Time{}), false),
				})
				return trace
			},
		},
	}

	backends := packetOracleBackends()
	for _, sc := range scripts {
		t.Run(sc.name, func(t *testing.T) {
			var (
				rawOracle   []packetStepObs
				faultOracle []packetStepObs
			)
			for _, b := range backends {
				var srv, cli packetConnReadWriter
				if sc.connected {
					srv, cli = b.openConn(t)
				} else {
					srv, cli = b.openUnconn(t)
				}
				got := sc.run(t, srv, cli)
				switch b.name {
				case "OSLoopbackUDP":
					rawOracle = got
				case "FaultPacketConnOSLoopback":
					faultOracle = got
					comparePacketTraces(t, "OSLoopbackUDP", rawOracle, b.name, got, false)
				default:
					if b.isFaultWrap {
						comparePacketTraces(t, "FaultPacketConnOSLoopback", faultOracle, b.name, got, true)
						comparePacketTraces(t, "OSLoopbackUDP", rawOracle, b.name, got, false)
					} else {
						comparePacketTraces(t, "OSLoopbackUDP", rawOracle, b.name, got, true)
					}
				}
			}
		})
	}
}

func TestLoopbackOracleUDPPostCloseSetDeadlineBoundary(t *testing.T) {
	checkSetters := func(t *testing.T, label string, pc net.PacketConn, closeFn func() error) {
		t.Helper()
		localAddr := pc.LocalAddr()
		if err := closeFn(); err != nil {
			t.Fatalf("%s close: %v", label, err)
		}
		dl := time.Now().Add(time.Second)
		for _, call := range []struct {
			name string
			err  error
		}{
			{"SetDeadline", pc.SetDeadline(dl)},
			{"SetReadDeadline", pc.SetReadDeadline(time.Time{})},
			{"SetWriteDeadline", pc.SetWriteDeadline(time.Time{})},
		} {
			var opErr *net.OpError
			if !errors.Is(call.err, net.ErrClosed) || !errors.As(call.err, &opErr) {
				t.Fatalf("%s %s after Close = %#v, want *net.OpError wrapping net.ErrClosed", label, call.name, call.err)
			}
			if opErr.Op != "set" || opErr.Net != "udp" || opErr.Source != nil || !addrEqual(opErr.Addr, localAddr) {
				t.Fatalf("%s %s OpError = {Op:%q Net:%q Source:%v Addr:%v}, want {Op:\"set\" Net:\"udp\" Source:nil Addr:%v}",
					label, call.name, opErr.Op, opErr.Net, opErr.Source, opErr.Addr, localAddr)
			}
		}
	}

	t.Run("OSLoopbackUDP", func(t *testing.T) {
		osSrv, osCli := openOSUDPUnconnected(t)
		_ = osSrv.Close()
		checkSetters(t, "OSLoopbackUDP", osCli, osCli.Close)
	})

	t.Run("FaultPacketConnOSLoopback", func(t *testing.T) {
		osWrapSrv, osWrapCli := openOSUDPUnconnected(t)
		_ = osWrapSrv.Close()
		f := wiretest.WrapPacketConn(osWrapCli, wiretest.PacketFault{})
		checkSetters(t, "FaultPacketConnOSLoopback", f, f.Close)
	})

	t.Run("PacketEndpointUnconnected", func(t *testing.T) {
		vnet := wiretest.NewNet(20261234)
		t.Cleanup(func() { _ = vnet.Close() })
		ep := vnet.MustListenPacket("udp", "127.0.0.1:9102")
		checkSetters(t, "PacketEndpointUnconnected", ep, ep.Close)
	})

	t.Run("PacketEndpointConnected", func(t *testing.T) {
		vnet := wiretest.NewNet(20261235)
		t.Cleanup(func() { _ = vnet.Close() })
		srv := vnet.MustListenPacket("udp", "127.0.0.1:9102")
		t.Cleanup(func() { _ = srv.Close() })
		cliConn, err := vnet.Dial("udp", "127.0.0.1:9102")
		if err != nil {
			t.Fatal(err)
		}
		ep := cliConn.(*wiretest.PacketEndpoint)
		checkSetters(t, "PacketEndpointConnected", ep, ep.Close)
	})

	t.Run("PacketEndpointAfterNetClose", func(t *testing.T) {
		vnet := wiretest.NewNet(20261236)
		ep := vnet.MustListenPacket("udp", "127.0.0.1:9102")
		checkSetters(t, "PacketEndpointAfterNetClose", ep, vnet.Close)
	})

	t.Run("FaultPacketConnNet", func(t *testing.T) {
		vnet := wiretest.NewNet(20261237)
		t.Cleanup(func() { _ = vnet.Close() })
		epWrap := vnet.MustListenPacket("udp", "127.0.0.1:9103")
		f := wiretest.WrapPacketConn(epWrap, wiretest.PacketFault{})
		checkSetters(t, "FaultPacketConnNet", f, f.Close)
	})

	t.Run("PacketConn", func(t *testing.T) {
		pairA, pairB := wiretest.NewPacketPair(9104, 9105)
		t.Cleanup(func() { _ = pairB.Close() })
		checkSetters(t, "PacketConn", pairA, pairA.Close)
	})

	t.Run("FaultPacketConnPair", func(t *testing.T) {
		pairA, pairB := wiretest.NewPacketPair(9106, 9107)
		t.Cleanup(func() { _ = pairB.Close() })
		f := wiretest.WrapPacketConn(pairA, wiretest.PacketFault{})
		checkSetters(t, "FaultPacketConnPair", f, f.Close)
	})
}

func TestLoopbackOracleListenerSetDeadline(t *testing.T) {
	type deadlineListener interface {
		net.Listener
		SetDeadline(time.Time) error
	}
	type listenerBackend struct {
		name string
		open func(t *testing.T) (ln deadlineListener, dial func(ctx context.Context) (net.Conn, error))
	}

	openTCP := func(t *testing.T) (*net.TCPListener, func(ctx context.Context) (net.Conn, error)) {
		t.Helper()
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			t.Fatalf("ListenTCP: %v", err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		addr := ln.Addr().String()
		return ln, func(ctx context.Context) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", addr)
		}
	}

	openNetStream := func(t *testing.T) (*wiretest.StreamListener, func(ctx context.Context) (net.Conn, error)) {
		t.Helper()
		vnet := wiretest.NewNet(20261240)
		t.Cleanup(func() { _ = vnet.Close() })
		ln := vnet.MustListen("tcp", "127.0.0.1:9200")
		t.Cleanup(func() { _ = ln.Close() })
		return ln, func(ctx context.Context) (net.Conn, error) {
			return vnet.DialContext(ctx, "tcp", "127.0.0.1:9200")
		}
	}

	backends := []listenerBackend{
		{
			name: "OSLoopbackTCPListener",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				return openTCP(t)
			},
		},
		{
			name: "PipeListener",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				ln := wiretest.NewPipeListener()
				t.Cleanup(func() { _ = ln.Close() })
				return ln, func(ctx context.Context) (net.Conn, error) {
					return ln.DialContext(ctx, "pipe", "")
				}
			},
		},
		{
			name: "StandaloneStreamListener",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				ln := wiretest.NewStreamListener(1, wiretest.StreamConfig{})
				t.Cleanup(func() { _ = ln.Close() })
				return ln, func(ctx context.Context) (net.Conn, error) {
					return ln.DialContext(ctx, "pipe", "")
				}
			},
		},
		{
			name: "NetStreamListener",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				return openNetStream(t)
			},
		},
		{
			name: "FaultListenerOSLoopback",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				raw, dial := openTCP(t)
				fl := wiretest.WrapListener(raw, wiretest.StreamFault{})
				t.Cleanup(func() { _ = fl.Close() })
				return fl, dial
			},
		},
		{
			name: "FaultListenerPipe",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				raw := wiretest.NewPipeListener()
				fl := wiretest.WrapListener(raw, wiretest.StreamFault{})
				t.Cleanup(func() { _ = fl.Close() })
				return fl, func(ctx context.Context) (net.Conn, error) {
					return fl.DialContext(ctx, "pipe", "")
				}
			},
		},
		{
			name: "FaultListenerNetStream",
			open: func(t *testing.T) (deadlineListener, func(ctx context.Context) (net.Conn, error)) {
				raw, dial := openNetStream(t)
				fl := wiretest.WrapListener(raw, wiretest.StreamFault{})
				t.Cleanup(func() { _ = fl.Close() })
				return fl, dial
			},
		},
	}

	assertAcceptTimeout := func(t *testing.T, err error) {
		t.Helper()
		var opErr *net.OpError
		var netErr net.Error
		if !errors.Is(err, os.ErrDeadlineExceeded) || !errors.As(err, &opErr) || opErr.Op != "accept" || !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("Accept err = %#v, want timeout *net.OpError{Op:\"accept\", Err:os.ErrDeadlineExceeded}", err)
		}
	}

	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			t.Run("PastDeadlineClearAndRecoverAccept", func(t *testing.T) {
				ln, dial := b.open(t)
				if err := ln.SetDeadline(time.Now().Add(-time.Second)); err != nil {
					t.Fatalf("SetDeadline(past): %v", err)
				}
				if c, err := ln.Accept(); c != nil || err == nil {
					if c != nil {
						_ = c.Close()
					}
					t.Fatalf("Accept with past deadline = (%v, %v), want timeout", c, err)
				} else {
					assertAcceptTimeout(t, err)
				}

				if err := ln.SetDeadline(time.Time{}); err != nil {
					t.Fatalf("SetDeadline(zero): %v", err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				stopClose := context.AfterFunc(ctx, func() { _ = ln.Close() })
				defer stopClose()
				cliCh := make(chan net.Conn, 1)
				errCh := make(chan error, 1)
				go func() {
					c, err := dial(ctx)
					if err != nil {
						_ = ln.Close()
						errCh <- err
						return
					}
					cliCh <- c
				}()
				srv, err := ln.Accept()
				stopClose()
				if err != nil {
					select {
					case derr := <-errCh:
						t.Fatalf("dial failed (%v) and Accept returned %v", derr, err)
					default:
						t.Fatalf("Accept after clearing deadline: %v", err)
					}
				}
				defer srv.Close()
				select {
				case cli := <-cliCh:
					_ = cli.Close()
				case derr := <-errCh:
					t.Fatalf("dial failed: %v", derr)
				}
			})

			t.Run("FutureDeadlineWakesAccept", func(t *testing.T) {
				ln, _ := b.open(t)
				if err := ln.SetDeadline(time.Now().Add(25 * time.Millisecond)); err != nil {
					t.Fatalf("SetDeadline(future): %v", err)
				}
				c, err := ln.Accept()
				if c != nil {
					_ = c.Close()
					t.Fatalf("Accept unexpectedly succeeded: %v", c)
				}
				assertAcceptTimeout(t, err)
			})

			t.Run("PostCloseSetDeadline", func(t *testing.T) {
				ln, _ := b.open(t)
				if err := ln.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				obs := normalizeOracleErr(t, "SetDeadlineAfterClose", ln.SetDeadline(time.Now().Add(time.Second)), false)
				want := oracleErrObs{Class: errClassClosed}
				if obs != want {
					t.Fatalf("SetDeadline after Close obs = %+v, want %+v", obs, want)
				}
			})
		})
	}
}
