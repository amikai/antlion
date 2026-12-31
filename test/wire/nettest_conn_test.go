package wire_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	"golang.org/x/net/nettest"

	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/wrap"
)

func makeNetStreamPair(seed uint64, cfg wiretest.StreamConfig) (c1, c2 net.Conn, stop func(), err error) {
	vnet := wiretest.NewNet(seed)
	vnet.SetStreamConfig(cfg)
	ln, err := vnet.Listen("tcp", "127.0.0.1:9000")
	if err != nil {
		_ = vnet.Close()
		return nil, nil, nil, err
	}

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
		_ = ln.Close()
		_ = vnet.Close()
		return nil, nil, nil, err
	}
	res := <-srvCh
	if res.err != nil {
		_ = cli.Close()
		_ = ln.Close()
		_ = vnet.Close()
		return nil, nil, nil, res.err
	}

	stop = func() {
		_ = cli.Close()
		_ = res.conn.Close()
		_ = ln.Close()
		_ = vnet.Close()
	}
	return cli, res.conn, stop, nil
}

func TestNettestConnConformance(t *testing.T) {
	var seq atomic.Uint64

	t.Run("PipePair", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			srv, cli := wiretest.NewPipePair()
			stop := func() {
				_ = cli.Close()
				_ = srv.Close()
			}
			return cli, srv, stop, nil
		})
	})

	t.Run("PipeListener", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			ln := wiretest.NewPipeListener()
			type acceptRes struct {
				conn net.Conn
				err  error
			}
			srvCh := make(chan acceptRes, 1)
			go func() {
				c, err := ln.Accept()
				srvCh <- acceptRes{conn: c, err: err}
			}()

			cli, err := ln.DialContext(context.Background(), "pipe", "localhost:0")
			if err != nil {
				_ = ln.Close()
				return nil, nil, nil, err
			}
			res := <-srvCh
			if res.err != nil {
				_ = cli.Close()
				_ = ln.Close()
				return nil, nil, nil, res.err
			}

			stop := func() {
				_ = cli.Close()
				_ = res.conn.Close()
				_ = ln.Close()
			}
			return cli, res.conn, stop, nil
		})
	})

	t.Run("NetStream", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			return makeNetStreamPair(20261229+seq.Add(1), wiretest.StreamConfig{})
		})
	})

	t.Run("FaultConn", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			rawSrv, rawCli := wiretest.NewPipePair()
			srv := wrap.WrapConn(rawSrv, wrap.StreamFault{})
			cli := wrap.WrapConn(rawCli, wrap.StreamFault{})
			stop := func() {
				_ = cli.Close()
				_ = srv.Close()
			}
			return cli, srv, stop, nil
		})
	})

	t.Run("FaultConnSegmented", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			rawSrv, rawCli := wiretest.NewPipePair()
			fault := wrap.StreamFault{MaxSegment: 97}
			srv := wrap.WrapConn(rawSrv, fault)
			cli := wrap.WrapConn(rawCli, fault)
			stop := func() {
				_ = cli.Close()
				_ = srv.Close()
			}
			return cli, srv, stop, nil
		})
	})

	t.Run("NetStreamSegmented", func(t *testing.T) {
		nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
			return makeNetStreamPair(20270000+seq.Add(1), wiretest.StreamConfig{MaxSegment: 128})
		})
	})
}
