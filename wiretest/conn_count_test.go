package wiretest_test

import (
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

func TestNetActiveConnectionsSelectorsAndDeduplication(t *testing.T) {
	t.Run("zero-arg and selector forms across IPv4 and IPv6", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			ln1 := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln2 := vnet.MustListen("tcp", "10.0.1.1:8081")
			ln6 := vnet.MustListen("tcp6", "[fd00::2]:8443")

			d1 := vnet.Dialer("10.0.0.1")
			srv1Ch := make(chan net.Conn, 1)
			go func() {
				c, err := ln1.Accept()
				if err == nil {
					srv1Ch <- c
				}
			}()
			cli1, err := d1.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("d1 DialContext: %v", err)
			}
			srv1 := <-srv1Ch
			defer srv1.Close()
			defer cli1.Close()

			srv2, cli2 := acceptDialPair(t, vnet, ln2, "10.0.0.2:41002", "10.0.1.1:8081")
			defer srv2.Close()
			defer cli2.Close()

			srv6, cli6 := acceptDialPair(t, vnet, ln6, "[fd00::1]:42001", "[fd00::2]:8443")
			defer srv6.Close()
			defer cli6.Close()

			checks := []struct {
				name  string
				addrs []net.Addr
				want  int
			}{
				{"zero-arg whole Net", nil, 3},
				{"Dialer.Addr()", []net.Addr{d1.Addr()}, 1},
				{"server IPAddr", []net.Addr{ipAddr("10.0.1.1")}, 2},
				{"server TCPAddr port 0", []net.Addr{&net.TCPAddr{IP: net.ParseIP("10.0.1.1"), Port: 0}}, 2},
				{"ln1.Addr()", []net.Addr{ln1.Addr()}, 1},
				{"TCPAddr endpoint", []net.Addr{tcpAddr(t, "10.0.1.1:8081")}, 1},
				{"string IP selector", []net.Addr{rawStringAddr("10.0.1.1")}, 2},
				{"string host:port selector", []net.Addr{rawStringAddr("10.0.1.1:8080")}, 1},
				{"string IPv6 host:port selector", []net.Addr{rawStringAddr("[fd00::2]:8443")}, 1},
				{"IPv6 server IPAddr", []net.Addr{ipAddr("fd00::2")}, 1},
				{"IPv6 server TCPAddr", []net.Addr{tcpAddr(t, "[fd00::2]:8443")}, 1},
				{"IPv6 client IPAddr", []net.Addr{ipAddr("fd00::1")}, 1},
				{"unmatched IPAddr", []net.Addr{ipAddr("10.9.9.9")}, 0},
			}
			for _, tc := range checks {
				if got := vnet.ActiveConnections(tc.addrs...); got != tc.want {
					t.Errorf("%s: ActiveConnections = %d, want %d", tc.name, got, tc.want)
				}
			}
		})
	})

	t.Run("multi-selector union without double-counting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			ln1 := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln2 := vnet.MustListen("tcp", "10.0.1.2:8081")
			srv1, cli1 := acceptDialPair(t, vnet, ln1, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv1.Close()
			defer cli1.Close()
			srv2, cli2 := acceptDialPair(t, vnet, ln2, "10.0.0.2:41002", "10.0.1.2:8081")
			defer srv2.Close()
			defer cli2.Close()

			if got := vnet.ActiveConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1")); got != 1 {
				t.Fatalf("both ends of one stream = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(ln1.Addr(), ln1.Addr()); got != 1 {
				t.Fatalf("duplicate selector = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.0.1"), ipAddr("10.0.1.1"), tcpAddr(t, "10.0.1.2:8081")); got != 2 {
				t.Fatalf("overlapping union = %d, want 2", got)
			}
		})
	})

	t.Run("self-connections counted once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()

			lnLoop := vnet.MustListen("tcp", "127.0.0.1:9000")
			srvLoop, cliLoop := acceptDialPair(t, vnet, lnLoop, "127.0.0.1:41003", "127.0.0.1:9000")
			defer srvLoop.Close()
			defer cliLoop.Close()

			if got := vnet.ActiveConnections(ipAddr("127.0.0.1")); got != 1 {
				t.Fatalf("loopback self-connection = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("whole Net with loopback self-connection = %d, want 1", got)
			}

			lnHost := vnet.MustListen("tcp", "10.0.1.1:8080")
			srvHost, cliHost := acceptDialPair(t, vnet, lnHost, "10.0.1.1:41004", "10.0.1.1:8080")
			defer srvHost.Close()
			defer cliHost.Close()

			if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 1 {
				t.Fatalf("non-loopback self-connection = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1"), tcpAddr(t, "10.0.1.1:8080")); got != 1 {
				t.Fatalf("non-loopback self-connection multi-selector = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(); got != 2 {
				t.Fatalf("whole Net with both self-connections = %d, want 2", got)
			}
		})
	})
}

func TestNetActiveConnectionsLifecycleAndCloseSemantics(t *testing.T) {
	t.Run("lifecycle, pending dial exclusion, and read-only StreamStats", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("before dial ActiveConnections() = %d, want 0", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 0 {
				t.Fatalf("before dial ActiveConnections(srv) = %d, want 0", got)
			}

			dialCh := make(chan net.Conn, 1)
			dialErrCh := make(chan error, 1)
			go func() {
				c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.1:41001", "10.0.1.1:8080")
				dialErrCh <- err
				dialCh <- c
			}()
			synctest.Wait()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("pending dial ActiveConnections() = %d, want 0", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1"), ipAddr("10.0.0.1")); got != 0 {
				t.Fatalf("pending dial ActiveConnections(both) = %d, want 0", got)
			}

			srv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			if err := <-dialErrCh; err != nil {
				t.Fatalf("Dial err: %v", err)
			}
			cli := <-dialCh

			statsBefore := vnet.StreamStats()
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after Accept ActiveConnections() = %d, want 1", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 1 {
				t.Fatalf("after Accept ActiveConnections(srv) = %d, want 1", got)
			}
			if statsAfter := vnet.StreamStats(); statsAfter != statsBefore {
				t.Fatalf("StreamStats changed after ActiveConnections: got %+v, want %+v", statsAfter, statsBefore)
			}

			if _, err := cli.Write([]byte("ping")); err != nil {
				t.Fatalf("cli Write: %v", err)
			}
			buf := make([]byte, 8)
			if n, err := srv.Read(buf); err != nil || string(buf[:n]) != "ping" {
				t.Fatalf("srv Read = (%q, %v), want (%q, nil)", buf[:n], err, "ping")
			}
			if _, err := srv.Write([]byte("pong")); err != nil {
				t.Fatalf("srv Write: %v", err)
			}
			if n, err := cli.Read(buf); err != nil || string(buf[:n]) != "pong" {
				t.Fatalf("cli Read = (%q, %v), want (%q, nil)", buf[:n], err, "pong")
			}

			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after I/O ActiveConnections() = %d, want 1", got)
			}
			if statsAfter := vnet.StreamStats(); statsAfter != statsBefore {
				t.Fatalf("StreamStats changed after I/O + ActiveConnections: got %+v, want %+v", statsAfter, statsBefore)
			}

			srv.Close()
			cli.Close()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after both closed ActiveConnections() = %d, want 0", got)
			}
			if statsEnd := vnet.StreamStats(); statsEnd.Accepted != 1 || statsEnd.Dialed != 1 {
				t.Fatalf("cumulative StreamStats after close = %+v, want Accepted=1 Dialed=1", statsEnd)
			}
		})
	})

	t.Run("half-close and single-side close remain counted until both close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			// Half-close and client close first.
			srv1, cli1 := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			pc := cli1.(*wiretest.PipeConn)
			if err := pc.CloseWrite(); err != nil {
				t.Fatalf("cli1 CloseWrite: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after CloseWrite = %d, want 1", got)
			}
			if err := pc.CloseRead(); err != nil {
				t.Fatalf("cli1 CloseRead: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after CloseRead = %d, want 1", got)
			}
			cli1.Close()
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after cli1.Close = %d, want 1", got)
			}
			srv1.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after both closed (cli first) = %d, want 0", got)
			}

			// Server close first.
			srv2, cli2 := acceptDialPair(t, vnet, ln, "10.0.0.2:41002", "10.0.1.1:8080")
			srv2.Close()
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after srv2.Close = %d, want 1", got)
			}
			cli2.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after both closed (srv first) = %d, want 0", got)
			}

			// Single-side CloseConnections leaves peer open so stream stays counted.
			srv3, cli3 := acceptDialPair(t, vnet, ln, "10.0.0.3:41003", "10.0.1.1:8080")
			defer srv3.Close()
			if n := vnet.CloseConnections(ipAddr("10.0.1.1")); n != 1 {
				t.Fatalf("single-side CloseConnections = %d, want 1", n)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 1 {
				t.Fatalf("after single-side CloseConnections = %d, want 1", got)
			}
			cli3.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after peer cli3.Close = %d, want 0", got)
			}

			// FaultConn-wrapped listener stream.
			ln.SetConfig(wiretest.StreamConfig{
				MinDelay:  time.Millisecond,
				Direction: wiretest.DirInbound,
			})
			srv4, cli4 := acceptDialPair(t, vnet, ln, "10.0.0.4:41004", "10.0.1.1:8080")
			if _, ok := srv4.(*wiretest.FaultConn); !ok {
				t.Fatalf("srv4 type = %T, want *wiretest.FaultConn", srv4)
			}
			srv4.Close()
			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after FaultConn srv4.Close = %d, want 1", got)
			}
			cli4.Close()
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after FaultConn both closed = %d, want 0", got)
			}
		})
	})

	t.Run("CloseConnections and ResetConnections on both endpoints drop count immediately", func(t *testing.T) {
		cases := []struct {
			name     string
			reset    bool
			srvAddr  string
			cliAddr  string
			cutAddrs []net.Addr
		}{
			{"CloseConnections loopback", false, "127.0.0.1:9000", "127.0.0.1:41001", []net.Addr{ipAddr("127.0.0.1")}},
			{"ResetConnections loopback", true, "127.0.0.1:9000", "127.0.0.1:41002", []net.Addr{ipAddr("127.0.0.1")}},
			{"CloseConnections both hosts", false, "10.0.1.1:8080", "10.0.0.1:41003", []net.Addr{ipAddr("10.0.1.1"), ipAddr("10.0.0.1")}},
			{"ResetConnections both hosts", true, "10.0.1.1:8080", "10.0.0.1:41004", []net.Addr{ipAddr("10.0.1.1"), ipAddr("10.0.0.1")}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(1)
					defer vnet.Close()
					ln := vnet.MustListen("tcp", tc.srvAddr)
					srv, cli := acceptDialPair(t, vnet, ln, tc.cliAddr, tc.srvAddr)
					defer srv.Close()
					defer cli.Close()

					var n int
					if tc.reset {
						n = vnet.ResetConnections(tc.cutAddrs...)
					} else {
						n = vnet.CloseConnections(tc.cutAddrs...)
					}
					if n != 1 {
						t.Fatalf("cut count = %d, want 1", n)
					}
					if got := vnet.ActiveConnections(); got != 0 {
						t.Fatalf("after both-endpoint cut ActiveConnections() = %d, want 0", got)
					}
				})
			})
		}
	})
}

func TestNetActiveConnectionsEdgeCasesAndConcurrency(t *testing.T) {
	t.Run("invalid selectors panic without side effects and closed Net returns 0", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
			defer srv.Close()
			defer cli.Close()

			mustPanic(t, "ActiveConnections(valid, nil)", func() {
				vnet.ActiveConnections(ipAddr("10.0.1.1"), nil)
			})
			mustPanic(t, "ActiveConnections(valid, invalid port)", func() {
				vnet.ActiveConnections(ipAddr("10.0.1.1"), &net.TCPAddr{IP: net.IPv4(10, 0, 1, 1), Port: -1})
			})

			if got := vnet.ActiveConnections(); got != 1 {
				t.Fatalf("after panic ActiveConnections() = %d, want 1", got)
			}
			if _, err := srv.Write([]byte("ok")); err != nil {
				t.Fatalf("srv Write after panic: %v", err)
			}
			buf := make([]byte, 8)
			if n, err := cli.Read(buf); err != nil || string(buf[:n]) != "ok" {
				t.Fatalf("cli Read after panic = (%q, %v), want (%q, nil)", buf[:n], err, "ok")
			}

			if err := vnet.Close(); err != nil {
				t.Fatalf("Net.Close: %v", err)
			}
			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("closed Net zero-arg = %d, want 0", got)
			}
			if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 0 {
				t.Fatalf("closed Net IP selector = %d, want 0", got)
			}
			if got := vnet.ActiveConnections(tcpAddr(t, "10.0.1.1:8080")); got != 0 {
				t.Fatalf("closed Net TCP selector = %d, want 0", got)
			}

			mustPanic(t, "closed Net ActiveConnections(nil)", func() {
				vnet.ActiveConnections(nil)
			})
			mustPanic(t, "closed Net ActiveConnections(valid, invalid port)", func() {
				vnet.ActiveConnections(ipAddr("10.0.1.1"), &net.TCPAddr{IP: net.IPv4(10, 0, 1, 1), Port: -1})
			})
		})
	})

	t.Run("concurrent race stress in synctest", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				dialers       = 4
				dialsPerActor = 12
				maxConns      = dialers * dialsPerActor
			)
			vnet := wiretest.NewNet(77)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			var acceptWG sync.WaitGroup
			var srvCloseWG sync.WaitGroup
			acceptWG.Add(1)
			go func() {
				defer acceptWG.Done()
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					srvCloseWG.Add(1)
					go func(conn net.Conn) {
						defer srvCloseWG.Done()
						conn.Close()
					}(c)
				}
			}()

			done := make(chan struct{})
			var readerWG sync.WaitGroup
			srvSel := ipAddr("10.0.1.1")
			cliSel := ipAddr("10.0.0.1")
			readerWG.Add(2)
			go func() {
				defer readerWG.Done()
				for {
					if n := vnet.ActiveConnections(); n < 0 || n > maxConns {
						t.Errorf("zero-arg ActiveConnections() = %d, want in [0, %d]", n, maxConns)
					}
					select {
					case <-done:
						return
					default:
						time.Sleep(time.Millisecond)
					}
				}
			}()
			go func() {
				defer readerWG.Done()
				for {
					if n := vnet.ActiveConnections(srvSel, cliSel); n < 0 || n > maxConns {
						t.Errorf("selector ActiveConnections = %d, want in [0, %d]", n, maxConns)
					}
					select {
					case <-done:
						return
					default:
						time.Sleep(time.Millisecond)
					}
				}
			}()

			var actorWG sync.WaitGroup
			for i := range dialers {
				actorWG.Add(1)
				go func(id int) {
					defer actorWG.Done()
					local := "10.0.0.1:0"
					if id%2 == 1 {
						local = "10.0.0.2:0"
					}
					for range dialsPerActor {
						c, err := vnet.DialFromContext(t.Context(), "tcp", local, "10.0.1.1:8080")
						if err == nil {
							c.Close()
						}
					}
				}(i)
			}

			actorWG.Add(1)
			go func() {
				defer actorWG.Done()
				for i := range 16 {
					if i%2 == 0 {
						vnet.CloseConnections(srvSel)
					} else {
						vnet.ResetConnections(cliSel)
					}
					time.Sleep(time.Millisecond)
				}
			}()

			actorWG.Wait()
			close(done)
			readerWG.Wait()
			_ = ln.Close()
			acceptWG.Wait()
			srvCloseWG.Wait()
			synctest.Wait()

			if got := vnet.ActiveConnections(); got != 0 {
				t.Fatalf("after teardown ActiveConnections() = %d, want 0", got)
			}
		})
	})
}
