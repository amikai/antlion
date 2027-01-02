package wiretest_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func assertNetAndListenerStats(t *testing.T, vnet *wiretest.Net, ln *wiretest.StreamListener, want wiretest.StreamStats) {
	t.Helper()
	if got := ln.Stats(); got != want {
		t.Fatalf("ln.Stats() = %+v, want %+v", got, want)
	}
	if vnet != nil {
		if got := vnet.StreamStats(); got != want {
			t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, want)
		}
	}
}

func assertWriteRead(t *testing.T, src, dst net.Conn, msg string) {
	t.Helper()
	if _, err := src.Write([]byte(msg)); err != nil {
		t.Fatalf("Write(%q): %v", msg, err)
	}
	buf := make([]byte, len(msg)+8)
	n, err := dst.Read(buf)
	if err != nil || string(buf[:n]) != msg {
		t.Fatalf("Read = (%q, %v), want (%q, nil)", buf[:n], err, msg)
	}
}

func assertOutboundDisconnectReset(t *testing.T, srv, cli net.Conn, msg string) {
	t.Helper()
	if _, err := srv.Write([]byte(msg)); !errors.Is(err, wiretest.ErrDisconnected) {
		t.Fatalf("Write(%q) err = %v, want ErrDisconnected", msg, err)
	}
	buf := make([]byte, 8)
	if _, err := cli.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("peer Read err = %v, want ECONNRESET", err)
	}
}

func startAcceptAndDial(t *testing.T, vnet *wiretest.Net, ln *wiretest.StreamListener, localAddr, remoteAddr string) (<-chan net.Conn, <-chan net.Conn) {
	t.Helper()
	acceptCh := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			t.Errorf("Accept: %v", err)
			return
		}
		acceptCh <- c
	}()
	dialCh := make(chan net.Conn, 1)
	go func() {
		var (
			c   net.Conn
			err error
		)
		if localAddr == "" {
			c, err = vnet.DialContext(t.Context(), "tcp", remoteAddr)
		} else {
			c, err = vnet.DialFromContext(t.Context(), "tcp", localAddr, remoteAddr)
		}
		if err != nil {
			t.Errorf("Dial(%q -> %q): %v", localAddr, remoteAddr, err)
			return
		}
		dialCh <- c
	}()
	return acceptCh, dialCh
}

func TestNetOnAcceptFaultOnlyNthConnection(t *testing.T) {
	t.Run("inject reset fault on 2nd connection only", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(42)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			var seqs []uint64
			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				seqs = append(seqs, info.Seq)
				if info.Seq == 2 {
					info.Conn.CutAfterBytes(wiretest.DirOutbound, 3, true)
				}
			}})

			for i := 1; i <= 3; i++ {
				srv, cli := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
				if i == 2 {
					assertOutboundDisconnectReset(t, srv, cli, "abcdef")
				} else {
					assertWriteRead(t, srv, cli, "abcdef")
				}
				srv.Close()
				cli.Close()
			}

			if !slices.Equal(seqs, []uint64{1, 2, 3}) {
				t.Fatalf("seqs = %v, want [1 2 3]", seqs)
			}
			assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
				Accepted:    3,
				Dialed:      3,
				Disconnects: 1,
				Resets:      1,
			})
		})
	})

	t.Run("multi-nth rules reset conn 2 delay conn 4 and keep 1 3 5 healthy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(9)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				switch info.Seq {
				case 2:
					info.Conn.CutAfterBytes(wiretest.DirOutbound, 1, true)
				case 4:
					vnet.SetLinkStreamConfig(info.ServerAddr, info.ClientAddr, wiretest.StreamConfig{
						MinDelay: 50 * time.Millisecond,
						MaxDelay: 50 * time.Millisecond,
					})
				}
			}})

			for i := 1; i <= 5; i++ {
				srv, cli := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
				switch i {
				case 2:
					assertOutboundDisconnectReset(t, srv, cli, "ping")
				case 4:
					start := time.Now()
					if _, err := srv.Write([]byte("ping")); err != nil {
						t.Fatalf("conn 4 Write: %v", err)
					}
					buf := make([]byte, 8)
					n, err := cli.Read(buf)
					if err != nil || string(buf[:n]) != "ping" {
						t.Fatalf("conn 4 Read = (%q, %v), want (ping, nil)", buf[:n], err)
					}
					if elapsed := time.Since(start); elapsed != 50*time.Millisecond {
						t.Fatalf("conn 4 Read elapsed = %v, want 50ms", elapsed)
					}
					vnet.ClearLinkStreamConfig(srv.LocalAddr(), cli.LocalAddr())
				default:
					start := time.Now()
					assertWriteRead(t, srv, cli, "ping")
					if elapsed := time.Since(start); elapsed != 0 {
						t.Fatalf("conn %d Write elapsed = %v, want 0", i, elapsed)
					}
				}
				srv.Close()
				cli.Close()
			}

			assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
				Accepted:    5,
				Dialed:      5,
				Disconnects: 1,
				Resets:      1,
			})
		})
	})
}

func TestNetOnAcceptMultiClientAndAddrCloning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(11)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		type seen struct {
			seq       uint64
			clientSeq uint64
			clientIP  string
			clientPt  int
			server    string
		}
		var records []seen
		ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			ca := info.ClientAddr.(*net.TCPAddr)
			sa := info.ServerAddr.(*net.TCPAddr)
			records = append(records, seen{
				seq:       info.Seq,
				clientSeq: info.ClientSeq,
				clientIP:  ca.IP.String(),
				clientPt:  ca.Port,
				server:    sa.String(),
			})
			ca.IP[0] = 255
			ca.Port = 1
			sa.IP[0] = 255
			sa.Port = 2
		}})

		dials := []struct {
			local    string
			wantSeq  uint64
			wantCSeq uint64
			wantIP   string
		}{
			{"10.0.0.1:0", 1, 1, "10.0.0.1"},
			{"10.0.0.2:0", 2, 1, "10.0.0.2"},
			{"10.0.0.1:0", 3, 2, "10.0.0.1"},
			{"10.0.0.2:0", 4, 2, "10.0.0.2"},
			{"10.0.0.1:45001", 5, 1, "10.0.0.1"},
			{"10.0.0.1:45002", 6, 1, "10.0.0.1"},
		}
		for _, d := range dials {
			srv, cli := acceptDialPair(t, vnet, ln, d.local, "10.0.1.1:8080")
			gotRemote := srv.RemoteAddr().(*net.TCPAddr)
			if gotRemote.IP.String() != d.wantIP || gotRemote.Port == 1 {
				t.Fatalf("srv.RemoteAddr() = %v, want IP %s and unmutated port", gotRemote, d.wantIP)
			}
			if ln.Addr().String() != "10.0.1.1:8080" {
				t.Fatalf("ln.Addr() = %v, want 10.0.1.1:8080", ln.Addr())
			}
			srv.Close()
			cli.Close()
		}

		if len(records) != len(dials) {
			t.Fatalf("got %d records, want %d", len(records), len(dials))
		}
		for i, d := range dials {
			r := records[i]
			if r.seq != d.wantSeq || r.clientSeq != d.wantCSeq || r.clientIP != d.wantIP || r.server != "10.0.1.1:8080" {
				t.Fatalf("record[%d] = %+v, want seq=%d clientSeq=%d ip=%s server=10.0.1.1:8080", i, r, d.wantSeq, d.wantCSeq, d.wantIP)
			}
		}
		if records[4].clientPt != 45001 || records[5].clientPt != 45002 {
			t.Fatalf("fixed client ports = (%d, %d), want (45001, 45002)", records[4].clientPt, records[5].clientPt)
		}
	})
}

func TestNetOnAcceptCompositionAndMultipleListeners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(13)
		defer vnet.Close()
		ln1 := vnet.MustListen("tcp", "10.0.1.1:8080")
		ln2 := vnet.MustListen("tcp", "10.0.1.1:8081")

		var netCalls []string
		var ln1Calls []uint64
		vnet.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			netCalls = append(netCalls, fmt.Sprintf("%s:%d", info.ServerAddr, info.Seq))
		}})

		for _, ln := range []*wiretest.StreamListener{ln1, ln2} {
			srv, cli := acceptDialPair(t, vnet, ln, "", ln.Addr().String())
			srv.Close()
			cli.Close()
		}

		// Listener hooks compose with net hooks without overwriting.
		removeLn1 := ln1.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			ln1Calls = append(ln1Calls, info.Seq)
		}})
		for _, ln := range []*wiretest.StreamListener{ln1, ln2} {
			srv, cli := acceptDialPair(t, vnet, ln, "", ln.Addr().String())
			srv.Close()
			cli.Close()
		}

		removeLn1()
		s3, c3 := acceptDialPair(t, vnet, ln1, "", "10.0.1.1:8080")
		s3.Close()
		c3.Close()

		wantNet := []string{
			"10.0.1.1:8080:1",
			"10.0.1.1:8081:2",
			"10.0.1.1:8080:3",
			"10.0.1.1:8081:4",
			"10.0.1.1:8080:5",
		}
		if !slices.Equal(netCalls, wantNet) {
			t.Fatalf("netCalls = %v, want %v", netCalls, wantNet)
		}
		if !slices.Equal(ln1Calls, []uint64{3}) {
			t.Fatalf("ln1Calls = %v, want [3]", ln1Calls)
		}
	})
}

func TestNetOnAcceptLinkStreamConfigOverride(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(17)
		defer vnet.Close()
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinSegment: 1,
			MaxSegment: 1,
		})
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		vnet.SetLinkStreamConfig(tcpAddr(t, "10.0.1.1:8080"), ipAddr("10.0.0.1"), wiretest.StreamConfig{
			MinDelay:   25 * time.Millisecond,
			MaxDelay:   25 * time.Millisecond,
			MinSegment: 7,
			MaxSegment: 7,
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		start := time.Now()
		if _, err := srv.Write([]byte("instant")); err != nil {
			t.Fatalf("srv Write: %v", err)
		}
		buf := make([]byte, 16)
		n, err := cli.Read(buf)
		if err != nil || string(buf[:n]) != "instant" {
			t.Fatalf("cli Read = (%q, %v), want (instant, nil)", buf[:n], err)
		}
		if elapsed := time.Since(start); elapsed != 25*time.Millisecond {
			t.Fatalf("cli Read elapsed = %v, want 25ms", elapsed)
		}
		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1, SegmentedConns: 1})
	})
}

func TestNetOnAcceptLiveFaultConnControls(t *testing.T) {
	t.Run("DropNext DropReset and Fail from hook", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(21)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			failErr := errors.New("boom")

			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				switch info.Seq {
				case 1:
					info.Conn.DropNext(wiretest.DirOutbound, wiretest.DropReset)
				case 2:
					info.Conn.Fail(wiretest.DirInbound, failErr)
				}
			}})

			s1, c1 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
			assertOutboundDisconnectReset(t, s1, c1, "drop")
			s1.Close()
			c1.Close()

			s2, c2 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
			buf := make([]byte, 8)
			if _, err := s2.Read(buf); !errors.Is(err, failErr) {
				t.Fatalf("s2 Read err = %v, want %v", err, failErr)
			}
			s2.Close()
			c2.Close()
		})
	})

	t.Run("retain FaultConn to stall and unstall later", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(22)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			retainedCh := make(chan *wiretest.StreamConn, 1)
			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				retainedCh <- info.Conn
			}})

			srv, cli := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
			defer cli.Close()
			defer srv.Close()
			fc := <-retainedCh

			if _, err := cli.Write([]byte("later")); err != nil {
				t.Fatalf("cli Write: %v", err)
			}
			fc.Stall(wiretest.DirInbound, true)

			readDone := make(chan string, 1)
			go func() {
				buf := make([]byte, 8)
				n, rerr := srv.Read(buf)
				if rerr != nil {
					t.Errorf("srv Read: %v", rerr)
					return
				}
				readDone <- string(buf[:n])
			}()
			synctest.Wait()

			select {
			case got := <-readDone:
				t.Fatalf("Read returned %q while stalled", got)
			default:
			}

			fc.Stall(wiretest.DirInbound, false)
			synctest.Wait()
			if got := <-readDone; got != "later" {
				t.Fatalf("Read = %q, want %q", got, "later")
			}
		})
	})
}

func TestNetOnAcceptReentrancy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(31)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var removeNet, removeLn func()
		removeNet = vnet.AddConnHook(wiretest.ConnHook{})
		removeLn = ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			vnet.SetPartition(info.ClientAddr, info.ServerAddr, true)
			vnet.Heal(info.ClientAddr, info.ServerAddr)
			_ = vnet.StreamStats()
			removeNet()
			_ = vnet.CloseConnections(info.ServerAddr)
			_ = vnet.ResetConnections(info.ServerAddr)
			vnet.RefuseDials(info.ServerAddr)
			_ = ln.Stats()
			ln.SetConfig(wiretest.StreamConfig{})
			removeLn()
			_ = ln.Close()
			_ = vnet.Close()
		}})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1})
	})
}

func TestNetOnAcceptCloseAndCutWhileHookBlocked(t *testing.T) {
	t.Run("Net.Close closes mid-hook StreamConn immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(41)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{
				MinDelay: time.Minute,
			})

			entered := make(chan struct{})
			release := make(chan struct{})
			writeErrCh := make(chan error, 1)
			ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
				info.Conn.Stall(wiretest.DirOutbound, true)
				go func() {
					_, err := info.Conn.Write([]byte("delayed"))
					writeErrCh <- err
				}()
				close(entered)
				<-release
			}})

			acceptCh, dialDone := startAcceptAndDial(t, vnet, ln, "", "10.0.1.1:8080")
			<-entered
			synctest.Wait()

			start := time.Now()
			_ = vnet.Close()
			synctest.Wait()

			writeErr := <-writeErrCh
			elapsed := time.Since(start)
			if !errors.Is(writeErr, net.ErrClosed) {
				t.Errorf("mid-hook Write err = %v, want net.ErrClosed", writeErr)
			}
			if elapsed != 0 {
				t.Errorf("Net.Close took %v to close mid-hook StreamConn, want 0", elapsed)
			}

			close(release)
			srv := <-acceptCh
			cli := <-dialDone
			cli.Close()
			if t.Failed() {
				t.FailNow()
			}

			if _, err := srv.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("returned srv Write err = %v, want net.ErrClosed", err)
			}
			assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1, DelayedConns: 1})
		})
	})

	t.Run("CloseConnections and ResetConnections skip mid-hook connection", func(t *testing.T) {
		for _, reset := range []bool{false, true} {
			name := "CloseConnections"
			if reset {
				name = "ResetConnections"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vnet := wiretest.NewNet(43)
					defer vnet.Close()
					ln := vnet.MustListen("tcp", "10.0.1.1:8080")

					s1, c1 := acceptDialPair(t, vnet, ln, "10.0.0.1:41001", "10.0.1.1:8080")
					defer s1.Close()
					defer c1.Close()

					entered := make(chan struct{})
					release := make(chan struct{})
					ln.AddConnHook(wiretest.ConnHook{OnAccept: func(wiretest.ConnInfo) {
						close(entered)
						<-release
					}})

					acceptCh, dialCh := startAcceptAndDial(t, vnet, ln, "10.0.0.2:41002", "10.0.1.1:8080")
					<-entered
					synctest.Wait()

					var cut int
					if reset {
						cut = vnet.ResetConnections(ipAddr("10.0.1.1"))
					} else {
						cut = vnet.CloseConnections(ipAddr("10.0.1.1"))
					}
					if cut < 1 {
						t.Fatalf("%s = %d, want >= 1", name, cut)
					}

					close(release)
					s2 := <-acceptCh
					c2 := <-dialCh
					defer s2.Close()
					defer c2.Close()

					buf := make([]byte, 8)
					if _, err := s1.Read(buf); !errors.Is(err, net.ErrClosed) {
						t.Fatalf("s1 Read err = %v, want net.ErrClosed", err)
					}
					wantCliErr := io.EOF
					if reset {
						wantCliErr = syscall.ECONNRESET
					}
					if _, err := c1.Read(buf); !errors.Is(err, wantCliErr) {
						t.Fatalf("c1 Read err = %v, want %v", err, wantCliErr)
					}
					assertWriteRead(t, s2, c2, "live")
				})
			})
		}
	})
}

func TestNetOnAcceptConcurrentAcceptUniqueSeqs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nConns = 16
		vnet := wiretest.NewNet(51)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var mu sync.Mutex
		seqs := make(map[uint64]bool, nConns)
		clientSeqs := make(map[uint64]bool, nConns)
		ln.AddConnHook(wiretest.ConnHook{OnAccept: func(info wiretest.ConnInfo) {
			if info.Seq%2 == 0 {
				info.Conn.SetMaxSegment(2)
				info.Conn.CutAfterBytes(wiretest.DirOutbound, 4, false)
			}
			mu.Lock()
			if seqs[info.Seq] {
				t.Errorf("duplicate Seq %d", info.Seq)
			}
			seqs[info.Seq] = true
			if clientSeqs[info.ClientSeq] {
				t.Errorf("duplicate ClientSeq %d", info.ClientSeq)
			}
			clientSeqs[info.ClientSeq] = true
			mu.Unlock()
		}})

		var wg sync.WaitGroup
		for range nConns {
			wg.Add(2)
			go func() {
				defer wg.Done()
				c, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept: %v", err)
					return
				}
				c.Close()
			}()
			go func() {
				defer wg.Done()
				c, err := vnet.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
				if err != nil {
					t.Errorf("DialContext: %v", err)
					return
				}
				c.Close()
			}()
		}
		wg.Wait()

		if len(seqs) != nConns || len(clientSeqs) != nConns {
			t.Fatalf("len(seqs)=%d len(clientSeqs)=%d, want %d", len(seqs), len(clientSeqs), nConns)
		}
		for s := uint64(1); s <= nConns; s++ {
			if !seqs[s] || !clientSeqs[s] {
				t.Fatalf("missing Seq or ClientSeq %d", s)
			}
		}
		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
			Accepted: nConns,
			Dialed:   nConns,
		})
	})
}

func TestNetOnHandshakeDialWaitsForHookCompletionAcrossPartitionHealWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(81)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		entered := make(chan struct{})
		release := make(chan struct{})
		ln.AddConnHook(wiretest.ConnHook{OnHandshake: func(info wiretest.ConnInfo) {
			vnet.SetPartition(info.ClientAddr, info.ServerAddr, true)
			vnet.Heal(info.ClientAddr, info.ServerAddr)
			close(entered)
			<-release
			info.Conn.CutAfterBytes(wiretest.DirOutbound, 2, true)
		}})

		acceptCh, dialCh := startAcceptAndDial(t, vnet, ln, "", "10.0.1.1:8080")
		<-entered
		synctest.Wait()

		select {
		case c := <-dialCh:
			c.Close()
			t.Fatal("DialContext returned before OnHandshake hook finished")
		default:
		}

		close(release)
		cli := <-dialCh
		srv := <-acceptCh
		defer cli.Close()
		defer srv.Close()

		if got := vnet.CloseConnections(ipAddr("10.0.1.1")); got != 1 {
			t.Fatalf("CloseConnections right after DialContext = %d, want 1", got)
		}
		buf := make([]byte, 8)
		if _, err := cli.Read(buf); !errors.Is(err, io.EOF) {
			t.Fatalf("cli Read err = %v, want io.EOF", err)
		}
	})
}

func TestNetOnAcceptNoOpHookPreservesStats(t *testing.T) {
	run := func(withHook bool) wiretest.StreamStats {
		var st wiretest.StreamStats
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(20261228)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:          time.Millisecond,
				MaxDelay:          10 * time.Millisecond,
				MaxJitter:         5 * time.Millisecond,
				MinSegment:        2,
				MaxSegment:        9,
				DisconnectRate:    0.5,
				MinDisconnectByte: 1,
				MaxDisconnectByte: 32,
				ResetRate:         0.5,
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			if withHook {
				ln.AddConnHook(wiretest.ConnHook{OnAccept: func(wiretest.ConnInfo) {}})
			}
			for range 6 {
				s, c := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
				s.Close()
				c.Close()
			}
			st = ln.Stats()
		})
		return st
	}

	want := run(false)
	got := run(true)
	if got != want {
		t.Fatalf("stats with no-op hook = %+v, want %+v", got, want)
	}
}
