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

	"github.com/amikai/testkit/wiretest"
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
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				seqs = append(seqs, info.Seq)
				f := info.Conn.Fault()
				if f != (wiretest.StreamFault{Seed: f.Seed}) {
					t.Errorf("conn %d initial fault = %+v, want inactive fault", info.Seq, f)
				}
				if info.Seq == 2 {
					info.Conn.SetFault(wiretest.StreamFault{
						DisconnectAfterBytes: 3,
						ResetOnDisconnect:    true,
						Direction:            wiretest.DirOutbound,
					})
				}
			})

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
			faults := ln.Faults()
			if len(faults) != 3 {
				t.Fatalf("len(Faults()) = %d, want 3", len(faults))
			}
			if faults[0].DisconnectAfterBytes != 0 || faults[2].DisconnectAfterBytes != 0 {
				t.Fatalf("unexpected faults on conns 1/3: %+v", faults)
			}
			if faults[1].DisconnectAfterBytes != 3 || !faults[1].ResetOnDisconnect {
				t.Fatalf("conn 2 recorded fault = %+v, want DisconnectAfterBytes=3 ResetOnDisconnect=true", faults[1])
			}
		})
	})

	t.Run("suppress DisconnectRate 1 config on all except 2nd connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(7)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				DisconnectRate:    1,
				MinDisconnectByte: 2,
				MaxDisconnectByte: 2,
				ResetRate:         1,
				Direction:         wiretest.DirOutbound,
			})
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			var kept wiretest.StreamFault
			vnet.SetOnAccept(func(info wiretest.ConnInfo) {
				f := info.Conn.Fault()
				if f.DisconnectAfterBytes != 2 || !f.ResetOnDisconnect {
					t.Errorf("conn %d drawn fault = %+v, want DisconnectAfterBytes=2 ResetOnDisconnect=true", info.Seq, f)
				}
				if info.Seq == 2 {
					kept = f
					return
				}
				info.Conn.SetFault(wiretest.StreamFault{})
			})

			for i := 1; i <= 3; i++ {
				srv, cli := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
				if i == 2 {
					assertOutboundDisconnectReset(t, srv, cli, "hello")
				} else {
					assertWriteRead(t, srv, cli, "hello")
				}
				srv.Close()
				cli.Close()
			}

			assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{
				Accepted:    3,
				Dialed:      3,
				Disconnects: 1,
				Resets:      1,
			})
			if faults := ln.Faults(); !slices.Equal(faults, []wiretest.StreamFault{{}, kept, {}}) {
				t.Fatalf("Faults() = %+v, want [zero %+v zero]", faults, kept)
			}
		})
	})

	t.Run("multi-nth rules reset conn 2 delay conn 4 and keep 1 3 5 healthy", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(9)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				switch info.Seq {
				case 2:
					info.Conn.SetFault(wiretest.StreamFault{
						DisconnectAfterBytes: 1,
						ResetOnDisconnect:    true,
						Direction:            wiretest.DirOutbound,
					})
				case 4:
					info.Conn.SetFault(wiretest.StreamFault{
						Delay:     50 * time.Millisecond,
						Direction: wiretest.DirOutbound,
					})
				}
			})

			for i := 1; i <= 5; i++ {
				srv, cli := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
				switch i {
				case 2:
					assertOutboundDisconnectReset(t, srv, cli, "ping")
				case 4:
					start := time.Now()
					assertWriteRead(t, srv, cli, "ping")
					if elapsed := time.Since(start); elapsed != 50*time.Millisecond {
						t.Fatalf("conn 4 Write elapsed = %v, want 50ms", elapsed)
					}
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
				Accepted:     5,
				Dialed:       5,
				DelayedConns: 1,
				Disconnects:  1,
				Resets:       1,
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
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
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
		})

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

func TestNetOnAcceptPrecedenceAndMultipleListeners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(13)
		defer vnet.Close()
		ln1 := vnet.MustListen("tcp", "10.0.1.1:8080")
		ln2 := vnet.MustListen("tcp", "10.0.1.1:8081")

		var netCalls []string
		var ln1Calls []uint64
		vnet.SetOnAccept(func(info wiretest.ConnInfo) {
			netCalls = append(netCalls, fmt.Sprintf("%s:%d", info.ServerAddr, info.Seq))
		})

		for _, ln := range []*wiretest.StreamListener{ln1, ln2} {
			srv, cli := acceptDialPair(t, vnet, ln, "", ln.Addr().String())
			srv.Close()
			cli.Close()
		}

		ln1.SetOnAccept(func(info wiretest.ConnInfo) {
			ln1Calls = append(ln1Calls, info.Seq)
		})
		for _, ln := range []*wiretest.StreamListener{ln1, ln2} {
			srv, cli := acceptDialPair(t, vnet, ln, "", ln.Addr().String())
			srv.Close()
			cli.Close()
		}

		ln1.SetOnAccept(nil)
		s3, c3 := acceptDialPair(t, vnet, ln1, "", "10.0.1.1:8080")
		s3.Close()
		c3.Close()

		wantNet := []string{
			"10.0.1.1:8080:1",
			"10.0.1.1:8081:1",
			"10.0.1.1:8081:2",
			"10.0.1.1:8080:3",
		}
		if !slices.Equal(netCalls, wantNet) {
			t.Fatalf("netCalls = %v, want %v", netCalls, wantNet)
		}
		if !slices.Equal(ln1Calls, []uint64{2}) {
			t.Fatalf("ln1Calls = %v, want [2]", ln1Calls)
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
		vnet.SetLinkStreamConfig(ipAddr("10.0.0.1"), tcpAddr(t, "10.0.1.1:8080"), wiretest.StreamConfig{
			MinDelay:   25 * time.Millisecond,
			MaxDelay:   25 * time.Millisecond,
			MinSegment: 7,
			MaxSegment: 7,
			Direction:  wiretest.DirOutbound,
		})

		var observed wiretest.StreamFault
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			observed = info.Conn.Fault()
			info.Conn.SetFault(wiretest.StreamFault{})
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		if observed.Delay != 25*time.Millisecond || observed.MaxSegment != 7 {
			t.Fatalf("hook observed fault = %+v, want Delay=25ms MaxSegment=7", observed)
		}
		start := time.Now()
		if _, err := srv.Write([]byte("instant")); err != nil {
			t.Fatalf("srv Write: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("srv Write elapsed = %v, want 0 after clearing link fault", elapsed)
		}
		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1})
	})
}

func TestNetOnAcceptLiveFaultConnControls(t *testing.T) {
	t.Run("DropNext DropReset and Fail from hook", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(21)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			failErr := errors.New("boom")

			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				switch info.Seq {
				case 1:
					info.Conn.DropNext(wiretest.DirOutbound, wiretest.DropReset)
				case 2:
					info.Conn.Fail(wiretest.DirInbound, failErr)
				}
			})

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

			retainedCh := make(chan *wiretest.FaultConn, 1)
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				retainedCh <- info.Conn
			})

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

		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			vnet.SetPartition(info.ClientAddr, info.ServerAddr, true)
			vnet.Heal(info.ClientAddr, info.ServerAddr)
			_ = vnet.StreamStats()
			vnet.SetOnAccept(nil)
			_ = vnet.CloseConnections(info.ServerAddr)
			_ = vnet.ResetConnections(info.ServerAddr)
			vnet.RefuseDials(info.ServerAddr)
			_ = ln.Stats()
			_ = ln.Faults()
			ln.SetConfig(wiretest.StreamConfig{})
			ln.SetOnAccept(nil)
			_ = ln.Close()
			_ = vnet.Close()
		})

		srv, cli := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
		defer srv.Close()
		defer cli.Close()

		assertNetAndListenerStats(t, vnet, ln, wiretest.StreamStats{Accepted: 1, Dialed: 1})
	})
}

func TestNetOnAcceptCloseAndCutWhileHookBlocked(t *testing.T) {
	t.Run("Net.Close closes mid-hook FaultConn immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(41)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{
				MinDelay:  time.Minute,
				Direction: wiretest.DirOutbound,
			})

			entered := make(chan struct{})
			release := make(chan struct{})
			writeErrCh := make(chan error, 1)
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				go func() {
					_, err := info.Conn.Write([]byte("delayed"))
					writeErrCh <- err
				}()
				close(entered)
				<-release
			})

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
				t.Errorf("Net.Close took %v to close mid-hook FaultConn, want 0", elapsed)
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
			if len(ln.Faults()) != 1 {
				t.Fatalf("len(ln.Faults()) = %d, want 1", len(ln.Faults()))
			}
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
					ln.SetOnAccept(func(wiretest.ConnInfo) {
						close(entered)
						<-release
					})

					acceptCh, dialCh := startAcceptAndDial(t, vnet, ln, "10.0.0.2:41002", "10.0.1.1:8080")
					<-entered
					synctest.Wait()

					if got := vnet.ActiveConnections(ipAddr("10.0.1.1")); got != 1 {
						t.Fatalf("ActiveConnections while mid-hook = %d, want 1", got)
					}

					var cut int
					if reset {
						cut = vnet.ResetConnections(ipAddr("10.0.1.1"))
					} else {
						cut = vnet.CloseConnections(ipAddr("10.0.1.1"))
					}
					if cut != 1 {
						t.Fatalf("%s = %d, want 1 (already-accepted only)", name, cut)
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
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			if info.Seq%2 == 0 {
				info.Conn.SetFault(wiretest.StreamFault{
					MaxSegment:           2,
					DisconnectAfterBytes: 4,
					Direction:            wiretest.DirOutbound,
				})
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
		})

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
			Accepted:       nConns,
			Dialed:         nConns,
			SegmentedConns: nConns / 2,
			Disconnects:    nConns / 2,
		})
		if got := len(ln.Faults()); got != nConns {
			t.Fatalf("len(ln.Faults()) = %d, want %d", got, nConns)
		}
	})
}

func TestNetOnAcceptDialWaitsForHookCompletionAcrossPartitionHealWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(81)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		entered := make(chan struct{})
		release := make(chan struct{})
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			vnet.SetPartition(info.ClientAddr, info.ServerAddr, true)
			vnet.Heal(info.ClientAddr, info.ServerAddr)
			close(entered)
			<-release
			info.Conn.SetFault(wiretest.StreamFault{
				DisconnectAfterBytes: 2,
				ResetOnDisconnect:    true,
				Direction:            wiretest.DirOutbound,
			})
		})

		acceptCh, dialCh := startAcceptAndDial(t, vnet, ln, "", "10.0.1.1:8080")
		<-entered
		synctest.Wait()

		select {
		case c := <-dialCh:
			c.Close()
			t.Fatal("DialContext returned before SetOnAccept hook finished")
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

func TestNetOnAcceptNoOpHookPreservesSeededFaults(t *testing.T) {
	run := func(withHook bool) []wiretest.StreamFault {
		var faults []wiretest.StreamFault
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
				ln.SetOnAccept(func(wiretest.ConnInfo) {})
			}
			for range 6 {
				s, c := acceptDialPair(t, vnet, ln, "10.0.0.1:0", "10.0.1.1:8080")
				s.Close()
				c.Close()
			}
			faults = ln.Faults()
		})
		return faults
	}

	want := run(false)
	got := run(true)
	if !slices.Equal(got, want) {
		t.Fatalf("faults with no-op hook = %+v, want %+v", got, want)
	}
}
