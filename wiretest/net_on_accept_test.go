package wiretest_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
)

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
				if f.Delay != 0 || f.Jitter != 0 || f.TailRate != 0 || f.TailDelay != 0 || f.MaxSegment != 0 || f.DisconnectAfterBytes != 0 || f.ResetOnDisconnect || f.Direction != wiretest.DirBoth {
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
				if _, err := srv.Write([]byte("abcdef")); i == 2 {
					if !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("conn 2 Write err = %v, want ErrDisconnected", err)
					}
					buf := make([]byte, 8)
					if _, rerr := cli.Read(buf); !errors.Is(rerr, syscall.ECONNRESET) {
						t.Fatalf("conn 2 cli Read err = %v, want ECONNRESET", rerr)
					}
				} else {
					if err != nil {
						t.Fatalf("conn %d Write err = %v", i, err)
					}
					buf := make([]byte, 8)
					n, rerr := cli.Read(buf)
					if rerr != nil || string(buf[:n]) != "abcdef" {
						t.Fatalf("conn %d cli Read = (%q, %v), want (%q, nil)", i, buf[:n], rerr, "abcdef")
					}
				}
				srv.Close()
				cli.Close()
			}

			if len(seqs) != 3 || seqs[0] != 1 || seqs[1] != 2 || seqs[2] != 3 {
				t.Fatalf("seqs = %v, want [1 2 3]", seqs)
			}
			wantStats := wiretest.StreamStats{
				Accepted:    3,
				Dialed:      3,
				Disconnects: 1,
				Resets:      1,
			}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := vnet.StreamStats(); got != wantStats {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
			}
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
				_, err := srv.Write([]byte("hello"))
				buf := make([]byte, 8)
				if i == 2 {
					if !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("conn 2 Write err = %v, want ErrDisconnected", err)
					}
					if _, rerr := cli.Read(buf); !errors.Is(rerr, syscall.ECONNRESET) {
						t.Fatalf("conn 2 cli Read err = %v, want ECONNRESET", rerr)
					}
				} else {
					if err != nil {
						t.Fatalf("conn %d Write err = %v, want nil", i, err)
					}
					if n, rerr := cli.Read(buf); rerr != nil || string(buf[:n]) != "hello" {
						t.Fatalf("conn %d cli Read = (%q, %v), want (%q, nil)", i, buf[:n], rerr, "hello")
					}
				}
				srv.Close()
				cli.Close()
			}

			wantStats := wiretest.StreamStats{
				Accepted:    3,
				Dialed:      3,
				Disconnects: 1,
				Resets:      1,
			}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := vnet.StreamStats(); got != wantStats {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
			}
			faults := ln.Faults()
			if len(faults) != 3 || faults[0] != (wiretest.StreamFault{}) || faults[1] != kept || faults[2] != (wiretest.StreamFault{}) {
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
				start := time.Now()
				_, err := srv.Write([]byte("ping"))
				elapsed := time.Since(start)
				switch i {
				case 2:
					if !errors.Is(err, wiretest.ErrDisconnected) {
						t.Fatalf("conn 2 Write err = %v, want ErrDisconnected", err)
					}
					buf := make([]byte, 8)
					if _, rerr := cli.Read(buf); !errors.Is(rerr, syscall.ECONNRESET) {
						t.Fatalf("conn 2 cli Read err = %v, want ECONNRESET", rerr)
					}
				case 4:
					if err != nil {
						t.Fatalf("conn 4 Write err = %v", err)
					}
					if elapsed != 50*time.Millisecond {
						t.Fatalf("conn 4 Write elapsed = %v, want 50ms", elapsed)
					}
					buf := make([]byte, 8)
					if n, rerr := cli.Read(buf); rerr != nil || string(buf[:n]) != "ping" {
						t.Fatalf("conn 4 cli Read = (%q, %v), want (%q, nil)", buf[:n], rerr, "ping")
					}
				default:
					if err != nil || elapsed != 0 {
						t.Fatalf("conn %d Write = (%v, %v), want (nil, 0)", i, err, elapsed)
					}
					buf := make([]byte, 8)
					if n, rerr := cli.Read(buf); rerr != nil || string(buf[:n]) != "ping" {
						t.Fatalf("conn %d cli Read = (%q, %v), want (%q, nil)", i, buf[:n], rerr, "ping")
					}
				}
				srv.Close()
				cli.Close()
			}

			wantStats := wiretest.StreamStats{
				Accepted:     5,
				Dialed:       5,
				DelayedConns: 1,
				Disconnects:  1,
				Resets:       1,
			}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := vnet.StreamStats(); got != wantStats {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
			}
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
			// Mutating hook copies must not corrupt conn.RemoteAddr() or ln.Addr().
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

		// Both listeners use Net.SetOnAccept with independent Seq counters.
		for _, addr := range []string{"10.0.1.1:8080", "10.0.1.1:8081"} {
			ln := ln1
			if addr == "10.0.1.1:8081" {
				ln = ln2
			}
			srv, cli := acceptDialPair(t, vnet, ln, "", addr)
			srv.Close()
			cli.Close()
		}

		// Override on ln1 only.
		ln1.SetOnAccept(func(info wiretest.ConnInfo) {
			ln1Calls = append(ln1Calls, info.Seq)
		})
		s1, c1 := acceptDialPair(t, vnet, ln1, "", "10.0.1.1:8080")
		s1.Close()
		c1.Close()
		s2, c2 := acceptDialPair(t, vnet, ln2, "", "10.0.1.1:8081")
		s2.Close()
		c2.Close()

		// Clearing ln1 reverts to Net.SetOnAccept.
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
		if len(netCalls) != len(wantNet) {
			t.Fatalf("netCalls = %v, want %v", netCalls, wantNet)
		}
		for i := range wantNet {
			if netCalls[i] != wantNet[i] {
				t.Fatalf("netCalls[%d] = %q, want %q", i, netCalls[i], wantNet[i])
			}
		}
		if len(ln1Calls) != 1 || ln1Calls[0] != 2 {
			t.Fatalf("ln1Calls = %v, want [2]", ln1Calls)
		}
	})
}

func TestStreamListenerStandaloneOnAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := wiretest.NewStreamListener(99, wiretest.StreamConfig{
			MinSegment:        2,
			MaxSegment:        2,
			MinDelay:          5 * time.Millisecond,
			MaxDelay:          5 * time.Millisecond,
			DisconnectRate:    1,
			MinDisconnectByte: 4,
			MaxDisconnectByte: 4,
			ResetRate:         1,
			Direction:         wiretest.DirOutbound,
		})
		defer ln.Close()

		var drawn1 wiretest.StreamFault
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			if info.Seq != info.ClientSeq {
				t.Errorf("standalone Seq=%d ClientSeq=%d, want equal", info.Seq, info.ClientSeq)
			}
			f := info.Conn.Fault()
			if f.MaxSegment != 2 || f.Delay != 5*time.Millisecond || f.DisconnectAfterBytes != 4 || !f.ResetOnDisconnect {
				t.Errorf("conn %d initial fault = %+v", info.Seq, f)
			}
			if info.Seq == 1 {
				drawn1 = f
				info.Conn.SetFault(wiretest.StreamFault{})
			}
		})

		acceptPair := func() (net.Conn, net.Conn) {
			t.Helper()
			srvCh := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept: %v", err)
					return
				}
				srvCh <- c
			}()
			cli, err := ln.DialContext(t.Context(), "", "")
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			return <-srvCh, cli
		}

		// Conn 1 has its drawn fault cleared.
		s1, c1 := acceptPair()
		if _, err := s1.Write([]byte("hello")); err != nil {
			t.Fatalf("s1 Write: %v", err)
		}
		buf := make([]byte, 8)
		if n, err := c1.Read(buf); err != nil || string(buf[:n]) != "hello" {
			t.Fatalf("c1 Read = (%q, %v), want (%q, nil)", buf[:n], err, "hello")
		}
		s1.Close()
		c1.Close()

		// Conn 2 keeps its drawn fault.
		s2, c2 := acceptPair()
		if _, err := s2.Write([]byte("hello")); !errors.Is(err, wiretest.ErrDisconnected) {
			t.Fatalf("s2 Write err = %v, want ErrDisconnected", err)
		}
		if _, err := c2.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("c2 Read err = %v, want ECONNRESET", err)
		}
		s2.Close()
		c2.Close()

		wantStats := wiretest.StreamStats{
			Accepted:       2,
			Dialed:         2,
			SegmentedConns: 1,
			DelayedConns:   1,
			Disconnects:    1,
			Resets:         1,
		}
		if got := ln.Stats(); got != wantStats {
			t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
		}
		faults := ln.Faults()
		if len(faults) != 2 || faults[0] != (wiretest.StreamFault{}) || faults[1].MaxSegment != drawn1.MaxSegment || faults[1].DisconnectAfterBytes != 4 {
			t.Fatalf("ln.Faults() = %+v, want [zero, active]", faults)
		}

		// Clearing hook with zero config restores *PipeConn bypass.
		ln.SetConfig(wiretest.StreamConfig{})
		ln.SetOnAccept(nil)
		s3, c3 := acceptPair()
		if _, ok := s3.(*wiretest.PipeConn); !ok {
			t.Fatalf("s3 type = %T, want *wiretest.PipeConn", s3)
		}
		s3.Close()
		c3.Close()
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
		wantStats := wiretest.StreamStats{Accepted: 1, Dialed: 1}
		if got := ln.Stats(); got != wantStats {
			t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
		}
		if got := vnet.StreamStats(); got != wantStats {
			t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
		}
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
			if _, err := s1.Write([]byte("drop")); !errors.Is(err, wiretest.ErrDisconnected) {
				t.Fatalf("s1 Write err = %v, want ErrDisconnected", err)
			}
			buf := make([]byte, 8)
			if _, err := c1.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("c1 Read err = %v, want ECONNRESET", err)
			}
			s1.Close()
			c1.Close()

			s2, c2 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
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

			acceptedCh := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept: %v", err)
					return
				}
				acceptedCh <- c
			}()

			cli, err := vnet.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			defer cli.Close()
			srv := <-acceptedCh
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

		wantStats := wiretest.StreamStats{Accepted: 1, Dialed: 1}
		if got := ln.Stats(); got != wantStats {
			t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
		}
		if got := vnet.StreamStats(); got != wantStats {
			t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
		}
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
				Direction: wiretest.DirInbound,
			})

			entered := make(chan struct{})
			release := make(chan struct{})
			readErrCh := make(chan error, 1)
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				go func() {
					buf := make([]byte, 8)
					_, err := info.Conn.Read(buf)
					readErrCh <- err
				}()
				close(entered)
				<-release
			})

			acceptCh := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept: %v", err)
					return
				}
				acceptCh <- c
			}()
			dialDone := make(chan net.Conn, 1)
			go func() {
				c, err := vnet.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
				if err != nil {
					t.Errorf("DialContext: %v", err)
					return
				}
				dialDone <- c
			}()

			<-entered
			synctest.Wait()

			start := time.Now()
			_ = vnet.Close()
			synctest.Wait()

			if err := <-readErrCh; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("mid-hook Read err = %v, want net.ErrClosed", err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("Net.Close took %v to close mid-hook FaultConn, want 0", elapsed)
			}

			close(release)
			srv := <-acceptCh
			cli := <-dialDone
			cli.Close()

			buf := make([]byte, 8)
			if _, err := srv.Read(buf); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("returned srv Read err = %v, want net.ErrClosed", err)
			}
			wantStats := wiretest.StreamStats{Accepted: 1, Dialed: 1, DelayedConns: 1}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := vnet.StreamStats(); got != wantStats {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
			}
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
					ln.SetOnAccept(func(info wiretest.ConnInfo) {
						close(entered)
						<-release
					})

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
						c, err := vnet.DialFromContext(t.Context(), "tcp", "10.0.0.2:41002", "10.0.1.1:8080")
						if err != nil {
							t.Errorf("DialFromContext: %v", err)
							return
						}
						dialCh <- c
					}()

					<-entered
					synctest.Wait()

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
					if _, err := s2.Write([]byte("live")); err != nil {
						t.Fatalf("s2 Write err = %v, want nil", err)
					}
					if n, err := c2.Read(buf); err != nil || string(buf[:n]) != "live" {
						t.Fatalf("c2 Read = (%q, %v), want (%q, nil)", buf[:n], err, "live")
					}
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
		wantStats := wiretest.StreamStats{
			Accepted:       nConns,
			Dialed:         nConns,
			SegmentedConns: nConns / 2,
			Disconnects:    nConns / 2,
		}
		if got := ln.Stats(); got != wantStats {
			t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
		}
		if got := vnet.StreamStats(); got != wantStats {
			t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
		}
		if got := len(ln.Faults()); got != nConns {
			t.Fatalf("len(ln.Faults()) = %d, want %d", got, nConns)
		}
	})
}

func TestOnAcceptHookPanicCleansUpAndPreservesStats(t *testing.T) {
	t.Run("Net-bound listener", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(61)
			defer vnet.Close()
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")

			var thirdSeq, thirdClientSeq uint64
			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				if info.Seq == 2 {
					panic("hook boom")
				}
				if info.Seq == 3 {
					thirdSeq, thirdClientSeq = info.Seq, info.ClientSeq
				}
			})

			s1, c1 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
			s1.Close()
			c1.Close()

			panicCh := make(chan any, 1)
			go func() {
				defer func() { panicCh <- recover() }()
				_, _ = ln.Accept()
			}()

			cli, err := vnet.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
			if err != nil {
				t.Fatalf("DialContext: %v", err)
			}
			defer cli.Close()

			gotPanic := <-panicCh
			if gotPanic != "hook boom" {
				t.Fatalf("panic = %v, want %q", gotPanic, "hook boom")
			}

			buf := make([]byte, 8)
			if _, err := cli.Read(buf); !errors.Is(err, io.EOF) {
				t.Fatalf("cli Read err = %v, want io.EOF", err)
			}

			s3, c3 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
			if _, err := s3.Write([]byte("ok")); err != nil {
				t.Fatalf("s3 Write: %v", err)
			}
			if n, err := c3.Read(buf); err != nil || string(buf[:n]) != "ok" {
				t.Fatalf("c3 Read = (%q, %v), want (%q, nil)", buf[:n], err, "ok")
			}
			s3.Close()
			c3.Close()
			if thirdSeq != 3 || thirdClientSeq != 3 {
				t.Fatalf("post-panic seq=(%d, %d), want (3, 3)", thirdSeq, thirdClientSeq)
			}

			wantStats := wiretest.StreamStats{Accepted: 2, Dialed: 2}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := vnet.StreamStats(); got != wantStats {
				t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
			}
			if got := len(ln.Faults()); got != 2 {
				t.Fatalf("len(ln.Faults()) = %d, want 2", got)
			}
		})
	})

	t.Run("standalone listener", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := wiretest.NewStreamListener(62, wiretest.StreamConfig{})
			defer ln.Close()

			ln.SetOnAccept(func(info wiretest.ConnInfo) {
				if info.Seq == 2 {
					panic("standalone boom")
				}
			})

			// Healthy conn 1.
			srv1Ch := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					t.Errorf("Accept 1: %v", err)
					return
				}
				srv1Ch <- c
			}()
			c1, err := ln.DialContext(t.Context(), "", "")
			if err != nil {
				t.Fatalf("DialContext 1: %v", err)
			}
			(<-srv1Ch).Close()
			c1.Close()

			// Panicking conn 2.
			panicCh := make(chan any, 1)
			go func() {
				defer func() { panicCh <- recover() }()
				_, _ = ln.Accept()
			}()
			c2, err := ln.DialContext(t.Context(), "", "")
			if err != nil {
				t.Fatalf("DialContext 2: %v", err)
			}
			defer c2.Close()

			gotPanic := <-panicCh
			if gotPanic != "standalone boom" {
				t.Fatalf("panic = %v, want %q", gotPanic, "standalone boom")
			}
			buf := make([]byte, 8)
			if _, err := c2.Read(buf); !errors.Is(err, io.EOF) {
				t.Fatalf("c2 Read err = %v, want io.EOF", err)
			}

			wantStats := wiretest.StreamStats{Accepted: 1, Dialed: 1}
			if got := ln.Stats(); got != wantStats {
				t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
			}
			if got := len(ln.Faults()); got != 1 {
				t.Fatalf("len(ln.Faults()) = %d, want 1", got)
			}
		})
	})
}

func TestOnAcceptClosedAndBypassAndStatsConsistency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(71)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		var calls atomic.Int32
		vnet.SetOnAccept(func(info wiretest.ConnInfo) {
			calls.Add(1)
		})
		s1, c1 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s1.(*wiretest.FaultConn); !ok {
			t.Fatalf("s1 type = %T, want *wiretest.FaultConn while hook set", s1)
		}
		s1.Close()
		c1.Close()

		// Clearing Net hook restores zero-fault *PipeConn bypass.
		vnet.SetOnAccept(nil)
		s2, c2 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		if _, ok := s2.(*wiretest.PipeConn); !ok {
			t.Fatalf("s2 type = %T, want *wiretest.PipeConn after SetOnAccept(nil)", s2)
		}
		s2.Close()
		c2.Close()
		if got := calls.Load(); got != 1 {
			t.Fatalf("hook calls = %d, want 1", got)
		}

		// Injecting all four fault dimensions updates stats and Faults().
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			info.Conn.SetFault(wiretest.StreamFault{
				MaxSegment:           3,
				Delay:                10 * time.Millisecond,
				DisconnectAfterBytes: 5,
				ResetOnDisconnect:    true,
			})
		})
		s3, c3 := acceptDialPair(t, vnet, ln, "", "10.0.1.1:8080")
		s3.Close()
		c3.Close()

		wantStats := wiretest.StreamStats{
			Accepted:       3,
			Dialed:         3,
			SegmentedConns: 1,
			DelayedConns:   1,
			Disconnects:    1,
			Resets:         1,
		}
		if got := ln.Stats(); got != wantStats {
			t.Fatalf("ln.Stats() = %+v, want %+v", got, wantStats)
		}
		if got := vnet.StreamStats(); got != wantStats {
			t.Fatalf("vnet.StreamStats() = %+v, want %+v", got, wantStats)
		}
		faults := ln.Faults()
		if len(faults) != 3 {
			t.Fatalf("len(ln.Faults()) = %d, want 3", len(faults))
		}
		if faults[2].MaxSegment != 3 || faults[2].Delay != 10*time.Millisecond || faults[2].DisconnectAfterBytes != 5 || !faults[2].ResetOnDisconnect {
			t.Fatalf("faults[2] = %+v, want all four dimensions", faults[2])
		}

		// SetOnAccept on closed StreamListener and closed Net is a no-op.
		_ = ln.Close()
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			t.Error("hook called on closed listener")
		})
		_ = vnet.Close()
		vnet.SetOnAccept(func(info wiretest.ConnInfo) {
			t.Error("hook called on closed net")
		})
	})
}

func TestNetOnAcceptDialWaitsForHookCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(81)
		defer vnet.Close()
		ln := vnet.MustListen("tcp", "10.0.1.1:8080")

		entered := make(chan struct{})
		release := make(chan struct{})
		ln.SetOnAccept(func(info wiretest.ConnInfo) {
			// Heal wakes partWake on Net; dialTCP must still wait for pd.accepted.
			vnet.Heal(ipAddr("10.0.9.9"))
			close(entered)
			<-release
			info.Conn.SetFault(wiretest.StreamFault{
				DisconnectAfterBytes: 2,
				ResetOnDisconnect:    true,
				Direction:            wiretest.DirOutbound,
			})
		})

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
			c, err := vnet.DialContext(t.Context(), "tcp", "10.0.1.1:8080")
			if err != nil {
				t.Errorf("DialContext: %v", err)
				return
			}
			dialCh <- c
		}()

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
	if len(got) != len(want) {
		t.Fatalf("len(got) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("fault[%d] with no-op hook = %+v, want %+v", i, got[i], want[i])
		}
	}
}
