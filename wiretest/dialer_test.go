package wiretest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func serveDialerTCP(wg *sync.WaitGroup, ln *wiretest.StreamListener, reply func(net.Conn) string) {
	wg.Go(func() {
		for {
			sc, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer sc.Close()
				_, _ = io.WriteString(sc, reply(sc))
			})
		}
	})
}

func TestDialerTCPAndUDP(t *testing.T) {
	cases := []struct {
		name      string
		host      string
		tcpNet    string
		udpNet    string
		tcpListen string
		udpListen string
	}{
		{
			name:      "ipv4",
			host:      "10.0.0.1",
			tcpNet:    "tcp",
			udpNet:    "udp",
			tcpListen: "10.0.1.1:8080",
			udpListen: "10.0.1.1:5353",
		},
		{
			name:      "ipv6",
			host:      "2001:db8::1",
			tcpNet:    "tcp",
			udpNet:    "udp",
			tcpListen: "[2001:db8::10]:8080",
			udpListen: "[2001:db8::10]:5353",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(101)
				defer vnet.Close()

				d := vnet.NewHost(tc.host)
				wantIP := net.ParseIP(tc.host)

				ln := vnet.MustListen(tc.tcpNet, tc.tcpListen)
				var wg sync.WaitGroup
				serveDialerTCP(&wg, ln, func(sc net.Conn) string {
					return sc.RemoteAddr().String()
				})

				c1, err := d.Dial(tc.tcpNet, ln.Addr().String())
				if err != nil {
					t.Fatalf("Dial tcp: %v", err)
				}
				c2, err := d.DialContext(t.Context(), tc.tcpNet, ln.Addr().String())
				if err != nil {
					t.Fatalf("DialContext tcp: %v", err)
				}
				defer c1.Close()
				defer c2.Close()

				la1 := c1.LocalAddr().(*net.TCPAddr)
				la2 := c2.LocalAddr().(*net.TCPAddr)
				if !la1.IP.Equal(wantIP) || !la2.IP.Equal(wantIP) {
					t.Fatalf("TCP local IPs = (%v, %v), want %v", la1.IP, la2.IP, wantIP)
				}
				if la1.Port == 0 || la2.Port == 0 || la1.Port == la2.Port {
					t.Fatalf("TCP ephemeral ports = (%d, %d), want distinct non-zero ports", la1.Port, la2.Port)
				}

				got1, err := io.ReadAll(c1)
				if err != nil || string(got1) != la1.String() {
					t.Fatalf("c1 echo = (%q, %v), want %q", got1, err, la1.String())
				}
				got2, err := io.ReadAll(c2)
				if err != nil || string(got2) != la2.String() {
					t.Fatalf("c2 echo = (%q, %v), want %q", got2, err, la2.String())
				}

				pc := vnet.MustListenPacket(tc.udpNet, tc.udpListen)
				wg.Go(func() {
					var buf [64]byte
					for {
						n, from, err := pc.ReadFrom(buf[:])
						if err != nil {
							return
						}
						_, _ = pc.WriteTo(append([]byte(from.String()+"|"), buf[:n]...), from)
					}
				})

				u1, err := d.Dial(tc.udpNet, pc.LocalAddr().String())
				if err != nil {
					t.Fatalf("Dial udp: %v", err)
				}
				u2, err := d.DialContext(t.Context(), tc.udpNet, pc.LocalAddr().String())
				if err != nil {
					t.Fatalf("DialContext udp: %v", err)
				}
				defer u1.Close()
				defer u2.Close()

				ua1 := u1.LocalAddr().(*net.UDPAddr)
				ua2 := u2.LocalAddr().(*net.UDPAddr)
				if !ua1.IP.Equal(wantIP) || !ua2.IP.Equal(wantIP) {
					t.Fatalf("UDP local IPs = (%v, %v), want %v", ua1.IP, ua2.IP, wantIP)
				}
				if ua1.Port == 0 || ua2.Port == 0 || ua1.Port == ua2.Port {
					t.Fatalf("UDP ephemeral ports = (%d, %d), want distinct non-zero ports", ua1.Port, ua2.Port)
				}

				for i, uc := range []net.Conn{u1, u2} {
					payload := fmt.Sprintf("ping-%d", i)
					if _, err := uc.Write([]byte(payload)); err != nil {
						t.Fatalf("u%d write: %v", i+1, err)
					}
					var buf [128]byte
					n, err := uc.Read(buf[:])
					if err != nil {
						t.Fatalf("u%d read: %v", i+1, err)
					}
					want := uc.LocalAddr().String() + "|" + payload
					if string(buf[:n]) != want {
						t.Fatalf("u%d reply = %q, want %q", i+1, buf[:n], want)
					}
				}

				_ = ln.Close()
				_ = pc.Close()
				wg.Wait()
			})
		})
	}
}

func TestDialerNormalization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(102)
		defer vnet.Close()

		d4 := vnet.NewHost("::ffff:10.0.0.1")
		addr4 := d4.Addr().(*net.IPAddr)
		if len(addr4.IP) != net.IPv4len || addr4.String() != "10.0.0.1" {
			t.Fatalf("unmapped Addr() = %#v (%q), want 4-byte 10.0.0.1", addr4.IP, addr4.String())
		}
		ln4 := vnet.MustListen("tcp4", "10.0.1.1:8080")
		var wg sync.WaitGroup
		wg.Go(func() {
			sc, err := ln4.Accept()
			if err == nil {
				_ = sc.Close()
			}
		})
		c4, err := d4.DialContext(t.Context(), "tcp4", ln4.Addr().String())
		if err != nil {
			t.Fatalf("unmapped IPv4 DialContext: %v", err)
		}
		if got := c4.LocalAddr().(*net.TCPAddr).IP; len(got) != net.IPv4len || got.String() != "10.0.0.1" {
			t.Fatalf("unmapped TCP LocalAddr IP = %#v (%q), want 10.0.0.1", got, got.String())
		}
		_ = c4.Close()

		mustPanic(t, "NewHost zoned IPv6", func() {
			vnet.NewHost("fe80::1%eth0")
		})
		d6 := vnet.NewHost("fe80::1")
		addr6 := d6.Addr().(*net.IPAddr)
		if addr6.Zone != "" || addr6.String() != "fe80::1" {
			t.Fatalf("IPv6 Addr() = %#v (%q), want fe80::1 with empty zone", addr6, addr6.String())
		}
		ln6 := vnet.MustListen("tcp6", "[fe80::10]:8080")
		wg.Go(func() {
			sc, err := ln6.Accept()
			if err == nil {
				_ = sc.Close()
			}
		})
		c6, err := d6.DialContext(t.Context(), "tcp6", ln6.Addr().String())
		if err != nil {
			t.Fatalf("IPv6 DialContext: %v", err)
		}
		la6 := c6.LocalAddr().(*net.TCPAddr)
		if la6.Zone != "" || la6.IP.String() != "fe80::1" {
			t.Fatalf("IPv6 TCP LocalAddr = %v, want fe80::1 without zone", la6)
		}
		_ = c6.Close()
		wg.Wait()
	})
}

func TestDialerAddrReturnsFreshClone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(103)
		defer vnet.Close()

		for _, tc := range []struct {
			host       string
			listenAddr string
		}{
			{"10.0.0.5", "10.0.1.5:8080"},
			{"2001:db8::5", "[2001:db8::15]:8080"},
		} {
			d := vnet.NewHost(tc.host)
			a1 := d.Addr().(*net.IPAddr)
			for i := range a1.IP {
				a1.IP[i] ^= 0xff
			}
			a1.Zone = "mutated"

			a2 := d.Addr().(*net.IPAddr)
			if a2.String() != tc.host || a2.Zone != "" {
				t.Fatalf("Addr() after mutating previous copy = %q (zone %q), want %q", a2.String(), a2.Zone, tc.host)
			}

			ln := vnet.MustListen("tcp", tc.listenAddr)
			done := make(chan struct{})
			go func() {
				defer close(done)
				if sc, err := ln.Accept(); err == nil {
					_ = sc.Close()
				}
			}()
			c, err := d.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial after Addr mutation (%s): %v", tc.host, err)
			}
			if got := c.LocalAddr().(*net.TCPAddr).IP.String(); got != tc.host {
				t.Fatalf("Dial LocalAddr IP after Addr mutation = %q, want %q", got, tc.host)
			}
			_ = c.Close()
			<-done
		}
	})
}

func TestDialerHostControls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(104)
		defer vnet.Close()

		dA := vnet.NewHost("10.0.0.1")
		dB := vnet.NewHost("10.0.0.2")

		tcpPrimary := vnet.MustListen("tcp", "10.0.1.1:8080")
		tcpSecondary := vnet.MustListen("tcp", "10.0.1.2:8080")
		udpSrv := vnet.MustListenPacket("udp", "10.0.1.1:5353")

		var wg sync.WaitGroup
		serveDialerTCP(&wg, tcpPrimary, func(net.Conn) string { return "primary-payload" })
		serveDialerTCP(&wg, tcpSecondary, func(net.Conn) string { return "secondary-payload" })

		vnet.Isolate(dA.Addr())
		isoCtx, cancelIso := context.WithTimeout(t.Context(), 50*time.Millisecond)
		if _, err := dA.DialContext(isoCtx, "tcp", tcpPrimary.Addr().String()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("isolated dA dial err = %v, want context.DeadlineExceeded", err)
		}
		cancelIso()

		cB, err := dB.DialContext(t.Context(), "tcp", tcpPrimary.Addr().String())
		if err != nil {
			t.Fatalf("non-isolated dB dial: %v", err)
		}
		_ = cB.Close()

		vnet.Rejoin(dA.Addr())
		cA, err := dA.DialContext(t.Context(), "tcp", tcpPrimary.Addr().String())
		if err != nil {
			t.Fatalf("rejoined dA dial: %v", err)
		}
		_ = cA.Close()

		vnet.SetPartition(dA.Addr(), tcpPrimary.Addr(), true)
		partCtx, cancelPart := context.WithTimeout(t.Context(), 50*time.Millisecond)
		if _, err := dA.DialContext(partCtx, "tcp", tcpPrimary.Addr().String()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("partitioned dA -> primary err = %v, want context.DeadlineExceeded", err)
		}
		cancelPart()

		cSec, err := dA.DialContext(t.Context(), "tcp", tcpSecondary.Addr().String())
		if err != nil {
			t.Fatalf("dA -> secondary while primary partitioned: %v", err)
		}
		_ = cSec.Close()

		vnet.SetPartition(dA.Addr(), tcpPrimary.Addr(), false)
		cRestored, err := dA.DialContext(t.Context(), "tcp", tcpPrimary.Addr().String())
		if err != nil {
			t.Fatalf("dA -> primary after clearing partition: %v", err)
		}
		_ = cRestored.Close()

		uA, err := dA.DialContext(t.Context(), "udp", udpSrv.LocalAddr().String())
		if err != nil {
			t.Fatalf("dA udp dial: %v", err)
		}
		defer uA.Close()
		uB, err := dB.DialContext(t.Context(), "udp", udpSrv.LocalAddr().String())
		if err != nil {
			t.Fatalf("dB udp dial: %v", err)
		}
		defer uB.Close()

		vnet.Hold(dA.Addr(), udpSrv.LocalAddr())
		if _, err := uA.Write([]byte("held-A")); err != nil {
			t.Fatalf("uA write: %v", err)
		}
		if _, err := uB.Write([]byte("free-B")); err != nil {
			t.Fatalf("uB write: %v", err)
		}
		synctest.Wait()

		var buf [32]byte
		if n, _, ok := udpSrv.TryReadFrom(buf[:]); !ok || string(buf[:n]) != "free-B" {
			t.Fatalf("udp read while dA held = (%q, %v), want free-B", buf[:n], ok)
		}
		if _, _, ok := udpSrv.TryReadFrom(buf[:]); ok {
			t.Fatal("dA packet arrived while held")
		}

		vnet.Release(dA.Addr(), udpSrv.LocalAddr())
		synctest.Wait()
		if n, _, ok := udpSrv.TryReadFrom(buf[:]); !ok || string(buf[:n]) != "held-A" {
			t.Fatalf("udp read after Release = (%q, %v), want held-A", buf[:n], ok)
		}

		vnet.SetLinkStreamConfig(tcpPrimary.Addr(), dA.Addr(), wiretest.StreamConfig{
			MinDelay:          25 * time.Millisecond,
			MaxDelay:          25 * time.Millisecond,
			DisconnectRate:    1.0,
			MinDisconnectByte: 4,
			MaxDisconnectByte: 4,
			ResetRate:         1.0,
		})
		startB := time.Now()
		cleanConn, err := dB.DialContext(t.Context(), "tcp", tcpPrimary.Addr().String())
		if err != nil {
			t.Fatalf("dB dial under dA stream config: %v", err)
		}
		cleanData, err := io.ReadAll(cleanConn)
		_ = cleanConn.Close()
		if err != nil || string(cleanData) != "primary-payload" || time.Since(startB) != 0 {
			t.Fatalf("dB read = (%q, %v, elapsed=%v), want clean 0ms", cleanData, err, time.Since(startB))
		}

		startA := time.Now()
		degConn, err := dA.DialContext(t.Context(), "tcp", tcpPrimary.Addr().String())
		if err != nil {
			t.Fatalf("dA dial under stream config: %v", err)
		}
		_, degErr := io.ReadAll(degConn)
		_ = degConn.Close()
		if !errors.Is(degErr, syscall.ECONNRESET) || time.Since(startA) < 25*time.Millisecond {
			t.Fatalf("dA read err = %v after %v, want ECONNRESET after >=25ms", degErr, time.Since(startA))
		}
		vnet.ClearLinkStreamConfig(tcpPrimary.Addr(), dA.Addr())

		vnet.SetLinkPacketConfig(dA.Addr(), udpSrv.LocalAddr(), wiretest.PacketConfig{
			MinDelay: 30 * time.Millisecond,
			MaxDelay: 30 * time.Millisecond,
		})
		if _, err := uA.Write([]byte("slow-A")); err != nil {
			t.Fatalf("uA write under link packet config: %v", err)
		}
		if _, err := uB.Write([]byte("fast-B")); err != nil {
			t.Fatalf("uB write under link packet config: %v", err)
		}
		synctest.Wait()
		if n, _, ok := udpSrv.TryReadFrom(buf[:]); !ok || string(buf[:n]) != "fast-B" {
			t.Fatalf("immediate udp read = (%q, %v), want fast-B", buf[:n], ok)
		}
		if _, _, ok := udpSrv.TryReadFrom(buf[:]); ok {
			t.Fatal("slow-A arrived before 30ms")
		}
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if n, _, ok := udpSrv.TryReadFrom(buf[:]); !ok || string(buf[:n]) != "slow-A" {
			t.Fatalf("delayed udp read = (%q, %v), want slow-A", buf[:n], ok)
		}

		_ = tcpPrimary.Close()
		_ = tcpSecondary.Close()
		_ = udpSrv.Close()
		wg.Wait()
	})
}

func TestDialerSeededFaultReproducibility(t *testing.T) {
	t.Run("tcp concurrent dialers", func(t *testing.T) {
		run := func(t *testing.T, stagger []time.Duration) []int64 {
			got := make([]int64, len(stagger))
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(7)
				defer vnet.Close()
				vnet.SetStreamConfig(wiretest.StreamConfig{
					DisconnectRate:    1,
					MinDisconnectByte: 1,
					MaxDisconnectByte: 5000,
				})
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				dialers := []*wiretest.Host{
					vnet.NewHost("10.0.0.1"),
					vnet.NewHost("10.0.0.2"),
				}

				var acceptWG sync.WaitGroup
				acceptWG.Go(func() {
					for {
						sc, err := ln.Accept()
						if err != nil {
							return
						}
						idx := 0
						if sc.RemoteAddr().(*net.TCPAddr).IP.String() == "10.0.0.2" {
							idx = 1
						}
						acceptWG.Go(func() {
							defer sc.Close()
							n, _ := io.Copy(io.Discard, sc)
							got[idx] = n
						})
					}
				})

				var clientWG sync.WaitGroup
				for i, d := range dialers {
					clientWG.Go(func() {
						if stagger[i] > 0 {
							time.Sleep(stagger[i])
						}
						c, err := d.DialContext(t.Context(), "tcp", ln.Addr().String())
						if err != nil {
							t.Errorf("dialer %d dial: %v", i, err)
							return
						}
						_, _ = c.Write(make([]byte, 6000))
						_ = c.Close()
					})
				}
				clientWG.Wait()
				synctest.Wait()
				_ = ln.Close()
				acceptWG.Wait()
			})
			return got
		}

		runA := run(t, []time.Duration{0, 10 * time.Millisecond})
		runB := run(t, []time.Duration{10 * time.Millisecond, 0})
		runC := run(t, []time.Duration{0, 0})

		if !slices.Equal(runA, runB) || !slices.Equal(runA, runC) {
			t.Fatalf("TCP seeded cutoffs varied across concurrent schedules: A=%v B=%v C=%v", runA, runB, runC)
		}
		if runA[0] == runA[1] {
			t.Fatalf("both dialers got identical cutoff %d, seed test proves nothing", runA[0])
		}
	})

	t.Run("udp concurrent dialers", func(t *testing.T) {
		run := func(t *testing.T, stagger []time.Duration) []string {
			got := make([]string, len(stagger))
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(7)
				defer vnet.Close()
				vnet.SetPacketConfig(wiretest.PacketConfig{
					MinDelay: time.Millisecond,
					MaxDelay: 20 * time.Millisecond,
					DropRate: 0.2,
					DupRate:  0.1,
					QueueCap: 1024,
				})
				sink := vnet.MustListenPacket("udp", "10.0.1.1:53")
				dialers := []*wiretest.Host{
					vnet.NewHost("10.0.0.1"),
					vnet.NewHost("10.0.0.2"),
				}
				start := time.Now()

				var wg sync.WaitGroup
				for i, d := range dialers {
					wg.Go(func() {
						if stagger[i] > 0 {
							time.Sleep(stagger[i])
						}
						c, err := d.DialContext(t.Context(), "udp", sink.LocalAddr().String())
						if err != nil {
							t.Errorf("dialer %d udp dial: %v", i, err)
							return
						}
						defer c.Close()
						for k := range 20 {
							if _, err := c.Write([]byte{byte(i), byte(k)}); err != nil {
								t.Errorf("dialer %d write %d: %v", i, k, err)
								return
							}
						}
					})
				}

				_ = sink.SetReadDeadline(start.Add(time.Second))
				var buf [2]byte
				for {
					_, _, err := sink.ReadFrom(buf[:])
					if errors.Is(err, os.ErrDeadlineExceeded) {
						break
					}
					if err != nil {
						t.Fatalf("sink ReadFrom: %v", err)
					}
					rel := time.Since(start) - stagger[buf[0]]
					got[buf[0]] += fmt.Sprintf("%d@%v ", buf[1], rel)
				}
				wg.Wait()
			})
			return got
		}

		runA := run(t, []time.Duration{0, 100 * time.Millisecond})
		runB := run(t, []time.Duration{100 * time.Millisecond, 0})
		runC := run(t, []time.Duration{0, 0})

		if !slices.Equal(runA, runB) || !slices.Equal(runA, runC) {
			t.Fatalf("UDP seeded deliveries varied across concurrent schedules:\n A=%v\n B=%v\n C=%v", runA, runB, runC)
		}
		if runA[0] == runA[1] {
			t.Fatalf("both dialers got identical UDP trace %q, seed test proves nothing", runA[0])
		}
	})
}

func TestDialerErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(105)
		defer vnet.Close()

		d4 := vnet.NewHost("10.0.0.1")
		d6 := vnet.NewHost("2001:db8::1")

		ln4 := vnet.MustListen("tcp4", "10.0.1.1:8080")
		ln6 := vnet.MustListen("tcp6", "[2001:db8::10]:8080")
		pc4 := vnet.MustListenPacket("udp4", "10.0.1.1:5353")
		pc6 := vnet.MustListenPacket("udp6", "[2001:db8::10]:5353")

		if _, err := d4.Dial("tcp", ln6.Addr().String()); err == nil {
			t.Fatal("IPv4 dialer dialing IPv6 listener succeeded, want error")
		}
		if _, err := d4.Dial("tcp6", ln6.Addr().String()); err == nil {
			t.Fatal("IPv4 dialer with tcp6 succeeded, want error")
		}
		if _, err := d4.Dial("udp6", pc6.LocalAddr().String()); err == nil {
			t.Fatal("IPv4 dialer with udp6 succeeded, want error")
		}
		if _, err := d6.Dial("tcp", ln4.Addr().String()); err == nil {
			t.Fatal("IPv6 dialer dialing IPv4 listener succeeded, want error")
		}
		if _, err := d6.Dial("tcp4", ln4.Addr().String()); err == nil {
			t.Fatal("IPv6 dialer with tcp4 succeeded, want error")
		}
		if _, err := d6.Dial("udp4", pc4.LocalAddr().String()); err == nil {
			t.Fatal("IPv6 dialer with udp4 succeeded, want error")
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := d4.DialContext(canceledCtx, "tcp", ln4.Addr().String()); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled TCP DialContext err = %v, want context.Canceled", err)
		}
		if _, err := d4.DialContext(canceledCtx, "udp", pc4.LocalAddr().String()); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled UDP DialContext err = %v, want context.Canceled", err)
		}

		ln4.SetConfig(wiretest.StreamConfig{HandshakeDelay: time.Second})
		waitCtx, cancelWait := context.WithCancel(t.Context())
		errCh := make(chan error, 1)
		go func() {
			_, err := d4.DialContext(waitCtx, "tcp", ln4.Addr().String())
			errCh <- err
		}()
		synctest.Wait()
		cancelWait()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-wait canceled TCP DialContext err = %v, want context.Canceled", err)
		}
		ln4.SetConfig(wiretest.StreamConfig{})

		if err := vnet.Close(); err != nil {
			t.Fatalf("Net.Close: %v", err)
		}
		if _, err := d4.Dial("tcp", ln4.Addr().String()); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("TCP Dial after Net.Close err = %v, want net.ErrClosed", err)
		}
		if _, err := d4.DialContext(t.Context(), "udp", pc4.LocalAddr().String()); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("UDP DialContext after Net.Close err = %v, want net.ErrClosed", err)
		}
	})
}

func TestDialerDNSResolution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(106)
		defer vnet.Close()

		dnsUDP := vnet.MustListenPacket("udp", "127.0.0.1:5300")
		var wg sync.WaitGroup
		wg.Go(func() {
			buf := make([]byte, 512)
			for {
				n, from, err := dnsUDP.ReadFrom(buf)
				if err != nil {
					return
				}
				if reply, ok := buildHostDNSReply(buf[:n]); ok {
					_, _ = dnsUDP.WriteTo(reply, from)
				}
			}
		})

		vnet.SetResolver(&net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return vnet.DialContext(ctx, network, "127.0.0.1:5300")
			},
		})

		ln4 := vnet.MustListen("tcp4", "10.0.0.10:8080")
		ln6 := vnet.MustListen("tcp6", "[2001:db8::10]:8080")
		serveDialerTCP(&wg, ln4, func(sc net.Conn) string { return "v4|" + sc.RemoteAddr().String() })
		serveDialerTCP(&wg, ln6, func(sc net.Conn) string { return "v6|" + sc.RemoteAddr().String() })

		d4 := vnet.NewHost("10.0.0.1")
		d6 := vnet.NewHost("2001:db8::1")

		c4, err := d4.DialContext(t.Context(), "tcp", "dual.internal.test.:8080")
		if err != nil {
			t.Fatalf("IPv4 dialer DNS dial: %v", err)
		}
		got4, err := io.ReadAll(c4)
		_ = c4.Close()
		if err != nil || !strings.HasPrefix(string(got4), "v4|10.0.0.1:") {
			t.Fatalf("IPv4 dialer DNS echo = (%q, %v), want prefix v4|10.0.0.1:", got4, err)
		}

		c6, err := d6.DialContext(t.Context(), "tcp", "dual.internal.test.:8080")
		if err != nil {
			t.Fatalf("IPv6 dialer DNS dial: %v", err)
		}
		got6, err := io.ReadAll(c6)
		_ = c6.Close()
		if err != nil || !strings.HasPrefix(string(got6), "v6|[2001:db8::1]:") {
			t.Fatalf("IPv6 dialer DNS echo = (%q, %v), want prefix v6|[2001:db8::1]:", got6, err)
		}

		for _, tc := range []struct {
			name string
			d    *wiretest.Host
			addr string
		}{
			{"IPv4 dialer dialing v6only hostname", d4, "v6only.internal.test.:8080"},
			{"IPv6 dialer dialing v4only hostname", d6, "v4only.internal.test.:8080"},
		} {
			_, err := tc.d.DialContext(t.Context(), "tcp", tc.addr)
			var dnsErr *net.DNSError
			if !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
				t.Fatalf("%s err = %v, want *net.DNSError with IsNotFound", tc.name, err)
			}
		}

		_ = ln4.Close()
		_ = ln6.Close()
		_ = dnsUDP.Close()
		wg.Wait()
	})
}

func TestDialerPanics(t *testing.T) {
	t.Run("nil Net", func(t *testing.T) {
		var nilNet *wiretest.Net
		expectWiretestPanic(t, func() {
			nilNet.NewHost("10.0.0.1")
		})
	})

	vnet := wiretest.NewNet(107)
	defer vnet.Close()

	badHosts := []string{
		"",
		"localhost",
		"not-an-ip",
		"10.0.0.1:0",
		"10.0.0.1:8080",
		"[2001:db8::1]:0",
		"0.0.0.0",
		"::",
		"::ffff:0.0.0.0",
		"::%eth0",
	}
	for _, host := range badHosts {
		t.Run(fmt.Sprintf("host=%q", host), func(t *testing.T) {
			expectWiretestPanic(t, func() {
				vnet.NewHost(host)
			})
		})
	}

	t.Run("nil Dialer WithTimeout", func(t *testing.T) {
		var nilDialer *wiretest.Host
		expectWiretestPanic(t, func() {
			nilDialer.WithTimeout(time.Second)
		})
	})

	d := vnet.NewHost("10.0.0.1")
	for _, neg := range []time.Duration{-1, -time.Millisecond, -time.Second} {
		t.Run(fmt.Sprintf("WithTimeout(%v)", neg), func(t *testing.T) {
			expectWiretestPanic(t, func() {
				d.WithTimeout(neg)
			})
		})
	}

	t.Run("nil Context DialContext", func(t *testing.T) {
		var nilCtx context.Context
		expectWiretestPanic(t, func() {
			_, _ = d.DialContext(nilCtx, "tcp", "10.0.1.1:8080")
		})
		expectWiretestPanic(t, func() {
			_, _ = d.WithTimeout(time.Second).DialContext(nilCtx, "tcp", "10.0.1.1:8080")
		})
	})
}

func assertDialTimeoutErr(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("err = %v (%T), want net.Error with Timeout() == true", err, err)
	}
}

func TestDialerWithTimeoutImmutability(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(108)
		defer vnet.Close()

		base := vnet.NewHost("10.0.0.1")
		if got := base.Timeout(); got != 0 {
			t.Fatalf("default Timeout() = %v, want 0", got)
		}

		fast := base.WithTimeout(30 * time.Millisecond)
		slow := fast.WithTimeout(150 * time.Millisecond)
		cleared := fast.WithTimeout(0)

		if base.Timeout() != 0 {
			t.Fatalf("base.Timeout() mutated to %v, want 0", base.Timeout())
		}
		if fast.Timeout() != 30*time.Millisecond {
			t.Fatalf("fast.Timeout() = %v, want 30ms", fast.Timeout())
		}
		if slow.Timeout() != 150*time.Millisecond {
			t.Fatalf("slow.Timeout() = %v, want 150ms", slow.Timeout())
		}
		if cleared.Timeout() != 0 {
			t.Fatalf("cleared.Timeout() = %v, want 0", cleared.Timeout())
		}
		if fast.Addr().String() != "10.0.0.1" || cleared.Addr().String() != "10.0.0.1" {
			t.Fatalf("derived Addr() = (%v, %v), want 10.0.0.1", fast.Addr(), cleared.Addr())
		}

		ln := vnet.MustListen("tcp", "10.0.1.1:8080")
		var wg sync.WaitGroup
		serveDialerTCP(&wg, ln, func(net.Conn) string { return "ok" })

		// WithTimeout(0) clears the timeout so Dial waits past fast's 30ms until heal.
		vnet.Isolate(cleared.Addr())
		time.AfterFunc(80*time.Millisecond, func() { vnet.Rejoin(cleared.Addr()) })

		start := time.Now()
		c, err := cleared.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("cleared.Dial after heal: %v", err)
		}
		if got := time.Since(start); got != 80*time.Millisecond {
			t.Fatalf("cleared.Dial elapsed = %v, want 80ms", got)
		}
		body, err := io.ReadAll(c)
		_ = c.Close()
		if err != nil || string(body) != "ok" {
			t.Fatalf("cleared conn read = (%q, %v), want ok", body, err)
		}

		_ = ln.Close()
		wg.Wait()
	})
}

func TestDialerTimeoutPartitionedAndHeld(t *testing.T) {
	cases := []struct {
		name      string
		apply     func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener)
		clear     func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener)
		wantStats wiretest.StreamStats
	}{
		{
			name: "partitioned",
			apply: func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener) {
				vnet.SetPartition(d.Addr(), ln.Addr(), true)
			},
			clear: func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener) {
				vnet.SetPartition(d.Addr(), ln.Addr(), false)
			},
			wantStats: wiretest.StreamStats{Partitioned: 1},
		},
		{
			name: "isolated",
			apply: func(vnet *wiretest.Net, d *wiretest.Host, _ *wiretest.StreamListener) {
				vnet.Isolate(d.Addr())
			},
			clear: func(vnet *wiretest.Net, d *wiretest.Host, _ *wiretest.StreamListener) {
				vnet.Rejoin(d.Addr())
			},
			wantStats: wiretest.StreamStats{Partitioned: 1},
		},
		{
			name: "held",
			apply: func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener) {
				vnet.Hold(d.Addr(), ln.Addr())
			},
			clear: func(vnet *wiretest.Net, d *wiretest.Host, ln *wiretest.StreamListener) {
				vnet.Release(d.Addr(), ln.Addr())
			},
			wantStats: wiretest.StreamStats{Held: 1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/expires", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(109)
				defer vnet.Close()

				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				var wg sync.WaitGroup
				serveDialerTCP(&wg, ln, func(net.Conn) string { return "never" })

				d := vnet.NewHost("10.0.0.1").WithTimeout(50 * time.Millisecond)
				tc.apply(vnet, d, ln)

				start := time.Now()
				_, err := d.Dial("tcp", ln.Addr().String())
				assertDialTimeoutErr(t, err)
				if got := time.Since(start); got != 50*time.Millisecond {
					t.Fatalf("Dial elapsed = %v, want 50ms", got)
				}
				if got := vnet.StreamStats(); got != tc.wantStats {
					t.Fatalf("Net.StreamStats = %+v, want %+v", got, tc.wantStats)
				}
				if got := ln.Stats(); got != tc.wantStats {
					t.Fatalf("StreamListener.Stats = %+v, want %+v", got, tc.wantStats)
				}

				_ = ln.Close()
				wg.Wait()
			})
		})

		t.Run(tc.name+"/clears before timeout and conn survives past timeout", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(110)
				defer vnet.Close()

				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				var wg sync.WaitGroup
				wg.Go(func() {
					sc, err := ln.Accept()
					if err != nil {
						return
					}
					defer sc.Close()
					var buf [16]byte
					n, err := sc.Read(buf[:])
					if err == nil {
						_, _ = sc.Write(buf[:n])
					}
				})

				d := vnet.NewHost("10.0.0.1").WithTimeout(50 * time.Millisecond)
				tc.apply(vnet, d, ln)
				time.AfterFunc(20*time.Millisecond, func() { tc.clear(vnet, d, ln) })

				start := time.Now()
				c, err := d.Dial("tcp", ln.Addr().String())
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				defer c.Close()
				if got := time.Since(start); got != 20*time.Millisecond {
					t.Fatalf("Dial elapsed = %v, want 20ms", got)
				}

				// Advance well past the 50ms dial timeout; the established conn must stay alive.
				time.Sleep(100 * time.Millisecond)
				if _, err := io.WriteString(c, "after-timeout"); err != nil {
					t.Fatalf("Write after dial timeout: %v", err)
				}
				var buf [32]byte
				n, err := c.Read(buf[:])
				if err != nil || string(buf[:n]) != "after-timeout" {
					t.Fatalf("Read after dial timeout = (%q, %v), want after-timeout", buf[:n], err)
				}

				_ = ln.Close()
				wg.Wait()
			})
		})
	}
}

func TestDialerTimeoutRefusedUnacceptedAndClosed(t *testing.T) {
	t.Run("no listener refuses immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(111)
			defer vnet.Close()

			d := vnet.NewHost("10.0.0.1").WithTimeout(50 * time.Millisecond)
			start := time.Now()
			_, err := d.Dial("tcp", "10.0.1.1:8080")
			if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("err = %v, want ECONNREFUSED", err)
			}
			if got := time.Since(start); got != 0 {
				t.Fatalf("elapsed = %v, want 0", got)
			}
		})
	})

	t.Run("RefuseDials refuses immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(112)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			vnet.RefuseDials(ln.Addr())

			d := vnet.NewHost("10.0.0.1").WithTimeout(50 * time.Millisecond)
			start := time.Now()
			_, err := d.Dial("tcp", ln.Addr().String())
			if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatalf("err = %v, want ECONNREFUSED", err)
			}
			if got := time.Since(start); got != 0 {
				t.Fatalf("elapsed = %v, want 0", got)
			}
		})
	})

	t.Run("unaccepted listener accepts into backlog up to default capacity", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(113)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(45 * time.Millisecond)

			start := time.Now()
			c, err := d.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial into unaccepted backlog err = %v, want nil", err)
			}
			_ = c.Close()
			if got := time.Since(start); got != 0 {
				t.Fatalf("elapsed = %v, want 0", got)
			}
			if got := vnet.StreamStats(); got.Partitioned != 0 || got.Held != 0 || got.Dialed != 1 || got.Accepted != 0 {
				t.Fatalf("StreamStats = %+v, want Dialed=1 Accepted=0 Partitioned=0 Held=0", got)
			}
		})
	})

	t.Run("Net.Close wakes blocked dial before timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(114)
			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(100 * time.Millisecond)
			vnet.Isolate(d.Addr())
			time.AfterFunc(20*time.Millisecond, func() { _ = vnet.Close() })

			start := time.Now()
			_, err := d.Dial("tcp", ln.Addr().String())
			if !errors.Is(err, net.ErrClosed) {
				t.Fatalf("err = %v, want net.ErrClosed", err)
			}
			if got := time.Since(start); got != 20*time.Millisecond {
				t.Fatalf("elapsed = %v, want 20ms", got)
			}
		})
	})
}

func TestDialerTimeoutHandshakeDelay(t *testing.T) {
	t.Run("exceeds timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(115)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 100 * time.Millisecond})
			var wg sync.WaitGroup
			serveDialerTCP(&wg, ln, func(net.Conn) string { return "late" })

			d := vnet.NewHost("10.0.0.1").WithTimeout(35 * time.Millisecond)
			start := time.Now()
			_, err := d.Dial("tcp", ln.Addr().String())
			assertDialTimeoutErr(t, err)
			if got := time.Since(start); got != 35*time.Millisecond {
				t.Fatalf("elapsed = %v, want 35ms", got)
			}
			if got := vnet.StreamStats(); got != (wiretest.StreamStats{}) {
				t.Fatalf("StreamStats = %+v, want zero", got)
			}

			_ = ln.Close()
			wg.Wait()
		})
	})

	t.Run("completes within timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(116)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			ln.SetConfig(wiretest.StreamConfig{HandshakeDelay: 25 * time.Millisecond})
			var wg sync.WaitGroup
			serveDialerTCP(&wg, ln, func(net.Conn) string { return "handshake-ok" })

			d := vnet.NewHost("10.0.0.1").WithTimeout(100 * time.Millisecond)
			start := time.Now()
			c, err := d.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			if got := time.Since(start); got != 25*time.Millisecond {
				t.Fatalf("elapsed = %v, want 25ms", got)
			}
			body, err := io.ReadAll(c)
			_ = c.Close()
			if err != nil || string(body) != "handshake-ok" {
				t.Fatalf("read = (%q, %v), want handshake-ok", body, err)
			}

			_ = ln.Close()
			wg.Wait()
		})
	})
}

func TestDialerTimeoutDialContextPrecedence(t *testing.T) {
	t.Run("earlier ctx deadline wins", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(117)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(100 * time.Millisecond)
			vnet.Isolate(d.Addr())

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := d.DialContext(ctx, "tcp", ln.Addr().String())
			assertDialTimeoutErr(t, err)
			if got := time.Since(start); got != 20*time.Millisecond {
				t.Fatalf("elapsed = %v, want 20ms", got)
			}
		})
	})

	t.Run("earlier dialer timeout wins over later ctx deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(118)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(30 * time.Millisecond)
			vnet.Isolate(d.Addr())

			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := d.DialContext(ctx, "tcp", ln.Addr().String())
			assertDialTimeoutErr(t, err)
			if got := time.Since(start); got != 30*time.Millisecond {
				t.Fatalf("elapsed = %v, want 30ms", got)
			}
		})
	})

	t.Run("ctx cancellation before dialer timeout returns Canceled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(119)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(100 * time.Millisecond)
			vnet.Isolate(d.Addr())

			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(15*time.Millisecond, cancel)
			start := time.Now()
			_, err := d.DialContext(ctx, "tcp", ln.Addr().String())
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
			if got := time.Since(start); got != 15*time.Millisecond {
				t.Fatalf("elapsed = %v, want 15ms", got)
			}
			if got := vnet.StreamStats(); got.Partitioned != 0 || got.Held != 0 {
				t.Fatalf("StreamStats = %+v, want Partitioned=0 Held=0 on cancel", got)
			}
		})
	})

	t.Run("pre-canceled and pre-expired ctx fail immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(120)
			defer vnet.Close()

			ln := vnet.MustListen("tcp", "10.0.1.1:8080")
			d := vnet.NewHost("10.0.0.1").WithTimeout(100 * time.Millisecond)

			canceledCtx, cancel := context.WithCancel(t.Context())
			cancel()
			start := time.Now()
			_, err := d.DialContext(canceledCtx, "tcp", ln.Addr().String())
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("pre-canceled err = %v, want context.Canceled", err)
			}
			if got := time.Since(start); got != 0 {
				t.Fatalf("pre-canceled elapsed = %v, want 0", got)
			}

			expiredCtx, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancelExpired()
			start = time.Now()
			_, err = d.DialContext(expiredCtx, "tcp", ln.Addr().String())
			assertDialTimeoutErr(t, err)
			if got := time.Since(start); got != 0 {
				t.Fatalf("pre-expired elapsed = %v, want 0", got)
			}
		})
	})
}

func TestDialerTimeoutDNSAndUDP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(121)
		defer vnet.Close()

		// Partitioned DNS server: Dial with timeout bounds DNS lookup instead of hanging.
		dnsUDP := vnet.MustListenPacket("udp", "127.0.0.1:5300")
		vnet.SetResolver(&net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return vnet.DialContext(ctx, network, dnsUDP.LocalAddr().String())
			},
		})
		vnet.Isolate(dnsUDP.LocalAddr())

		d := vnet.NewHost("10.0.0.1").WithTimeout(40 * time.Millisecond)
		start := time.Now()
		_, err := d.Dial("tcp", "dual.internal.test.:8080")
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("DNS timeout err = %v, want timeout net.Error", err)
		}
		if got := time.Since(start); got != 40*time.Millisecond {
			t.Fatalf("DNS timeout elapsed = %v, want 40ms", got)
		}

		// UDP Dial succeeds immediately and survives past the dial timeout.
		udpSrv := vnet.MustListenPacket("udp", "10.0.1.1:5353")
		uc, err := d.Dial("udp", udpSrv.LocalAddr().String())
		if err != nil {
			t.Fatalf("UDP Dial: %v", err)
		}
		defer uc.Close()
		time.Sleep(100 * time.Millisecond)
		if _, err := uc.Write([]byte("udp-alive")); err != nil {
			t.Fatalf("UDP Write after dial timeout: %v", err)
		}
		var buf [32]byte
		n, _, err := udpSrv.ReadFrom(buf[:])
		if err != nil || string(buf[:n]) != "udp-alive" {
			t.Fatalf("UDP ReadFrom = (%q, %v), want udp-alive", buf[:n], err)
		}
	})
}

func TestDialerTimeoutConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(122)
		defer vnet.Close()

		openLn := vnet.MustListen("tcp", "10.0.1.1:8080")
		partLn := vnet.MustListen("tcp", "10.0.1.2:8080")
		heldLn := vnet.MustListen("tcp", "10.0.1.3:8080")
		slowLn := vnet.MustListen("tcp", "10.0.1.4:8080")
		slowLn.SetConfig(wiretest.StreamConfig{HandshakeDelay: 45 * time.Millisecond})

		var srvWG sync.WaitGroup
		serveDialerTCP(&srvWG, openLn, func(net.Conn) string { return "open" })
		serveDialerTCP(&srvWG, partLn, func(net.Conn) string { return "part" })
		serveDialerTCP(&srvWG, heldLn, func(net.Conn) string { return "held" })
		serveDialerTCP(&srvWG, slowLn, func(net.Conn) string { return "slow" })

		base := vnet.NewHost("10.0.0.1")
		vnet.SetPartition(base.Addr(), partLn.Addr(), true)
		vnet.Hold(base.Addr(), heldLn.Addr())

		const workers = 6
		var wg sync.WaitGroup
		for i := range workers {
			timeout := time.Duration(20+i*10) * time.Millisecond

			// Concurrent derivations and dials to open listener succeed immediately.
			wg.Go(func() {
				d := base.WithTimeout(timeout)
				c, err := d.Dial("tcp", openLn.Addr().String())
				if err != nil {
					t.Errorf("open dial %d: %v", i, err)
					return
				}
				body, err := io.ReadAll(c)
				_ = c.Close()
				if err != nil || string(body) != "open" {
					t.Errorf("open read %d = (%q, %v), want open", i, body, err)
				}
			})

			// Concurrent dials to partitioned listener expire at each worker's own timeout.
			wg.Go(func() {
				d := base.WithTimeout(timeout)
				start := time.Now()
				_, err := d.Dial("tcp", partLn.Addr().String())
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("part dial %d err = %v, want DeadlineExceeded", i, err)
					return
				}
				if got := time.Since(start); got != timeout {
					t.Errorf("part dial %d elapsed = %v, want %v", i, got, timeout)
				}
			})

			// Concurrent dials to held listener expire at each worker's own timeout.
			wg.Go(func() {
				d := base.WithTimeout(timeout)
				start := time.Now()
				_, err := d.DialContext(t.Context(), "tcp", heldLn.Addr().String())
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("held dial %d err = %v, want DeadlineExceeded", i, err)
					return
				}
				if got := time.Since(start); got != timeout {
					t.Errorf("held dial %d elapsed = %v, want %v", i, got, timeout)
				}
			})

			// Concurrent dials to handshake-delayed listener: timeout < 45ms expires, > 45ms succeeds.
			wg.Go(func() {
				d := base.WithTimeout(timeout)
				start := time.Now()
				c, err := d.Dial("tcp", slowLn.Addr().String())
				if timeout < 45*time.Millisecond {
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("slow dial %d (%v) err = %v, want DeadlineExceeded", i, timeout, err)
						return
					}
					if got := time.Since(start); got != timeout {
						t.Errorf("slow dial %d (%v) elapsed = %v, want %v", i, timeout, got, timeout)
					}
					return
				}
				if err != nil {
					t.Errorf("slow dial %d (%v) unexpected err: %v", i, timeout, err)
					return
				}
				if got := time.Since(start); got != 45*time.Millisecond {
					t.Errorf("slow dial %d (%v) elapsed = %v, want 45ms", i, timeout, got)
				}
				body, err := io.ReadAll(c)
				_ = c.Close()
				if err != nil || string(body) != "slow" {
					t.Errorf("slow read %d = (%q, %v), want slow", i, body, err)
				}
			})
		}

		wg.Wait()

		want := wiretest.StreamStats{
			Dialed:      workers + 3,
			Accepted:    workers + 3,
			Partitioned: workers,
			Held:        workers,
		}
		if got := vnet.StreamStats(); got != want {
			t.Fatalf("StreamStats = %+v, want %+v", got, want)
		}

		_ = openLn.Close()
		_ = partLn.Close()
		_ = heldLn.Close()
		_ = slowLn.Close()
		srvWG.Wait()
	})
}

func TestDialerTimeoutRealTime(t *testing.T) {
	vnet := wiretest.NewNet(123)
	defer vnet.Close()

	ln := vnet.MustListen("tcp", "10.0.1.1:8080")
	slowLn := vnet.MustListen("tcp", "10.0.1.2:8080")
	slowLn.SetConfig(wiretest.StreamConfig{HandshakeDelay: 5 * time.Second})

	var wg sync.WaitGroup
	serveDialerTCP(&wg, ln, func(net.Conn) string { return "real-ok" })
	serveDialerTCP(&wg, slowLn, func(net.Conn) string { return "real-slow" })

	const timeout = 30 * time.Millisecond
	d := vnet.NewHost("10.0.0.1").WithTimeout(timeout)

	// Partitioned dial times out in real time.
	vnet.SetPartition(d.Addr(), ln.Addr(), true)
	start := time.Now()
	_, err := d.Dial("tcp", ln.Addr().String())
	elapsed := time.Since(start)
	assertDialTimeoutErr(t, err)
	if elapsed < timeout || elapsed > 5*time.Second {
		t.Fatalf("partitioned real-time Dial elapsed = %v, want in [%v, 5s]", elapsed, timeout)
	}
	vnet.SetPartition(d.Addr(), ln.Addr(), false)

	// Held dial times out in real time.
	vnet.Hold(d.Addr(), ln.Addr())
	start = time.Now()
	_, err = d.Dial("tcp", ln.Addr().String())
	elapsed = time.Since(start)
	assertDialTimeoutErr(t, err)
	if elapsed < timeout || elapsed > 5*time.Second {
		t.Fatalf("held real-time Dial elapsed = %v, want in [%v, 5s]", elapsed, timeout)
	}
	vnet.Release(d.Addr(), ln.Addr())

	// HandshakeDelay exceeding timeout times out in real time.
	start = time.Now()
	_, err = d.Dial("tcp", slowLn.Addr().String())
	elapsed = time.Since(start)
	assertDialTimeoutErr(t, err)
	if elapsed < timeout || elapsed > 5*time.Second {
		t.Fatalf("handshake-delayed real-time Dial elapsed = %v, want in [%v, 5s]", elapsed, timeout)
	}

	// Open dial succeeds and stays usable past the dial timeout.
	c, err := d.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("real-time open Dial: %v", err)
	}
	time.Sleep(timeout + 10*time.Millisecond)
	body, err := io.ReadAll(c)
	_ = c.Close()
	if err != nil || string(body) != "real-ok" {
		t.Fatalf("real-time read after timeout = (%q, %v), want real-ok", body, err)
	}

	_ = ln.Close()
	_ = slowLn.Close()
	wg.Wait()
}
