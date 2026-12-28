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

	"github.com/amikai/testkit/wiretest"
)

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

				d := vnet.Dialer(tc.host)
				wantIP := net.ParseIP(tc.host)

				ln := vnet.MustListen(tc.tcpNet, tc.tcpListen)
				var wg sync.WaitGroup
				wg.Go(func() {
					for {
						sc, err := ln.Accept()
						if err != nil {
							return
						}
						wg.Go(func() {
							defer sc.Close()
							_, _ = io.WriteString(sc, sc.RemoteAddr().String())
						})
					}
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

		d4 := vnet.Dialer("::ffff:10.0.0.1")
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

		d6 := vnet.Dialer("fe80::1%eth0")
		addr6 := d6.Addr().(*net.IPAddr)
		if addr6.Zone != "" || addr6.String() != "fe80::1" {
			t.Fatalf("zone-stripped Addr() = %#v (%q), want fe80::1 with empty zone", addr6, addr6.String())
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
			t.Fatalf("zone-stripped IPv6 DialContext: %v", err)
		}
		la6 := c6.LocalAddr().(*net.TCPAddr)
		if la6.Zone != "" || la6.IP.String() != "fe80::1" {
			t.Fatalf("zone-stripped TCP LocalAddr = %v, want fe80::1 without zone", la6)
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
			d := vnet.Dialer(tc.host)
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

		dA := vnet.Dialer("10.0.0.1")
		dB := vnet.Dialer("10.0.0.2")

		tcpPrimary := vnet.MustListen("tcp", "10.0.1.1:8080")
		tcpSecondary := vnet.MustListen("tcp", "10.0.1.2:8080")
		udpSrv := vnet.MustListenPacket("udp", "10.0.1.1:5353")

		var wg sync.WaitGroup
		serveTCP := func(ln *wiretest.StreamListener, body string) {
			wg.Go(func() {
				for {
					sc, err := ln.Accept()
					if err != nil {
						return
					}
					wg.Go(func() {
						defer sc.Close()
						_, _ = io.WriteString(sc, body)
					})
				}
			})
		}
		serveTCP(tcpPrimary, "primary-payload")
		serveTCP(tcpSecondary, "secondary-payload")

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

		vnet.SetLinkStreamConfig(dA.Addr(), tcpPrimary.Addr(), wiretest.StreamConfig{
			MinDelay:          25 * time.Millisecond,
			MaxDelay:          25 * time.Millisecond,
			DisconnectRate:    1.0,
			MinDisconnectByte: 4,
			MaxDisconnectByte: 4,
			ResetRate:         1.0,
			Direction:         wiretest.DirOutbound,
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
		vnet.ClearLinkStreamConfig(dA.Addr(), tcpPrimary.Addr())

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
					Direction:         wiretest.DirInbound,
				})
				ln := vnet.MustListen("tcp", "10.0.1.1:8080")
				dialers := []*wiretest.Dialer{
					vnet.Dialer("10.0.0.1"),
					vnet.Dialer("10.0.0.2"),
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
				dialers := []*wiretest.Dialer{
					vnet.Dialer("10.0.0.1"),
					vnet.Dialer("10.0.0.2"),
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

		d4 := vnet.Dialer("10.0.0.1")
		d6 := vnet.Dialer("2001:db8::1")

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

		serveIdent := func(ln *wiretest.StreamListener, tag string) {
			wg.Go(func() {
				for {
					sc, err := ln.Accept()
					if err != nil {
						return
					}
					wg.Go(func() {
						defer sc.Close()
						_, _ = io.WriteString(sc, tag+"|"+sc.RemoteAddr().String())
					})
				}
			})
		}
		ln4 := vnet.MustListen("tcp4", "10.0.0.10:8080")
		ln6 := vnet.MustListen("tcp6", "[2001:db8::10]:8080")
		serveIdent(ln4, "v4")
		serveIdent(ln6, "v6")

		d4 := vnet.Dialer("10.0.0.1")
		d6 := vnet.Dialer("2001:db8::1")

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

		if _, err := d4.DialContext(t.Context(), "tcp", "v6only.internal.test.:8080"); err == nil {
			t.Fatal("IPv4 dialer dialing v6only hostname succeeded, want error")
		}
		if _, err := d6.DialContext(t.Context(), "tcp", "v4only.internal.test.:8080"); err == nil {
			t.Fatal("IPv6 dialer dialing v4only hostname succeeded, want error")
		}

		_ = ln4.Close()
		_ = ln6.Close()
		_ = dnsUDP.Close()
		wg.Wait()
	})
}

func TestDialerPanics(t *testing.T) {
	assertWiretestPanic := func(t *testing.T, fn func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("expected panic, got none")
			}
			msg := fmt.Sprint(r)
			if !strings.HasPrefix(msg, "wiretest: ") {
				t.Fatalf("panic message = %q, want wiretest: prefix", msg)
			}
		}()
		fn()
	}

	t.Run("nil Net", func(t *testing.T) {
		var nilNet *wiretest.Net
		assertWiretestPanic(t, func() {
			nilNet.Dialer("10.0.0.1")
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
			assertWiretestPanic(t, func() {
				vnet.Dialer(host)
			})
		})
	}
}
