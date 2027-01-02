package valkey_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/valkey-io/valkey-go"
)

func readCmd(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) == 0 || line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, io.ErrUnexpectedEOF
	}
	args := make([]string, n)
	for i := range n {
		h, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimPrefix(strings.TrimRight(h, "\r\n"), "$"))
		if err != nil || sz < 0 {
			return nil, io.ErrUnexpectedEOF
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:sz])
	}
	return args, nil
}

func startServer(x *explore.T, ln net.Listener, handler func(args []string) []byte) {
	x.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					args, err := readCmd(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					if _, err := conn.Write(handler(args)); err != nil {
						return
					}
				}
			}(c)
		}
	}()
}

// valkey-io/valkey-go StandaloneOption.EnableRedirect GoDoc (valkey.go:384-387):
// "EnableRedirect enables the CLIENT CAPA redirect feature for Valkey 8+
// When enabled, the client will send CLIENT CAPA redirect during connection
// initialization and handle REDIRECT responses from the server."
// CommandClient.DoMulti GoDoc (valkey.go:516-518):
// "DoMulti takes multiple valkey commands and sends them together, reducing RTT
// from the user code."
//
// In standalone.go:178-187 (v1.0.81), when any single command in a DoMulti
// pipeline returns -REDIRECT, handleRedirect runs and jumps to retry:,
// resending the entire multi slice instead of only the redirected commands.
// An earlier non-idempotent INCR that already committed is silently executed
// twice, even with DisableRetry: true.
//
// Pinned plan: standalone:redir:s1@1=fail-before
func TestValkeyStandaloneDoMultiRedirectDoubleIncr(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in valkey-io/valkey-go v1.0.81 (https://github.com/valkey-io/valkey-go/issues/291): StandaloneOption.EnableRedirect DoMulti retries the entire pipeline on -REDIRECT, double-executing committed INCR even with DisableRetry")
	}

	const hello3 = "%3\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n$7\r\nversion\r\n$5\r\n8.0.0\r\n$5\r\nproto\r\n:3\r\n"

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "standalone:redir:s1", At: 1, Action: "fail-before"}), func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		ln1 := vnet.MustListen("tcp", "10.0.1.1:6379")
		ln2 := vnet.MustListen("tcp", "10.0.1.2:6379")

		var incrCount atomic.Int64
		var redirected atomic.Bool

		makeHandler := func(name string) func([]string) []byte {
			return func(args []string) []byte {
				switch strings.ToUpper(args[0]) {
				case "HELLO":
					return []byte(hello3)
				case "CLIENT", "PING":
					return []byte("+OK\r\n")
				case "INCR":
					if name == "s1" && redirected.Load() && x.Op("standalone:redir:s1") != explore.OpFailBefore {
						return []byte("-REDIRECT " + ln2.Addr().String() + "\r\n")
					}
					n := incrCount.Add(1)
					return []byte(":" + strconv.FormatInt(n, 10) + "\r\n")
				case "GET":
					if name == "s1" && redirected.Load() && x.Op("standalone:redir:s1") != explore.OpFailBefore {
						return []byte("-REDIRECT " + ln2.Addr().String() + "\r\n")
					}
					return []byte("$2\r\nok\r\n")
				}
				return []byte("+OK\r\n")
			}
		}

		startServer(x, ln1, makeHandler("s1"))
		startServer(x, ln2, makeHandler("s2"))

		cliHost := vnet.NewHost("10.0.0.10")
		cli, err := valkey.NewClient(valkey.ClientOption{
			InitAddress:       []string{ln1.Addr().String()},
			DisableCache:      true,
			DisableRetry:      true,
			PipelineMultiplex: -1,
			Standalone:        valkey.StandaloneOption{EnableRedirect: true},
			DialCtxFn: func(ctx context.Context, addr string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
				return cliHost.DialContext(ctx, "tcp", addr)
			},
		})
		if err != nil {
			x.Fatalf("NewClient: %v", err)
		}
		x.Cleanup(cli.Close)

		redirected.Store(true)
		ctx, cancel := context.WithTimeout(x.Context(), 2*time.Second)
		defer cancel()
		_ = cli.DoMulti(ctx,
			cli.B().Incr().Key("cnt").Build(),
			cli.B().Get().Key("k").Build(),
		)

		if got := incrCount.Load(); got != 1 {
			x.Errorf("non-idempotent INCR executed %d times (want 1)", got)
		}
		time.Sleep(6 * time.Second) // let redirectToPrimary's 5s oldPrimary.Close() finish
	})
}

// valkey-io/valkey-go NewClient (valkey.go:612-622) calls client.Close() and
// returns (nil, err) when cluster topology refresh fails during startup,
// leaving the caller with no Client handle to close.
//
// In cluster.go:129-144 (v1.0.81), clusterClient.init() launches one Dial
// goroutine per InitAddress and returns nil as soon as the first succeeds. A
// slower InitAddress goroutine that finishes dialing after client.Close()
// never checks atomic.LoadUint32(&c.stop) != 0 under c.mu.Lock() and installs
// its live connection into c.conns[addr], leaking the TCP connection and its
// 1s background PING timer permanently.
//
// Pinned plan: cluster:init:B:slow@1=fail-before
func TestValkeyClusterInitLeakOnFailedNewClient(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in valkey-io/valkey-go v1.0.81 (https://github.com/valkey-io/valkey-go/issues/292): clusterClient.init() leaks live TCP connections and 1s PING timers when NewClient fails and returns (nil, err)")
	}

	const hello3 = "%3\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n$7\r\nversion\r\n$5\r\n7.2.0\r\n$5\r\nproto\r\n:3\r\n"

	explore.Replay(t, explore.MustPlan(explore.Step{Site: "cluster:init:B:slow", At: 1, Action: "fail-before"}), func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		x.Cleanup(func() { _ = vnet.Close() })

		lnA := vnet.MustListen("tcp", "10.0.1.1:6379")
		lnB := vnet.MustListen("tcp", "10.0.2.1:6379")

		var newClientDone atomic.Bool
		var pingsAfter atomic.Int64

		makeHandler := func(name string) func([]string) []byte {
			return func(args []string) []byte {
				switch strings.ToUpper(args[0]) {
				case "HELLO":
					if name == "B" && x.Op("cluster:init:B:slow") == explore.OpFailBefore {
						time.Sleep(100 * time.Millisecond)
					}
					return []byte(hello3)
				case "CLIENT", "READONLY":
					return []byte("+OK\r\n")
				case "PING":
					if name == "B" && newClientDone.Load() {
						pingsAfter.Add(1)
					}
					return []byte("+PONG\r\n")
				case "CLUSTER":
					return []byte("-CLUSTERDOWN Hash slot not served\r\n")
				}
				return []byte("+OK\r\n")
			}
		}

		startServer(x, lnA, makeHandler("A"))
		startServer(x, lnB, makeHandler("B"))

		cliHost := vnet.NewHost("10.0.0.10")
		cli, err := valkey.NewClient(valkey.ClientOption{
			InitAddress:  []string{lnA.Addr().String(), lnB.Addr().String()},
			DisableCache: true,
			DialCtxFn: func(ctx context.Context, addr string, _ *net.Dialer, _ *tls.Config) (net.Conn, error) {
				return cliHost.DialContext(ctx, "tcp", addr)
			},
		})
		newClientDone.Store(true)
		if cli != nil {
			cli.Close()
			x.Fatalf("expected NewClient to fail, got non-nil client")
		}
		if err == nil {
			x.Fatalf("expected error from NewClient")
		}

		// Wait past the slow init dial and any pipe.Close() shutdown PING.
		time.Sleep(500 * time.Millisecond)
		pingsAfter.Store(0)

		time.Sleep(5 * time.Second)
		if got := pingsAfter.Load(); got > 0 {
			x.Errorf("leaked live connection to B after NewClient returned (nil, %v): %d PINGs sent over 5s", err, got)
		}
	})
}
