package explore_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

func Example_networkFaults() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		retried := x.Goal("retried-after-packet-fault")

		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()))

		go func() {
			var req [16]byte
			for {
				n, from, err := srv.ReadFrom(req[:])
				if err != nil {
					return
				}
				_, _ = srv.WriteTo(req[:n], from)
			}
		}()

		cliHost := vnet.NewHost("10.0.0.2")
		var got string
		for attempt := range 4 {
			conn, err := cliHost.Dial("udp", "10.0.0.1:9000")
			if err != nil {
				x.Fatal(err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			_, _ = conn.Write([]byte("ping"))
			var resp [16]byte
			n, err := conn.Read(resp[:])
			_ = conn.Close()
			if err == nil && string(resp[:n]) == "ping" {
				got = "ping"
				retried.ReachIf(attempt > 0)
				break
			}
		}
		if got != "ping" {
			x.Fatalf("got %q, want ping", got)
		}
	})

	fmt.Println("fault plans > 0:", rep.FaultPlans > 0, "retried:", rep.Sometimes["retried-after-packet-fault"].TrueCount > 0)
	// Output:
	// fault plans > 0: true retried: true
}

func Example_operationAndReplay() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	scenario := func(x *explore.T) {
		recovered := x.Goal("recovered")
		commits := 0
		seenTx := false
		acknowledged := false
		for range 3 {
			switch x.RunOp("op:write", func() {
				if !seenTx {
					seenTx = true
					commits++
				}
			}) {
			case explore.OpPass:
				acknowledged = true
			case explore.OpFailBefore, explore.OpFailAfter:
				recovered.Reach()
			}
			if acknowledged {
				break
			}
		}
		if !acknowledged || commits != 1 {
			x.Fatalf("acknowledged=%v commits=%d", acknowledged, commits)
		}
	}

	full := explore.Run(&t, scenario)
	replayed := explore.Replay(&t, explore.MustPlan(
		explore.OpStep("op:write", 1, explore.OpFailAfter),
		explore.OpStep("op:write", 2, explore.OpFailBefore),
	), scenario)
	fmt.Printf("explored=%d replayed=%d\n", full.Runs, replayed.Runs)
	// Output:
	// explored=7 replayed=1
}

func ExampleRun() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		recovered := x.Goal("recovered-from-fault")

		written := false
		acknowledged := false
		for range 3 {
			switch x.RunOp("op:write", func() { written = true }) {
			case explore.OpPass:
				acknowledged = true
			case explore.OpFailBefore, explore.OpFailAfter:
				recovered.Reach()
			}
			if acknowledged {
				break
			}
		}
		if !written || !acknowledged {
			x.Fatal("write did not converge")
		}
	})

	fmt.Printf("runs=%d replay=%v recovered=%v\n",
		rep.Runs,
		rep.Replay,
		rep.Sometimes["recovered-from-fault"].TrueCount > 0,
	)
	// Output:
	// runs=7 replay=false recovered=true
}

func ExampleReplay() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	plan := explore.MustPlan(
		explore.OpStep("op:write", 1, explore.OpFailAfter),
		explore.OpStep("op:write", 2, explore.OpFailBefore),
	)
	rep := explore.Replay(&t, plan, func(x *explore.T) {
		commits := 0
		seenTx := false
		for range 3 {
			act := x.RunOp("op:write", func() {
				if !seenTx {
					seenTx = true
					commits++
				}
			})
			if act == explore.OpPass {
				break
			}
		}
		if commits != 1 {
			x.Fatalf("commits = %d, want 1", commits)
		}
	})

	fmt.Printf("runs=%d replay=%v\n", rep.Runs, rep.Replay)
	// Output:
	// runs=1 replay=true
}

func ExampleT_HookPackets() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		retried := x.Goal("retried-after-packet-loss")

		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()))

		go func() {
			var req [16]byte
			for {
				n, from, err := srv.ReadFrom(req[:])
				if err != nil {
					return
				}
				_, _ = srv.WriteTo(req[:n], from)
			}
		}()

		cliHost := vnet.NewHost("10.0.0.2")
		var got string
		for attempt := range 4 {
			conn, err := cliHost.Dial("udp", "10.0.0.1:9000")
			if err != nil {
				x.Fatal(err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			_, _ = conn.Write([]byte("ping"))
			var resp [16]byte
			n, err := conn.Read(resp[:])
			_ = conn.Close()
			if err == nil {
				got = string(resp[:n])
				retried.ReachIf(attempt > 0)
				break
			}
		}
		if got != "ping" {
			x.Fatalf("got %q, want ping", got)
		}
	})

	fmt.Println("fault plans > 0:", rep.FaultPlans > 0, "retried:", rep.Sometimes["retried-after-packet-loss"].TrueCount > 0)
	// Output:
	// fault plans > 0: true retried: true
}

func ExampleT_WrapDialContext() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		reconnected := x.Goal("reconnected-after-fault")

		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.0.1:8080")
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					_, _ = io.Copy(c, c)
				}(conn)
			}
		}()

		cliHost := vnet.NewHost("10.0.0.2")
		dial := x.WrapDialContext(
			cliHost.DialContext,
			"dial:echo",
			explore.WithDialStreamOptions(),
		)

		var echoed string
		for attempt := range 4 {
			conn, err := dial(x.Context(), "tcp", "10.0.0.1:8080")
			if err != nil {
				continue
			}
			_, werr := io.WriteString(conn, "hello")
			_ = conn.(*explore.Conn).CloseWrite()
			body, rerr := io.ReadAll(conn)
			_ = conn.Close()
			if werr == nil && rerr == nil && string(body) == "hello" {
				echoed = string(body)
				reconnected.ReachIf(attempt > 0)
				break
			}
		}
		if echoed != "hello" {
			x.Fatalf("echoed = %q, want hello", echoed)
		}
	})

	fmt.Println("fault plans > 0:", rep.FaultPlans > 0, "reconnected:", rep.Sometimes["reconnected-after-fault"].TrueCount > 0)
	// Output:
	// fault plans > 0: true reconnected: true
}

func ExampleWithRegress() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	pinned := explore.MustPlan(
		explore.OpStep("op:write", 1, explore.OpFailAfter),
		explore.OpStep("op:write", 2, explore.OpFailBefore),
		explore.OpStep("op:write", 3, explore.OpFailBefore),
	)

	rep := explore.Run(&t, func(x *explore.T) {
		tripleRetry := x.Goal("survived-three-faults")
		commits := 0
		seenTx := false
		for attempt := range 4 {
			act := x.RunOp("op:write", func() {
				if !seenTx {
					seenTx = true
					commits++
				}
			})
			if act == explore.OpPass {
				tripleRetry.ReachIf(attempt == 3)
				break
			}
		}
		if commits != 1 {
			x.Fatalf("commits = %d, want 1", commits)
		}
	}, explore.WithRegress(pinned), explore.WithMaxFaults(1))

	fmt.Printf("replay=%v goal=%v runs=%d\n",
		rep.Replay,
		rep.Sometimes["survived-three-faults"].TrueCount == 1,
		rep.Runs,
	)
	// Output:
	// replay=false goal=true runs=4
}

func ExampleT_Maximize() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		retries := 0
		for range 3 {
			if !x.Fault("op:send") {
				break
			}
			retries++
		}
		x.Maximize("retries", int64(retries))
	})

	wm := rep.Watermarks["retries"]
	fmt.Printf("dir=%s best=%d hits=%d\n", wm.Direction, wm.Best, wm.Hits)
	// Output:
	// dir=maximize best=2 hits=3
}

func ExampleT_Minimize() {
	// Doc-only placeholder: pass the *testing.T from func TestXxx(t *testing.T).
	var t testing.T
	rep := explore.Run(&t, func(x *explore.T) {
		healthy := 3
		for _, site := range []string{"replica:a", "replica:b", "replica:c"} {
			if x.Fault(site) {
				healthy--
			}
		}
		x.Minimize("healthy-replicas", int64(healthy))
		if healthy < 1 {
			x.Fatal("quorum lost")
		}
	})

	wm := rep.Watermarks["healthy-replicas"]
	fmt.Printf("dir=%s best=%d hits=%d\n", wm.Direction, wm.Best, wm.Hits)
	// Output:
	// dir=minimize best=1 hits=7
}

func ExampleWithShrink() {
	_, err := explore.Check(nil, func(x *explore.T) {
		a1 := x.Fault("op:a1")
		a2 := x.Fault("op:a2")
		_ = x.Fault("op:noise")
		other := x.Fault("op:other")
		if a1 && a2 {
			x.Fatal("pair bug")
		}
		if other {
			x.Fatal("unrelated single bug")
		}
	},
		explore.WithMaxFaults(4),
		explore.WithChooser(func(cp explore.ChoicePoint) string { return cp.Actions[0] }),
		explore.WithShrink(),
	)

	var expErr *explore.Error
	if errors.As(err, &expErr) {
		f := expErr.Failures[0]
		fmt.Printf("steps=%d msg=%q shrunk=%v truncated=%v\n",
			f.Plan.Len(),
			f.Message,
			f.ShrinkRuns > 0,
			f.ShrinkTruncated,
		)
	}
	// Output:
	// steps=2 msg="pair bug" shrunk=true truncated=false
}

func ExampleNewSwarmStrategy() {
	_, err := explore.Check(nil, func(x *explore.T) {
		_ = x.Fault("noise:1")
		_ = x.Fault("noise:2")
		_ = x.Fault("noise:3")
		var failed atomic.Int32
		var wg sync.WaitGroup
		for _, site := range []string{"quorum:a", "quorum:b", "quorum:c"} {
			wg.Go(func() {
				if x.Fault(site) {
					failed.Add(1)
				}
			})
		}
		wg.Wait()
		if failed.Load() == 3 {
			x.Fatal("quorum lost")
		}
	},
		explore.WithStrategy(explore.NewSwarmStrategy(42)),
		explore.WithMaxFaults(4),
		explore.WithShrink(),
	)

	var expErr *explore.Error
	if errors.As(err, &expErr) {
		f := expErr.Failures[0]
		fmt.Printf("steps=%d msg=%q shrunk=%v truncated=%v\n",
			f.Plan.Len(),
			f.Message,
			f.ShrinkRuns > 0,
			f.ShrinkTruncated,
		)
	}
	// Output:
	// steps=3 msg="quorum lost" shrunk=true truncated=false
}
