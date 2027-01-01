package explore_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

type parsedPCAPNG struct {
	hasSHB bool
	hasIDB bool
	epbs   [][]byte
}

func parsePCAPNG(t *testing.T, data []byte) parsedPCAPNG {
	t.Helper()
	if len(data) < 28 {
		t.Fatalf("pcapng too short: %d bytes", len(data))
	}
	var out parsedPCAPNG
	for off := 0; off < len(data); {
		if off+12 > len(data) {
			t.Fatalf("truncated pcapng block header at offset %d (len=%d)", off, len(data))
		}
		blockType := binary.LittleEndian.Uint32(data[off : off+4])
		blockLen := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
		if blockLen < 12 || blockLen%4 != 0 || off+blockLen > len(data) {
			t.Fatalf("invalid pcapng block len %d at offset %d (total=%d)", blockLen, off, len(data))
		}
		tailLen := int(binary.LittleEndian.Uint32(data[off+blockLen-4 : off+blockLen]))
		if tailLen != blockLen {
			t.Fatalf("pcapng block length mismatch at offset %d: head=%d tail=%d", off, blockLen, tailLen)
		}
		switch blockType {
		case 0x0A0D0D0A:
			if blockLen < 28 {
				t.Fatalf("truncated SHB blockLen %d at offset %d", blockLen, off)
			}
			magic := binary.LittleEndian.Uint32(data[off+8 : off+12])
			if magic != 0x1A2B3C4D {
				t.Fatalf("unexpected SHB byte-order magic: 0x%08x", magic)
			}
			out.hasSHB = true
		case 0x00000001:
			if blockLen < 20 {
				t.Fatalf("truncated IDB blockLen %d at offset %d", blockLen, off)
			}
			linkType := binary.LittleEndian.Uint16(data[off+8 : off+10])
			if linkType != 101 {
				t.Fatalf("unexpected IDB linkType: %d, want 101 (LINKTYPE_RAW)", linkType)
			}
			out.hasIDB = true
		case 0x00000006:
			if blockLen < 32 {
				t.Fatalf("truncated EPB blockLen %d at offset %d", blockLen, off)
			}
			capLen := binary.LittleEndian.Uint32(data[off+20 : off+24])
			if uint64(capLen) > uint64(blockLen-32) {
				t.Fatalf("invalid EPB capLen %d in blockLen %d", capLen, blockLen)
			}
			out.epbs = append(out.epbs, data[off+28:off+28+int(capLen)])
		}
		off += blockLen
	}
	if !out.hasSHB || !out.hasIDB {
		t.Fatalf("missing required pcapng headers: hasSHB=%v hasIDB=%v", out.hasSHB, out.hasIDB)
	}
	return out
}

func runUDPEchoScenario(x *explore.T, failOnDrop bool, payload string) {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
	x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()))

	go func() {
		var buf [64]byte
		for {
			n, from, err := srv.ReadFrom(buf[:])
			if err != nil {
				return
			}
			_, _ = srv.WriteTo(buf[:n], from)
		}
	}()

	cliHost := vnet.NewHost("10.0.0.2")
	conn, err := cliHost.Dial("udp", "10.0.0.1:9000")
	if err != nil {
		x.Fatal(err)
	}
	defer conn.Close()

	_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, err := conn.Write([]byte(payload)); err != nil {
		x.Fatal(err)
	}
	var resp [64]byte
	n, err := conn.Read(resp[:])
	if err != nil {
		if failOnDrop {
			x.Fatalf("read failed: %v", err)
		}
		return
	}
	if string(resp[:n]) != payload {
		x.Fatalf("got %q, want %q", string(resp[:n]), payload)
	}
}

func TestPCAPNGAutoFlushedOnFailure(t *testing.T) {
	_, err := explore.Check(t, func(x *explore.T) {
		runUDPEchoScenario(x, true, "explore-udp-probe")
	}, explore.WithMaxFaults(1))
	if err == nil {
		t.Fatal("Check succeeded; want packet drop failure")
	}

	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %T, want *explore.Error", err)
	}
	if len(expErr.Failures) != 1 {
		t.Fatalf("len(Failures) = %d, want 1", len(expErr.Failures))
	}
	pcapPath := expErr.Failures[0].PCAPNG
	if pcapPath == "" {
		t.Fatalf("Failure.PCAPNG is empty; error:\n%s", expErr.Error())
	}
	if filepath.Base(pcapPath) != "failure.pcapng" {
		t.Fatalf("pcapng filename = %q, want failure.pcapng", filepath.Base(pcapPath))
	}
	if !strings.Contains(expErr.Error(), "pcapng: "+pcapPath) {
		t.Fatalf("Error() missing pcapng path:\n%s", expErr.Error())
	}
	if !strings.Contains(expErr.Error(), "explore.Replay(t, ") {
		t.Fatalf("Error() missing Go replay snippet:\n%s", expErr.Error())
	}

	data, readErr := os.ReadFile(pcapPath)
	if readErr != nil {
		t.Fatalf("ReadFile(%q): %v", pcapPath, readErr)
	}
	parsed := parsePCAPNG(t, data)
	if len(parsed.epbs) == 0 {
		t.Fatal("expected at least one EPB packet block in failure.pcapng")
	}
	foundPayload := false
	for _, pkt := range parsed.epbs {
		if bytes.Contains(pkt, []byte("explore-udp-probe")) {
			foundPayload = true
			break
		}
	}
	if !foundPayload {
		t.Fatalf("failure.pcapng missing UDP payload %q across %d EPB blocks", "explore-udp-probe", len(parsed.epbs))
	}
}

func TestPCAPNGSkipsPassingIterationsAndWritesExplicitReplay(t *testing.T) {
	dir := t.TempDir()
	exploreOut := filepath.Join(dir, "explore.pcapng")

	// Passing full exploration must not create the explicit pcapng file.
	rep, err := explore.Check(t, func(x *explore.T) {
		runUDPEchoScenario(x, false, "pass-only")
	}, explore.WithMaxFaults(1), explore.WithPCAPNG(exploreOut))
	if err != nil {
		t.Fatalf("unexpected Check failure: %v", err)
	}
	if rep.FaultPlans == 0 {
		t.Fatal("expected at least one fault plan to run")
	}
	if _, statErr := os.Stat(exploreOut); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("passing exploration unexpectedly wrote %q (statErr=%v)", exploreOut, statErr)
	}

	// Explicit Replay with WithPCAPNG must write even when the replay passes.
	replayOut := filepath.Join(dir, "sub", "replay.pcapng")
	rep, err = explore.Check(t, func(x *explore.T) {
		runUDPEchoScenario(x, false, "replay-payload")
	}, explore.WithReplay("none"), explore.WithPCAPNG(replayOut))
	if err != nil {
		t.Fatalf("unexpected Replay failure: %v", err)
	}
	if !rep.Replay || rep.Runs != 1 {
		t.Fatalf("unexpected Replay report: %+v", rep)
	}
	data, readErr := os.ReadFile(replayOut)
	if readErr != nil {
		t.Fatalf("ReadFile(%q): %v", replayOut, readErr)
	}
	parsed := parsePCAPNG(t, data)
	if len(parsed.epbs) == 0 {
		t.Fatal("expected EPB blocks in passing replay.pcapng")
	}
	found := false
	for _, pkt := range parsed.epbs {
		if bytes.Contains(pkt, []byte("replay-payload")) {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("replay.pcapng missing expected payload")
	}
}

func TestPCAPNGKeepGoingAndUnfiredReplayAndPanicValidation(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "fail.pcapng")

	_, err := explore.Check(t, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()), explore.WithPacketFaults(explore.PacketDrop(), explore.PacketDelay(time.Millisecond)))
		cliHost := vnet.NewHost("10.0.0.2")
		conn, derr := cliHost.Dial("udp", "10.0.0.1:9000")
		if derr != nil {
			x.Fatal(derr)
		}
		defer conn.Close()
		_, _ = conn.Write([]byte("boom"))
		if x.InjectedFaults() > 0 {
			x.Fatalf("failed on fault plan %s", x.Plan())
		}
	}, explore.WithMaxFaults(1), explore.WithKeepGoing(2), explore.WithPCAPNG(outPath))
	if err == nil {
		t.Fatal("expected failure")
	}
	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %T, want *explore.Error", err)
	}
	if len(expErr.Failures) < 2 {
		t.Fatalf("expected >=2 failures with keepGoing, got %d", len(expErr.Failures))
	}
	if expErr.Failures[0].PCAPNG != outPath {
		t.Fatalf("first failure path = %q, want %q", expErr.Failures[0].PCAPNG, outPath)
	}
	if expErr.Failures[1].PCAPNG == outPath || expErr.Failures[1].PCAPNG == "" {
		t.Fatalf("second failure should use distinct suffixed path, got %q", expErr.Failures[1].PCAPNG)
	}
	if strings.Contains(expErr.Error(), "pass -artifacts to keep") {
		t.Fatalf("explicit WithPCAPNG should not print -artifacts hint:\n%s", expErr.Error())
	}
	for _, f := range expErr.Failures {
		data, rerr := os.ReadFile(f.PCAPNG)
		if rerr != nil {
			t.Fatalf("ReadFile(%q): %v", f.PCAPNG, rerr)
		}
		parsePCAPNG(t, data)
	}

	// Unfired replay step still attaches Failure.PCAPNG.
	_, unfiredErr := explore.Check(t, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		x.AttachNet(vnet)
		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		_, _ = cli.WriteTo([]byte("hi"), srv.LocalAddr())
	}, explore.WithReplay("missing@1=fault"))
	if unfiredErr == nil {
		t.Fatal("expected FailureReplay for unfired step")
	}
	var uErr *explore.Error
	if !errors.As(unfiredErr, &uErr) || uErr.Failures[0].Kind != explore.FailureReplay {
		t.Fatalf("unexpected error: %v", unfiredErr)
	}
	if uErr.Failures[0].PCAPNG == "" {
		t.Fatalf("expected FailureReplay.PCAPNG to be populated:\n%s", uErr.Error())
	}
	if data, rerr := os.ReadFile(uErr.Failures[0].PCAPNG); rerr != nil {
		t.Fatalf("ReadFile unfired pcapng: %v", rerr)
	} else {
		parsePCAPNG(t, data)
	}

	// Empty path panics.
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic for empty WithPCAPNG path")
			}
		}()
		_ = explore.WithPCAPNG("")
	}()
}

func TestPCAPNGFlushesOnStall(t *testing.T) {
	dir := t.TempDir()
	outPath := filepath.Join(dir, "stall.pcapng")

	release := make(chan struct{})
	_, err := explore.Check(t, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		x.AttachNet(vnet)
		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		_, _ = cli.WriteTo([]byte("before-stall"), srv.LocalAddr())
		x.OnStall(func() { close(release) })
		<-release
	}, explore.WithMaxFaults(0), explore.WithStallTimeout(50*time.Millisecond), explore.WithPCAPNG(outPath))
	if err == nil {
		t.Fatal("expected stall failure")
	}
	var expErr *explore.Error
	if !errors.As(err, &expErr) || expErr.Failures[0].Kind != explore.FailureStall {
		t.Fatalf("unexpected error: %v", err)
	}
	if expErr.Failures[0].PCAPNG != outPath {
		t.Fatalf("stall Failure.PCAPNG = %q, want %q", expErr.Failures[0].PCAPNG, outPath)
	}
	data, rerr := os.ReadFile(outPath)
	if rerr != nil {
		t.Fatalf("ReadFile(%q): %v", outPath, rerr)
	}
	parsed := parsePCAPNG(t, data)
	if len(parsed.epbs) == 0 {
		t.Fatal("expected EPB blocks in stall.pcapng")
	}
}

func TestPCAPNGPreservesFailureWhenArtifactsRootIsRegularFile(t *testing.T) {
	if os.Getenv("WIRETEST_EXPLORE_PCAPNG_ARTIFACTS_FILE_HELPER") == "1" {
		_, err := explore.Check(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			x.AttachNet(vnet)
			srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
			cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
			_, _ = cli.WriteTo([]byte("boom"), srv.LocalAddr())
			x.Fatal("original-scenario-failure")
		}, explore.WithMaxFaults(0))

		var expErr *explore.Error
		if t.Failed() {
			t.Fatalf("outer t was marked failed by artifact creation")
		}
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 || expErr.Failures[0].Message != "original-scenario-failure" {
			t.Fatalf("unexpected Check err = %v", err)
		}
		t.Log("ORIGINAL_FAILURE_PRESERVED")
		return
	}

	outDir := t.TempDir()
	artifactsFile := filepath.Join(outDir, "_artifacts")
	if err := os.WriteFile(artifactsFile, []byte("not-a-dir"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, os.Args[0],
		"-test.v",
		"-test.artifacts",
		"-test.outputdir="+outDir,
		"-test.run=^TestPCAPNGPreservesFailureWhenArtifactsRootIsRegularFile$",
	)
	cmd.Env = append(os.Environ(), "WIRETEST_EXPLORE_PCAPNG_ARTIFACTS_FILE_HELPER=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("subprocess failed (%v):\n%s", err, string(out))
	}
	if !strings.Contains(string(out), "ORIGINAL_FAILURE_PRESERVED") {
		t.Fatalf("subprocess did not preserve original failure:\n%s", string(out))
	}
}

func TestPCAPNGPreservesReplayDiagnosticsOnWriteFailure(t *testing.T) {
	dirAsFile := t.TempDir()
	_, err := explore.Check(t, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		x.AttachNet(vnet)
		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		_, _ = cli.WriteTo([]byte("hi"), srv.LocalAddr())
	}, explore.WithReplay("missing@1=fault"), explore.WithPCAPNG(dirAsFile))
	if err == nil {
		t.Fatal("expected error for unfired replay step and pcapng write error")
	}

	var expErr *explore.Error
	if !errors.As(err, &expErr) {
		t.Fatalf("err = %T, want *explore.Error", err)
	}
	if len(expErr.Failures) < 2 {
		t.Fatalf("expected FailureReplay + pcapng write error, got %d failures:\n%s", len(expErr.Failures), expErr.Error())
	}
	if expErr.Failures[0].Kind != explore.FailureReplay {
		t.Fatalf("Failures[0].Kind = %v, want FailureReplay", expErr.Failures[0].Kind)
	}
	if len(expErr.Failures[0].UnfiredSteps) != 1 || expErr.Failures[0].UnfiredSteps[0].String() != "missing@1=fault" {
		t.Fatalf("UnfiredSteps = %v, want [missing@1=fault]", expErr.Failures[0].UnfiredSteps)
	}
	if !strings.Contains(expErr.Failures[1].Message, "pcapng:") {
		t.Fatalf("Failures[1].Message = %q, want pcapng I/O error", expErr.Failures[1].Message)
	}
}

func TestPCAPNGResolvesRelativePathBeforeScenarioChdir(t *testing.T) {
	callerDir := t.TempDir()
	t.Chdir(callerDir)

	_, err := explore.Check(t, func(x *explore.T) {
		x.Chdir(x.TempDir())
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		x.AttachNet(vnet)
		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		_, _ = cli.WriteTo([]byte("relative-path"), srv.LocalAddr())
		x.Fatal("trigger capture")
	}, explore.WithMaxFaults(0), explore.WithPCAPNG("trace.pcapng"))
	if err == nil {
		t.Fatal("expected failure")
	}

	var expErr *explore.Error
	if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
		t.Fatalf("unexpected err: %v", err)
	}
	wantPath := filepath.Join(callerDir, "trace.pcapng")
	if evalWant, werr := filepath.EvalSymlinks(callerDir); werr == nil {
		if evalGot, gerr := filepath.EvalSymlinks(filepath.Dir(expErr.Failures[0].PCAPNG)); gerr == nil {
			if evalGot != evalWant || filepath.Base(expErr.Failures[0].PCAPNG) != "trace.pcapng" {
				t.Fatalf("Failure.PCAPNG = %q, want %q", expErr.Failures[0].PCAPNG, wantPath)
			}
		}
	}
	data, rerr := os.ReadFile(expErr.Failures[0].PCAPNG)
	if rerr != nil {
		t.Fatalf("ReadFile(%q): %v", expErr.Failures[0].PCAPNG, rerr)
	}
	parsed := parsePCAPNG(t, data)
	if len(parsed.epbs) == 0 {
		t.Fatal("expected EPB blocks in relative trace.pcapng")
	}
}

func TestPCAPNGHeaderOnlyAndMultiNetworkPaths(t *testing.T) {
	t.Run("header_only_before_traffic", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "header-only.pcapng")
		_, err := explore.Check(t, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			defer vnet.Close()
			x.AttachNet(vnet)
			x.Fatal("failed before traffic")
		}, explore.WithMaxFaults(0), explore.WithPCAPNG(outPath))
		if err == nil {
			t.Fatal("expected failure")
		}
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("unexpected err: %v", err)
		}
		if expErr.Failures[0].PCAPNG != outPath {
			t.Fatalf("Failure.PCAPNG = %q, want %q", expErr.Failures[0].PCAPNG, outPath)
		}
		data, rerr := os.ReadFile(outPath)
		if rerr != nil {
			t.Fatalf("ReadFile(%q): %v", outPath, rerr)
		}
		parsed := parsePCAPNG(t, data)
		if len(parsed.epbs) != 0 {
			t.Fatalf("expected 0 EPBs in header-only capture, got %d", len(parsed.epbs))
		}
	})

	t.Run("two_active_networks_keep_primary_path", func(t *testing.T) {
		dir := t.TempDir()
		outPath := filepath.Join(dir, "trace.pcapng")
		wantSecond := filepath.Join(dir, "trace-1.pcapng")

		rep, err := explore.Check(t, func(x *explore.T) {
			net1 := wiretest.NewNet(1)
			defer net1.Close()
			x.AttachNet(net1)
			s1 := net1.MustListenPacket("udp", "10.0.1.1:9000")
			c1 := net1.MustListenPacket("udp", "10.0.1.2:40000")
			_, _ = c1.WriteTo([]byte("net-one"), s1.LocalAddr())

			net2 := wiretest.NewNet(2)
			defer net2.Close()
			x.AttachNet(net2)
			s2 := net2.MustListenPacket("udp", "10.0.2.1:9000")
			c2 := net2.MustListenPacket("udp", "10.0.2.2:40000")
			_, _ = c2.WriteTo([]byte("net-two"), s2.LocalAddr())

			x.Fatal("multi-net failure")
		}, explore.WithMaxFaults(0), explore.WithPCAPNG(outPath))
		if err == nil {
			t.Fatal("expected failure")
		}
		var expErr *explore.Error
		if !errors.As(err, &expErr) || len(expErr.Failures) != 1 {
			t.Fatalf("unexpected err: %v", err)
		}
		f := expErr.Failures[0]
		if f.PCAPNG != outPath {
			t.Fatalf("Failure.PCAPNG = %q, want %q", f.PCAPNG, outPath)
		}
		if len(f.PCAPNGs) != 2 || f.PCAPNGs[0] != outPath || f.PCAPNGs[1] != wantSecond {
			t.Fatalf("Failure.PCAPNGs = %v, want [%q %q]", f.PCAPNGs, outPath, wantSecond)
		}
		if len(rep.PCAPNGs) != 2 || rep.PCAPNGs[0] != outPath || rep.PCAPNGs[1] != wantSecond {
			t.Fatalf("Report.PCAPNGs = %v, want [%q %q]", rep.PCAPNGs, outPath, wantSecond)
		}
		if !strings.Contains(expErr.Error(), "pcapng: "+outPath) || !strings.Contains(expErr.Error(), "pcapng: "+wantSecond) {
			t.Fatalf("Error() missing capture paths:\n%s", expErr.Error())
		}

		for idx, wantPayload := range []string{"net-one", "net-two"} {
			data, rerr := os.ReadFile(f.PCAPNGs[idx])
			if rerr != nil {
				t.Fatalf("ReadFile(%q): %v", f.PCAPNGs[idx], rerr)
			}
			parsed := parsePCAPNG(t, data)
			found := false
			for _, pkt := range parsed.epbs {
				if bytes.Contains(pkt, []byte(wantPayload)) {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("%q missing payload %q", f.PCAPNGs[idx], wantPayload)
			}
		}
	})
}

func TestPCAPNGEnforcesFourMiBLimit(t *testing.T) {
	const limit = 4 << 20
	outPath := filepath.Join(t.TempDir(), "capped.pcapng")
	payload := bytes.Repeat([]byte("A"), 64000)

	_, err := explore.Check(t, func(x *explore.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		x.AttachNet(vnet)
		srv := vnet.MustListenPacket("udp", "10.0.0.1:9000")
		cli := vnet.MustListenPacket("udp", "10.0.0.2:40000")
		for range 80 {
			_, _ = cli.WriteTo(payload, srv.LocalAddr())
		}
		x.Fatal("check cap")
	}, explore.WithMaxFaults(0), explore.WithPCAPNG(outPath))
	if err == nil {
		t.Fatal("expected failure")
	}

	data, rerr := os.ReadFile(outPath)
	if rerr != nil {
		t.Fatalf("ReadFile(%q): %v", outPath, rerr)
	}
	if len(data) > limit {
		t.Fatalf("capture size = %d bytes, exceeds 4 MiB limit (%d)", len(data), limit)
	}
	parsed := parsePCAPNG(t, data)
	if len(parsed.epbs) == 0 {
		t.Fatal("expected complete EPB blocks under the 4 MiB cap")
	}
	// Each 64,000-byte payload produces a ~64,100-byte EPB; 4 MiB fits ~65 blocks.
	if len(parsed.epbs) < 60 {
		t.Fatalf("unexpectedly few EPB blocks (%d) for 4 MiB cap (size=%d)", len(parsed.epbs), len(data))
	}
}
