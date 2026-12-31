package explore_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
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
			magic := binary.LittleEndian.Uint32(data[off+8 : off+12])
			if magic != 0x1A2B3C4D {
				t.Fatalf("unexpected SHB byte-order magic: 0x%08x", magic)
			}
			out.hasSHB = true
		case 0x00000001:
			linkType := binary.LittleEndian.Uint16(data[off+8 : off+10])
			if linkType != 101 {
				t.Fatalf("unexpected IDB linkType: %d, want 101 (LINKTYPE_RAW)", linkType)
			}
			out.hasIDB = true
		case 0x00000006:
			capLen := int(binary.LittleEndian.Uint32(data[off+20 : off+24]))
			if 28+capLen > blockLen-4 {
				t.Fatalf("invalid EPB capLen %d in blockLen %d", capLen, blockLen)
			}
			out.epbs = append(out.epbs, data[off+28:off+28+capLen])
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
