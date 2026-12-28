package leaktest

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	defaultTimeout = 500 * time.Millisecond
	pollInterval   = 5 * time.Millisecond
)

var postMainIgnoredStackSubstrings = []string{
	"os/signal.loop",
	"os/signal.signal_recv",
	"internal/fuzz.",
	"testing.(*M).Run",
	"runtime.ensureSigM",
	"net._C2func",
}

var midTestIgnoredStackSubstrings = append(
	slices.Clone(postMainIgnoredStackSubstrings),
	"testing.(*T).Run",
)

// Snapshot captures the set of active goroutine IDs at the time of the call.
func Snapshot() map[uint64]bool {
	assertNotInSynctest("Snapshot")
	stacks := allStacks()
	ids := make(map[uint64]bool)
	for block := range strings.SplitSeq(stacks, "\n\n") {
		if id, ok := parseGoroutineID(strings.TrimSpace(block)); ok {
			ids[id] = true
		}
	}
	return ids
}

// Check polls up to 500ms for unexpected goroutines not present in baseline to
// exit and returns "" if none remain, or the formatted leaked goroutine stacks.
func Check(baseline map[uint64]bool) string {
	return CheckWithTimeout(baseline, defaultTimeout)
}

// CheckWithTimeout polls up to timeout for unexpected goroutines not present in
// baseline to exit and returns "" if none remain, or the formatted leaked
// goroutine stacks.
func CheckWithTimeout(baseline map[uint64]bool, timeout time.Duration) string {
	assertNotInSynctest("Check")
	return checkWithIgnored(baseline, timeout, midTestIgnoredStackSubstrings)
}

func assertNotInSynctest(op string) {
	var buf [256]byte
	n := runtime.Stack(buf[:], false)
	header, _, _ := strings.Cut(string(buf[:n]), "\n")
	if strings.Contains(header, ", synctest bubble ") {
		panic("leaktest: " + op + " must run outside testing/synctest bubbles")
	}
}

func VerifyMain(m *testing.M) {
	base := Snapshot()
	code := m.Run()
	if code == 0 {
		if leaked := checkWithIgnored(base, defaultTimeout, postMainIgnoredStackSubstrings); leaked != "" {
			fmt.Fprintf(os.Stderr, "leaktest: leaked goroutines after package tests:\n%s\n", leaked)
			os.Exit(1)
		}
	}
	os.Exit(code)
}

func checkWithIgnored(baseline map[uint64]bool, timeout time.Duration, ignored []string) string {
	selfID := currentGoroutineID()
	deadline := time.Now().Add(timeout)
	for {
		runtime.Gosched()
		leaked := filterLeakedStacks(allStacks(), baseline, selfID, ignored)
		if len(leaked) == 0 {
			return ""
		}
		if timeout <= 0 || !time.Now().Before(deadline) {
			return strings.Join(leaked, "\n\n")
		}
		wait := min(pollInterval, time.Until(deadline))
		if wait > 0 {
			time.Sleep(wait)
		}
	}
}

func filterLeakedStacks(stacks string, baseline map[uint64]bool, selfID uint64, ignored []string) []string {
	var leaked []string
	for raw := range strings.SplitSeq(stacks, "\n\n") {
		block := strings.TrimSpace(raw)
		if block == "" {
			continue
		}
		id, ok := parseGoroutineID(block)
		if !ok || id == selfID || baseline[id] || isIgnoredStack(block, ignored) {
			continue
		}
		leaked = append(leaked, block)
	}
	return leaked
}

func isIgnoredStack(block string, ignored []string) bool {
	for _, sub := range ignored {
		if strings.Contains(block, sub) {
			return true
		}
	}
	return false
}

func allStacks() string {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, len(buf)*2)
	}
}

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	id, _ := parseGoroutineID(string(buf[:n]))
	return id
}

func parseGoroutineID(block string) (uint64, bool) {
	const prefix = "goroutine "
	if !strings.HasPrefix(block, prefix) {
		return 0, false
	}
	rest := block[len(prefix):]
	sp := strings.IndexByte(rest, ' ')
	if sp <= 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(rest[:sp], 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}
