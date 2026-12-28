package leaktest

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestMain(m *testing.M) {
	VerifyMain(m)
}

func TestCheckDetectsPlantedLeakAndRecovers(t *testing.T) {
	base := Snapshot()

	stop := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		<-stop
	}()

	leaked := CheckWithTimeout(base, 25*time.Millisecond)
	if leaked == "" {
		close(stop)
		<-exited
		t.Fatal("CheckWithTimeout returned empty string for blocked goroutine")
	}
	if !strings.Contains(leaked, "leaktest_test.go") {
		close(stop)
		<-exited
		t.Fatalf("CheckWithTimeout output missing leaktest_test.go:\n%s", leaked)
	}

	close(stop)
	<-exited

	if after := Check(base); after != "" {
		t.Fatalf("Check after goroutine exit = %q, want empty", after)
	}
}

func TestVerifyMainFailsSubprocessOnPlantedLeak(t *testing.T) {
	if os.Getenv("LEAKTEST_PLANT_SUBPROC_LEAK") == "1" {
		ready := make(chan struct{})
		go func() {
			close(ready)
			select {}
		}()
		<-ready
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestVerifyMainFailsSubprocessOnPlantedLeak$")
	cmd.Env = append(os.Environ(), "LEAKTEST_PLANT_SUBPROC_LEAK=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("subprocess err = %v, want exit code 1; output:\n%s", err, out)
	}
	text := string(out)
	if !strings.Contains(text, "leaktest: leaked goroutines after package tests:") || !strings.Contains(text, "leaktest_test.go") {
		t.Fatalf("subprocess output missing expected leak report:\n%s", text)
	}
}

func TestPostMainFilterCatchesTestingTRunStack(t *testing.T) {
	const synthetic = "goroutine 1 [running]:\nmain.main()\n\t/tmp/main.go:10 +0x20\n\n" +
		"goroutine 77 [chan receive]:\nexample.com/pkg.TestSub.func1()\n\t/tmp/sub_test.go:14 +0x34\n" +
		"testing.tRunner(0x14000102380, 0x104a8c5e0)\n\t/usr/local/go/src/testing/testing.go:1792 +0xe4\n" +
		"created by testing.(*T).Run in goroutine 18\n\t/usr/local/go/src/testing/testing.go:1851 +0x374\n"

	baseline := map[uint64]bool{1: true}
	if mid := filterLeakedStacks(synthetic, baseline, 1, midTestIgnoredStackSubstrings); len(mid) != 0 {
		t.Fatalf("mid-test filter reported testing.(*T).Run stack: %v", mid)
	}

	post := filterLeakedStacks(synthetic, baseline, 1, postMainIgnoredStackSubstrings)
	if len(post) != 1 || !strings.Contains(post[0], "testing.(*T).Run") {
		t.Fatalf("post-m.Run filter = %v; want leaked testing.(*T).Run stack", post)
	}
}

func TestPanicsInsideSynctestBubble(t *testing.T) {
	base := Snapshot()
	synctest.Test(t, func(t *testing.T) {
		assertPanics := func(name string, fn func()) {
			t.Helper()
			defer func() {
				r := recover()
				if r == nil || !strings.Contains(r.(string), "outside testing/synctest bubbles") {
					t.Fatalf("%s panic = %v; want synctest bubble guard panic", name, r)
				}
			}()
			fn()
		}
		assertPanics("Snapshot", func() { _ = Snapshot() })
		assertPanics("Check", func() { _ = Check(base) })

		childDone := make(chan struct{})
		go func() {
			defer close(childDone)
			assertPanics("child Snapshot", func() { _ = Snapshot() })
			assertPanics("child Check", func() { _ = Check(base) })
		}()
		<-childDone
	})
}
