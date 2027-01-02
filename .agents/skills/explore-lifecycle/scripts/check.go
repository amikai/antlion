//go:build ignore

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/token"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/amikai/antlion/internal/checkscope"
)

const (
	tlaVersion = "1.7.4"
	tlaURL     = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar"
	tlaSHA256  = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
)

var coveredScopes = []checkscope.Scope{
	{
		Dir: "wiretest/explore",
		Exclude: []string{
			"chooser.go",
			"doc.go",
			"net.go",
			"op.go",
			"plan.go",
			"report.go",
			"strategy.go",
			"stream.go",
			"swarm.go",
			"watermark.go",
		},
		SHA256: "31e0d1e00e0cfa1c341e1da2c70e7efc93fe1e8345b4293bd1848aae0946273b",
	},
}

type extractedFacts struct {
	// ExploreWatchdog facts (12)
	ArmIncrementsGenAndInFlight               bool
	StopTimerReleasesOnlyOnStop               bool
	CheckGuardsGenActiveFiredIter             bool
	StopWaitsForInFlightZero                  bool
	ReleaseClosesIdleChOnZero                 bool
	MarkFinishedAndRecordStallMutEx           bool
	ExecuteChecksStallAfterDone               bool
	StallEarlyReturnOnlyWhenNotDone           bool
	GraceTimeoutMarksUnrecoveredWhenCbPending bool
	CheckLoopStopsOnUnrecoveredAndDisarms     bool
	HostStateChecksRetiredUnderGuardMu        bool
	WatchdogMuIsLeafLock                      bool

	// ExploreUnwind facts (6)
	ScenarioPanicCapturedBeforeCleanups bool
	CleanupCapturesPanic                bool
	BareGoexitCheckedViaExpectedCount   bool
	ContractPanicStoredBeforePanic      bool
	CollectIterResultFailureBeatsSkip   bool
	RunCleanupsResumesOnPanicOrGoexit   bool
}

func (f extractedFacts) renderTLA() string {
	b := func(v bool) string {
		if v {
			return "TRUE"
		}
		return "FALSE"
	}
	return fmt.Sprintf(`---- MODULE CodeFacts ----
ArmIncrementsGenAndInFlight == %s
StopTimerReleasesOnlyOnStop == %s
CheckGuardsGenActiveFiredIter == %s
StopWaitsForInFlightZero == %s
ReleaseClosesIdleChOnZero == %s
MarkFinishedAndRecordStallMutEx == %s
ExecuteChecksStallAfterDone == %s
StallEarlyReturnOnlyWhenNotDone == %s
GraceTimeoutMarksUnrecoveredWhenCbPending == %s
CheckLoopStopsOnUnrecoveredAndDisarms == %s
HostStateChecksRetiredUnderGuardMu == %s
WatchdogMuIsLeafLock == %s
ScenarioPanicCapturedBeforeCleanups == %s
CleanupCapturesPanic == %s
BareGoexitCheckedViaExpectedCount == %s
ContractPanicStoredBeforePanic == %s
CollectIterResultFailureBeatsSkip == %s
RunCleanupsResumesOnPanicOrGoexit == %s
====
`,
		b(f.ArmIncrementsGenAndInFlight),
		b(f.StopTimerReleasesOnlyOnStop),
		b(f.CheckGuardsGenActiveFiredIter),
		b(f.StopWaitsForInFlightZero),
		b(f.ReleaseClosesIdleChOnZero),
		b(f.MarkFinishedAndRecordStallMutEx),
		b(f.ExecuteChecksStallAfterDone),
		b(f.StallEarlyReturnOnlyWhenNotDone),
		b(f.GraceTimeoutMarksUnrecoveredWhenCbPending),
		b(f.CheckLoopStopsOnUnrecoveredAndDisarms),
		b(f.HostStateChecksRetiredUnderGuardMu),
		b(f.WatchdogMuIsLeafLock),
		b(f.ScenarioPanicCapturedBeforeCleanups),
		b(f.CleanupCapturesPanic),
		b(f.BareGoexitCheckedViaExpectedCount),
		b(f.ContractPanicStoredBeforePanic),
		b(f.CollectIterResultFailureBeatsSkip),
		b(f.RunCleanupsResumesOnPanicOrGoexit),
	)
}

func main() {
	os.Exit(run())
}

func run() int {
	thorough := flag.Bool("thorough", false, "run thorough model bounds instead of fast default checks")
	strictDrift := flag.Bool("strict-drift", false, "exit non-zero if covered Go scopes drift from pinned SHA-256 digests")
	driftOnly := flag.Bool("drift-only", false, "check covered scope SHA-256 digests and Go AST facts without running TLC")
	exportDir := flag.String("export-dir", "", "optional scratch directory outside the repo to stage TLA+ files")
	modelFilter := flag.String("model", "", "optional model subset: all, ExploreWatchdog (watchdog), or ExploreUnwind (unwind)")
	workers := flag.Int("workers", min(max(runtime.NumCPU()/2, 1), 4), "number of TLC worker threads")
	flag.Parse()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return failf("resolve paths: runtime.Caller unavailable")
	}
	repoRoot, skillDir, err := checkscope.ResolvePaths(thisFile)
	if err != nil {
		return failf("resolve paths: %v", err)
	}

	driftReport, err := checkscope.CheckDigests(
		repoRoot,
		"Confirm ExploreWatchdog.tla and ExploreUnwind.tla describe every modified path, rerun --thorough,",
		coveredScopes,
		nil,
		*strictDrift || *driftOnly,
	)
	if err != nil {
		return failf("check covered digests: %v", err)
	}

	facts, notes, err := extractCodeFacts(repoRoot)
	if err != nil {
		return failf("extract Go AST facts: %v", err)
	}

	fmt.Printf("Extracted Go AST facts (wiretest/explore):\n")
	fmt.Printf("  ArmIncrementsGenAndInFlight               = %v\n", facts.ArmIncrementsGenAndInFlight)
	fmt.Printf("  StopTimerReleasesOnlyOnStop               = %v\n", facts.StopTimerReleasesOnlyOnStop)
	fmt.Printf("  CheckGuardsGenActiveFiredIter             = %v\n", facts.CheckGuardsGenActiveFiredIter)
	fmt.Printf("  StopWaitsForInFlightZero                  = %v\n", facts.StopWaitsForInFlightZero)
	fmt.Printf("  ReleaseClosesIdleChOnZero                 = %v\n", facts.ReleaseClosesIdleChOnZero)
	fmt.Printf("  MarkFinishedAndRecordStallMutEx           = %v\n", facts.MarkFinishedAndRecordStallMutEx)
	fmt.Printf("  ExecuteChecksStallAfterDone               = %v\n", facts.ExecuteChecksStallAfterDone)
	fmt.Printf("  StallEarlyReturnOnlyWhenNotDone           = %v\n", facts.StallEarlyReturnOnlyWhenNotDone)
	fmt.Printf("  GraceTimeoutMarksUnrecoveredWhenCbPending = %v\n", facts.GraceTimeoutMarksUnrecoveredWhenCbPending)
	fmt.Printf("  CheckLoopStopsOnUnrecoveredAndDisarms     = %v\n", facts.CheckLoopStopsOnUnrecoveredAndDisarms)
	fmt.Printf("  HostStateChecksRetiredUnderGuardMu        = %v\n", facts.HostStateChecksRetiredUnderGuardMu)
	fmt.Printf("  WatchdogMuIsLeafLock                      = %v\n", facts.WatchdogMuIsLeafLock)
	fmt.Printf("  ScenarioPanicCapturedBeforeCleanups       = %v\n", facts.ScenarioPanicCapturedBeforeCleanups)
	fmt.Printf("  CleanupCapturesPanic                      = %v\n", facts.CleanupCapturesPanic)
	fmt.Printf("  BareGoexitCheckedViaExpectedCount         = %v\n", facts.BareGoexitCheckedViaExpectedCount)
	fmt.Printf("  ContractPanicStoredBeforePanic            = %v\n", facts.ContractPanicStoredBeforePanic)
	fmt.Printf("  CollectIterResultFailureBeatsSkip         = %v\n", facts.CollectIterResultFailureBeatsSkip)
	fmt.Printf("  RunCleanupsResumesOnPanicOrGoexit         = %v\n", facts.RunCleanupsResumesOnPanicOrGoexit)
	for _, n := range notes {
		fmt.Printf("  AST detail: %s\n", n)
	}

	if *driftOnly {
		if driftReport != "" {
			fmt.Fprintf(os.Stderr, "FAIL (--drift-only):\n%s", driftReport)
			return 1
		}
		if failed := failedFacts(facts); len(failed) > 0 {
			fmt.Fprintf(os.Stderr, "FAIL (--drift-only): AST facts false: %s\n", strings.Join(failed, ", "))
			return 1
		}
		return 0
	}

	stageDir := *exportDir
	cleanup := func() {}
	if stageDir == "" {
		tmp, err := os.MkdirTemp("", "antlion-explore-tlc-*")
		if err != nil {
			return failf("create temp dir: %v", err)
		}
		stageDir = tmp
		cleanup = func() { _ = os.RemoveAll(tmp) }
	} else {
		absExport, err := filepath.Abs(stageDir)
		if err != nil {
			return failf("resolve export-dir: %v", err)
		}
		rel, relErr := filepath.Rel(repoRoot, absExport)
		if relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return failf("--export-dir (%s) must point outside the repository (%s)", absExport, repoRoot)
		}
		if err := os.MkdirAll(absExport, 0o755); err != nil {
			return failf("create export-dir: %v", err)
		}
		stageDir = absExport
	}
	defer cleanup()

	modelDir := filepath.Join(skillDir, "model")
	for _, name := range []string{
		"ExploreWatchdog.tla",
		"ExploreWatchdog.cfg",
		"ExploreWatchdogThorough.cfg",
		"ExploreWatchdogChart.cfg",
		"ExploreWatchdogView.mjs",
		"ExploreUnwind.tla",
		"ExploreUnwind.cfg",
		"ExploreUnwindThorough.cfg",
		"ExploreUnwindChart.cfg",
		"ExploreUnwindView.mjs",
	} {
		src := filepath.Join(modelDir, name)
		data, err := os.ReadFile(src)
		if err != nil {
			return failf("read %s: %v", src, err)
		}
		if err := os.WriteFile(filepath.Join(stageDir, name), data, 0o644); err != nil {
			return failf("write staged %s: %v", name, err)
		}
	}
	if err := os.WriteFile(filepath.Join(stageDir, "CodeFacts.tla"), []byte(facts.renderTLA()), 0o644); err != nil {
		return failf("write CodeFacts.tla: %v", err)
	}
	if *exportDir != "" {
		fmt.Printf("Staged TLA+ models and extracted CodeFacts.tla in %s\n", stageDir)
	}

	jarPath, err := resolveTLA2Tools()
	if err != nil {
		return failf("resolve tla2tools.jar: %v", err)
	}

	type runSpec struct {
		key  string
		spec string
		cfg  string
	}
	runs := []runSpec{
		{key: "watchdog", spec: "ExploreWatchdog.tla", cfg: "ExploreWatchdog.cfg"},
		{key: "unwind", spec: "ExploreUnwind.tla", cfg: "ExploreUnwind.cfg"},
	}
	if *thorough {
		runs[0].cfg = "ExploreWatchdogThorough.cfg"
		runs[1].cfg = "ExploreUnwindThorough.cfg"
	}

	filter := strings.ToLower(strings.TrimSpace(*modelFilter))
	switch filter {
	case "", "all":
		filter = ""
	case "watchdog", "explorewatchdog":
		filter = "watchdog"
	case "unwind", "exploreunwind":
		filter = "unwind"
	default:
		return failf("invalid --model %q (want all, ExploreWatchdog, ExploreUnwind, watchdog, or unwind)", *modelFilter)
	}

	allOK := true
	for _, r := range runs {
		if filter != "" && r.key != filter {
			continue
		}
		if err := runTLC(jarPath, stageDir, r.spec, r.cfg, *workers); err != nil {
			fmt.Fprintf(os.Stderr, "FAIL (%s): %v\n", r.spec, err)
			allOK = false
		}
	}

	if driftReport != "" {
		fmt.Fprintf(os.Stderr, "%s", driftReport)
		if *strictDrift {
			return 1
		}
	}
	if !allOK {
		return 1
	}
	return 0
}

func failedFacts(f extractedFacts) []string {
	var failed []string
	check := func(name string, v bool) {
		if !v {
			failed = append(failed, name)
		}
	}
	check("ArmIncrementsGenAndInFlight", f.ArmIncrementsGenAndInFlight)
	check("StopTimerReleasesOnlyOnStop", f.StopTimerReleasesOnlyOnStop)
	check("CheckGuardsGenActiveFiredIter", f.CheckGuardsGenActiveFiredIter)
	check("StopWaitsForInFlightZero", f.StopWaitsForInFlightZero)
	check("ReleaseClosesIdleChOnZero", f.ReleaseClosesIdleChOnZero)
	check("MarkFinishedAndRecordStallMutEx", f.MarkFinishedAndRecordStallMutEx)
	check("ExecuteChecksStallAfterDone", f.ExecuteChecksStallAfterDone)
	check("StallEarlyReturnOnlyWhenNotDone", f.StallEarlyReturnOnlyWhenNotDone)
	check("GraceTimeoutMarksUnrecoveredWhenCbPending", f.GraceTimeoutMarksUnrecoveredWhenCbPending)
	check("CheckLoopStopsOnUnrecoveredAndDisarms", f.CheckLoopStopsOnUnrecoveredAndDisarms)
	check("HostStateChecksRetiredUnderGuardMu", f.HostStateChecksRetiredUnderGuardMu)
	check("WatchdogMuIsLeafLock", f.WatchdogMuIsLeafLock)
	check("ScenarioPanicCapturedBeforeCleanups", f.ScenarioPanicCapturedBeforeCleanups)
	check("CleanupCapturesPanic", f.CleanupCapturesPanic)
	check("BareGoexitCheckedViaExpectedCount", f.BareGoexitCheckedViaExpectedCount)
	check("ContractPanicStoredBeforePanic", f.ContractPanicStoredBeforePanic)
	check("CollectIterResultFailureBeatsSkip", f.CollectIterResultFailureBeatsSkip)
	check("RunCleanupsResumesOnPanicOrGoexit", f.RunCleanupsResumesOnPanicOrGoexit)
	return failed
}

func failf(format string, args ...any) int {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	return 1
}

// ---------------------------------------------------------------------------
// TLC runner and jar resolution
// ---------------------------------------------------------------------------

func runTLC(jarPath, stageDir, specFile, cfgFile string, workers int) error {
	metaDir, err := os.MkdirTemp("", "antlion-explore-tlc-meta-*")
	if err != nil {
		return fmt.Errorf("create TLC metadir: %w", err)
	}
	defer func() { _ = os.RemoveAll(metaDir) }()

	javaTmp, err := os.MkdirTemp("", "antlion-explore-java-tmp-*")
	if err != nil {
		return fmt.Errorf("create java.io.tmpdir: %w", err)
	}
	defer func() { _ = os.RemoveAll(javaTmp) }()

	args := []string{
		"-XX:+UseParallelGC",
		"-Djava.io.tmpdir=" + javaTmp,
		"-cp", jarPath,
		"tlc2.TLC",
		"-workers", fmt.Sprintf("%d", workers),
		"-metadir", metaDir,
		"-config", cfgFile,
		specFile,
	}
	fmt.Printf("\n=== Running TLC: %s (%s) ===\n", specFile, cfgFile)
	cmd := exec.Command("java", args...)
	cmd.Dir = stageDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func resolveTLA2Tools() (string, error) {
	if env := strings.TrimSpace(os.Getenv("TLA2TOOLS_JAR")); env != "" {
		if !filepath.IsAbs(env) {
			return "", fmt.Errorf("TLA2TOOLS_JAR must be an absolute path: %s", env)
		}
		if err := verifyFileSHA256(env, tlaSHA256); err != nil {
			return "", fmt.Errorf("TLA2TOOLS_JAR checksum mismatch: %w", err)
		}
		return env, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	cacheDir := filepath.Join(home, ".cache", "antlion-tla")
	jarPath := filepath.Join(cacheDir, fmt.Sprintf("tla2tools-%s.jar", tlaVersion))
	if verifyFileSHA256(jarPath, tlaSHA256) == nil {
		return jarPath, nil
	}
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return "", err
	}
	fmt.Printf("Downloading pinned tla2tools.jar v%s...\n", tlaVersion)
	client := &http.Client{Timeout: 2 * time.Minute}
	resp, err := client.Get(tlaURL)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: HTTP %s", tlaURL, resp.Status)
	}
	tmp, err := os.CreateTemp(cacheDir, "tla2tools-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := verifyFileSHA256(tmpPath, tlaSHA256); err != nil {
		return "", fmt.Errorf("downloaded jar checksum mismatch: %w", err)
	}
	if err := os.Rename(tmpPath, jarPath); err != nil {
		return "", err
	}
	return jarPath, nil
}

func verifyFileSHA256(path, want string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		return fmt.Errorf("%s sha256=%s, want %s", path, got, want)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Go AST Fact Extraction (parsed via checkscope.ParseMergedScope for file-split invariance)
// ---------------------------------------------------------------------------

func extractCodeFacts(repoRoot string) (extractedFacts, []string, error) {
	fset := token.NewFileSet()
	pkg, err := checkscope.ParseMergedScope(fset, repoRoot, coveredScopes[0])
	if err != nil {
		return extractedFacts{}, nil, fmt.Errorf("parse merged scope wiretest/explore: %w", err)
	}

	var facts extractedFacts
	var notes []string
	record := func(name string, ok bool, detail string) bool {
		if !ok && detail != "" {
			notes = append(notes, fmt.Sprintf("%s: %s", name, detail))
		}
		return ok
	}

	ok, detail := checkArmIncrementsGenAndInFlight(pkg)
	facts.ArmIncrementsGenAndInFlight = record("ArmIncrementsGenAndInFlight", ok, detail)

	ok, detail = checkStopTimerReleasesOnlyOnStop(pkg)
	facts.StopTimerReleasesOnlyOnStop = record("StopTimerReleasesOnlyOnStop", ok, detail)

	ok, detail = checkCheckGuardsGenActiveFiredIter(pkg)
	facts.CheckGuardsGenActiveFiredIter = record("CheckGuardsGenActiveFiredIter", ok, detail)

	ok, detail = checkStopWaitsForInFlightZero(pkg)
	facts.StopWaitsForInFlightZero = record("StopWaitsForInFlightZero", ok, detail)

	ok, detail = checkReleaseClosesIdleChOnZero(pkg)
	facts.ReleaseClosesIdleChOnZero = record("ReleaseClosesIdleChOnZero", ok, detail)

	ok, detail = checkMarkFinishedAndRecordStallMutEx(pkg)
	facts.MarkFinishedAndRecordStallMutEx = record("MarkFinishedAndRecordStallMutEx", ok, detail)

	ok, detail = checkExecuteChecksStallAfterDone(pkg)
	facts.ExecuteChecksStallAfterDone = record("ExecuteChecksStallAfterDone", ok, detail)

	ok, detail = checkStallEarlyReturnOnlyWhenNotDone(pkg)
	facts.StallEarlyReturnOnlyWhenNotDone = record("StallEarlyReturnOnlyWhenNotDone", ok, detail)

	ok, detail = checkGraceTimeoutMarksUnrecoveredWhenCbPending(pkg)
	facts.GraceTimeoutMarksUnrecoveredWhenCbPending = record("GraceTimeoutMarksUnrecoveredWhenCbPending", ok, detail)

	ok, detail = checkCheckLoopStopsOnUnrecoveredAndDisarms(pkg)
	facts.CheckLoopStopsOnUnrecoveredAndDisarms = record("CheckLoopStopsOnUnrecoveredAndDisarms", ok, detail)

	ok, detail = checkHostStateChecksRetiredUnderGuardMu(pkg)
	facts.HostStateChecksRetiredUnderGuardMu = record("HostStateChecksRetiredUnderGuardMu", ok, detail)

	ok, detail = checkWatchdogMuIsLeafLock(pkg)
	facts.WatchdogMuIsLeafLock = record("WatchdogMuIsLeafLock", ok, detail)

	ok, detail = checkScenarioPanicCapturedBeforeCleanups(pkg)
	facts.ScenarioPanicCapturedBeforeCleanups = record("ScenarioPanicCapturedBeforeCleanups", ok, detail)

	ok, detail = checkCleanupCapturesPanic(pkg)
	facts.CleanupCapturesPanic = record("CleanupCapturesPanic", ok, detail)

	ok, detail = checkBareGoexitCheckedViaExpectedCount(pkg)
	facts.BareGoexitCheckedViaExpectedCount = record("BareGoexitCheckedViaExpectedCount", ok, detail)

	ok, detail = checkContractPanicStoredBeforePanic(pkg)
	facts.ContractPanicStoredBeforePanic = record("ContractPanicStoredBeforePanic", ok, detail)

	ok, detail = checkCollectIterResultFailureBeatsSkip(pkg)
	facts.CollectIterResultFailureBeatsSkip = record("CollectIterResultFailureBeatsSkip", ok, detail)

	ok, detail = checkRunCleanupsResumesOnPanicOrGoexit(pkg)
	facts.RunCleanupsResumesOnPanicOrGoexit = record("RunCleanupsResumesOnPanicOrGoexit", ok, detail)

	return facts, notes, nil
}

// Fact 1: ArmIncrementsGenAndInFlight
// Checks exact ordering inside watchdog.arm under w.mu:
// stopTimerLocked() -> gen++ -> gen := w.gen -> active=true & fired=false & iter=... -> inFlight++ -> timer = AfterFunc(..., w.check(gen, iter))
func checkArmIncrementsGenAndInFlight(f *ast.File) (bool, string) {
	fn := findMethod(f, "watchdog", "arm")
	if fn == nil {
		return false, "watchdog.arm not found"
	}
	r := recvName(fn)
	secs := findMuCriticalSections(fn.Body.List, r+".mu")
	if len(secs) == 0 {
		return false, "watchdog.arm missing w.mu critical section"
	}
	stopIdx, genIncIdx, genSnapIdx, inFlightIdx, timerIdx := -1, -1, -1, -1, -1
	var setActive, clearFired, setIter bool
	for i, st := range secs[0] {
		s := syntax(st)
		switch {
		case s == r+".stopTimerLocked()":
			stopIdx = i
		case s == r+".gen++":
			genIncIdx = i
		case s == "gen := "+r+".gen":
			genSnapIdx = i
		case s == r+".active = true":
			setActive = true
		case s == r+".fired = false":
			clearFired = true
		case strings.HasPrefix(s, r+".iter = "):
			setIter = true
		case s == r+".inFlight++":
			inFlightIdx = i
		case strings.HasPrefix(s, r+".timer = time.AfterFunc(") && strings.Contains(s, r+".check(gen,"):
			timerIdx = i
		}
	}
	ordered := stopIdx >= 0 && genIncIdx > stopIdx && genSnapIdx > genIncIdx && inFlightIdx >= 0 && timerIdx > inFlightIdx && timerIdx > genSnapIdx
	if !ordered || !setActive || !clearFired || !setIter {
		return false, fmt.Sprintf("arm missing ordered steps under w.mu (stop=%d gen++=%d snap=%d inFlight++=%d timer=%d active=%v fired=%v iter=%v)",
			stopIdx, genIncIdx, genSnapIdx, inFlightIdx, timerIdx, setActive, clearFired, setIter)
	}
	return true, ""
}

// Fact 2: StopTimerReleasesOnlyOnStop
func checkStopTimerReleasesOnlyOnStop(f *ast.File) (bool, string) {
	fn := findMethod(f, "watchdog", "stopTimerLocked")
	if fn == nil {
		return false, "watchdog.stopTimerLocked not found"
	}
	r := recvName(fn)
	var clearsTimer, releasesInStop, releasesOutsideStop bool
	for _, st := range fn.Body.List {
		s := syntax(st)
		if s == r+".timer = nil" {
			clearsTimer = true
		}
		if ifs, ok := st.(*ast.IfStmt); ok {
			if strings.HasSuffix(syntax(ifs.Cond), ".Stop()") && stmtsContainExact(ifs.Body.List, r+".releaseInFlightLocked()") {
				releasesInStop = true
				continue
			}
		}
		if stmtContainsExact(st, r+".releaseInFlightLocked()") {
			releasesOutsideStop = true
		}
	}
	if !clearsTimer || !releasesInStop || releasesOutsideStop {
		return false, fmt.Sprintf("stopTimerLocked must clear timer and release inFlight only on t.Stop() (clear=%v inStop=%v outside=%v)",
			clearsTimer, releasesInStop, releasesOutsideStop)
	}
	return true, ""
}

// Fact 3: CheckGuardsGenActiveFiredIter
// Verifies the stale check uses pure disjunction (||) over all four clauses.
func checkCheckGuardsGenActiveFiredIter(f *ast.File) (bool, string) {
	fn := findMethod(f, "watchdog", "check")
	if fn == nil {
		return false, "watchdog.check not found"
	}
	r := recvName(fn)
	secs := findMuCriticalSections(fn.Body.List, r+".mu")
	if len(secs) == 0 {
		return false, "watchdog.check missing w.mu critical section"
	}
	var hasStaleGuard, setsFired, clearsTimer bool
	for _, st := range secs[0] {
		s := syntax(st)
		if ifs, ok := st.(*ast.IfStmt); ok {
			terms := flattenBinaryOp(ifs.Cond, token.LOR)
			if containsAll(terms, []string{r + ".gen != gen", "!" + r + ".active", r + ".fired", r + ".iter != iter"}) {
				if stmtsContainExact(ifs.Body.List, r+".releaseInFlightLocked()") &&
					stmtsContainExact(ifs.Body.List, r+".mu.Unlock()") &&
					blockHasReturn(ifs.Body) {
					hasStaleGuard = true
				}
			}
		}
		if s == r+".fired = true" {
			setsFired = true
		}
		if s == r+".timer = nil" {
			clearsTimer = true
		}
	}
	hasDeferredRelease := false
	for _, st := range fn.Body.List {
		ds, ok := st.(*ast.DeferStmt)
		if !ok {
			continue
		}
		s := syntax(ds)
		if strings.Contains(s, r+".mu.Lock()") &&
			strings.Contains(s, r+".releaseInFlightLocked()") &&
			strings.Contains(s, r+".mu.Unlock()") {
			hasDeferredRelease = true
		}
	}
	if !hasStaleGuard || !setsFired || !clearsTimer || !hasDeferredRelease {
		return false, fmt.Sprintf("watchdog.check missing stale || guard or fire release (stale=%v fired=%v clearTimer=%v deferRelease=%v)",
			hasStaleGuard, setsFired, clearsTimer, hasDeferredRelease)
	}
	return true, ""
}

// Fact 4: StopWaitsForInFlightZero
func checkStopWaitsForInFlightZero(f *ast.File) (bool, string) {
	stopFn := findMethod(f, "watchdog", "stop")
	if stopFn == nil {
		return false, "watchdog.stop not found"
	}
	rs := recvName(stopFn)
	secs := findMuCriticalSections(stopFn.Body.List, rs+".mu")
	if len(secs) == 0 {
		return false, "watchdog.stop missing w.mu critical section"
	}
	var incGen, clearActive, stopTimer, checksZero, usesIdleCh bool
	for _, st := range secs[0] {
		s := syntax(st)
		switch {
		case s == rs+".gen++":
			incGen = true
		case s == rs+".active = false":
			clearActive = true
		case s == rs+".stopTimerLocked()":
			stopTimer = true
		case strings.Contains(s, rs+".inFlight == 0") && stmtHasReturn(st):
			checksZero = true
		case strings.Contains(s, rs+".idleCh"):
			usesIdleCh = true
		}
	}
	waitsCh := false
	for _, st := range stopFn.Body.List {
		if syntax(st) == "<-ch" {
			waitsCh = true
		}
	}
	if !incGen || !clearActive || !stopTimer || !checksZero || !usesIdleCh || !waitsCh {
		return false, fmt.Sprintf("watchdog.stop missing wait protocol (gen=%v active=%v stopTimer=%v zero=%v idle=%v wait=%v)",
			incGen, clearActive, stopTimer, checksZero, usesIdleCh, waitsCh)
	}
	return true, ""
}

// Fact 5: ReleaseClosesIdleChOnZero
func checkReleaseClosesIdleChOnZero(f *ast.File) (bool, string) {
	relFn := findMethod(f, "watchdog", "releaseInFlightLocked")
	if relFn == nil {
		return false, "watchdog.releaseInFlightLocked not found"
	}
	rr := recvName(relFn)
	var decInFlight, closesIdleCh bool
	for _, st := range relFn.Body.List {
		if syntax(st) == rr+".inFlight--" {
			decInFlight = true
		}
		if ifs, ok := st.(*ast.IfStmt); ok {
			terms := flattenBinaryOp(ifs.Cond, token.LAND)
			if containsAll(terms, []string{rr + ".inFlight == 0", rr + ".idleCh != nil"}) {
				if stmtsContainExact(ifs.Body.List, "close("+rr+".idleCh)") &&
					stmtsContainExact(ifs.Body.List, rr+".idleCh = nil") {
					closesIdleCh = true
				}
			}
		}
	}
	if !decInFlight || !closesIdleCh {
		return false, fmt.Sprintf("releaseInFlightLocked must decrement inFlight and close idleCh on zero (dec=%v close=%v)",
			decInFlight, closesIdleCh)
	}
	return true, ""
}

// Fact 6: MarkFinishedAndRecordStallMutEx
func checkMarkFinishedAndRecordStallMutEx(f *ast.File) (bool, string) {
	mf := findMethod(f, "iterState", "markFinished")
	rs := findMethod(f, "iterState", "recordStall")
	if mf == nil || rs == nil {
		return false, "iterState.markFinished or recordStall not found"
	}
	rm := recvName(mf)
	rr := recvName(rs)

	mfSecs := findMuCriticalSections(mf.Body.List, rm+".mu")
	mfOK := false
	if len(mfSecs) > 0 {
		for _, st := range mfSecs[0] {
			if ifs, ok := st.(*ast.IfStmt); ok && syntax(ifs.Cond) == rm+".stallCbDone == nil" {
				if stmtsContainExact(ifs.Body.List, rm+".finished = true") {
					mfOK = true
				}
			}
		}
	}

	rsSecs := findMuCriticalSections(rs.Body.List, rr+".mu")
	var rsChecksBoth, rsSetsCbDone bool
	if len(rsSecs) > 0 {
		for _, st := range rsSecs[0] {
			if ifs, ok := st.(*ast.IfStmt); ok {
				terms := flattenBinaryOp(ifs.Cond, token.LOR)
				if containsAll(terms, []string{rr + ".finished", rr + ".stallCbDone != nil"}) && blockHasReturn(ifs.Body) {
					rsChecksBoth = true
				}
			}
			if strings.HasPrefix(syntax(st), rr+".stallCbDone = ") {
				rsSetsCbDone = true
			}
		}
	}
	if !mfOK || !rsChecksBoth || !rsSetsCbDone {
		return false, fmt.Sprintf("markFinished/recordStall mutual exclusion missing (markFinished=%v recordGuard=%v setCbDone=%v)",
			mfOK, rsChecksBoth, rsSetsCbDone)
	}
	return true, ""
}

// Fact 7: ExecuteChecksStallAfterDone
func checkExecuteChecksStallAfterDone(f *ast.File) (bool, string) {
	fn := findFunc(f, "executeIteration")
	if fn == nil {
		return false, "executeIteration not found"
	}
	src := syntax(fn)
	hasSelect := strings.Contains(src, "case <-doneCh:") && strings.Contains(src, "case ev := <-iter.stallCh:")
	callIdx := strings.Index(src, "cbDone, stallFail := iter.stallCallbackDone()")
	ifIdx := strings.Index(src, "if cbDone != nil")
	hasFallback := callIdx >= 0 && ifIdx > callIdx
	if !hasSelect || !hasFallback {
		return false, fmt.Sprintf("executeIteration missing done/stall select or post-select stallCallbackDone check (select=%v fallback=%v)",
			hasSelect, hasFallback)
	}
	return true, ""
}

// Fact 8: StallEarlyReturnOnlyWhenNotDone
// Verifies executeIteration only early-returns (skipping runnerPanic and
// collectIterResult) when !doneClosed, so doneClosed && graceExpired always
// falls through to record runnerPanic and collectIterResult(iter).
func checkStallEarlyReturnOnlyWhenNotDone(f *ast.File) (bool, string) {
	fn := findFunc(f, "executeIteration")
	if fn == nil {
		return false, "executeIteration not found"
	}
	earlyOnlyOnNotDone := false
	earlyOther := false
	ast.Inspect(fn, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		hasDirectEarlyReturn := false
		for _, st := range ifs.Body.List {
			if rs, ok := st.(*ast.ReturnStmt); ok && strings.Contains(syntax(rs), "unrecoveredStall: true") {
				hasDirectEarlyReturn = true
				break
			}
		}
		if hasDirectEarlyReturn {
			if syntax(ifs.Cond) == "!doneClosed" {
				earlyOnlyOnNotDone = true
			} else {
				earlyOther = true
			}
		}
		return true
	})
	src := syntax(fn)
	runnerPanicIdx := strings.Index(src, "if runnerPanic != nil")
	collectIdx := strings.Index(src, "res := collectIterResult(iter)")
	fallthroughOrder := runnerPanicIdx >= 0 && collectIdx > runnerPanicIdx
	if !earlyOnlyOnNotDone || earlyOther || !fallthroughOrder {
		return false, fmt.Sprintf("executeIteration must early-return only on !doneClosed and fall through to runnerPanic + collectIterResult when doneClosed (notDone=%v other=%v order=%v)",
			earlyOnlyOnNotDone, earlyOther, fallthroughOrder)
	}
	return true, ""
}

// Fact 9: GraceTimeoutMarksUnrecoveredWhenCbPending
// Verifies graceExpired is set on <-graceTimer.C, cleared only on non-blocking
// <-cbDone, sets unrecoveredOnStall = true, and propagates res.unrecoveredStall = true.
func checkGraceTimeoutMarksUnrecoveredWhenCbPending(f *ast.File) (bool, string) {
	fn := findFunc(f, "executeIteration")
	if fn == nil {
		return false, "executeIteration not found"
	}
	var setOnTimer, clearedOnlyOnCbDone, setsFlagOnGrace, propagatesToRes bool
	ast.Inspect(fn, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CommClause:
			comm := syntax(node.Comm)
			if strings.Contains(comm, "<-graceTimer.C") && stmtsContainExact(node.Body, "graceExpired = true") {
				setOnTimer = true
			}
			if strings.Contains(comm, "<-cbDone") && stmtsContainExact(node.Body, "graceExpired = false") {
				clearedOnlyOnCbDone = true
			}
		case *ast.IfStmt:
			cond := syntax(node.Cond)
			if cond == "graceExpired" && stmtsContainExact(node.Body.List, "unrecoveredOnStall = true") {
				setsFlagOnGrace = true
			}
			if cond == "unrecoveredOnStall" && stmtsContainExact(node.Body.List, "res.unrecoveredStall = true") {
				propagatesToRes = true
			}
		}
		return true
	})
	src := syntax(fn)
	collectIdx := strings.Index(src, "res := collectIterResult(iter)")
	propIdx := strings.Index(src, "res.unrecoveredStall = true")
	if !setOnTimer || !clearedOnlyOnCbDone || !setsFlagOnGrace || !propagatesToRes || collectIdx < 0 || propIdx <= collectIdx {
		return false, fmt.Sprintf("executeIteration missing graceExpired -> unrecoveredOnStall propagation (timer=%v clear=%v setFlag=%v prop=%v)",
			setOnTimer, clearedOnlyOnCbDone, setsFlagOnGrace, propagatesToRes)
	}
	return true, ""
}

// Fact 9: CheckLoopStopsOnUnrecoveredAndDisarms
// Verifies watchdog.disarm(), defer wd.disarm() in executeIteration, and explore.Check
// (defer wd.stop(), !res.unrecoveredStall shrink guard, and res.unrecoveredStall loop break).
func checkCheckLoopStopsOnUnrecoveredAndDisarms(f *ast.File) (bool, string) {
	disarmFn := findMethod(f, "watchdog", "disarm")
	if disarmFn == nil {
		return false, "watchdog.disarm not found"
	}
	rd := recvName(disarmFn)
	dSecs := findMuCriticalSections(disarmFn.Body.List, rd+".mu")
	if len(dSecs) == 0 {
		return false, "watchdog.disarm missing w.mu critical section"
	}
	var dGen, dActive, dIter, dStop bool
	for _, st := range dSecs[0] {
		switch syntax(st) {
		case rd + ".gen++":
			dGen = true
		case rd + ".active = false":
			dActive = true
		case rd + ".iter = nil":
			dIter = true
		case rd + ".stopTimerLocked()":
			dStop = true
		}
	}
	if !dGen || !dActive || !dIter || !dStop {
		return false, fmt.Sprintf("watchdog.disarm missing gen/active/iter/stopTimerLocked under w.mu (gen=%v active=%v iter=%v stop=%v)",
			dGen, dActive, dIter, dStop)
	}

	execFn := findFunc(f, "executeIteration")
	if execFn == nil {
		return false, "executeIteration not found"
	}
	if !strings.Contains(syntax(execFn), "defer wd.disarm()") {
		return false, "executeIteration missing defer wd.disarm()"
	}

	checkFn := findFunc(f, "Check")
	if checkFn == nil {
		return false, "explore.Check not found"
	}
	cSrc := syntax(checkFn)
	hasDeferStop := strings.Contains(cSrc, "defer wd.stop()")
	var shrinkGuardCount int
	var hasLoopBreak bool
	ast.Inspect(checkFn, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		if strings.Contains(syntax(ifs.Body), "shrinkFailure(") {
			terms := flattenBinaryOp(ifs.Cond, token.LAND)
			if containsAll(terms, []string{"!res.unrecoveredStall"}) {
				shrinkGuardCount++
			}
		}
		if stmtsContainExact(ifs.Body.List, "break") {
			terms := flattenBinaryOp(ifs.Cond, token.LOR)
			if containsAll(terms, []string{"res.unrecoveredStall"}) {
				hasLoopBreak = true
			}
		}
		return true
	})
	if !hasDeferStop || shrinkGuardCount < 2 || !hasLoopBreak {
		return false, fmt.Sprintf("Check missing defer wd.stop() or unrecoveredStall guards (deferStop=%v shrinkGuards=%d loopBreak=%v)",
			hasDeferStop, shrinkGuardCount, hasLoopBreak)
	}
	return true, ""
}

// Fact 10: HostStateChecksRetiredUnderGuardMu
func checkHostStateChecksRetiredUnderGuardMu(f *ast.File) (bool, string) {
	fh := findMethod(f, "iterState", "finishHostState")
	if fh == nil {
		return false, "iterState.finishHostState not found"
	}
	rs := recvName(fh)
	fhSrc := syntax(fh)
	lockGIdx := strings.Index(fhSrc, "g.mu.Lock()")
	lockSIdx := strings.Index(fhSrc, rs+".mu.Lock()")
	setRetiredIdx := strings.Index(fhSrc, rs+".hostRetired = true")
	unlockGIdx := strings.Index(fhSrc, "g.mu.Unlock()")
	if lockGIdx < 0 || lockSIdx < lockGIdx || setRetiredIdx < lockSIdx || unlockGIdx < setRetiredIdx {
		return false, "finishHostState must lock g.mu -> s.mu, set hostRetired = true, and hold g.mu across restore"
	}

	type mutatorSpec struct {
		name      string
		osCall    string
		abortStmt string
	}
	for _, spec := range []mutatorSpec{
		{"TempDir", "os.MkdirTemp(", "x.exitGoroutine()"},
		{"Setenv", "os.Setenv(", "return"},
		{"Chdir", "os.Chdir(", "return"},
	} {
		m := findMethod(f, "T", spec.name)
		if m == nil {
			return false, fmt.Sprintf("T.%s not found", spec.name)
		}
		r := recvName(m)
		src := syntax(m)
		gLock := strings.Index(src, r+".hostGuard.mu.Lock()")
		iLock := strings.Index(src, r+".iter.mu.Lock()")
		retRead := strings.Index(src, r+".iter.hostRetired")
		osIdx := strings.Index(src, spec.osCall)
		if gLock < 0 || iLock < gLock || retRead < iLock || osIdx < retRead {
			return false, fmt.Sprintf("T.%s must lock hostGuard.mu -> iter.mu and check hostRetired before %s", spec.name, spec.osCall)
		}
		hasRetiredAbort := false
		ast.Inspect(m, func(n ast.Node) bool {
			ifs, ok := n.(*ast.IfStmt)
			if !ok {
				return true
			}
			if syntax(ifs.Cond) == "retired" && stmtsContainExact(ifs.Body.List, spec.abortStmt) {
				hasRetiredAbort = true
				return false
			}
			return true
		})
		if !hasRetiredAbort {
			return false, fmt.Sprintf("T.%s missing `if retired { %s }` guard", spec.name, spec.abortStmt)
		}
	}

	ea := findMethod(f, "hostStateGuard", "ensureArtifactDir")
	ad := findMethod(f, "T", "ArtifactDir")
	if ea == nil || ad == nil {
		return false, "hostStateGuard.ensureArtifactDir or T.ArtifactDir not found"
	}
	eaSrc := syntax(ea)
	re := recvName(ea)
	gLock := strings.Index(eaSrc, re+".mu.Lock()")
	iLock := strings.Index(eaSrc, "iter.mu.Lock()")
	retRead := strings.Index(eaSrc, "iter.hostRetired")
	mkIdx := strings.Index(eaSrc, "os.MkdirAll(")
	if gLock < 0 || iLock < gLock || retRead < iLock || mkIdx < retRead {
		return false, "ensureArtifactDir must lock g.mu -> iter.mu and check iter.hostRetired before os.MkdirAll"
	}
	hasCheckRetired := false
	ast.Inspect(ea, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		terms := flattenBinaryOp(ifs.Cond, token.LAND)
		if containsAll(terms, []string{"checkRetired", "isRetired"}) && blockHasReturn(ifs.Body) {
			hasCheckRetired = true
			return false
		}
		return true
	})
	if !hasCheckRetired {
		return false, "ensureArtifactDir missing `if checkRetired && isRetired` return"
	}
	adSrc := syntax(ad)
	if !strings.Contains(adSrc, "ensureArtifactDir(x.iter, true)") || !strings.Contains(adSrc, "x.exitGoroutine()") {
		return false, "T.ArtifactDir must call ensureArtifactDir(x.iter, true) and exitGoroutine on retired"
	}
	return true, ""
}

// Fact 11: WatchdogMuIsLeafLock
// Checks every *watchdog method (including *Locked helpers and branched unlocks)
// to ensure w.mu is never held across iter.mu, hostGuard.mu, or iter callbacks.
func checkWatchdogMuIsLeafLock(f *ast.File) (bool, string) {
	forbiddenCalls := []string{".recordStall(", ".currentBubbleTag(", ".finishHostState(", ".mu.Lock("}
	checkBody := func(methodName, recv string, stmts []ast.Stmt) (bool, string) {
		for _, st := range stmts {
			s := syntax(st)
			for _, bad := range forbiddenCalls {
				if bad == ".mu.Lock(" && strings.Contains(s, recv+".mu.Lock(") {
					continue
				}
				if strings.Contains(s, bad) {
					return false, fmt.Sprintf("watchdog.%s touches %s while holding %s.mu", methodName, bad, recv)
				}
			}
		}
		return true, ""
	}
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Body == nil || recvBaseType(fn.Recv) != "watchdog" {
			continue
		}
		r := recvName(fn)
		if strings.HasSuffix(fn.Name.Name, "Locked") {
			if ok, detail := checkBody(fn.Name.Name, r, fn.Body.List); !ok {
				return false, detail
			}
			continue
		}
		for _, sec := range findMuCriticalSections(fn.Body.List, r+".mu") {
			if ok, detail := checkBody(fn.Name.Name, r, sec); !ok {
				return false, detail
			}
		}
	}
	return true, ""
}

// Fact 12: ScenarioPanicCapturedBeforeCleanups
// Verifies the inner func calling runScenario(fn, x) defers recover() -> recordPanic(r)
// AFTER defer iter.runCleanups(recordPanic) and BEFORE runScenario(fn, x).
func checkScenarioPanicCapturedBeforeCleanups(f *ast.File) (bool, string) {
	fn := findFunc(f, "executeIteration")
	if fn == nil {
		return false, "executeIteration not found"
	}
	scenarioLit := findRunScenarioClosure(fn)
	if scenarioLit == nil {
		return false, "inner closure calling runScenario not found in executeIteration"
	}
	cleanupDeferIdx, recoverDeferIdx, runIdx := -1, -1, -1
	for i, st := range scenarioLit.Body.List {
		s := syntax(st)
		if strings.Contains(s, "defer iter.runCleanups(") {
			cleanupDeferIdx = i
		}
		if ds, ok := st.(*ast.DeferStmt); ok && strings.Contains(s, "recover()") && strings.Contains(s, "recordPanic(") {
			_ = ds
			recoverDeferIdx = i
		}
		if strings.HasPrefix(s, "runScenario(") {
			runIdx = i
		}
	}
	if cleanupDeferIdx < 0 || recoverDeferIdx <= cleanupDeferIdx || runIdx <= recoverDeferIdx {
		return false, fmt.Sprintf("runBody must defer panic recovery calling recordPanic after defer iter.runCleanups and before runScenario (cleanup=%d recover=%d run=%d)",
			cleanupDeferIdx, recoverDeferIdx, runIdx)
	}
	return true, ""
}

// Fact 14: CleanupCapturesPanic
// Verifies iterState.runCleanups delegates each cleanup to s.runOneCleanup(fn, recordPanic),
// which defers recover() -> recordPanic(r) before calling fn().
func checkCleanupCapturesPanic(f *ast.File) (bool, string) {
	rc := findMethod(f, "iterState", "runCleanups")
	one := findMethod(f, "iterState", "runOneCleanup")
	if rc == nil || one == nil {
		return false, "iterState.runCleanups or iterState.runOneCleanup not found"
	}
	rrc := recvName(rc)
	if !strings.Contains(syntax(rc), rrc+".runOneCleanup(fn, recordPanic)") {
		return false, "runCleanups must execute each cleanup via s.runOneCleanup(fn, recordPanic)"
	}
	hasRecoverRecord := false
	deferIdx, fnCallIdx := -1, -1
	for i, st := range one.Body.List {
		s := syntax(st)
		if _, ok := st.(*ast.DeferStmt); ok {
			deferIdx = i
			if strings.Contains(s, "recover()") && strings.Contains(s, "recordPanic(") {
				hasRecoverRecord = true
			}
		}
		if s == "fn()" {
			fnCallIdx = i
		}
	}
	if deferIdx < 0 || fnCallIdx <= deferIdx || !hasRecoverRecord {
		return false, fmt.Sprintf("runOneCleanup must defer panic recovery calling recordPanic before fn() (defer=%d fn=%d panic=%v)",
			deferIdx, fnCallIdx, hasRecoverRecord)
	}
	return true, ""
}

// Fact 15: BareGoexitCheckedViaExpectedCount
// Verifies T.exitGoroutine() increments expectedGoexits only when called on the
// iteration's body goroutine (guarded by bodyGoroutineID) before runtime.Goexit(),
// executeIteration records bodyGoroutineID on the body goroutine before runScenario,
// no other function in scope calls runtime.Goexit() directly, and BOTH runBody's
// inner defer and runOneCleanup's defer check expectedGoexits for bare Goexit.
func checkBareGoexitCheckedViaExpectedCount(f *ast.File) (bool, string) {
	eg := findMethod(f, "T", "exitGoroutine")
	if eg == nil {
		return false, "T.exitGoroutine not found"
	}
	r := recvName(eg)
	guardedAddIdx, goexitIdx := -1, -1
	unguardedAdd := false
	for i, st := range eg.Body.List {
		s := syntax(st)
		if s == "runtime.Goexit()" {
			goexitIdx = i
			continue
		}
		if ifs, ok := st.(*ast.IfStmt); ok &&
			stmtsContainExact(ifs.Body.List, r+".iter.expectedGoexits.Add(1)") {
			if as, ok := ifs.Init.(*ast.AssignStmt); ok && len(as.Lhs) == 1 && len(as.Rhs) == 1 && syntax(as.Rhs[0]) == "currentGoroutineID()" {
				gidVar := syntax(as.Lhs[0])
				terms := flattenBinaryOp(ifs.Cond, token.LAND)
				loadExpr := r + ".iter.bodyGoroutineID.Load()"
				nonZeroOK := containsAll(terms, []string{gidVar + " != 0"}) || containsAll(terms, []string{"0 != " + gidVar})
				eqOK := containsAll(terms, []string{gidVar + " == " + loadExpr}) || containsAll(terms, []string{loadExpr + " == " + gidVar})
				if nonZeroOK && eqOK {
					guardedAddIdx = i
					continue
				}
			}
		}
		if stmtContainsExact(st, r+".iter.expectedGoexits.Add(1)") {
			unguardedAdd = true
		}
	}
	if guardedAddIdx < 0 || unguardedAdd || goexitIdx < guardedAddIdx {
		return false, fmt.Sprintf("T.exitGoroutine must gate expectedGoexits.Add(1) on bodyGoroutineID before runtime.Goexit() (guarded=%d unguarded=%v goexit=%d)",
			guardedAddIdx, unguardedAdd, goexitIdx)
	}
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		if recvBaseType(fn.Recv) == "T" && fn.Name.Name == "exitGoroutine" {
			continue
		}
		if strings.Contains(syntax(fn.Body), "runtime.Goexit()") {
			return false, fmt.Sprintf("%s calls runtime.Goexit() directly instead of exitGoroutine()", fn.Name.Name)
		}
	}

	execFn := findFunc(f, "executeIteration")
	if execFn == nil {
		return false, "executeIteration not found"
	}
	scenarioLit := findRunScenarioClosure(execFn)
	if scenarioLit == nil {
		return false, "runScenario closure not found in executeIteration"
	}
	var bodyGoLit *ast.FuncLit
	ast.Inspect(execFn, func(n ast.Node) bool {
		if bodyGoLit != nil {
			return false
		}
		gs, ok := n.(*ast.GoStmt)
		if !ok {
			return true
		}
		lit, ok := gs.Call.Fun.(*ast.FuncLit)
		if !ok || lit.Body == nil {
			return true
		}
		containsScenario := false
		ast.Inspect(lit.Body, func(inner ast.Node) bool {
			if inner == scenarioLit {
				containsScenario = true
				return false
			}
			return true
		})
		if containsScenario {
			bodyGoLit = lit
			return false
		}
		return true
	})
	if bodyGoLit == nil {
		return false, "body goroutine closure containing runScenario not found in executeIteration"
	}
	bodySrc := syntax(bodyGoLit.Body)
	storeGIDIdx := strings.Index(bodySrc, "iter.bodyGoroutineID.Store(currentGoroutineID())")
	runScenarioIdx := strings.Index(bodySrc, "runScenario(")
	if storeGIDIdx < 0 || runScenarioIdx < storeGIDIdx {
		return false, "executeIteration body goroutine must store iter.bodyGoroutineID before runScenario"
	}
	foundInnerBareCheck := false
	ast.Inspect(scenarioLit, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		terms := flattenBinaryOp(ifs.Cond, token.LAND)
		if containsAll(terms, []string{"!scenarioDone", "iter.expectedGoexits.Load() == beforeGoexits"}) &&
			strings.Contains(syntax(ifs.Body), "iter.recordFailure(") {
			foundInnerBareCheck = true
			return false
		}
		return true
	})
	if !foundInnerBareCheck {
		return false, "runBody inner defer missing !scenarioDone && iter.expectedGoexits.Load() == beforeGoexits check"
	}

	one := findMethod(f, "iterState", "runOneCleanup")
	if one == nil {
		return false, "iterState.runOneCleanup not found"
	}
	ro := recvName(one)
	foundCleanupBareCheck := false
	ast.Inspect(one, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		terms := flattenBinaryOp(ifs.Cond, token.LAND)
		if containsAll(terms, []string{"!completed", ro + ".expectedGoexits.Load() == beforeGoexits"}) &&
			strings.Contains(syntax(ifs.Body), ro+".recordFailure(") {
			foundCleanupBareCheck = true
			return false
		}
		return true
	})
	if !foundCleanupBareCheck {
		return false, "runOneCleanup defer missing !completed && expectedGoexits == beforeGoexits bare-Goexit check"
	}
	return true, ""
}

// Fact 15: ContractPanicStoredBeforePanic
// Checks decideChooser, recordWatermark, runOnStallCallback, and BOTH return paths of executeIteration.
func checkContractPanicStoredBeforePanic(f *ast.File) (bool, string) {
	dc := findMethod(f, "iterState", "decideChooser")
	rw := findMethod(f, "T", "recordWatermark")
	ros := findFunc(f, "runOnStallCallback")
	ex := findFunc(f, "executeIteration")
	if dc == nil || rw == nil || ros == nil || ex == nil {
		return false, "decideChooser, recordWatermark, runOnStallCallback, or executeIteration not found"
	}
	checkCASBeforePanic := func(src string) bool {
		casIdx := strings.Index(src, "contractPanic.CompareAndSwap(nil,")
		panicIdx := strings.Index(src, "panic(apiContractPanic{")
		return casIdx >= 0 && panicIdx > casIdx
	}
	if !checkCASBeforePanic(syntax(dc)) {
		return false, "decideChooser must CompareAndSwap contractPanic before panic(apiContractPanic)"
	}
	if !checkCASBeforePanic(syntax(rw)) {
		return false, "recordWatermark must CompareAndSwap contractPanic before panic(apiContractPanic)"
	}
	if !strings.Contains(syntax(ros), "iter.contractPanic.CompareAndSwap(nil,") {
		return false, "runOnStallCallback must store apiContractPanic into iter.contractPanic"
	}
	// Verify BOTH exit paths of executeIteration check iter.contractPanic.Load() and panic(*msg).
	repanicChecks := 0
	ast.Inspect(ex, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		if strings.Contains(syntax(ifs.Init), "iter.contractPanic.Load()") &&
			syntax(ifs.Cond) == "msg != nil" &&
			stmtsContainExact(ifs.Body.List, "panic(*msg)") {
			repanicChecks++
		}
		return true
	})
	if repanicChecks < 2 {
		return false, fmt.Sprintf("executeIteration must re-panic iter.contractPanic on both unrecovered and normal return paths (found %d, want >= 2)", repanicChecks)
	}
	return true, ""
}

// Fact 16: CollectIterResultFailureBeatsSkip
func checkCollectIterResultFailureBeatsSkip(f *ast.File) (bool, string) {
	fn := findFunc(f, "collectIterResult")
	if fn == nil {
		return false, "collectIterResult not found"
	}
	found := false
	ast.Inspect(fn, func(n ast.Node) bool {
		kv, ok := n.(*ast.KeyValueExpr)
		if !ok || syntax(kv.Key) != "skipped" {
			return true
		}
		terms := flattenBinaryOp(kv.Value, token.LAND)
		if containsAll(terms, []string{"iter.skipped.Load()", "!iter.failed.Load()"}) {
			found = true
			return false
		}
		return true
	})
	if !found {
		return false, "collectIterResult must compute skipped as iter.skipped.Load() && !iter.failed.Load()"
	}
	return true, ""
}

// Fact 17: RunCleanupsResumesOnPanicOrGoexit
func checkRunCleanupsResumesOnPanicOrGoexit(f *ast.File) (bool, string) {
	fn := findMethod(f, "iterState", "runCleanups")
	if fn == nil {
		return false, "iterState.runCleanups not found"
	}
	r := recvName(fn)
	hasDeferResume := false
	for _, st := range fn.Body.List {
		ds, ok := st.(*ast.DeferStmt)
		if !ok {
			continue
		}
		s := syntax(ds)
		if strings.Contains(s, "len("+r+".cleanups) > 0") && strings.Contains(s, r+".runCleanups(") {
			hasDeferResume = true
		}
	}
	if !hasDeferResume {
		return false, "iterState.runCleanups missing deferred recursive continuation for remaining cleanups"
	}
	return true, ""
}

// ---------------------------------------------------------------------------
// Generic AST Helpers
// ---------------------------------------------------------------------------

func syntax(node ast.Node) string {
	var buf bytes.Buffer
	if node == nil || format.Node(&buf, token.NewFileSet(), node) != nil {
		return ""
	}
	return buf.String()
}

func flattenBinaryOp(e ast.Expr, op token.Token) []string {
	if p, ok := e.(*ast.ParenExpr); ok {
		return flattenBinaryOp(p.X, op)
	}
	if be, ok := e.(*ast.BinaryExpr); ok && be.Op == op {
		return append(flattenBinaryOp(be.X, op), flattenBinaryOp(be.Y, op)...)
	}
	return []string{syntax(e)}
}

func containsAll(haystack, needles []string) bool {
	for _, n := range needles {
		found := false
		for _, h := range haystack {
			if h == n {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func findRunScenarioClosure(fn *ast.FuncDecl) *ast.FuncLit {
	var scenarioLit *ast.FuncLit
	ast.Inspect(fn, func(n ast.Node) bool {
		if scenarioLit != nil {
			return false
		}
		lit, ok := n.(*ast.FuncLit)
		if !ok || lit.Body == nil {
			return true
		}
		for _, st := range lit.Body.List {
			if strings.HasPrefix(syntax(st), "runScenario(") {
				scenarioLit = lit
				return false
			}
		}
		return true
	})
	return scenarioLit
}

func findFunc(file *ast.File, name string) *ast.FuncDecl {
	if file == nil {
		return nil
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && fn.Name.Name == name {
			return fn
		}
	}
	return nil
}

func findMethod(file *ast.File, recvType, name string) *ast.FuncDecl {
	if file == nil {
		return nil
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != name || fn.Recv == nil || len(fn.Recv.List) == 0 {
			continue
		}
		if recvBaseType(fn.Recv) == recvType {
			return fn
		}
	}
	return nil
}

func recvBaseType(fl *ast.FieldList) string {
	if fl == nil || len(fl.List) == 0 {
		return ""
	}
	t := fl.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	if id, ok := t.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

func recvName(fn *ast.FuncDecl) string {
	if fn == nil || fn.Recv == nil || len(fn.Recv.List) == 0 || len(fn.Recv.List[0].Names) == 0 {
		return ""
	}
	return fn.Recv.List[0].Names[0].Name
}

func findMuCriticalSections(stmts []ast.Stmt, muExpr string) [][]ast.Stmt {
	var out [][]ast.Stmt
	lockCall := muExpr + ".Lock()"
	unlockCall := muExpr + ".Unlock()"
	deferUnlock := "defer " + unlockCall

	for i := 0; i < len(stmts); i++ {
		if syntax(stmts[i]) == lockCall {
			if i+1 < len(stmts) && syntax(stmts[i+1]) == deferUnlock {
				out = append(out, stmts[i+2:])
				return out
			}
			end := -1
			for j := i + 1; j < len(stmts); j++ {
				if syntax(stmts[j]) == unlockCall {
					end = j
					break
				}
			}
			if end > i {
				out = append(out, stmts[i+1:end])
				i = end
				continue
			}
			// Fallback: if unlock happens only inside branches, include the remainder
			// so leaf-lock checks cannot miss nested lock acquisitions.
			out = append(out, stmts[i+1:])
			return out
		}
		switch s := stmts[i].(type) {
		case *ast.ForStmt:
			if s.Body != nil {
				out = append(out, findMuCriticalSections(s.Body.List, muExpr)...)
			}
		case *ast.RangeStmt:
			if s.Body != nil {
				out = append(out, findMuCriticalSections(s.Body.List, muExpr)...)
			}
		case *ast.IfStmt:
			if s.Body != nil {
				out = append(out, findMuCriticalSections(s.Body.List, muExpr)...)
			}
			if eb, ok := s.Else.(*ast.BlockStmt); ok {
				out = append(out, findMuCriticalSections(eb.List, muExpr)...)
			} else if ei, ok := s.Else.(*ast.IfStmt); ok {
				out = append(out, findMuCriticalSections([]ast.Stmt{ei}, muExpr)...)
			}
		}
	}
	return out
}

func stmtContainsExact(st ast.Stmt, target string) bool {
	found := false
	ast.Inspect(st, func(n ast.Node) bool {
		if found {
			return false
		}
		if s, ok := n.(ast.Stmt); ok && syntax(s) == target {
			found = true
			return false
		}
		return true
	})
	return found
}

func stmtsContainExact(stmts []ast.Stmt, target string) bool {
	for _, st := range stmts {
		if stmtContainsExact(st, target) {
			return true
		}
	}
	return false
}

func stmtHasReturn(st ast.Stmt) bool {
	found := false
	ast.Inspect(st, func(n ast.Node) bool {
		if found {
			return false
		}
		if _, ok := n.(*ast.ReturnStmt); ok {
			found = true
			return false
		}
		return true
	})
	return found
}

func blockHasReturn(b *ast.BlockStmt) bool {
	if b == nil {
		return false
	}
	for _, st := range b.List {
		if stmtHasReturn(st) {
			return true
		}
	}
	return false
}
