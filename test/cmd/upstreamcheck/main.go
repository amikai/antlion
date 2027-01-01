package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"math/bits"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/checkscope"
)

const staticcheckPkg = "honnef.co/go/tools/cmd/staticcheck@v0.8.2"
const staticcheckChecks = "SA*,U1000,-SA1019,-SA4000,-SA6005"

var standardTags = map[string]bool{
	"unix":             true,
	"cgo":              true,
	"race":             true,
	"msan":             true,
	"asan":             true,
	"gc":               true,
	"gccgo":            true,
	"ignore":           true,
	"antlion_deadlock": true,
	"tlareplay":        true,
	"mutation":         true,
}

type buildEnv struct {
	stdTrue map[string]bool
}

type moduleTarget struct {
	name string
	dir  string
	tags []string
}

type moduleResult struct {
	target moduleTarget
	err    error
	output string
}

type config struct {
	root        string
	jobs        int
	compileOnly bool
	staticcheck bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "upstreamcheck: %v\n", err)
		return 2
	}

	repoRoot := cfg.root
	if repoRoot == "" {
		repoRoot, err = resolveRepoRoot()
		if err != nil {
			fmt.Fprintf(stderr, "upstreamcheck: %v\n", err)
			return 1
		}
	} else {
		repoRoot, err = canonicalRepoRoot(repoRoot)
		if err != nil {
			fmt.Fprintf(stderr, "upstreamcheck: %v\n", err)
			return 1
		}
	}

	env := currentBuildEnv()
	modules, err := discoverModules(repoRoot, env)
	if err != nil {
		fmt.Fprintf(stderr, "upstreamcheck: %v\n", err)
		return 1
	}

	workers := min(cfg.jobs, len(modules))
	results := make([]moduleResult, len(modules))
	jobsCh := make(chan int, len(modules))
	for i := range modules {
		jobsCh <- i
	}
	close(jobsCh)

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobsCh {
				results[idx] = checkModule(ctx, modules[idx], cfg)
			}
		}()
	}
	wg.Wait()

	failed := 0
	for _, res := range results {
		tagInfo := ""
		if len(res.target.tags) > 0 {
			tagInfo = " (tags=" + strings.Join(res.target.tags, ",") + ")"
		}
		if res.err != nil {
			failed++
			fmt.Fprintf(stdout, "[FAIL] %s%s\n", res.target.name, tagInfo)
			fmt.Fprintf(stderr, "upstreamcheck: %s%s: %v\n", res.target.name, tagInfo, res.err)
			if out := strings.TrimSpace(res.output); out != "" {
				fmt.Fprintf(stderr, "%s\n", out)
			}
			continue
		}
		fmt.Fprintf(stdout, "[ok] %s%s\n", res.target.name, tagInfo)
	}
	if failed > 0 {
		fmt.Fprintf(stderr, "upstreamcheck: %d/%d modules failed\n", failed, len(results))
		return 1
	}
	fmt.Fprintf(stdout, "upstreamcheck: %d/%d modules passed\n", len(results), len(results))
	return 0
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	defaultJobs := min(max(runtime.NumCPU()/2, 1), 4)
	fs := flag.NewFlagSet("upstreamcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg config
	fs.StringVar(&cfg.root, "root", "", "repository root containing go.mod and test/go.mod")
	fs.IntVar(&cfg.jobs, "jobs", defaultJobs, "number of modules to check in parallel")
	fs.BoolVar(&cfg.compileOnly, "compile-only", false, "compile and vet all packages and tests without running tests")
	fs.BoolVar(&cfg.staticcheck, "staticcheck", false, "also run staticcheck on each module")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	if cfg.jobs < 1 {
		return config{}, fmt.Errorf("invalid -jobs %d: must be >= 1", cfg.jobs)
	}
	return cfg, nil
}

func currentBuildEnv() buildEnv {
	goos := cmp.Or(os.Getenv("GOOS"), build.Default.GOOS)
	goarch := cmp.Or(os.Getenv("GOARCH"), build.Default.GOARCH)
	stdTrue := make(map[string]bool)
	stdTrue[goos] = true
	stdTrue[goarch] = true
	if checkscope.UnixOS[goos] {
		stdTrue["unix"] = true
	}
	if build.Default.Compiler != "" {
		stdTrue[build.Default.Compiler] = true
	}
	if build.Default.CgoEnabled {
		stdTrue["cgo"] = true
	}
	for _, tag := range build.Default.ReleaseTags {
		stdTrue[tag] = true
	}
	return buildEnv{stdTrue: stdTrue}
}

func isStandardTag(tag string) bool {
	return standardTags[tag] || checkscope.KnownOS[tag] || checkscope.KnownArch[tag] || strings.HasPrefix(tag, "go1.")
}

func discoverModules(repoRoot string, env buildEnv) ([]moduleTarget, error) {
	upstreamDir := filepath.Join(repoRoot, "test", "upstream")
	entries, err := os.ReadDir(upstreamDir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", upstreamDir, err)
	}

	var modules []moduleTarget
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		modDir := filepath.Join(upstreamDir, ent.Name())
		info, err := os.Stat(filepath.Join(modDir, "go.mod"))
		if err != nil || info.IsDir() {
			continue
		}
		tags, err := detectCustomTags(modDir, env)
		if err != nil {
			return nil, fmt.Errorf("detect build tags in %s: %w", ent.Name(), err)
		}
		modules = append(modules, moduleTarget{
			name: ent.Name(),
			dir:  modDir,
			tags: tags,
		})
	}
	slices.SortFunc(modules, func(a, b moduleTarget) int {
		return strings.Compare(a.name, b.name)
	})
	if len(modules) == 0 {
		return nil, fmt.Errorf("no nested go.mod modules found under %s", upstreamDir)
	}
	return modules, nil
}

func detectCustomTags(modDir string, env buildEnv) ([]string, error) {
	var units [][]constraint.Expr

	err := filepath.WalkDir(modDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if path != modDir {
			name := d.Name()
			if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor" {
				return filepath.SkipDir
			}
			if info, statErr := os.Stat(filepath.Join(path, "go.mod")); statErr == nil && !info.IsDir() {
				return filepath.SkipDir
			}
		}

		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}

		var nonTest, internalTest, externalTest []constraint.Expr
		fset := token.NewFileSet()
		for _, ent := range entries {
			name := ent.Name()
			if strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".go") {
				continue
			}
			full := filepath.Join(path, name)
			info, statErr := os.Stat(full)
			if statErr != nil || info.IsDir() {
				continue
			}
			raw, readErr := os.ReadFile(full)
			if readErr != nil {
				return fmt.Errorf("read %s: %w", full, readErr)
			}
			expr, cErr := checkscope.EffectiveBuildConstraintExpr(name, raw)
			if cErr != nil {
				return fmt.Errorf("parse build constraint in %s: %w", full, cErr)
			}
			if expr != nil && !checkscope.SatisfiableWithoutIgnore(expr) {
				continue
			}
			af, pErr := parser.ParseFile(fset, full, raw, parser.PackageClauseOnly)
			if pErr != nil {
				return fmt.Errorf("parse package clause in %s: %w", full, pErr)
			}
			if af.Name != nil && af.Name.Name == "documentation" {
				continue
			}
			if !strings.HasSuffix(name, "_test.go") {
				nonTest = append(nonTest, expr)
			} else if af.Name != nil && strings.HasSuffix(af.Name.Name, "_test") {
				externalTest = append(externalTest, expr)
			} else {
				internalTest = append(internalTest, expr)
			}
		}

		if len(nonTest) > 0 {
			units = append(units, nonTest)
		}
		if len(internalTest) > 0 {
			units = append(units, internalTest)
		}
		if len(externalTest) > 0 {
			units = append(units, externalTest)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return solveCustomTags(units, env), nil
}

func exprCustomTags(expr constraint.Expr) []string {
	var out []string
	for _, t := range checkscope.CollectExprTags(expr) {
		if !isStandardTag(t) {
			out = append(out, t)
		}
	}
	return out
}

func satisfiableInEnv(expr constraint.Expr, env buildEnv) ([]string, bool) {
	if expr == nil {
		return nil, true
	}
	if expr.Eval(func(tag string) bool { return env.stdTrue[tag] }) {
		return nil, true
	}
	customs := exprCustomTags(expr)
	if len(customs) == 0 {
		return nil, false
	}
	if len(customs) > 14 {
		customs = customs[:14]
	}
	var best []string
	limit := 1 << len(customs)
	for mask := 1; mask < limit; mask++ {
		if best != nil && bits.OnesCount(uint(mask)) > len(best) {
			continue
		}
		ok := expr.Eval(func(tag string) bool {
			if isStandardTag(tag) {
				return env.stdTrue[tag]
			}
			idx := slices.Index(customs, tag)
			return idx >= 0 && ((mask>>idx)&1 != 0)
		})
		if !ok {
			continue
		}
		var cand []string
		for i, t := range customs {
			if (mask>>i)&1 != 0 {
				cand = append(cand, t)
			}
		}
		if best == nil || len(cand) < len(best) || (len(cand) == len(best) && slices.Compare(cand, best) < 0) {
			best = cand
		}
	}
	return best, best != nil
}

func unitActiveWithTags(unit []constraint.Expr, env buildEnv, active map[string]bool) bool {
	for _, expr := range unit {
		if expr == nil || expr.Eval(func(tag string) bool {
			if isStandardTag(tag) {
				return env.stdTrue[tag]
			}
			return active[tag]
		}) {
			return true
		}
	}
	return false
}

func solveCustomTags(units [][]constraint.Expr, env buildEnv) []string {
	var defaultActive [][]constraint.Expr
	var needsTag [][]constraint.Expr
	candSet := map[string]bool{}

	for _, u := range units {
		var satisfiable []constraint.Expr
		for _, expr := range u {
			if _, ok := satisfiableInEnv(expr, env); ok {
				satisfiable = append(satisfiable, expr)
			}
		}
		if len(satisfiable) == 0 {
			continue
		}
		if unitActiveWithTags(satisfiable, env, nil) {
			defaultActive = append(defaultActive, satisfiable)
			continue
		}
		needsTag = append(needsTag, satisfiable)
		for _, expr := range satisfiable {
			for _, t := range exprCustomTags(expr) {
				candSet[t] = true
			}
		}
	}
	if len(needsTag) == 0 || len(candSet) == 0 {
		return nil
	}

	candTags := make([]string, 0, len(candSet))
	for t := range candSet {
		candTags = append(candTags, t)
	}
	slices.Sort(candTags)

	if len(candTags) <= 14 {
		bestCount := 0
		var bestTags []string
		limit := 1 << len(candTags)
		set := make(map[string]bool, len(candTags))
		for mask := 1; mask < limit; mask++ {
			clear(set)
			var cur []string
			for i, t := range candTags {
				if (mask>>i)&1 != 0 {
					set[t] = true
					cur = append(cur, t)
				}
			}
			keepsDefaults := true
			for _, du := range defaultActive {
				if !unitActiveWithTags(du, env, set) {
					keepsDefaults = false
					break
				}
			}
			if !keepsDefaults {
				continue
			}
			satCount := 0
			for _, nu := range needsTag {
				if unitActiveWithTags(nu, env, set) {
					satCount++
				}
			}
			if satCount == 0 {
				continue
			}
			if satCount > bestCount ||
				(satCount == bestCount && (len(cur) < len(bestTags) ||
					(len(cur) == len(bestTags) && slices.Compare(cur, bestTags) < 0))) {
				bestCount = satCount
				bestTags = cur
			}
		}
		return bestTags
	}

	chosen := map[string]bool{}
	var satisfiedUnits [][]constraint.Expr
	for _, nu := range needsTag {
		if unitActiveWithTags(nu, env, chosen) {
			satisfiedUnits = append(satisfiedUnits, nu)
			continue
		}
		for _, expr := range nu {
			minTags, ok := satisfiableInEnv(expr, env)
			if !ok {
				continue
			}
			trial := make(map[string]bool, len(chosen)+len(minTags))
			for k := range chosen {
				trial[k] = true
			}
			for _, t := range minTags {
				trial[t] = true
			}
			conflict := false
			for _, prev := range defaultActive {
				if !unitActiveWithTags(prev, env, trial) {
					conflict = true
					break
				}
			}
			if !conflict {
				for _, prev := range satisfiedUnits {
					if !unitActiveWithTags(prev, env, trial) {
						conflict = true
						break
					}
				}
			}
			if !conflict && unitActiveWithTags(nu, env, trial) {
				chosen = trial
				satisfiedUnits = append(satisfiedUnits, nu)
				break
			}
		}
	}
	if len(chosen) == 0 {
		return nil
	}
	out := make([]string, 0, len(chosen))
	for t := range chosen {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}

func checkModule(ctx context.Context, mod moduleTarget, cfg config) moduleResult {
	var tagArg string
	if len(mod.tags) > 0 {
		tagArg = "-tags=" + strings.Join(mod.tags, ",")
	}
	if cfg.compileOnly {
		listArgs := []string{"list"}
		if tagArg != "" {
			listArgs = append(listArgs, tagArg)
		}
		listArgs = append(listArgs, "./...")
		listStdout, listStderr, err := runCommandSplit(ctx, mod.dir, "go", listArgs...)
		if err != nil {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("go %s: %w", strings.Join(listArgs, " "), err),
				output: strings.TrimSpace(listStdout + "\n" + listStderr),
			}
		}
		var pkgs []string
		for line := range strings.SplitSeq(listStdout, "\n") {
			if pkg := strings.TrimSpace(line); pkg != "" {
				pkgs = append(pkgs, pkg)
			}
		}
		if len(pkgs) == 0 {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("go %s matched 0 packages", strings.Join(listArgs, " ")),
				output: strings.TrimSpace(listStderr),
			}
		}
		outDir, err := os.MkdirTemp("", "antlion-upstreamcheck-*")
		if err != nil {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("create temp dir for test binaries: %w", err),
			}
		}
		defer os.RemoveAll(outDir)
		for i, pkg := range pkgs {
			binPath := filepath.Join(outDir, fmt.Sprintf("pkg-%d.test", i))
			cArgs := []string{"test"}
			if tagArg != "" {
				cArgs = append(cArgs, tagArg)
			}
			cArgs = append(cArgs, "-c", "-vet=all", "-o", binPath, pkg)
			out, err := runCommand(ctx, mod.dir, "go", cArgs...)
			if err != nil {
				return moduleResult{
					target: mod,
					err:    fmt.Errorf("go %s: %w", strings.Join(cArgs, " "), err),
					output: out,
				}
			}
		}
	} else {
		testArgs := []string{"test"}
		if tagArg != "" {
			testArgs = append(testArgs, tagArg)
		}
		testArgs = append(testArgs, "-vet=all", "-count=1", "./...")
		out, err := runCommand(ctx, mod.dir, "go", testArgs...)
		if err != nil {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("go %s: %w", strings.Join(testArgs, " "), err),
				output: out,
			}
		}
	}

	if cfg.staticcheck {
		scArgs := []string{"run", staticcheckPkg, "-checks", staticcheckChecks}
		if len(mod.tags) > 0 {
			scArgs = append(scArgs, "-tags", strings.Join(mod.tags, ","))
		}
		scArgs = append(scArgs, "./...")
		scOut, scErr := runCommand(ctx, mod.dir, "go", scArgs...)
		if scErr != nil {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("go %s: %w", strings.Join(scArgs, " "), scErr),
				output: scOut,
			}
		}
	}

	return moduleResult{target: mod}
}

func runCommand(ctx context.Context, dir, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = setEnv(setEnv(os.Environ(), "PWD", dir), "GOWORK", "off")
	cmd.Cancel = func() error {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = 5 * time.Second

	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func runCommandSplit(ctx context.Context, dir, name string, args ...string) (string, string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = setEnv(setEnv(os.Environ(), "PWD", dir), "GOWORK", "off")
	cmd.Cancel = func() error {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = 5 * time.Second

	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func resolveRepoRoot() (string, error) {
	if cwd, err := os.Getwd(); err == nil {
		if root, ok := findRepoRootFrom(cwd); ok {
			return canonicalRepoRoot(root)
		}
		if realCwd, err := filepath.EvalSymlinks(cwd); err == nil && realCwd != cwd {
			if root, ok := findRepoRootFrom(realCwd); ok {
				return canonicalRepoRoot(root)
			}
		}
	}

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("locate upstreamcheck source path")
	}
	return canonicalRepoRoot(filepath.Join(filepath.Dir(file), "..", "..", ".."))
}

func findRepoRootFrom(start string) (string, bool) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", false
	}
	for {
		if hasRepoMarkers(dir) {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

func hasRepoMarkers(dir string) bool {
	for _, rel := range []string{"go.mod", filepath.Join("test", "go.mod")} {
		info, err := os.Stat(filepath.Join(dir, rel))
		if err != nil || info.IsDir() {
			return false
		}
	}
	return true
}

func canonicalRepoRoot(root string) (string, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("abs repo root: %w", err)
	}
	realRoot, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("eval symlinks for repo root: %w", err)
	}
	for _, rel := range []string{"go.mod", filepath.Join("test", "go.mod")} {
		info, err := os.Stat(filepath.Join(realRoot, rel))
		if err != nil {
			return "", fmt.Errorf("expected %s under %s: %w", rel, realRoot, err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("expected %s under %s to be a file", rel, realRoot)
		}
	}
	return realRoot, nil
}

func setEnv(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, kv)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}
