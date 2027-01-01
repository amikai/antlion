package main

import (
	"bytes"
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
)

const staticcheckPkg = "honnef.co/go/tools/cmd/staticcheck@v0.8.2"
const staticcheckChecks = "SA*,U1000,-SA1019,-SA4000,-SA6005"

var unixGOOS = map[string]bool{
	"aix":       true,
	"android":   true,
	"darwin":    true,
	"dragonfly": true,
	"freebsd":   true,
	"hurd":      true,
	"illumos":   true,
	"ios":       true,
	"linux":     true,
	"netbsd":    true,
	"openbsd":   true,
	"solaris":   true,
}

var knownOS = map[string]bool{
	"aix":       true,
	"android":   true,
	"darwin":    true,
	"dragonfly": true,
	"freebsd":   true,
	"hurd":      true,
	"illumos":   true,
	"ios":       true,
	"js":        true,
	"linux":     true,
	"nacl":      true,
	"netbsd":    true,
	"openbsd":   true,
	"plan9":     true,
	"solaris":   true,
	"wasip1":    true,
	"windows":   true,
	"zos":       true,
}

var knownArch = map[string]bool{
	"386":         true,
	"amd64":       true,
	"amd64p32":    true,
	"arm":         true,
	"armbe":       true,
	"arm64":       true,
	"arm64be":     true,
	"loong64":     true,
	"mips":        true,
	"mipsle":      true,
	"mips64":      true,
	"mips64le":    true,
	"mips64p32":   true,
	"mips64p32le": true,
	"ppc":         true,
	"ppc64":       true,
	"ppc64le":     true,
	"riscv":       true,
	"riscv64":     true,
	"s390":        true,
	"s390x":       true,
	"sparc":       true,
	"sparc64":     true,
	"wasm":        true,
}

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
	stdTrue := make(map[string]bool)
	stdTrue[runtime.GOOS] = true
	stdTrue[runtime.GOARCH] = true
	if unixGOOS[runtime.GOOS] {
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
	return standardTags[tag] || knownOS[tag] || knownArch[tag] || strings.HasPrefix(tag, "go1.")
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
	tagSet := make(map[string]bool)

	err := filepath.WalkDir(modDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if path != modDir {
			name := d.Name()
			if strings.HasPrefix(name, ".") || name == "testdata" || name == "vendor" {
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

		var nonTest, testOnly []constraintInfo
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") {
				continue
			}
			full := filepath.Join(path, ent.Name())
			expr, hasExpr, err := parseFileConstraint(full)
			if err != nil {
				return fmt.Errorf("parse build constraint in %s: %w", full, err)
			}
			ci := constraintInfo{expr: expr, hasExpr: hasExpr}
			if strings.HasSuffix(ent.Name(), "_test.go") {
				testOnly = append(testOnly, ci)
			} else {
				nonTest = append(nonTest, ci)
			}
		}

		collectGroupTags(filterNonIgnored(nonTest), env, tagSet)
		collectGroupTags(filterNonIgnored(testOnly), env, tagSet)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(tagSet) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(tagSet))
	for tag := range tagSet {
		out = append(out, tag)
	}
	slices.Sort(out)
	return out, nil
}

type constraintInfo struct {
	expr    constraint.Expr
	hasExpr bool
}

func collectGroupTags(candidates []constraintInfo, env buildEnv, tagSet map[string]bool) {
	if len(candidates) == 0 {
		return
	}
	for _, ci := range candidates {
		if !ci.hasExpr || ci.expr.Eval(func(tag string) bool { return env.stdTrue[tag] }) {
			return
		}
	}
	for _, ci := range candidates {
		tags, ok := satisfyCustomTags(ci.expr, env)
		if !ok {
			continue
		}
		for _, tag := range tags {
			tagSet[tag] = true
		}
	}
}

func filterNonIgnored(files []constraintInfo) []constraintInfo {
	var out []constraintInfo
	for _, ci := range files {
		if ci.hasExpr && isIgnoreExpr(ci.expr) {
			continue
		}
		out = append(out, ci)
	}
	return out
}

func isIgnoreExpr(expr constraint.Expr) bool {
	tag, ok := expr.(*constraint.TagExpr)
	return ok && tag.Tag == "ignore"
}

func parseFileConstraint(path string) (constraint.Expr, bool, error) {
	fset := token.NewFileSet()
	af, err := parser.ParseFile(fset, path, nil, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return nil, false, err
	}
	var (
		goBuild constraint.Expr
		hasGo   bool
		plus    []constraint.Expr
	)
	for _, cg := range af.Comments {
		if cg.End() > af.Package {
			break
		}
		for _, c := range cg.List {
			if !strings.HasPrefix(c.Text, "//") {
				continue
			}
			line := strings.TrimSpace(c.Text)
			if constraint.IsGoBuild(line) {
				expr, err := constraint.Parse(line)
				if err != nil {
					return nil, false, err
				}
				goBuild = expr
				hasGo = true
				continue
			}
			if constraint.IsPlusBuild(line) {
				expr, err := constraint.Parse(line)
				if err != nil {
					return nil, false, err
				}
				plus = append(plus, expr)
			}
		}
	}
	var (
		explicit    constraint.Expr
		hasExplicit bool
	)
	if hasGo {
		explicit = goBuild
		hasExplicit = true
	} else if len(plus) > 0 {
		combined := plus[0]
		for _, next := range plus[1:] {
			combined = &constraint.AndExpr{X: combined, Y: next}
		}
		explicit = combined
		hasExplicit = true
	}
	if hasExplicit && isIgnoreExpr(explicit) {
		return explicit, true, nil
	}

	implicit, hasImplicit := filenameConstraint(path)
	switch {
	case hasExplicit && hasImplicit:
		return &constraint.AndExpr{X: explicit, Y: implicit}, true, nil
	case hasExplicit:
		return explicit, true, nil
	case hasImplicit:
		return implicit, true, nil
	default:
		return nil, false, nil
	}
}

func filenameConstraint(path string) (constraint.Expr, bool) {
	base := filepath.Base(path)
	stem, _, _ := strings.Cut(base, ".")
	i := strings.Index(stem, "_")
	if i < 0 {
		return nil, false
	}
	stem = stem[i:]

	l := strings.Split(stem, "_")
	if n := len(l); n > 0 && l[n-1] == "test" {
		l = l[:n-1]
	}
	n := len(l)
	if n >= 2 && knownOS[l[n-2]] && knownArch[l[n-1]] {
		return &constraint.AndExpr{
			X: &constraint.TagExpr{Tag: l[n-2]},
			Y: &constraint.TagExpr{Tag: l[n-1]},
		}, true
	}
	if n >= 1 && (knownOS[l[n-1]] || knownArch[l[n-1]]) {
		return &constraint.TagExpr{Tag: l[n-1]}, true
	}
	return nil, false
}

func satisfyCustomTags(expr constraint.Expr, env buildEnv) ([]string, bool) {
	tags, ok := collectCustomTags(expr, env)
	if !ok || len(tags) == 0 {
		return nil, false
	}
	tagSet := make(map[string]bool, len(tags))
	for _, tag := range tags {
		tagSet[tag] = true
	}
	if !expr.Eval(func(tag string) bool { return env.stdTrue[tag] || tagSet[tag] }) {
		return nil, false
	}
	return tags, true
}

func collectCustomTags(expr constraint.Expr, env buildEnv) ([]string, bool) {
	switch e := expr.(type) {
	case *constraint.TagExpr:
		if isStandardTag(e.Tag) {
			return nil, env.stdTrue[e.Tag]
		}
		return []string{e.Tag}, true
	case *constraint.NotExpr:
		if tag, ok := e.X.(*constraint.TagExpr); ok {
			if isStandardTag(tag.Tag) {
				return nil, !env.stdTrue[tag.Tag]
			}
			return nil, true
		}
		return nil, e.Eval(func(tag string) bool { return env.stdTrue[tag] })
	case *constraint.AndExpr:
		left, okL := collectCustomTags(e.X, env)
		right, okR := collectCustomTags(e.Y, env)
		if !okL || !okR {
			return nil, false
		}
		return unionSorted(left, right), true
	case *constraint.OrExpr:
		left, okL := collectCustomTags(e.X, env)
		right, okR := collectCustomTags(e.Y, env)
		switch {
		case okL && okR:
			if len(right) < len(left) {
				return right, true
			}
			return left, true
		case okL:
			return left, true
		case okR:
			return right, true
		default:
			return nil, false
		}
	default:
		return nil, false
	}
}

func unionSorted(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range b {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}

func checkModule(ctx context.Context, mod moduleTarget, cfg config) moduleResult {
	testArgs := []string{"test"}
	if len(mod.tags) > 0 {
		testArgs = append(testArgs, "-tags="+strings.Join(mod.tags, ","))
	}
	if cfg.compileOnly {
		outDir, err := os.MkdirTemp("", "antlion-upstreamcheck-*")
		if err != nil {
			return moduleResult{
				target: mod,
				err:    fmt.Errorf("create temp dir for test binaries: %w", err),
			}
		}
		defer os.RemoveAll(outDir)
		testArgs = append(testArgs, "-c", "-vet=all", "-o", outDir+string(filepath.Separator), "./...")
	} else {
		testArgs = append(testArgs, "-vet=all", "-count=1", "./...")
	}

	out, err := runCommand(ctx, mod.dir, "go", testArgs...)
	if err != nil {
		return moduleResult{
			target: mod,
			err:    fmt.Errorf("go %s: %w", strings.Join(testArgs, " "), err),
			output: out,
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
