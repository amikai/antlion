package checkscope

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

type Scope struct {
	Dir     string
	Include []string
	Exclude []string
	SHA256  string
}

var knownOS = map[string]bool{
	"aix": true, "android": true, "darwin": true, "dragonfly": true,
	"freebsd": true, "hurd": true, "illumos": true, "ios": true,
	"js": true, "linux": true, "nacl": true, "netbsd": true,
	"openbsd": true, "plan9": true, "solaris": true, "wasip1": true,
	"windows": true, "zos": true,
}

var knownArch = map[string]bool{
	"386": true, "amd64": true, "amd64p32": true, "arm": true,
	"armbe": true, "arm64": true, "arm64be": true, "loong64": true,
	"mips": true, "mipsle": true, "mips64": true, "mips64le": true,
	"mips64p32": true, "mips64p32le": true, "ppc": true, "ppc64": true,
	"ppc64le": true, "riscv": true, "riscv64": true, "s390": true,
	"s390x": true, "sparc": true, "sparc64": true, "wasm": true,
}

func ResolvePaths(callerFile string) (repoRoot, skillDir string, err error) {
	if callerFile == "" {
		var ok bool
		_, callerFile, _, ok = runtime.Caller(1)
		if !ok {
			return "", "", fmt.Errorf("runtime.Caller unavailable")
		}
	}
	scriptsDir := filepath.Dir(callerFile)
	skillDir = filepath.Dir(scriptsDir)
	skillName := filepath.Base(skillDir)
	if cwd, cwdErr := os.Getwd(); cwdErr == nil {
		candSkill := filepath.Join(cwd, ".agents", "skills", skillName)
		if _, err1 := os.Stat(filepath.Join(cwd, "go.mod")); err1 == nil {
			if _, err2 := os.Stat(candSkill); err2 == nil {
				return cwd, candSkill, nil
			}
		}
	}
	repoRoot = filepath.Clean(filepath.Join(skillDir, "..", "..", ".."))
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		return "", "", fmt.Errorf("expected go.mod under %s: %w", repoRoot, err)
	}
	return repoRoot, skillDir, nil
}

func ResolveScopeFiles(repoRoot string, sc Scope) ([]string, error) {
	for _, pat := range sc.Include {
		if _, err := filepath.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("scope %s: invalid include glob %q: %w", sc.Dir, pat, err)
		}
	}
	for _, pat := range sc.Exclude {
		if _, err := filepath.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("scope %s: invalid exclude glob %q: %w", sc.Dir, pat, err)
		}
	}
	dirPath := filepath.Join(repoRoot, filepath.FromSlash(sc.Dir))
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, fmt.Errorf("read dir %s: %w", sc.Dir, err)
	}
	present := make(map[string]bool, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			present[e.Name()] = true
		}
	}
	for _, ex := range sc.Exclude {
		if !strings.ContainsAny(ex, "*?[") && !present[ex] {
			return nil, fmt.Errorf("scope %s: stale exclude %q does not exist", sc.Dir, ex)
		}
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		if len(sc.Include) > 0 {
			matched := false
			for _, pat := range sc.Include {
				if ok, _ := filepath.Match(pat, name); ok {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		excluded := false
		for _, pat := range sc.Exclude {
			if ok, _ := filepath.Match(pat, name); ok {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}
		files = append(files, name)
	}
	return files, nil
}

func EffectiveBuildConstraint(filename string, src []byte) (string, error) {
	explicit, err := parseExplicitConstraint(src)
	if err != nil {
		return "", err
	}
	implicit := implicitFilenameConstraint(filename)
	var combined constraint.Expr
	switch {
	case explicit != nil && implicit != nil:
		combined = &constraint.AndExpr{X: explicit, Y: implicit}
	case explicit != nil:
		combined = explicit
	case implicit != nil:
		combined = implicit
	default:
		return "", nil
	}
	return combined.String(), nil
}

func parseExplicitConstraint(src []byte) (constraint.Expr, error) {
	fset := token.NewFileSet()
	af, err := parser.ParseFile(fset, "", src, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return nil, err
	}
	var goBuildLines []string
	var plusBuildLines []string
	for _, cg := range af.Comments {
		if cg.Pos() >= af.Package {
			continue
		}
		for _, c := range cg.List {
			if constraint.IsGoBuild(c.Text) {
				goBuildLines = append(goBuildLines, c.Text)
			} else if constraint.IsPlusBuild(c.Text) {
				plusBuildLines = append(plusBuildLines, c.Text)
			}
		}
	}
	if len(goBuildLines) > 1 {
		return nil, fmt.Errorf("multiple //go:build lines found")
	}
	if len(goBuildLines) == 1 {
		return constraint.Parse(goBuildLines[0])
	}
	var combined constraint.Expr
	for _, line := range plusBuildLines {
		expr, err := constraint.Parse(line)
		if err != nil {
			return nil, err
		}
		if combined == nil {
			combined = expr
		} else {
			combined = &constraint.AndExpr{X: combined, Y: expr}
		}
	}
	return combined, nil
}

func implicitFilenameConstraint(filename string) constraint.Expr {
	base := filepath.Base(filename)
	name, _, _ := strings.Cut(base, ".")
	i := strings.Index(name, "_")
	if i < 0 {
		return nil
	}
	name = name[i:]
	l := strings.Split(name, "_")
	if len(l) > 0 && l[len(l)-1] == "test" {
		l = l[:len(l)-1]
	}
	n := len(l)
	if n >= 2 && knownOS[l[n-2]] && knownArch[l[n-1]] {
		return &constraint.AndExpr{
			X: &constraint.TagExpr{Tag: l[n-2]},
			Y: &constraint.TagExpr{Tag: l[n-1]},
		}
	}
	if n >= 1 && (knownOS[l[n-1]] || knownArch[l[n-1]]) {
		return &constraint.TagExpr{Tag: l[n-1]}
	}
	return nil
}

func ScopeDigest(repoRoot string, sc Scope, recvFilter map[string]bool) (string, error) {
	files, err := ResolveScopeFiles(repoRoot, sc)
	if err != nil {
		return "", err
	}
	dirPath := filepath.Join(repoRoot, filepath.FromSlash(sc.Dir))
	if recvFilter != nil {
		return filteredScopeDigest(sc.Dir, dirPath, files, recvFilter)
	}
	var pkgName string
	importSet := make(map[string]struct{})
	var decls []string
	nonDoc := 0

	for _, name := range files {
		fullPath := filepath.Join(dirPath, name)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return "", fmt.Errorf("read %s/%s: %w", sc.Dir, name, err)
		}
		src := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
		buildExpr, err := EffectiveBuildConstraint(name, src)
		if err != nil {
			return "", fmt.Errorf("build constraint %s/%s: %w", sc.Dir, name, err)
		}
		af, err := parser.ParseFile(token.NewFileSet(), fullPath, src, 0)
		if err != nil {
			return "", fmt.Errorf("parse %s/%s: %w", sc.Dir, name, err)
		}
		var nonImport []ast.Decl
		for _, d := range af.Decls {
			if gd, ok := d.(*ast.GenDecl); ok && gd.Tok == token.IMPORT {
				continue
			}
			nonImport = append(nonImport, d)
		}
		if len(nonImport) == 0 && len(af.Imports) == 0 && buildExpr == "" {
			continue
		}
		nonDoc++
		if pkgName == "" {
			pkgName = af.Name.Name
		} else if pkgName != af.Name.Name {
			return "", fmt.Errorf("scope %s: mismatched package names %q and %q", sc.Dir, pkgName, af.Name.Name)
		}
		for _, imp := range af.Imports {
			unquoted, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return "", fmt.Errorf("unquote import in %s/%s: %w", sc.Dir, name, err)
			}
			alias := ""
			if imp.Name != nil {
				alias = imp.Name.Name
			}
			importSet[fmt.Sprintf("import[%s] %s %s", buildExpr, alias, unquoted)] = struct{}{}
		}
		for _, d := range nonImport {
			var buf bytes.Buffer
			if err := format.Node(&buf, token.NewFileSet(), d); err != nil {
				return "", fmt.Errorf("format decl in %s/%s: %w", sc.Dir, name, err)
			}
			decls = append(decls, fmt.Sprintf("decl[%s]\n%s", buildExpr, buf.String()))
		}
	}
	if nonDoc == 0 {
		return "", fmt.Errorf("scope %s: matched 0 non-doc Go files", sc.Dir)
	}
	imports := make([]string, 0, len(importSet))
	for imp := range importSet {
		imports = append(imports, imp)
	}
	slices.Sort(imports)
	slices.Sort(decls)
	canonical := "pkg " + pkgName + "\n" + strings.Join(imports, "\n") + "\n---\n" + strings.Join(decls, "\n---\n")
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:]), nil
}

func filteredScopeDigest(scopeDir, dirPath string, files []string, recvFilter map[string]bool) (string, error) {
	if len(recvFilter) == 0 {
		return "", fmt.Errorf("scope %s: empty receiver filter", scopeDir)
	}
	if len(files) == 0 {
		return "", fmt.Errorf("scope %s: matched 0 non-test Go files", scopeDir)
	}
	var pkgName string
	var decls []string
	for _, name := range files {
		fullPath := filepath.Join(dirPath, name)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return "", fmt.Errorf("read %s/%s: %w", scopeDir, name, err)
		}
		src := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
		buildExpr, err := EffectiveBuildConstraint(name, src)
		if err != nil {
			return "", fmt.Errorf("build constraint %s/%s: %w", scopeDir, name, err)
		}
		af, err := parser.ParseFile(token.NewFileSet(), fullPath, src, 0)
		if err != nil {
			return "", fmt.Errorf("parse %s/%s: %w", scopeDir, name, err)
		}
		if pkgName == "" {
			pkgName = af.Name.Name
		} else if pkgName != af.Name.Name {
			return "", fmt.Errorf("scope %s: mismatched package names %q and %q", scopeDir, pkgName, af.Name.Name)
		}
		for _, d := range af.Decls {
			switch decl := d.(type) {
			case *ast.GenDecl:
				if decl.Tok != token.TYPE {
					continue
				}
				for _, spec := range decl.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || !recvFilter[ts.Name.Name] {
						continue
					}
					standalone := &ast.GenDecl{
						Tok:   token.TYPE,
						Specs: []ast.Spec{ts},
					}
					var buf bytes.Buffer
					if err := format.Node(&buf, token.NewFileSet(), standalone); err != nil {
						return "", fmt.Errorf("format type %s in %s/%s: %w", ts.Name.Name, scopeDir, name, err)
					}
					decls = append(decls, fmt.Sprintf("decl[%s]\n%s", buildExpr, buf.String()))
				}
			case *ast.FuncDecl:
				if !recvFilter[recvBaseType(decl.Recv)] {
					continue
				}
				var buf bytes.Buffer
				if err := format.Node(&buf, token.NewFileSet(), decl); err != nil {
					return "", fmt.Errorf("format func %s in %s/%s: %w", decl.Name.Name, scopeDir, name, err)
				}
				decls = append(decls, fmt.Sprintf("decl[%s]\n%s", buildExpr, buf.String()))
			}
		}
	}
	if len(decls) == 0 {
		return "", fmt.Errorf("scope %s: matched 0 declarations for covered receivers", scopeDir)
	}
	slices.Sort(decls)
	canonical := "pkg " + pkgName + "\n---\n" + strings.Join(decls, "\n---\n")
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:]), nil
}

func recvBaseType(fl *ast.FieldList) string {
	if fl == nil || len(fl.List) == 0 {
		return ""
	}
	t := fl.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	switch x := t.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.IndexExpr:
		if id, ok := x.X.(*ast.Ident); ok {
			return id.Name
		}
	case *ast.IndexListExpr:
		if id, ok := x.X.(*ast.Ident); ok {
			return id.Name
		}
	}
	return ""
}

func CheckDigests(repoRoot, guidance string, scopes []Scope, recvFilters map[string]map[string]bool, strict bool) (string, error) {
	var changed []string
	current := make([]Scope, 0, len(scopes))

	for _, sc := range scopes {
		var filter map[string]bool
		if recvFilters != nil {
			filter = recvFilters[sc.Dir]
			if len(filter) == 0 {
				return "", fmt.Errorf("scope %s: no covered receivers in recvFilters", sc.Dir)
			}
		}
		got, err := ScopeDigest(repoRoot, sc, filter)
		if err != nil {
			return "", err
		}
		current = append(current, Scope{Dir: sc.Dir, SHA256: got})
		if got != sc.SHA256 {
			changed = append(changed, fmt.Sprintf("%s (pinned %s, current %s)", sc.Dir, sc.SHA256[:min(12, len(sc.SHA256))], got[:12]))
		}
	}

	if len(changed) == 0 {
		if recvFilters != nil {
			fmt.Printf("Drift check: all %d covered package scopes match pinned SHA-256 digests.\n", len(scopes))
		} else {
			fmt.Printf("Drift check: covered scopes match pinned SHA-256 digests.\n")
		}
		return "", nil
	}

	var b strings.Builder
	fmt.Fprintf(&b, "  Covered Go scopes changed: %s\n", strings.Join(changed, ", "))
	fmt.Fprintf(&b, "  %s\n", guidance)
	fmt.Fprintf(&b, "  and update the pinned digests in scripts/check.go:\n")
	for _, sc := range current {
		fmt.Fprintf(&b, "    %s: %s\n", sc.Dir, sc.SHA256)
	}
	msg := b.String()
	if !strict {
		fmt.Printf("Drift notice:\n%s", msg)
	}
	return msg, nil
}

func ParseMergedScope(fset *token.FileSet, repoRoot string, sc Scope) (*ast.File, error) {
	files, err := ResolveScopeFiles(repoRoot, sc)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("scope %s: matched 0 Go files", sc.Dir)
	}
	dirPath := filepath.Join(repoRoot, filepath.FromSlash(sc.Dir))
	var pkgName *ast.Ident
	var imports []*ast.ImportSpec
	var decls []ast.Decl
	for _, name := range files {
		af, err := parser.ParseFile(fset, filepath.Join(dirPath, name), nil, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s/%s: %w", sc.Dir, name, err)
		}
		if pkgName == nil {
			pkgName = af.Name
		} else if pkgName.Name != af.Name.Name {
			return nil, fmt.Errorf("scope %s: mismatched package names %q and %q", sc.Dir, pkgName.Name, af.Name.Name)
		}
		imports = append(imports, af.Imports...)
		decls = append(decls, af.Decls...)
	}
	return &ast.File{
		Name:    pkgName,
		Imports: imports,
		Decls:   decls,
	}, nil
}

func ParseMergedPackage(fset *token.FileSet, repoRoot, dir string) (*ast.File, error) {
	return ParseMergedScope(fset, repoRoot, Scope{Dir: dir})
}
