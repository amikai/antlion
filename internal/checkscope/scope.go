package checkscope

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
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

var KnownOS = map[string]bool{
	"aix": true, "android": true, "darwin": true, "dragonfly": true,
	"freebsd": true, "hurd": true, "illumos": true, "ios": true,
	"js": true, "linux": true, "nacl": true, "netbsd": true,
	"openbsd": true, "plan9": true, "solaris": true, "wasip1": true,
	"windows": true, "zos": true,
}

var UnixOS = map[string]bool{
	"aix": true, "android": true, "darwin": true, "dragonfly": true,
	"freebsd": true, "hurd": true, "illumos": true, "ios": true,
	"linux": true, "netbsd": true, "openbsd": true, "solaris": true,
}

var KnownArch = map[string]bool{
	"386": true, "amd64": true, "amd64p32": true, "arm": true,
	"armbe": true, "arm64": true, "arm64be": true, "loong64": true,
	"mips": true, "mipsle": true, "mips64": true, "mips64le": true,
	"mips64p32": true, "mips64p32le": true, "ppc": true, "ppc64": true,
	"ppc64le": true, "riscv": true, "riscv64": true, "s390": true,
	"s390x": true, "sparc": true, "sparc64": true, "wasm": true,
}

var allKnownOS = func() []string {
	out := make([]string, 0, len(KnownOS))
	for k := range KnownOS {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}()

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
		name := e.Name()
		if strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") {
			continue
		}
		info, statErr := os.Stat(filepath.Join(dirPath, name))
		if statErr == nil && !info.IsDir() {
			present[name] = true
		}
	}
	for _, ex := range sc.Exclude {
		if !strings.ContainsAny(ex, "*?[") && !present[ex] {
			return nil, fmt.Errorf("scope %s: stale exclude %q does not exist", sc.Dir, ex)
		}
	}
	var files []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") {
			continue
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		if !present[name] {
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
	expr, err := EffectiveBuildConstraintExpr(filename, src)
	if err != nil {
		return "", err
	}
	if expr == nil {
		return "", nil
	}
	return expr.String(), nil
}

func EffectiveBuildConstraintExpr(filename string, src []byte) (constraint.Expr, error) {
	explicit, err := parseExplicitConstraint(src)
	if err != nil {
		return nil, err
	}
	implicit := implicitFilenameConstraint(filename)
	switch {
	case explicit != nil && implicit != nil:
		return &constraint.AndExpr{X: explicit, Y: implicit}, nil
	case explicit != nil:
		return explicit, nil
	case implicit != nil:
		return implicit, nil
	default:
		return nil, nil
	}
}

var (
	slashSlash     = []byte("//")
	slashStar      = []byte("/*")
	starSlash      = []byte("*/")
	plusBuildBytes = []byte("+build")
	goBuildBytes   = []byte("//go:build")
	utf8BOM        = []byte("\xef\xbb\xbf")
)

func isGoBuildComment(line []byte) bool {
	if !bytes.HasPrefix(line, goBuildBytes) {
		return false
	}
	line = bytes.TrimSpace(line)
	rest := line[len(goBuildBytes):]
	return len(rest) == 0 || len(bytes.TrimSpace(rest)) < len(rest)
}

func parseGoBuildFileHeader(content []byte) (trimmed, goBuild []byte, err error) {
	content = bytes.TrimPrefix(content, utf8BOM)
	end := 0
	p := content
	ended := false
	inSlashStar := false

Lines:
	for len(p) > 0 {
		line := p
		if i := bytes.IndexByte(line, '\n'); i >= 0 {
			line, p = line[:i], p[i+1:]
		} else {
			p = p[len(p):]
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 && !ended {
			end = len(content) - len(p)
			continue Lines
		}
		if !bytes.HasPrefix(line, slashSlash) {
			ended = true
		}
		if !inSlashStar && isGoBuildComment(line) {
			if goBuild != nil {
				return nil, nil, errors.New("multiple //go:build comments")
			}
			goBuild = line
		}

	Comments:
		for len(line) > 0 {
			if inSlashStar {
				if i := bytes.Index(line, starSlash); i >= 0 {
					inSlashStar = false
					line = bytes.TrimSpace(line[i+len(starSlash):])
					continue Comments
				}
				continue Lines
			}
			if bytes.HasPrefix(line, slashSlash) {
				continue Lines
			}
			if bytes.HasPrefix(line, slashStar) {
				inSlashStar = true
				line = bytes.TrimSpace(line[len(slashStar):])
				continue Comments
			}
			break Lines
		}
	}
	return content[:end], goBuild, nil
}

func parseExplicitConstraint(src []byte) (constraint.Expr, error) {
	trimmed, goBuild, err := parseGoBuildFileHeader(src)
	if err != nil {
		return nil, err
	}
	if goBuild != nil {
		return constraint.Parse(string(goBuild))
	}
	var combined constraint.Expr
	p := trimmed
	for len(p) > 0 {
		line := p
		if i := bytes.IndexByte(line, '\n'); i >= 0 {
			line, p = line[:i], p[i+1:]
		} else {
			p = p[len(p):]
		}
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, slashSlash) || !bytes.Contains(line, plusBuildBytes) {
			continue
		}
		text := string(line)
		if !constraint.IsPlusBuild(text) {
			continue
		}
		if expr, err := constraint.Parse(text); err == nil {
			if combined == nil {
				combined = expr
			} else {
				combined = &constraint.AndExpr{X: combined, Y: expr}
			}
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
	if n >= 2 && KnownOS[l[n-2]] && KnownArch[l[n-1]] {
		return &constraint.AndExpr{
			X: &constraint.TagExpr{Tag: l[n-2]},
			Y: &constraint.TagExpr{Tag: l[n-1]},
		}
	}
	if n >= 1 && (KnownOS[l[n-1]] || KnownArch[l[n-1]]) {
		return &constraint.TagExpr{Tag: l[n-1]}
	}
	return nil
}

func CollectExprTags(expr constraint.Expr) []string {
	if expr == nil {
		return nil
	}
	seen := map[string]bool{}
	var walk func(constraint.Expr)
	walk = func(e constraint.Expr) {
		switch x := e.(type) {
		case *constraint.TagExpr:
			seen[x.Tag] = true
		case *constraint.NotExpr:
			walk(x.X)
		case *constraint.AndExpr:
			walk(x.X)
			walk(x.Y)
		case *constraint.OrExpr:
			walk(x.X)
			walk(x.Y)
		}
	}
	walk(expr)
	out := make([]string, 0, len(seen))
	for t := range seen {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}

func SatisfiableWithoutIgnore(expr constraint.Expr) bool {
	if expr == nil {
		return true
	}
	tags := CollectExprTags(expr)
	var archCandidates []string
	var otherTags []string
	hasOSOrUnix := false
	for _, t := range tags {
		switch {
		case t == "ignore":
			continue
		case KnownOS[t] || t == "unix":
			hasOSOrUnix = true
		case KnownArch[t]:
			archCandidates = append(archCandidates, t)
		default:
			otherTags = append(otherTags, t)
		}
	}
	osChoices := []string{""}
	if hasOSOrUnix {
		osChoices = allKnownOS
	}
	archChoices := append([]string{""}, archCandidates...)
	if len(otherTags) > 14 {
		otherTags = otherTags[:14]
	}
	limit := 1 << len(otherTags)
	for _, goos := range osChoices {
		for _, goarch := range archChoices {
			for mask := 0; mask < limit; mask++ {
				gcTrue := false
				gccgoTrue := false
				for i, t := range otherTags {
					if (mask>>i)&1 != 0 {
						if t == "gc" {
							gcTrue = true
						} else if t == "gccgo" {
							gccgoTrue = true
						}
					}
				}
				if gcTrue && gccgoTrue {
					continue
				}
				ok := expr.Eval(func(tag string) bool {
					switch {
					case tag == "ignore":
						return false
					case tag == "unix":
						return UnixOS[goos]
					case KnownOS[tag]:
						return tag == goos
					case KnownArch[tag]:
						return tag == goarch
					default:
						idx := slices.Index(otherTags, tag)
						return idx >= 0 && ((mask>>idx)&1 != 0)
					}
				})
				if ok {
					return true
				}
			}
		}
	}
	return false
}

func DefaultImportIdent(importPath string) string {
	base := importPath
	if i := strings.LastIndex(base, "/"); i >= 0 {
		base = base[i+1:]
	}
	if len(base) >= 2 && base[0] == 'v' {
		allDigits := true
		for _, r := range base[1:] {
			if r < '0' || r > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			if i := strings.LastIndex(importPath, "/"); i > 0 {
				parent := importPath[:i]
				if j := strings.LastIndex(parent, "/"); j >= 0 {
					base = parent[j+1:]
				} else {
					base = parent
				}
			}
		}
	}
	return base
}

func findEnclosingModule(startDir string) (modRoot, modPath string) {
	dir := filepath.Clean(startDir)
	for {
		gomod := filepath.Join(dir, "go.mod")
		if raw, err := os.ReadFile(gomod); err == nil {
			for line := range strings.SplitSeq(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
				line = strings.TrimSpace(line)
				if after, ok := strings.CutPrefix(line, "module "); ok {
					fields := strings.Fields(after)
					if len(fields) > 0 {
						mod := strings.Trim(fields[0], `"`)
						return dir, mod
					}
				}
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", ""
		}
		dir = parent
	}
}

func readDirPackageName(pkgDir string) string {
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		return ""
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") ||
			!strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		full := filepath.Join(pkgDir, name)
		info, statErr := os.Stat(full)
		if statErr != nil || info.IsDir() {
			continue
		}
		raw, readErr := os.ReadFile(full)
		if readErr != nil {
			continue
		}
		expr, cErr := EffectiveBuildConstraintExpr(name, raw)
		if cErr != nil || (expr != nil && !SatisfiableWithoutIgnore(expr)) {
			continue
		}
		af, pErr := parser.ParseFile(fset, full, raw, parser.PackageClauseOnly)
		if pErr == nil && af.Name != nil && af.Name.Name != "" && af.Name.Name != "documentation" {
			return af.Name.Name
		}
	}
	return ""
}

func ResolveImportLocalName(fromDir string, spec *ast.ImportSpec) string {
	if spec.Name != nil {
		return spec.Name.Name
	}
	importPath, err := strconv.Unquote(spec.Path.Value)
	if err != nil {
		return ""
	}
	if fromDir != "" {
		if modRoot, modPath := findEnclosingModule(fromDir); modRoot != "" && modPath != "" {
			if importPath == modPath {
				if pkg := readDirPackageName(modRoot); pkg != "" {
					return pkg
				}
			} else if rel, ok := strings.CutPrefix(importPath, modPath+"/"); ok {
				if pkg := readDirPackageName(filepath.Join(modRoot, filepath.FromSlash(rel))); pkg != "" {
					return pkg
				}
			}
		}
	}
	guess := DefaultImportIdent(importPath)
	if fromDir != "" && (strings.ContainsAny(guess, "-.") || !token.IsIdentifier(guess)) {
		if bp, err := build.Import(importPath, fromDir, 0); err == nil && bp.Name != "" {
			return bp.Name
		}
	}
	return guess
}

func expandCanonicalDecls(d ast.Decl) []ast.Decl {
	gd, ok := d.(*ast.GenDecl)
	if !ok {
		return []ast.Decl{d}
	}
	switch gd.Tok {
	case token.TYPE, token.VAR:
		out := make([]ast.Decl, 0, len(gd.Specs))
		for _, spec := range gd.Specs {
			out = append(out, &ast.GenDecl{
				Tok:   gd.Tok,
				Specs: []ast.Spec{spec},
			})
		}
		return out
	case token.CONST:
		canSplit := true
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Values) == 0 {
				canSplit = false
				break
			}
			ast.Inspect(vs, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id.Name == "iota" {
					canSplit = false
					return false
				}
				return true
			})
			if !canSplit {
				break
			}
		}
		if !canSplit {
			cp := *gd
			if len(cp.Specs) == 1 {
				cp.Lparen = 0
				cp.Rparen = 0
			}
			return []ast.Decl{&cp}
		}
		out := make([]ast.Decl, 0, len(gd.Specs))
		for _, spec := range gd.Specs {
			out = append(out, &ast.GenDecl{
				Tok:   token.CONST,
				Specs: []ast.Spec{spec},
			})
		}
		return out
	default:
		return []ast.Decl{d}
	}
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

	for _, name := range files {
		fullPath := filepath.Join(dirPath, name)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return "", fmt.Errorf("read %s/%s: %w", sc.Dir, name, err)
		}
		src := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
		expr, err := EffectiveBuildConstraintExpr(name, src)
		if err != nil {
			return "", fmt.Errorf("build constraint %s/%s: %w", sc.Dir, name, err)
		}
		if expr != nil && !SatisfiableWithoutIgnore(expr) {
			continue
		}
		buildExpr := ""
		if expr != nil {
			buildExpr = expr.String()
		}
		af, err := parser.ParseFile(token.NewFileSet(), fullPath, src, 0)
		if err != nil {
			return "", fmt.Errorf("parse %s/%s: %w", sc.Dir, name, err)
		}
		if af.Name.Name == "documentation" {
			continue
		}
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
		for _, d := range af.Decls {
			if gd, ok := d.(*ast.GenDecl); ok && gd.Tok == token.IMPORT {
				continue
			}
			for _, unit := range expandCanonicalDecls(d) {
				var buf bytes.Buffer
				if err := format.Node(&buf, token.NewFileSet(), unit); err != nil {
					return "", fmt.Errorf("format decl in %s/%s: %w", sc.Dir, name, err)
				}
				decls = append(decls, fmt.Sprintf("decl[%s]\n%s", buildExpr, buf.String()))
			}
		}
	}
	if pkgName == "" || (len(decls) == 0 && len(importSet) == 0) {
		return "", fmt.Errorf("scope %s: matched 0 active declarations", sc.Dir)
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
	importSet := make(map[string]struct{})
	var decls []string
	for _, name := range files {
		fullPath := filepath.Join(dirPath, name)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return "", fmt.Errorf("read %s/%s: %w", scopeDir, name, err)
		}
		src := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
		expr, err := EffectiveBuildConstraintExpr(name, src)
		if err != nil {
			return "", fmt.Errorf("build constraint %s/%s: %w", scopeDir, name, err)
		}
		if expr != nil && !SatisfiableWithoutIgnore(expr) {
			continue
		}
		buildExpr := ""
		if expr != nil {
			buildExpr = expr.String()
		}
		af, err := parser.ParseFile(token.NewFileSet(), fullPath, src, 0)
		if err != nil {
			return "", fmt.Errorf("parse %s/%s: %w", scopeDir, name, err)
		}
		if af.Name.Name == "documentation" {
			continue
		}
		if pkgName == "" {
			pkgName = af.Name.Name
		} else if pkgName != af.Name.Name {
			return "", fmt.Errorf("scope %s: mismatched package names %q and %q", scopeDir, pkgName, af.Name.Name)
		}
		referenced := map[string]bool{}
		recordRefs := func(n ast.Node) {
			ast.Inspect(n, func(node ast.Node) bool {
				if sel, ok := node.(*ast.SelectorExpr); ok {
					if id, ok := sel.X.(*ast.Ident); ok {
						referenced[id.Name] = true
					}
				}
				return true
			})
		}
		keptInFile := false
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
					keptInFile = true
					recordRefs(ts)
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
				keptInFile = true
				recordRefs(decl)
				var buf bytes.Buffer
				if err := format.Node(&buf, token.NewFileSet(), decl); err != nil {
					return "", fmt.Errorf("format func %s in %s/%s: %w", decl.Name.Name, scopeDir, name, err)
				}
				decls = append(decls, fmt.Sprintf("decl[%s]\n%s", buildExpr, buf.String()))
			}
		}
		if keptInFile {
			for _, imp := range af.Imports {
				unquoted, err := strconv.Unquote(imp.Path.Value)
				if err != nil {
					return "", fmt.Errorf("unquote import in %s/%s: %w", scopeDir, name, err)
				}
				local := ResolveImportLocalName(dirPath, imp)
				if local != "_" && local != "." && !referenced[local] {
					continue
				}
				alias := ""
				if imp.Name != nil {
					alias = imp.Name.Name
				}
				importSet[fmt.Sprintf("import[%s] %s %s", buildExpr, alias, unquoted)] = struct{}{}
			}
		}
	}
	if len(decls) == 0 {
		return "", fmt.Errorf("scope %s: matched 0 declarations for covered receivers", scopeDir)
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
		matched, err := build.Default.MatchFile(dirPath, name)
		if err != nil {
			return nil, fmt.Errorf("match build constraints %s/%s: %w", sc.Dir, name, err)
		}
		if !matched {
			continue
		}
		af, err := parser.ParseFile(fset, filepath.Join(dirPath, name), nil, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s/%s: %w", sc.Dir, name, err)
		}
		if af.Name.Name == "documentation" {
			continue
		}
		if pkgName == nil {
			pkgName = af.Name
		} else if pkgName.Name != af.Name.Name {
			return nil, fmt.Errorf("scope %s: mismatched package names %q and %q", sc.Dir, pkgName.Name, af.Name.Name)
		}
		imports = append(imports, af.Imports...)
		decls = append(decls, af.Decls...)
	}
	if pkgName == nil {
		return nil, fmt.Errorf("scope %s: matched 0 active Go files", sc.Dir)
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
