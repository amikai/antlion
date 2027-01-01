package wiretest_test

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	rootModulePath     = "github.com/amikai/antlion"
	wiretestImportPath = rootModulePath + "/wiretest"
	lockImportPath     = rootModulePath + "/internal/lock"
)

func TestNoExternalDependencies(t *testing.T) {
	root, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("resolve wiretest root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "..", "go.mod")); err != nil {
		t.Fatalf("locate root go.mod: %v", err)
	}

	scanned, violations, err := findExternalDependencies(root)
	if err != nil {
		t.Fatalf("scan wiretest: %v", err)
	}
	if scanned == 0 {
		t.Fatal("scanned 0 Go files in wiretest; check root path")
	}
	for _, v := range violations {
		t.Error(v)
	}
}

func TestFindExternalDependenciesDetectsViolations(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"bad.go": `package sample
import (
	"C"
	"github.com/amikai/antlion/dnstest"
	"golang.org/x/crypto/ssh"
)
`,
		"good.go": `package sample
import (
	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest/internal/core"
	"net"
)
`,
		"bad_test.go": `package sample_test
import (
	"github.com/amikai/antlion/dnstest"
	"golang.org/x/net/idna"
)
`,
	}
	for rel, content := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	scanned, violations, err := findExternalDependencies(dir)
	if err != nil {
		t.Fatalf("findExternalDependencies: %v", err)
	}
	if scanned != 3 {
		t.Fatalf("scanned = %d; want 3", scanned)
	}
	wantSubstrs := []string{
		`bad.go:3: forbidden import "C"`,
		`bad.go:4: forbidden import "github.com/amikai/antlion/dnstest"`,
		`bad.go:5: forbidden import "golang.org/x/crypto/ssh"`,
		`bad_test.go:4: forbidden import "golang.org/x/net/idna"`,
	}
	if len(violations) != len(wantSubstrs) {
		t.Fatalf("violations = %v; want %d entries", violations, len(wantSubstrs))
	}
	for i, want := range wantSubstrs {
		if !strings.Contains(violations[i], want) {
			t.Errorf("violation[%d] = %q; want substring %q", i, violations[i], want)
		}
	}
}

func findExternalDependencies(root string) (int, []string, error) {
	fset := token.NewFileSet()
	var (
		scanned    int
		violations []string
	)

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if rel != "." && (strings.HasPrefix(name, ".") || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}

		scanned++
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("parse %s: %w", rel, err)
		}

		isTest := strings.HasSuffix(d.Name(), "_test.go")
		slashRel := filepath.ToSlash(rel)
		for _, imp := range file.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return fmt.Errorf("unquote import in %s: %w", slashRel, err)
			}
			if reason := checkWiretestImport(importPath, isTest); reason != "" {
				pos := fset.Position(imp.Pos())
				violations = append(violations, fmt.Sprintf("%s:%d: forbidden import %q (%s)", slashRel, pos.Line, importPath, reason))
			}
		}
		return nil
	})
	return scanned, violations, err
}

func checkWiretestImport(importPath string, isTest bool) string {
	if importPath == "C" {
		return "cgo is forbidden; wiretest must stay free of external dependencies"
	}
	first, _, _ := strings.Cut(importPath, "/")
	if !strings.Contains(first, ".") {
		return ""
	}
	if isTest {
		if importPath == rootModulePath || strings.HasPrefix(importPath, rootModulePath+"/") {
			return ""
		}
		return "wiretest tests must stay free of external dependencies; only stdlib and " + rootModulePath + "/... imports are allowed"
	}
	if importPath == lockImportPath || importPath == wiretestImportPath || strings.HasPrefix(importPath, wiretestImportPath+"/") {
		return ""
	}
	return "wiretest must stay free of external dependencies; only stdlib, " + lockImportPath + ", and " + wiretestImportPath + "/... imports are allowed"
}
