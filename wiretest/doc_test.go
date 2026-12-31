package wiretest_test

import (
	"fmt"
	"go/ast"
	"go/doc"
	"go/doc/comment"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

type publicPkgDoc struct {
	relDir string
	fset   *token.FileSet
	pkg    *doc.Package
	files  []*ast.File
}

var bannedInternalDocPhrases = []string{
	"wiretest/internal/",
	"internal/core",
	"internal/streamctl",
	"streamctl",
	"core.PacketQueue",
	"core.Pipe",
	"core.Default",
	"Layer 0",
	"Layer 1A",
	"Layer 1B",
	"Layer 2",
	"Net.mu",
	"StreamListener.mu",
	"l.mu",
	"core locks",
	"core and Net locks",
	"policy seam",
	"hook seam",
	"pluggable seams",
	"AbortPeer",
	"AbortLocal",
	"CloseWriteAt",
	"NotifyChan",
	"WaitDeadline",
	"EventHeap",
	"lazy scheduler",
	"lazy event scheduler",
	"lazy delivery scheduler",
	"post-unlock",
	"two-phase reserved",
	"single-pool",
	"gate state",
	"bubble-local",
	"PCG",
	"Kept flat so",
	"without modifying core wiretest",
	"without holding the server lock",
	"outside Server's lock",
	"hold its lock",
	"stored as a [time.Duration] offset",
	"stored as a time.Duration offset",
	"handshakeTransport.writePacket",
	"kexLoop",
	"via runtime.Goexit",
}

var unresolvedDocLinkRe = regexp.MustCompile(`\[(\*?[A-Za-z][A-Za-z0-9_./]*)\]`)

func loadPublicPackages(root string) ([]publicPkgDoc, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel != "." {
			base := d.Name()
			if strings.HasPrefix(base, ".") || base == "internal" || base == "test" || base == "docs" || base == "testdata" {
				return filepath.SkipDir
			}
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		for _, ent := range entries {
			if !ent.IsDir() && strings.HasSuffix(ent.Name(), ".go") && !strings.HasSuffix(ent.Name(), "_test.go") {
				dirs = append(dirs, rel)
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(dirs)

	out := make([]publicPkgDoc, 0, len(dirs))
	for _, rel := range dirs {
		dir := filepath.Join(root, rel)
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		fset := token.NewFileSet()
		var files []*ast.File
		var nonTest []*ast.File
		for _, ent := range entries {
			name := ent.Name()
			if ent.IsDir() || !strings.HasSuffix(name, ".go") {
				continue
			}
			if strings.HasSuffix(name, "_test.go") && !strings.HasSuffix(name, "example_test.go") {
				continue
			}
			full := filepath.Join(dir, name)
			src, err := os.ReadFile(full)
			if err != nil {
				return nil, err
			}
			if hasIgnoreBuildConstraint(string(src)) {
				continue
			}
			af, err := parser.ParseFile(fset, full, src, parser.ParseComments)
			if err != nil {
				return nil, err
			}
			files = append(files, af)
			if !strings.HasSuffix(name, "_test.go") {
				nonTest = append(nonTest, af)
			}
		}
		if len(nonTest) == 0 {
			continue
		}
		importPath := "github.com/amikai/antlion/" + filepath.ToSlash(rel)
		dpkg, err := doc.NewFromFiles(fset, files, importPath)
		if err != nil {
			return nil, fmt.Errorf("doc.NewFromFiles(%s): %w", rel, err)
		}
		out = append(out, publicPkgDoc{
			relDir: filepath.ToSlash(rel),
			fset:   fset,
			pkg:    dpkg,
			files:  nonTest,
		})
	}
	return out, nil
}

func hasIgnoreBuildConstraint(src string) bool {
	for line := range strings.SplitSeq(src, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "package ") {
			return false
		}
		if trimmed == "//go:build ignore" || trimmed == "// +build ignore" {
			return true
		}
	}
	return false
}

type namedDoc struct {
	where string
	text  string
}

func collectPublicDocs(pd publicPkgDoc) []namedDoc {
	p := pd.pkg
	var out []namedDoc
	add := func(where, text string) {
		if text != "" {
			out = append(out, namedDoc{where: pd.relDir + ": " + where, text: text})
		}
	}
	add("package", p.Doc)
	for _, c := range p.Consts {
		add("const "+strings.Join(c.Names, ","), c.Doc)
		out = append(out, collectValueSpecDocs(pd.relDir, c.Decl)...)
	}
	for _, v := range p.Vars {
		add("var "+strings.Join(v.Names, ","), v.Doc)
		out = append(out, collectValueSpecDocs(pd.relDir, v.Decl)...)
	}
	for _, fn := range p.Funcs {
		add("func "+fn.Name, fn.Doc)
	}
	for _, typ := range p.Types {
		add("type "+typ.Name, typ.Doc)
		for _, c := range typ.Consts {
			add("const "+strings.Join(c.Names, ","), c.Doc)
			out = append(out, collectValueSpecDocs(pd.relDir, c.Decl)...)
		}
		for _, v := range typ.Vars {
			add("var "+strings.Join(v.Names, ","), v.Doc)
			out = append(out, collectValueSpecDocs(pd.relDir, v.Decl)...)
		}
		for _, fn := range typ.Funcs {
			add("func "+fn.Name, fn.Doc)
		}
		for _, m := range typ.Methods {
			add(fmt.Sprintf("method (%s).%s", typ.Name, m.Name), m.Doc)
		}
		for _, spec := range typ.Decl.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok || ts.Name.Name != typ.Name {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok || st.Fields == nil {
				continue
			}
			for _, f := range st.Fields.List {
				fdoc := strings.TrimSpace(f.Doc.Text() + "\n" + f.Comment.Text())
				if fdoc == "" {
					continue
				}
				var names []string
				for _, id := range f.Names {
					if id.IsExported() {
						names = append(names, id.Name)
					}
				}
				if len(names) > 0 {
					add(fmt.Sprintf("field %s.%s", typ.Name, strings.Join(names, ",")), fdoc)
				}
			}
		}
	}
	return out
}

func collectValueSpecDocs(relDir string, decl *ast.GenDecl) []namedDoc {
	if decl == nil {
		return nil
	}
	var out []namedDoc
	for _, spec := range decl.Specs {
		vs, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		sdoc := strings.TrimSpace(vs.Doc.Text() + "\n" + vs.Comment.Text())
		if sdoc == "" {
			continue
		}
		var names []string
		for _, id := range vs.Names {
			if id.IsExported() {
				names = append(names, id.Name)
			}
		}
		if len(names) > 0 {
			out = append(out, namedDoc{
				where: relDir + ": value " + strings.Join(names, ","),
				text:  sdoc,
			})
		}
	}
	return out
}

func countNonEmptyLines(s string) int {
	n := 0
	for line := range strings.SplitSeq(s, "\n") {
		if strings.TrimSpace(line) != "" {
			n++
		}
	}
	return n
}

func auditPublicPackageDocs(pkgs []publicPkgDoc) []string {
	var errs []string
	for _, pd := range pkgs {
		p := pd.pkg
		if strings.TrimSpace(p.Doc) == "" {
			errs = append(errs, fmt.Sprintf("%s: missing package doc comment", pd.relDir))
		} else if lines := countNonEmptyLines(p.Doc); lines > 40 {
			errs = append(errs, fmt.Sprintf("%s: package overview has %d non-empty lines (max 40; move type-specific details onto the types)", pd.relDir, lines))
		}
		if len(p.Examples) == 0 {
			errs = append(errs, fmt.Sprintf("%s: has 0 top-level Overview GoDoc examples (func Example or func Example_suffix)", pd.relDir))
		}
		if pd.relDir == "wiretest" && len(p.Examples) < 4 {
			errs = append(errs, fmt.Sprintf("wiretest: has %d top-level Overview examples, want at least 4 covering non-Net transports too", len(p.Examples)))
		}

		for _, nd := range collectPublicDocs(pd) {
			flat := strings.Join(strings.Fields(nd.text), " ")
			for _, banned := range bannedInternalDocPhrases {
				if strings.Contains(flat, banned) {
					errs = append(errs, fmt.Sprintf("%s leaks internal detail %q", nd.where, banned))
				}
			}
		}

		errs = append(errs, auditDocLinks(pd)...)

		isWiretestFamily := pd.relDir == "wiretest" || strings.HasPrefix(pd.relDir, "wiretest/")
		if !isWiretestFamily {
			continue
		}

		errs = append(errs, auditExportedCoverage(pd)...)
	}
	return errs
}

func auditExportedCoverage(pd publicPkgDoc) []string {
	var errs []string
	p := pd.pkg

	checkValueGroup := func(kind string, vals []*doc.Value) {
		for _, v := range vals {
			groupHasDoc := strings.TrimSpace(v.Doc) != ""
			for _, spec := range v.Decl.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				specHasDoc := strings.TrimSpace(vs.Doc.Text()+vs.Comment.Text()) != ""
				for _, id := range vs.Names {
					if id.IsExported() && !groupHasDoc && !specHasDoc {
						errs = append(errs, fmt.Sprintf("%s: undocumented %s %s", pd.relDir, kind, id.Name))
					}
				}
			}
		}
	}

	checkValueGroup("const", p.Consts)
	checkValueGroup("var", p.Vars)

	for _, fn := range p.Funcs {
		if strings.TrimSpace(fn.Doc) == "" {
			errs = append(errs, fmt.Sprintf("%s: undocumented func %s", pd.relDir, fn.Name))
		}
	}

	for _, typ := range p.Types {
		if strings.TrimSpace(typ.Doc) == "" {
			errs = append(errs, fmt.Sprintf("%s: undocumented type %s", pd.relDir, typ.Name))
		}
		checkValueGroup("const", typ.Consts)
		checkValueGroup("var", typ.Vars)
		for _, fn := range typ.Funcs {
			if strings.TrimSpace(fn.Doc) == "" {
				errs = append(errs, fmt.Sprintf("%s: undocumented func %s", pd.relDir, fn.Name))
			}
		}
		for _, m := range typ.Methods {
			if strings.TrimSpace(m.Doc) == "" {
				errs = append(errs, fmt.Sprintf("%s: undocumented method (%s).%s", pd.relDir, typ.Name, m.Name))
			}
		}
		for _, spec := range typ.Decl.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok || ts.Name.Name != typ.Name {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok || st.Fields == nil {
				continue
			}
			for _, f := range st.Fields.List {
				fdoc := strings.TrimSpace(f.Doc.Text() + f.Comment.Text())
				for _, id := range f.Names {
					if id.IsExported() && fdoc == "" {
						errs = append(errs, fmt.Sprintf("%s: undocumented struct field %s.%s", pd.relDir, typ.Name, id.Name))
					}
				}
			}
		}
	}
	return errs
}

func auditDocLinks(pd publicPkgDoc) []string {
	var errs []string
	cp := pd.pkg.Parser()
	for _, nd := range collectPublicDocs(pd) {
		parsed := cp.Parse(nd.text)
		for _, blk := range parsed.Content {
			checkBlockLinks(nd.where, blk, &errs)
		}
	}
	return errs
}

func checkBlockLinks(where string, blk comment.Block, errs *[]string) {
	switch b := blk.(type) {
	case *comment.Paragraph:
		checkTextLinks(where, b.Text, errs)
	case *comment.List:
		for _, item := range b.Items {
			for _, sub := range item.Content {
				checkBlockLinks(where, sub, errs)
			}
		}
	}
}

func checkTextLinks(where string, texts []comment.Text, errs *[]string) {
	for _, tx := range texts {
		plain, ok := tx.(comment.Plain)
		if !ok {
			continue
		}
		for _, m := range unresolvedDocLinkRe.FindAllStringSubmatch(string(plain), -1) {
			*errs = append(*errs, fmt.Sprintf("%s: unresolved doc link [%s]", where, m[1]))
		}
	}
}

func TestPublicGoDoc(t *testing.T) {
	pkgs, err := loadPublicPackages("..")
	if err != nil {
		t.Fatalf("loadPublicPackages: %v", err)
	}
	if len(pkgs) < 14 {
		t.Fatalf("discovered %d public packages, want at least 14", len(pkgs))
	}
	if errs := auditPublicPackageDocs(pkgs); len(errs) > 0 {
		t.Fatalf("public GoDoc contract violations (%d):\n  - %s", len(errs), strings.Join(errs, "\n  - "))
	}
}

func TestPublicGoDocAuditCatchesPlantedViolations(t *testing.T) {
	fset := token.NewFileSet()
	longOverview := strings.Repeat("// Line of bloated overview detail.\n", 45)
	src := longOverview + `// Package sample leaks Layer 1A and Net.mu and [BrokenSymbol].
package sample

// Widget is documented.
type Widget struct {
	Undocumented int
}

func (Widget) MissingDoc() {}
`
	af, err := parser.ParseFile(fset, "sample.go", src, parser.ParseComments)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	dpkg, err := doc.NewFromFiles(fset, []*ast.File{af}, "github.com/amikai/antlion/wiretest/sample")
	if err != nil {
		t.Fatalf("NewFromFiles: %v", err)
	}
	errs := auditPublicPackageDocs([]publicPkgDoc{{
		relDir: "wiretest/sample",
		fset:   fset,
		pkg:    dpkg,
		files:  []*ast.File{af},
	}})
	joined := strings.Join(errs, "\n")
	for _, want := range []string{
		"package overview has 46 non-empty lines (max 40",
		"has 0 top-level Overview GoDoc examples",
		`leaks internal detail "Layer 1A"`,
		`leaks internal detail "Net.mu"`,
		"undocumented struct field Widget.Undocumented",
		"undocumented method (Widget).MissingDoc",
		"unresolved doc link [BrokenSymbol]",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected planted failure %q, got:\n%s", want, joined)
		}
	}
}
