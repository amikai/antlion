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
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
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
	if len(pkgs) < 13 {
		t.Fatalf("discovered %d public packages, want at least 13", len(pkgs))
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

type markdownLink struct {
	line   int
	target string
}

var (
	refLinkDefRe = regexp.MustCompile(`^[ ]{0,3}\[[^\]]+\]:[ \t]+(.+)$`)
	atxHeadingRe = regexp.MustCompile(`^[ ]{0,3}#{1,6}[ \t]+(.+?)(?:[ \t]+#+)?[ \t]*$`)
)

func collectMarkdownFiles(root string) ([]string, error) {
	var files []string
	for _, name := range []string{"README.md", "AGENTS.md"} {
		full := filepath.Join(root, name)
		if info, err := os.Stat(full); err == nil && !info.IsDir() {
			files = append(files, name)
		}
	}
	for _, dir := range []string{"docs", ".agents"} {
		base := filepath.Join(root, dir)
		if _, err := os.Stat(base); err != nil {
			continue
		}
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				switch d.Name() {
				case ".git", "testdata", "scratch":
					return filepath.SkipDir
				}
				return nil
			}
			if strings.EqualFold(filepath.Ext(d.Name()), ".md") {
				rel, err := filepath.Rel(root, path)
				if err != nil {
					return err
				}
				files = append(files, filepath.ToSlash(rel))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(files)
	return slices.Compact(files), nil
}

func parseFenceMarker(line string) (byte, int, bool) {
	trimmed := strings.TrimLeft(line, " ")
	if len(line)-len(trimmed) > 3 || len(trimmed) < 3 {
		return 0, 0, false
	}
	ch := trimmed[0]
	if ch != '`' && ch != '~' {
		return 0, 0, false
	}
	n := 0
	for n < len(trimmed) && trimmed[n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0, false
	}
	return ch, n, true
}

func isClosingFence(line string, fenceChar byte, fenceLen int) bool {
	ch, n, ok := parseFenceMarker(line)
	if !ok || ch != fenceChar || n < fenceLen {
		return false
	}
	trimmed := strings.TrimLeft(line, " ")
	return strings.TrimSpace(trimmed[n:]) == ""
}

func stripInlineCodeSpans(line string) string {
	var b strings.Builder
	b.Grow(len(line))
	for i := 0; i < len(line); {
		if line[i] != '`' {
			b.WriteByte(line[i])
			i++
			continue
		}
		j := i
		for j < len(line) && line[j] == '`' {
			j++
		}
		tickLen := j - i
		closeIdx := -1
		for k := j; k < len(line); {
			if line[k] != '`' {
				k++
				continue
			}
			m := k
			for m < len(line) && line[m] == '`' {
				m++
			}
			if m-k == tickLen {
				closeIdx = m
				break
			}
			k = m
		}
		if closeIdx == -1 {
			b.WriteString(line[i:j])
			i = j
			continue
		}
		for range closeIdx - i {
			b.WriteByte(' ')
		}
		i = closeIdx
	}
	return b.String()
}

func cleanLinkTarget(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "<") {
		if end := strings.IndexByte(s, '>'); end > 0 {
			return strings.TrimSpace(s[1:end])
		}
	}
	if i := strings.IndexAny(s, " \t"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

func extractMarkdownLinks(content string) []markdownLink {
	var links []markdownLink
	var fenceChar byte
	var fenceLen int

	for idx, line := range strings.Split(content, "\n") {
		lineNum := idx + 1
		if fenceLen > 0 {
			if isClosingFence(line, fenceChar, fenceLen) {
				fenceChar, fenceLen = 0, 0
			}
			continue
		}
		if ch, n, ok := parseFenceMarker(line); ok {
			fenceChar, fenceLen = ch, n
			continue
		}
		if m := refLinkDefRe.FindStringSubmatch(line); m != nil {
			if target := cleanLinkTarget(m[1]); target != "" {
				links = append(links, markdownLink{line: lineNum, target: target})
			}
			continue
		}
		cleaned := stripInlineCodeSpans(line)
		for i := 0; i < len(cleaned); i++ {
			if cleaned[i] != '[' {
				continue
			}
			// Find matching ']' for this link label, skipping escaped chars.
			depth := 1
			j := i + 1
			for j < len(cleaned) && depth > 0 {
				switch cleaned[j] {
				case '\\':
					j += 2
					continue
				case '[':
					depth++
				case ']':
					depth--
				}
				j++
			}
			if depth != 0 || j >= len(cleaned) || cleaned[j] != '(' {
				continue
			}
			destStart := j + 1
			// Angle-bracketed destination allows spaces and parentheses.
			if destStart < len(cleaned) && cleaned[destStart] == '<' {
				if end := strings.IndexByte(cleaned[destStart:], '>'); end > 0 {
					closeParen := destStart + end + 1
					for closeParen < len(cleaned) && cleaned[closeParen] != ')' {
						closeParen++
					}
					if closeParen < len(cleaned) {
						raw := cleaned[destStart : destStart+end+1]
						if target := cleanLinkTarget(raw); target != "" {
							links = append(links, markdownLink{line: lineNum, target: target})
						}
						i = closeParen
						continue
					}
				}
			}
			// Balanced parentheses in destination.
			pDepth := 1
			k := destStart
			for k < len(cleaned) && pDepth > 0 {
				switch cleaned[k] {
				case '\\':
					k += 2
					continue
				case '(':
					pDepth++
				case ')':
					pDepth--
				}
				k++
			}
			if pDepth != 0 {
				continue
			}
			raw := cleaned[destStart : k-1]
			if target := cleanLinkTarget(raw); target != "" {
				links = append(links, markdownLink{line: lineNum, target: target})
			}
			i = k - 1
		}
	}
	return links
}

func stripInlineMarkdownForSlug(heading string) string {
	var b strings.Builder
	b.Grow(len(heading))
	for i := 0; i < len(heading); {
		switch heading[i] {
		case '`':
			i++
		case '[':
			end := strings.IndexByte(heading[i+1:], ']')
			if end >= 0 {
				after := i + 1 + end + 1
				if after < len(heading) && heading[after] == '(' {
					if closeP := strings.IndexByte(heading[after+1:], ')'); closeP >= 0 {
						b.WriteString(heading[i+1 : i+1+end])
						i = after + 1 + closeP + 1
						continue
					}
				}
			}
			b.WriteByte(heading[i])
			i++
		default:
			b.WriteByte(heading[i])
			i++
		}
	}
	return b.String()
}

func githubSlug(heading string) string {
	plain := stripInlineMarkdownForSlug(strings.TrimSpace(heading))
	var b strings.Builder
	b.Grow(len(plain))
	for _, r := range strings.ToLower(plain) {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r), r == '-', r == '_':
			b.WriteRune(r)
		case r == ' ':
			b.WriteByte('-')
		}
	}
	return b.String()
}

func extractHeadingSlugs(content string) map[string]bool {
	slugs := make(map[string]bool)
	counts := make(map[string]int)
	var fenceChar byte
	var fenceLen int

	for _, line := range strings.Split(content, "\n") {
		if fenceLen > 0 {
			if isClosingFence(line, fenceChar, fenceLen) {
				fenceChar, fenceLen = 0, 0
			}
			continue
		}
		if ch, n, ok := parseFenceMarker(line); ok {
			fenceChar, fenceLen = ch, n
			continue
		}
		m := atxHeadingRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		base := githubSlug(m[1])
		if base == "" {
			continue
		}
		n := counts[base]
		counts[base] = n + 1
		if n == 0 {
			slugs[base] = true
		} else {
			slugs[fmt.Sprintf("%s-%d", base, n)] = true
		}
	}
	return slugs
}

func isExternalURL(target string) bool {
	lower := strings.ToLower(target)
	for _, prefix := range []string{"http://", "https://", "mailto:", "file://", "//"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func auditMarkdownDocs(root string) []string {
	files, err := collectMarkdownFiles(root)
	if err != nil {
		return []string{fmt.Sprintf("collectMarkdownFiles: %v", err)}
	}
	slugCache := make(map[string]map[string]bool)
	loadSlugs := func(fullPath string) (map[string]bool, error) {
		clean := filepath.Clean(fullPath)
		if s, ok := slugCache[clean]; ok {
			return s, nil
		}
		data, err := os.ReadFile(clean)
		if err != nil {
			return nil, err
		}
		s := extractHeadingSlugs(string(data))
		slugCache[clean] = s
		return s, nil
	}

	var errs []string
	for _, rel := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		data, err := os.ReadFile(full)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: read error: %v", rel, err))
			continue
		}
		content := string(data)
		slugCache[filepath.Clean(full)] = extractHeadingSlugs(content)

		for _, link := range extractMarkdownLinks(content) {
			if isExternalURL(link.target) {
				continue
			}
			relTarget, anchor, hasAnchor := strings.Cut(link.target, "#")
			relTarget, _, _ = strings.Cut(relTarget, "?")

			targetPath := full
			if relTarget != "" {
				targetPath = filepath.Join(filepath.Dir(full), filepath.FromSlash(relTarget))
				info, err := os.Stat(targetPath)
				if err != nil {
					errs = append(errs, fmt.Sprintf("%s:%d: broken link %q: target does not exist", rel, link.line, link.target))
					continue
				}
				if info.IsDir() {
					continue
				}
			}
			if hasAnchor && anchor != "" && strings.EqualFold(filepath.Ext(targetPath), ".md") {
				slugs, err := loadSlugs(targetPath)
				if err != nil {
					errs = append(errs, fmt.Sprintf("%s:%d: broken link %q: %v", rel, link.line, link.target, err))
					continue
				}
				if !slugs[strings.ToLower(anchor)] {
					errs = append(errs, fmt.Sprintf("%s:%d: broken anchor %q", rel, link.line, link.target))
				}
			}
		}
	}

	errs = append(errs, auditExampleIndex(root)...)
	return errs
}

func discoverExampleFiles(root string) ([]string, error) {
	if _, err := os.Stat(filepath.Join(root, ".git")); err == nil {
		out, err := exec.Command("git", "-C", root, "ls-files", "test/examples/*_test.go").Output()
		if err == nil {
			var files []string
			for line := range strings.SplitSeq(string(out), "\n") {
				trimmed := strings.TrimSpace(line)
				if trimmed != "" {
					files = append(files, filepath.ToSlash(trimmed))
				}
			}
			slices.Sort(files)
			return files, nil
		}
	}
	matches, err := filepath.Glob(filepath.Join(root, "test", "examples", "*_test.go"))
	if err != nil {
		return nil, err
	}
	files := make([]string, 0, len(matches))
	for _, m := range matches {
		rel, err := filepath.Rel(root, m)
		if err != nil {
			return nil, err
		}
		files = append(files, filepath.ToSlash(rel))
	}
	slices.Sort(files)
	return files, nil
}

func auditExampleIndex(root string) []string {
	examples, err := discoverExampleFiles(root)
	if err != nil {
		return []string{fmt.Sprintf("discoverExampleFiles: %v", err)}
	}
	if len(examples) == 0 {
		return nil
	}
	indexPath := filepath.Join(root, "docs", "examples.md")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		return []string{fmt.Sprintf("docs/examples.md: %v", err)}
	}
	indexed := make(map[string]bool)
	indexDir := filepath.Dir(indexPath)
	for _, link := range extractMarkdownLinks(string(data)) {
		if isExternalURL(link.target) {
			continue
		}
		relTarget, _, _ := strings.Cut(link.target, "#")
		if relTarget == "" {
			continue
		}
		resolved := filepath.Join(indexDir, filepath.FromSlash(relTarget))
		if rel, err := filepath.Rel(root, resolved); err == nil {
			indexed[filepath.ToSlash(rel)] = true
		}
	}
	var errs []string
	for _, ex := range examples {
		if !indexed[ex] {
			errs = append(errs, fmt.Sprintf("docs/examples.md: unindexed example file %s", ex))
		}
	}
	return errs
}

func TestMarkdownDocs(t *testing.T) {
	if errs := auditMarkdownDocs(".."); len(errs) > 0 {
		t.Fatalf("markdown doc audit violations (%d):\n  - %s", len(errs), strings.Join(errs, "\n  - "))
	}
}

func TestMarkdownDocsAuditCatchesPlantedViolations(t *testing.T) {
	root := t.TempDir()
	mustWrite := func(rel, content string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWrite("README.md", "# Title\n\n"+
		"Broken file: [missing](docs/nope.md)\n"+
		"Broken anchor: [bad](#missing-anchor)\n"+
		"Valid anchor: [ok](#title)\n"+
		"Inline code ignored: `[ignored](docs/ignored-inline.md)`\n"+
		"```md\n"+
		"[fenced](docs/ignored-fenced.md)\n"+
		"```\n")
	mustWrite("docs/examples.md", "# Examples\n\n"+
		"| Test |\n| --- |\n"+
		"| [ok](../test/examples/listed_test.go) |\n")
	mustWrite("test/examples/listed_test.go", "package examples_test\n")
	mustWrite("test/examples/unlisted_test.go", "package examples_test\n")

	errs := auditMarkdownDocs(root)
	joined := strings.Join(errs, "\n")
	for _, want := range []string{
		`README.md:3: broken link "docs/nope.md"`,
		`README.md:4: broken anchor "#missing-anchor"`,
		"docs/examples.md: unindexed example file test/examples/unlisted_test.go",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected planted failure %q, got:\n%s", want, joined)
		}
	}
	for _, unexpected := range []string{
		"ignored-inline.md",
		"ignored-fenced.md",
		"/listed_test.go",
		"#title",
	} {
		if strings.Contains(joined, unexpected) {
			t.Fatalf("unexpected violation mentioning %q in:\n%s", unexpected, joined)
		}
	}
}
