package verification

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func matrixRows(t *testing.T, doc, heading string, columns int) map[string][]string {
	t.Helper()
	_, section, ok := strings.Cut(doc, "## "+heading+"\n")
	if !ok {
		t.Fatalf("missing matrix for %s", heading)
	}
	section, _, _ = strings.Cut(section, "\n## ")
	rows := map[string][]string{}
	for line := range strings.Lines(section) {
		if !strings.HasPrefix(line, "| ") || strings.HasPrefix(line, "| Invariant ") || strings.HasPrefix(line, "| Property ") {
			continue
		}
		cells := strings.Split(strings.Trim(strings.TrimSpace(line), "| "), " | ")
		if len(cells) != columns || rows[cells[0]] != nil {
			t.Fatalf("%s: malformed or duplicate matrix row %q", heading, line)
		}
		rows[cells[0]] = cells
	}
	if len(rows) == 0 {
		t.Fatalf("empty matrix for %s", heading)
	}
	return rows
}

func TestVerificationMatrix(t *testing.T) {
	read := func(path string) string {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return strings.ReplaceAll(string(data), "\r\n", "\n")
	}
	doc := read("README.md")
	testNames := regexp.MustCompile(`(?m)^func (Test\w+)\(`)
	loadedTests := map[string]map[string]bool{}
	loadTests := func(pkg string) map[string]bool {
		if tests := loadedTests[pkg]; tests != nil {
			return tests
		}
		tests := map[string]bool{}
		files, err := filepath.Glob(filepath.Join("..", "..", pkg, "*_test.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			for _, match := range testNames.FindAllStringSubmatch(read(file), -1) {
				tests[match[1]] = true
			}
		}
		loadedTests[pkg] = tests
		return tests
	}
	factDecl := regexp.MustCompile(`(?m)^(\w+) == `)
	documented := map[string]bool{}
	documentedFacts := map[string]bool{}
	declaredFacts := map[string]map[string]bool{}
	directives := regexp.MustCompile(`(?m)^(?:SPECIFICATION|INVARIANT|PROPERTY) +\w+$`)
	for _, model := range []struct {
		name, thorough, skill string
		cases                 []mutation
	}{
		{"WiretestSync", "WiretestThorough", "wiretest-synchronization", wire},
		{"WiretestScheduler", "WiretestSchedulerThorough", "wiretest-synchronization", wire},
		{"WiretestFaultTeardown", "WiretestFaultTeardownThorough", "wiretest-synchronization", wire},
		{"WiretestDialQueue", "WiretestDialQueueThorough", "wiretest-synchronization", wire},
		{"StreamctlGate", "StreamctlGateThorough", "wiretest-synchronization", wire},
		{"NetconfSessionProtocol", "NetconfThorough", "netconftest-session-protocol", netconf},
		{"NetconfTimeout", "", "netconftest-session-protocol", netconf},
		{"WaitForNotification", "WaitForNotificationThorough", "waitfor-notification", waitfor},
	} {
		dir := filepath.Join("..", "skills", model.skill, "model")
		pkg, _, _ := strings.Cut(model.skill, "-")
		if declaredFacts[model.skill] == nil {
			checker := read(filepath.Join("..", "skills", model.skill, "scripts", "check.go"))
			_, block, ok := strings.Cut(checker, "---- MODULE CodeFacts ----\n")
			if !ok {
				t.Fatalf("%s missing CodeFacts template", model.skill)
			}
			block, _, ok = strings.Cut(block, "\n====")
			if !ok {
				t.Fatalf("%s missing CodeFacts end delimiter", model.skill)
			}
			facts := map[string]bool{}
			for _, match := range factDecl.FindAllStringSubmatch(block, -1) {
				facts[match[1]] = true
			}
			declaredFacts[model.skill] = facts
		}
		checkTests := func(name, list string) {
			t.Helper()
			for _, test := range strings.Split(list, ", ") {
				testPkg := pkg
				testName := test
				if p, tn, ok := strings.Cut(test, "."); ok {
					testPkg, testName = p, tn
				}
				if !loadTests(testPkg)[testName] {
					t.Errorf("%s.%s refers to unknown test %s", model.name, name, test)
				}
			}
		}
		checkProgress := func(heading string, controls []fairnessControl) []string {
			t.Helper()
			var props []string
			progress := matrixRows(t, doc, heading, 4)
			if len(progress) != len(controls) {
				t.Errorf("%s has %d rows for %d controls", heading, len(progress), len(controls))
			}
			for _, control := range controls {
				props = append(props, "PROPERTY "+control.property)
				row := progress[control.property]
				if row == nil {
					t.Errorf("%s missing %s", heading, control.property)
					continue
				}
				if row[2] != control.name {
					t.Errorf("%s control = %q, want %q", control.property, row[2], control.name)
				}
				checkTests(control.property, row[3])
			}
			return props
		}
		rows := matrixRows(t, doc, model.name, 5)
		var want []string
		kind := "INVARIANT "
		switch model.name {
		case "WiretestScheduler":
			want = append(want, "SPECIFICATION SchedulerSpec")
			want = append(want, checkProgress("Scheduler liveness", schedulerControls)...)
		case "WiretestFaultTeardown":
			want = append(want, "SPECIFICATION FaultTeardownSpec")
			want = append(want, checkProgress("Fault teardown liveness", faultTeardownControls)...)
		case "WiretestDialQueue":
			want = append(want, "SPECIFICATION DialQueueSpec")
			want = append(want, checkProgress("Dial queue liveness", dialQueueControls)...)
		case "StreamctlGate":
			want = append(want, "SPECIFICATION GateSpec")
			want = append(want, checkProgress("Streamctl gate liveness", gateControls)...)
		case "NetconfTimeout":
			want = append(want, "SPECIFICATION TimeoutSpec", "INVARIANT ConfirmedCommitSafety", "INVARIANT RunningLockExcludesForeignConfirmedCommit", "INVARIANT CandidateLockAndRollbackSafety")
			kind = "PROPERTY "
		case "WaitForNotification":
			want = append(want, "SPECIFICATION WaitForSpec")
			want = append(want, checkProgress("WaitFor liveness", waitforControls)...)
		}
		for name := range rows {
			want = append(want, kind+name)
		}
		slices.Sort(want)
		for _, cfg := range []string{model.name, model.thorough} {
			if cfg == "" {
				continue
			}
			got := directives.FindAllString(read(filepath.Join(dir, cfg+".cfg")), -1)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("%s directives differ\n got %q\nwant %q", cfg, got, want)
			}
		}
		for name, cells := range rows {
			var rowFacts []string
			if cells[2] != "-" {
				rowFacts = strings.Split(cells[2], ", ")
				for _, fact := range rowFacts {
					if !declaredFacts[model.skill][fact] {
						t.Errorf("%s.%s refers to unknown AST fact %s", model.name, name, fact)
					}
					documentedFacts[model.skill+"/"+fact] = true
				}
			}
			checkTests(name, cells[4])
			if cells[3] != "-" {
				for _, id := range strings.Split(cells[3], ", ") {
					documented[pkg+"/"+id] = true
					found := slices.ContainsFunc(model.cases, func(m mutation) bool {
						if m.name != id || m.property != name || !slices.Contains(rowFacts, m.fact) {
							return false
						}
						for _, ef := range m.extraFacts {
							if !declaredFacts[model.skill][ef] {
								t.Errorf("%s.%s mutant %q refers to unknown extraFact %s", model.name, name, m.name, ef)
							}
						}
						return true
					})
					if !found {
						t.Errorf("%s.%s has no matching mutant and fact for %q", model.name, name, id)
					}
				}
			}
		}
	}
	for skill, facts := range declaredFacts {
		for fact := range facts {
			if !documentedFacts[skill+"/"+fact] {
				t.Errorf("undocumented AST fact %s/%s", skill, fact)
			}
		}
	}
	for _, suite := range []struct {
		pkg   string
		cases []mutation
	}{
		{"wiretest", wire},
		{"netconftest", netconf},
		{"waitfor", waitfor},
	} {
		for _, m := range suite.cases {
			if !documented[suite.pkg+"/"+m.name] {
				t.Errorf("undocumented mutant %s/%s", suite.pkg, m.name)
			}
		}
	}

	fizzSpec := read(filepath.Join("..", "skills", "wiretest-fizzbee-mbt", "model", "WiretestNetDial.fizz"))
	assertionDecl := regexp.MustCompile(`(?m)^always assertion (\w+):`)
	var wantAssertions []string
	for _, match := range assertionDecl.FindAllStringSubmatch(fizzSpec, -1) {
		wantAssertions = append(wantAssertions, match[1])
	}
	slices.Sort(wantAssertions)

	fizzRows := matrixRows(t, doc, "WiretestNetDial", 4)
	gotAssertions := make([]string, 0, len(fizzRows))
	for name := range fizzRows {
		gotAssertions = append(gotAssertions, name)
	}
	slices.Sort(gotAssertions)
	if !slices.Equal(gotAssertions, wantAssertions) {
		t.Errorf("WiretestNetDial assertions differ\n got %q\nwant %q", gotAssertions, wantAssertions)
	}

	fizzMBTRows := matrixRows(t, doc, "WiretestNetDial MBT", 4)
	fizzSkill := read(filepath.Join("..", "skills", "wiretest-fizzbee-mbt", "SKILL.md"))
	for name := range fizzMBTRows {
		if !strings.Contains(fizzSkill, "**"+name+".**") {
			t.Errorf("WiretestNetDial MBT property %s is not documented in wiretest-fizzbee-mbt/SKILL.md", name)
		}
	}

	wireTests := loadTests("wiretest")
	knownFizzMutations := map[string]string{
		fizzbeeModelMutationName: fizzbeeModelMutationProperty,
	}
	for _, m := range fizzbeeGoMutations {
		if m.property == "" {
			t.Errorf("FizzBee mutant %q missing property binding", m.name)
		}
		knownFizzMutations[m.name] = m.property
	}
	documentedFizzMutations := map[string]bool{}
	for _, section := range []struct {
		heading string
		rows    map[string][]string
	}{
		{"WiretestNetDial", fizzRows},
		{"WiretestNetDial MBT", fizzMBTRows},
	} {
		for name, cells := range section.rows {
			if cells[2] != "-" {
				for _, id := range strings.Split(cells[2], ", ") {
					wantProp, ok := knownFizzMutations[id]
					if !ok {
						t.Errorf("%s.%s refers to unknown FizzBee mutant %q", section.heading, name, id)
					} else if wantProp != name {
						t.Errorf("%s.%s binds FizzBee mutant %q, want property %q", section.heading, name, id, wantProp)
					}
					documentedFizzMutations[id] = true
				}
			}
			for _, test := range strings.Split(cells[3], ", ") {
				if !wireTests[test] {
					t.Errorf("%s.%s refers to unknown test %s", section.heading, name, test)
				}
			}
		}
	}
	for id := range knownFizzMutations {
		if !documentedFizzMutations[id] {
			t.Errorf("undocumented FizzBee mutant wiretest/%s", id)
		}
	}
}

func TestSkillWiringAndDrift(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	skillsDir := filepath.Join(repoRoot, ".agents", "skills")
	entries, err := os.ReadDir(skillsDir)
	if err != nil {
		t.Fatal(err)
	}
	matrixSrcBytes, err := os.ReadFile("matrix_test.go")
	if err != nil {
		t.Fatal(err)
	}
	mainWorkflowBytes, err := os.ReadFile(filepath.Join(repoRoot, ".github", "workflows", "main.yml"))
	if err != nil {
		t.Fatal(err)
	}
	matrixSrc := string(matrixSrcBytes)
	mainWorkflow := string(mainWorkflowBytes)

	var formalSkills []string
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		name := ent.Name()
		skillMD := filepath.Join(skillsDir, name, "SKILL.md")
		checkGo := filepath.Join(skillsDir, name, "scripts", "check.go")
		if _, err := os.Stat(skillMD); err != nil {
			continue
		}
		if _, err := os.Stat(checkGo); err != nil {
			continue
		}
		formalSkills = append(formalSkills, name)

		if !strings.Contains(matrixSrc, `"`+name+`"`) {
			t.Errorf("formal verification skill %s is missing from .agents/verification/matrix_test.go", name)
		}
		relCheck := "./.agents/skills/" + name + "/scripts/check.go"
		if !workflowHasActiveSkillCheck(mainWorkflow, relCheck) {
			t.Errorf("formal verification skill %s is not actively invoked with --thorough and --strict-drift in .github/workflows/main.yml (want %s)", name, relCheck)
		}
	}
	if len(formalSkills) < 4 {
		t.Fatalf("discovered %d formal verification skills, want at least 4", len(formalSkills))
	}

	for _, skill := range formalSkills {
		t.Run(skill, func(t *testing.T) {
			t.Parallel()
			script := filepath.Join(".agents", "skills", skill, "scripts", "check.go")
			cmd := exec.CommandContext(t.Context(), "go", "run", script, "--drift-only")
			cmd.Dir = repoRoot
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s failed --drift-only; load .agents/skills/%s/SKILL.md and run go run ./.agents/skills/%s/scripts/check.go --thorough:\n%s",
					skill, skill, skill, out)
			}
		})
	}
}

func TestASTDigestInvarianceAndSensitivity(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	sandbox := t.TempDir()
	for _, rel := range []string{
		"internal",
		"netconftest",
		filepath.Join(".agents", "skills", "netconftest-session-protocol"),
	} {
		dst := filepath.Join(sandbox, rel)
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(dst, os.DirFS(filepath.Join(repoRoot, rel))); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		data, err := os.ReadFile(filepath.Join(repoRoot, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sandbox, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	checker := filepath.Join(t.TempDir(), "netconf-check")
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", checker,
		filepath.Join(".agents", "skills", "netconftest-session-protocol", "scripts", "check.go"))
	buildCmd.Dir = sandbox
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build checker: %v\n%s", err, out)
	}
	runDrift := func() (string, error) {
		cmd := exec.CommandContext(t.Context(), checker, "--drift-only")
		cmd.Dir = sandbox
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	pkgDir := filepath.Join(sandbox, "netconftest")
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		t.Fatal(err)
	}
	var targetPath string
	var targetAST *ast.File
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") ||
			name == "framing.go" || name == "message.go" {
			continue
		}
		full := filepath.Join(pkgDir, name)
		af, err := parser.ParseFile(fset, full, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		funcCount := 0
		for _, d := range af.Decls {
			if _, ok := d.(*ast.FuncDecl); ok {
				funcCount++
			}
		}
		if funcCount >= 2 {
			targetPath = full
			targetAST = af
			break
		}
	}
	if targetPath == "" {
		t.Fatal("found no covered netconftest file with >= 2 functions")
	}
	origBytes, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatal(err)
	}

	commented := "// Package-level doc comment edit.\n" + string(origBytes) + "\n// Trailing comment edit.\n"
	if err := os.WriteFile(targetPath, []byte(commented), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runDrift(); err != nil {
		t.Fatalf("comment-only edit triggered drift: %v\n%s", err, out)
	}

	var movedFunc *ast.FuncDecl
	var keptDecls []ast.Decl
	var importDecls []ast.Decl
	for i := len(targetAST.Decls) - 1; i >= 0; i-- {
		if fn, ok := targetAST.Decls[i].(*ast.FuncDecl); ok && movedFunc == nil {
			movedFunc = fn
			continue
		}
		keptDecls = append(keptDecls, targetAST.Decls[i])
	}
	slices.Reverse(keptDecls)
	for _, d := range targetAST.Decls {
		if gd, ok := d.(*ast.GenDecl); ok && gd.Tok == token.IMPORT {
			importDecls = append(importDecls, gd)
		}
	}
	trimmedAST := &ast.File{Name: targetAST.Name, Decls: keptDecls}
	splitAST := &ast.File{Name: ast.NewIdent(targetAST.Name.Name), Decls: append(importDecls, movedFunc)}

	var trimmedBuf, splitBuf bytes.Buffer
	if err := format.Node(&trimmedBuf, fset, trimmedAST); err != nil {
		t.Fatal(err)
	}
	if err := format.Node(&splitBuf, fset, splitAST); err != nil {
		t.Fatal(err)
	}
	splitPath := filepath.Join(pkgDir, "zz_split_invariance.go")
	if err := os.WriteFile(targetPath, trimmedBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(splitPath, splitBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runDrift(); err != nil {
		t.Fatalf("intra-package file split triggered drift: %v\n%s", err, out)
	}

	renamedPath := filepath.Join(pkgDir, "zz_split_renamed.go")
	if err := os.Rename(splitPath, renamedPath); err != nil {
		t.Fatal(err)
	}
	if out, err := runDrift(); err != nil {
		t.Fatalf("ordinary file rename triggered drift: %v\n%s", err, out)
	}

	windowsPath := filepath.Join(pkgDir, "zz_split_windows.go")
	if err := os.Rename(renamedPath, windowsPath); err != nil {
		t.Fatal(err)
	}
	if out, err := runDrift(); err == nil {
		t.Fatalf("expected _windows.go rename to fail --drift-only, got pass:\n%s", out)
	}

	codeChange := splitBuf.String() + "\nvar unexpectedDriftSentinel = 1\n"
	if err := os.WriteFile(renamedPath, []byte(codeChange), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(windowsPath)
	if out, err := runDrift(); err == nil {
		t.Fatalf("expected code change to fail --drift-only, got pass:\n%s", out)
	}
}

func workflowHasActiveSkillCheck(yaml, relCheck string) bool {
	lines := strings.Split(strings.ReplaceAll(yaml, "\r\n", "\n"), "\n")
	indentOf := func(s string) int {
		return len(s) - len(strings.TrimLeft(s, " "))
	}
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed != "steps:" {
			continue
		}
		stepsInd := indentOf(lines[i])
		j := i + 1
		for j < len(lines) {
			cur := lines[j]
			ct := strings.TrimSpace(cur)
			if ct == "" || strings.HasPrefix(ct, "#") {
				j++
				continue
			}
			ind := indentOf(cur)
			if ind <= stepsInd && !strings.HasPrefix(ct, "- ") {
				break
			}
			if !strings.HasPrefix(ct, "- ") {
				j++
				continue
			}
			stepInd := ind
			var stepLines []string
			stepLines = append(stepLines, strings.Repeat(" ", stepInd+2)+strings.TrimPrefix(ct, "- "))
			j++
			for j < len(lines) {
				nc := lines[j]
				nt := strings.TrimSpace(nc)
				if nt == "" || strings.HasPrefix(nt, "#") {
					stepLines = append(stepLines, nc)
					j++
					continue
				}
				nInd := indentOf(nc)
				if nInd < stepInd || (nInd == stepInd && strings.HasPrefix(nt, "- ")) || (nInd <= stepsInd && !strings.HasPrefix(nt, "- ")) {
					break
				}
				stepLines = append(stepLines, nc)
				j++
			}
			if stepRunsSkillCheck(stepLines, relCheck) {
				return true
			}
		}
	}
	return false
}

func stepRunsSkillCheck(stepLines []string, relCheck string) bool {
	indentOf := func(s string) int {
		return len(s) - len(strings.TrimLeft(s, " "))
	}
	var runCmds []string
	for i := 0; i < len(stepLines); i++ {
		t := strings.TrimSpace(stepLines[i])
		if strings.HasPrefix(t, "if:") {
			val := strings.TrimSpace(stripShellComment(strings.TrimPrefix(t, "if:")))
			if strings.EqualFold(val, "false") || strings.EqualFold(strings.ReplaceAll(val, " ", ""), "${{false}}") {
				return false
			}
			continue
		}
		if !strings.HasPrefix(t, "run:") {
			continue
		}
		runInd := indentOf(stepLines[i])
		rest := strings.TrimSpace(strings.TrimPrefix(t, "run:"))
		switch rest {
		case "|", "|-", "|+", ">", ">-", ">+":
			folded := strings.HasPrefix(rest, ">")
			var block []string
			for i+1 < len(stepLines) {
				next := stepLines[i+1]
				nt := strings.TrimSpace(next)
				if nt == "" {
					if folded {
						block = append(block, "")
					}
					i++
					continue
				}
				if indentOf(next) <= runInd {
					break
				}
				block = append(block, nt)
				i++
			}
			if folded {
				var cur []string
				for _, b := range block {
					if b == "" {
						if len(cur) > 0 {
							runCmds = append(runCmds, strings.Join(cur, " "))
							cur = nil
						}
						continue
					}
					cur = append(cur, b)
				}
				if len(cur) > 0 {
					runCmds = append(runCmds, strings.Join(cur, " "))
				}
			} else {
				runCmds = append(runCmds, block...)
			}
		default:
			if rest != "" {
				runCmds = append(runCmds, stripShellComment(rest))
			}
		}
	}
	return shellInvokesSkillCheck(runCmds, relCheck)
}

func stripShellComment(line string) string {
	var quote byte
	escaped := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && quote != '\'' {
			escaped = true
			continue
		}
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if c == '#' && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t') {
			return strings.TrimSpace(line[:i])
		}
	}
	return strings.TrimSpace(line)
}

func splitShellCommands(lines []string) []string {
	var joined []string
	var cur strings.Builder
	for _, raw := range lines {
		line := stripShellComment(raw)
		if line == "" {
			continue
		}
		if trimmed, ok := strings.CutSuffix(line, "\\"); ok {
			cur.WriteString(trimmed)
			cur.WriteByte(' ')
			continue
		}
		cur.WriteString(line)
		joined = append(joined, cur.String())
		cur.Reset()
	}
	if cur.Len() > 0 {
		joined = append(joined, cur.String())
	}
	var cmds []string
	for _, line := range joined {
		var quote byte
		escaped := false
		start := 0
		flush := func(end int) {
			if part := strings.TrimSpace(line[start:end]); part != "" {
				cmds = append(cmds, part)
			}
		}
		for i := 0; i < len(line); i++ {
			c := line[i]
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' && quote != '\'' {
				escaped = true
				continue
			}
			if quote != 0 {
				if c == quote {
					quote = 0
				}
				continue
			}
			if c == '\'' || c == '"' {
				quote = c
				continue
			}
			switch c {
			case ';', '(', ')':
				flush(i)
				start = i + 1
			case '&', '|':
				flush(i)
				if i+1 < len(line) && line[i+1] == c {
					i++
				}
				start = i + 1
			}
		}
		flush(len(line))
	}
	return cmds
}

func shellFields(cmd string) []string {
	var out []string
	var cur strings.Builder
	var quote byte
	escaped := false
	inTok := false
	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			inTok = true
			continue
		}
		if c == '\\' && quote != '\'' {
			escaped = true
			inTok = true
			continue
		}
		if quote != 0 {
			if c == quote {
				quote = 0
			} else {
				cur.WriteByte(c)
			}
			inTok = true
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			inTok = true
		case ' ', '\t':
			if inTok {
				out = append(out, cur.String())
				cur.Reset()
				inTok = false
			}
		default:
			cur.WriteByte(c)
			inTok = true
		}
	}
	if inTok {
		out = append(out, cur.String())
	}
	return out
}

func shellInvokesSkillCheck(lines []string, relCheck string) bool {
	for _, cmd := range splitShellCommands(lines) {
		toks := shellFields(cmd)
		for len(toks) > 0 && strings.Contains(toks[0], "=") && !strings.HasPrefix(toks[0], "-") {
			toks = toks[1:]
		}
		if len(toks) < 3 || toks[0] != "go" || toks[1] != "run" {
			continue
		}
		var hasTarget, hasThorough, hasStrict bool
		for _, tok := range toks[2:] {
			switch tok {
			case relCheck:
				hasTarget = true
			case "--thorough", "-thorough":
				hasThorough = true
			case "--strict-drift", "-strict-drift":
				hasStrict = true
			}
		}
		if hasTarget && hasThorough && hasStrict {
			return true
		}
	}
	return false
}

func TestWorkflowHasActiveSkillCheck(t *testing.T) {
	mainBytes, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "main.yml"))
	if err != nil {
		t.Fatal(err)
	}
	const want = "./.agents/skills/wiretest-synchronization/scripts/check.go"
	if !workflowHasActiveSkillCheck(string(mainBytes), want) {
		t.Fatalf("expected main.yml to actively invoke %s", want)
	}
	const foo = "./.agents/skills/foo/scripts/check.go"
	cases := []struct {
		name string
		yaml string
		want bool
	}{
		{"active_block", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: |\n          go run " + foo + " --thorough --strict-drift\n", true},
		{"active_folded", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: >-\n          go run " + foo + "\n          --thorough --strict-drift\n", true},
		{"commented_out", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: |\n          # go run " + foo + " --thorough --strict-drift\n", false},
		{"echo_only", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: echo go run " + foo + " --thorough --strict-drift\n", false},
		{"if_false", "jobs:\n  m:\n    steps:\n      - name: Check\n        if: false\n        run: go run " + foo + " --thorough --strict-drift\n", false},
		{"if_expr_false", "jobs:\n  m:\n    steps:\n      - name: Check\n        if: ${{ false }}\n        run: go run " + foo + " --thorough --strict-drift\n", false},
		{"missing_strict_drift", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: go run " + foo + " --thorough\n", false},
		{"missing_thorough", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: go run " + foo + " --strict-drift\n", false},
		{"trailing_comment_hides_flag", "jobs:\n  m:\n    steps:\n      - name: Check\n        run: go run " + foo + " --thorough # --strict-drift\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := workflowHasActiveSkillCheck(tc.yaml, foo); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestApplyEditsCommentResilience(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "tacacstest")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(dst, os.DirFS(filepath.Join(repoRoot, "tacacstest"))); err != nil {
		t.Fatal(err)
	}
	srvPath := filepath.Join(dst, "server.go")
	raw, err := os.ReadFile(srvPath)
	if err != nil {
		t.Fatal(err)
	}
	src := strings.ReplaceAll(string(raw),
		"// Scan once more: a request recorded by now must win over ctx.",
		"// Re-scan after context cancellation.\n\t\t\t// Extra inline comment.")
	if src == string(raw) {
		t.Fatal("failed to locate target comment in tacacstest/server.go")
	}
	if err := os.WriteFile(srvPath, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	idx := slices.IndexFunc(waitfor, func(m mutation) bool { return m.name == "ctx-direct-return-tacacs" })
	if idx < 0 {
		t.Fatal("missing ctx-direct-return-tacacs mutant")
	}
	if got := applyEditsInDir(t, dst, waitfor[idx].edits); len(got) != 1 {
		t.Fatalf("expected 1 modified file, got %d", len(got))
	}
}

func TestApplyEditsMultiFileSplitAndImportAdjust(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	sandbox := t.TempDir()
	for _, rel := range []string{"internal", "netconftest"} {
		dst := filepath.Join(sandbox, rel)
		if err := os.MkdirAll(dst, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(dst, os.DirFS(filepath.Join(repoRoot, rel))); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		data, err := os.ReadFile(filepath.Join(repoRoot, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sandbox, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	sessPath := filepath.Join(sandbox, "netconftest", "session.go")
	fset := token.NewFileSet()
	af, err := parser.ParseFile(fset, sessPath, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var movedSpec *ast.TypeSpec
	var keptDecls []ast.Decl
	for _, d := range af.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			keptDecls = append(keptDecls, d)
			continue
		}
		var keptSpecs []ast.Spec
		for _, sp := range gd.Specs {
			ts := sp.(*ast.TypeSpec)
			if ts.Name.Name == "session" {
				movedSpec = ts
				continue
			}
			keptSpecs = append(keptSpecs, sp)
		}
		if len(keptSpecs) > 0 {
			gd.Specs = keptSpecs
			keptDecls = append(keptDecls, gd)
		}
	}
	if movedSpec == nil {
		t.Fatal("type session not found in netconftest/session.go")
	}
	af.Decls = keptDecls
	var trimmed bytes.Buffer
	if err := format.Node(&trimmed, fset, af); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sessPath, trimmed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	splitAST := &ast.File{
		Name: ast.NewIdent("netconftest"),
		Decls: []ast.Decl{
			&ast.GenDecl{
				Tok: token.IMPORT,
				Specs: []ast.Spec{
					&ast.ImportSpec{Path: &ast.BasicLit{Kind: token.STRING, Value: `"context"`}},
					&ast.ImportSpec{Path: &ast.BasicLit{Kind: token.STRING, Value: `"github.com/amikai/antlion/internal/lock"`}},
				},
			},
			&ast.GenDecl{
				Tok:   token.TYPE,
				Specs: []ast.Spec{movedSpec},
			},
		},
	}
	var splitBuf bytes.Buffer
	if err := format.Node(&splitBuf, fset, splitAST); err != nil {
		t.Fatal(err)
	}
	splitPath := filepath.Join(sandbox, "netconftest", "session_type.go")
	if err := os.WriteFile(splitPath, splitBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	idx := slices.IndexFunc(netconf, func(m mutation) bool { return m.name == "sync-mutex" })
	if idx < 0 {
		t.Fatal("missing sync-mutex mutant")
	}
	mutated := applyEditsInDir(t, filepath.Join(sandbox, "netconftest"), netconf[idx].edits)
	if len(mutated) != 2 {
		t.Fatalf("expected 2 modified files after splitting type session, got %d (%v)", len(mutated), mutated)
	}
	for p, content := range mutated {
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "./netconftest")
	buildCmd.Dir = sandbox
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("mutated split netconftest failed to build: %v\n%s", err, out)
	}
}
