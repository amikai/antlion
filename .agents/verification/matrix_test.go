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
						return m.name == id && m.property == name && slices.Contains(rowFacts, m.fact)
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
		if !strings.Contains(mainWorkflow, relCheck) {
			t.Errorf("formal verification skill %s is not invoked in .github/workflows/main.yml (want %s)", name, relCheck)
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

	codeChange := splitBuf.String() + "\nvar unexpectedDriftSentinel = 1\n"
	if err := os.WriteFile(splitPath, []byte(codeChange), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runDrift(); err == nil {
		t.Fatalf("expected code change to fail --drift-only, got pass:\n%s", out)
	}
}
