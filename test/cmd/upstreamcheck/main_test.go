package main

import (
	"archive/zip"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func testEnv(tags ...string) buildEnv {
	m := make(map[string]bool, len(tags))
	for _, tag := range tags {
		m[tag] = true
	}
	return buildEnv{stdTrue: m}
}

func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDetectCustomTags(t *testing.T) {
	linuxEnv := testEnv("linux", "amd64", "unix", "gc", "go1.26", "go1.27")
	winEnv := testEnv("windows", "amd64", "gc", "go1.26", "go1.27")

	cases := []struct {
		name  string
		env   buildEnv
		files map[string]string
		want  []string
	}{
		{
			name: "single custom tag on test-only package",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":      "module example.com/a\n\ngo 1.26\n",
				"pkg_test.go": "//go:build noassets\n\npackage a_test\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "untagged helper does not mask custom-tagged test file",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":      "module example.com/a\n\ngo 1.26\n",
				"helper.go":   "package a\n",
				"pkg_test.go": "//go:build noassets\n\npackage a_test\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "implicit filename OS constraint excludes inactive test sibling",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":              "module example.com/a\n\ngo 1.26\n",
				"win_windows_test.go": "package a_test\n",
				"linux_test.go":       "//go:build noassets\n\npackage a_test\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "unix tag not forced on windows",
			env:  winEnv,
			files: map[string]string{
				"go.mod":       "module example.com/a\n\ngo 1.26\n",
				"unix_test.go": "//go:build unix\n\npackage a_test\n",
			},
			want: nil,
		},
		{
			name: "windows tag not forced on linux",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":      "module example.com/a\n\ngo 1.26\n",
				"win_test.go": "//go:build windows\n\npackage a_test\n",
			},
			want: nil,
		},
		{
			name: "ignore tag skipped",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"gen.go": "//go:build ignore\n\npackage main\n",
			},
			want: nil,
		},
		{
			name: "compound unix and custom tag enabled on unix",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build unix && customtag\n\npackage a\n",
			},
			want: []string{"customtag"},
		},
		{
			name: "compound unix and custom tag not enabled on windows",
			env:  winEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build unix && customtag\n\npackage a\n",
			},
			want: nil,
		},
		{
			name: "or picks matching platform branch",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build (windows && wintag) || (unix && unixtag)\n\npackage a\n",
			},
			want: []string{"unixtag"},
		},
		{
			name: "contradictory custom constraint rejected",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build customtag && !customtag\n\npackage a\n",
			},
			want: nil,
		},
		{
			name: "legacy plus build constraint supported",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "// +build legacytag\n\npackage a\n",
			},
			want: []string{"legacytag"},
		},
		{
			name: "go release tag not forced",
			env:  testEnv("linux", "amd64", "unix", "go1.20"),
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build go1.25\n\npackage a\n",
			},
			want: nil,
		},
		{
			name: "active sibling file avoids forcing custom tag",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":          "module example.com/a\n\ngo 1.26\n",
				"cluster_test.go": "//go:build customtag\n\npackage a_test\n",
				"remote_test.go":  "package a_test\n",
			},
			want: nil,
		},
		{
			name: "ignored and platform-excluded siblings still allow custom tag detection",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":           "module example.com/a\n\ngo 1.26\n",
				"ignored.go":       "//go:build ignore\n\npackage a\n",
				"ignored_linux.go": "//go:build ignore\n\npackage a\n",
				"win_only.go":      "//go:build windows\n\npackage a\n",
				"foo_windows.go":   "//go:build winonly\n\npackage a\n",
				"noassets.go":      "//go:build noassets\n\npackage a\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "ignored filename-tagged file does not trigger custom tag detection",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":           "module example.com/a\n\ngo 1.26\n",
				"ignored_linux.go": "//go:build ignore\n\npackage a\n",
			},
			want: nil,
		},
		{
			name: "multiline block comment before go:build supported",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "/*\nCopyright notice\nspanning lines\n*/\n//go:build noassets\n\npackage a\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "underscore and dot prefixed files do not suppress custom test tags",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":          "module example.com/a\n\ngo 1.26\n",
				"helper.go":       "package a\n",
				"_helper_test.go": "package a_test\n",
				".hidden_test.go": "package a_test\n",
				"doc_pkg_test.go": "package documentation\n",
				"real_test.go":    "//go:build noassets\n\npackage a_test\n",
			},
			want: []string{"noassets"},
		},
		{
			name: "nested submodule directory skipped",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":                 "module example.com/a\n\ngo 1.26\n",
				"a.go":                   "package a\n",
				"sub/go.mod":             "module example.com/a/sub\n\ngo 1.26\n",
				"sub/sub_custom_test.go": "//go:build subonly\n\npackage sub_test\n",
			},
			want: nil,
		},
		{
			name: "underscore directory skipped",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":               "module example.com/a\n\ngo 1.26\n",
				"a.go":                 "package a\n",
				"_draft/draft_test.go": "//go:build draftonly\n\npackage draft_test\n",
				"_draft/broken.go":     "not valid go syntax!!!\n",
			},
			want: nil,
		},
		{
			name: "plusbuild without blank line is doc comment",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "// +build customtag\npackage a\n",
			},
			want: nil,
		},
		{
			name: "plusbuild after block comment ignored",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "/* Copyright */\n// +build customtag\n\npackage a\n",
			},
			want: nil,
		},
		{
			name: "negated compound custom constraint satisfied",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build !(linux && !customtag)\n\npackage a\n",
			},
			want: []string{"customtag"},
		},
		{
			name: "implication custom constraint satisfied",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build tag1 && (!tag1 || tag2)\n\npackage a\n",
			},
			want: []string{"tag1", "tag2"},
		},
		{
			name: "mutually exclusive custom tags pick satisfiable branch",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod": "module example.com/a\n\ngo 1.26\n",
				"a.go":   "//go:build mode_a && !mode_b\n\npackage a\n",
				"b.go":   "//go:build mode_b && !mode_a\n\npackage a\n",
			},
			want: []string{"mode_a"},
		},
		{
			name: "internal test does not mask custom-tagged external test",
			env:  linuxEnv,
			files: map[string]string{
				"go.mod":           "module example.com/a\n\ngo 1.26\n",
				"a.go":             "package a\n",
				"internal_test.go": "package a\n",
				"external_test.go": "//go:build noassets\n\npackage a_test\n",
			},
			want: []string{"noassets"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeFiles(t, dir, tc.files)
			got, err := detectCustomTags(dir, tc.env)
			if err != nil {
				t.Fatalf("detectCustomTags: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("detectCustomTags = %v; want %v", got, tc.want)
			}
		})
	}
}

func TestDiscoverModules(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":                             "module example.com/root\n\ngo 1.26\n",
		"test/go.mod":                        "module example.com/root/test\n\ngo 1.26\n",
		"test/upstream/zeta/go.mod":          "module example.com/zeta\n\ngo 1.26\n",
		"test/upstream/zeta/zeta_test.go":    "//go:build special\n\npackage zeta_test\n",
		"test/upstream/alpha/go.mod":         "module example.com/alpha\n\ngo 1.26\n",
		"test/upstream/alpha/alpha_test.go":  "package alpha_test\n",
		"test/upstream/nomod/helper_test.go": "package nomod_test\n",
	})

	mods, err := discoverModules(root, testEnv("linux", "amd64", "unix", "go1.26", "go1.27"))
	if err != nil {
		t.Fatalf("discoverModules: %v", err)
	}
	if len(mods) != 2 {
		t.Fatalf("got %d modules (%v); want 2", len(mods), mods)
	}
	if mods[0].name != "alpha" || len(mods[0].tags) != 0 {
		t.Errorf("mods[0] = %+v; want name=alpha tags=nil", mods[0])
	}
	if mods[1].name != "zeta" || !reflect.DeepEqual(mods[1].tags, []string{"special"}) {
		t.Errorf("mods[1] = %+v; want name=zeta tags=[special]", mods[1])
	}
}

func TestDiscoverModulesFailsWhenEmpty(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":              "module example.com/root\n\ngo 1.26\n",
		"test/go.mod":         "module example.com/root/test\n\ngo 1.26\n",
		"test/upstream/.keep": "",
	})
	if _, err := discoverModules(root, currentBuildEnv()); err == nil {
		t.Fatal("discoverModules succeeded on empty upstream directory; want error")
	}
}

func TestRunEndToEnd(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":      "module example.com/root\n\ngo 1.26\n",
		"test/go.mod": "module example.com/root/test\n\ngo 1.26\n",

		"test/upstream/normal/go.mod": "module example.com/normal\n\ngo 1.26\n",
		"test/upstream/normal/normal_test.go": `package normal_test
import "testing"
func TestOK(t *testing.T) {}
`,

		"test/upstream/tagged/go.mod": "module example.com/tagged\n\ngo 1.26\n",
		"test/upstream/tagged/tagged_test.go": `//go:build customonly

package tagged_test
import "testing"
func TestTagged(t *testing.T) {}
`,

		"test/upstream/failing/go.mod": "module example.com/failing\n\ngo 1.26\n",
		"test/upstream/failing/failing_test.go": `package failing_test
import "testing"
func TestFail(t *testing.T) { t.Fatal("boom") }
`,
	})

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"-root", root, "-jobs", "2"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("run exited %d; want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}

	outStr := stdout.String()
	errStr := stderr.String()
	for _, want := range []string{
		"[ok] normal",
		"[ok] tagged (tags=customonly)",
		"[FAIL] failing",
	} {
		if !strings.Contains(outStr, want) {
			t.Errorf("stdout missing %q:\n%s", want, outStr)
		}
	}
	for _, want := range []string{
		"failing",
		"boom",
		"1/3 modules failed",
	} {
		if !strings.Contains(errStr, want) {
			t.Errorf("stderr missing %q:\n%s", want, errStr)
		}
	}

	stdout.Reset()
	stderr.Reset()
	code = run(t.Context(), []string{"-root", root, "-compile-only", "-jobs", "2"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run -compile-only exited %d; want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "3/3 modules passed") {
		t.Fatalf("stdout missing pass summary:\n%s", stdout.String())
	}
}

func TestRunHelperDoesNotMaskBrokenTaggedTest(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":      "module example.com/root\n\ngo 1.26\n",
		"test/go.mod": "module example.com/root/test\n\ngo 1.26\n",

		"test/upstream/masked/go.mod":          "module example.com/masked\n\ngo 1.26\n",
		"test/upstream/masked/helper.go":       "package masked\n",
		"test/upstream/masked/_helper_test.go": "package masked_test\n",
		"test/upstream/masked/broken_test.go": `//go:build noassets

package masked_test
import "testing"
func TestBroken(t *testing.T) { undefinedSymbol() }
`,
	})

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"-root", root, "-compile-only"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("run -compile-only exited %d; want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "[FAIL] masked (tags=noassets)") {
		t.Errorf("stdout missing expected fail line:\n%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "undefinedSymbol") {
		t.Errorf("stderr missing compile error:\n%s", stderr.String())
	}
}

func TestRunCompileOnlySkipsTestMain(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":      "module example.com/root\n\ngo 1.26\n",
		"test/go.mod": "module example.com/root/test\n\ngo 1.26\n",

		"test/upstream/testmain/go.mod": "module example.com/testmain\n\ngo 1.26\n",
		"test/upstream/testmain/a/client/main_test.go": `package client_test
import "testing"
func TestMain(m *testing.M) { panic("TestMain must not run in compile-only") }
func TestDummyA(t *testing.T) {}
`,
		"test/upstream/testmain/b/client/main_test.go": `package client_test
import "testing"
func TestMain(m *testing.M) { panic("TestMain must not run in compile-only") }
func TestDummyB(t *testing.T) {}
`,
	})

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"-root", root, "-compile-only"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run -compile-only exited %d; want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "1/1 modules passed") {
		t.Fatalf("stdout missing pass summary:\n%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = run(t.Context(), []string{"-root", root}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("run exited %d; want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "TestMain must not run in compile-only") {
		t.Errorf("stderr missing TestMain panic:\n%s", stderr.String())
	}
}

func TestDetectCustomTagsRejectsMultipleGoBuildLines(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
		"go.mod": "module example.com/a\n\ngo 1.26\n",
		"a.go":   "//go:build linux\n//go:build customtag\n\npackage a\n",
	})
	if _, err := detectCustomTags(dir, currentBuildEnv()); err == nil {
		t.Fatal("expected error for multiple //go:build comments")
	}
}

func TestCurrentBuildEnvRespectsGOOSEnv(t *testing.T) {
	t.Setenv("GOOS", "windows")
	t.Setenv("GOARCH", "amd64")
	env := currentBuildEnv()
	if !env.stdTrue["windows"] || env.stdTrue["unix"] {
		t.Fatalf("currentBuildEnv with GOOS=windows = %v, want windows=true unix=false", env.stdTrue)
	}
}

func TestRunCompileOnlySeparatesGoListStderrOnColdCache(t *testing.T) {
	proxyDir := t.TempDir()
	modVerDir := filepath.Join(proxyDir, "example.com", "dep", "@v")
	if err := os.MkdirAll(modVerDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modVerDir, "v1.0.0.info"), []byte(`{"Version":"v1.0.0","Time":"2026-01-01T00:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modVerDir, "v1.0.0.mod"), []byte("module example.com/dep\n\ngo 1.26\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(modVerDir, "v1.0.0.zip"))
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	for name, content := range map[string]string{
		"example.com/dep@v1.0.0/go.mod": "module example.com/dep\n\ngo 1.26\n",
		"example.com/dep@v1.0.0/dep.go": "package dep\n\nfunc Val() int { return 1 }\n",
	} {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"go.mod":                    "module example.com/root\n\ngo 1.26\n",
		"test/go.mod":               "module example.com/root/test\n\ngo 1.26\n",
		"test/upstream/cold/go.mod": "module example.com/cold\n\ngo 1.26\n\nrequire example.com/dep v1.0.0\n",
		"test/upstream/cold/cold.go": `package cold
import "example.com/dep"
func Get() int { return dep.Val() }
`,
		"test/upstream/cold/cold_test.go": `package cold_test
import (
	"testing"
	"example.com/cold"
)
func TestCold(t *testing.T) {
	if cold.Get() != 1 {
		t.Fatal("bad")
	}
}
`,
	})

	proxyURL := "file://" + filepath.ToSlash(proxyDir)
	tidyCache := filepath.Join(t.TempDir(), "tidycache")
	t.Cleanup(func() {
		clean := exec.Command("go", "clean", "-modcache")
		clean.Env = setEnv(os.Environ(), "GOMODCACHE", tidyCache)
		_ = clean.Run()
	})
	tidy := exec.CommandContext(t.Context(), "go", "mod", "tidy")
	tidy.Dir = filepath.Join(root, "test", "upstream", "cold")
	tidy.Env = setEnv(setEnv(setEnv(setEnv(setEnv(os.Environ(), "GOMODCACHE", tidyCache), "GOPROXY", proxyURL), "GOSUMDB", "off"), "GOWORK", "off"), "GOFLAGS", "-modcacherw")
	if out, err := tidy.CombinedOutput(); err != nil {
		t.Fatalf("go mod tidy: %v\n%s", err, out)
	}

	coldCache := filepath.Join(t.TempDir(), "coldcache")
	t.Setenv("GOMODCACHE", coldCache)
	t.Setenv("GOPROXY", proxyURL)
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOFLAGS", "-modcacherw")

	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"-root", root, "-compile-only"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run -compile-only on cold cache exited %d\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
}
