package checkscope

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestEffectiveBuildConstraint(t *testing.T) {
	tests := []struct {
		name     string
		filename string
		src      string
		want     string
		wantErr  bool
	}{
		{"plain", "foo.go", "package p\n", "", false},
		{"no_underscore_os_name", "windows.go", "package p\n", "", false},
		{"unix_not_filename_suffix", "foo_unix.go", "package p\n", "", false},
		{"unknown_suffix", "foo_renamed.go", "package p\n", "", false},
		{"implicit_os", "foo_windows.go", "package p\n", "windows", false},
		{"implicit_arch", "foo_amd64.go", "package p\n", "amd64", false},
		{"implicit_os_arch", "foo_linux_arm64.go", "package p\n", "linux && arm64", false},
		{"implicit_test_stripped", "foo_darwin_test.go", "package p\n", "darwin", false},
		{"explicit_gobuild", "foo.go", "//go:build unix\n\npackage p\n", "unix", false},
		{"explicit_and_implicit", "foo_windows.go", "//go:build cgo\n\npackage p\n", "cgo && windows", false},
		{"legacy_plusbuild_single", "foo.go", "// +build linux darwin\n\npackage p\n", "linux || darwin", false},
		{"legacy_plusbuild_multi", "foo.go", "// +build linux\n// +build amd64\n\npackage p\n", "linux && amd64", false},
		{"gobuild_wins_over_plusbuild", "foo.go", "//go:build darwin\n// +build linux\n\npackage p\n", "darwin", false},
		{"legacy_plusbuild_and_implicit", "foo_arm64.go", "// +build cgo\n\npackage p\n", "cgo && arm64", false},
		{"dot_in_name_ignored", "foo.windows.go", "package p\n", "", false},
		{"multiple_gobuild_err", "foo.go", "//go:build linux\n//go:build darwin\n\npackage p\n", "", true},
		{"comment_after_package_ignored", "foo.go", "package p\n\n//go:build windows\n", "", false},
		{"plusbuild_no_blank_line_is_doc_comment", "foo.go", "// +build windows\npackage p\n", "", false},
		{"plusbuild_after_block_comment_ignored", "foo.go", "/* Copyright */\n\n// +build windows\n\npackage p\n", "", false},
		{"plusbuild_prose_doc_comment_ignored", "foo.go", "// +build notes: see RFC 6241\npackage p\n", "", false},
		{"gobuild_after_inline_block_comment_ignored", "foo.go", "/* note */ //go:build windows\n\npackage p\n", "", false},
		{"gobuild_after_multiline_block_comment_ok", "foo.go", "/*\nCopyright\n*/\n//go:build unix\n\npackage p\n", "unix", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EffectiveBuildConstraint(tc.filename, []byte(tc.src))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestScopeDigestInvarianceAndSensitivity(t *testing.T) {
	newPkg := func(t *testing.T, files map[string]string) string {
		t.Helper()
		root := t.TempDir()
		pkgDir := filepath.Join(root, "pkg")
		for name, src := range files {
			writeFile(t, pkgDir, name, src)
		}
		return root
	}

	const aBody = "func A() int { return 1 }\n"
	const bBody = "func B() int { return 2 }\n"
	const aSrc = "package pkg\n\n" + aBody
	const bSrc = "package pkg\n\n" + bBody
	baseRoot := newPkg(t, map[string]string{"resolv.go": "package pkg\n\n" + aBody + bBody})
	baseSum, err := ScopeDigest(baseRoot, Scope{Dir: "pkg"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	commentRoot := newPkg(t, map[string]string{
		"resolv.go": "// top comment\npackage pkg\n// mid\nfunc A() int { return 1 } // tail\nfunc B() int { return 2 }\n",
	})
	if sum, err := ScopeDigest(commentRoot, Scope{Dir: "pkg"}, nil); err != nil || sum != baseSum {
		t.Fatalf("comment edit drifted: err=%v got=%s want=%s", err, sum, baseSum)
	}

	renamedRoot := newPkg(t, map[string]string{"net_resolv.go": "package pkg\n\n" + aBody + bBody})
	if sum, err := ScopeDigest(renamedRoot, Scope{Dir: "pkg"}, nil); err != nil || sum != baseSum {
		t.Fatalf("ordinary rename drifted: err=%v got=%s want=%s", err, sum, baseSum)
	}

	splitRoot := newPkg(t, map[string]string{"a.go": aSrc, "b.go": bSrc})
	if sum, err := ScopeDigest(splitRoot, Scope{Dir: "pkg"}, nil); err != nil || sum != baseSum {
		t.Fatalf("file split drifted: err=%v got=%s want=%s", err, sum, baseSum)
	}

	docOnlyRoot := newPkg(t, map[string]string{
		"doc.go":    "// Package doc.\npackage pkg\n",
		"resolv.go": "package pkg\n\n" + aBody + bBody,
	})
	if sum, err := ScopeDigest(docOnlyRoot, Scope{Dir: "pkg"}, nil); err != nil || sum != baseSum {
		t.Fatalf("doc-only file drifted: err=%v got=%s want=%s", err, sum, baseSum)
	}

	windowsRoot := newPkg(t, map[string]string{"resolv_windows.go": "package pkg\n\n" + aBody + bBody})
	if sum, err := ScopeDigest(windowsRoot, Scope{Dir: "pkg"}, nil); err != nil || sum == baseSum {
		t.Fatalf("implicit _windows.go rename did not drift: err=%v got=%s", err, sum)
	}

	linuxArmRoot := newPkg(t, map[string]string{"resolv_linux_arm64.go": "package pkg\n\n" + aBody + bBody})
	linuxArmSum, err := ScopeDigest(linuxArmRoot, Scope{Dir: "pkg"}, nil)
	if err != nil || linuxArmSum == baseSum {
		t.Fatalf("implicit _linux_arm64.go rename did not drift: err=%v got=%s", err, linuxArmSum)
	}

	legacyRoot := newPkg(t, map[string]string{"resolv.go": "// +build linux\n\npackage pkg\n\n" + aBody + bBody})
	if sum, err := ScopeDigest(legacyRoot, Scope{Dir: "pkg"}, nil); err != nil || sum == baseSum {
		t.Fatalf("legacy // +build did not drift: err=%v got=%s", err, sum)
	}

	underscorePartial := newPkg(t, map[string]string{"a.go": aSrc, "_b.go": bSrc})
	if sum, err := ScopeDigest(underscorePartial, Scope{Dir: "pkg"}, nil); err != nil || sum == baseSum {
		t.Fatalf("renaming b.go to _b.go did not drift: err=%v got=%s", err, sum)
	}

	dotPartial := newPkg(t, map[string]string{"a.go": aSrc, ".b.go": bSrc})
	if sum, err := ScopeDigest(dotPartial, Scope{Dir: "pkg"}, nil); err != nil || sum == baseSum {
		t.Fatalf("renaming b.go to .b.go did not drift: err=%v got=%s", err, sum)
	}

	underscoreAll := newPkg(t, map[string]string{"_resolv.go": "package pkg\n\n" + aBody + bBody})
	if _, err := ScopeDigest(underscoreAll, Scope{Dir: "pkg"}, nil); err == nil {
		t.Fatal("expected error when only Go file is underscore-prefixed")
	}

	docPkgPartial := newPkg(t, map[string]string{"a.go": aSrc, "b.go": "package documentation\n\n" + bBody})
	if sum, err := ScopeDigest(docPkgPartial, Scope{Dir: "pkg"}, nil); err != nil || sum == baseSum {
		t.Fatalf("changing package to documentation did not drift: err=%v got=%s", err, sum)
	}
}

func TestScopeDigestReceiverFilter(t *testing.T) {
	root := t.TempDir()
	pkgDir := filepath.Join(root, "srv")
	writeFile(t, pkgDir, "srv.go", `package srv

type Server[T any] struct{ v T }
type Helper struct{}

func (s *Server[T]) Run() {}
func (h *Helper) Aid() {}
`)
	filter := map[string]bool{"Server": true}
	base, err := ScopeDigest(root, Scope{Dir: "srv"}, filter)
	if err != nil {
		t.Fatal(err)
	}

	writeFile(t, pkgDir, "srv.go", `package srv

type Server[T any] struct{ v T }
type Helper struct{ x int }

func (s *Server[T]) Run() {}
func (h *Helper) Aid() { _ = h.x }
`)
	if got, err := ScopeDigest(root, Scope{Dir: "srv"}, filter); err != nil || got != base {
		t.Fatalf("unrelated receiver change drifted: err=%v got=%s want=%s", err, got, base)
	}

	writeFile(t, pkgDir, "srv.go", `package srv

type Server[T comparable] struct{ v T }
type Helper struct{ x int }

func (s *Server[T]) Run() {}
func (h *Helper) Aid() { _ = h.x }
`)
	if got, err := ScopeDigest(root, Scope{Dir: "srv"}, filter); err != nil || got == base {
		t.Fatalf("covered generic type param change did not drift: err=%v got=%s", err, got)
	}
}

func TestResolveScopeFilesStaleExclude(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "pkg"), "keep.go", "package pkg\n")
	_, err := ResolveScopeFiles(root, Scope{Dir: "pkg", Exclude: []string{"missing.go"}})
	if err == nil || !strings.Contains(err.Error(), "stale exclude") {
		t.Fatalf("expected stale exclude error, got %v", err)
	}
}

func TestScopeDigestEdgeCases(t *testing.T) {
	t.Run("ignore_main_generator_skipped", func(t *testing.T) {
		root := t.TempDir()
		pkgDir := filepath.Join(root, "pkg")
		writeFile(t, pkgDir, "srv.go", "package pkg\n\ntype Server struct{}\nfunc (s *Server) Run() {}\n")
		wantU, err := ScopeDigest(root, Scope{Dir: "pkg"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantF, err := ScopeDigest(root, Scope{Dir: "pkg"}, map[string]bool{"Server": true})
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, pkgDir, "gen.go", "//go:build ignore\n\npackage main\n\nfunc main() {}\n")
		if gotU, err := ScopeDigest(root, Scope{Dir: "pkg"}, nil); err != nil || gotU != wantU {
			t.Fatalf("unfiltered ScopeDigest with //go:build ignore = (%q, %v), want (%q, nil)", gotU, err, wantU)
		}
		if gotF, err := ScopeDigest(root, Scope{Dir: "pkg"}, map[string]bool{"Server": true}); err != nil || gotF != wantF {
			t.Fatalf("filtered ScopeDigest with //go:build ignore = (%q, %v), want (%q, nil)", gotF, err, wantF)
		}
	})

	t.Run("empty_file_mismatched_package_rejected", func(t *testing.T) {
		root := t.TempDir()
		pkgDir := filepath.Join(root, "pkg")
		writeFile(t, pkgDir, "a.go", "package pkg\n\nfunc A() int { return 1 }\n")
		writeFile(t, pkgDir, "bad.go", "package wrongpkg\n")
		if _, err := ScopeDigest(root, Scope{Dir: "pkg"}, nil); err == nil {
			t.Fatal("expected package mismatch error for empty file with wrong package name")
		}
	})

	t.Run("grouped_type_and_var_split_invariant", func(t *testing.T) {
		rootGrouped := t.TempDir()
		writeFile(t, filepath.Join(rootGrouped, "pkg"), "all.go", `package pkg

type (
	A struct{ X int }
	B struct{ Y int }
)

var (
	V1 = 1
	V2 = 2
)
`)
		rootSplit := t.TempDir()
		writeFile(t, filepath.Join(rootSplit, "pkg"), "a.go", "package pkg\n\ntype A struct{ X int }\n\nvar V1 = 1\n")
		writeFile(t, filepath.Join(rootSplit, "pkg"), "b.go", "package pkg\n\ntype B struct{ Y int }\n\nvar V2 = 2\n")
		sumG, err := ScopeDigest(rootGrouped, Scope{Dir: "pkg"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		sumS, err := ScopeDigest(rootSplit, Scope{Dir: "pkg"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if sumG != sumS {
			t.Fatalf("grouped vs split declarations drifted: grouped=%s split=%s", sumG, sumS)
		}
	})

	t.Run("filtered_digest_detects_referenced_import_change", func(t *testing.T) {
		rootA := t.TempDir()
		writeFile(t, filepath.Join(rootA, "srv"), "srv.go", "package srv\n\nimport dep \"example.com/safe\"\n\ntype Server struct{}\nfunc (s *Server) Run() { dep.Do() }\n")
		rootB := t.TempDir()
		writeFile(t, filepath.Join(rootB, "srv"), "srv.go", "package srv\n\nimport dep \"example.com/unsafe_replacement\"\n\ntype Server struct{}\nfunc (s *Server) Run() { dep.Do() }\n")
		filter := map[string]bool{"Server": true}
		sumA, err := ScopeDigest(rootA, Scope{Dir: "srv"}, filter)
		if err != nil {
			t.Fatal(err)
		}
		sumB, err := ScopeDigest(rootB, Scope{Dir: "srv"}, filter)
		if err != nil {
			t.Fatal(err)
		}
		if sumA == sumB {
			t.Fatalf("expected filtered digest to change when referenced import path changed, got %s", sumA)
		}
	})
}
