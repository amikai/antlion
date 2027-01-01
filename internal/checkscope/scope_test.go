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
