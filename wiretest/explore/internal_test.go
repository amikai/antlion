package explore

import (
	"net"
	"net/netip"
	"runtime"
	"testing"

	"github.com/amikai/antlion/wiretest"
)

func TestIsInternalFrameSkipsWiretestSubpackages(t *testing.T) {
	const wtPkg = "github.com/amikai/antlion/wiretest"
	tests := []struct {
		name    string
		frame   runtime.Frame
		fn      string
		skipPkg string
		want    bool
	}{
		{
			name:    "wiretest_root_skipped_when_skip_pkg_set",
			frame:   runtime.Frame{File: "/repo/wiretest/pipe.go"},
			fn:      "github.com/amikai/antlion/wiretest.(*StreamConn).Write",
			skipPkg: wtPkg,
			want:    true,
		},
		{
			name:    "wiretest_fault_conn_skipped_when_skip_pkg_set",
			frame:   runtime.Frame{File: "/repo/wiretest/fault_conn.go"},
			fn:      "github.com/amikai/antlion/wiretest.(*FaultConn).Write",
			skipPkg: wtPkg,
			want:    true,
		},
		{
			name:    "wiretest_internal_core_skipped_when_skip_pkg_set",
			frame:   runtime.Frame{File: "/repo/wiretest/internal/core/pipe.go"},
			fn:      "github.com/amikai/antlion/wiretest/internal/core.(*PipeEnd).Write",
			skipPkg: wtPkg,
			want:    true,
		},
		{
			name:    "wiretest_internal_streamctl_skipped_when_skip_pkg_set",
			frame:   runtime.Frame{File: "/repo/wiretest/internal/streamctl/gate.go"},
			fn:      "github.com/amikai/antlion/wiretest/internal/streamctl.(*Gate).AcquireDir",
			skipPkg: wtPkg,
			want:    true,
		},
		{
			name:    "wiretest_subpackage_test_file_not_skipped",
			frame:   runtime.Frame{File: "/repo/wiretest/internal/core/pipe_test.go"},
			fn:      "github.com/amikai/antlion/wiretest/internal/core.TestHelper",
			skipPkg: wtPkg,
			want:    false,
		},
		{
			name:    "wiretest_subpackage_not_skipped_without_skip_pkg",
			frame:   runtime.Frame{File: "/repo/wiretest/internal/core/pipe.go"},
			fn:      "github.com/amikai/antlion/wiretest/internal/core.(*PipeEnd).Write",
			skipPkg: "",
			want:    false,
		},
		{
			name:    "external_caller_not_skipped",
			frame:   runtime.Frame{File: "/repo/app/client.go"},
			fn:      "github.com/example/app.(*Client).Send",
			skipPkg: wtPkg,
			want:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isInternalFrame(tc.frame, tc.fn, tc.skipPkg); got != tc.want {
				t.Fatalf("isInternalFrame(%q, %q, %q) = %v, want %v", tc.frame.File, tc.fn, tc.skipPkg, got, tc.want)
			}
		})
	}
}

func TestNormalizeAddrPortStripsIPv6Zone(t *testing.T) {
	zoned := netip.MustParseAddrPort("[fe80::1%eth0]:5353")
	got := normalizeAddrPort(zoned)
	want := netip.MustParseAddrPort("[fe80::1]:5353")
	if got != want {
		t.Fatalf("normalizeAddrPort(%v) = %v, want %v", zoned, got, want)
	}

	mapped := netip.MustParseAddrPort("[::ffff:10.0.0.1]:8080")
	gotMapped := normalizeAddrPort(mapped)
	wantMapped := netip.MustParseAddrPort("10.0.0.1:8080")
	if gotMapped != wantMapped {
		t.Fatalf("normalizeAddrPort(%v) = %v, want %v", mapped, gotMapped, wantMapped)
	}
}

func TestDefaultAcceptSiteNormalizesServerAddr(t *testing.T) {
	mappedInfo := wiretest.ConnInfo{
		ClientAddr: net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:10.0.0.10]:54321")),
		ServerAddr: net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:10.0.1.1]:830")),
	}
	got, ok := defaultAcceptSite(mappedInfo)
	if !ok {
		t.Fatal("defaultAcceptSite returned ok=false")
	}
	wantStep := AcceptStep("[::ffff:10.0.0.10]:54321", "[::ffff:10.0.1.1]:830", 1, AcceptReset())
	if got != wantStep.Site {
		t.Fatalf("defaultAcceptSite(mapped) = %q, want %q", got, wantStep.Site)
	}

	zonedInfo := wiretest.ConnInfo{
		ClientAddr: net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[fe80::10%eth0]:54321")),
		ServerAddr: net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[fe80::1%eth0]:830")),
	}
	gotZoned, ok := defaultAcceptSite(zonedInfo)
	if !ok {
		t.Fatal("defaultAcceptSite(zoned) returned ok=false")
	}
	wantZoned := AcceptStep("fe80::10%eth0", "[fe80::1%eth0]:830", 1, AcceptReset())
	if gotZoned != wantZoned.Site {
		t.Fatalf("defaultAcceptSite(zoned) = %q, want %q", gotZoned, wantZoned.Site)
	}
}
