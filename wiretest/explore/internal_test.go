package explore

import (
	"net/netip"
	"runtime"
	"testing"
)

func TestIsInternalFrameSkipsWiretestSubpackages(t *testing.T) {
	tests := []struct {
		name          string
		frame         runtime.Frame
		fn            string
		forFaultPoint bool
		want          bool
	}{
		{
			name:          "wiretest_root_skipped_on_fault_point",
			frame:         runtime.Frame{File: "/repo/wiretest/pipe.go"},
			fn:            "github.com/amikai/antlion/wiretest.(*StreamConn).Write",
			forFaultPoint: true,
			want:          true,
		},
		{
			name:          "wiretest_fault_conn_skipped_on_fault_point",
			frame:         runtime.Frame{File: "/repo/wiretest/fault_conn.go"},
			fn:            "github.com/amikai/antlion/wiretest.(*FaultConn).Write",
			forFaultPoint: true,
			want:          true,
		},
		{
			name:          "wiretest_internal_core_skipped_on_fault_point",
			frame:         runtime.Frame{File: "/repo/wiretest/internal/core/pipe.go"},
			fn:            "github.com/amikai/antlion/wiretest/internal/core.(*PipeEnd).Write",
			forFaultPoint: true,
			want:          true,
		},
		{
			name:          "wiretest_internal_streamctl_skipped_on_fault_point",
			frame:         runtime.Frame{File: "/repo/wiretest/internal/streamctl/gate.go"},
			fn:            "github.com/amikai/antlion/wiretest/internal/streamctl.(*Gate).AcquireDir",
			forFaultPoint: true,
			want:          true,
		},
		{
			name:          "wiretest_subpackage_test_file_not_skipped",
			frame:         runtime.Frame{File: "/repo/wiretest/internal/core/pipe_test.go"},
			fn:            "github.com/amikai/antlion/wiretest/internal/core.TestHelper",
			forFaultPoint: true,
			want:          false,
		},
		{
			name:          "wiretest_subpackage_not_skipped_outside_fault_point",
			frame:         runtime.Frame{File: "/repo/wiretest/internal/core/pipe.go"},
			fn:            "github.com/amikai/antlion/wiretest/internal/core.(*PipeEnd).Write",
			forFaultPoint: false,
			want:          false,
		},
		{
			name:          "external_caller_not_skipped",
			frame:         runtime.Frame{File: "/repo/app/client.go"},
			fn:            "github.com/example/app.(*Client).Send",
			forFaultPoint: true,
			want:          false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isInternalFrame(tc.frame, tc.fn, tc.forFaultPoint); got != tc.want {
				t.Fatalf("isInternalFrame(%q, %q, %v) = %v, want %v", tc.frame.File, tc.fn, tc.forFaultPoint, got, tc.want)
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
