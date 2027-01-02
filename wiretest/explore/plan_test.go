package explore_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

func TestPlanJSONRoundTrip(t *testing.T) {
	var zero explore.Plan
	if !zero.IsBaseline() || zero.Len() != 0 || zero.String() != "[]" {
		t.Fatalf("zero plan = (baseline=%v, len=%d, str=%q), want (true, 0, \"[]\")",
			zero.IsBaseline(), zero.Len(), zero.String())
	}
	var parsedZero explore.Plan
	if err := json.Unmarshal([]byte("[]"), &parsedZero); err != nil || !parsedZero.IsBaseline() {
		t.Fatalf("json.Unmarshal(\"[]\") = (%v, %v), want baseline", parsedZero, err)
	}

	cases := []struct {
		name  string
		steps []explore.Step
		want  string
	}{
		{
			name: "ipv4_ipv6_and_protocol_tags_preserve_arrows",
			steps: []explore.Step{
				{Site: "udp:10.0.0.10->10.0.0.53:53", At: 1, Action: "truncate:12"},
				{Site: "tcp:[2001:db8::1]->[2001:db8::2]:830", At: 2, Action: "drop-out:reset"},
			},
			want: `[{"site":"udp:10.0.0.10->10.0.0.53:53","at":1,"action":"truncate:12"},{"site":"tcp:[2001:db8::1]->[2001:db8::2]:830","at":2,"action":"drop-out:reset"}]`,
		},
		{
			name: "special_characters_use_standard_json_escaping",
			steps: []explore.Step{
				{Site: "site@with=delims,and space#pct", At: 3, Action: "act=1,2@3\tend"},
			},
			want: `[{"site":"site@with=delims,and space#pct","at":3,"action":"act=1,2@3\tend"}]`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := explore.NewPlan(tc.steps...)
			if err != nil {
				t.Fatalf("NewPlan: %v", err)
			}
			if got := plan.String(); got != tc.want {
				t.Fatalf("Plan.String() = %q, want %q", got, tc.want)
			}
			data, err := json.Marshal(plan)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			var roundTrip explore.Plan
			if err := json.Unmarshal(data, &roundTrip); err != nil {
				t.Fatalf("json.Unmarshal(%q): %v", string(data), err)
			}
			if !roundTrip.Equal(plan) {
				t.Fatalf("roundTrip = %+v, want %+v", roundTrip.Steps(), plan.Steps())
			}
			var fromString explore.Plan
			if err := json.Unmarshal([]byte(plan.String()), &fromString); err != nil {
				t.Fatalf("json.Unmarshal(Plan.String()): %v", err)
			}
			if !fromString.Equal(plan) {
				t.Fatalf("fromString = %+v, want %+v", fromString.Steps(), plan.Steps())
			}
		})
	}
}

func TestPlanRejectsInvalidInputs(t *testing.T) {
	badJSON := []string{
		``,
		`   `,
		`null`,
		`{}`,
		`"none"`,
		`[] trailing`,
		`[{"site":"","at":1,"action":"drop"}]`,
		`[{"site":"op:write","at":0,"action":"fail-before"}]`,
		`[{"site":"op:write","at":-1,"action":"fail-before"}]`,
		`[{"site":"op:write","at":1,"action":""}]`,
		`[{"site":"op:write","at":1,"action":"drop","extra":true}]`,
		`[{"site":"op:write","at":1,"action":"fail-before"},{"site":"op:write","at":1,"action":"fail-after"}]`,
	}
	for _, raw := range badJSON {
		var p explore.Plan
		if err := json.Unmarshal([]byte(raw), &p); err == nil {
			t.Errorf("json.Unmarshal(%q) = %v, want error", raw, p)
		}
	}

	if _, err := explore.NewPlan(explore.Step{Site: "", At: 1, Action: "x"}); err == nil {
		t.Error("NewPlan accepted empty Site")
	}
	if _, err := explore.NewPlan(explore.Step{Site: "s", At: 0, Action: "x"}); err == nil {
		t.Error("NewPlan accepted At == 0")
	}
	if _, err := explore.NewPlan(explore.Step{Site: "s", At: 1, Action: ""}); err == nil {
		t.Error("NewPlan accepted empty Action")
	}
	if _, err := explore.NewPlan(
		explore.Step{Site: "s", At: 1, Action: "a"},
		explore.Step{Site: "s", At: 1, Action: "b"},
	); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("NewPlan duplicate target err = %v, want duplicate error", err)
	}
}

func TestTypedStepBuildersAndNormalization(t *testing.T) {
	tests := []struct {
		name string
		got  explore.Step
		want explore.Step
	}{
		{
			name: "packet_ipv4_client_to_server",
			got:  explore.PacketStep("10.0.0.10", "10.0.1.1:16100", 1, explore.PacketDrop()),
			want: explore.Step{Site: "udp:10.0.0.10->10.0.1.1:16100", At: 1, Action: "drop"},
		},
		{
			name: "packet_ipv4_server_to_client_corrupt",
			got:  explore.PacketStep("10.0.1.1:1812", "10.0.0.10", 2, explore.PacketCorrupt(4, 0xff)),
			want: explore.Step{Site: "udp:10.0.1.1:1812->10.0.0.10", At: 2, Action: "corrupt:4:0xff"},
		},
		{
			name: "packet_ipv6_unbracketed_and_bracketed_idempotent",
			got:  explore.PacketStep("2001:DB8::0:10", "[2001:db8::53]:5353", 1, explore.PacketDuplicate(2*time.Millisecond)),
			want: explore.Step{Site: "udp:[2001:db8::10]->[2001:db8::53]:5353", At: 1, Action: "dup:2ms"},
		},
		{
			name: "packet_ipv6_already_bracketed_no_double_brackets",
			got:  explore.PacketStep("[2001:db8::53]:5353", "[2001:db8::10]", 1, explore.PacketDelay(15*time.Millisecond)),
			want: explore.Step{Site: "udp:[2001:db8::53]:5353->[2001:db8::10]", At: 1, Action: "delay:15ms"},
		},
		{
			name: "packet_ipv6_zone_and_v4_mapped_normalized",
			got:  explore.PacketStep("fe80::10%eth0", "[::ffff:10.0.1.1]:5353", 1, explore.PacketTruncate(12)),
			want: explore.Step{Site: "udp:[fe80::10]->10.0.1.1:5353", At: 1, Action: "truncate:12"},
		},
		{
			name: "accept_ipv4_strips_client_port",
			got:  explore.AcceptStep("10.0.0.10:54321", "10.0.1.1:830", 1, explore.AcceptCutAfterBytes(wiretest.DirOutbound, 32, true)),
			want: explore.Step{Site: "tcp:10.0.0.10->10.0.1.1:830", At: 1, Action: "cut-out:32:reset"},
		},
		{
			name: "accept_ipv6_raw_and_bracketed_normalized",
			got:  explore.AcceptStep("2001:db8::10", "[2001:db8::1]:2222", 1, explore.AcceptStall(wiretest.DirOutbound)),
			want: explore.Step{Site: "tcp:[2001:db8::10]->[2001:db8::1]:2222", At: 1, Action: "stall-out"},
		},
		{
			name: "accept_ipv6_bracketed_client_idempotent",
			got:  explore.AcceptStep("[2001:db8::10]", "[2001:db8::1]:2222", 1, explore.AcceptDropInbound(wiretest.DropReset)),
			want: explore.Step{Site: "tcp:[2001:db8::10]->[2001:db8::1]:2222", At: 1, Action: "drop-in:reset"},
		},
		{
			name: "dial_step",
			got:  explore.DialStep("dial:ssh", 1, explore.DialTimeout()),
			want: explore.Step{Site: "dial:ssh", At: 1, Action: "timeout"},
		},
		{
			name: "dial_write_step",
			got:  explore.DialWriteStep("dial:mqtt", 3, explore.TransferReset()),
			want: explore.Step{Site: "dial:mqtt:conn", At: 3, Action: "reset"},
		},
		{
			name: "dial_read_step",
			got:  explore.DialReadStep("dial:restconf", 1, explore.TransferStall()),
			want: explore.Step{Site: "dial:restconf:conn:read", At: 1, Action: "stall"},
		},
		{
			name: "write_step",
			got:  explore.WriteStep("pipe:write", 1, explore.TransferPartialReset(2)),
			want: explore.Step{Site: "pipe:write", At: 1, Action: "partial-reset:2"},
		},
		{
			name: "read_step",
			got:  explore.ReadStep("pipe:read", 1, explore.TransferDropSilent()),
			want: explore.Step{Site: "pipe:read:read", At: 1, Action: "drop-silent"},
		},
		{
			name: "op_step_fail_after",
			got:  explore.OpStep("op:write", 1, explore.OpFailAfter),
			want: explore.Step{Site: "op:write", At: 1, Action: "fail-after"},
		},
		{
			name: "op_step_fail_before",
			got:  explore.OpStep("op:write", 2, explore.OpFailBefore),
			want: explore.Step{Site: "op:write", At: 2, Action: "fail-before"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("got %+v, want %+v", tc.got, tc.want)
			}
		})
	}

	mustPanic(t, "PacketStep empty from", func() { explore.PacketStep("", "10.0.1.1:53", 1, explore.PacketDrop()) })
	mustPanic(t, "PacketStep empty to", func() { explore.PacketStep("10.0.0.10", "", 1, explore.PacketDrop()) })
	mustPanic(t, "PacketStep invalid from prefix", func() { explore.PacketStep("udp:10.0.0.10", "10.0.1.1:53", 1, explore.PacketDrop()) })
	mustPanic(t, "PacketStep invalid to", func() { explore.PacketStep("10.0.0.10", "not-an-ip", 1, explore.PacketDrop()) })
	mustPanic(t, "PacketStep bracketed IPv4", func() { explore.PacketStep("[10.0.0.10]", "10.0.1.1:53", 1, explore.PacketDrop()) })
	mustPanic(t, "PacketStep zero at", func() { explore.PacketStep("10.0.0.10", "10.0.1.1:53", 0, explore.PacketDrop()) })
	mustPanic(t, "PacketStep zero fault", func() { explore.PacketStep("10.0.0.10", "10.0.1.1:53", 1, explore.PacketFault{}) })
	mustPanic(t, "AcceptStep empty client", func() { explore.AcceptStep("", "10.0.1.1:80", 1, explore.AcceptReset()) })
	mustPanic(t, "AcceptStep empty server", func() { explore.AcceptStep("10.0.0.10", "", 1, explore.AcceptReset()) })
	mustPanic(t, "AcceptStep invalid client prefix", func() { explore.AcceptStep("tcp:10.0.0.10", "10.0.1.1:830", 1, explore.AcceptReset()) })
	mustPanic(t, "AcceptStep portless server", func() { explore.AcceptStep("10.0.0.10", "10.0.1.1", 1, explore.AcceptReset()) })
	mustPanic(t, "AcceptStep zero at", func() { explore.AcceptStep("10.0.0.10", "10.0.1.1:80", 0, explore.AcceptReset()) })
	mustPanic(t, "AcceptStep zero fault", func() { explore.AcceptStep("10.0.0.10", "10.0.1.1:80", 1, explore.AcceptFault{}) })
	mustPanic(t, "DialStep empty site", func() { explore.DialStep("", 1, explore.DialRefused()) })
	mustPanic(t, "DialStep zero at", func() { explore.DialStep("d", 0, explore.DialRefused()) })
	mustPanic(t, "DialStep zero fault", func() { explore.DialStep("d", 1, explore.DialFault{}) })
	mustPanic(t, "DialWriteStep empty site", func() { explore.DialWriteStep("", 1, explore.TransferReset()) })
	mustPanic(t, "DialWriteStep zero at", func() { explore.DialWriteStep("d", 0, explore.TransferReset()) })
	mustPanic(t, "DialWriteStep zero fault", func() { explore.DialWriteStep("d", 1, explore.TransferFault{}) })
	mustPanic(t, "DialReadStep empty site", func() { explore.DialReadStep("", 1, explore.TransferReset()) })
	mustPanic(t, "DialReadStep zero at", func() { explore.DialReadStep("d", 0, explore.TransferReset()) })
	mustPanic(t, "DialReadStep zero fault", func() { explore.DialReadStep("d", 1, explore.TransferFault{}) })
	mustPanic(t, "WriteStep empty site", func() { explore.WriteStep("", 1, explore.TransferReset()) })
	mustPanic(t, "WriteStep zero at", func() { explore.WriteStep("s", 0, explore.TransferReset()) })
	mustPanic(t, "WriteStep zero fault", func() { explore.WriteStep("s", 1, explore.TransferFault{}) })
	mustPanic(t, "ReadStep empty site", func() { explore.ReadStep("", 1, explore.TransferReset()) })
	mustPanic(t, "ReadStep zero at", func() { explore.ReadStep("s", 0, explore.TransferReset()) })
	mustPanic(t, "ReadStep zero fault", func() { explore.ReadStep("s", 1, explore.TransferFault{}) })
	mustPanic(t, "OpStep empty site", func() { explore.OpStep("", 1, explore.OpFailBefore) })
	mustPanic(t, "OpStep zero at", func() { explore.OpStep("op", 0, explore.OpFailBefore) })
	mustPanic(t, "OpStep OpPass", func() { explore.OpStep("op", 1, explore.OpPass) })
	mustPanic(t, "OpStep out-of-range", func() { explore.OpStep("op", 1, explore.OpAction(99)) })
}

func TestOpActionEnumAndValidation(t *testing.T) {
	if got := explore.OpPass.String(); got != "pass" {
		t.Fatalf("OpPass.String() = %q, want \"pass\"", got)
	}
	if got := explore.OpFailBefore.String(); got != "fail-before" {
		t.Fatalf("OpFailBefore.String() = %q, want \"fail-before\"", got)
	}
	if got := explore.OpFailAfter.String(); got != "fail-after" {
		t.Fatalf("OpFailAfter.String() = %q, want \"fail-after\"", got)
	}
	if got := explore.OpAction(99).String(); got != "OpAction(99)" {
		t.Fatalf("OpAction(99).String() = %q, want \"OpAction(99)\"", got)
	}

	mustPanic(t, "WithOpActions empty", func() { explore.WithOpActions() })
	mustPanic(t, "WithOpActions OpPass", func() { explore.WithOpActions(explore.OpPass) })
	mustPanic(t, "WithOpActions out-of-range", func() { explore.WithOpActions(explore.OpAction(99)) })
	mustPanic(t, "WithOpActions duplicate", func() { explore.WithOpActions(explore.OpFailBefore, explore.OpFailBefore) })
}

func TestPlanEqualIsOrderIndependentAndPreservesOrder(t *testing.T) {
	s1 := explore.Step{Site: "b", At: 1, Action: "drop"}
	s2 := explore.Step{Site: "a", At: 2, Action: "reset"}
	s3 := explore.Step{Site: "c", At: 1, Action: "fault"}

	p1 := explore.MustPlan(s1, s2, s3)
	p2 := explore.MustPlan(s3, s1, s2)
	pDiffAction := explore.MustPlan(s1, s2, explore.Step{Site: "c", At: 1, Action: "drop"})
	pDiffLen := explore.MustPlan(s1, s2)

	if !p1.Equal(p2) || !p2.Equal(p1) {
		t.Fatalf("Equal returned false for reordered plans:\n%s\n%s", p1, p2)
	}
	if p1.Equal(pDiffAction) || p1.Equal(pDiffLen) {
		t.Fatal("Equal returned true for non-equal plans")
	}
	if !slices.Equal(p1.Steps(), []explore.Step{s1, s2, s3}) {
		t.Fatalf("Steps() did not preserve input order: %+v", p1.Steps())
	}
	if !strings.HasPrefix(p1.String(), `[{"site":"b"`) {
		t.Fatalf("String() did not preserve input order: %s", p1.String())
	}
	raw, err := json.Marshal(p1)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if string(raw) != p1.String() {
		t.Fatalf("MarshalJSON = %s, want %s", raw, p1.String())
	}

	// Verify map fallback path (> 8 steps).
	var forward, reverse []explore.Step
	for i := range 12 {
		forward = append(forward, explore.Step{
			Site:   fmt.Sprintf("s%02d", i),
			At:     uint64(i + 1),
			Action: "fault",
		})
	}
	reverse = slices.Clone(forward)
	slices.Reverse(reverse)

	largeA := explore.MustPlan(forward...)
	largeB := explore.MustPlan(reverse...)
	if !largeA.Equal(largeB) || !largeB.Equal(largeA) {
		t.Fatal("Equal returned false for reordered 12-step plans")
	}
	reverse[5].Action = "other"
	largeMismatch := explore.MustPlan(reverse...)
	if largeA.Equal(largeMismatch) {
		t.Fatal("Equal returned true for mismatched 12-step plans")
	}
	if !slices.Equal(largeA.Steps(), forward) {
		t.Fatal("Steps() did not preserve order for 12-step plan")
	}
}

func TestTypedStepBuildersReplayAgainstLiveHooks(t *testing.T) {
	t.Run("ipv6_packet_step_matches_hook_packets", func(t *testing.T) {
		plan := explore.MustPlan(
			explore.PacketStep("2001:db8::10", "[2001:db8::53]:5353", 1, explore.PacketDrop()),
		)
		explore.Replay(t, plan, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			srv := vnet.MustListenPacket("udp", "[2001:db8::53]:5353")
			x.Cleanup(func() { _ = srv.Close() })
			x.HookPackets(vnet, explore.WithPacketServers(srv.LocalAddr()))

			cli, err := vnet.NewHost("2001:db8::10").DialContext(x.Context(), "udp", "[2001:db8::53]:5353")
			if err != nil {
				x.Fatal(err)
			}
			defer cli.Close()
			if _, err := cli.Write([]byte("PING")); err != nil {
				x.Fatal(err)
			}
		})
	})

	t.Run("dial_write_and_read_steps_match_wrap_dial_context", func(t *testing.T) {
		plan := explore.MustPlan(
			explore.DialWriteStep("dial:svc", 1, explore.TransferReset()),
		)
		explore.Replay(t, plan, func(x *explore.T) {
			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })
			ln := vnet.MustListen("tcp", "10.0.1.1:9000")
			x.Cleanup(func() { _ = ln.Close() })
			go func() {
				if c, err := ln.Accept(); err == nil {
					_ = c.Close()
				}
			}()
			dial := x.WrapDialContext(
				vnet.NewHost("10.0.0.10").DialContext,
				"dial:svc",
				explore.WithDialStreamOptions(explore.WithWriteFaults(explore.TransferReset())),
			)
			c, err := dial(x.Context(), "tcp", "10.0.1.1:9000")
			if err != nil {
				x.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Write([]byte("hi")); err == nil {
				x.Fatal("expected Write reset from DialWriteStep")
			}
		})
	})
}
