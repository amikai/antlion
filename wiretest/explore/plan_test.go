package explore_test

import (
	"strings"
	"testing"

	"github.com/amikai/antlion/wiretest/explore"
)

func TestPlanRoundTripAndEscaping(t *testing.T) {
	var zero explore.Plan
	if !zero.IsBaseline() || zero.Len() != 0 || zero.String() != "none" {
		t.Fatalf("zero plan = (baseline=%v, len=%d, str=%q), want (true, 0, \"none\")",
			zero.IsBaseline(), zero.Len(), zero.String())
	}
	parsedZero, err := explore.ParsePlan("none")
	if err != nil || !parsedZero.IsBaseline() {
		t.Fatalf("ParsePlan(\"none\") = (%v, %v), want baseline", parsedZero, err)
	}

	cases := []struct {
		name  string
		steps []explore.Step
		want  string
	}{
		{
			name: "ipv4_ipv6_and_protocol_tags_stay_unescaped",
			steps: []explore.Step{
				{Site: "udp:10.0.0.10->10.0.0.53:53", At: 1, Action: "truncate:12"},
				{Site: "tcp:[2001:db8::1]->[2001:db8::2]:830", At: 2, Action: "drop-out:reset"},
			},
			want: "udp:10.0.0.10->10.0.0.53:53@1=truncate:12,tcp:[2001:db8::1]->[2001:db8::2]:830@2=drop-out:reset",
		},
		{
			name: "reserved_delimiters_and_whitespace_percent_encoded",
			steps: []explore.Step{
				{Site: "site@with=delims,and space%pct", At: 3, Action: "act=1,2@3%4\tend"},
			},
			want: "site%40with%3Ddelims%2Cand%20space%25pct@3=act%3D1%2C2%403%254%09end",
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
			roundTrip, err := explore.ParsePlan(plan.String())
			if err != nil {
				t.Fatalf("ParsePlan(%q): %v", plan.String(), err)
			}
			gotSteps := roundTrip.Steps()
			if len(gotSteps) != len(tc.steps) {
				t.Fatalf("len(Steps) = %d, want %d", len(gotSteps), len(tc.steps))
			}
			for i := range tc.steps {
				if gotSteps[i] != tc.steps[i] {
					t.Fatalf("Step[%d] = %+v, want %+v", i, gotSteps[i], tc.steps[i])
				}
			}
		})
	}

	lowerHex, err := explore.ParsePlan("op%20name@1=fail%2dbefore")
	if err != nil {
		t.Fatalf("ParsePlan lowercase hex: %v", err)
	}
	if got := lowerHex.Steps()[0]; got.Site != "op name" || got.Action != "fail-before" {
		t.Fatalf("lowercase hex parsed = %+v", got)
	}
}

func TestParsePlanAndNewPlanRejectInvalidInputs(t *testing.T) {
	badStrings := []string{
		"",
		"   ",
		"op:write=fail-before",
		"op:write@0=fail-before",
		"op:write@-1=fail-before",
		"op:write@abc=fail-before",
		"op:write@1=",
		"@1=fail-before",
		"op:write@1=fail-before,",
		",op:write@1=fail-before",
		"op:write@1=fail-before,op:write@1=fail-after",
		"op:write@1@2=fail-before",
		"op:write@1=a=b",
		"op:write@1=bad@act",
		"op:write@1=bad act",
		"op:write@1=bad%2",
		"op:write@1=bad%ZZ",
	}
	for _, raw := range badStrings {
		if p, err := explore.ParsePlan(raw); err == nil {
			t.Errorf("ParsePlan(%q) = %v, want error", raw, p)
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

func TestPlanEscapesAndRejectsRawHashCommentByte(t *testing.T) {
	plan := explore.MustPlan(explore.Step{Site: "rpc#frag", At: 1, Action: "err#1"})
	const want = "rpc%23frag@1=err%231"
	if got := plan.String(); got != want {
		t.Fatalf("Plan.String() = %q, want %q", got, want)
	}
	parsed, err := explore.ParsePlan(want)
	if err != nil {
		t.Fatalf("ParsePlan(%q): %v", want, err)
	}
	if got := parsed.Steps()[0]; got.Site != "rpc#frag" || got.Action != "err#1" {
		t.Fatalf("round-trip step = %+v, want Site=\"rpc#frag\" Action=\"err#1\"", got)
	}

	for _, raw := range []string{
		"rpc#frag@1=fault",
		"rpc@1=fault#trailing",
	} {
		if p, err := explore.ParsePlan(raw); err == nil {
			t.Fatalf("ParsePlan(%q) = %v, want error rejecting raw '#'", raw, p)
		}
	}
}
