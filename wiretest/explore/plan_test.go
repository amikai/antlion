package explore_test

import (
	"encoding/json"
	"strings"
	"testing"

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
