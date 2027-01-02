package syslogtest

import "testing"

func TestRFC3164RejectsNestedBracketsInPID(t *testing.T) {
	m, err := ParseMessage([]byte(`<34>Oct 11 22:14:15 h app[1][2]: msg`))
	if err != nil {
		t.Fatalf("ParseMessage unexpected error: %v", err)
	}
	if m.AppName != "" || m.ProcID != "" {
		t.Fatalf("malformed PID parsed as tag: AppName=%q ProcID=%q Msg=%q", m.AppName, m.ProcID, m.Msg)
	}
	if m.Msg != "app[1][2]: msg" {
		t.Fatalf("Msg = %q, want %q", m.Msg, "app[1][2]: msg")
	}
}
