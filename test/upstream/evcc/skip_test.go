package evcc_test

import (
	"os"
	"testing"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in evcc-io/evcc 07379b9: %s", symptom)
	}
}
