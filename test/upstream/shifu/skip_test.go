package shifu_test

import (
	"os"
	"testing"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in Edgenesis/shifu 23baf96 (v0.113.0): %s", symptom)
	}
}
