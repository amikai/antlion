package jsonscada_test

import (
	"os"
	"testing"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in riclolsen/json-scada 6fb0082 (V0.81-alpha): %s", symptom)
	}
}
