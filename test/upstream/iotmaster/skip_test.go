package iotmaster_test

import (
	"os"
	"testing"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in god-jason/iot-master b1f3840: %s", symptom)
	}
}
