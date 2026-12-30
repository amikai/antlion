package shifu_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
)

func strPtr(s string) *string { return &s }
func i64Ptr(v int64) *int64   { return &v }

// startFakeK8sEdgeDeviceServer serves a single EdgeDevice CR (GET & PUT) and writes a temporary kubeconfig file.
func startFakeK8sEdgeDeviceServer(t *testing.T, ed *v1alpha1.EdgeDevice) (kubeconfigPath string, closeFn func()) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(ed)
	}))

	kubeconfig := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- cluster:
    server: %s
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user: {}
`, srv.URL)

	dir := t.TempDir()
	kcPath := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kcPath, []byte(kubeconfig), 0o600); err != nil {
		srv.Close()
		t.Fatalf("write kubeconfig: %v", err)
	}
	return kcPath, srv.Close
}

func writeConfigMapDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write configmap file %s: %v", name, err)
		}
	}
	return dir
}
