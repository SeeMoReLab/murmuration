package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The keys of the removed simulated delays are refused, not ignored.
func TestRemovedDelayKeysRefused(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ anchor, insert, want string }{
		{"      mock_llm: false\n", "      delay_ms: {verification: {min: 1, max: 2}}\n", "llm.delay_ms was removed"},
		{"      mock_llm: false\n", "      mock_delay_ms: {verification: {generate: {min: 1, max: 2}}}\n", "llm.mock_delay_ms was removed"},
		{"  reuse_verified: true\n", "  geo_delay: false\n", "simulation.geo_delay was removed"},
		{"  reuse_verified: true\n", "  link_latency_ms: [[0, 1], [1, 0]]\n", "simulation.link_latency_ms was removed"},
	}
	for _, tc := range cases {
		old := strings.Replace(string(data), tc.anchor, tc.anchor+tc.insert, 1)
		if old == string(data) {
			t.Fatalf("config.yaml has no %q to put the old key beside", tc.anchor)
		}
		path := filepath.Join(t.TempDir(), "old.yaml")
		if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("want an error containing %q, got %v", tc.want, err)
		}
	}
}
