package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every cluster config sets memory.window, and the old reputation.window key
// is refused rather than silently ignored.
func TestMemoryWindow(t *testing.T) {
	for _, name := range []string{"config.yaml"} {
		cfg, err := Load(filepath.Join("..", "..", "cluster_config", name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if cfg.Memory.Window != 50 {
			t.Fatalf("%s: memory.window = %d, want 50", name, cfg.Memory.Window)
		}
	}

	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	old := strings.Replace(string(data), "reputation:\n", "reputation:\n  window: 50\n", 1)
	path := filepath.Join(t.TempDir(), "old.yaml")
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "memory.window") {
		t.Fatalf("reputation.window: want a renamed-key error, got %v", err)
	}

	// A config built in code without it falls back to the default; an epoch
	// is in memory while it is one of the last Window stable epochs.
	var m MemoryConfig
	if m.Epochs() != DefaultMemoryWindow {
		t.Fatalf("unset memory.window: Epochs() = %d, want %d", m.Epochs(), DefaultMemoryWindow)
	}
	m.Window = 3
	for _, c := range []struct {
		e, stable uint64
		want      bool
	}{{0, 0, true}, {0, 2, true}, {0, 3, false}, {5, 7, true}, {5, 8, false}} {
		if got := m.InMemory(c.e, c.stable); got != c.want {
			t.Errorf("window 3: InMemory(e=%d, stable=%d) = %v, want %v", c.e, c.stable, got, c.want)
		}
	}
}

// consensus.epoch_lag x must be ≥ 0 with 2x < memory.window: the oldest epoch
// a node accepts, its own e − 2x, is then still in memory.
func TestEpochLagBound(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for lag, ok := range map[int]bool{0: true, 1: true, 24: true, 25: false, -1: false} { // window 50
		cfg := strings.Replace(string(data), "consensus:\n", fmt.Sprintf("consensus:\n  epoch_lag: %d\n", lag), 1)
		path := filepath.Join(t.TempDir(), "lag.yaml")
		if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(path)
		if ok && (err != nil || c.Consensus.EpochLag != lag) {
			t.Errorf("epoch_lag %d: want accepted, got %v", lag, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "epoch_lag")) {
			t.Errorf("epoch_lag %d: want an epoch_lag error, got %v", lag, err)
		}
	}
}
