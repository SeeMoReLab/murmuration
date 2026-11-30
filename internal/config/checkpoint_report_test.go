package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// checkpoint_report: unset is optimistic; optimistic, attempt and
// pessimistic load, anything else is a load error; proof_grace_ms defaults to 250.
func TestCheckpointReportFormat(t *testing.T) {
	for set, want := range map[string]string{"": ReportOptimistic, ReportOptimistic: ReportOptimistic, ReportAttempt: ReportAttempt, ReportPessimistic: ReportPessimistic} {
		cfg := shape(4, 1, 3, 0, 0)
		cfg.Consensus.CheckpointReport = set
		cfg.applyDefaults()
		if err := cfg.validate(); err != nil {
			t.Fatalf("checkpoint_report %q: %v", set, err)
		}
		if got := cfg.Consensus.ReportFormat(); got != want {
			t.Errorf("checkpoint_report %q: format %q, want %q", set, got, want)
		}
	}
	cfg := shape(4, 1, 3, 0, 0)
	cfg.Consensus.CheckpointReport = "instance"
	cfg.applyDefaults()
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "checkpoint_report") {
		t.Errorf("checkpoint_report instance: want a load error, got %v", err)
	}
	if got := cfg.Consensus.ProofGrace(); got != 250*time.Millisecond {
		t.Errorf("default t_proof = %v, want 250ms", got)
	}
}

// The old names slot and full are refused, naming the new ones.
func TestOldCheckpointReportNamesRefused(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for old, want := range map[string]string{"slot": ReportOptimistic, "full": ReportPessimistic} {
		yml := strings.Replace(string(data), "checkpoint_report: "+ReportOptimistic, "checkpoint_report: "+old, 1)
		if yml == string(data) {
			t.Fatal("config.yaml has no checkpoint_report: optimistic to replace")
		}
		path := filepath.Join(t.TempDir(), "old.yaml")
		if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("checkpoint_report %s: want an error naming %q, got %v", old, want, err)
		}
	}
}
