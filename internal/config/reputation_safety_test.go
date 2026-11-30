package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// shape builds a config for an n = 3f+1 cluster with the given PR/SQ bounds
// (the same floor/ceiling pair applied to both components).
func shape(n, f, quorum int, floor, ceiling float64) *Config {
	c := &Config{
		Consensus: ConsensusConfig{
			TotalNodes: n, MaxFaults: f, Quorum: quorum,
		},
		Reputation: ReputationConfig{
			Gamma: 0.9, Delta: 0.9, Lambda: 0.9, Mu: 0.9,
			PRFloor: floor, PRCeiling: ceiling, SQFloor: floor, SQCeiling: ceiling,
		},
		Memory: MemoryConfig{Window: DefaultMemoryWindow},
		PKI:    PKIConfig{Dir: "keys", TotalClients: 1},
	}
	c.Nodes = make([]NodeConfig, n)
	for i := range c.Nodes {
		c.Nodes[i] = NodeConfig{ID: int32(i)}
	}
	return c
}

// Unset bounds default to PR, SQ ∈ [0.1, 3], the values to p = 0.01,
// s = 0.02, X_P = X_S = 0.1, and must validate.
func TestDefaultScoreBounds(t *testing.T) {
	cfg := shape(4, 1, 3, 0, 0) // floors and ceilings unset
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		t.Fatalf("defaults produce an invalid config: %v", err)
	}
	r := cfg.Reputation
	if r.PRFloor != 0.1 || r.PRCeiling != 3.0 || r.SQFloor != 0.1 || r.SQCeiling != 3.0 {
		t.Errorf("defaults = PR[%v,%v] SQ[%v,%v], want PR[0.1,3] SQ[0.1,3]",
			r.PRFloor, r.PRCeiling, r.SQFloor, r.SQCeiling)
	}
	if r.ParticipationValue != 0.01 || r.SolutionValue != 0.02 || r.ProtocolPenaltyValue != 0.1 || r.SolutionPenaltyValue != 0.1 {
		t.Errorf("default values p=%v s=%v X_P=%v X_S=%v, want 0.01, 0.02, 0.1, 0.1",
			r.ParticipationValue, r.SolutionValue, r.ProtocolPenaltyValue, r.SolutionPenaltyValue)
	}
}

// A non-positive floor would let a ranking weight reach 0 (silencing a node),
// and floor ≥ ceiling leaves the score no room to move — both are refused.
func TestValidateRejectsBadScoreBounds(t *testing.T) {
	for _, b := range []struct{ floor, ceiling float64 }{{-0.1, 2}, {2, 2}, {3, 2}} {
		cfg := shape(4, 1, 3, 0.1, 2.0)
		cfg.Reputation.PRFloor, cfg.Reputation.PRCeiling = b.floor, b.ceiling
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "pr_floor") {
			t.Errorf("PR bounds [%v,%v]: want pr_floor error, got %v", b.floor, b.ceiling, err)
		}
		cfg = shape(4, 1, 3, 0.1, 2.0)
		cfg.Reputation.SQFloor, cfg.Reputation.SQCeiling = b.floor, b.ceiling
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "sq_floor") {
			t.Errorf("SQ bounds [%v,%v]: want sq_floor error, got %v", b.floor, b.ceiling, err)
		}
	}
}

// pki defaults to keys/ with one client, and total_clients must be positive.
func TestPKIDefaultsAndBounds(t *testing.T) {
	cfg := shape(4, 1, 3, 0.1, 2.0)
	cfg.PKI = PKIConfig{}
	cfg.applyDefaults()
	if cfg.PKI.Dir != "keys" || cfg.PKI.TotalClients != 1 {
		t.Fatalf("pki defaults = %+v, want {Dir:keys TotalClients:1}", cfg.PKI)
	}
	cfg.PKI.TotalClients = -1
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "total_clients") {
		t.Fatalf("negative total_clients should be refused, got: %v", err)
	}
}

// The old single penalty_value is refused by name, never silently ignored.
func TestOldPenaltyValueRefused(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	old := strings.Replace(string(data), "  protocol_penalty_value: 0.1\n", "  penalty_value: 0.1\n", 1)
	path := filepath.Join(t.TempDir(), "old.yaml")
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "protocol_penalty_value") {
		t.Errorf("want a split-key error, got %v", err)
	}
}
