package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A type the config leaves out takes DefaultTimeouts; a set one its own. The
// node timeout bounds the round, the instance deadline adds the vote grace
// and 1 s, and t_retry is the instance deadline.
func TestPerTypeTimeouts(t *testing.T) {
	cfg := shape(4, 1, 3, 0, 0)
	cfg.applyDefaults()
	cfg.Consensus.Timeouts = map[string]TypeTimeouts{"ranking": {NodeSec: 40, ClientSec: 45}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	c := cfg.Consensus
	for _, tc := range []struct {
		mode         ConsensusMode
		node, client time.Duration
	}{
		{ModeVerification, 25 * time.Second, 27 * time.Second},
		{ModeSelection, 140 * time.Second, 142 * time.Second},
		{ModeRanking, 40 * time.Second, 45 * time.Second},
	} {
		if got := c.RoundTimeout(tc.mode); got != tc.node {
			t.Errorf("%s RoundTimeout = %v, want %v", tc.mode, got, tc.node)
		}
		if got := c.ClientTimeout(tc.mode); got != tc.client {
			t.Errorf("%s ClientTimeout = %v, want %v", tc.mode, got, tc.client)
		}
		if got, want := c.InstanceDeadline(tc.mode), tc.node+250*time.Millisecond+time.Second; got != want {
			t.Errorf("%s InstanceDeadline = %v, want %v", tc.mode, got, want)
		}
		if got, want := c.RetryTimeout(tc.mode), tc.node+250*time.Millisecond+time.Second; got != want {
			t.Errorf("%s RetryTimeout = %v, want %v (the instance deadline)", tc.mode, got, want)
		}
	}
	if got := c.MaxRetryTimeout(); got != 141250*time.Millisecond {
		t.Errorf("MaxRetryTimeout = %v, want 141.25s (selection's)", got)
	}
	if got := c.MaxRoundTimeout(); got != 140*time.Second {
		t.Errorf("MaxRoundTimeout = %v, want 140s", got)
	}
}

// Bad timeouts are load errors.
func TestPerTypeTimeoutsRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		t    map[string]TypeTimeouts
		want string
	}{
		{"unknown type", map[string]TypeTimeouts{"code": {NodeSec: 10, ClientSec: 10}}, "unknown request type"},
		{"zero node", map[string]TypeTimeouts{"verification": {NodeSec: 0, ClientSec: 5}}, "node_sec must be ≥ 1"},
		{"client below node", map[string]TypeTimeouts{"selection": {NodeSec: 100, ClientSec: 50}}, "client_sec"},
	} {
		cfg := shape(4, 1, 3, 0, 0)
		cfg.applyDefaults()
		cfg.Consensus.Timeouts = tc.t
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
		}
	}
	// A ranking round waits out t_gp and t_gr: a node timeout no longer than both is refused.
	cfg := shape(4, 1, 3, 0, 0)
	cfg.applyDefaults()
	cfg.Consensus.CandidateGraceMs, cfg.Consensus.RankingGraceMs = 1000, 1000
	cfg.Consensus.Timeouts = map[string]TypeTimeouts{"ranking": {NodeSec: 2, ClientSec: 2}}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "graces") {
		t.Errorf("ranking node_sec 2 with 2 s of graces: err = %v, want a graces error", err)
	}
}

// The replaced keys are refused by name, never silently ignored.
func TestOldTimeoutKeysRefused(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "cluster_config", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"verify_timeout_sec: 30", "retry_timeout_sec: 60"} {
		old := strings.Replace(string(data), "consensus:\n", "consensus:\n  "+key+"\n", 1)
		path := filepath.Join(t.TempDir(), "old.yaml")
		if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "consensus.timeouts") {
			t.Errorf("%s: want a replaced-key error, got %v", key, err)
		}
	}
}
