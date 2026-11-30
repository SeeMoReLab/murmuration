package config

import (
	"testing"
	"time"
)

// Every timer that waits for the epoch leader adds the checkpoint grace t_gc
// the leader may spend after its 2f+1st report: t_wait becomes t_wait + t_gc.
// An unset grace defaults to 250ms. (Pessimistic reports: digest reports add
// t_proof too, TestEpochTimeoutAddsProofGrace.)
func TestEpochTimeoutAddsCheckpointGrace(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	c.Consensus.CheckpointReport = ReportPessimistic
	if got := c.Consensus.CheckpointGrace(); got != 250*time.Millisecond {
		t.Fatalf("default checkpoint grace = %v, want 250ms", got)
	}
	if got := c.Consensus.EpochTimeout(2 * time.Second); got != 2250*time.Millisecond {
		t.Fatalf("EpochTimeout(2s) = %v, want t_wait + t_gc = 2.25s", got)
	}
	if got := c.Consensus.EpochTimeout(c.Consensus.EpochWait()); got != 2250*time.Millisecond {
		t.Fatalf("replica epoch timer = %v, want t_wait (2s default) + t_gc = 2.25s", got)
	}
	c.Consensus.CheckpointGraceMs = 1000
	if got := c.Consensus.EpochTimeout(2 * time.Second); got != 3*time.Second {
		t.Fatalf("EpochTimeout(2s) with t_gc = 1s is %v, want 3s", got)
	}
}

// With digest reports (optimistic, attempt) the leader may also gather disputed
// evidence for up to t_proof, so every timer waiting on it adds t_proof:
// t_wait + t_gc + t_proof.
func TestEpochTimeoutAddsProofGrace(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	for _, f := range []string{"", ReportOptimistic, ReportAttempt} {
		c.Consensus.CheckpointReport = f
		if got := c.Consensus.EpochTimeout(2 * time.Second); got != 2500*time.Millisecond {
			t.Errorf("format %q: EpochTimeout(2s) = %v, want t_wait + t_gc + t_proof = 2.5s", f, got)
		}
	}
	c.Consensus.CheckpointReport = ReportPessimistic
	if got := c.Consensus.EpochTimeout(2 * time.Second); got != 2250*time.Millisecond {
		t.Errorf("pessimistic reports: EpochTimeout(2s) = %v, want 2.25s (no t_proof)", got)
	}
}
