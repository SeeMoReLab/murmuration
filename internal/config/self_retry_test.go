package config

import "testing"

// max_self_retries: 0 is the default (3), -1 turns self-retry off, below -1
// is a load error.
func TestSelfRetryLimit(t *testing.T) {
	for set, want := range map[int]int{0: 3, -1: 0, 1: 1, 5: 5} {
		if got := (ConsensusConfig{MaxSelfRetries: set}).SelfRetryLimit(); got != want {
			t.Errorf("max_self_retries %d: limit %d, want %d", set, got, want)
		}
	}
}
