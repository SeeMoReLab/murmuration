package config

import "testing"

// TestReuseVerifiedDefaultsOn: absent is on; an explicit false is off.
func TestReuseVerifiedDefaultsOn(t *testing.T) {
	c := &Config{}
	if !c.ReuseVerifiedOn() {
		t.Fatal("reuse_verified absent: want on")
	}
	off := false
	c.Simulation.ReuseVerified = &off
	if c.ReuseVerifiedOn() {
		t.Fatal("reuse_verified: false: want off")
	}
}
