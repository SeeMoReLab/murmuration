package main

import (
	"strings"
	"testing"
)

// TestCheckSolo: a solo run takes a solution-attack rate for the agent only.
func TestCheckSolo(t *testing.T) {
	cfg := byzTestConfig()
	for _, c := range []struct {
		yaml, want string // want: a substring of the error, "" for none
	}{
		{"seed: 1\nnodes: {2: 10}\n", ""},
		{"seed: 1\nrates: {verification: 20}\nfirst_requests: 50\nnodes: {2: 10}\n", ""},
		{"seed: 1\nnodes: {1: 10}\n", "takes no part"},
		{"seed: 1\nattacks: protocol\nnodes: {2: 10}\n", "need peers"},
	} {
		rates, err := parseByzantineConfig([]byte(c.yaml), cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = checkSolo(cfg, 2, rates)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Fatalf("%q: err %v, want %q", c.yaml, err, c.want)
		}
	}
	if err := checkSolo(cfg, 9, nil); err == nil {
		t.Fatal("node 9 is not in the cluster")
	}
}
