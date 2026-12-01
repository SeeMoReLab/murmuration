package main

import (
	"reflect"
	"strings"
	"testing"

	"murmuration/internal/node"
)

func TestParseCrashSpec(t *testing.T) {
	cfg := byzTestConfig()
	got, err := parseCrashSpec(" 3, 1 ", cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int32{1, 3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("crashed = %v, want %v", got, want)
	}
	if got, err := parseCrashSpec("", cfg, nil, nil); err != nil || got != nil {
		t.Fatalf("empty spec = %v, %v", got, err)
	}

	legacy := []byzantineSpec{{nodeID: 2, behavior: "silent"}}
	rates := map[int32]*node.ByzantineConfig{0: {RateDriven: true, Rate: 10}}
	for spec, want := range map[string]string{
		"x":   "bad node id",
		"7":   "not in the cluster",
		"1,1": "listed twice",
		"2":   "also Byzantine", // -byzantine
		"0":   "also Byzantine", // -byzantine-config
	} {
		if _, err := parseCrashSpec(spec, cfg, legacy, rates); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("spec %q: err = %v, want %q", spec, err, want)
		}
	}
}
