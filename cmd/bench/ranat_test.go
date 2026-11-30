package main

import (
	"reflect"
	"testing"
)

// Every proposer that ran a round of a request is counted once, so waitEpochs
// waits for each proposer's last interval.
func TestRanAt(t *testing.T) {
	for _, c := range []struct {
		name                 string
		direct               bool
		designated, answered int
		verified             bool
		want                 []int
	}{
		{"answered directly", true, 1, 1, true, []int{1}},
		{"timed out, then the designated proposer answered", false, 1, 1, true, []int{1}},
		{"answered by another proposer after the broadcast", true, 1, 2, true, []int{1, 2}},
		{"designated crashed, another answered", false, 3, 0, true, []int{0}},
		{"no verified reply at all", false, 2, 2, false, nil},
	} {
		if got := ranAt(c.direct, c.designated, c.answered, c.verified); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: ranAt = %v, want %v", c.name, got, c.want)
		}
	}
}
