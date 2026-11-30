package judge

import (
	"reflect"
	"testing"
)

func TestParseRanking(t *testing.T) {
	cases := []struct {
		in   string
		n    int
		want []int
		ok   bool
	}{
		{"2,4,1,3", 4, []int{1, 3, 0, 2}, true},
		{"Ranking: 3, 1, 2", 3, []int{2, 0, 1}, true},
		{"best to worst: 1 2 3 4", 4, []int{0, 1, 2, 3}, true},
		{"I think 2 is best, then 1, then 3 and finally 4", 4, []int{1, 0, 2, 3}, true},
		{"5,6,7", 4, nil, false},                              // all out of range
		{"only mentions 1 and 2", 4, []int{0, 1, 2, 3}, true}, // pads missing in natural order
	}
	for _, c := range cases {
		got, err := parseRanking(c.in, c.n)
		if c.ok && err != nil {
			t.Errorf("parseRanking(%q,%d) errored: %v", c.in, c.n, err)
			continue
		}
		if !c.ok {
			if err == nil {
				t.Errorf("parseRanking(%q,%d) = %v, want error", c.in, c.n, got)
			}
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("parseRanking(%q,%d) = %v, want %v", c.in, c.n, got, c.want)
		}
	}
}
