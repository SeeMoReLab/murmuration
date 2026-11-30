package choice

import "testing"

func TestExtract(t *testing.T) {
	cases := []struct {
		in   string
		n    int
		want string
		ok   bool
	}{
		{"The answer is B.", 4, "B", true},
		{"Answer: C", 4, "C", true},
		{"I think it's (D)", 4, "D", true},
		{"a", 4, "A", true},
		{"After reasoning, the correct option is A", 4, "A", true},
		{"D) Tokyo is correct, so the answer is D", 4, "D", true}, // last marker wins
		{"The answer is E", 4, "", false},                         // E out of range for n=4
		{"no letter here at all", 4, "", false},
	}
	for _, c := range cases {
		got, ok := Extract(c.in, c.n)
		if ok != c.ok || got != c.want {
			t.Errorf("Extract(%q,%d) = (%q,%v), want (%q,%v)", c.in, c.n, got, ok, c.want, c.ok)
		}
	}
}

func TestLetter(t *testing.T) {
	if Letter(0) != "A" || Letter(3) != "D" {
		t.Errorf("Letter mapping wrong: 0=%q 3=%q", Letter(0), Letter(3))
	}
}
