package numeric

import "testing"

func TestFinal(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"The answer is 42.", "42", true},
		{"step 1: 3+5=8\nso the total is 8", "8", true},
		{"#### 72", "72", true},
		{"He had 48 then 24 more.\n#### 72", "72", true}, // gold tail wins over earlier numbers
		{"It costs $1,234.00 total", "1234", true},
		{"result: 3.50 dollars", "3.5", true},
		{"negative: -7", "-7", true},
		{"no numbers here", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		got, ok := Final(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("Final(%q) = (%q,%v), want (%q,%v)", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestEqual(t *testing.T) {
	if !Equal("the answer is 28", "#### 28") {
		t.Error("28 should equal 28")
	}
	if !Equal("1,000", "1000.0") {
		t.Error("1,000 should equal 1000.0")
	}
	if Equal("answer 14", "answer 15") {
		t.Error("14 should not equal 15")
	}
	if Equal("no number", "5") {
		t.Error("missing number should not be equal")
	}
}
