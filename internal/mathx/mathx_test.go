package mathx

import "testing"

func TestAnswer(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{`the answer is \boxed{42}`, "42", true},
		{`so \boxed{\frac{1}{2}}`, "1/2", true},
		{`\boxed{\dfrac{3}{4}}`, "3/4", true},
		{`final: \boxed{x^2+1}`, "x^2+1", true},
		{`\boxed{\left(3,4\right)}`, "(3,4)", true},
		{`no box, just 7 at the end`, "7", true}, // numeric fallback
		{`nothing here`, "", false},
	}
	for _, c := range cases {
		got, ok := Answer(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("Answer(%q) = (%q,%v), want (%q,%v)", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestEqual(t *testing.T) {
	eq := [][2]string{
		{`\boxed{\frac{1}{2}}`, `\boxed{0.5}`}, // fraction vs decimal
		{`\boxed{1,000}`, `\boxed{1000}`},      // thousands comma
		{`\boxed{42}`, `the answer is 42`},     // box vs numeric fallback
		{`\boxed{\dfrac{6}{4}}`, `\boxed{1.5}`},
	}
	for _, p := range eq {
		if !Equal(p[0], p[1]) {
			t.Errorf("Equal(%q,%q) = false, want true", p[0], p[1])
		}
	}
	if Equal(`\boxed{1/2}`, `\boxed{1/3}`) {
		t.Error("1/2 should not equal 1/3")
	}
	if Equal(`\boxed{x+1}`, `\boxed{x+2}`) {
		t.Error("x+1 should not equal x+2")
	}
}
