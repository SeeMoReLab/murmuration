package validator

import "testing"

// TestSameAnswerReferenceCases pins SameAnswer on gsm8k and squad:
// every expected value is the reference result for the pair (the verification
// refusals of an n=4 LLM run, plus examples and edge cases).
func TestSameAnswerReferenceCases(t *testing.T) {
	cases := []struct {
		a, b         string
		number, text bool
	}{
		{"50", "\\boxed{50}", true, true},
		{"5", "5.00", true, false},
		{"\" spectacular\"", "spectacular", true, true},
		{"95", "95 minutes", false, true},
		{"4", "4.00", true, false},
		{"an important game for us as a league", "spectacular", false, false},
		{"-5", "\\(-5\\)", true, true},
		{"$-5$", "\\(-5\\)", true, true},
		{"“spectacular”", "spectacular", true, true},
		{"(15,-11)", "\\((15,-11)\\)", true, true},
		{"\\(\\frac{\\sqrt7}{14}\\)", "\\(\\frac{\\sqrt{7}}{14}\\)", false, false},
		{"12", "12.00", true, false},
		{"62", "62.00", true, false},
		{"$-8$", "\\(-8\\)", true, true},
		{"sacked him seven times", "seven times", false, true},
		{"20", "20%", true, true},
		{"13", "15", false, false},
		{"\\frac{3}{2}", "\\(\\frac{3}{2}\\)", true, true},
		{"only six teams", "six teams", false, true},
		{"\\frac{7}{2}", "\\(\\frac{7}{2}\\)", true, true},
		{"1985 (Super Bowl XIX)", "in 1985", false, false},
		{"opened in 2014", "2014", false, true},
		{"(9,11)", "\\((9,11)\\)", true, true},
		{"$(9,11)$", "\\((9,11)\\)", true, true},
		{"Super Bowl XLIV in 2010", "Super Bowl XLIV", false, true},
		{"29", "29.00", true, false},
		{"in 1985 (Super Bowl XIX)", "in 1985", false, true},
		{"7\\%", "\\(7\\%\\)", true, true},
		{"third-most watched U.S. broadcast ever", "third-most watched", false, true},
		{"the New England Patriots", "New England Patriots", true, true},
		{"16", "\\[\n16\n\\]", true, true},
		{"in Boston", "Boston", false, true},
		{"early 2012", "2012", false, true},
		{"6", "26", false, false},
		{"17", "19", false, false},
		{"3", "\\(3\\)", true, true},
		{"Miami's Sun Life Stadium", "Sun Life Stadium", false, true},
		{"\\frac{1}{33}", "\\(\\frac{1}{33}\\)", true, true},
		{"in 2014", "2014", false, true},
		{"51", "91", false, false},
		{"Santa Clara, California", "Santa Clara", false, true},
		{"May 21, 2013", "2013", false, true},
		{"\\((-\\sqrt{3},\\sqrt{3})\\)", "\\((- \\sqrt{3}, \\sqrt{3})\\)", true, true},
		{"Levi's Stadium in the San Francisco Bay Area at Santa Clara,…", "Levi's Stadium", false, true},
		{"in 2003", "2003", false, true},
		{"The Carolina Panthers", "Carolina Panthers", true, true},
		{"600", "\\(600\\)", true, true},
		{"founded in 1995", "1995", false, true},
		{"four", "four teams", false, true},
		{"On June 4, 2014", "On June 4, 2014, the NFL announced the game", false, true},
		{"defensive end", "Defensive ends", false, true},
		{"4", "12–4", false, false},
		{"Rivera", "the passage does not mention Rivera", false, false},
		{"15.00", "15", true, false},
		{"\\frac{1}{2}", "1/2", true, false},
		{"\\(\\frac{3}{2}\\)", "2", false, true},
		{"1,000", "1000", true, true},
		{"x = 5", "5", true, true},
		{"C", "(C) because", false, true},
		{"C) the answer", "c", false, true},
		{"B", "C", false, false},
		{"Answer: Denver Broncos", "Denver Broncos", true, true},
		{"cats", "cat", false, true},
		{"class", "clas", false, false},
		{"", "x", false, false},
		{"$-0.25$", "-\\frac{1}{4}", true, false},
		{"\\boxed{50}", "50", true, true},
		{"Super Bowl 50", "Super Bowl", false, true},
		{"the", "the", false, true},
		{"a b", "b", true, true},
		{"12–4", "12-4", false, false},
		{"3.5", "3.50", true, false},
		{"café", "cafés", false, true},
		{"n't", "not", false, false},
	}
	for _, c := range cases {
		for _, d := range []struct {
			dataset string
			want    bool
		}{{"gsm8k", c.number}, {"squad", c.text}} {
			if got := SameAnswer(c.a, c.b, d.dataset); got != d.want {
				t.Errorf("SameAnswer(%q, %q, %s) = %v, want %v", c.a, c.b, d.dataset, got, d.want)
			}
		}
	}
}

// An answer that is only an article — the option letter A, which lenient lowercases to "a" — is kept, not
// dropped to "", which would match "A" with nothing and make every validator refuse a correct A.
func TestSameAnswerOptionLetterA(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"A", "A", true},
		{"a", "A", true},
		{"\\text{A}", "A", true},
		{"\\text{(A)}", "A", true},
		{"$A$", "\\(A\\)", true},
		{"A", "B", false},
		{"A", "", false},
		{"B", "\\text{B}", true},
		{"the New England Patriots", "New England Patriots", true}, // articles inside an answer still drop
		{"the", "the", false}, // only A is kept: "the" alone still drops
	} {
		for _, ds := range []string{"math", "gsm8k"} {
			if got := SameAnswer(c.a, c.b, ds); got != c.want {
				t.Errorf("SameAnswer(%q, %q, %s) = %v, want %v", c.a, c.b, ds, got, c.want)
			}
		}
	}
}
