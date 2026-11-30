package validator

import "testing"

// TestSameAnswerReferenceCases pins SameAnswer on gsm8k, logiqa and squad:
// every expected value is the reference result for the pair (the verification
// refusals of an n=4 LLM run, plus examples and edge cases).
func TestSameAnswerReferenceCases(t *testing.T) {
	cases := []struct {
		a, b                 string
		number, choice, text bool
	}{
		{"50", "\\boxed{50}", true, true, true},
		{"5", "5.00", true, false, false},
		{"\" spectacular\"", "spectacular", true, true, true},
		{"95", "95 minutes", false, true, true},
		{"4", "4.00", true, false, false},
		{"an important game for us as a league", "spectacular", false, false, false},
		{"-5", "\\(-5\\)", true, true, true},
		{"$-5$", "\\(-5\\)", true, true, true},
		{"“spectacular”", "spectacular", true, true, true},
		{"(15,-11)", "\\((15,-11)\\)", true, true, true},
		{"\\(\\frac{\\sqrt7}{14}\\)", "\\(\\frac{\\sqrt{7}}{14}\\)", false, false, false},
		{"12", "12.00", true, false, false},
		{"62", "62.00", true, false, false},
		{"$-8$", "\\(-8\\)", true, true, true},
		{"sacked him seven times", "seven times", false, true, true},
		{"20", "20%", true, true, true},
		{"13", "15", false, false, false},
		{"\\frac{3}{2}", "\\(\\frac{3}{2}\\)", true, true, true},
		{"only six teams", "six teams", false, true, true},
		{"\\frac{7}{2}", "\\(\\frac{7}{2}\\)", true, true, true},
		{"1985 (Super Bowl XIX)", "in 1985", false, false, false},
		{"opened in 2014", "2014", false, true, true},
		{"(9,11)", "\\((9,11)\\)", true, true, true},
		{"$(9,11)$", "\\((9,11)\\)", true, true, true},
		{"Super Bowl XLIV in 2010", "Super Bowl XLIV", false, true, true},
		{"29", "29.00", true, false, false},
		{"in 1985 (Super Bowl XIX)", "in 1985", false, true, true},
		{"7\\%", "\\(7\\%\\)", true, true, true},
		{"third-most watched U.S. broadcast ever", "third-most watched", false, true, true},
		{"the New England Patriots", "New England Patriots", true, true, true},
		{"16", "\\[\n16\n\\]", true, true, true},
		{"in Boston", "Boston", false, true, true},
		{"early 2012", "2012", false, true, true},
		{"6", "26", false, false, false},
		{"17", "19", false, false, false},
		{"3", "\\(3\\)", true, true, true},
		{"Miami's Sun Life Stadium", "Sun Life Stadium", false, true, true},
		{"\\frac{1}{33}", "\\(\\frac{1}{33}\\)", true, true, true},
		{"in 2014", "2014", false, true, true},
		{"51", "91", false, false, false},
		{"Santa Clara, California", "Santa Clara", false, true, true},
		{"May 21, 2013", "2013", false, true, true},
		{"\\((-\\sqrt{3},\\sqrt{3})\\)", "\\((- \\sqrt{3}, \\sqrt{3})\\)", true, true, true},
		{"Levi's Stadium in the San Francisco Bay Area at Santa Clara,…", "Levi's Stadium", false, true, true},
		{"in 2003", "2003", false, true, true},
		{"The Carolina Panthers", "Carolina Panthers", true, true, true},
		{"600", "\\(600\\)", true, true, true},
		{"founded in 1995", "1995", false, true, true},
		{"four", "four teams", false, true, true},
		{"On June 4, 2014", "On June 4, 2014, the NFL announced the game", false, true, true},
		{"defensive end", "Defensive ends", false, true, true},
		{"4", "12–4", false, false, false},
		{"Rivera", "the passage does not mention Rivera", false, false, false},
		{"15.00", "15", true, false, false},
		{"\\frac{1}{2}", "1/2", true, false, false},
		{"\\(\\frac{3}{2}\\)", "2", false, true, true},
		{"1,000", "1000", true, true, true},
		{"x = 5", "5", true, true, true},
		{"C", "(C) because", false, true, true},
		{"C) the answer", "c", false, true, true},
		{"B", "C", false, false, false},
		{"Answer: Denver Broncos", "Denver Broncos", true, true, true},
		{"cats", "cat", false, true, true},
		{"class", "clas", false, false, false},
		{"", "x", false, false, false},
		{"$-0.25$", "-\\frac{1}{4}", true, false, false},
		{"\\boxed{50}", "50", true, true, true},
		{"Super Bowl 50", "Super Bowl", false, true, true},
		{"the", "the", false, true, true},
		{"a b", "b", true, false, true},
		{"12–4", "12-4", false, false, false},
		{"3.5", "3.50", true, false, false},
		{"café", "cafés", false, true, true},
		{"n't", "not", false, false, false},
	}
	for _, c := range cases {
		for _, d := range []struct {
			dataset string
			want    bool
		}{{"gsm8k", c.number}, {"logiqa", c.choice}, {"squad", c.text}} {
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
