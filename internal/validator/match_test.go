package validator

import "testing"

func TestSameText(t *testing.T) {
	cases := []struct {
		own, proposed string
		want          bool
	}{
		{"4.00", "4.00", true},
		{"Answer: 4.00", "4.00", true},         // an echoed label is not part of the answer
		{`"spectacular"`, "spectacular", true}, // nor are quotes around it
		{"“spectacular”", "spectacular", true},
		{"New  England\nPatriots ", "New England Patriots", true}, // whitespace runs collapse
		{"4", "4.00", false},                                      // no per-task rule: a different text is a different answer
		{"95", "95 minutes", false},
		{"Patriots", "patriots", false},
		{"", "", false}, // an empty answer matches nothing
	}
	for _, c := range cases {
		if got := SameText(c.own, c.proposed); got != c.want {
			t.Errorf("SameText(%q, %q) = %v, want %v", c.own, c.proposed, got, c.want)
		}
	}
}

func TestCleanAnswer(t *testing.T) {
	for in, want := range map[string]string{
		"Answer: Denver Broncos":        "Denver Broncos",
		"  final answer:  42 ":          "42",
		"Answer: Answer: 7":             "7",
		"'x'":                           "x",
		`"unbalanced`:                   `"unbalanced`,
		"answers: are not a label here": "answers: are not a label here",
	} {
		if got := CleanAnswer(in); got != want {
			t.Errorf("CleanAnswer(%q) = %q, want %q", in, got, want)
		}
	}
}

type fixedMatcher bool

func (fixedMatcher) Name() string                     { return "fixed" }
func (fixedMatcher) Rank(_ string, c []string) []int  { return make([]int, len(c)) }
func (m fixedMatcher) SameAnswer(_, _, _ string) bool { return bool(m) }

// Same uses a validator's own Matcher when it has one, the text rule otherwise
// — a per-task ranker (Numeric, Choice, …) has none.
func TestSameUsesMatcher(t *testing.T) {
	if Same(fixedMatcher(false), "", "x", "x") || !Same(fixedMatcher(true), "", "x", "y") {
		t.Error("Same ignored the validator's Matcher")
	}
	if Same(Numeric{}, "", "4", "4.00") {
		t.Error("a per-task ranker must not loosen the match")
	}
}
