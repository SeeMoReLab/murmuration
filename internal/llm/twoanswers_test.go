package llm

import (
	"context"
	"testing"
)

// TestSplitTwoAnswers pins how a two-answer reply is read: its first two
// non-empty lines, trimmed; fewer than two is no pair.
func TestSplitTwoAnswers(t *testing.T) {
	cases := []struct {
		reply, first, second string
		ok                   bool
	}{
		{"42\n17", "42", "17", true},
		{"  42  \n\n  17 \nextra", "42", "17", true},
		{"\\(\\boxed{4}\\)\r\n\\(\\boxed{6}\\)", "\\(\\boxed{4}\\)", "\\(\\boxed{6}\\)", true},
		{"42", "", "", false},
		{"42\n   \n", "", "", false},
		{"", "", "", false},
	}
	for _, c := range cases {
		f, s, ok := SplitTwoAnswers(c.reply)
		if f != c.first || s != c.second || ok != c.ok {
			t.Errorf("SplitTwoAnswers(%q) = %q, %q, %v; want %q, %q, %v", c.reply, f, s, ok, c.first, c.second, c.ok)
		}
	}
}

// TestMockTwoAnswers: the mock answers a TwoAnswersPrompt with its honest
// answer to the task on the first line and a wrong one on the second.
func TestMockTwoAnswers(t *testing.T) {
	m := NewMock()
	task := "What is 2+2?"
	own, _ := m.Generate(context.Background(), task)
	reply, err := m.Generate(context.Background(), TwoAnswersPrompt(task))
	if err != nil {
		t.Fatal(err)
	}
	f, s, ok := SplitTwoAnswers(reply)
	if !ok || f != own || s == own {
		t.Fatalf("two answers %q: first %q (own %q), second %q, ok %v", reply, f, own, s, ok)
	}
	if got, ok := TwoAnswersTask(TwoAnswersPrompt(task)); !ok || got != task {
		t.Fatalf("TwoAnswersTask = %q, %v", got, ok)
	}
}
