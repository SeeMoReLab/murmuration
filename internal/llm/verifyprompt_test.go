package llm

import (
	"context"
	"strings"
	"testing"
)

func TestCleanAnswer(t *testing.T) {
	for in, want := range map[string]string{
		"Answer: Denver Broncos":        "Denver Broncos",
		"  final answer:  42 ":          "42",
		"Answer: Answer: 7":             "7",
		`"spectacular"`:                 "spectacular",
		"“spectacular”":                 "spectacular",
		"'x'":                           "x",
		"4.00":                          "4.00",
		`"unbalanced`:                   `"unbalanced`,
		"The answer is 5":               "The answer is 5",
		"answers: are not a label here": "answers: are not a label here",
	} {
		if got := CleanAnswer(in); got != want {
			t.Errorf("CleanAnswer(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestVerificationPrompt(t *testing.T) {
	task := "Solve: 2+2.\n\nProblem text with <tags> and\nlines."
	p := VerificationPrompt(task, "Answer: \"4\"")
	for _, s := range []string{
		"You are given an original prompt and another assistant's response to that prompt.",
		"reproduce it exactly as provided, without any modifications.",
		"<original_prompt>\n" + task + "\n</original_prompt>",
		"<assistant_response>\n4\n</assistant_response>",
	} {
		if !strings.Contains(p, s) {
			t.Errorf("prompt lacks %q:\n%s", s, p)
		}
	}
	if got, ok := VerifyTask(p); !ok || got != task {
		t.Fatalf("VerifyTask = %q, %v; want the task back", got, ok)
	}
	if _, ok := VerifyTask(task); ok {
		t.Fatal("VerifyTask took a plain task for a verification prompt")
	}
}

// A mock validator answers the task inside the template exactly as a mock
// proposer answers the task, so honest mock rounds still agree.
func TestMockAnswersVerifyTask(t *testing.T) {
	task := "What is the capital of France?"
	m := NewMock()
	direct, _ := m.Generate(context.Background(), task)
	viaTemplate, _ := m.Generate(context.Background(), VerificationPrompt(task, "Paris"))
	if direct != viaTemplate {
		t.Fatalf("mock answered %q to the task but %q to its verification prompt", direct, viaTemplate)
	}
}
