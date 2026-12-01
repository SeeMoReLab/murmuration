package main

import (
	"testing"

	"murmuration/internal/bench"
	"murmuration/internal/validator"
)

// A test-set run's verification validators match answers with
// validator.SameAnswer under each task's dataset: the span-length refusals of the n=4
// LLM run are accepted, its real disagreements still refused.
func TestPromptRouterSameAnswer(t *testing.T) {
	var jobs []job
	for _, s := range []struct{ dataset, prompt string }{{"squad", "squad task"}, {"gsm8k", "gsm8k task"}, {"math", "math task"}} {
		ds, ok := bench.Get(s.dataset)
		if !ok {
			t.Fatalf("no dataset %s", s.dataset)
		}
		jobs = append(jobs, job{ds: ds, sample: bench.Sample{Prompt: s.prompt}})
	}
	r, err := newPromptRouter(jobs)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		prompt, own, proposed string
		want                  bool
	}{
		{"squad task", "Levi's Stadium", "Levi's Stadium in the San Francisco Bay Area at Santa Clara, California", true},
		{"squad task", "two forced fumbles", "two", true},
		{"squad task", "seven times", "sacked him seven times", true},
		{"squad task", "34", "34 feet", true},
		{"squad task", "Rivera", "the passage does not mention Rivera", false},
		{"gsm8k task", "636", "762", false},
		{"gsm8k task", "4", "4.00", true},
		{"math task", "10", "5", false},
		{"math task", `\(\frac{1}{2}\)`, "0.5", true},
	} {
		if got := validator.Same(r, c.prompt, c.own, c.proposed); got != c.want {
			t.Errorf("%s: Same(%q, %q) = %v, want %v", c.prompt, c.own, c.proposed, got, c.want)
		}
	}
}
