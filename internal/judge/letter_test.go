package judge

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

// echoLLM records the prompt it was sent and answers with reply.
type echoLLM struct {
	reply string
	got   string
}

func (e *echoLLM) Generate(_ context.Context, prompt string) (string, error) {
	e.got = prompt
	return e.reply, nil
}

func TestParseLetters(t *testing.T) {
	order := []int{2, 0, 3, 1} // A=2 B=0 C=3 D=1
	cases := []struct {
		in   string
		want []int
		ok   bool
	}{
		{"C, A, D, B", []int{3, 2, 1, 0}, true},
		{"B,A", []int{0, 2, 1, 3}, true},           // missing ones padded in index order
		{"A, A, B, C, D", []int{2, 0, 3, 1}, true}, // a repeat counts once
		{"CANDIDATE B, CANDIDATE A", []int{0, 2, 1, 3}, true},
		{"E, F", nil, false}, // no letter in range
		{"no ranking here", nil, false},
	}
	for _, c := range cases {
		got, err := parseLetters(c.in, order)
		if (err == nil) != c.ok {
			t.Errorf("parseLetters(%q) = %v, %v; want ok=%v", c.in, got, err, c.ok)
			continue
		}
		if c.ok && !reflect.DeepEqual(got, c.want) {
			t.Errorf("parseLetters(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestLetterJudgeShuffle(t *testing.T) {
	j0, j1 := NewLetterJudge(nil, 0), NewLetterJudge(nil, 1)
	a, b := j0.shownOrder("task", 4), j0.shownOrder("task", 4)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("shuffle not reproducible: %v vs %v", a, b)
	}
	differs := false // some prompt must show judge 0 and judge 1 different orders
	for _, p := range []string{"task", "t2", "t3", "t4", "t5", "t6"} {
		if !reflect.DeepEqual(j0.shownOrder(p, 4), j1.shownOrder(p, 4)) {
			differs = true
		}
	}
	if !differs {
		t.Fatal("judges 0 and 1 saw the same order on every prompt")
	}
	seen := map[int]bool{}
	for _, i := range a {
		seen[i] = true
	}
	if len(a) != 4 || len(seen) != 4 {
		t.Fatalf("shown order %v is not a permutation of 0..3", a)
	}
}

func TestLetterJudgePrompt(t *testing.T) {
	llm := &echoLLM{reply: "B, A, C"}
	j := NewLetterJudge(llm, 2)
	cands := []string{"answer zero", "answer one", "answer two"}
	got, err := j.Rank(context.Background(), "the task", cands)
	if err != nil {
		t.Fatal(err)
	}
	order := j.shownOrder("the task", 3)
	if want := []int{order[1], order[0], order[2]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ranking %v, want %v (shown order %v)", got, want, order)
	}
	p := llm.got
	for _, s := range []string{
		rankIntro, "1. How well it does what the task prompt asks", "2. Clarity and concision.",
		"Respond with every candidate letter (A, B, C) exactly once",
		"<TASK PROMPT start>\nthe task\n<TASK PROMPT end>",
		"<CANDIDATE A answer start>\n" + cands[order[0]] + "\n<CANDIDATE A answer end>",
		"<CANDIDATE C answer start>\n" + cands[order[2]] + "\n<CANDIDATE C answer end>",
		"Now rank every candidate (A, B, C), best first: respond with only the letters",
	} {
		if !strings.Contains(p, s) {
			t.Errorf("prompt lacks %q:\n%s", s, p)
		}
	}
	for _, s := range []string{"Correctness and factual accuracy", "Helpfulness and completeness", "CANDIDATE 0"} {
		if strings.Contains(p, s) {
			t.Errorf("prompt still has %q", s)
		}
	}
}
