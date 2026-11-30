package squad

import (
	"math"
	"testing"
)

func TestNormalize(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"The Denver Broncos", "denver broncos"},
		{"  An  Apple,  yes! ", "apple yes"},
		{"a", ""},
		{"", ""},
		{"Pre-trained 1.1B model.", "pre trained 1 1b model"},
	}
	for _, c := range cases {
		got := Normalize(c.in)
		if got != c.want {
			t.Errorf("Normalize(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestEM(t *testing.T) {
	if got := EM("Denver Broncos", []string{"the Denver Broncos"}); got != 1.0 {
		t.Errorf("EM with article gold: got %v want 1.0", got)
	}
	if got := EM("Broncos", []string{"the Denver Broncos"}); got != 0.0 {
		t.Errorf("EM partial match: got %v want 0.0", got)
	}
	if got := EM("", []string{""}); got != 1.0 {
		t.Errorf("EM empty/empty: got %v want 1.0", got)
	}
}

func TestF1(t *testing.T) {
	cases := []struct {
		pred string
		gold []string
		want float64
	}{
		{"Denver Broncos", []string{"the Denver Broncos"}, 1.0},
		{"Denver", []string{"the Denver Broncos"}, 2.0 * 1.0 * 0.5 / 1.5},
		{"completely wrong", []string{"the Denver Broncos"}, 0.0},
		{"", []string{"the Denver Broncos"}, 0.0},
	}
	for _, c := range cases {
		got := F1(c.pred, c.gold)
		if math.Abs(got-c.want) > 1e-9 {
			t.Errorf("F1(%q, %v) = %v, want %v", c.pred, c.gold, got, c.want)
		}
	}
}

func TestSpanInPassage(t *testing.T) {
	passage := "The Denver Broncos defeated the Carolina Panthers 24–10 in Super Bowl 50."
	if !SpanInPassage("Denver Broncos", passage) {
		t.Error("normalised span should match passage")
	}
	if !SpanInPassage("the denver broncos", passage) {
		t.Error("normalisation should strip articles consistently")
	}
	if SpanInPassage("Green Bay Packers", passage) {
		t.Error("non-passage span must not match")
	}
	if SpanInPassage("", passage) {
		t.Error("empty answer must not match")
	}
}

func TestParsePrompt(t *testing.T) {
	prompt := BuildPrompt("alpha beta gamma", "what is gamma?")
	p, q, ok := ParsePrompt(prompt)
	if !ok {
		t.Fatal("ParsePrompt should succeed for BuildPrompt output")
	}
	if p != "alpha beta gamma" {
		t.Errorf("passage: got %q want %q", p, "alpha beta gamma")
	}
	if q != "what is gamma?" {
		t.Errorf("question: got %q want %q", q, "what is gamma?")
	}

	if _, _, ok := ParsePrompt("plain prompt without tags"); ok {
		t.Error("ParsePrompt should return ok=false for non-SQuAD prompts")
	}
}
