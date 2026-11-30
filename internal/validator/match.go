package validator

import (
	"regexp"
	"strings"
)

// Answer matching for VerificationProtocol. A validator's LLM gets the task
// and the proposer's answer (llm.VerificationPrompt) and reproduces the
// answer exactly when it is correct, so the validator accepts iff its own
// answer is the proposer's: no per-task rule. A pure function of its inputs.

// Matcher is the optional interface a Validator implements to replace that
// check (the scripted -mock playback does). Same uses SameText for any other.
type Matcher interface {
	SameAnswer(prompt, own, proposed string) bool
}

// Same reports whether own, a verification validator's answer to prompt, is
// the proposer's answer proposed.
func Same(v Validator, prompt, own, proposed string) bool {
	if m, ok := v.(Matcher); ok {
		return m.SameAnswer(prompt, own, proposed)
	}
	return SameText(own, proposed)
}

// SameText reports whether a and b are the same answer once each is cleaned
// (CleanAnswer) and its runs of whitespace are one space.
func SameText(a, b string) bool {
	x, y := strings.Join(strings.Fields(CleanAnswer(a)), " "), strings.Join(strings.Fields(CleanAnswer(b)), " ")
	return x != "" && x == y
}

var answerLabel = regexp.MustCompile(`(?i)^(?:final\s+)?answer\s*:\s*`)

// CleanAnswer is the answer without the label
// a completion-style prompt makes a model echo, or the quotes around it:
// 'Answer: Denver Broncos' → 'Denver Broncos'.
func CleanAnswer(text string) string {
	t := strings.TrimSpace(text)
	for {
		m := answerLabel.FindStringIndex(t)
		if m == nil {
			break
		}
		t = t[m[1]:]
	}
	if r := []rune(t); len(r) >= 2 {
		switch string(r[0]) + string(r[len(r)-1]) {
		case `""`, "''", "“”":
			t = strings.TrimSpace(string(r[1 : len(r)-1]))
		}
	}
	return t
}
