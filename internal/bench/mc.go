package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/choice"
)

// buildMCPrompt renders a multiple-choice question with A/B/C/… option labels.
// Shared across MMLU / ARC / HellaSwag / BoolQ so the validator.Choice extractor
// always sees the same shape ("Answer: X" with a labelled option list).
func buildMCPrompt(intro, question string, options []string) string {
	var b strings.Builder
	if intro != "" {
		b.WriteString(strings.TrimSpace(intro))
		b.WriteString(" ")
	}
	b.WriteString("Respond with the single letter of the correct option only.\n\n")
	if question != "" {
		b.WriteString("Question: ")
		b.WriteString(strings.TrimSpace(question))
		b.WriteString("\n")
	}
	for i, opt := range options {
		fmt.Fprintf(&b, "%s) %s\n", choice.Letter(i), strings.TrimSpace(opt))
	}
	b.WriteString("Answer:")
	return b.String()
}

// mcScore is the standard accuracy metric for MC suites: 1 if the extracted
// option letter matches the gold letter, 0 otherwise.
func mcScore(pred string, s Sample, numOptions int) map[string]float64 {
	acc := 0.0
	if len(s.Gold) > 0 {
		if got, ok := choice.Extract(pred, numOptions); ok && got == s.Gold[0] {
			acc = 1.0
		}
	}
	return map[string]float64{"acc": acc}
}
