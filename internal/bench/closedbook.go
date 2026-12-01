package bench

import (
	"strings"

	"murmuration/internal/squad"
)

// buildClosedBookPrompt renders a bare question (no passage) for closed-book
// QA. The model must answer from parametric knowledge, so the in-protocol
// signal is agreement across nodes (validator.Scored), not span-in-passage.
// We ask for the shortest answer to keep candidates comparable for both
// agreement clustering and exact-match scoring.
func buildClosedBookPrompt(question string) string {
	var b strings.Builder
	b.WriteString("Answer the question with the shortest factual answer only — ")
	b.WriteString("a name, entity, number, or short phrase. No explanation.\n\n")
	b.WriteString("Question: ")
	b.WriteString(strings.TrimSpace(question))
	return b.String()
}

// emF1 is the shared closed-book metric: SQuAD-normalised exact match and
// token-F1 against the set of accepted gold answers (both take the max over
// the set).
func emF1(pred string, gold []string) map[string]float64 {
	return map[string]float64{
		"em": squad.EM(pred, gold),
		"f1": squad.F1(pred, gold),
	}
}
