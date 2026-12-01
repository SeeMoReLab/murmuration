package validator

import "murmuration/internal/choice"

// Choice ranks multiple-choice answers by majority vote over the option letter
// each candidate selected. The option count comes from the prompt's "A) … B) …"
// lines so out-of-range letters are rejected; absent that, choice.CountOptions
// falls back to its own default.
//
// Rank MUST remain pure (no LLM, no randomness) to preserve 2f+1 BFT safety.
type Choice struct{}

// Name identifies this ranker as "choice" for logging.
func (Choice) Name() string { return "choice" }

// Rank ranks candidates by agreement on the extracted option letter (see type doc above).
func (Choice) Rank(prompt string, candidates []string) []int {
	numOpts := choice.CountOptions(prompt) // number of answer options parsed from the prompt
	return rankByKeyAgreement(candidates, func(c string) (string, bool) {
		return choice.Extract(c, numOpts)
	})
}
