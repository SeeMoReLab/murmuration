package validator

import "murmuration/internal/numeric"

// Numeric ranks math-benchmark answers (GSM8K, MATH) by numeric
// self-consistency: the final number the most candidates agree on wins. It
// ignores the reasoning text entirely, which is the point — honest nodes write
// different chains and must still agree on a vote.
//
// Rank MUST remain pure (no LLM, no randomness) to preserve 2f+1 BFT safety.
type Numeric struct{}

// Name identifies this ranker as "numeric" for logging.
func (Numeric) Name() string { return "numeric" }

// Rank ranks candidates by agreement on the extracted final number (see type doc above).
func (Numeric) Rank(_ string, candidates []string) []int {
	return rankByKeyAgreement(candidates, numeric.Final)
}
