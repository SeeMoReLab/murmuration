package validator

import "murmuration/internal/mathx"

// Math ranks MATH-benchmark answers the same way Numeric does, but over the
// normalised math key, so \boxed{\frac{1}{2}} and 0.5 cluster together instead
// of counting as disagreement.
//
// Rank MUST remain pure (no LLM, no randomness) to preserve 2f+1 BFT safety.
type Math struct{}

// Name identifies this ranker as "math" for logging.
func (Math) Name() string { return "math" }

// Rank ranks candidates by agreement on the normalized math key (see type doc above).
func (Math) Rank(_ string, candidates []string) []int {
	return rankByKeyAgreement(candidates, mathx.Key)
}
