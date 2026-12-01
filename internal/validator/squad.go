package validator

import (
	"sort"

	"murmuration/internal/squad"
)

// SQuAD adds a hard in-passage filter on top of the Scored order: when the
// prompt carries a <passage>/<question> envelope, a candidate that is not a
// substring of the passage (after SQuAD normalisation) loses to any candidate
// that is. That is what catches answers not drawn from the source text —
// fabrications, length inflation, proposer substitution — with no gold answer at
// validation time. Without the envelope it degrades to exactly Scored.
//
// Rank MUST remain pure (no LLM, no randomness) to preserve 2f+1 BFT safety.
type SQuAD struct{}

// Name identifies this ranker as "squad" for logging.
func (SQuAD) Name() string { return "squad" }

// Rank ranks candidates by in-passage membership first, then agreement (see type doc above).
func (SQuAD) Rank(prompt string, candidates []string) []int {
	n := len(candidates)
	idx := make([]int, n) // identity permutation, reordered in place below
	for i := range idx {
		idx[i] = i
	}

	passage, _, hasPassage := squad.ParsePrompt(prompt) // the passage text, if the prompt carries the <passage>/<question> envelope

	inPassage := make([]bool, n) // inPassage[i] = whether candidates[i] is a substring of the passage
	if hasPassage {
		for i, c := range candidates {
			inPassage[i] = squad.SpanInPassage(c, passage)
		}
	}

	// Secondary score: the same clustering Scored uses, so a byzantine candidate
	// that flukes past the in-passage check still loses on agreement.
	agree := tokenAgreement(candidates) // agree[i] = how many other candidates i shares ≥ jaccardThreshold overlap with

	sort.SliceStable(idx, func(i, j int) bool {
		a, b := idx[i], idx[j]
		if hasPassage && inPassage[a] != inPassage[b] {
			return inPassage[a]
		}
		if agree[a] != agree[b] {
			return agree[a] > agree[b]
		}
		if la, lb := len(candidates[a]), len(candidates[b]); la != lb {
			return la > lb
		}
		return candidates[a] < candidates[b]
	})
	return idx
}
