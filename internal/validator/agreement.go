package validator

import "sort"

// This file holds the two ranking primitives every domain validator is built
// from. They existed as four near-identical copies (Numeric, Math, a
// since-removed multiple-choice ranker, and the token clustering shared by
// Scored and SQuAD), which is four places for the tiebreak order to drift — and
// a divergent tiebreak between honest nodes is a BFT safety break, not a
// cosmetic difference.

// rankByKeyAgreement ranks candidates by self-consistency over an extracted
// answer key: whichever key the most candidates agree on wins.
//
// This is the BFT-safe signal for tasks with a short canonical answer buried in
// divergent prose. Honest nodes write different reasoning but should land on the
// same key, so a lone Byzantine candidate with a different key loses to the
// honest cluster on agreement alone — no gold answer needed at validation time.
//
// key returns the candidate's answer key and whether one was found. Candidates
// with no key sort last. Ties break on shorter-then-lexicographic, because a
// short answer is the less padded one for these tasks.
func rankByKeyAgreement(candidates []string, key func(string) (string, bool)) []int {
	n := len(candidates)
	idx := make([]int, n)     // identity permutation, reordered in place below
	keys := make([]string, n) // keys[i] = the extracted key for candidates[i] (only meaningful if has[i])
	has := make([]bool, n)    // has[i] = whether an answer key was extracted from candidates[i]
	for i, c := range candidates {
		idx[i] = i
		keys[i], has[i] = key(c)
	}

	agree := make([]int, n) // agree[i] = how many other candidates share the same extracted key
	for i := 0; i < n; i++ {
		if !has[i] {
			continue
		}
		for j := i + 1; j < n; j++ {
			if has[j] && keys[i] == keys[j] {
				agree[i]++
				agree[j]++
			}
		}
	}

	sort.SliceStable(idx, func(i, j int) bool {
		a, b := idx[i], idx[j]
		if has[a] != has[b] {
			return has[a] // an extractable answer beats none
		}
		if agree[a] != agree[b] {
			return agree[a] > agree[b]
		}
		if la, lb := len(candidates[a]), len(candidates[b]); la != lb {
			return la < lb
		}
		return candidates[a] < candidates[b]
	})
	return idx
}

// tokenAgreement counts, for each candidate, how many *others* it overlaps with
// at or above jaccardThreshold. Used where there is no canonical key to extract
// and agreement has to be measured on the text itself.
//
// This is what makes the free-text rankers resistant to length inflation: one
// forged over-long candidate agrees with nobody and loses to the honest cluster.
func tokenAgreement(candidates []string) []int {
	n := len(candidates)
	tokens := make([]map[string]struct{}, n) // tokens[i] = the token set for candidates[i]
	for i, c := range candidates {
		tokens[i] = tokenize(c)
	}
	agree := make([]int, n) // agree[i] = how many other candidates i has ≥ jaccardThreshold overlap with
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			if jaccard(tokens[i], tokens[j]) >= jaccardThreshold {
				agree[i]++
				agree[j]++
			}
		}
	}
	return agree
}
