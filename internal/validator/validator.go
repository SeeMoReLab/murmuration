// Package validator provides the deterministic ranking function every consensus
// path uses. Rank is the only primitive: VerificationProtocol's compare,
// SelectionProtocol's select, and RankingProtocol's per-node ordering are all derived from it.
//
// Rank MUST be pure — same prompt and candidates, same result on every node.
// Non-determinism here breaks the 2f+1 BFT safety guarantee, because honest
// nodes have to agree on the same vote.
package validator

import (
	"fmt"
	"sort"
	"strings"
	"unicode"
)

// Validator returns a deterministic ranking of candidate answers, best first.
// There is intentionally no separate Compare or Select method.
type Validator interface {
	// Name returns a short identifier for logging.
	Name() string

	// Rank returns the indices of candidates sorted best-to-worst. Length
	// of the result equals len(candidates); every index appears exactly
	// once. Implementations MUST be pure: same inputs → same permutation.
	Rank(prompt string, candidates []string) []int
}

// Config selects the validator implementation.
type Config struct {
	Type string `yaml:"type"` // one of "" (default)/"scored"/"squad"/"numeric"/"math"/"choice"/"code"
}

// New builds a Validator from config. "scored" is the default general-purpose
// ranker; the rest are domain rankers that add a hard correctness filter for
// their answer shape (a span in the passage, a parsed number, an option letter,
// code that runs). An unknown type is an error rather than a silent fallback —
// substituting a different ranker would quietly invalidate a benchmark run.
func New(cfg Config) (Validator, error) {
	switch strings.ToLower(cfg.Type) {
	case "", "scored", "default":
		return Scored{}, nil
	case "squad":
		return SQuAD{}, nil
	case "numeric":
		return Numeric{}, nil
	case "math":
		return Math{}, nil
	case "choice":
		return Choice{}, nil
	case "code":
		return Code{}, nil
	default:
		return nil, fmt.Errorf("unknown validator type %q", cfg.Type)
	}
}

// ── Scored ──────────────────────────────────────────────────────────────────

// Scored is the default ranker, ordering candidates by three deterministic
// tiers:
//  1. agreement count — how many *other* candidates share ≥ jaccardThreshold
//     token overlap. This is what makes the ranker tolerant of length
//     inflation: one forged over-long candidate agrees with nobody and loses
//     to the honest cluster.
//  2. byte length, longer first — the VerificationProtocol tiebreak the
//     byzantine-corrupt-answer scenarios rely on.
//  3. lexicographic order — deterministic final tiebreak.
//
// Deliberately a "dummy" judge: this project tests consensus behaviour, not
// answer quality, so the only hard requirement is determinism.
type Scored struct{}

// jaccardThreshold is the token-overlap similarity above which two candidates
// are considered to "agree" with each other for clustering.
const jaccardThreshold = 0.5

// Name identifies this ranker as "scored" for logging.
func (Scored) Name() string { return "scored" }

// Rank orders candidates by agreement count, then length, then lex order (see type doc above).
func (Scored) Rank(_ string, candidates []string) []int {
	n := len(candidates)
	idx := make([]int, n) // identity permutation [0, 1, ..., n-1], reordered in place below
	for i := range idx {
		idx[i] = i
	}

	agree := tokenAgreement(candidates) // agree[i] = how many other candidates i shares ≥ jaccardThreshold overlap with

	sort.SliceStable(idx, func(i, j int) bool {
		a, b := idx[i], idx[j]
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

// tokenize lowercases s and splits on any non-alphanumeric rune, returning
// the unique tokens as a set. Empty strings produce an empty set.
func tokenize(s string) map[string]struct{} {
	parts := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	out := make(map[string]struct{}, len(parts)) // deduplicated token set
	for _, p := range parts {
		out[p] = struct{}{}
	}
	return out
}

// jaccard returns |a ∩ b| / |a ∪ b|. Two empty sets are treated as identical
// (similarity 1.0); one empty and one non-empty have similarity 0.
func jaccard(a, b map[string]struct{}) float64 {
	if len(a) == 0 && len(b) == 0 {
		return 1.0
	}
	inter := 0 // size of the intersection a ∩ b
	for tok := range a {
		if _, ok := b[tok]; ok {
			inter++
		}
	}
	union := len(a) + len(b) - inter // size of the union a ∪ b
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}
