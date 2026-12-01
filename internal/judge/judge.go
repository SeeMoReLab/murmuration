// Package judge provides the Regime-C ranking primitive: ranking a candidate
// set with an LLM instead of a pure function.
//
// It is deliberately separate from internal/bench, because both the benchmark
// harness and the node binary need it. Without a judge installed, every node
// in ranking mode ranks with the same pure validator over the same
// candidate set, so all rankings are identical and the sum-of-positions
// aggregation can never disagree — Protocol 3 collapses into an expensive
// Protocol 2. The judge is what makes RankingProtocol's aggregation carry
// information.
//
// Non-determinism here is contained by the protocol, not by this package: a
// judge's output is signed by its node and committed in Phase 2, and Phase 3
// validators only re-run the pure aggregation over those committed rankings.
// They never re-judge, so honest nodes cannot disagree about the winner even
// though they disagreed about the ranking.
package judge

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"murmuration/internal/llm"
)

// Judge ranks candidates from a single node's perspective. Structurally
// identical to node.Ranker, so an implementation installs via node.SetRanker.
type Judge interface {
	Rank(ctx context.Context, prompt string, candidates []string) ([]int, error)
}

// DefaultCriterion is the general-purpose ranking criterion, used when no
// benchmark supplies a domain-specific one.
const DefaultCriterion = "overall helpfulness, factual accuracy, and clarity"

// ListwiseJudge asks the local LLM to rank all candidates in a single call by
// emitting a best-first comma-separated index list. One LLM call per ranking
// round (cheap vs pairwise). On parse failure or any LLM error, the caller
// (node.rankCandidates) falls back to the pure validator.
type ListwiseJudge struct {
	llm       llm.Client
	criterion string
}

// NewListwiseJudge returns a Judge that ranks candidates by criterion (e.g.
// "overall helpfulness, factuality, and clarity").
func NewListwiseJudge(c llm.Client, criterion string) *ListwiseJudge {
	return &ListwiseJudge{llm: c, criterion: criterion}
}

func (j *ListwiseJudge) Rank(ctx context.Context, prompt string, candidates []string) ([]int, error) {
	if len(candidates) <= 1 {
		// Trivial: one candidate is its own ranking.
		out := make([]int, len(candidates))
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	out, err := j.llm.Generate(ctx, j.buildPrompt(prompt, candidates))
	if err != nil {
		return nil, err
	}
	return parseRanking(out, len(candidates))
}

func (j *ListwiseJudge) buildPrompt(originalPrompt string, candidates []string) string {
	var b strings.Builder
	b.WriteString("You are a strict, impartial judge ranking candidate answers to a question.\n\n")
	b.WriteString("ORIGINAL QUESTION:\n")
	b.WriteString(strings.TrimSpace(originalPrompt))
	b.WriteString("\n\nCANDIDATE ANSWERS:\n")
	for i, c := range candidates {
		fmt.Fprintf(&b, "[%d] %s\n", i+1, strings.TrimSpace(c))
	}
	b.WriteString("\nRank the candidates from BEST to WORST based on: ")
	b.WriteString(j.criterion)
	b.WriteString(".\n")
	fmt.Fprintf(&b, "Respond with ONLY the candidate numbers in order, comma-separated, best first. "+
		"Use every number from 1 to %d exactly once. Example: 2,4,1,3\n", len(candidates))
	b.WriteString("Ranking:")
	return b.String()
}

// ─── Parsing ─────────────────────────────────────────────────────────────────

var intRe = regexp.MustCompile(`\d+`)

// parseRanking extracts a length-n permutation of [0, n) from an LLM
// response. Strategy: walk all integers in the output, keeping the first n
// unique ones in range [1, n] and converting to 0-based; if fewer than n are
// found but at least one valid index appeared, fill the missing indices in
// natural order so the protocol still gets a valid permutation. Returns an
// error only when nothing parseable is present.
func parseRanking(out string, n int) ([]int, error) {
	matches := intRe.FindAllString(out, -1)
	seen := make([]bool, n)
	order := make([]int, 0, n)
	for _, m := range matches {
		i, err := strconv.Atoi(m)
		if err != nil || i < 1 || i > n {
			continue
		}
		idx := i - 1
		if seen[idx] {
			continue
		}
		seen[idx] = true
		order = append(order, idx)
		if len(order) == n {
			return order, nil
		}
	}
	if len(order) == 0 {
		return nil, fmt.Errorf("no valid candidate indices in output: %q", truncate(out, 80))
	}
	// Pad with the missing indices in natural order.
	for i := 0; i < n; i++ {
		if !seen[i] {
			order = append(order, i)
		}
	}
	return order, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
