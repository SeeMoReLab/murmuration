package validator

import (
	"strings"
	"testing"
)

// TestRankClusterBeatsLengthInflation pins H2's core property: a single
// byzantine candidate that is much longer than the rest must NOT win when
// the honest candidates form a token-overlap cluster.
func TestRankClusterBeatsLengthInflation(t *testing.T) {
	// 3 honest candidates that share most tokens; one byzantine candidate
	// that is far longer but shares no tokens with the honest cluster.
	honest := "the capital of france is paris"
	byzantine := strings.Repeat("xyz123 ", 50) // ~350 chars of unique gibberish
	candidates := []string{
		honest,
		honest + " indeed",
		honest + " of course",
		byzantine,
	}

	got := Scored{}.Rank("", candidates)
	if got[0] == 3 {
		t.Fatalf("byzantine length-inflated candidate (idx 3) ranked first; got order %v", got)
	}
	// All three honest candidates should rank above the byzantine one.
	if got[3] != 3 {
		t.Errorf("expected byzantine candidate (idx 3) last, got order %v", got)
	}
}

// TestRankLengthTiebreakWithinCluster pins backward-compat behaviour for the
// existing byzantine `wrong_answer` scenarios: when the honest answer and a
// corrupt answer share the same (zero) cluster agreement, length-desc breaks
// the tie so the longer honest answer wins over a short "byz-XXXXXXXX" forge.
func TestRankLengthTiebreakWithinCluster(t *testing.T) {
	candidates := []string{
		"byz-deadbeef",                        // corrupt: short, no shared tokens
		"the answer is forty two with detail", // honest: longer, no peers in this set
	}
	got := Scored{}.Rank("", candidates)
	if got[0] != 1 {
		t.Errorf("expected longer honest answer (idx 1) first, got order %v", got)
	}
}

// TestRankDeterministic pins the BFT safety requirement: same inputs must
// produce the same permutation across calls (no map iteration leaks).
func TestRankDeterministic(t *testing.T) {
	candidates := []string{
		"alpha beta gamma",
		"alpha beta gamma delta",
		"completely unrelated content here",
		"alpha beta gamma epsilon",
	}
	first := Scored{}.Rank("", candidates)
	for i := 0; i < 50; i++ {
		got := Scored{}.Rank("", candidates)
		if len(got) != len(first) {
			t.Fatalf("length drift: %v vs %v", first, got)
		}
		for j := range got {
			if got[j] != first[j] {
				t.Fatalf("non-deterministic ranking on iter %d: %v vs %v", i, first, got)
			}
		}
	}
}

// TestJaccardEdgeCases covers the empty-set semantics that matter for
// candidates that tokenize to nothing (e.g. pure punctuation).
func TestJaccardEdgeCases(t *testing.T) {
	empty := tokenize("")
	full := tokenize("hello world")
	if jaccard(empty, empty) != 1.0 {
		t.Errorf("two empty sets should be identical, got %v", jaccard(empty, empty))
	}
	if jaccard(empty, full) != 0 {
		t.Errorf("empty vs non-empty should be 0, got %v", jaccard(empty, full))
	}
	if jaccard(full, full) != 1.0 {
		t.Errorf("identical sets should be 1.0, got %v", jaccard(full, full))
	}
}
