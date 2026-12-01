package node

import (
	"testing"

	"murmuration/internal/pb"
)

// TestAggregateRankingsIsWeightedByReputation exercises the mechanism B2
// relocated from the accept/commit quorum into RankingProtocol's aggregation
// (paper §4.3: Score(i) = Σ_r∈L R(r,a)·rankScore_r(i)). Two ranking authors
// disagree; with equal weight the vote splits and the tiebreak (lowest
// node_id) decides, but once one ranker is marginalized to the weight floor
// its dissenting preference no longer outweighs the other's, exactly the
// "chronic misbehaver progressively marginalized" property the paper
// describes — now expressed through aggregation, not through the accept
// quorum (which is unconditionally a plain count post-B2; see
// TestRecordAckIsAlwaysPlainCount in consensus_test.go).
//
// This has to be a package-level test rather than a live-cluster one: honest
// nodes running the mock LLM + pure validator always produce byte-identical
// rankings for a given candidate set (no installed LLM judge to disagree),
// and weighting identical rankings differently can never change the winner —
// only genuinely divergent rankings exercise this path.
func TestAggregateRankingsIsWeightedByReputation(t *testing.T) {
	candidates := []*pb.Prepared{{NodeId: 1}, {NodeId: 2}}

	// Ranker 10 prefers candidate 1; ranker 11 prefers candidate 2.
	rankings := []*pb.Ranked{
		{NodeId: 10, Order: []int32{1, 2}}, // 1 best
		{NodeId: 11, Order: []int32{2, 1}}, // 2 best
	}

	// Equal weight: sum[1] = sum[2] = 1 (one vote each way) — tie broken by
	// lowest node_id, so candidate 1 wins regardless of which ranker "should"
	// have more say.
	winner, err := aggregateRankings(rankings, candidates, map[int32]float64{10: 1.0, 11: 1.0})
	if err != nil {
		t.Fatalf("equal-weight aggregation: %v", err)
	}
	if winner != 1 {
		t.Fatalf("equal-weight winner = %d, want 1 (tiebreak)", winner)
	}

	// Marginalize ranker 11 to the floor and boost ranker 10 to the cap —
	// candidate 1 (ranker 10's pick) should win outright, not by tiebreak.
	winner, err = aggregateRankings(rankings, candidates, map[int32]float64{10: 2.0, 11: 0.25})
	if err != nil {
		t.Fatalf("skewed-weight aggregation: %v", err)
	}
	if winner != 1 {
		t.Fatalf("skewed-weight winner = %d, want 1 (ranker 10 dominates)", winner)
	}

	// The flipped skew must flip the winner — proof the weights are actually
	// doing something, not just coincidentally agreeing with the tiebreak.
	winner, err = aggregateRankings(rankings, candidates, map[int32]float64{10: 0.25, 11: 2.0})
	if err != nil {
		t.Fatalf("flipped-weight aggregation: %v", err)
	}
	if winner != 2 {
		t.Fatalf("flipped-weight winner = %d, want 2 (ranker 11 now dominates)", winner)
	}

	// nil weights (reputation disabled) must reproduce the unweighted result —
	// the classical Borda count, identical to passing all-1.0 weights.
	winner, err = aggregateRankings(rankings, candidates, nil)
	if err != nil {
		t.Fatalf("unweighted aggregation: %v", err)
	}
	if winner != 1 {
		t.Fatalf("unweighted winner = %d, want 1 (tiebreak, same as equal weight)", winner)
	}
}

// TestAggregateRankingsRejectsDuplicateRanker guards the forgery vector B2's
// weighting made sharper: without this check, a byzantine proposer could list
// one genuinely-signed ranking twice to double that ranker's effective
// weight in the winner computation (see also validateCommit's equivalent
// guard for the reward-derivation path, commit.go).
func TestAggregateRankingsRejectsDuplicateRanker(t *testing.T) {
	candidates := []*pb.Prepared{{NodeId: 1}, {NodeId: 2}}
	rankings := []*pb.Ranked{
		{NodeId: 10, Order: []int32{2, 1}},
		{NodeId: 10, Order: []int32{2, 1}}, // same ranker listed twice
	}
	if _, err := aggregateRankings(rankings, candidates, nil); err == nil {
		t.Fatalf("expected an error for a duplicated ranker, got none")
	}
}
