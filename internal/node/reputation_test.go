package node

import (
	"math"
	"reflect"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// fam is the application family used by tests that only exercise one family.
const fam = string(config.ModeVerification)

func repCfg() config.ReputationConfig {
	return config.ReputationConfig{
		Gamma:     0.9,
		Delta:     0.9,
		Lambda:    0.9,
		Mu:        0.9,
		PRFloor:   0.1,
		PRCeiling: 2.0,
		SQFloor:   0.1,
		SQCeiling: 2.0,
		// Unit values: these tests check the formula's arithmetic on the units.
		ParticipationValue:   1,
		SolutionValue:        2,
		ProtocolPenaltyValue: 1,
		SolutionPenaltyValue: 1,
	}
}

// TestReputationValuesWeighUnits: participation_value, solution_value and
// the two penalty values weigh the units an epoch counts — one epoch of 15
// participations, one offense on each track and one solution pool at
// p = 0.01, s = 0.02, X_P = 0.1, X_S = 0.3 gives PR = 1 + 0.15 − 0.1 and
// SQ = 1 + 0.02 − 0.3: each track takes its own penalty value.
func TestReputationValuesWeighUnits(t *testing.T) {
	cfg := repCfg()
	cfg.ParticipationValue, cfg.SolutionValue, cfg.ProtocolPenaltyValue, cfg.SolutionPenaltyValue = 0.01, 0.02, 0.1, 0.3
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)
	rt.appendPR(0, prEntry{p: 15, x: 1})
	rt.appendSQ(fam, 0, sqEntry{s: repRewardSolution, x: 1})
	if got, want := rt.prScore(0), 1+0.15-0.1; math.Abs(got-want) > 1e-12 {
		t.Errorf("PR = %v, want %v", got, want)
	}
	if got, want := rt.sqScore(fam, 0), 1+0.02-0.3; math.Abs(got-want) > 1e-12 {
		t.Errorf("SQ = %v, want %v", got, want)
	}
}

// A node with no history scores the neutral 2.0 (PR = SQ = 1, the +1 offset
// over an empty sum — see reputation.go).
func TestReputationNewcomerNeutral(t *testing.T) {
	rt := newReputationTable(repCfg(), config.DefaultMemoryWindow)
	if got := rt.score(fam, 7); got != 2.0 {
		t.Fatalf("newcomer score = %v, want 2.0", got)
	}
	if got := rt.weight(fam, 7); got != 2.0 {
		t.Fatalf("newcomer weight = %v, want 2.0", got)
	}
}

// The (1−γ)/(1−γ^T) / (1−λ)/(1−λ^T) normalization makes a constant reward
// stream score exactly 1 + its rate (the +1 offset), for any history length —
// checked independently for PR and SQ, since they are separately discounted.
// Rates are kept below the ceiling so the clamp doesn't mask the arithmetic.
func TestReputationConstantStreamScoresItsRate(t *testing.T) {
	rt := newReputationTable(repCfg(), config.DefaultMemoryWindow)
	for i := 0; i < 17; i++ {
		rt.appendPR(1, prEntry{p: 0.5})
		rt.appendSQ(fam, 1, sqEntry{s: 0.25})
	}
	if got := rt.prScore(1); math.Abs(got-1.5) > 1e-12 {
		t.Fatalf("constant-0.5 PR stream score = %v, want 1.5", got)
	}
	if got := rt.sqScore(fam, 1); math.Abs(got-1.25) > 1e-12 {
		t.Fatalf("constant-0.25 SQ stream score = %v, want 1.25", got)
	}
	if got := rt.score(fam, 1); math.Abs(got-2.75) > 1e-12 {
		t.Fatalf("combined R = %v, want PR+SQ = 2.75", got)
	}
}

// Both components are clamped to [floor, ceiling]: heavy penalties can never
// push PR or SQ below its floor (so never negative), and a reward stream far
// above the ceiling saturates at it.
func TestReputationScoresClampedToBounds(t *testing.T) {
	cfg := repCfg()
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)
	for i := 0; i < 10; i++ {
		rt.appendPR(1, prEntry{x: 10})
		rt.appendSQ(fam, 1, sqEntry{x: 10})
		rt.appendPR(2, prEntry{p: 10})
		rt.appendSQ(fam, 2, sqEntry{s: 10})
	}
	if got := rt.prScore(1); got != cfg.PRFloor {
		t.Errorf("penalized PR = %v, want floor %v", got, cfg.PRFloor)
	}
	if got := rt.sqScore(fam, 1); got != cfg.SQFloor {
		t.Errorf("penalized SQ = %v, want floor %v", got, cfg.SQFloor)
	}
	if got := rt.weight(fam, 1); math.Abs(got-(cfg.PRFloor+cfg.SQFloor)) > 1e-12 {
		t.Errorf("penalized weight = %v, want %v", got, cfg.PRFloor+cfg.SQFloor)
	}
	if got := rt.prScore(2); got != cfg.PRCeiling {
		t.Errorf("rewarded PR = %v, want ceiling %v", got, cfg.PRCeiling)
	}
	if got := rt.sqScore(fam, 2); got != cfg.SQCeiling {
		t.Errorf("rewarded SQ = %v, want ceiling %v", got, cfg.SQCeiling)
	}
}

// A node that never makes any finalized set earns zero every round on both
// series and is never penalized — the paper reserves penalties for provable
// malice, so honest disagreement costs a node only its reward. With the +1
// offset its score is the neutral 1 + 1 = 2: it falls behind nodes that earn
// rewards (marginalization is relative), but only penalties push below that.
func TestReputationZeroRewardStreamStaysNeutral(t *testing.T) {
	cfg := repCfg()
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)
	for i := 0; i < 10; i++ {
		rt.appendPR(2, prEntry{})      // absent from Q_a: no reward, no penalty
		rt.appendSQ(fam, 2, sqEntry{}) // never the selected solution either
	}
	if got := rt.score(fam, 2); math.Abs(got-2.0) > 1e-12 {
		t.Fatalf("zero-reward stream score = %v, want 2.0", got)
	}
	if got := rt.weight(fam, 2); math.Abs(got-2.0) > 1e-12 {
		t.Fatalf("zero-reward weight = %v, want 2.0", got)
	}
}

// deriveQuorumRewards was split into per-phase/per-protocol reward functions
// (B1/B3/B4): deriveParticipationRewards (accept/ranked-vote quorum, all
// protocols), deriveCandidateParticipationRewards and
// deriveRankingParticipationRewards (the two-phase participation reward,
// paper §4.2/§4.3), deriveSingleWinnerSolutionReward
// (VerificationProtocol/SelectionProtocol), and deriveRankingSolutionRewards
// (RankingProtocol's proportional reward, paper §4.3). Each is now a pure
// function of one finalized set, tested independently.
func TestDeriveParticipationRewards(t *testing.T) {
	got := deriveParticipationRewards(0, []*pb.Accepted{{NodeId: 1}, {NodeId: 2}})
	want := map[int32]float64{0: repRewardParticipate, 1: repRewardParticipate, 2: repRewardParticipate}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("accept-quorum rewards: got %v, want %v", got, want)
	}

	// A validator that did not accept sent no ACCEPTED, so it is simply not in
	// Q'_a and earns nothing; with none at all, only the proposer is credited.
	got = deriveParticipationRewards(0, nil)
	want = map[int32]float64{0: repRewardParticipate}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("empty quorum: got %v, want %v", got, want)
	}
}

// The paper's two-phase participation reward (§4.2/§4.3): a node present in
// both the candidate-collection phase and the accept phase earns ρp from
// each, merging to 2ρp.
func TestTwoPhaseParticipationRewardMerges(t *testing.T) {
	candidates := []*pb.Prepared{{NodeId: 1}, {NodeId: 2}}
	accepted := []*pb.Accepted{{NodeId: 1}}

	got := mergeRewards(
		deriveParticipationRewards(0, accepted),
		deriveCandidateParticipationRewards(candidates),
	)
	want := map[int32]float64{
		0: repRewardParticipate,     // proposer: accept phase only
		1: 2 * repRewardParticipate, // candidate AND accept phase
		2: repRewardParticipate,     // candidate phase only (sent no ACCEPTED)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("merged participation rewards: got %v, want %v", got, want)
	}
}

// TestRankingRoundRewardsIgnoreAccepted guards against the
// 3-participation-credit regression: deriveRoundRewards must produce identical
// participation results for ModeRanking whether or not a non-empty accepted
// slice is passed, since RankingProtocol has no Accept/Accepted round at all
// (paper §4.3 caps participation at exactly two rounds, candidate + ranking =
// 2ρp). Before this fix, deriveParticipationRewards(proposerID, accepted)
// unconditionally granted the proposer a reward just for being proposer,
// regardless of accepted's contents — so simply never populating it for
// ranking rounds would not by itself have been enough; the call must be
// skipped outright.
func TestRankingRoundRewardsIgnoreAccepted(t *testing.T) {
	const proposerID = int32(0)
	const winnerID = int32(1)
	candidates := []*pb.Prepared{{NodeId: 0}, {NodeId: 1}}
	rankings := []*pb.Ranked{{NodeId: 0, Order: []int32{1, 0}}, {NodeId: 1, Order: []int32{1, 0}}}

	nilVotesParticipation, nilVotesSolution := deriveRoundRewards(proposerID, config.ModeRanking, winnerID, nil, candidates, rankings)

	nonEmptyVotes := []*pb.Accepted{{NodeId: 2}, {NodeId: 3}}
	withVotesParticipation, withVotesSolution := deriveRoundRewards(proposerID, config.ModeRanking, winnerID, nonEmptyVotes, candidates, rankings)

	if !reflect.DeepEqual(nilVotesParticipation, withVotesParticipation) {
		t.Errorf("ranking participation rewards differ with votes present: nil-votes=%v with-votes=%v",
			nilVotesParticipation, withVotesParticipation)
	}
	if !reflect.DeepEqual(nilVotesSolution, withVotesSolution) {
		t.Errorf("ranking solution rewards differ with votes present: nil-votes=%v with-votes=%v",
			nilVotesSolution, withVotesSolution)
	}
	// The votes' node ids (2, 3) must not appear in the participation map at
	// all — proof the vote-round credit is genuinely absent, not just equal
	// by coincidence.
	if _, ok := nilVotesParticipation[2]; ok {
		t.Errorf("ranking participation reward unexpectedly credits non-candidate/non-ranker node 2: %v", nilVotesParticipation)
	}
	if _, ok := nilVotesParticipation[3]; ok {
		t.Errorf("ranking participation reward unexpectedly credits non-candidate/non-ranker node 3: %v", nilVotesParticipation)
	}
}

func TestDeriveSingleWinnerSolutionReward(t *testing.T) {
	if got, want := deriveSingleWinnerSolutionReward(2), (map[int32]float64{2: repRewardSolution}); !reflect.DeepEqual(got, want) {
		t.Errorf("winner reward: got %v, want %v", got, want)
	}
	if got := deriveSingleWinnerSolutionReward(noWinner); len(got) != 0 {
		t.Errorf("failed round should pay no solution reward, got %v", got)
	}
}

// Recent rounds dominate: a node that misbehaved long ago but has behaved
// since scores higher than one that misbehaved recently, given identical
// multisets of round entries. Checked on the PR series (the property is
// identical for SQ, since both share the same normalizer/discount shape).
func TestReputationDiscountsOldRounds(t *testing.T) {
	rt := newReputationTable(repCfg(), config.DefaultMemoryWindow)
	// Node 1: penalty first, then 9 clean rounds.
	rt.appendPR(1, prEntry{p: 1, x: 2})
	for i := 0; i < 9; i++ {
		rt.appendPR(1, prEntry{p: 1})
	}
	// Node 2: 9 clean rounds, then a penalty.
	for i := 0; i < 9; i++ {
		rt.appendPR(2, prEntry{p: 1})
	}
	rt.appendPR(2, prEntry{p: 1, x: 2})

	if s1, s2 := rt.prScore(1), rt.prScore(2); s1 <= s2 {
		t.Fatalf("old sin (%v) should outscore recent sin (%v)", s1, s2)
	}
}

// The cap bounds a dominant winner's weight (anti-centralization), and the
// window evicts history on both series.
func TestReputationCapAndWindow(t *testing.T) {
	cfg := repCfg()
	window := 5 // memory.window
	rt := newReputationTable(cfg, window)
	for i := 0; i < 100; i++ {
		rt.appendPR(3, prEntry{p: repRewardParticipate})
		rt.appendSQ(fam, 3, sqEntry{s: repRewardSolution}) // wins every round
	}
	if want := cfg.PRCeiling + cfg.SQCeiling; rt.weight(fam, 3) != want {
		t.Fatalf("dominant winner weight = %v, want both ceilings %v", rt.weight(fam, 3), want)
	}
	rt.mu.Lock()
	prLen := len(rt.prHist[3])
	sqLen := len(rt.sqHist[repKey{family: fam, node: 3}])
	rt.mu.Unlock()
	if prLen != window {
		t.Fatalf("PR history length = %d, want window %d", prLen, window)
	}
	if sqLen != window {
		t.Fatalf("SQ history length = %d, want window %d", sqLen, window)
	}
}

// Redemption: after penalties stop, discounting lets the score recover.
func TestReputationRecovery(t *testing.T) {
	rt := newReputationTable(repCfg(), config.DefaultMemoryWindow)
	for i := 0; i < 10; i++ {
		rt.appendPR(4, prEntry{p: 1, x: 2}) // bad phase
	}
	low := rt.prScore(4)
	for i := 0; i < 30; i++ {
		rt.appendPR(4, prEntry{p: 1}) // clean phase
	}
	high := rt.prScore(4)
	if high <= low {
		t.Fatalf("PR score did not recover: before=%v after=%v", low, high)
	}
	if high < 1.9 {
		t.Fatalf("PR score after 30 clean rounds = %v, want ≈2", high)
	}
}

// SQ(n,a) stays isolated per family: a penalty recorded against a node's
// solution-quality history in one family must not move its SQ (or combined
// R) score in another, untouched family.
func TestReputationSolutionQualityIsolatedPerFamily(t *testing.T) {
	cfg := repCfg()
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)

	selection := string(config.ModeSelection)
	for i := 0; i < 10; i++ {
		rt.appendSQ(fam, 5, sqEntry{s: 0, x: 2}) // penalized solution quality on `verification`
	}

	if got := rt.sqScore(fam, 5); got != cfg.SQFloor {
		t.Errorf("penalized-family SQ score = %v, want floor %v", got, cfg.SQFloor)
	}
	if got := rt.sqScore(selection, 5); got != 1 {
		t.Errorf("untouched-family SQ score = %v, want newcomer-neutral 1", got)
	}

	// Earning in the second family must likewise not leak back to the first.
	for i := 0; i < 10; i++ {
		rt.appendSQ(selection, 5, sqEntry{s: repRewardSolution})
	}
	if got := rt.sqScore(selection, 5); got != cfg.SQCeiling {
		t.Errorf("SQ score after winning in second family = %v, want ceiling %v", got, cfg.SQCeiling)
	}
	if got := rt.sqScore(fam, 5); got != cfg.SQFloor {
		t.Errorf("second-family SQ leaked into first family: got %v, want floor %v (unchanged)", got, cfg.SQFloor)
	}
}

// PR(n) is deliberately GLOBAL: a node's participation history recorded while
// it was leading/voting under one application family moves its score in
// EVERY family, since PR reflects overall protocol reliability, not
// per-task-type behavior (paper §3: "The participation reliability score is
// maintained globally because participation and protocol reliability are
// common across all three protocols").
func TestReputationParticipationIsSharedAcrossFamilies(t *testing.T) {
	cfg := repCfg()
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)

	selection, ranking := string(config.ModeSelection), string(config.ModeRanking)
	for i := 0; i < 10; i++ {
		rt.appendPR(6, prEntry{p: 0, x: 2}) // provable misbehavior, family-agnostic
	}

	scoreA := rt.score(fam, 6)
	scoreB := rt.score(selection, 6)
	scoreC := rt.score(ranking, 6)
	if scoreA >= 2.0 || scoreB >= 2.0 || scoreC >= 2.0 {
		t.Fatalf("PR penalty did not depress every family's R: got %v %v %v, all want < newcomer 2.0", scoreA, scoreB, scoreC)
	}
	// Because SQ's newcomer default (1) is identical in every untouched
	// family, all three combined scores should be identical too — proof the
	// depression came entirely from the shared PR component.
	if math.Abs(scoreA-scoreB) > 1e-9 || math.Abs(scoreB-scoreC) > 1e-9 {
		t.Fatalf("PR-driven scores diverged across families: %v %v %v (should be equal)", scoreA, scoreB, scoreC)
	}
}

// The paper allows γ, λ ∈ (0,1]. At 1 the closed-form coefficient is 0/0 and
// its limit is the uniform average 1/T, so every round is weighted equally —
// checked on the PR series (shared normalizer, so the property is identical
// for SQ).
func TestReputationGammaOneIsUniformAverage(t *testing.T) {
	cfg := repCfg()
	cfg.Gamma, cfg.Delta = 1.0, 1.0
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)

	// Rounds scoring 1, 0, 1, 0 → uniform mean 0.5, so PR = 1 + 0.5, regardless of order.
	for i := 0; i < 4; i++ {
		rt.appendPR(9, prEntry{p: float64(i % 2)})
	}
	if got := rt.prScore(9); math.Abs(got-1.5) > 1e-12 {
		t.Fatalf("γ=1 PR score = %v, want 1 + uniform mean 0.5", got)
	}
	// Order-independence is the defining property of uniform weighting.
	rt2 := newReputationTable(cfg, config.DefaultMemoryWindow)
	for i := 3; i >= 0; i-- {
		rt2.appendPR(9, prEntry{p: float64(i % 2)})
	}
	if a, b := rt.prScore(9), rt2.prScore(9); math.Abs(a-b) > 1e-12 {
		t.Fatalf("γ=1 must be order-independent: %v vs %v", a, b)
	}
}

// RankingProtocol's proportional solution-quality reward (paper §4.3):
// unanimous-first-place takes the full pool, unanimous-last-place takes
// none, and a mixed set of rankings splits proportionally.
func TestDeriveRankingSolutionRewards(t *testing.T) {
	candidates := []*pb.Prepared{{NodeId: 1}, {NodeId: 2}, {NodeId: 3}}

	// Unanimous: 1 best, 2 middle, 3 worst, agreed by every ranking.
	rankings := []*pb.Ranked{
		{NodeId: 10, Order: []int32{1, 2, 3}},
		{NodeId: 11, Order: []int32{1, 2, 3}},
		{NodeId: 12, Order: []int32{1, 2, 3}},
	}
	got := deriveRankingSolutionRewards(rankings, candidates)
	// Unanimous best takes the full reward regardless of k (matches the
	// single-winner case) — the formula does not conserve a fixed pool
	// across candidates, see the doc comment on deriveRankingSolutionRewards.
	if math.Abs(got[1]-repRewardSolution) > 1e-9 {
		t.Errorf("unanimous first place: got %v, want %v", got[1], repRewardSolution)
	}
	if got[3] != 0 {
		t.Errorf("unanimous last place: got %v, want 0", got[3])
	}
	// Middle candidate: rankScore = (k-1)-1 = 1 per ranking, 3 rankings,
	// denom = |L|(k-1) = 3*2 = 6 → ρs(2) = 2 * (1*3)/6 = 1.0.
	if math.Abs(got[2]-1.0) > 1e-9 {
		t.Errorf("unanimous middle place: got %v, want 1.0", got[2])
	}

	// k=1: the sole candidate is vacuously best.
	solo := []*pb.Prepared{{NodeId: 42}}
	got = deriveRankingSolutionRewards([]*pb.Ranked{{NodeId: 10, Order: []int32{42}}}, solo)
	if math.Abs(got[42]-repRewardSolution) > 1e-9 {
		t.Errorf("k=1 case: got %v, want full reward %v", got[42], repRewardSolution)
	}
}
