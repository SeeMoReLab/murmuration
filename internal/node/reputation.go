package node

import (
	"math"
	"sync"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// This file implements the paper's reputation scoring (§3, Eq. 1-2).
//
// SYNCHRONIZED REWARDS (§3): rewards are not one node's private opinion but a
// deterministic function of certified protocol evidence — the accepted
// quorum Q_a, the finalized candidate set C, and the finalized ranking set L,
// all carried in the COMMIT — so every honest node recomputes the identical
// update (the deriveXxxRewards functions below are the only place those rules
// live). Every reward is justified by a
// signed vote/candidate/ranking, so inflating a score requires forging a
// signature.
//
// CERTIFIED EPOCHS (§3, §5.2): nothing here moves on a COMMIT. Rewards and
// penalties are derived from an instance's evidence when a checkpoint epoch
// certifies it (nextEpoch, checkpoint.go), and each certified epoch j appends
// ONE entry per series: the totals P^j, X^j_P (PR) and S^j_a, X^j_{S,a} (SQ)
// of every instance that epoch incorporated. So T in the formulas below is
// the number of certified epochs in the window, not rounds. Every replica
// that certifies the same epochs holds the same table.
//
// Penalties are only evidence-derived (proofs.go): proposer and replica
// equivocation and the ranking aggregation lie on PR, a wrong answer /
// wrong selection refused by f+1 on SQ.
//
// TWO INDEPENDENT COMPONENTS (§3, Eq. 1-2): a node's reputation for
// application family a is R(n,a) = PR(n) + SQ(n,a).
//
//   - PR(n) — participation reliability — is GLOBAL: one series per node,
//     shared across all three protocols, because an agent's promptness and
//     honesty track record isn't specific to one task type.
//   - SQ(n,a) — solution quality — is PER-FAMILY: a separate series per
//     (protocol, node), because an agent's answer quality may differ across
//     task categories (applicationFamily maps a mode to that family key a,
//     the three families being one-to-one with VerificationProtocol,
//     SelectionProtocol, and RankingProtocol).
//
// Both are 1 + a geometrically discounted sum over the last Window certified
// epochs, clamped to a configurable [floor, ceiling] (pr_floor/pr_ceiling,
// sq_floor/sq_ceiling; default [0.1, 3] each), with independent
// discount-factor pairs: PR uses (γ,δ), SQ uses (λ,μ). The +1 offset and the
// floor keep both components strictly positive however heavily a node is
// penalized. See config.ReputationConfig for the formulas.
//
// Only RankingProtocol ever consumes R(n,a) as a weight (used directly — the
// component clamps already bound it) — its ranking
// aggregation (aggregateRankings in ranking_consensus.go). The accept/commit
// quorum in all three protocols is a plain count of 2f+1 matching votes;
// reputation never decides whether a round commits, only (in RankingProtocol)
// which candidate wins.
//
// Reward schedule (paper §4.1-4.3): a solution-quality reward pool of s = 2
// per round, for whoever's answer was selected — in VerificationProtocol and
// SelectionProtocol the single winner takes it whole
// (deriveSingleWinnerSolutionReward); in RankingProtocol every candidate in C
// takes a share proportional to its aggregate (unweighted) rank score
// (deriveRankingSolutionRewards). A participation reward p = 1 for each phase
// a node's signed message makes the finalized set: the accept/ranked-vote
// quorum in all three protocols, PLUS the candidate-collection phase in
// SelectionProtocol and RankingProtocol — so a node present in both phases of
// those two protocols earns 2p total (paper §4.2/§4.3).
//
// Note what the participation rule does *not* need: a latency term.
// Promptness is rewarded structurally, since a straggler is simply absent
// from the finalized set. That keeps every reward a pure function of
// evidence every replica can reproduce (a latency measurement is visible only
// to the proposer).
//
// Penalty schedule (§2): only *provable dishonesty*, derived from signed
// evidence (proofs.go) — on the PR track (X_P) or the SQ track (X_S) as the
// offense dictates. Slowness, unavailability, and honest disagreement are
// never penalized; such a node is simply absent from the finalized set,
// earns nothing that epoch, and decays on its own.
//
// These are units: what the evidence, the row scores and an epoch's totals
// count. PR and SQ weigh them by reputation.participation_value,
// solution_value, protocol_penalty_value (PR) and solution_penalty_value
// (SQ) (prScoreLocked, sqScoreLocked).
const (
	repRewardParticipate = 1.0 // member of a finalized set (Q_a, C, or L)
	repRewardSolution    = 2.0 // total solution-quality reward pool for a round
	repPenaltyViolation  = 1.0 // X: one provable offense, on its track (PR or SQ)
)

// mergeRewards sums multiple per-node reward maps into one — used when a
// node's total participation reward for a round comes from more than one
// finalized set (e.g. its candidate AND its accept/ranked vote).
func mergeRewards(maps ...map[int32]float64) map[int32]float64 {
	out := make(map[int32]float64) // node id → summed reward across all input maps
	for _, m := range maps {
		for id, v := range m {
			out[id] += v
		}
	}
	return out
}

// deriveRoundRewards computes this round's participation and solution-quality
// reward maps from its finalized evidence. Pure (given the same evidence,
// proposer and every replica compute byte-identical maps), and the single place
// that decides which solution-reward rule applies per protocol: RankingProtocol
// uses the proportional per-candidate formula (paper §4.3); Verification/
// SelectionProtocol use the flat single-winner reward (§4.1/§4.2). winnerID ==
// noWinner (a failed round) is handled by the caller, which discards the
// returned solution-reward map rather than passing it through.
//
// RankingProtocol never earns a participation credit from `accepted` — it has
// no Accept/Accepted round at all (paper §4.3 caps it at exactly two
// participation rounds, candidate + ranking = 2ρp total). Passing `accepted:nil`
// alone would NOT be enough to enforce that: deriveParticipationRewards
// unconditionally grants the proposer a reward just for being proposer, regardless
// of accepted's contents, so a 3rd credit would silently reappear if that call
// weren't skipped outright for this mode.
func deriveRoundRewards(
	proposerID int32, mode config.ConsensusMode, winnerID int32,
	accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked,
) (participation, solution map[int32]float64) {
	if mode == config.ModeRanking {
		participation = mergeRewards(
			deriveCandidateParticipationRewards(candidates),
			deriveRankingParticipationRewards(rankings),
		)
		return participation, deriveRankingSolutionRewards(rankings, candidates)
	}
	participation = mergeRewards(
		deriveParticipationRewards(proposerID, accepted),
		deriveCandidateParticipationRewards(candidates),
	)
	return participation, deriveSingleWinnerSolutionReward(winnerID)
}

// deriveParticipationRewards grants ρp to the proposer (which always accepts
// its own proposal) and to every node whose ACCEPTED is in the finalized
// quorum Q'_a. Pure, so proposer and replicas compute byte-identical updates
// from one COMMIT.
func deriveParticipationRewards(proposerID int32, accepted []*pb.Accepted) map[int32]float64 {
	out := make(map[int32]float64, len(accepted)+1) // node id → participation reward for this accept round
	out[proposerID] = repRewardParticipate
	for _, a := range accepted {
		out[a.NodeId] = repRewardParticipate
	}
	return out
}

// deriveCandidateParticipationRewards grants ρp to every node whose signed
// candidate is present in the finalized set C (paper §4.2/§4.3's first
// participation round). Pass nil/empty for VerificationProtocol, which has
// no candidate-collection phase.
func deriveCandidateParticipationRewards(candidates []*pb.Prepared) map[int32]float64 {
	out := make(map[int32]float64, len(candidates)) // node id → participation reward for candidate collection
	for _, c := range candidates {
		out[c.NodeId] = repRewardParticipate
	}
	return out
}

// deriveRankingParticipationRewards grants ρp to every node whose signed
// ranking is present in the finalized set L (paper §4.3's second
// participation round). RankingProtocol only.
func deriveRankingParticipationRewards(rankings []*pb.Ranked) map[int32]float64 {
	out := make(map[int32]float64, len(rankings)) // node id → participation reward for ranking collection
	for _, r := range rankings {
		out[r.NodeId] = repRewardParticipate
	}
	return out
}

// deriveSingleWinnerSolutionReward is the VerificationProtocol/
// SelectionProtocol solution-quality reward (paper §4.1/§4.2): the single
// selected solution's author takes the full reward. winnerID == noWinner
// (a failed round, or RankingProtocol which never calls this) yields no
// reward for anyone.
func deriveSingleWinnerSolutionReward(winnerID int32) map[int32]float64 {
	out := make(map[int32]float64, 1) // at most one entry: the winner's node id → the full solution reward
	if winnerID != noWinner {
		out[winnerID] = repRewardSolution
	}
	return out
}

// deriveRankingSolutionRewards is RankingProtocol's proportional
// solution-quality reward (paper §4.3):
//
//	ρs(i) = 2/(|L|·(k−1)) · Σ_{r∈L} rankScore_r(i),  rankScore_r(i) = (k−1) − position_r(i)
//
// Every candidate in the finalized set earns a reward proportional to how
// well the finalized rankings placed it — deliberately UNweighted by
// reputation, so a node's existing standing cannot compound through the
// reward channel itself and disproportionately grow its own influence (the
// paper's anti-centralization concern, §4.3). This is distinct from the
// aggregation in aggregateRankings, which IS reputation-weighted and decides
// the winning answer, not the reward split.
//
// Note this formula does NOT conserve a fixed total across candidates (it is
// not "2 split k ways"): the candidate ranked best by every ranking earns
// exactly the full repRewardSolution regardless of k, but every other
// candidate earns its own proportional share on top of that independently,
// so the sum across all candidates can exceed repRewardSolution whenever
// more than one candidate has positive average rank score (only a
// unanimously-last candidate contributes zero). This matches the paper's Eq.
// as written (§4.3) — it rewards every candidate for the quality it
// demonstrated, not a zero-sum split of one prize.
//
// A single-candidate round (k=1) has nothing to compare against, so that
// candidate is treated as vacuously best and takes the full reward — the
// same value a unanimous first-place candidate gets when k>1, keeping the
// degenerate case continuous with the general one rather than a special zero.
func deriveRankingSolutionRewards(rankings []*pb.Ranked, candidates []*pb.Prepared) map[int32]float64 {
	k := len(candidates)              // size of the candidate set, the paper's k
	out := make(map[int32]float64, k) // candidate node id → its proportional solution reward
	if k == 0 {
		return out
	}
	if k == 1 {
		out[candidates[0].NodeId] = repRewardSolution
		return out
	}
	if len(rankings) == 0 {
		return out
	}
	sumRankScore := make(map[int32]int, k) // candidate node id → summed rank score across all rankings
	for _, r := range rankings {
		for pos, nid := range r.Order {
			sumRankScore[nid] += (k - 1) - pos
		}
	}
	denom := float64(len(rankings) * (k - 1)) // normalizing denominator: |L| · (k−1)
	for _, c := range candidates {
		out[c.NodeId] = repRewardSolution * float64(sumRankScore[c.NodeId]) / denom
	}
	return out
}

// prEntry is one certified epoch's global participation totals for one node:
// p = P^j, the participation rewards of every instance the epoch
// incorporated; x = X^j_P, its PR penalties.
type prEntry struct {
	p, x float64 // p: participation reward earned in the epoch; x: PR penalty incurred in it
}

// sqEntry is one certified epoch's per-family solution-quality totals for one
// node: s = S^j_a, x = X^j_{S,a}.
type sqEntry struct {
	s, x float64 // s: solution-quality reward earned in the epoch; x: SQ penalty incurred in it
}

// repKey identifies one solution-quality series: the (application family,
// node) pair indexed by SQ(n,a) in the paper's Equation 2.
type repKey struct {
	family string // the consensus mode this series belongs to (== applicationFamily(mode))
	node   int32  // the node this series tracks
}

// applicationFamily maps a consensus mode to the paper's family identifier
// `a`. The three families are one-to-one with the three protocols. Keeping it
// as an indirection leaves room to key reputation more finely later (per
// benchmark suite, say) without touching a call site.
func applicationFamily(mode config.ConsensusMode) string {
	return string(mode)
}

// reputationTable is the certified reputation history: prHist is GLOBAL (one
// series per node, shared across families), sqHist is PER-FAMILY. Each
// hist[key] is a FIFO window of the last window (memory.window) certified epochs. It is
// mutated only when an epoch becomes stable (epoch.go), so it always matches
// the GS of this node's stable epoch state.
type reputationTable struct {
	mu     sync.Mutex              // guards prHist and sqHist below
	cfg    config.ReputationConfig // discount factors and weight bounds
	window int                     // T = memory.window: certified epochs kept per series
	prHist map[int32][]prEntry     // node id → its global participation history, oldest first
	sqHist map[repKey][]sqEntry    // (family, node) → its per-family solution-quality history, oldest first
}

// newReputationTable constructs an empty table for the given reputation
// config, keeping the last window certified epochs per series.
func newReputationTable(cfg config.ReputationConfig, window int) *reputationTable {
	return &reputationTable{
		cfg:    cfg,
		window: window,
		prHist: make(map[int32][]prEntry),
		sqHist: make(map[repKey][]sqEntry),
	}
}

// appendPR records one certified epoch's global participation totals for
// nodeID, evicting beyond the window.
func (rt *reputationTable) appendPR(nodeID int32, e prEntry) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	h := append(rt.prHist[nodeID], e) // this node's history with the new entry appended
	if len(h) > rt.window {
		h = h[len(h)-rt.window:] // drop everything older than the configured window
	}
	rt.prHist[nodeID] = h
}

// appendSQ records one certified epoch's per-family solution-quality totals
// for (family, nodeID), evicting beyond the window.
func (rt *reputationTable) appendSQ(family string, nodeID int32, e sqEntry) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	k := repKey{family: family, node: nodeID} // the series this entry belongs to
	h := append(rt.sqHist[k], e)              // that series' history with the new entry appended
	if len(h) > rt.window {
		h = h[len(h)-rt.window:] // drop everything older than the configured window
	}
	rt.sqHist[k] = h
}

// prScore computes
// PR(n) = clamp(1 + (1−γ)/(1−γ^T)·Σ γ^(T−t)·p_t − (1−δ)/(1−δ^T)·Σ δ^(T−t)·x_t, PRFloor, PRCeiling)
// — the reward and penalty sums each normalized by their own factor (Eq. 1).
//
// No history → an empty sum, so 1 (clamped): a brand-new node sits at the
// neutral midpoint until its own record says otherwise.
func (rt *reputationTable) prScore(nodeID int32) float64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.prScoreLocked(nodeID)
}

// prScoreLocked is prScore's body, assuming rt.mu is already held.
func (rt *reputationTable) prScoreLocked(nodeID int32) float64 {
	h := rt.prHist[nodeID] // this node's participation history, oldest first
	T := len(h)            // number of certified epochs in the window
	if T == 0 {
		return clampScore(1, rt.cfg.PRFloor, rt.cfg.PRCeiling)
	}
	gamma, delta := rt.cfg.Gamma, rt.cfg.Delta // reward and penalty discount factors
	var rewards, penalties float64             // the two discounted sums, normalized separately (Eq. 1)
	for t, e := range h {                      // t = 0 is oldest; exponent T−t in the paper is T−1−t here
		age := float64(T - 1 - t)                      // epochs elapsed since this entry, 0 = most recent
		rewards += float64(math.Pow(gamma, age) * e.p) // explicit conversions: no fused multiply-add, same bits on every arch
		penalties += float64(math.Pow(delta, age) * e.x)
	}
	pv, xv := rt.cfg.ParticipationValue/repRewardParticipate, rt.cfg.ProtocolPenaltyValue/repPenaltyViolation // what one unit of each sum is worth (p, X_P)
	return clampScore(1+float64(float64(normalizer(gamma, T)*rewards)*pv)-float64(float64(normalizer(delta, T)*penalties)*xv), rt.cfg.PRFloor, rt.cfg.PRCeiling)
}

// sqScore computes
// SQ(n,a) = clamp(1 + (1−λ)/(1−λ^T)·Σ λ^(T−t)·s_t − (1−μ)/(1−μ^T)·Σ μ^(T−t)·x_t, SQFloor, SQCeiling)
// — normalized per sum, as PR (Eq. 2).
//
// No history → an empty sum, so 1 (clamped), same as prScore: combined
// newcomer R = 2, matching the epoch-state genesis (PR = SQ = 1).
func (rt *reputationTable) sqScore(family string, nodeID int32) float64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.sqScoreLocked(repKey{family: family, node: nodeID})
}

// sqScoreLocked is sqScore's body, assuming rt.mu is already held.
func (rt *reputationTable) sqScoreLocked(k repKey) float64 {
	h := rt.sqHist[k] // this series' solution-quality history, oldest first
	T := len(h)       // number of certified epochs in the window
	if T == 0 {
		return clampScore(1, rt.cfg.SQFloor, rt.cfg.SQCeiling)
	}
	lambda, mu := rt.cfg.Lambda, rt.cfg.Mu // reward and penalty discount factors
	var rewards, penalties float64         // the two discounted sums, normalized separately (Eq. 2)
	for t, e := range h {
		age := float64(T - 1 - t)                       // epochs elapsed since this entry, 0 = most recent
		rewards += float64(math.Pow(lambda, age) * e.s) // explicit conversions: no fused multiply-add, same bits on every arch
		penalties += float64(math.Pow(mu, age) * e.x)
	}
	sv, xv := rt.cfg.SolutionValue/repRewardSolution, rt.cfg.SolutionPenaltyValue/repPenaltyViolation // what one unit of each sum is worth (s per pool, X_S)
	return clampScore(1+float64(float64(normalizer(lambda, T)*rewards)*sv)-float64(float64(normalizer(mu, T)*penalties)*xv), rt.cfg.SQFloor, rt.cfg.SQCeiling)
}

// normalizer is the leading coefficient (1−g)/(1−g^T) for discount factor g,
// making the geometric weights sum to one. g = 1 is allowed but makes the
// closed form 0/0, so that endpoint uses its limit, the uniform average 1/T.
// Applied separately to each discounted sum — rewards with γ/λ, penalties
// with δ/μ — as Eq. 1–2 do.
func normalizer(g float64, T int) float64 {
	if g >= 1 {
		return 1 / float64(T)
	}
	return (1 - g) / (1 - math.Pow(g, float64(T)))
}

// score computes R(n,a) = PR(n) + SQ(n,a) (paper §3, Eq. 1-2).
func (rt *reputationTable) score(family string, nodeID int32) float64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.scoreLocked(family, nodeID)
}

// scoreLocked is score's body, assuming rt.mu is already held.
func (rt *reputationTable) scoreLocked(family string, nodeID int32) float64 {
	return rt.prScoreLocked(nodeID) + rt.sqScoreLocked(repKey{family: family, node: nodeID})
}

// weight is a node's ranking weight: R(n,a) itself. No second clamp is needed
// — PR and SQ are each already bounded, which is the paper's
// anti-centralization bound (§3: "System must therefore bound the influence
// any one agent can accumulate"), so R ∈ [PRFloor+SQFloor, PRCeiling+SQCeiling].
// Only RankingProtocol's ranking aggregation ever consumes this weight.
func (rt *reputationTable) weight(family string, nodeID int32) float64 {
	return rt.score(family, nodeID)
}

// clampScore bounds a PR or SQ component to [floor, cap], the paper's
// anti-centralization guard.
func clampScore(score, floor, cap float64) float64 {
	if score < floor {
		return floor
	}
	if score > cap {
		return cap
	}
	return score
}

// clone returns an independent copy of the table — what a replica evaluates a
// proposed epoch against (condition (vii)) without touching its stable state.
func (rt *reputationTable) clone() *reputationTable {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := newReputationTable(rt.cfg, rt.window)
	for id, h := range rt.prHist {
		out.prHist[id] = append([]prEntry(nil), h...)
	}
	for k, h := range rt.sqHist {
		out.sqHist[k] = append([]sqEntry(nil), h...)
	}
	return out
}

// replaceWith makes rt hold exactly other's series — how a stable epoch's
// tentative table becomes this node's own.
func (rt *reputationTable) replaceWith(other *reputationTable) {
	c := other.clone()
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.prHist, rt.sqHist = c.prHist, c.sqHist
}
