package node

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"sort"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"

	"google.golang.org/protobuf/proto"
)

// runRankingConsensus orchestrates RankingProtocol (paper §4.3): the
// non-deterministic-solution, non-deterministic-judgment three-phase
// protocol.
//
// Phase 1 — GENERATE: same as SelectionProtocol. Proposer fans out
// PrepareRequest, collects 2f signed candidate answers (own answer makes
// 2f+1 total), generating its own answer in parallel with the fan-out.
//
// Phase 2 — RANK: proposer broadcasts the candidate set; each peer (and the
// proposer itself) ranks the candidates — via the node's optional LLM judge
// (Regime C) or the pure validator — and signs the ordering. Proposer collects
// 2f+1 signed rankings, computing its own in parallel with the fan-out.
//
// Phase 3 — FINALIZE: proposer aggregates rankings by reputation-weighted
// sum-of-positions (paper §4.3 Eq.: Score(i) = Σ_r∈L R(r,a)·rankScore_r(i);
// lowest weighted position-sum wins here, the equivalent formulation — see
// aggregateRankings; tie → lowest candidate node_id) and replies directly.
// Unlike VerificationProtocol/SelectionProtocol, RankingProtocol has no
// Accept/Accepted round at all (paper §4.3): the finalized ranking set L
// itself — ≥quorum valid signed RankedResponses, already signature-filtered
// in rankingPhase2 — IS the quorum certificate. The proposer's defense against
// announcing the wrong winner is entirely client-side (CheckRankingSelection
// in replyproof.go re-runs the same deterministic aggregation), not a peer
// vote — see finalizeRankingRound.
func (n *Node) runRankingConsensus(
	ctx context.Context,
	req *pb.ClientRequest,
	seqNum int64,
	attempt int32,
	proof []*pb.Reject,
	es *pb.EpochState,
) (*pb.ClientResponse, error) {

	nodeLog.Printf("[node %d] RANKING: starting Phase 1 (collect candidates) for req %s", n.id, RequestKey(req))

	// ── Phase 1: collect candidate answers ────────────────────────────────────

	candidates, prepare, fail := n.rankingPhase1(ctx, req, seqNum, attempt, proof, es) // finalized candidate set and Phase 1's timing, or a failure response
	phases := []PhaseTiming{prepare}                                                   // the round's phases so far, for telemetry
	if fail != nil {
		n.storeFailedRound(req, "", phases)
		return fail, nil
	}

	nodeLog.Printf("[node %d] RANKING Phase 1 complete: %d candidates for req %s (%dms)",
		n.id, len(candidates), RequestKey(req), prepare.WallMs)

	// ── Phase 2: collect signed rankings ──────────────────────────────────────

	rankings, rank, fail := n.rankingPhase2(ctx, req, seqNum, attempt, es, candidates) // finalized ranking set and Phase 2's timing (any LLM-judge calls included), or a failure response
	phases = append(phases, rank)
	if fail != nil {
		n.storeFailedRound(req, "", phases)
		return fail, nil
	}

	// Phase 2 is where an installed LLM judge spends a second inference per node.
	nodeLog.Printf("[node %d] RANKING Phase 2 complete: %d rankings for req %s (%dms)",
		n.id, len(rankings), RequestKey(req), rank.WallMs)
	aggStart := time.Now() // start of Phase 3, for telemetry

	// Withholding attack (4.c): a byzantine proposer leaves peer rankings out
	// of L, down to 2f+1, so the aggregation picks another winner — its own
	// candidate if it can. Every ranking left is genuine and P_agg is the
	// certified weights of the rankers left, so no check catches it.
	if n.byzAttack(req, config.ModeRanking, true, attempt) == AttackWithhold {
		kept := byzWithholdRankings(rankings, candidates, pAggWeights(pAggFor(rankings, es)), n.cfg.Consensus.Quorum, n.id)
		if len(kept) < len(rankings) {
			nodeLog.Printf("[node %d] BYZANTINE: withholding %d rankings for req %s", n.id, len(rankings)-len(kept), RequestKey(req))
			rankings = kept
		}
	}

	// ── Phase 3: aggregate and finalize ────────────────────────────────────────

	// The aggregation weights are read from the ES this instance is bound to
	// — the one every ranking in L signs (paper §3.6: R^e_{r,a} "in the epoch
	// state ES to which the instance is bound"). They travel in the REPLY and
	// COMMIT as P_agg, which the client and every replica check against that
	// ES (checkPAgg), so the proposer cannot shade them.
	pAgg := pAggFor(rankings, es) // P_agg: R^e_{r,ranking} of every ranker in L

	// Wrong ranking weights (protocol attack): a byzantine proposer misstates
	// P_agg and aggregates with it, so its REPLY and COMMIT agree with the
	// lie. The client's checkPAgg refuses the REPLY; every replica refuses the
	// COMMIT (WRONG_AGGREGATION), and the certifying epoch penalizes it.
	if n.byzAttack(req, config.ModeRanking, true, attempt) == AttackWrongWeights {
		rep := n.cfg.Reputation // R's bounds: [pr_floor+sq_floor, pr_ceiling+sq_ceiling]
		pAgg = byzShadeWeights(pAgg, n.id, rep.PRFloor+rep.SQFloor, rep.PRCeiling+rep.SQCeiling)
		nodeLog.Printf("[node %d] BYZANTINE: wrong ranking weights for req %s", n.id, RequestKey(req))
	}
	rankerWeights := pAggWeights(pAgg) // the same, as aggregateRankings takes it

	winnerNodeID, err := aggregateRankings(rankings, candidates, rankerWeights) // the honestly-computed winner, before any byzantine override
	if err != nil {
		n.storeFailedRound(req, "", append(phases, localPhase(PhaseAggregate, aggStart, -1)))
		return &pb.ClientResponse{
			Success: false,
			Error:   fmt.Sprintf("ranking: aggregation failed: %v", err),
		}, nil
	}

	// Aggregation attack (4.c): a byzantine proposer announces a winner other
	// than the one an honest weighted aggregation yields. With no peer vote
	// round left, only the client's own re-aggregation (CheckRankingSelection)
	// catches this now — intended, matching the paper's §5 "ranking
	// transparency" model, not a regression.
	if byz := n.proposerByzantine(attempt); byz != nil && byz.Behavior == ByzantineAggregation ||
		n.byzAttack(req, config.ModeRanking, true, attempt) == AttackWrongAggregation {
		winnerNodeID = byzPickNonWinner(candidates, winnerNodeID)
		nodeLog.Printf("[node %d] BYZANTINE: aggregation attack — announcing non-winner node %d", n.id, winnerNodeID)
	}

	winnerAnswer := candidateAnswerByNodeID(candidates, winnerNodeID) // the answer text this proposer announces as the winner
	nodeLog.Printf("[node %d] RANKING: winner node=%d for req %s: %q",
		n.id, winnerNodeID, RequestKey(req), truncate(winnerAnswer, 80))

	// Byzantine proposer: corrupt the announced winner. Same as above, only the
	// client-side audit catches this now.
	if byz := n.proposerByzantine(attempt); byz != nil && byz.Behavior == ByzantineWrongAnswer {
		nodeLog.Printf("[node %d] BYZANTINE: corrupting ranking winner", n.id)
		if lie, err := n.wrongAnswer(ctx, req); err == nil { // its LLM's wrong answer, no candidate of C
			winnerAnswer = lie
		}
	}

	resp := n.finalizeRankingRound(req, seqNum, attempt, es, candidates, rankings, pAgg,
		winnerAnswer, append(phases, localPhase(PhaseAggregate, aggStart, -1)))
	return resp, nil
}

// finalizeRankingRound is RankingProtocol's Phase 3 conclusion: no
// Accept/Accepted round, no runConsensus. Success is gated purely on
// len(rankings) >= quorum — the paper's quorum certificate for Protocol 3 —
// and on success it replies with ⟨…, s*, C, L, P_agg⟩ and broadcasts
// ⟨COMMIT, p, n, e, d_m, d_s, C, L, P_agg⟩ with d_s = D(s*): every replica
// re-runs the aggregation from C, L and P_agg and refuses — and the epoch
// penalizes — a COMMIT whose d_s is not the winner's answer (checkCommitOutcome).
// Ranking rewards every candidate by its rank score. A failed round earns
// nothing, as in runConsensus.
func (n *Node) finalizeRankingRound(
	req *pb.ClientRequest, seqNum int64, attempt int32, es *pb.EpochState,
	candidates []*pb.Prepared, rankings []*pb.Ranked, pAgg []*pb.NodeWeight,
	winnerAnswer string,
	phases []PhaseTiming,
) *pb.ClientResponse {
	quorum := n.cfg.Consensus.Quorum
	weights := pAggWeights(pAgg) // for telemetry

	if len(rankings) < quorum {
		resp := &pb.ClientResponse{
			Success: false,
			Error:   fmt.Sprintf("ranking: only %d rankings (need %d)", len(rankings), quorum),
		}
		n.storeRound(n.buildRankingRoundTelemetry(req, "", false, candidates, rankings, weights, phases))
		return resp
	}

	resp := &pb.ClientResponse{
		Answer:     winnerAnswer,
		Success:    true,
		Candidates: candidates,
		Rankings:   rankings,
		PAgg:       pAgg,
	}

	valid := n.broadcastCommit(commitInputs{
		seqNum:     seqNum,
		attempt:    attempt,
		mode:       config.ModeRanking,
		epoch:      es.GetEpoch(),
		clientReq:  req,
		solHash:    crypto.HashFields([]byte(winnerAnswer)), // d_s of the announced s*, the same answer the REPLY carries
		candidates: candidates,
		rankings:   rankings,
		pAgg:       pAgg,
	})
	if !valid {
		n.noteInvalidCommit(RequestKey(req)) // a lying COMMIT committed nothing: the relay chain's next visit here retries
	}

	n.storeRound(n.buildRankingRoundTelemetry(req, winnerAnswer, true, candidates, rankings, weights, phases))
	return resp
}

// rankingPhase1 fans out PrepareRequest to peers and collects 2f peer
// candidates plus the proposer's own, which it generates in parallel with the
// fan-out, and the phase's timing. With 2f+1 peer candidates in, its own answer
// gets the grace like any late peer: one still running when the grace expires
// is left out of C. Returns (nil, timing, failureResponse)
// on timeout.
func (n *Node) rankingPhase1(
	ctx context.Context,
	req *pb.ClientRequest,
	seqNum int64,
	attempt int32,
	proof []*pb.Reject,
	es *pb.EpochState,
) ([]*pb.Prepared, PhaseTiming, *pb.ClientResponse) {

	start := time.Now()                                                                       // start of Phase 1, for telemetry
	genReq := n.signPrepareAt(config.ModeRanking, req, seqNum, attempt, es.GetEpoch(), proof) // the RPC every peer receives, asking for its own answer; proof: the previous attempt's COMMIT REJECTs
	n.beginInstance(seqNum, nil, genReq, config.ModeRanking)

	// The PREPARE is signed; start this proposer's own answer and fan out
	// without waiting for it (cancelled if the phase fails first).
	genCtx, cancelGen := context.WithCancel(ctx)
	defer cancelGen()
	ownGen, ownClaim := n.startOwnCandidate(genCtx, req, attempt) // own answer; ownClaim: its pooled call, nil if Byzantine
	if ownClaim != nil {
		defer ownClaim.release() // unused (left out of C, or the round failed): kept for the next attempt
	}

	minPeerCandidates := 2 * n.cfg.Consensus.MaxFaults                                   // 2f peer candidates required (+ proposer's own = 2f+1)
	candidateGrace := time.Duration(n.cfg.Consensus.CandidateGraceMs) * time.Millisecond // t_gp: grace window for stragglers past the floor
	ref := roundRef{protocol: config.ModeRanking, proposerID: n.id, seqNum: seqNum, attempt: attempt, dm: genReq.RequestDigest, epoch: es.GetEpoch()}
	// peer answers as wire Candidates, invalid ones dropped as they arrive
	// A proposer about to equivocate needs its own candidate (byzEquivocalRank
	// alters it), so it always waits for it.
	ownOptional := n.cfg.Consensus.Quorum // peer candidates with which the own answer is no longer waited for
	if n.byzAttack(req, config.ModeRanking, true, attempt) == AttackEquivocate {
		ownOptional = 0
	}
	peerCandidates, totalPeers, ct := collectFromPeers(ctx, n, "RANKING Phase 1", req, config.ModeRanking, attempt, minPeerCandidates, candidateGrace, ownGen, ownOptional,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Prepared, error) {
			resp, err := pc.Prepare(ctx, genReq)
			if err != nil {
				return nil, err
			}
			return n.validCandidate(resp, ref)
		})
	if len(peerCandidates) < minPeerCandidates {
		return nil, n.phaseFromCollect(PhasePrepare, start, ct, time.Time{}), &pb.ClientResponse{
			Success: false,
			Error: fmt.Sprintf("ranking: Phase 1 below floor (collected %d/%d valid peer candidates, need ≥%d)",
				len(peerCandidates), totalPeers, minPeerCandidates),
		}
	}

	// With 2f+1 peer candidates in, C is complete without the proposer's own
	// answer: one still running is left out (cancelled on return).
	need := n.cfg.Consensus.Quorum // peer candidates that make C without the own answer
	if ownOptional == 0 {
		need = len(peerCandidates) + 1 // always wait for it
	}
	proposerAnswer, err, ownDoneAt, ownIn := ownIfIn(ownGen, len(peerCandidates), need) // this proposer's own candidate answer, if in
	timing := n.phaseFromCollect(PhasePrepare, start, ct, ownDoneAt)                    // the phase's critical path
	if err != nil {
		timing.ownFailed()
		return nil, timing, &pb.ClientResponse{Success: false, Error: err.Error()}
	}

	candidates := make([]*pb.Prepared, 0, len(peerCandidates)+1) // proposer's own candidate, if in, + every peer's
	if ownIn {
		if ownClaim != nil {
			ownClaim.use(n.id) // in C: no later attempt gets it
		}
		candidates = append(candidates, n.ownCandidate(ref, proposerAnswer))
	} else {
		nodeLog.Printf("[node %d] RANKING Phase 1: %d peer candidates, own answer left out for req %s", n.id, len(peerCandidates), RequestKey(req))
	}
	candidates = append(candidates, peerCandidates...)
	// Sort candidates by node_id for a deterministic order — this is the
	// canonical order both the proposer and validators rank against.
	sortCandidatesByNodeID(candidates)
	return candidates, timing, nil
}

// rankingPhase2 broadcasts the candidate set, collects 2f peer rankings,
// and adds the proposer's own ranking, which it computes in parallel with the
// fan-out, and the phase's timing. With 2f+1 peer rankings in, its own ranking
// gets the grace like any late peer: one still running when the grace expires
// is left out of L. Returns (nil, timing, failureResponse)
// on timeout.
func (n *Node) rankingPhase2(
	ctx context.Context,
	req *pb.ClientRequest,
	seqNum int64,
	attempt int32,
	es *pb.EpochState,
	candidates []*pb.Prepared,
) ([]*pb.Ranked, PhaseTiming, *pb.ClientResponse) {

	start := time.Now()         // start of Phase 2, for telemetry
	rankReq := &pb.RankRequest{ // the RPC every peer receives, asking it to rank the candidate set
		MsgType:       MsgType(KindRank, config.ModeRanking),
		ProposerId:    n.id,
		SeqNum:        seqNum,
		Attempt:       attempt,
		RequestDigest: ClientRequestDigest(req),
		Candidates:    candidates,
		Es:            es, // no m: the paper's RANK is ⟨⟨RANK, …⟩σp, C⟩ — m came with the PREPARE
	}
	rankReq.ProposerSig = crypto.Sign(n.privKey, rankSignedPayload(rankReq))
	n.recordRank(rankReq, req) // kept in this proposer's own history, like every message it signs

	// Equivocation (protocol attack): one victim peer gets a second RANK for
	// the same (p, n), over C with this proposer's own candidate's sentences
	// swapped. Its RANKED signs D(C'), so validRanking drops it; each peer
	// sees one RANK, and the two only meet in the evidence history (proofs.go).
	var equivRank *pb.RankRequest // the conflicting RANK; nil in an honest round
	if n.byzAttack(req, config.ModeRanking, true, attempt) == AttackEquivocate {
		equivRank = n.byzEquivocalRank(rankReq)
	}

	minPeerRankings := 2 * n.cfg.Consensus.MaxFaults                                 // 2f peer rankings required (+ proposer's own = 2f+1)
	rankingGrace := time.Duration(n.cfg.Consensus.RankingGraceMs) * time.Millisecond // t_gr: grace window for stragglers past the floor
	// RankingProtocol has no Accept/Accepted round downstream to catch a
	// forged signature (the removed vote round used to do this implicitly),
	// so the proposer must filter bad signatures at collection time — the
	// authentication attack's (4.d) defense for ranking mode.
	ref := roundRef{protocol: config.ModeRanking, proposerID: n.id, seqNum: seqNum, attempt: attempt, dm: rankReq.RequestDigest, epoch: es.GetEpoch()}
	setHash := candidateSetHash(candidates) // D(C): the digest every ranking must be signed over

	// The RANK is signed; start this proposer's own ranking — an LLM-judge
	// call when one is installed (Regime C), else the pure validator — and fan
	// out without waiting for it (cancelled if the phase fails first).
	rankCtx, cancelRank := context.WithCancel(ctx)
	defer cancelRank()
	ownRank := runInBackground(func() (*pb.Ranked, error) {
		order := n.rankCandidates(rankCtx, req, n.id, candidates) // this proposer's own ordering of the candidate set
		nodeLog.Printf("[node %d] ranked candidates for req %s: order=%v (own, as proposer)", n.id, RequestKey(req), order)
		own := rankingFor(ref, setHash, es, n.id, order)
		own.Signature = crypto.Sign(n.privKey, rankingPayload(own))
		return own, nil
	})

	oddPeers := make(map[pb.PBFTNodeClient]bool) // the peer an equivocal RANK goes to
	if equivRank != nil {
		if pc, ok := n.peers[n.equivocationVictim()]; ok {
			oddPeers[pc] = true // the one victim
		}
	}
	peerRankings, totalPeers, ct := collectFromPeers(ctx, n, "RANKING Phase 2", req, config.ModeRanking, attempt, minPeerRankings, rankingGrace, ownRank, n.cfg.Consensus.Quorum,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Ranked, error) {
			msg := rankReq // the RANK this peer receives
			if oddPeers[pc] {
				msg = equivRank
			}
			resp, err := pc.Rank(ctx, msg)
			if err != nil {
				return nil, err
			}
			return n.validRanking(resp, ref, setHash, es)
		})

	if len(peerRankings) < minPeerRankings {
		return nil, n.phaseFromCollect(PhaseRank, start, ct, time.Time{}), &pb.ClientResponse{
			Success: false,
			Error: fmt.Sprintf("ranking: Phase 2 below floor (collected %d/%d valid peer rankings, need ≥%d)",
				len(peerRankings), totalPeers, minPeerRankings),
		}
	}

	// With 2f+1 peer rankings in, L is complete without the proposer's own: a
	// ranking still running is left out (cancelled on return) rather than
	// waited for. Otherwise the phase needs it for the quorum.
	rankings := make([]*pb.Ranked, 0, len(peerRankings)+1) // proposer's own ranking, if in, + every peer's
	var ownDoneAt time.Time                                // when the own ranking finished; zero if left out
	select {
	case <-ownRank.done:
	default:
		if len(peerRankings) < n.cfg.Consensus.Quorum {
			<-ownRank.done // needed for the quorum
		}
	}
	select {
	case <-ownRank.done:
		own, _ := ownRank.wait() // this proposer's own signed ranking; rankCandidates never fails (it falls back to the validator)
		rankings = append(rankings, own)
		ownDoneAt = ownRank.doneAt
	default:
		nodeLog.Printf("[node %d] RANKING Phase 2: %d peer rankings, own ranking left out for req %s", n.id, len(peerRankings), RequestKey(req))
	}
	timing := n.phaseFromCollect(PhaseRank, start, ct, ownDoneAt) // the phase's critical path
	rankings = append(rankings, peerRankings...)
	sortRankingsByNodeID(rankings) // L in canonical node_id order, the order D(L) and P_agg are taken in
	return rankings, timing, nil
}

// validRanking checks one RANKED reply — a self-contained Ranked, every
// signed field on the wire — for this round (ref, over candidate set digest
// setHash), or returns an error if it doesn't verify, so a corrupted signature
// (the ranking-mode authentication attack, 4.d) cannot enter the finalized
// ranking set L or corrupt aggregateRankings's winner computation (which does
// not itself check signatures). It runs inside collectFromPeers, per
// response, so an invalid ranking never counts toward the floor that arms the
// grace timer. checkRanking requires its msg_type, p, n, d_m, D(C) and ES —
// the one this proposer's RANK carries — to be this round's, so a ranking signed for any other round, set, message type
// or epoch is dropped here. An unknown peer key skips the signature check
// with a warning, matching every other signature-check helper in this file.
func (n *Node) validRanking(r *pb.Ranked, ref roundRef, setHash []byte, es *pb.EpochState) (*pb.Ranked, error) {
	if err := ref.checkRanking(r, setHash, es); err != nil {
		return nil, n.rejectReply(KindRanked, r.NodeId, ref, err)
	}
	pub, err := n.pubKeyFor(r.NodeId)
	if err != nil {
		nodeLog.Printf("[node %d] RANK: %v — cannot check signature, keeping response", n.id, err)
		return r, nil
	}
	if !n.verify(pub, rankingPayload(r), r.Signature) {
		return nil, n.rejectReply(KindRanked, r.NodeId, ref, fmt.Errorf("invalid ranking signature from node %d (authentication attack?)", r.NodeId))
	}
	return r, nil
}

// rankingFor builds an unsigned Ranked (RANKED/<ref's protocol>) by author
// nodeID for round ref, under es (ref's epoch with its GS).
func rankingFor(ref roundRef, setHash []byte, es *pb.EpochState, nodeID int32, order []int32) *pb.Ranked {
	return &pb.Ranked{
		MsgType:          MsgType(KindRanked, ref.protocol),
		NodeId:           nodeID,
		Order:            order,
		ProposerId:       ref.proposerID,
		SeqNum:           ref.seqNum,
		Attempt:          ref.attempt,
		RequestDigest:    ref.dm,
		CandidateSetHash: setHash,
		Es:               es,
	}
}

// ── Aggregation & helpers ───────────────────────────────────────────────────

// aggregateRankings sums each candidate's reputation-weighted position across
// all rankings (paper §4.3: Score(i) = Σ_r∈L R(r,a)·rankScore_r(i), where
// rankScore_r(i) = (k−1) − position_r(i) — "higher is better"; this function
// keeps the equivalent, un-inverted formulation "lowest weighted
// position-sum wins" so honest agreement doesn't require re-deriving a
// different sign convention). Ties are broken by lowest candidate node_id —
// a deterministic rule every honest validator can re-derive.
//
// weights is this round's ranker weight table (nil, or a nil entry for a
// specific node, means unit weight 1.0 — reputation disabled, or a ranker
// with no recorded weight yet). Passing nil makes this exactly the classical
// unweighted Borda count, so honest nodes agree identically whether or not
// reputation weighting is enabled.
//
// A ranking that references a node_id not in `candidates`, whose length
// differs from len(candidates), or whose ranker (NodeId) appears more than
// once in `rankings`, is rejected as malformed — the last of these prevents a
// byzantine proposer from inflating one ranker's influence by duplicating
// its (genuinely signed) ranking in the set it presents.
func aggregateRankings(rankings []*pb.Ranked, candidates []*pb.Prepared, weights map[int32]float64) (winnerNodeID int32, err error) {
	if len(rankings) == 0 {
		return 0, fmt.Errorf("no rankings provided")
	}

	candidateIDs := make(map[int32]bool, len(candidates)) // set of node ids that legitimately appear in the candidate set
	for _, c := range candidates {
		candidateIDs[c.NodeId] = true
	}

	sum := make(map[int32]float64, len(candidates))   // candidate node id → accumulated weighted position sum (lower is better)
	seenRanker := make(map[int32]bool, len(rankings)) // rankers already processed, to reject duplicate rankings
	for _, r := range rankings {
		if seenRanker[r.NodeId] {
			return 0, fmt.Errorf("ranking set lists node %d twice", r.NodeId)
		}
		seenRanker[r.NodeId] = true

		if len(r.Order) != len(candidates) {
			return 0, fmt.Errorf("ranking from node %d has %d entries, expected %d",
				r.NodeId, len(r.Order), len(candidates))
		}
		w := 1.0 // this ranker's weight; stays 1.0 (unweighted) unless reputation supplies one
		if wt, ok := weights[r.NodeId]; ok {
			w = wt
		}
		seen := make(map[int32]bool, len(r.Order)) // candidate ids already seen in this one ranking, to reject duplicates within it
		for pos, nid := range r.Order {
			if !candidateIDs[nid] {
				return 0, fmt.Errorf("ranking from node %d references unknown candidate %d", r.NodeId, nid)
			}
			if seen[nid] {
				return 0, fmt.Errorf("ranking from node %d lists candidate %d twice", r.NodeId, nid)
			}
			seen[nid] = true
			sum[nid] += float64(w * float64(pos)) // explicit conversion: no fused multiply-add, same winner on every arch
		}
	}

	first := true       // true until the first candidate has set the running best
	var bestSum float64 // lowest weighted position-sum seen so far
	for _, c := range candidates {
		s := sum[c.NodeId]
		if first || s < bestSum || (s == bestSum && c.NodeId < winnerNodeID) {
			bestSum = s
			winnerNodeID = c.NodeId
			first = false
		}
	}
	return winnerNodeID, nil
}

// buildRankRequestPayload encodes the proposer-signed RANK payload — the
// paper's ⟨RANK, p, n, ES, d_m, D(C)⟩σp, with C attached:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), GS, d_m, D(C))
//
// a is the attempt of (p, n). D(C) (candidateSetHash) is recomputed by every
// verifier from the attached candidates, so a byzantine proposer can't reuse
// a signature with a different candidate set.
func buildRankRequestPayload(msgType string, proposerID int32, seqNum int64, attempt int32, es *pb.EpochState, dm, setHash []byte) []byte {
	fields := [][]byte{[]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt))}
	fields = append(fields, esFields(es)...)
	return crypto.MakePayload(append(fields, dm, setHash)...)
}

// validCandidate checks one PREPARED reply — a self-contained Prepared,
// every signed field on the wire — for round ref, or returns an error if it
// doesn't verify. It runs inside collectFromPeers, per response, so an
// invalid candidate never counts toward the floor that arms the grace timer.
// checkCandidate requires its msg_type, p, n, d_m and ES to be this round's,
// so a candidate signed for any other round, protocol or ES is dropped here
// instead of poisoning the set, which every honest validator would then
// refuse. An unknown peer key skips the signature check with a warning, like
// every other signature-check helper in this file.
func (n *Node) validCandidate(c *pb.Prepared, ref roundRef) (*pb.Prepared, error) {
	if err := ref.checkCandidate(c); err != nil {
		return nil, n.rejectReply(KindPrepared, c.NodeId, ref, err)
	}
	pub, err := n.pubKeyFor(c.NodeId)
	if err != nil {
		nodeLog.Printf("[node %d] PREPARE: %v — cannot check signature, keeping candidate", n.id, err)
		return c, nil
	}
	if !n.verify(pub, candidatePayload(c), c.Signature) {
		return nil, n.rejectReply(KindPrepared, c.NodeId, ref, fmt.Errorf("invalid candidate signature from node %d", c.NodeId))
	}
	return c, nil
}

// ownCandidate builds and signs this node's own candidate
// (PREPARED/<ref's protocol>) for round ref.
func (n *Node) ownCandidate(ref roundRef, answer string) *pb.Prepared {
	c := &pb.Prepared{
		MsgType:       MsgType(KindPrepared, ref.protocol),
		NodeId:        n.id,
		Answer:        answer,
		ProposerId:    ref.proposerID,
		SeqNum:        ref.seqNum,
		Attempt:       ref.attempt,
		RequestDigest: ref.dm,
		Epoch:         ref.epoch,
	}
	c.Signature = crypto.Sign(n.privKey, candidatePayload(c))
	return c
}

// sortCandidatesByNodeID puts candidates in ascending node_id order in place.
func sortCandidatesByNodeID(candidates []*pb.Prepared) {
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].NodeId < candidates[j].NodeId
	})
}

// candidateAnswerByNodeID returns the answer of the candidate with the given
// node_id, or "" if not found.
func candidateAnswerByNodeID(candidates []*pb.Prepared, nodeID int32) string {
	for _, c := range candidates {
		if c.NodeId == nodeID {
			return c.Answer
		}
	}
	return ""
}

// byzEquivocalRank returns a second, conflicting RANK for rankReq's (p, n): C
// with this proposer's own candidate's sentences swapped (swapSentences, no
// LLM call) and signed again, and the RANK signed over the new D(C). Nil if
// its own candidate is not in C.
func (n *Node) byzEquivocalRank(rankReq *pb.RankRequest) *pb.RankRequest {
	alt := proto.Clone(rankReq).(*pb.RankRequest) // the conflicting RANK, its candidates copies
	for _, c := range alt.Candidates {
		if c.NodeId != n.id {
			continue
		}
		c.Answer = swapSentences(c.Answer)
		c.Signature = crypto.Sign(n.privKey, candidatePayload(c))
		alt.ProposerSig = crypto.Sign(n.privKey, rankSignedPayload(alt))
		nodeLog.Printf("[node %d] BYZANTINE: equivocate — odd peers get a conflicting RANK (seq %d)", n.id, rankReq.SeqNum)
		return alt
	}
	return nil
}

// byzPickNonWinner returns the node_id of some candidate other than the true
// winner. It backs the aggregation attack (4.c): the proposer announces this
// id so an honest re-aggregation disagrees. If the winner is the only
// candidate, it is returned unchanged.
func byzPickNonWinner(candidates []*pb.Prepared, winnerNodeID int32) int32 {
	for _, c := range candidates {
		if c.NodeId != winnerNodeID {
			return c.NodeId
		}
	}
	return winnerNodeID
}

// verifyCandidates checks that every candidate belongs to round ref and
// carries a valid signature from its author. Used by the replica-side Accept
// (SelectionProtocol) and Rank handlers before trusting a candidate set.
func (n *Node) verifyCandidates(candidates []*pb.Prepared, ref roundRef) error {
	return n.verifyCandidatesKnown(candidates, ref, nil)
}

// verifyCandidatesKnown is verifyCandidates that skips the ed25519 call of a
// candidate known marks as passed here — the whole set when its D(C) is
// marked, one item an earlier checkpoint evaluation checked (memo) — and
// remembers what it checks in that memo. Every other check still runs.
// known nil: this node's own PREPARED is looked up in its record, as before.
func (n *Node) verifyCandidatesKnown(candidates []*pb.Prepared, ref roundRef, known *verifiedInfo) error {
	var setHash []byte // D(C), only when there is a mark or memo to read it against
	if known != nil {
		setHash = candidateSetHash(candidates)
	}
	allKnown := known.knownSetDigest(setHash) // every candidate's signature passed here
	allChecked := true                        // no candidate skipped for a missing key
	for _, c := range candidates {
		if err := ref.checkCandidate(c); err != nil {
			return err
		}
		payload := candidatePayload(c)
		if allKnown || known.knownItem(payload, c.Signature) {
			n.skipVerify()
			continue
		}
		var pubKey ed25519.PublicKey // the candidate author's public key, resolved below
		if c.NodeId == n.id {
			own := known // this node's marks: the caller's, else its record's
			if own == nil {
				own = n.verifiedFor(instanceKey{ref.proposerID, ref.seqNum})
			}
			if own.isOwnPrepared(payload, c.Signature) {
				n.skipVerify() // exactly the PREPARED this node signed
				continue
			}
			pubKey = n.pubKey
		} else {
			pk, ok := n.getPeerKey(c.NodeId)
			if !ok {
				nodeLog.Printf("[node %d] WARNING: no public key for candidate node %d, skipping sig check", n.id, c.NodeId)
				allChecked = false
				continue
			}
			pubKey = pk
		}
		if !n.verify(pubKey, payload, c.Signature) {
			return fmt.Errorf("invalid candidate signature from node %d", c.NodeId)
		}
		known.rememberItem(payload, c.Signature)
	}
	if allChecked && setHash != nil {
		known.remember(digest32(setHash))
	}
	return nil
}
