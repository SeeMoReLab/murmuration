package node

import (
	"context"
	"fmt"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// runSelectionConsensus orchestrates SelectionProtocol (paper §4.2): the
// non-deterministic-solution, deterministic-judgment two-phase protocol.
//
// Phase 1 — GENERATE: fan out to all peers for 2f signed candidate answers
// (with the proposer's own that is 2f+1). The proposer generates its own
// answer in parallel with the fan-out, not before it, and doesn't wait for it
// when the grace expires with 2f+1 peer candidates in (the grace starts once a
// quorum, own counted, is in): one still running then is left out of C.
//
// Phase 2 — SELECT + VERIFY: the proposer picks Rank[0] and runs the normal accept
// round with the candidates attached, so validators re-run Rank and audit the
// selection rather than trusting it.
func (n *Node) runSelectionConsensus(
	ctx context.Context,
	req *pb.ClientRequest,
	seqNum int64,
	attempt int32,
	proof []*pb.Reject,
	epoch uint64,
) (*pb.ClientResponse, []*pb.Accepted, error) {

	nodeLog.Printf("[node %d] SELECTION: starting Phase 1 (collect candidates) for req %s", n.id, RequestKey(req))
	phase1Start := time.Now() // start of candidate collection, for phase1Ms telemetry

	// ── Phase 1: collect candidate answers ────────────────────────────────────

	genReq := n.signPrepareAt(config.ModeSelection, req, seqNum, attempt, epoch, proof) // the RPC every peer receives, asking for its own answer
	n.beginInstance(seqNum, nil, genReq, config.ModeSelection)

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
	ref := roundRef{protocol: config.ModeSelection, proposerID: n.id, seqNum: seqNum, attempt: attempt, dm: genReq.RequestDigest, epoch: epoch}
	// peer answers as wire Candidates, invalid ones dropped as they arrive
	peerCandidates, totalPeers, ct := collectFromPeers(ctx, n, "SELECTION Phase 1", req, config.ModeSelection, attempt, minPeerCandidates, candidateGrace, ownGen, n.cfg.Consensus.Quorum,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Prepared, error) {
			resp, err := pc.Prepare(ctx, genReq)
			if err != nil {
				return nil, err
			}
			return n.validCandidate(resp, ref)
		})
	if len(peerCandidates) < minPeerCandidates {
		n.storeFailedRound(req, "", []PhaseTiming{n.phaseFromCollect(PhasePrepare, phase1Start, ct, time.Time{})})
		return &pb.ClientResponse{
			Success: false,
			Error: fmt.Sprintf("selection: Phase 1 below floor (collected %d/%d valid peer candidates, need ≥%d)",
				len(peerCandidates), totalPeers, minPeerCandidates),
		}, nil, nil
	}

	// With 2f+1 peer candidates in, C is complete without the proposer's own
	// answer: one still running is left out (cancelled on return).
	proposerAnswer, err, ownDoneAt, ownIn := ownIfIn(ownGen, len(peerCandidates), n.cfg.Consensus.Quorum) // this proposer's own candidate answer, if in
	prepare := n.phaseFromCollect(PhasePrepare, phase1Start, ct, ownDoneAt)                               // Phase 1's critical path, for telemetry
	if err != nil {
		prepare.ownFailed()
		n.storeFailedRound(req, "", []PhaseTiming{prepare})
		return &pb.ClientResponse{Success: false, Error: err.Error()}, nil, nil
	}

	// Build full candidate set: proposer's own answer (if in) + peer
	// candidates, in the canonical node_id order (paper §4.2) so every node
	// derives the same D(C) and ranks the same list, whatever order the
	// answers arrived in.
	candidates := make([]*pb.Prepared, 0, len(peerCandidates)+1) // proposer's own candidate + every peer's
	if ownIn {
		if ownClaim != nil {
			ownClaim.use(n.id) // in C: no later attempt gets it
		}
		candidates = append(candidates, n.ownCandidate(ref, proposerAnswer))
	} else {
		nodeLog.Printf("[node %d] SELECTION Phase 1: %d peer candidates, own answer left out for req %s", n.id, len(peerCandidates), RequestKey(req))
	}
	candidates = append(candidates, peerCandidates...)
	sortCandidatesByNodeID(candidates)

	selectStart := time.Now() // start of the pick, for telemetry
	nodeLog.Printf("[node %d] SELECTION Phase 1 complete: %d candidates for req %s (%dms)",
		n.id, len(candidates), RequestKey(req), prepare.WallMs)

	// ── Phase 2: select best answer and run consensus ─────────────────────────

	// Build the candidate answer list for the deterministic Rank call.
	candidateAnswers := make([]string, len(candidates)) // plain answer strings, in candidate-list order, for Rank
	for i, c := range candidates {
		candidateAnswers[i] = c.Answer
	}

	order := n.selectionPicker().Rank(req.Prompt, candidateAnswers) // best-to-worst indices over the full candidate set (C, in node_id order)

	// Withholding attack (4.c): a byzantine proposer leaves the best-ranked
	// peer candidates out of C, down to 2f+1, and picks from the rest. Every
	// candidate left is genuine, so validators re-rank the same C and accept.
	if n.byzAttack(req, config.ModeSelection, true, attempt) == AttackWithhold {
		if kept := byzWithholdCandidates(candidates, order, n.cfg.Consensus.Quorum, n.id); len(kept) < len(candidates) {
			nodeLog.Printf("[node %d] BYZANTINE: withholding %d candidates for req %s", n.id, len(candidates)-len(kept), RequestKey(req))
			candidates = kept
			candidateAnswers = candidateAnswers[:0]
			for _, c := range candidates {
				candidateAnswers = append(candidateAnswers, c.Answer)
			}
			order = n.selectionPicker().Rank(req.Prompt, candidateAnswers)
		}
	}
	selectedIdx := order[0] // index this proposer picks as the winner, absent byzantine override

	// Aggregation attack (4.c): a byzantine proposer announces a candidate
	// other than the one an honest scoring of the set yields. Honest
	// validators re-rank the same set in verifySelectionPath and reject the
	// mismatch — the announced answer is still a real, signed candidate, so
	// this specifically exercises the re-aggregation defence (not sig/hash).
	if byz := n.proposerByzantine(attempt); (byz != nil && byz.Behavior == ByzantineAggregation ||
		n.byzAttack(req, config.ModeSelection, true, attempt) == AttackWrongSelection) && len(order) > 1 {
		selectedIdx = byzOtherCandidate(order, candidateAnswers)
		if candidateAnswers[selectedIdx] != candidateAnswers[order[0]] {
			n.noteLie(RequestKey(req), candidateAnswers[selectedIdx]) // a real lie: not the winner's text
		}
		nodeLog.Printf("[node %d] BYZANTINE: aggregation attack — announcing candidate %d over %d", n.id, selectedIdx, order[0])
	}

	selectedAnswer := candidateAnswers[selectedIdx] // the answer text this proposer announces as the winner
	nodeLog.Printf("[node %d] SELECTION: ranked candidate %d (node %d) first for req %s: %q",
		n.id, selectedIdx, candidates[selectedIdx].NodeId, RequestKey(req), truncate(selectedAnswer, 80))

	// Equivocation: the conflicting ACCEPT for the victim names another candidate of the same C (the
	// worst-ranked whose text is not the winner's) — no LLM call; runConsensus signs it from equivLies.
	if n.equivocates(req, attempt) && len(order) > 1 {
		if other := candidateAnswers[byzOtherCandidate(order, candidateAnswers)]; other != selectedAnswer {
			n.equivLies.Store(equivLieKey(req, attempt), other)
			n.noteLie(RequestKey(req), other)
		} else {
			nodeLog.Printf("[node %d] BYZANTINE: every candidate has the winner's text — no conflicting ACCEPT for req %s", n.id, RequestKey(req))
		}
	}

	// Byzantine proposer: override with garbage.
	if byz := n.proposerByzantine(attempt); byz != nil && byz.Behavior == ByzantineWrongAnswer {
		nodeLog.Printf("[node %d] BYZANTINE: corrupting selected answer", n.id)
		if lie, err := n.wrongAnswer(ctx, req); err == nil { // its LLM's wrong answer, no candidate of C
			selectedAnswer = lie
		}
	}

	// Sign ACCEPT for the selected answer, binding D(C) — paper ⟨ACCEPT, p,
	// n, e, d_m, d_s, D(C)⟩σp — so a proposer that shows different validators
	// different candidate sets signs different ACCEPTs. It is kept in this
	// proposer's own history like every message it signs for the instance.
	accept := n.signAcceptAt(config.ModeSelection, req, seqNum, attempt, selectedAnswer, candidates, epoch, nil) // the ACCEPT every peer receives
	n.recordAccept(accept, config.ModeSelection)

	nodeLog.Printf("[node %d] SELECTION Phase 2: ACCEPT seq=%d d_m=%x d_s=%x",
		n.id, seqNum, accept.RequestDigest[:4], accept.SolutionHash[:4])

	// Reuse the standard consensus flow with candidates attached.
	resp, accepted, err := n.runConsensus(ctx, accept,
		consensusInputs{
			mode:       config.ModeSelection,
			candidates: candidates,
			winnerID:   candidates[selectedIdx].NodeId,
			clientReq:  req,
			epoch:      epoch,
			phases:     []PhaseTiming{prepare, localPhase(PhaseSelect, selectStart, -1)}, // Phase 1 includes the proposer's own generation, which overlaps it
		})
	if err != nil {
		return &pb.ClientResponse{
			Success: false,
			Error:   err.Error(),
		}, nil, nil
	}
	if resp.Success {
		// The REPLY carries C (paper §3.5: ⟨REPLY, p, n, c, τc, s*, C, Q_a⟩), so
		// the client can check for itself that s* is C's winner.
		resp.Candidates = candidates
	}
	return resp, accepted, nil
}

// signPrepare builds and signs this proposer's PREPARE for req under protocol
// (paper ⟨PREPARE, p, n, e, d_m⟩σp, with m attached) — SelectionProtocol's
// and RankingProtocol's first message.
func (n *Node) signPrepare(protocol config.ConsensusMode, req *pb.ClientRequest, seqNum int64, epoch uint64) *pb.PrepareRequest {
	return n.signPrepareAt(protocol, req, seqNum, 1, epoch, nil)
}

// signPrepareAt is signPrepare for attempt `attempt` of (p, n), with proof —
// the previous attempt's f+1 REJECTs — attached when the proposer started the
// attempt on its own.
func (n *Node) signPrepareAt(protocol config.ConsensusMode, req *pb.ClientRequest, seqNum int64, attempt int32, epoch uint64, proof []*pb.Reject) *pb.PrepareRequest {
	p := &pb.PrepareRequest{
		PrevRejects:   proof,
		MsgType:       MsgType(KindPrepare, protocol),
		ProposerId:    n.id,
		SeqNum:        seqNum,
		Attempt:       attempt,
		RequestDigest: ClientRequestDigest(req),
		ClientRequest: req,
		Epoch:         epoch,
	}
	p.ProposerSig = crypto.Sign(n.privKey, prepareSignedPayload(p))
	return p
}

// byzOtherCandidate is the candidate a wrong-selection proposer announces: the
// worst-ranked one whose text is not the winner's (order[0]), so the lie is
// real when the set has one; with every candidate the winner's text, the
// worst-ranked, which is the same answer.
func byzOtherCandidate(order []int, answers []string) int {
	for i := len(order) - 1; i > 0; i-- {
		if answers[order[i]] != answers[order[0]] {
			return order[i]
		}
	}
	return order[len(order)-1]
}
