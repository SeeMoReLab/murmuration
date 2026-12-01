package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"sort"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file implements the paper's COMMIT phase (§3.3–3.6): once the
// decision is certified, the proposer multicasts the finalized evidence of
// the instance to every replica:
//
//	verification ⟨COMMIT, p, n, ES, d_m, d_s, Q'_a⟩σp
//	selection    ⟨COMMIT, p, n, ES, d_m, d_s, C, Q'_a⟩σp
//	ranking      ⟨COMMIT, p, n, ES, d_m, d_s, C, L, P_agg⟩σp
//
// The ranking tuple adds d_s to the paper's ⟨COMMIT, p, n, ES, d_m, C, L,
// P_agg⟩ (a deliberate deviation): with it every replica re-runs the
// aggregation and checks the proposer named the winner's solution, so an
// aggregation lie is provable from the COMMIT alone, not only from the
// client's REPLY (the paper's §6.2 open question, answered yes).
//
// Q'_a ⊇ Q_a is the accepted set frozen after the vote grace t_g, which runs
// after the REPLY (consensus.go), so a validator whose ACCEPTED arrived late
// still appears in the evidence that earns participation rewards.
//
// COMMIT is what makes reputation agreed rather than private. The reward set
// is a pure function of the signed evidence (Q'_a, C, L, and the winner the
// evidence names — commitWinner) and every vote/candidate/ranking is signed,
// so a replica recomputes the update from evidence it verifies itself —
// claiming a reward for a node would mean forging that node's signature. The
// worst a Byzantine proposer can do is send a malformed COMMIT, which replicas
// discard whole, or (ranking) name a solution its own aggregation doesn't
// give or misstate P_agg, which is kept as evidence and penalized.
//
// COMMIT is advisory for safety: it carries no decision beyond reputation
// bookkeeping, so dropping it costs weight-table accuracy, never correctness.

// noWinner marks a round that resolved without selecting a solution, so no
// solution reward is owed.
const noWinner int32 = -1

// commitAttemptTimeout bounds one COMMIT send to one peer. Sends to a peer
// are retried until it acks or instanceDeadline passes (broadcastCommit): a
// replica that misses a COMMIT would otherwise have to fetch it for a round
// that succeeded (or settle on PARTIAL). It is off the critical path — the client reply
// is already on its way. Long, so a peer slow under load is not sent the whole
// COMMIT again (each copy it re-verifies), which fed a retry storm at n ≥ 10.
const commitAttemptTimeout = 10 * time.Second

// buildCommitPayload encodes the proposer-signed COMMIT payload, the paper's
// tuple for the protocol msg_type names:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m,
//	  verification: d_s, D(Q'_a)
//	  selection:    d_s, D(C), D(Q'_a)
//	  ranking:      d_s, D(C), D(L), P_agg)
//
// msg_type ("COMMIT/<protocol>") names the protocol — and so the reputation
// family and the quorum rule — the replicas apply. Each set enters as its
// setDigest, recomputed by every verifier from the attached items, so the
// proposer cannot reuse one signature over a different Q'_a/C/L and drop (or
// add) a node from the reward set after the fact. e is the instance's, which
// every attached item must also carry (a ranking COMMIT's weights come from
// the ES its rankings sign); d_m binds the attached client request,
// which replicas record as applied. An unknown msg_type gets the verification
// layout, which simply fails to verify.
func buildCommitPayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm, solHash []byte,
	accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked, pAgg []*pb.NodeWeight) []byte {
	return assembleCommitPayload(msgType, proposerID, seqNum, attempt, epoch, dm, solHash,
		candidateSetHash(candidates), acceptedSetDigest(accepted), rankingSetDigest(rankings), pAgg)
}

// assembleCommitPayload is buildCommitPayload given the set digests D(C), D(Q'_a), D(L).
func assembleCommitPayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm, solHash []byte,
	setC, setQ, setL []byte, pAgg []*pb.NodeWeight) []byte {
	fields := [][]byte{[]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt)),
		epochField(epoch), dm}
	protocol, _ := protocolOf(msgType, KindCommit) // "" for an unknown msg_type: verification layout below
	switch protocol {
	case config.ModeSelection:
		fields = append(fields, solHash, setC, setQ)
	case config.ModeRanking:
		fields = append(fields, solHash, setC, setL, pAggField(pAgg))
	default:
		fields = append(fields, solHash, setQ)
	}
	return crypto.MakePayload(fields...)
}

// commitParts is what one COMMIT check builds once: each item's signed payload, D(C) and the COMMIT's signed payload.
type commitParts struct {
	accepted, candidates, rankings [][]byte // each item's signed payload, in the COMMIT's order
	setHash                        []byte   // D(C)
	payload                        []byte   // what the proposer signed
}

// buildCommitParts builds req's commitParts; payload is commitSignedPayload(req), byte for byte.
func buildCommitParts(req *pb.CommitRequest) *commitParts {
	c := &commitParts{
		accepted:   make([][]byte, len(req.Accepted)),
		candidates: make([][]byte, len(req.Candidates)),
		rankings:   make([][]byte, len(req.Rankings)),
	}
	sigQ := make([][]byte, len(req.Accepted)) // each item's signature, for its set digest
	for i, a := range req.Accepted {
		c.accepted[i], sigQ[i] = acceptedPayload(a), a.Signature
	}
	sigC := make([][]byte, len(req.Candidates))
	for i, x := range req.Candidates {
		c.candidates[i], sigC[i] = candidatePayload(x), x.Signature
	}
	sigL := make([][]byte, len(req.Rankings))
	for i, r := range req.Rankings {
		c.rankings[i], sigL[i] = rankingPayload(r), r.Signature
	}
	c.setHash = setDigest(c.candidates, sigC)
	c.payload = assembleCommitPayload(req.MsgType, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch, req.RequestDigest, req.SolutionHash,
		c.setHash, setDigest(c.accepted, sigQ), setDigest(c.rankings, sigL), req.PAgg)
	return c
}

// SignCommitForTest signs a CommitRequest so the byzantine-proposer tests can
// forge a COMMIT the way a real attacker would: a valid proposer signature over
// an invalid quorum. Production code must never use it.
func SignCommitForTest(priv ed25519.PrivateKey, req *pb.CommitRequest) []byte {
	return crypto.Sign(priv, commitSignedPayload(req))
}

// commitInputs is everything one COMMIT carries besides what this proposer
// fills in itself (msg_type, p, signature).
type commitInputs struct {
	seqNum     int64
	attempt    int32 // the attempt of (p, n) that committed
	mode       config.ConsensusMode
	epoch      uint64            // e the instance is bound to
	clientReq  *pb.ClientRequest // m, bound by d_m
	solHash    []byte            // d_s of the announced solution
	accepted   []*pb.Accepted    // Q'_a (verification/selection)
	candidates []*pb.Prepared    // C (selection/ranking)
	rankings   []*pb.Ranked      // L (ranking)
	pAgg       []*pb.NodeWeight  // P_agg (ranking)
}

// broadcastCommit tells every peer the round resolved, attaching the finalized
// evidence. It first records the COMMIT in this proposer's own history and
// marks its own status COMMITTED — the proposer is the one party sure to hold
// its COMMIT, so it can always supply it to a replica that missed it
// (GetInstance), and its own checkpoint report carries it. Each peer's send is
// retried until that peer acks or instanceDeadline passes. Every evidence set
// is put in ascending node_id order first, the canonical order its digest is
// taken in. A ranking COMMIT that fails its own outcome check (a Byzantine
// aggregation lie) is kept as evidence only, as every replica keeps it, and
// broadcastCommit reports false: nothing committed.
func (n *Node) broadcastCommit(in commitInputs) bool {
	// Sorted copies: the caller's slices may already be in a REPLY in flight.
	in.accepted = append([]*pb.Accepted(nil), in.accepted...)
	in.candidates = append([]*pb.Prepared(nil), in.candidates...)
	in.rankings = append([]*pb.Ranked(nil), in.rankings...)
	sortAcceptedByNodeID(in.accepted)
	sortCandidatesByNodeID(in.candidates)
	sortRankingsByNodeID(in.rankings)
	req := &pb.CommitRequest{ // the evidence bundle broadcast to every peer
		MsgType:       MsgType(KindCommit, in.mode),
		ProposerId:    n.id,
		SeqNum:        in.seqNum,
		Attempt:       in.attempt,
		RequestDigest: ClientRequestDigest(in.clientReq),
		SolutionHash:  in.solHash,
		Accepted:      in.accepted,
		Candidates:    in.candidates,
		Rankings:      in.rankings,
		// No m: the paper's COMMIT carries none. A replica takes it from the
		// instance's first message, or fetches that from this proposer
		// (requestOrFetch), to record (c, τc) and rotate the list (§6.1).
		Epoch: in.epoch,
		PAgg:  in.pAgg,
	}
	req.ProposerSig = crypto.Sign(n.privKey, commitSignedPayload(req))
	valid := true // whether this COMMIT passes the check every replica runs on it
	if in.mode == config.ModeRanking {
		if err := checkCommitOutcome(req, in.mode); err != nil {
			valid = false
			n.recordInvalidCommit(req, in.mode, in.clientReq, commitDigest(req), invalidCommitStatus(err))
		}
	}
	if valid {
		if n.recordCommit(req, in.mode, in.clientReq) == recordNew {
			n.keepApplied(req) // its own COMMIT is the one this proposer answers a broadcast from (replicaReply)
		}
		n.markCommitted(req)
	}
	label := RequestKey(in.clientReq) // (c, τc), for the log lines below

	if n.dropCommits.Load() {
		nodeLog.Printf("[node %d] TEST: dropping COMMIT for req %s", n.id, label)
		return valid
	}
	deadline := time.Now().Add(n.instanceDeadline(in.mode)) // stop retrying a peer after this
	wire := commitWire(req)                                 // what peers get: C as D(C), the rest as signed
	for peerID, peerClient := range n.targetPeers(in.clientReq, in.mode, in.attempt) {
		go func(pid int32, pc pb.PBFTNodeClient) {
			backoff := 100 * time.Millisecond // wait between attempts, doubled up to commitAttemptTimeout
			for {
				ctx, cancel := context.WithTimeout(context.Background(), commitAttemptTimeout)
				resp, err := pc.Commit(ctx, wire)
				cancel()
				if err == nil {
					if r := resp.GetReject(); r != nil {
						n.recordCommitReject(pid, req, r)
					}
					return // acked (applied, already held, or refused — a refusal is final)
				}
				if time.Now().Add(backoff).After(deadline) {
					nodeLog.Printf("[node %d] COMMIT to peer %d failed for req %s: %v (giving up)", n.id, pid, label, err)
					return
				}
				select {
				case <-n.stop: // a closed node sends nothing more
					return
				case <-time.After(backoff):
				}
				if backoff *= 2; backoff > commitAttemptTimeout {
					backoff = commitAttemptTimeout
				}
			}
		}(peerID, peerClient)
	}
	return valid
}

// commitWire is the COMMIT req as sent to peers: C left off and named by its
// digest (hydrateCandidates), and on ranking each RANKED of L with its epoch
// only, the one ES they all sign named by rankings_es_digest (hydrateRankingsES).
// The signature is unchanged — it signs D(C) and D(L), which every replica
// recomputes from what it fills in. req itself is never modified: it is the
// proposer's stored COMMIT. A COMMIT with neither C nor L is req itself.
func commitWire(req *pb.CommitRequest) *pb.CommitRequest {
	if len(req.Candidates) == 0 && len(req.Rankings) == 0 {
		return req
	}
	wire := &pb.CommitRequest{
		MsgType:       req.MsgType,
		ProposerId:    req.ProposerId,
		SeqNum:        req.SeqNum,
		Attempt:       req.Attempt,
		RequestDigest: req.RequestDigest,
		SolutionHash:  req.SolutionHash,
		Accepted:      req.Accepted,
		Rankings:      req.Rankings,
		Epoch:         req.Epoch,
		PAgg:          req.PAgg,
		ProposerSig:   req.ProposerSig,
	}
	if len(req.Candidates) > 0 {
		wire.CandidatesDigest = candidateSetHash(req.Candidates)
	}
	if es := rankingsES(req.Rankings); len(es.GetGs()) > 0 && oneES(req.Rankings, es) {
		wire.Rankings = stripRankingsES(req.Rankings)
		wire.RankingsEsDigest = esDigest(es)
	}
	return wire
}

// oneES reports whether every ranking carries an ES equal to es.
func oneES(rankings []*pb.Ranked, es *pb.EpochState) bool {
	for _, r := range rankings {
		if !sameES(r.Es, es) {
			return false
		}
	}
	return true
}

// stripRankingsES returns copies of rankings with each ES cut to its epoch;
// the originals are untouched. Every Ranked field is copied (a field added to
// Ranked must be added here too — TestStripRankingsESKeepsSignedFields).
func stripRankingsES(rankings []*pb.Ranked) []*pb.Ranked {
	out := make([]*pb.Ranked, len(rankings))
	for i, r := range rankings {
		out[i] = &pb.Ranked{
			MsgType:          r.MsgType,
			NodeId:           r.NodeId,
			Order:            r.Order,
			ProposerId:       r.ProposerId,
			SeqNum:           r.SeqNum,
			Attempt:          r.Attempt,
			RequestDigest:    r.RequestDigest,
			CandidateSetHash: r.CandidateSetHash,
			Es:               &pb.EpochState{Epoch: r.GetEs().GetEpoch()},
			Signature:        r.Signature,
		}
	}
	return out
}

// errRankingsESMissing: a COMMIT names its rankings' ES by digest, and this
// node holds neither that ES nor a RANK of the attempt that could carry it.
var errRankingsESMissing = errors.New("COMMIT's ranking epoch state is not held here")

// hydrateRankingsES fills in the ES a ranking COMMIT names by digest into each
// RANKED that carries its epoch only, all pointing at one shared, read-only
// ES. The ES comes from this node's own epoch state for that epoch, else a
// RANK of (p, n) it holds; any source is fine, since only an ES whose digest
// is the named one is taken and each RANKED's signature then decides. A
// RANKED carrying a full ES must carry the named one. No-op with no digest.
func (n *Node) hydrateRankingsES(req *pb.CommitRequest) error {
	if len(req.RankingsEsDigest) == 0 {
		return nil
	}
	var e uint64      // the epoch the stripped RANKEDs name
	stripped := false // whether any RANKED carries its epoch only
	for _, r := range req.Rankings {
		if len(r.GetEs().GetGs()) > 0 {
			if !bytes.Equal(esDigest(r.Es), req.RankingsEsDigest) {
				return fmt.Errorf("RANKED from node %d carries an ES other than the COMMIT's ES digest names", r.NodeId)
			}
			continue
		}
		if stripped && r.GetEs().GetEpoch() != e {
			return fmt.Errorf("COMMIT's rankings name different epochs")
		}
		e, stripped = r.GetEs().GetEpoch(), true
	}
	if stripped {
		es, err := n.rankingsESFor(req, e)
		if err != nil {
			return err
		}
		for _, r := range req.Rankings {
			if len(r.GetEs().GetGs()) == 0 {
				r.Es = es // shared, never mutated
			}
		}
	}
	req.RankingsEsDigest = nil // filled in: stored as the full COMMIT the proposer signed
	return nil
}

// rankingsESFor finds the ES of epoch e whose digest req names: this node's
// own (ownWireES), else one a RANK of (p, n) it holds carries.
// errRankingsESMissing only if no RANK of req's attempt is held, so a fetch
// could help; holding one that doesn't match, it refuses without a fetch.
func (n *Node) rankingsESFor(req *pb.CommitRequest, e uint64) (*pb.EpochState, error) {
	if own := n.ownWireES(e); own != nil && bytes.Equal(own.digest, req.RankingsEsDigest) {
		return own.es, nil
	}
	a := attemptOf(req.Attempt)
	heldRank := false         // whether a RANK of req's attempt is held
	var held []*pb.EpochState // the ESs of epoch e the RANKs of (p, n) carry
	n.hist.mu.Lock()
	if rec := n.hist.recordLocked(instanceKey{req.ProposerId, req.SeqNum}); rec != nil {
		for _, x := range rec.ev.Ranks {
			heldRank = heldRank || attemptOf(x.Attempt) == a
			if x.GetEs().GetEpoch() == e && len(x.Es.Gs) > 0 {
				held = append(held, x.Es)
			}
		}
	}
	n.hist.mu.Unlock()
	for _, es := range held {
		if bytes.Equal(esDigest(es), req.RankingsEsDigest) {
			return es, nil
		}
	}
	if !heldRank {
		return nil, errRankingsESMissing
	}
	return nil, fmt.Errorf("COMMIT's ranking epoch state digest names no epoch state held here")
}

// wireES is one epoch state on the wire with its digest.
type wireES struct {
	es     *pb.EpochState
	digest []byte // esDigest(es)
}

// ownWireES returns GS_e from this node's own state — its current epoch state,
// a kept epoch certificate, or genesis — as a shared, read-only wire ES with
// its digest; nil if it holds none for e. The current one is cached: GS_e of
// a given e never changes.
func (n *Node) ownWireES(e uint64) *wireES {
	if c := n.esWire.Load(); c != nil && c.es.Epoch == e {
		return c
	}
	var es *pb.EpochState
	n.esMu.RLock()
	current := n.es.epoch == e
	if current {
		es = n.es.wire()
	}
	n.esMu.RUnlock()
	if es == nil {
		n.epoch.mu.Lock()
		if c := n.epoch.certs[e]; c != nil && len(c.GetRecord().GetGs()) > 0 {
			es = &pb.EpochState{Epoch: e, Gs: c.Record.Gs} // shares the certificate's GS, never mutated
		}
		n.epoch.mu.Unlock()
	}
	if es == nil && e == 0 {
		es = genesisEpochState(n.nodeIDs()).wire()
	}
	if es == nil {
		return nil
	}
	w := &wireES{es: es, digest: esDigest(es)}
	if current {
		n.esWire.Store(w)
	}
	return w
}

// nodeIDs returns this cluster's node ids, in config order.
func (n *Node) nodeIDs() []int32 {
	ids := make([]int32, 0, len(n.cfg.Nodes))
	for _, nc := range n.cfg.Nodes {
		ids = append(ids, nc.ID)
	}
	return ids
}

// errCandidatesMissing: a COMMIT names C by digest and this node holds no such C.
var errCandidatesMissing = errors.New("COMMIT's candidate set is not held here")

// hydrateCandidates fills in the C a COMMIT names by digest from this node's
// record of (p, n): the candidates of the committed attempt's ACCEPT/selection
// or RANK whose D(C) is that digest. A COMMIT that carries C must carry the C
// its digest names, if it names one. No-op for a COMMIT with no digest.
func (n *Node) hydrateCandidates(req *pb.CommitRequest) error {
	if len(req.CandidatesDigest) == 0 {
		return nil
	}
	if len(req.Candidates) > 0 {
		if !bytes.Equal(candidateSetHash(req.Candidates), req.CandidatesDigest) {
			return fmt.Errorf("COMMIT's candidates do not match its candidate digest")
		}
		return nil
	}
	protocol, err := protocolOf(req.MsgType, KindCommit) // which phase message holds C
	if err != nil {
		return err
	}
	a := attemptOf(req.Attempt)
	var sets [][]*pb.Prepared // the candidate sets this node holds for (p, n, a)
	n.hist.mu.Lock()
	if rec := n.hist.recordLocked(instanceKey{req.ProposerId, req.SeqNum}); rec != nil {
		switch protocol {
		case config.ModeSelection:
			for _, x := range ofAttempt(rec.ev.Accepts, a) {
				sets = append(sets, x.Candidates)
			}
		case config.ModeRanking:
			for _, x := range ofAttempt(rec.ev.Ranks, a) {
				sets = append(sets, x.Candidates)
			}
		}
	}
	n.hist.mu.Unlock()
	for _, c := range sets {
		if len(c) > 0 && bytes.Equal(candidateSetHash(c), req.CandidatesDigest) {
			req.Candidates = c         // shared with the record; never mutated
			req.CandidatesDigest = nil // filled in: stored as the full COMMIT the proposer signed
			return nil
		}
	}
	return errCandidatesMissing
}

// fetchCandidates fetches the phase message holding the C a COMMIT names —
// the ACCEPT/selection or RANK of its attempt — from the proposer, then from
// the other peers, verified and recorded as if received (absorb).
func (n *Node) fetchCandidates(ctx context.Context, req *pb.CommitRequest) {
	protocol, err := protocolOf(req.MsgType, KindCommit)
	if err != nil {
		return
	}
	kind := KindAccept // selection: C rides on the ACCEPT
	if protocol == config.ModeRanking {
		kind = KindRank
	}
	key, a := instanceKey{req.ProposerId, req.SeqNum}, attemptOf(req.Attempt)
	// Asked even when one of that kind is held: an equivocating proposer may
	// have sent this node another C (kept as equivocation evidence).
	n.fetchFromProposer(ctx, key, kind, a)
	if n.hydrateCandidates(req) != nil {
		n.fetchKindFromPeers(ctx, key, kind, a)
	}
}

// recordCommitReject counts peer pid's REJECT/WRONG_AGGREGATION of this
// proposer's ranking COMMIT req, if it is authentic and names exactly that
// COMMIT. The reply has already gone to the client, so the count changes no
// outcome; the certifying epoch penalizes the lie (proofs.go).
func (n *Node) recordCommitReject(pid int32, req *pb.CommitRequest, r *pb.Reject) {
	pub, ok := n.getPeerKey(pid) // the peer's public key
	switch {
	case r.MsgType != RejectType(RejectWrongAggregation) || r.NodeId != pid ||
		r.ProposerId != n.id || r.SeqNum != req.SeqNum || attemptOf(r.Attempt) != attemptOf(req.Attempt) ||
		!bytes.Equal(r.RequestDigest, req.RequestDigest) || !bytes.Equal(r.SolutionHash, req.SolutionHash) ||
		!bytes.Equal(r.CandidateSetHash, candidateSetHash(req.Candidates)) || r.Epoch != req.Epoch:
		n.logReject(KindReject, nodeLabel(pid), n.id, req.SeqNum, fmt.Errorf("REJECT does not name this COMMIT"))
		return
	case !ok || !n.verify(pub, rejectPayload(r), r.Signature):
		n.logReject(KindReject, nodeLabel(pid), n.id, req.SeqNum, fmt.Errorf("invalid REJECT signature"))
		return
	}
	n.commitRejectsMu.Lock()
	if n.commitRejects == nil {
		n.commitRejects = make(map[int64]map[int32]*pb.Reject)
	}
	if n.commitRejects[req.SeqNum] == nil {
		n.commitRejects[req.SeqNum] = make(map[int32]*pb.Reject)
	}
	n.commitRejects[req.SeqNum][pid] = r
	count := len(n.commitRejects[req.SeqNum]) // distinct REJECTs of this COMMIT so far
	n.commitRejectsMu.Unlock()
	nodeLog.Printf("[node %d] peer %d REJECTED COMMIT seq %d (%s) — %d so far", n.id, pid, req.SeqNum, r.MsgType, count)
}

// commitRejectProof returns the REJECTs of attempt a's COMMIT for seq, in
// node id order, if they are enough to prove it committed nothing (f+1 at N =
// 3f+1, as verifyRejectProof requires) — the proof a next attempt carries
// (prev_rejects); nil otherwise.
func (n *Node) commitRejectProof(seq int64, a int32) []*pb.Reject {
	n.commitRejectsMu.Lock()
	defer n.commitRejectsMu.Unlock()
	var proof []*pb.Reject // attempt a's REJECTs
	for _, r := range n.commitRejects[seq] {
		if attemptOf(r.Attempt) == attemptOf(a) {
			proof = append(proof, r)
		}
	}
	if len(proof) < len(n.cfg.Nodes)-n.cfg.Consensus.Quorum+1 {
		return nil
	}
	sort.Slice(proof, func(i, j int) bool { return proof[i].NodeId < proof[j].NodeId })
	return proof
}

// CommitRejectsForTest returns how many distinct peers sent a valid
// REJECT/WRONG_AGGREGATION of this proposer's COMMIT for seq. Production code
// must never use this.
func (n *Node) CommitRejectsForTest(seq int64) int {
	n.commitRejectsMu.Lock()
	defer n.commitRejectsMu.Unlock()
	return len(n.commitRejects[seq])
}

// Commit handles the COMMIT phase on a replica: find the client request the
// COMMIT's d_m names (it carries none — the paper's COMMIT has no m): this
// node's own, from the instance's first message, else that message fetched
// from the proposer. Then validate the proposer's evidence and apply it
// (applyCommit). An identical COMMIT delivered again is acked without being
// re-applied. With no client request to be had, it answers with an error, so
// the proposer retries until its deadline; the checkpoint's recovery
// (settle, absorbCertified) is the backstop.
func (n *Node) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	m, err := n.requestOrFetch(ctx, instanceKey{req.ProposerId, req.SeqNum}, req.RequestDigest) // the client request this COMMIT's d_m names
	if err != nil {
		nodeLog.Printf("[node %d] COMMIT from proposer %d seq %d not applied: %v", n.id, req.ProposerId, req.SeqNum, err)
		n.logReject(KindCommit, nodeLabel(req.ProposerId), req.ProposerId, req.SeqNum, err)
		return nil, err
	}
	if err := n.hydrateCandidates(req); errors.Is(err, errCandidatesMissing) { // C named by digest, not held: fetch its ACCEPT/RANK
		n.fetchCandidates(ctx, req)
		if err := n.hydrateCandidates(req); err != nil {
			nodeLog.Printf("[node %d] COMMIT from proposer %d seq %d not applied: %v", n.id, req.ProposerId, req.SeqNum, err)
			n.logReject(KindCommit, nodeLabel(req.ProposerId), req.ProposerId, req.SeqNum, err)
			return nil, err
		}
	}
	if err := n.hydrateRankingsES(req); errors.Is(err, errRankingsESMissing) { // L's ES named by digest, no RANK held: fetch the RANK
		n.fetchCandidates(ctx, req)
		if err := n.hydrateRankingsES(req); err != nil {
			nodeLog.Printf("[node %d] COMMIT from proposer %d seq %d not applied: %v", n.id, req.ProposerId, req.SeqNum, err)
			n.logReject(KindCommit, nodeLabel(req.ProposerId), req.ProposerId, req.SeqNum, err)
			return nil, err
		}
	}
	applied, err := n.applyCommit(req, m)
	if err != nil {
		nodeLog.Printf("[node %d] COMMIT from proposer %d for req %s rejected: %v",
			n.id, req.ProposerId, RequestKey(m), err)
		n.logReject(KindCommit, nodeLabel(req.ProposerId), req.ProposerId, req.SeqNum, err)
	}
	resp := &pb.CommitResponse{Applied: applied}
	if errors.Is(err, errWrongAggregation) || errors.Is(err, errAggregationLie) {
		// A wrong aggregation: answered with a signed REJECT/WRONG_AGGREGATION,
		// ranking's refusal of the solution (it has no accept round).
		resp.Reject = n.buildReject(config.ModeRanking, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch,
			req.RequestDigest, req.SolutionHash, candidateSetHash(req.Candidates))
	}
	return resp, nil
}

// applyCommit validates one COMMIT — received from its proposer, or fetched
// from a peer — records it as evidence, and applies it:
//
//   - not authentic (bad signature or evidence): refused, not stored;
//   - authentic but contradicting what its own evidence fixes (a ranking d_s
//     that is not the aggregation winner's answer, or a P_agg that is not the
//     weights its ES certifies — the aggregation lie): stored as evidence of
//     the lie, this node records INVALID_COMMIT (d_s) or WRONG_AGGREGATION
//     (P_agg), nothing is applied;
//   - already held: acked, not re-applied;
//   - a different COMMIT for an instance that already has one: stored as
//     equivocation evidence, not applied;
//   - otherwise: m's (c, τc) recorded as applied, the client's preference
//     list rotated, and this node's status becomes COMMITTED. Rewards follow
//     only when a checkpoint epoch certifies the instance.
//
// m is the client request req's d_m names, found by the caller (a COMMIT
// carries none); nil is refused by validateCommit. Returns whether this
// COMMIT is (now) applied here.
func (n *Node) applyCommit(req *pb.CommitRequest, m *pb.ClientRequest) (bool, error) {
	return n.applyCommitKnown(req, m, nil)
}

// applyCommitKnown is applyCommit that also skips the ed25519 calls memo — a
// certified interval's evaluation memo (absorbCertified) — marks as passed on
// the same bytes; nil: only this node's own marks, as applyCommit.
func (n *Node) applyCommitKnown(req *pb.CommitRequest, m *pb.ClientRequest, memo *sigMemo) (bool, error) {
	key := instanceKey{req.ProposerId, req.SeqNum}   // this instance
	if err := n.hydrateCandidates(req); err != nil { // C named by digest: from this node's own record
		return false, err
	}
	if err := n.hydrateRankingsES(req); err != nil { // L's ES named by digest: from this node's own state or a RANK
		return false, err
	}
	known := n.verifiedFor(key) // what this node already verified for the instance
	if memo != nil {
		if known == nil {
			known = &verifiedInfo{}
		}
		known.memo = memo
	}
	protocol, digest, err := n.validateCommitDigest(req, m, known) // the protocol this round ran under, from the (now-validated) COMMIT msg_type; skips what this node (or the interval's evaluation) already verified
	if err != nil {
		return false, err
	}
	if err := checkCommitOutcome(req, protocol); err != nil {
		n.recordInvalidCommit(req, protocol, m, digest, invalidCommitStatus(err)) // evidence only: a later attempt may still commit
		return false, err
	}
	switch n.recordCommitDigest(req, protocol, m, digest) {
	case recordDuplicate:
		return true, nil
	case recordConflict:
		return false, fmt.Errorf("conflicting COMMIT for proposer %d seq %d (stored as evidence)", req.ProposerId, req.SeqNum)
	case recordStale:
		return false, fmt.Errorf("COMMIT for proposer %d seq %d is below its certified checkpoint", req.ProposerId, req.SeqNum)
	case recordTooFar:
		return false, fmt.Errorf("COMMIT for proposer %d seq %d is past the high-water mark", req.ProposerId, req.SeqNum)
	}

	n.recordClientTimestampAt(m.ClientId, m.Timestamp, req.Epoch) // m verified in validateCommit: bound by d_m, signed by its client; kept by the e its round ran under
	n.rotatePreference(m.ClientId, req.ProposerId, m.Timestamp)   // only if m's τc is the client's latest to rotate the list
	n.markCommitted(req)
	n.keepApplied(req)
	n.setCompleting(key, true) // before it runs: an attempt report waits for it (recordComplete)
	go n.completeCommitted(key, attemptOf(req.Attempt), protocol)
	winner, _ := commitWinner(req, protocol) // already checked by validateCommit
	nodeLog.Printf("[node %d] COMMIT applied for req %s (proposer %d, %d accepted, %d candidates, %d rankings, winner %d)",
		n.id, RequestKey(m), req.ProposerId, len(req.Accepted), len(req.Candidates), len(req.Rankings), winner)
	return true, nil
}

// completeCommitted fetches, in the background, the phase messages of the
// committed attempt a of key this node is missing (completeInstance) — from
// the proposer, then from its peers — so it holds the whole instance, s
// included, and can build a replica REPLY from it.
func (n *Node) completeCommitted(key instanceKey, a int32, protocol config.ConsensusMode) {
	defer n.setCompleting(key, false) // done, whether or not every message was found
	ctx, cancel := n.ownContext(n.instanceDeadline(protocol))
	defer cancel()
	n.completeInstance(ctx, key, a, protocol)
}

// errWrongAggregation marks a ranking COMMIT whose P_agg is not the
// reputation its ES certifies — the proposer aggregated with scores other
// than the instance's GS (status WRONG_AGGREGATION). Any other
// checkCommitOutcome error is a d_s that is not the aggregation's winner
// (INVALID_COMMIT).
var errWrongAggregation = errors.New("wrong aggregation weights")

// errAggregationLie marks a ranking COMMIT whose d_s is not the answer of its
// own aggregation's winner (status INVALID_COMMIT).
var errAggregationLie = errors.New("d_s is not the aggregation's winner")

// checkCommitOutcome checks that what an authentic COMMIT states beyond its
// signed evidence follows from that evidence. On RankingProtocol that is the
// aggregation: P_agg must be exactly the weights the ES every ranking signs
// certifies for the rankers in L (checkPAgg; else errWrongAggregation, checked
// first, since the winner depends on the weights), and d_s must be the answer
// of the winner that re-running the deterministic aggregation over C and L
// with those weights gives. A mismatch is the paper's aggregation attack,
// provable from the COMMIT alone (proofs.go, PR penalty). Two candidates with
// identical text are not a lie: the solution named is the same.
func checkCommitOutcome(req *pb.CommitRequest, protocol config.ConsensusMode) error {
	if protocol != config.ModeRanking {
		return nil
	}
	if err := checkPAgg(req.PAgg, req.Rankings, rankingsES(req.Rankings)); err != nil {
		return fmt.Errorf("ranking commit: %w: %v", errWrongAggregation, err)
	}
	winner, err := aggregateRankings(req.Rankings, req.Candidates, pAggWeights(req.PAgg)) // the winner the evidence gives
	if err != nil {
		return fmt.Errorf("ranking commit: aggregation failed: %w", err)
	}
	if !bytes.Equal(req.SolutionHash, crypto.HashFields([]byte(candidateAnswerByNodeID(req.Candidates, winner)))) {
		return fmt.Errorf("ranking commit: %w (node %d)", errAggregationLie, winner)
	}
	return nil
}

// commitWinner is the author of the solution a COMMIT certifies — the node the
// solution reward ρs goes to — derived from what the COMMIT signs, as the
// paper's COMMIT carries no winner field:
//
//   - verification: the proposer, whose answer the quorum accepted (§3.4);
//   - selection: the author of the candidate in C whose answer has digest
//     d_s — the first in C's ascending node_id order if several are
//     identical, which is the paper's tie-break by node identifier and what
//     validator.Rank's stable sort over C returns (§3.5);
//   - ranking: noWinner — every candidate earns ρs(i) by its rank score
//     (deriveRankingSolutionRewards), so no single winner is needed (§3.6);
//     its d_s is checked against the aggregation in checkCommitOutcome.
//
// An error means a selection COMMIT whose d_s is no candidate's answer.
func commitWinner(req *pb.CommitRequest, protocol config.ConsensusMode) (int32, error) {
	switch protocol {
	case config.ModeVerification:
		return req.ProposerId, nil
	case config.ModeSelection:
		for _, c := range req.Candidates {
			if bytes.Equal(crypto.HashFields([]byte(c.Answer)), req.SolutionHash) {
				return c.NodeId, nil
			}
		}
		return noWinner, fmt.Errorf("selection commit's d_s is not the answer of any candidate in C")
	}
	return noWinner, nil
}

// validateCommit checks a COMMIT is authentic, internally consistent, and
// backed by real signed evidence — so applying it cannot become a Byzantine
// proposer's reputation-granting primitive.
//
// It deliberately does NOT compare the round's epoch state with this node's
// own. COMMIT asks for no response, so the paper's ES gate (respond only on a
// matching ES) has nothing to withhold; and refusing a validly signed round's
// evidence would only push this node's reputation table further from its
// peers', making any divergence permanent. What it does require is that the
// ES the COMMIT signs is the one every item of its evidence signs (roundRef).
//
// The protocol comes from the signed msg_type, and an unknown one is refused
// outright; the evidence must then be of exactly the kinds that protocol has
// (ACCEPTED on verification/selection, candidates on selection/ranking,
// rankings and P_agg on ranking, d_s on every protocol), each with
// the msg_type that protocol gives it, each set in ascending node_id order.
// m is the client's signed request, which the COMMIT doesn't carry (the
// paper's COMMIT has none): the caller finds it — from this node's record or
// the proposer (Commit), or from the reports (evaluateInstance) — and it must
// be bound by d_m, signed by its client, and for this protocol; nil is
// refused. Replays are not refused here: the evidence history recognizes a
// re-delivered COMMIT (applyCommit). Returns the protocol on success.
func (n *Node) validateCommit(req *pb.CommitRequest, m *pb.ClientRequest) (config.ConsensusMode, error) {
	return n.validateCommitKnown(req, m, nil)
}

// validateCommitKnown is validateCommit that skips the signature checks of
// items known marks as verified by this node (reuseverified.go); nil checks
// everything. Only the live COMMIT path passes marks — never evaluateInstance.
func (n *Node) validateCommitKnown(req *pb.CommitRequest, m *pb.ClientRequest, known *verifiedInfo) (config.ConsensusMode, error) {
	protocol, _, err := n.validateCommitDigest(req, m, known)
	return protocol, err
}

// validateCommitDigest is validateCommitKnown that also returns commitDigest(req), built during the check.
func (n *Node) validateCommitDigest(req *pb.CommitRequest, m *pb.ClientRequest, known *verifiedInfo) (config.ConsensusMode, []byte, error) {
	protocol, err := protocolOf(req.MsgType, KindCommit) // the protocol the proposer signed this COMMIT under
	if err != nil {
		return "", nil, err
	}
	digest, err := n.checkCommitEvidence(req, m, protocol, known)
	if err != nil {
		return "", nil, err
	}
	return protocol, digest, nil
}

// checkCommitEvidence is validateCommit's body once the protocol is known.
func (n *Node) checkCommitEvidence(req *pb.CommitRequest, m *pb.ClientRequest, protocol config.ConsensusMode, known *verifiedInfo) ([]byte, error) {
	switch {
	case protocol == config.ModeRanking && len(req.Accepted) > 0:
		return nil, fmt.Errorf("ranking commit carries ACCEPTED messages (ranking has no accept round)")
	case len(req.SolutionHash) == 0:
		return nil, fmt.Errorf("commit carries no solution digest d_s")
	case protocol == config.ModeVerification && len(req.Candidates) > 0:
		return nil, fmt.Errorf("verification commit carries candidates")
	case protocol != config.ModeRanking && len(req.Rankings) > 0:
		return nil, fmt.Errorf("%s commit carries rankings", protocol)
	case protocol != config.ModeRanking && len(req.PAgg) > 0:
		return nil, fmt.Errorf("%s commit carries P_agg", protocol)
	}
	if err := checkAscending("Q'_a", acceptedIDs(req.Accepted)); err != nil {
		return nil, err
	}
	if err := checkAscending("C", candidateIDs(req.Candidates)); err != nil {
		return nil, err
	}
	if err := checkAscending("L", rankingIDs(req.Rankings)); err != nil {
		return nil, err
	}

	parts := buildCommitParts(req)             // every payload and set digest of this COMMIT, built once
	digest := crypto.HashFields(parts.payload) // commitDigest(req)
	mk := known.msgKeyOf(digest, req.ProposerSig)
	whole := known.knownMsg(mk) // this very COMMIT, every item included, already passed here: no ed25519 call below
	if whole {
		n.skipVerify()
	} else if err := n.verifyProposerSig(req.ProposerId, parts.payload, req.ProposerSig); err != nil {
		return nil, err
	}
	if err := n.verifyClientAuthorizationSkip(m, req.RequestDigest, whole || known.knownReq(req.RequestDigest)); err != nil { // m bound by d_m, which the signature just checked covers
		return nil, fmt.Errorf("commit's client request: %w", err)
	}
	known.remember(digest32(req.RequestDigest))
	if err := checkRequestedProtocol(m, protocol); err != nil {
		return nil, err
	}
	// Every piece of evidence must belong to this one round — this proposer,
	// seq, request, and the e the COMMIT signs; on ranking, every ranking
	// signs one ES too (that of the first), the GS P_agg is checked against.
	ref := roundRef{
		protocol:   protocol,
		proposerID: req.ProposerId,
		seqNum:     req.SeqNum,
		attempt:    req.Attempt,
		dm:         req.RequestDigest,
		epoch:      req.Epoch,
	}

	// Every ACCEPTED must be genuine and for *this* round, signed by the node
	// it claims to be from. This is what makes accept-derived rewards
	// unforgeable.
	for i, a := range req.Accepted {
		if a.NodeId == req.ProposerId {
			return nil, fmt.Errorf("quorum lists the proposer as a validator")
		}
		if err := ref.checkAccepted(a); err != nil {
			return nil, err
		}
		if !bytes.Equal(a.SolutionHash, req.SolutionHash) {
			return nil, fmt.Errorf("accepted from node %d has a mismatched solution_hash", a.NodeId)
		}
		pub, err := n.pubKeyFor(a.NodeId) // this validator's public key
		if err != nil {
			return nil, fmt.Errorf("accepted: %w", err)
		}
		payload := parts.accepted[i] // what the validator signed
		if whole || (a.NodeId == n.id && known.isOwnSigned(payload, a.Signature)) || known.knownItem(payload, a.Signature) {
			n.skipVerify() // passed here already: in this COMMIT, as this node's own ACCEPTED, or in an earlier evaluation
		} else if !n.verify(pub, payload, a.Signature) {
			return nil, fmt.Errorf("invalid accepted signature from node %d", a.NodeId)
		} else {
			known.rememberItem(payload, a.Signature)
		}
	}

	// Quorum checks branch by protocol: RankingProtocol has no Accept/
	// Accepted round (paper §3.6) — its quorum certificate is the finalized
	// ranking set L itself.
	if protocol == config.ModeRanking {
		if got, need := len(req.Rankings), n.cfg.Consensus.Quorum; got < need {
			return nil, fmt.Errorf("ranking commit has %d rankings, need %d", got, need)
		}
	} else {
		// Without this a proposer could "commit" on one friendly vote and hand
		// out rewards for a round that never had support.
		if got, need := len(req.Accepted)+1, n.cfg.Consensus.Quorum; got < need { // +1 counts the proposer's own implicit accept
			return nil, fmt.Errorf("quorum too small: %d accepted + proposer = %d, need %d",
				len(req.Accepted), got, need)
		}
	}

	// Every candidate/ranking must be genuine and signed by the node it
	// claims, and each node may appear at most once (checkAscending above) —
	// otherwise a proposer could inflate a node's (or its own)
	// participation/solution-quality reward by listing duplicated or
	// fabricated evidence.
	setHash := parts.setHash                           // D(C), what the rankings below must have been signed against
	knownSet := whole || known.knownSetDigest(setHash) // the very set (payloads and signatures) this node verified
	for i, c := range req.Candidates {
		if err := ref.checkCandidate(c); err != nil {
			return nil, err
		}
		pub, err := n.pubKeyFor(c.NodeId) // this candidate author's public key
		if err != nil {
			return nil, fmt.Errorf("candidate: %w", err)
		}
		if knownSet || known.knownItem(parts.candidates[i], c.Signature) {
			n.skipVerify()
		} else if !n.verify(pub, parts.candidates[i], c.Signature) {
			return nil, fmt.Errorf("invalid candidate signature from node %d", c.NodeId)
		} else {
			known.rememberItem(parts.candidates[i], c.Signature)
		}
	}
	if len(req.Rankings) > 0 {
		for i, r := range req.Rankings {
			if err := ref.checkRanking(r, setHash, rankingsES(req.Rankings)); err != nil {
				return nil, err
			}
			pub, err := n.pubKeyFor(r.NodeId) // this ranking author's public key
			if err != nil {
				return nil, fmt.Errorf("ranking: %w", err)
			}
			payload := parts.rankings[i] // what the ranker signed
			if whole || (r.NodeId == n.id && known.isOwnSigned(payload, r.Signature)) || known.knownItem(payload, r.Signature) {
				n.skipVerify() // passed here already: in this COMMIT, as this node's own RANKED, or in an earlier evaluation
			} else if !n.verify(pub, payload, r.Signature) {
				return nil, fmt.Errorf("invalid ranking signature from node %d", r.NodeId)
			} else {
				known.rememberItem(payload, r.Signature)
			}
		}
	}
	if _, err := commitWinner(req, protocol); err != nil {
		return nil, err
	}
	known.remember(digest32(setHash))
	known.remember(mk)
	return digest, nil
}

// pubKeyFor returns the public key for nodeID — this node's own key if it's
// the caller, else the peer table.
func (n *Node) pubKeyFor(nodeID int32) (ed25519.PublicKey, error) {
	if nodeID == n.id {
		return n.pubKey, nil
	}
	pub, ok := n.getPeerKey(nodeID)
	if !ok {
		return nil, fmt.Errorf("no public key for node %d", nodeID)
	}
	return pub, nil
}
