package node

import (
	"bytes"
	"crypto/ed25519"
	"fmt"
	"sync/atomic"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/validator"
)

// This file is the single home of the REPLY proof — both the payload format
// the proposer signs and the checks a recipient runs. The client binary and the
// test harness both call CheckReplyProof rather than reimplementing it: a
// second copy of these checks would be free to drift silently weaker, and a
// proof verifier that is weaker than it looks is worse than none.

// replyProofChecks counts the signature checks run by reply-proof checks (client and relays), process-wide.
var replyProofChecks atomic.Uint64

// ReplyProofChecks returns how many signatures reply-proof checks have verified in this process.
func ReplyProofChecks() uint64 { return replyProofChecks.Load() }

// replyVerify is one reply-proof signature check, counted.
func replyVerify(pub ed25519.PublicKey, payload, sig []byte) bool {
	replyProofChecks.Add(1)
	return crypto.Verify(pub, payload, sig)
}

// ReplyProofResult describes a proof that passed CheckReplyProof.
type ReplyProofResult struct {
	// AcceptedVoters lists the distinct validators whose ACCEPTED messages
	// verified (the proposer's implicit self-accept is not included).
	AcceptedVoters []int32
	// Audited is true when the client re-derived the winner itself: the
	// selection over C (SelectionProtocol) or the reputation-weighted
	// aggregation over C, L and P_agg (RankingProtocol). No weight is ever
	// checked for quorum purposes: the accept/commit quorum in all three
	// protocols is a plain count.
	Audited bool
	// ByReplica is true for a replica's REPLY: Replier, not the proposer,
	// built it from the COMMIT it holds and signed it.
	ByReplica bool
	Replier   int32
}

// CheckReplyProof verifies a proposer's REPLY to the client request m end to
// end, against nodeKeys. The protocol is m's type: it picks the REPLY's
// layout, and the evidence must carry that protocol's msg_types.
//
// The checks, in the order a forgery would have to survive them:
//
//   - the reply's msg_type is REPLY; it names m's (c, τc) — so a
//     genuine reply to some other request is refused — and its signer's
//     signature covers ⟨REPLY, p, n, c, τc, s, E⟩ with E's set digests and
//     P_agg recomputed from the delivered evidence: the proposer's, or, on a
//     replica's REPLY (replier_id set), replica r's over the same tuple plus
//     r. A replica's signature is accountability only: the evidence below is
//     what proves the outcome, and it is checked the same way — Q'_a holds at
//     least 2f ACCEPTED, so at least one honest validator, which signed only
//     after verifying p's ACCEPT, so p did propose s;
//   - on VerificationProtocol/SelectionProtocol: Q_a is in node_id order and
//     every ACCEPTED is ACCEPTED/<type>, signed, and belongs to this round
//     (p, n, d_m = D(m), one ES); D(answer) equals every ACCEPTED's d_s —
//     without this a proposer could run consensus on X, deliver Y, and still
//     attach ACCEPTED messages that verify perfectly in isolation; all
//     ACCEPTED agree on D(C); and the quorum is met — a plain count of 2f+1,
//     reputation weight plays no part in it;
//   - on SelectionProtocol, additionally (paper §3.5: the client "can itself
//     check that s* is the best candidate in C"): C has ≥ 2f+1 candidates in
//     node_id order, each signed and of this round; D(C) is the digest every
//     ACCEPTED signed; and v.Rank over C with m's prompt puts the delivered
//     answer first. v is required here;
//   - on RankingProtocol, re-running the reputation-weighted aggregation over
//     the delivered evidence yields the delivered answer, and P_agg is the
//     weights the ES the rankings sign certifies (CheckRankingSelection).
//
// v is unused on verification and ranking (nil is fine there).
func CheckReplyProof(
	resp *pb.ClientResponse,
	m *pb.ClientRequest,
	proposerID int32,
	nodeKeys map[int32]ed25519.PublicKey,
	quorum int,
	v validator.Validator,
) (ReplyProofResult, error) {
	var out ReplyProofResult // accumulates the verified voters/flags as checks pass below

	if m == nil {
		return out, fmt.Errorf("no client request to check the reply against")
	}
	mode, err := config.ParseMode(m.Type) // the protocol the client asked for
	if err != nil {
		return out, err
	}
	proposerPub, ok := nodeKeys[proposerID] // the proposer's known public key
	if !ok {
		return out, fmt.Errorf("no public key for proposer %d", proposerID)
	}
	if resp.MsgType != KindReply {
		return out, fmt.Errorf("reply msg_type %q, expected %q", resp.MsgType, KindReply)
	}
	if resp.ClientId != m.ClientId || resp.Timestamp != m.Timestamp {
		return out, fmt.Errorf("reply is for request (%s, τc=%d), not (%s, τc=%d)",
			resp.ClientId, resp.Timestamp, m.ClientId, m.Timestamp)
	}
	if err := checkAscending("Q_a", acceptedIDs(resp.Accepted)); err != nil {
		return out, err
	}
	if err := checkAscending("C", candidateIDs(resp.Candidates)); err != nil {
		return out, err
	}
	if err := checkAscending("L", rankingIDs(resp.Rankings)); err != nil {
		return out, err
	}
	if resp.ReplierId != nil { // a replica's REPLY: signed by r, from its COMMIT
		replier := resp.GetReplierId()
		replierPub, ok := nodeKeys[replier] // the replica's known public key
		if !ok {
			return out, fmt.Errorf("no public key for replier %d", replier)
		}
		if len(resp.ProposerSig) > 0 {
			return out, fmt.Errorf("replica reply carries a proposer signature")
		}
		if !replyVerify(replierPub, replySignedPayload(resp, proposerID, mode), resp.ReplierSig) {
			return out, fmt.Errorf("replier sig invalid (node %d)", replier)
		}
		out.ByReplica, out.Replier = true, replier
	} else if !replyVerify(proposerPub, replySignedPayload(resp, proposerID, mode), resp.ProposerSig) {
		return out, fmt.Errorf("proposer sig invalid (node %d)", proposerID)
	}
	dm := ClientRequestDigest(m) // d_m every piece of evidence must carry

	// RankingProtocol has no Accept/Accepted round at all (paper §3.6) — its
	// REPLY never carries ACCEPTED, so its quorum certificate is the finalized
	// ranking set L itself. VerificationProtocol/SelectionProtocol keep the
	// ACCEPTED-based quorum check below.
	if mode == config.ModeRanking {
		if len(resp.Accepted) > 0 {
			return out, fmt.Errorf("ranking reply carries ACCEPTED messages")
		}
		if err := CheckRankingSelection(resp.Answer, proposerID, resp.SeqNum, resp.Attempt, dm,
			resp.Candidates, resp.Rankings, resp.PAgg, nodeKeys, quorum); err != nil {
			return out, fmt.Errorf("ranking selection: %w", err)
		}
		out.Audited = true
		return out, nil
	}
	if len(resp.Rankings) > 0 || len(resp.PAgg) > 0 {
		return out, fmt.Errorf("%s reply carries rankings", mode)
	}
	if mode == config.ModeVerification && len(resp.Candidates) > 0 {
		return out, fmt.Errorf("verification reply carries candidates")
	}

	expectedSolHash := crypto.HashFields([]byte(resp.Answer)) // d_s as this verifier independently computes it from the delivered answer

	// Every ACCEPTED must belong to this round — this protocol, proposer,
	// seq, request, and the one e the ACCEPTED themselves were signed under
	// (REPLY carries none).
	ref := roundRef{protocol: mode, proposerID: proposerID, seqNum: resp.SeqNum, attempt: resp.Attempt, dm: dm,
		epoch: evidenceEpoch(resp.Accepted, nil, nil)}

	var (
		setHash    []byte // candidate-set digest the ACCEPTED commit to, captured from the first one
		hashesSeen bool   // whether setHash has been captured yet
	)
	for _, a := range resp.Accepted {
		pub, ok := nodeKeys[a.NodeId] // this validator's known public key
		if !ok {
			return out, fmt.Errorf("no public key for validator %d", a.NodeId)
		}
		if a.NodeId == proposerID {
			return out, fmt.Errorf("Q_a lists the proposer as a validator")
		}
		if err := ref.checkAccepted(a); err != nil {
			return out, err
		}
		if !bytes.Equal(a.SolutionHash, expectedSolHash) {
			return out, fmt.Errorf("ACCEPTED from node %d has a solution_hash that does not match "+
				"D(answer); the proposer may have substituted the answer", a.NodeId)
		}
		if !hashesSeen {
			setHash, hashesSeen = a.CandidateSetHash, true
		} else if !bytes.Equal(setHash, a.CandidateSetHash) {
			return out, fmt.Errorf("ACCEPTED messages disagree on candidate_set_hash; " +
				"the proposer may have equivocated the candidate set")
		}

		if !replyVerify(pub, acceptedPayload(a), a.Signature) {
			return out, fmt.Errorf("ACCEPTED sig invalid from node %d", a.NodeId)
		}
		out.AcceptedVoters = append(out.AcceptedVoters, a.NodeId)
	}

	// Accept/commit quorum is always a plain count in verification/selection —
	// reputation weight is never part of this decision (see consensus.go's
	// recordAck).
	if total := 1 + len(out.AcceptedVoters); total < quorum { // +1 counts the proposer's implicit self-accept
		return out, fmt.Errorf("insufficient accepts: proposer + %d valid ACCEPTED = %d (need %d)",
			len(out.AcceptedVoters), total, quorum)
	}

	if mode == config.ModeSelection {
		if err := checkSelection(resp.Answer, m.Prompt, setHash, ref, resp.Candidates, nodeKeys, quorum, v); err != nil {
			return out, fmt.Errorf("selection: %w", err)
		}
		out.Audited = true
	}
	return out, nil
}

// checkSelection is the client's own check of a SelectionProtocol REPLY's C
// (paper §3.5): at least quorum candidates, each of this round and signed by
// its author (C is already known to be in node_id order); D(C) is setHash, the
// digest every ACCEPTED in Q_a signed; and the deterministic ranking function
// v over C, with the client's own prompt, puts answer first.
func checkSelection(answer, prompt string, setHash []byte, ref roundRef, candidates []*pb.Prepared,
	nodeKeys map[int32]ed25519.PublicKey, quorum int, v validator.Validator) error {
	if v == nil {
		return fmt.Errorf("no ranking function to re-check the selection with")
	}
	if len(candidates) < quorum {
		return fmt.Errorf("only %d candidates delivered, need %d", len(candidates), quorum)
	}
	if err := verifyCandidateSet(ref, candidates, nodeKeys); err != nil {
		return err
	}
	if !bytes.Equal(candidateSetHash(candidates), setHash) {
		return fmt.Errorf("delivered C is not the candidate set the quorum accepted (D(C) mismatch)")
	}
	answers := make([]string, len(candidates)) // C's answers in node_id order, for Rank
	for i, c := range candidates {
		answers[i] = c.Answer
	}
	if best := answers[v.Rank(prompt, answers)[0]]; best != answer {
		return fmt.Errorf("re-ranking C puts %q first, not the delivered answer", truncate(best, 60))
	}
	return nil
}

// verifyCandidateSet checks that every candidate belongs to round ref and is
// signed by its author, against nodeKeys — the client-side counterpart of
// Node.verifyCandidates.
func verifyCandidateSet(ref roundRef, candidates []*pb.Prepared, nodeKeys map[int32]ed25519.PublicKey) error {
	for _, c := range candidates {
		if err := ref.checkCandidate(c); err != nil {
			return err
		}
		pub, ok := nodeKeys[c.NodeId] // this candidate author's known public key
		if !ok {
			return fmt.Errorf("no public key for candidate author %d", c.NodeId)
		}
		if !replyVerify(pub, candidatePayload(c), c.Signature) {
			return fmt.Errorf("invalid candidate signature from node %d", c.NodeId)
		}
	}
	return nil
}

// BuildReplyPayload encodes the proposer-signed REPLY payload — the paper's
// ⟨REPLY, p, n, c, τc, s, E⟩σp (§3.1), with E per protocol (§3.4–3.6):
//
//	MakePayload("REPLY", Int32(p), Int64(n), Int32(a), c, Int64(τc), answer,
//	  verification: D(Q_a)
//	  selection:    D(C), D(Q_a)
//	  ranking:      D(C), D(L), P_agg)
//
// D(·) is setDigest over the node_id-ordered signed items, P_agg its
// pAggField. msg_type is the bare "REPLY", as in the paper, so the layout
// comes from protocol: the proposer's round's, and to a verifier the type of
// the request the signed (c, τc) names. An unknown protocol gets the
// verification layout, which simply fails to verify.
func BuildReplyPayload(protocol config.ConsensusMode, proposerID int32, seqNum int64, attempt int32, clientID string, timestamp int64, answer string,
	accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked, pAgg []*pb.NodeWeight) []byte {
	return crypto.MakePayload(replyFields(protocol, proposerID, seqNum, attempt, clientID, timestamp, answer,
		accepted, candidates, rankings, pAgg)...)
}

// BuildReplicaReplyPayload encodes the REPLY a replica r builds from the
// COMMIT it holds and signs itself — ⟨REPLY, p, n, a, c, τc, s, E, r⟩σr:
// BuildReplyPayload's fields, then Int32(r). Length-prefixed, so its layout
// can't be mistaken for the proposer's. E's sets are the COMMIT's (Q'_a in
// place of Q_a).
func BuildReplicaReplyPayload(protocol config.ConsensusMode, proposerID int32, seqNum int64, attempt int32, clientID string, timestamp int64, answer string,
	accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked, pAgg []*pb.NodeWeight, replierID int32) []byte {
	fields := replyFields(protocol, proposerID, seqNum, attempt, clientID, timestamp, answer, accepted, candidates, rankings, pAgg)
	return crypto.MakePayload(append(fields, crypto.Int32Bytes(replierID))...)
}

// BuildSoloReplyPayload is the solo baseline's reply (cmd/bench -solo-node: one
// agent, no consensus), signed by the agent r: ⟨REPLY/solo, r, c, τc, d_m, s⟩σr
// — its answer s to the request d_m names. Not a protocol REPLY: no instance,
// no evidence, and its own msg_type (KindSoloReply), so it can't pass for one.
func BuildSoloReplyPayload(agentID int32, m *pb.ClientRequest, answer string) []byte {
	return crypto.MakePayload([]byte(KindSoloReply), crypto.Int32Bytes(agentID), []byte(m.ClientId),
		crypto.Int64Bytes(m.Timestamp), ClientRequestDigest(m), []byte(answer))
}

// CheckSoloReply is the client's check of a solo reply: sig is agent agentID's
// signature, under the PKI's key, over the answer to the client's own request m.
// (The protocol REPLY's check is CheckReplyProof; this is a different message.)
func CheckSoloReply(reg *pki.Registry, agentID int32, m *pb.ClientRequest, answer string, sig []byte) error {
	pub, ok := reg.Node(agentID)
	if !ok {
		return fmt.Errorf("solo agent %d is not in the PKI", agentID)
	}
	if len(sig) == 0 {
		return fmt.Errorf("solo reply from node %d is unsigned", agentID)
	}
	if !crypto.Verify(pub, BuildSoloReplyPayload(agentID, m, answer), sig) {
		return fmt.Errorf("invalid solo reply signature from node %d", agentID)
	}
	return nil
}

// replyFields is the REPLY tuple's fields, as BuildReplyPayload documents.
func replyFields(protocol config.ConsensusMode, proposerID int32, seqNum int64, attempt int32, clientID string, timestamp int64, answer string,
	accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked, pAgg []*pb.NodeWeight) [][]byte {
	fields := [][]byte{
		[]byte(KindReply),
		crypto.Int32Bytes(proposerID),
		crypto.Int64Bytes(seqNum),
		crypto.Int32Bytes(attemptOf(attempt)),
		[]byte(clientID),
		crypto.Int64Bytes(timestamp),
		[]byte(answer),
	}
	switch protocol {
	case config.ModeSelection:
		fields = append(fields, candidateSetHash(candidates), acceptedSetDigest(accepted))
	case config.ModeRanking:
		fields = append(fields, candidateSetHash(candidates), rankingSetDigest(rankings), pAggField(pAgg))
	default:
		fields = append(fields, acceptedSetDigest(accepted))
	}
	return fields
}

// replySignedPayload is the payload resp's signer signed, rebuilt from resp's
// own fields for a request of the given protocol: the replica layout if resp
// names a replier, else the proposer's.
func replySignedPayload(resp *pb.ClientResponse, proposerID int32, protocol config.ConsensusMode) []byte {
	if resp.ReplierId != nil {
		return BuildReplicaReplyPayload(protocol, proposerID, resp.SeqNum, resp.Attempt, resp.ClientId, resp.Timestamp, resp.Answer,
			resp.Accepted, resp.Candidates, resp.Rankings, resp.PAgg, resp.GetReplierId())
	}
	return BuildReplyPayload(protocol, proposerID, resp.SeqNum, resp.Attempt, resp.ClientId, resp.Timestamp, resp.Answer,
		resp.Accepted, resp.Candidates, resp.Rankings, resp.PAgg)
}

// SignReplyForTest re-signs resp as priv would for a request of protocol —
// the proposer's layout, or the replica's if resp names a replier — so tests
// can forge a REPLY the way a Byzantine proposer or replica would.
// Production code must never use it.
func SignReplyForTest(priv ed25519.PrivateKey, resp *pb.ClientResponse, proposerID int32, protocol config.ConsensusMode) []byte {
	return crypto.Sign(priv, replySignedPayload(resp, proposerID, protocol))
}

// CheckRankingSelection re-runs RankingProtocol's aggregation on the client's
// behalf: the paper's promise that "the client and every node [can]
// recompute the aggregation" (§6.2) is only worth anything if the client
// actually checks. This is RankingProtocol's *entire* defense against a lying
// proposer, since it has no Accept/Accepted round (paper §3.6) — see
// CheckReplyProof.
//
// Given the candidates, rankings and P_agg delivered in the REPLY, it
// verifies that:
//   - every candidate and every ranking belongs to this round (PREPARED/ranking
//     and RANKED/ranking msg_types, proposerID, seqNum, d_m, one shared ES)
//     and carries a valid signature from its author, so the proposer invented
//     none of them — each ranking signature already commits to its own
//     candidate-set digest (rankingPayload), so a proposer cannot substitute
//     a cherry-picked subset without every ranking's signature failing;
//   - there are at least `quorum` rankings;
//   - P_agg is exactly the weights the ES the rankings sign certifies for the
//     rankers in L (checkPAgg) — at least 2f+1 rankers signed that ES, and each
//     signs its own ES (never the RANK's), so at least f+1 honest nodes attest
//     it;
//   - re-aggregating with P_agg yields the delivered answer.
//
// nodeKeys must contain the public key of every node that authored a candidate
// or ranking.
func CheckRankingSelection(
	answer string,
	proposerID int32,
	seqNum int64,
	attempt int32,
	dm []byte,
	candidates []*pb.Prepared,
	rankings []*pb.Ranked,
	pAgg []*pb.NodeWeight,
	nodeKeys map[int32]ed25519.PublicKey,
	quorum int,
) error {
	if len(candidates) == 0 || len(rankings) == 0 {
		return fmt.Errorf("no candidates or rankings delivered")
	}
	if len(rankings) < quorum {
		return fmt.Errorf("only %d rankings delivered, need %d", len(rankings), quorum)
	}

	ref := roundRef{protocol: config.ModeRanking, proposerID: proposerID, seqNum: seqNum, attempt: attempt, dm: dm,
		epoch: evidenceEpoch(nil, candidates, rankings)}
	es := rankingsES(rankings) // the ES every ranking must sign, whose GS P_agg is checked against
	if err := verifyCandidateSet(ref, candidates, nodeKeys); err != nil {
		return err
	}
	setHash := candidateSetHash(candidates) // digest the delivered rankings must have been signed against
	for _, r := range rankings {
		if err := ref.checkRanking(r, setHash, es); err != nil {
			return err
		}
		pub, ok := nodeKeys[r.NodeId] // this ranking author's known public key
		if !ok {
			return fmt.Errorf("no public key for ranking author %d", r.NodeId)
		}
		if !replyVerify(pub, rankingPayload(r), r.Signature) {
			return fmt.Errorf("invalid ranking signature from node %d", r.NodeId)
		}
	}
	if err := checkPAgg(pAgg, rankings, es); err != nil {
		return err
	}

	winner, err := aggregateRankings(rankings, candidates, pAggWeights(pAgg)) // this client's own independently re-aggregated winner
	if err != nil {
		return fmt.Errorf("re-aggregation failed: %w", err)
	}
	if got := candidateAnswerByNodeID(candidates, winner); got != answer {
		return fmt.Errorf("re-aggregation selects node %d's answer, not the one delivered", winner)
	}
	return nil
}
