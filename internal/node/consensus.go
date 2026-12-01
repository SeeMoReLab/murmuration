package node

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// consensusState tracks an in-flight consensus round led by this node.
type consensusState struct {
	label  string               // RequestKey of the client request: (c, τc), for logs and telemetry
	answer string               // the answer being proposed to the cluster
	mode   config.ConsensusMode // which of the three protocols this round runs under

	// Crypto fields set by the proposer before broadcasting.
	seqNum  int64  // this proposer's per-round sequence number
	attempt int32  // the attempt of (p, n) this round is
	dm      []byte // d_m = D(m), binding the round to the client's signed request
	solHash []byte // d_s, binding the round to the proposed answer

	// accept is the signed ACCEPT every peer receives — the same message
	// this proposer keeps as evidence (history.go). equivAccept is only set
	// by the proposer_equivocate test mode: a second, conflicting ACCEPT for
	// the same (p, n), sent to odd-numbered peers.
	accept      *pb.AcceptRequest
	equivAccept *pb.AcceptRequest
	equivVictim int32 // the one peer equivAccept goes to

	// SelectionProtocol: signed candidate answers attached for auditability.
	// RankingProtocol no longer runs through this struct at all — its Accept
	// round was removed (paper §4.3 has no accept phase); see
	// finalizeRankingRound in ranking_consensus.go.
	candidates []*pb.Prepared // the finalized candidate set, nil on VerificationProtocol

	// The client's signed REQUEST, forwarded to validators so they can verify
	// the task was authorized rather than taking the proposer's word for it.
	clientReq *pb.ClientRequest

	epoch uint64 // the epoch e this instance is bound to (paper §4)

	// Reputation (paper §3): nothing is collected here. Rewards and
	// penalties are derived from the round's evidence once a checkpoint
	// epoch certifies it (checkpoint.go). winnerID is the author of the
	// proposed answer (the proposer itself on VerificationProtocol).
	//
	// The accept/commit quorum below is always a plain count of 2f+1 — the
	// paper never weights it in any protocol. Reputation weight is consumed
	// nowhere in this file; RankingProtocol's aggregation
	// (ranking_consensus.go) is the only place it applies at all.
	winnerID int32 // node whose answer was proposed (solution-reward recipient)

	// Wall-clock of everything that ran before this vote round, so telemetry can
	// report the full cost of a round instead of just the BFT part.
	proposeGenMs int64         // ms spent on the proposer's own answer before the accept round (VerificationProtocol only; Selection/Ranking overlap it with Phase 1)
	phase1Ms     int64         // ms spent collecting candidates (SelectionProtocol Phase 1)
	phases       []PhaseTiming // the phases before the accept round
	protoStart   time.Time     // start of the ACCEPT fan-out

	// A validator that refuses the solution sends a signed REJECT; the round
	// ends at 2f+1 ACCEPTED, at enough REJECTs that 2f+1 is out of reach, or
	// at the timeout.
	mu       sync.Mutex     // guards accepts/accepted/rejects/quorumAccepted below
	accepts  int            // ACCEPTED count so far, including the proposer's implicit self-accept
	accepted []*pb.Accepted // signed validator ACCEPTED messages collected so far (Q'_a once t_g ends)
	rejects  []*pb.Reject   // valid signed REJECTs collected so far, one per validator
	// quorumAccepted is Q_a: the ACCEPTED messages held at the moment the
	// count reached 2f+1 — what the REPLY carries. Later arrivals extend
	// accepted only, and reach the COMMIT (Q'_a) after t_g.
	quorumAccepted []*pb.Accepted
	arrivals       []arrival // every peer's answer to the ACCEPT, in arrival order
	quorumBy       int32     // the validator whose ACCEPTED made 2f+1

	done chan *pb.ClientResponse // signaled once quorum is reached
}

// consensusInputs bundles the optional inputs that distinguish
// VerificationProtocol/SelectionProtocol rounds when calling runConsensus.
// RankingProtocol never calls runConsensus (see finalizeRankingRound in
// ranking_consensus.go).
type consensusInputs struct {
	mode       config.ConsensusMode // which protocol this round runs under
	candidates []*pb.Prepared       // SelectionProtocol's finalized candidate set
	// winnerID is the node whose answer is being proposed (solution-reward
	// recipient on commit). The proposer itself on VerificationProtocol.
	winnerID int32
	// clientReq is the client's signed REQUEST, relayed to validators.
	clientReq *pb.ClientRequest
	// epoch is the e this instance is bound to, stamped on every ACCEPT and
	// on the COMMIT.
	epoch uint64
	// Pre-vote phases, for telemetry: the proposer's own generation
	// (verification), or candidate collection and the pick (selection).
	phases []PhaseTiming
}

// runConsensus broadcasts the signed ACCEPT to all peers, waits for a plain
// count of 2f+1 ACCEPTED messages or the timeout, and returns the basic
// ClientResponse along with Q_a, the ACCEPTED messages that made the quorum
// (the REPLY's evidence). Used by VerificationProtocol and SelectionProtocol
// only.
//
// On success it returns as soon as the quorum is in (paper §3.3: the vote
// grace t_g "follows the reply to the client and therefore adds no
// latency"), and the round finishes in the background (finalizeVoteRound):
// t_g, then Q'_a ⊇ Q_a frozen into the COMMIT, the instance closed, and the
// telemetry stored. That background step owns endInstance for a successful
// round, so the caller must not call it. A failed round ends here, with no
// grace — it has no COMMIT and so no reward set to complete.
func (n *Node) runConsensus(ctx context.Context, accept *pb.AcceptRequest, in consensusInputs) (*pb.ClientResponse, []*pb.Accepted, error) {
	label := RequestKey(in.clientReq) // (c, τc), for logs and the pending map

	state := &consensusState{
		label:        label,
		answer:       accept.ProposedAnswer,
		mode:         in.mode,
		seqNum:       accept.SeqNum,
		attempt:      accept.Attempt,
		dm:           accept.RequestDigest,
		solHash:      accept.SolutionHash,
		accept:       accept,
		candidates:   in.candidates,
		clientReq:    in.clientReq,
		epoch:        in.epoch,
		winnerID:     in.winnerID,
		proposeGenMs: phaseWallMs(in.phases, PhasePropose),
		phase1Ms:     phaseWallMs(in.phases, PhasePrepare),
		phases:       in.phases,
		accepts:      1, // proposer counts itself
		done:         make(chan *pb.ClientResponse, 1),
	}

	// Equivocation (test mode): sign a second ACCEPT for the same (p, n) over
	// another answer, for one victim peer. Each peer sees one ACCEPT, so
	// no single node notices; the two only meet in the evidence history
	// (proofs.go), where one PR penalty follows.
	//
	// The conflicting answer is its LLM's wrong one, asked in parallel with its
	// own (generateProposerAnswer); it goes to one victim peer only. No wrong
	// answer, or one equal to its own: no second ACCEPT.
	lie, _ := n.equivLies.LoadAndDelete(equivLieKey(in.clientReq, accept.Attempt))
	if w, _ := lie.(string); w != "" && w != accept.ProposedAnswer && n.equivocates(in.clientReq, accept.Attempt) {
		alt := proto.Clone(accept).(*pb.AcceptRequest) // the conflicting ACCEPT
		alt.ProposedAnswer = w
		alt.SolutionHash = crypto.HashFields([]byte(alt.ProposedAnswer))
		alt.ProposerSig = crypto.Sign(n.privKey, acceptSignedPayload(alt))
		state.equivAccept = alt
		state.equivVictim = n.equivocationVictim()
		nodeLog.Printf("[node %d] BYZANTINE: proposer_equivocate — node %d gets a conflicting ACCEPT", n.id, state.equivVictim)
	}

	n.mu.Lock()
	n.pending[label] = state
	n.mu.Unlock()
	unpend := func() {
		n.mu.Lock()
		delete(n.pending, label)
		n.mu.Unlock()
	}

	timeout := n.roundLeft(ctx, state.mode)                                // what is left of the round's node timeout: the wait for quorum (or enough REJECTs)
	grace := time.Duration(n.cfg.Consensus.VoteGraceMs) * time.Millisecond // t_g: how long after the quorum stragglers may still join Q'_a
	// The ACCEPT sends run under this node's own context, not the round's:
	// on success the round returns at the quorum, and the stragglers' sends
	// must outlive that return by t_g to land in Q'_a. Bounded by the quorum
	// timeout plus t_g, and by Close.
	sendCtx, cancelSends := n.ownContext(timeout + grace)

	// Times the voting round only (fan-out → quorum), excluding the generation
	// and ranking phases: that is the cost the BFT layer adds on top of
	// inference, which is what the overhead metric wants to isolate.
	protoStart := time.Now() // start of the ACCEPT fan-out, for protocol_ms telemetry
	state.protoStart = protoStart

	// Fan-out ACCEPT to all (non-withheld) peers concurrently.
	var wg sync.WaitGroup // tracks the in-flight sendAccept goroutines below
	for peerID, peerClient := range n.targetPeers(in.clientReq, in.mode, state.attempt) {
		wg.Add(1)
		go func(pid int32, pc pb.PBFTNodeClient) {
			defer wg.Done()
			n.sendAccept(sendCtx, pid, pc, state)
		}(peerID, peerClient)
	}

	// Wait for quorum, for enough REJECTs that quorum is out of reach
	// (recordReject), or for the timeout.
	quorumTimer := time.NewTimer(timeout)
	defer quorumTimer.Stop()
	var resp *pb.ClientResponse // the round's outcome, set below by whichever branch fires
	select {
	case resp = <-state.done:
	case <-quorumTimer.C:
	case <-ctx.Done():
	}
	// The decision is made here; anything after this point is bookkeeping, so
	// this is where the protocol cost is measured.
	protoDur := time.Since(protoStart) // wall time of the vote round only, for telemetry

	if resp == nil || !resp.Success {
		if resp == nil {
			cancelSends()
		} else {
			// Ended early on REJECTs: the reply goes now, but the sends still
			// out run to their end, so every validator gets to judge and record
			// its refusal — the evidence a wrong-answer penalty is counted from.
			go func() {
				wg.Wait()
				cancelSends()
			}()
		}
		if resp == nil {
			state.mu.Lock()
			accepts, rejects := state.accepts, len(state.rejects) // snapshot for the timeout error message
			state.mu.Unlock()
			resp = &pb.ClientResponse{
				Success: false,
				Error: fmt.Sprintf("consensus timeout: round timeout %v reached (accepted=%d, rejected=%d, need %d)",
					n.cfg.Consensus.RoundTimeout(state.mode), accepts, rejects, n.cfg.Consensus.Quorum),
			}
		}
		// A failed round earns nothing: rewards come only from a finalized,
		// committed set (paper §3.3). What a failed round leaves behind is
		// evidence — this proposer's signed ACCEPT and PARTIAL status, and each
		// validator's status — from which penalties (e.g. a wrong answer
		// refused by f+1 validators, proofs.go) are derived at checkpoint time.
		n.storeRound(n.buildRoundTelemetry(state, false, protoDur))
		unpend()
		return resp, nil, nil
	}

	state.mu.Lock()
	quorum := make([]*pb.Accepted, len(state.quorumAccepted)) // Q_a, the REPLY's evidence
	copy(quorum, state.quorumAccepted)
	state.mu.Unlock()
	sortAcceptedByNodeID(quorum)

	go func() {
		defer cancelSends()
		defer unpend()
		n.finalizeVoteRound(state, &wg, grace, protoDur)
	}()
	return resp, quorum, nil
}

// finalizeVoteRound is the part of a successful VerificationProtocol/
// SelectionProtocol round that follows the REPLY (paper §3.4/§3.5): wait out
// the vote grace t_g so in-flight honest ACCEPTED still land, freeze
// Q'_a ⊇ Q_a, and COMMIT it — which records the COMMIT in this proposer's own
// history and marks its status COMMITTED (broadcastCommit), so Q'_a, not Q_a,
// is the evidence this node and every replica report at checkpoint time and
// the epoch derives participation rewards from. Only then is the instance
// closed (endInstance) and the round's telemetry stored.
//
// Until the COMMIT is recorded here, this proposer's own status for (p, n) is
// still in progress, so no checkpoint report of its interval can be built
// before Q'_a exists; instanceDeadline covers t_g, so replicas don't settle
// on PARTIAL meanwhile either.
func (n *Node) finalizeVoteRound(state *consensusState, wg *sync.WaitGroup, grace, protoDur time.Duration) {
	// Let in-flight ACCEPTED messages land before freezing Q'_a (paper's t_g).
	// The outcome is already decided and replied; this grace exists so the
	// *reward set* is fair. Without it, whichever honest validator answers
	// third is left out of the quorum and records a zero-reward round — honest
	// nodes drifting down on network luck alone.
	awaitAccepted(wg, grace)

	state.mu.Lock()
	final := make([]*pb.Accepted, len(state.accepted)) // Q'_a: Q_a plus every ACCEPTED that landed during t_g
	copy(final, state.accepted)
	state.mu.Unlock()

	// COMMIT: tell every peer the round resolved, with Q'_a. Its rewards are
	// applied only once a checkpoint epoch certifies this instance (paper
	// §3.3: rewards "take effect only once the evidence of the instance is
	// incorporated into a certified epoch").
	n.broadcastCommit(commitInputs{
		seqNum:     state.seqNum,
		attempt:    state.attempt,
		mode:       state.mode,
		epoch:      state.epoch,
		clientReq:  state.clientReq,
		solHash:    state.solHash,
		accepted:   final,
		candidates: state.candidates,
	})
	n.endInstance(state.seqNum, true)

	rt := n.buildRoundTelemetry(state, true, protoDur) // this round's telemetry record, for the bench harness
	if len(rt.ExcludedCandidates) > 0 {
		nodeLog.Printf("[node %d] req %s: nodes %v contributed no candidate — their models did not "+
			"influence the answer (raise consensus.candidate_grace_ms if this is chronic)",
			n.id, state.label, rt.ExcludedCandidates)
	}
	n.storeRound(rt)
}

// awaitAccepted waits for the ACCEPT fan-out to finish, giving up after grace.
func awaitAccepted(wg *sync.WaitGroup, grace time.Duration) {
	if grace <= 0 {
		return
	}
	settled := make(chan struct{}) // closed once every sendAccept goroutine has returned
	go func() {
		wg.Wait()
		close(settled)
	}()
	timer := time.NewTimer(grace) // fires if the fan-out hasn't settled within the grace window
	defer timer.Stop()
	select {
	case <-settled:
	case <-timer.C:
	}
}

// sendAccept sends an AcceptRequest to one peer and records its ACCEPTED, if
// it sends one. A peer that does not accept answers with an error instead —
// indistinguishable here from a transport error or a slow peer, and just as
// uncounted: the round is decided by 2f+1 ACCEPTED or by time.
func (n *Node) sendAccept(ctx context.Context, peerID int32, peerClient pb.PBFTNodeClient, state *consensusState) {
	var setHash []byte // D(C) the ACCEPT signs; empty on VerificationProtocol
	if state.mode == config.ModeSelection {
		setHash = candidateSetHash(state.candidates)
	}
	msg := state.accept // the signed ACCEPT this peer receives
	if state.equivAccept != nil && peerID == state.equivVictim {
		msg = state.equivAccept
	}
	resp, err := peerClient.Accept(ctx, msg) // this peer's ACCEPTED, or its REJECT
	at := time.Now()                         // when its answer arrived, for PhaseTiming
	if err == nil && resp.GetReject() != nil {
		n.recordArrival(state, peerID, at, false)
		if n.validatePeerReject(peerID, resp.Reject, state, setHash) {
			nodeLog.Printf("[node %d] peer %d REJECTED req %s (%s)", n.id, peerID, state.label, resp.Reject.MsgType)
			n.recordReject(state, resp.Reject)
		}
		return
	}
	a := resp.GetAccepted() // this peer's ACCEPTED
	if err == nil && a == nil {
		err = fmt.Errorf("empty Accept reply")
	}
	if err != nil {
		n.recordArrival(state, peerID, at, false)
		// Context cancellation is expected when quorum is already reached; don't log it.
		if ctx.Err() == nil {
			nodeLog.Printf("[node %d] peer %d sent no ACCEPTED for req %s: %v", n.id, peerID, state.label, err)
		}
		// No penalty: a node that does not accept, or does not answer, just
		// misses the finalized set and earns nothing. §2 reserves penalties for
		// detected malice, not disagreement or unavailability.
		return
	}

	nodeLog.Printf("[node %d] peer %d ACCEPTED req %s", n.id, peerID, state.label)

	if !n.validatePeerAccepted(peerID, a, state, setHash) {
		// Forged signature, spoofed id, a signature over a candidate set we
		// never sent, or over a different ES: ignored. It is not penalized —
		// nobody else can verify that this peer sent it, so it is not
		// transferable evidence a checkpoint epoch could certify.
		n.recordArrival(state, peerID, at, false)
		return
	}
	n.recordArrival(state, peerID, at, true)
	// An authentic ACCEPTED earns nothing here: rewards are derived from the
	// finalized quorum when the round resolves, so every replica applying the
	// COMMIT computes the same numbers.
	n.recordAck(state, a)
}

// validatePeerAccepted reports whether a peer's ACCEPTED is well-formed and
// authentically signed. False means ignore it entirely, so a peer sending
// garbage cannot sway quorum.
//
// It checks that the node id is not spoofed; that the ACCEPTED belongs to
// this round — its msg_type is ACCEPTED/<this protocol>, and it names this
// proposer, seq_num, d_m and the round's ES (an honest validator answers only
// when its ES matches, and signs exactly the ES it was sent); that it accepts
// this round's solution and exactly the candidate set we sent (setHash, empty
// on VerificationProtocol); and that the signature verifies. An unknown peer
// key skips the signature check with a warning, as on the verifier side.
func (n *Node) validatePeerAccepted(peerID int32, a *pb.Accepted, state *consensusState, setHash []byte) bool {
	// drop logs why a is ignored (stderr and the message log) and rejects it.
	drop := func(format string, args ...any) bool {
		reason := fmt.Errorf(format, args...) // why this ACCEPTED is ignored
		nodeLog.Printf("[node %d] %v — ignoring", n.id, reason)
		n.logReject(KindAccepted, nodeLabel(peerID), n.id, state.seqNum, reason)
		return false
	}
	if a.NodeId != peerID {
		return drop("ACCEPTED from peer %d claims node_id=%d (spoof attempt)", peerID, a.NodeId)
	}
	ref := roundRef{protocol: state.mode, proposerID: n.id, seqNum: state.seqNum, attempt: state.attempt, dm: state.dm, epoch: state.epoch}
	if err := ref.checkAccepted(a); err != nil {
		return drop("%v", err)
	}
	if !bytes.Equal(a.SolutionHash, state.solHash) {
		return drop("ACCEPTED from peer %d has mismatched solution_hash", peerID)
	}
	if len(a.Signature) == 0 {
		return drop("ACCEPTED from peer %d carries no signature", peerID)
	}

	// On SelectionProtocol rounds the ACCEPTED commits to a hash of the
	// candidate set the validator saw, and the proposer knows the canonical set
	// it sent, so an ACCEPTED signed over any other set is rejected. On
	// VerificationProtocol the hash must be empty.
	if !bytes.Equal(a.CandidateSetHash, setHash) {
		return drop("ACCEPTED from peer %d has candidate_set_hash mismatch", peerID)
	}

	peerPubKey, ok := n.getPeerKey(peerID) // this peer's known public key, if we have it
	if !ok {
		nodeLog.Printf("[node %d] WARNING: no public key for peer %d, skipping ACCEPTED sig check", n.id, peerID)
		return true
	}
	if !n.verify(peerPubKey, acceptedPayload(a), a.Signature) {
		return drop("INVALID ACCEPTED signature from peer %d for req %s", peerID, state.label)
	}
	return true
}

// validatePeerReject reports whether a peer's REJECT is authentic and refuses
// exactly this round's solution: its node id is the peer's, its msg_type is
// the REJECT this protocol has (REJECT/WRONG_ANSWER, REJECT/WRONG_SELECTION),
// it names this proposer, seq, attempt, d_m and ES, the solution hash we
// proposed and the candidate set we sent, and its signature verifies. Anything
// else is ignored — counted as nothing.
func (n *Node) validatePeerReject(peerID int32, r *pb.Reject, state *consensusState, setHash []byte) bool {
	drop := func(format string, args ...any) bool {
		reason := fmt.Errorf(format, args...) // why this REJECT is ignored
		nodeLog.Printf("[node %d] %v — ignoring", n.id, reason)
		n.logReject(KindReject, nodeLabel(peerID), n.id, state.seqNum, reason)
		return false
	}
	switch protocol, err := rejectProtocolOf(r.MsgType); {
	case r.NodeId != peerID:
		return drop("REJECT from peer %d claims node_id=%d (spoof attempt)", peerID, r.NodeId)
	case err != nil:
		return drop("REJECT from peer %d: %v", peerID, err)
	case protocol != state.mode:
		return drop("REJECT from peer %d is %s, this round is %s", peerID, r.MsgType, state.mode)
	case r.ProposerId != n.id || r.SeqNum != state.seqNum || attemptOf(r.Attempt) != attemptOf(state.attempt):
		return drop("REJECT from peer %d names another round", peerID)
	case !bytes.Equal(r.RequestDigest, state.dm) || r.Epoch != state.epoch:
		return drop("REJECT from peer %d names another request or epoch state", peerID)
	case !bytes.Equal(r.SolutionHash, state.solHash) || !bytes.Equal(r.CandidateSetHash, setHash):
		return drop("REJECT from peer %d refuses another solution or candidate set", peerID)
	}
	pub, ok := n.getPeerKey(peerID) // this peer's public key
	if !ok || !n.verify(pub, rejectPayload(r), r.Signature) {
		return drop("INVALID REJECT signature from peer %d for req %s", peerID, state.label)
	}
	return true
}

// recordReject registers one REJECT, at most one per validator, and ends the
// round once quorum is out of reach: with N nodes, more than N − (2f+1)
// REJECTs — f+1 at N = 3f+1 — leave fewer than 2f+1 nodes that could still
// accept, the proposer included. f Byzantine REJECTs alone can't end an
// honest round. A round already at quorum is unaffected.
func (n *Node) recordReject(state *consensusState, r *pb.Reject) {
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, have := range state.rejects {
		if have.NodeId == r.NodeId {
			return
		}
	}
	state.rejects = append(state.rejects, r)
	if len(state.rejects) == len(n.cfg.Nodes)-n.cfg.Consensus.Quorum+1 && state.quorumAccepted == nil {
		n.noteRejectedEnd(state.label, append([]*pb.Reject(nil), state.rejects...)) // once, before done: the round's runner reads it once the attempt has ended
		select {
		case state.done <- &pb.ClientResponse{Success: false,
			Error: fmt.Sprintf("rejected by %d validators (%s): %d ACCEPTED out of reach",
				len(state.rejects), r.MsgType, n.cfg.Consensus.Quorum)}:
		default:
		}
	}
}

// recordAck registers one ACCEPTED and signals done once a plain count of
// n.cfg.Consensus.Quorum (2f+1) is reached, the proposer's implicit
// self-accept included. This is the paper's accept quorum for
// VerificationProtocol and SelectionProtocol (§4.1, §4.2): reputation weight
// plays no role here — the same rule commit.go's validateCommit re-checks on
// the replica side. There is no failure signal: a round that cannot reach
// quorum ends at the timeout in runConsensus.
func (n *Node) recordAck(state *consensusState, a *pb.Accepted) {
	state.mu.Lock()
	defer state.mu.Unlock()

	state.accepts++
	state.accepted = append(state.accepted, a)

	if state.accepts >= n.cfg.Consensus.Quorum && state.quorumAccepted == nil {
		// The 2f+1st accept: freeze Q_a for the REPLY and signal the decision.
		state.quorumBy = a.NodeId
		state.quorumAccepted = make([]*pb.Accepted, len(state.accepted))
		copy(state.quorumAccepted, state.accepted)
		select {
		case state.done <- &pb.ClientResponse{Answer: state.answer, Success: true}:
		default:
		}
	}
}

// recordArrival notes when peer's answer to the ACCEPT arrived, for PhaseTiming.
func (n *Node) recordArrival(state *consensusState, peer int32, at time.Time, valid bool) {
	state.mu.Lock()
	defer state.mu.Unlock()
	state.arrivals = append(state.arrivals, arrival{node: peer, at: at, valid: valid})
}
