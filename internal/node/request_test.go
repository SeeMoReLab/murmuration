package node

import (
	"bytes"
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// Only an instance's first message carries the client request m — the
// PREPARE (selection, ranking) or the ACCEPT (verification), as in the
// paper's tuples. ACCEPT/selection, RANK and COMMIT carry none: a node takes
// m from its own record of (p, n), and one that never saw the first message
// fetches it from the proposer (requestOrFetch).

// selectionAccept returns proposer 0's PREPARE and its ACCEPT/selection for
// seq over a sorted C, picking the candidate the validator ranks first, so
// an honest validator accepts it.
func selectionAccept(nodes []*Node, m *pb.ClientRequest, seq int64, es *pb.EpochState) (*pb.PrepareRequest, *pb.AcceptRequest) {
	prep := nodes[0].signPrepare(config.ModeSelection, m, seq, es.Epoch)
	ref := roundRef{config.ModeSelection, 0, seq, dmOf(m), es.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a short one"),
		nodes[1].ownCandidate(ref, "a much longer and more complete answer"), nodes[2].ownCandidate(ref, "mid length answer")}
	answers := []string{cands[0].Answer, cands[1].Answer, cands[2].Answer}
	order := nodes[0].validator.Rank(m.Prompt, answers)
	return prep, nodes[0].signAccept(config.ModeSelection, m, seq, answers[order[0]], cands, es.Epoch)
}

// A validator that got the PREPARE judges an ACCEPT/selection with the m the
// PREPARE brought; one that missed it fetches the PREPARE from the proposer,
// keeps it as evidence, and judges the same way.
func TestSelectionAcceptTakesMFromThePrepare(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "sel-m", "summarize the plot", config.ModeSelection)
	prep, acc := selectionAccept(nodes, m, 1, es)
	if acc.ClientRequest != nil {
		t.Fatal("ACCEPT/selection carries m")
	}
	nodes[0].recordPrepare(prep, config.ModeSelection) // the proposer keeps its own first message

	// Node 1 got the PREPARE.
	nodes[1].recordPrepare(prep, config.ModeSelection)
	if err := gateAccept(nodes[1], acc); err != nil {
		t.Fatalf("validator holding the PREPARE refused the ACCEPT: %v", err)
	}

	// Node 3 did not: it fetches the PREPARE (and m) from proposer 0.
	if err := gateAccept(nodes[3], acc); err != nil {
		t.Fatalf("validator missing the PREPARE refused the ACCEPT: %v", err)
	}
	ev := nodes[3].InstanceEvidenceForTest(0, 1)
	if len(ev.Prepares) != 1 || !bytes.Equal(dmOf(ev.ClientRequest), dmOf(m)) {
		t.Fatalf("fetched PREPARE not kept as evidence: %d PREPAREs, m %v", len(ev.Prepares), ev.ClientRequest)
	}
}

// When the proposer won't supply the first message, the validator can't
// tell what was asked: it stays silent and records PARTIAL ("no_request") —
// never a penalty — but keeps the signed ACCEPT as evidence.
func TestSelectionAcceptWithoutPrepareStaysSilent(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "sel-none", "summarize the plot", config.ModeSelection)
	prep, acc := selectionAccept(nodes, m, 1, es)
	nodes[0].recordPrepare(prep, config.ModeSelection)
	nodes[0].SetRefuseGetInstanceForTest(true)

	if err := gateAccept(nodes[2], acc); err == nil {
		t.Fatal("validator with no way to get m accepted")
	}
	ev := nodes[2].InstanceEvidenceForTest(0, 1)
	if ev.Status != pb.Status_STATUS_PARTIAL || ev.Detail != "no_request" || len(ev.Accepts) != 1 {
		t.Fatalf("want PARTIAL (no_request) with the ACCEPT kept, got %v (%q), %d ACCEPTs", ev.Status, ev.Detail, len(ev.Accepts))
	}
}

// A RANK carries no m either: a validator that missed the PREPARE fetches it,
// and its reply is the self-contained Ranked — p, n, d_m and D(C) on the
// wire — which the proposer's validRanking accepts as is and drops if any of
// them is not this round's.
func TestRankFetchesPrepareAndRepliesSelfContained(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "rank-m", "pick one", config.ModeRanking)
	prep := nodes[0].signPrepare(config.ModeRanking, m, 1, es.Epoch)
	nodes[0].recordPrepare(prep, config.ModeRanking)
	ref := roundRef{config.ModeRanking, 0, 1, dmOf(m), es.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "bb"), nodes[2].ownCandidate(ref, "ccc")}
	rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), Candidates: cands, Es: es}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r, err := nodes[3].Rank(ctx, rank)
	if err != nil {
		t.Fatalf("validator missing the PREPARE refused the RANK: %v", err)
	}
	setHash := candidateSetHash(cands)
	if r.ProposerId != 0 || r.SeqNum != 1 || !bytes.Equal(r.RequestDigest, dmOf(m)) || !bytes.Equal(r.CandidateSetHash, setHash) {
		t.Fatalf("RANKED reply is missing signed fields: %+v", r)
	}
	if _, err := nodes[0].validRanking(r, ref, setHash, es); err != nil {
		t.Fatalf("proposer dropped a genuine RANKED: %v", err)
	}
	r.SeqNum = 2 // signed for another instance
	if _, err := nodes[0].validRanking(r, ref, setHash, es); err == nil {
		t.Fatal("proposer kept a RANKED of another instance")
	}

	// PREPARED likewise: the reply is the signed Prepared.
	c := nodes[1].buildPrepared(prep, config.ModeRanking, "bb")
	if _, err := nodes[0].validCandidate(c, ref); err != nil {
		t.Fatalf("proposer dropped a genuine PREPARED: %v", err)
	}
	c.RequestDigest = dmOf(clientRequestFor(clientID, clientKey, "rank-other", "pick one", config.ModeRanking))
	if _, err := nodes[0].validCandidate(c, ref); err == nil {
		t.Fatal("proposer kept a PREPARED for another request")
	}
}

// A validator answers a RANK of its own e and signs its own ES into the
// RANKED, never the RANK's: a GS the proposer forged under the right e never
// reaches L, so P_agg is still checked against the certified GS.
func TestRankedSignsOwnES(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	forged := withGS(es, func(gs []*pb.NodeCheckpoint) { gs[0].Pr = 2 }) // same e, a shaded GS
	m := clientRequestFor(clientID, clientKey, "rank-forged", "pick one", config.ModeRanking)
	prep := nodes[0].signPrepare(config.ModeRanking, m, 1, es.Epoch)
	nodes[0].recordPrepare(prep, config.ModeRanking)
	ref := roundRef{config.ModeRanking, 0, 1, dmOf(m), es.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "bb"), nodes[2].ownCandidate(ref, "ccc")}
	rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), Candidates: cands, Es: forged}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r, err := nodes[3].Rank(ctx, rank)
	if err != nil {
		t.Fatalf("validator at the RANK's e refused it: %v", err)
	}
	if !sameES(r.Es, nodes[3].currentES()) || sameES(r.Es, forged) {
		t.Fatal("RANKED should sign the validator's own ES, not the RANK's")
	}
	if _, err := nodes[0].validRanking(r, ref, candidateSetHash(cands), forged); err == nil {
		t.Fatal("a RANKED under another GS should not bind to the forged ES")
	}
}

// consensus.epoch_lag x: a proposer at e binds its rounds to max(e − x, 0),
// a node answers e from its own e − 2x to its own e in every protocol —
// never a later one — and a validator signs its own GS of the RANK's e into
// its RANKED, never the RANK's.
func TestEpochLag(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	genesis := nodes[0].currentES() // e = 0
	r := nodes[3]
	setEpoch := func(e uint64) {
		r.esMu.Lock()
		r.es.epoch = e
		r.esMu.Unlock()
	}

	setEpoch(5)
	r.cfg.Consensus.EpochLag = 0
	if !r.epochAcceptable(5) || r.epochAcceptable(4) || r.epochAcceptable(6) {
		t.Fatal("lag 0: only a node's own e may pass")
	}
	r.cfg.Consensus.EpochLag = 1
	for e, want := range map[uint64]bool{2: false, 3: true, 4: true, 5: true, 6: false} {
		if got := r.epochAcceptable(e); got != want {
			t.Fatalf("lag 1, own e 5, message at e %d: accepted %v, want %v", e, got, want)
		}
	}

	setEpoch(1)
	if b := r.boundES(); !sameES(b, genesis) {
		t.Fatalf("lag 1, own e 1: bound to e %d, want genesis", b.Epoch)
	}
	r.cfg.Consensus.EpochLag = 3
	if b := r.boundES(); !sameES(b, genesis) {
		t.Fatalf("lag 3, own e 1: bound to e %d, want genesis (max(e − x, 0))", b.Epoch)
	}
	r.cfg.Consensus.EpochLag = 1

	// A validator one epoch past the RANK's e answers it, signing its own
	// genesis GS — not the GS the proposer forged into the RANK.
	forged := withGS(genesis, func(gs []*pb.NodeCheckpoint) { gs[0].Pr = 2 })
	rankFor := func(label string, seq int64, es *pb.EpochState) (*pb.RankRequest, []*pb.Prepared) {
		m := clientRequestFor(clientID, clientKey, label, "pick one", config.ModeRanking)
		prep := nodes[0].signPrepare(config.ModeRanking, m, seq, es.Epoch)
		nodes[0].recordPrepare(prep, config.ModeRanking)
		ref := roundRef{config.ModeRanking, 0, seq, dmOf(m), es.Epoch, 1}
		cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "bb"), nodes[2].ownCandidate(ref, "ccc")}
		rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: seq,
			RequestDigest: dmOf(m), Candidates: cands, Es: es}
		rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))
		return rank, cands
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rank, _ := rankFor("rank-lag", 1, forged)
	got, err := r.Rank(ctx, rank)
	if err != nil {
		t.Fatalf("lag 1: validator one epoch ahead refused the RANK: %v", err)
	}
	if !sameES(got.Es, genesis) || sameES(got.Es, forged) {
		t.Fatal("RANKED should sign the validator's own GS of the RANK's e, not the RANK's")
	}

	// A RANK bound to an epoch this validator hasn't reached is refused.
	setEpoch(0)
	ahead := proto.Clone(genesis).(*pb.EpochState)
	ahead.Epoch = 1
	rank, _ = rankFor("rank-ahead", 2, ahead)
	short, cancelShort := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelShort()
	if _, err := r.Rank(short, rank); err == nil {
		t.Fatal("a RANK bound to a later epoch than the validator's must be refused")
	}
	if got := r.EpochMismatches()[string(config.ModeRanking)]; got != 1 {
		t.Fatalf("ranking es_mismatch count %d, want 1", got)
	}
}

// A COMMIT carries no m: a replica that never saw the round fetches the
// first message from the proposer, then applies the COMMIT — recording
// (c, τc) as applied. If the proposer won't supply it, the COMMIT is
// answered with an error (so the proposer retries) and nothing is applied.
func TestCommitFetchesFirstMessage(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	commitFor := func(label string) (*pb.ClientRequest, *pb.CommitRequest) {
		m := clientRequestFor(clientID, clientKey, label, "what is 6*7", config.ModeVerification)
		seq := int64(len(label)) // distinct per call below
		a := nodes[0].signAccept(config.ModeVerification, m, seq, "42", nil, es.Epoch)
		nodes[0].recordAccept(a, config.ModeVerification) // the proposer's own first message
		accepted := func(id int32) *pb.Accepted {
			x := &pb.Accepted{MsgType: MsgType(KindAccepted, config.ModeVerification), NodeId: id, ProposerId: 0, SeqNum: seq,
				RequestDigest: a.RequestDigest, SolutionHash: a.SolutionHash, Epoch: es.Epoch}
			x.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(x))
			return x
		}
		c := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeVerification), ProposerId: 0, SeqNum: seq,
			RequestDigest: a.RequestDigest, SolutionHash: a.SolutionHash, Epoch: es.Epoch,
			Accepted: []*pb.Accepted{accepted(2), accepted(3)}}
		c.ProposerSig = SignCommitForTest(nodes[0].privKey, c)
		return m, c
	}

	m, c := commitFor("commit-fetched")
	resp, err := nodes[1].Commit(context.Background(), c)
	if err != nil || !resp.Applied {
		t.Fatalf("COMMIT to a replica that never saw the round: applied=%v err=%v", resp.GetApplied(), err)
	}
	if !nodes[1].requestApplied(m) {
		t.Fatal("(c, τc) not recorded as applied")
	}
	if ev := nodes[1].InstanceEvidenceForTest(0, c.SeqNum); len(ev.Accepts) != 1 || ev.Status != pb.Status_STATUS_COMMITTED {
		t.Fatalf("want the fetched ACCEPT kept and COMMITTED, got %d ACCEPTs, %v", len(ev.Accepts), ev.Status)
	}

	nodes[0].SetRefuseGetInstanceForTest(true)
	m2, c2 := commitFor("commit-unfetchable")
	if resp, err := nodes[1].Commit(context.Background(), c2); err == nil || resp.GetApplied() {
		t.Fatalf("COMMIT with no way to get m: applied=%v err=%v, want an error", resp.GetApplied(), err)
	}
	if nodes[1].requestApplied(m2) {
		t.Fatal("(c, τc) recorded for a COMMIT that was not applied")
	}
}

// A record keeps only the m its own d_m names: a conflicting first message
// for the same (p, n) over another request is stored as evidence, but its m
// doesn't replace the record's.
func TestRecordKeepsOnlyItsOwnRequest(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "own", "what is 6*7", config.ModeVerification)
	other := clientRequestFor(clientID, clientKey, "other", "what is 6*7", config.ModeVerification)
	r := nodes[1]
	r.recordAccept(nodes[0].signAccept(config.ModeVerification, m, 1, "42", nil, es.Epoch), config.ModeVerification)
	if got := r.recordAccept(nodes[0].signAccept(config.ModeVerification, other, 1, "42", nil, es.Epoch), config.ModeVerification); got != recordConflict {
		t.Fatalf("conflicting ACCEPT: got %v, want conflict", got)
	}
	if ev := r.InstanceEvidenceForTest(0, 1); len(ev.Accepts) != 2 || !bytes.Equal(dmOf(ev.ClientRequest), dmOf(m)) {
		t.Fatalf("record's m replaced or conflict not kept: %d ACCEPTs, m τc=%d", len(ev.Accepts), ev.ClientRequest.GetTimestamp())
	}
}
