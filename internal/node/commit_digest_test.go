package node

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// selectionCommitRound is proposer 0's selection round 1: its PREPARE and
// ACCEPT (both kept by the proposer) and the COMMIT with Q'_a from nodes 1, 2.
func selectionCommitRound(t *testing.T) (nodes []*Node, prep *pb.PrepareRequest, acc *pb.AcceptRequest, full *pb.CommitRequest) {
	t.Helper()
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "sel-digest", "summarize the plot", config.ModeSelection)
	prep, acc = selectionAccept(nodes, m, 1, es)
	nodes[0].recordPrepare(prep, config.ModeSelection)
	nodes[0].recordAccept(acc, config.ModeSelection)
	setHash := candidateSetHash(acc.Candidates)
	full = &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeSelection), ProposerId: 0, SeqNum: 1,
		RequestDigest: acc.RequestDigest, SolutionHash: crypto.HashFields([]byte(acc.ProposedAnswer)), Epoch: acc.Epoch,
		Candidates: acc.Candidates,
		Accepted:   []*pb.Accepted{nodes[1].buildAccepted(acc, config.ModeSelection, setHash), nodes[2].buildAccepted(acc, config.ModeSelection, setHash)}}
	full.ProposerSig = SignCommitForTest(nodes[0].privKey, full)
	return nodes, prep, acc, full
}

func commitCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// The wire COMMIT names C by its digest and keeps the proposer's signature.
func TestCommitWireCarriesDigestNotCandidates(t *testing.T) {
	_, _, acc, full := selectionCommitRound(t)
	wire := commitWire(full)
	if len(wire.Candidates) != 0 || !bytes.Equal(wire.CandidatesDigest, candidateSetHash(acc.Candidates)) {
		t.Fatalf("wire COMMIT: %d candidates, digest %x", len(wire.Candidates), wire.CandidatesDigest)
	}
	if !bytes.Equal(wire.ProposerSig, full.ProposerSig) || len(full.Candidates) != len(acc.Candidates) {
		t.Fatal("commitWire changed the signature or the proposer's own COMMIT")
	}
	verif := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeVerification)}
	if commitWire(verif) != verif {
		t.Fatal("a COMMIT with no C should go out as is")
	}
}

// A replica holding the ACCEPT fills C in from it, applies the COMMIT and
// stores the full one; one that missed the ACCEPT fetches it from the
// proposer first, and keeps it as evidence.
func TestDigestCommitHydratesOrFetchesC(t *testing.T) {
	nodes, prep, acc, full := selectionCommitRound(t)
	ctx := commitCtx(t)

	nodes[1].recordPrepare(prep, config.ModeSelection)
	nodes[1].recordAccept(acc, config.ModeSelection)
	if resp, err := nodes[1].Commit(ctx, commitWire(full)); err != nil || !resp.Applied {
		t.Fatalf("replica holding the ACCEPT: applied %v, err %v", resp.GetApplied(), err)
	}
	ev := nodes[1].InstanceEvidenceForTest(0, 1)
	if len(ev.Commits) != 1 || len(ev.Commits[0].Candidates) != len(acc.Candidates) || len(ev.Commits[0].CandidatesDigest) != 0 {
		t.Fatalf("stored COMMIT should be the full one, got %+v", ev.Commits)
	}

	nodes[3].recordPrepare(prep, config.ModeSelection) // no ACCEPT
	if resp, err := nodes[3].Commit(ctx, commitWire(full)); err != nil || !resp.Applied {
		t.Fatalf("replica missing the ACCEPT: applied %v, err %v", resp.GetApplied(), err)
	}
	if ev := nodes[3].InstanceEvidenceForTest(0, 1); len(ev.Accepts) != 1 || len(ev.Commits) != 1 || len(ev.Commits[0].Candidates) != len(acc.Candidates) {
		t.Fatalf("after the fetch: %d ACCEPTs, %d COMMITs", len(ev.Accepts), len(ev.Commits))
	}
}

// A digest naming a set nobody holds, or attached candidates that are not the
// set the digest names, is refused and nothing is stored.
func TestDigestCommitRefusedWithoutMatchingC(t *testing.T) {
	nodes, prep, acc, full := selectionCommitRound(t)
	ctx := commitCtx(t)
	nodes[2].recordPrepare(prep, config.ModeSelection)
	nodes[2].recordAccept(acc, config.ModeSelection)

	unknown := commitWire(full)
	unknown.CandidatesDigest = crypto.HashFields([]byte("a set nobody holds"))
	if _, err := nodes[2].Commit(ctx, unknown); err == nil {
		t.Fatal("COMMIT naming an unknown candidate set was applied")
	}
	mismatched := commitWire(full)
	mismatched.Candidates = acc.Candidates
	mismatched.CandidatesDigest = crypto.HashFields([]byte("another digest"))
	if resp, err := nodes[2].Commit(ctx, mismatched); err != nil || resp.Applied { // refused as invalid: acked, not retried
		t.Fatalf("COMMIT whose C is not its digest's: applied %v, err %v", resp.GetApplied(), err)
	}
	if ev := nodes[2].InstanceEvidenceForTest(0, 1); len(ev.Commits) != 0 {
		t.Fatalf("a refused COMMIT was stored: %d COMMITs", len(ev.Commits))
	}

	if resp, err := nodes[2].Commit(ctx, full); err != nil || !resp.Applied { // the old form, C attached
		t.Fatalf("COMMIT carrying C: applied %v, err %v", resp.GetApplied(), err)
	}
}

// A ranking COMMIT sent with C as its digest is filled in from the RANK, and
// its aggregation lie is still refused with a signed REJECT/WRONG_AGGREGATION.
func TestDigestRankingCommitLieStillCaught(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	ctx := commitCtx(t)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "rank-digest", "pick one", config.ModeRanking)
	prep := nodes[0].signPrepare(config.ModeRanking, m, 1, es.Epoch)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, es, dmOf(m))
	rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), Candidates: candidates, Es: es}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))
	for _, nd := range nodes[:2] {
		nd.recordPrepare(prep, config.ModeRanking)
		nd.recordRank(rank, m)
	}
	pAgg := pAggFor(rankings, es)
	winner, err := aggregateRankings(rankings, candidates, pAggWeights(pAgg))
	if err != nil {
		t.Fatal(err)
	}
	lie := rankingCommit(nodes, m, candidates, rankings, es, pAgg, answerDigest(candidates, byzPickNonWinner(candidates, winner)))

	resp, err := nodes[1].Commit(ctx, commitWire(lie))
	if err != nil || resp.Applied || resp.Reject == nil {
		t.Fatalf("aggregation lie sent with C as a digest: applied %v, reject %v, err %v", resp.GetApplied(), resp.GetReject() != nil, err)
	}
	if !bytes.Equal(resp.Reject.CandidateSetHash, candidateSetHash(candidates)) {
		t.Fatal("REJECT/WRONG_AGGREGATION signed over a different D(C)")
	}
	if st := nodes[1].InstanceStatusForTest(0, 1); !strings.Contains(st, "INVALID_COMMIT") {
		t.Fatalf("status %s, want INVALID_COMMIT", st)
	}
}
