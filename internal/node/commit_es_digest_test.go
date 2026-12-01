package node

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// rankingCommitRoundAt is proposer 0's ranking round 1 bound to epoch e (the
// cluster's own GS): its PREPARE and RANK, both kept by the proposer, and the
// honest COMMIT over L from every node.
func rankingCommitRoundAt(t *testing.T, e uint64) (nodes []*Node, prep *pb.PrepareRequest, rank *pb.RankRequest, full *pb.CommitRequest) {
	t.Helper()
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := &pb.EpochState{Epoch: e, Gs: nodes[0].currentES().Gs}
	m := clientRequestFor(clientID, clientKey, "rank-es-digest", "pick one", config.ModeRanking)
	prep = nodes[0].signPrepare(config.ModeRanking, m, 1, e)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, es, dmOf(m))
	rank = &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), Candidates: candidates, Es: es}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))
	nodes[0].recordPrepare(prep, config.ModeRanking)
	nodes[0].recordRank(rank, m)
	pAgg := pAggFor(rankings, es)
	winner, err := aggregateRankings(rankings, candidates, pAggWeights(pAgg))
	if err != nil {
		t.Fatal(err)
	}
	full = rankingCommit(nodes, m, candidates, rankings, es, pAgg, answerDigest(candidates, winner))
	return nodes, prep, rank, full
}

// withC is the wire COMMIT with C attached whole, so only L's ES is left to fill in.
func withC(full *pb.CommitRequest) *pb.CommitRequest {
	wire := commitWire(full)
	wire.Candidates, wire.CandidatesDigest = full.Candidates, nil
	return wire
}

// storedFull requires node r's one stored COMMIT for (0, 1) to be the full
// one the proposer signed, and returns it.
func storedFull(t *testing.T, r *Node, full *pb.CommitRequest) *pb.CommitRequest {
	t.Helper()
	ev := r.InstanceEvidenceForTest(0, 1)
	if len(ev.Commits) != 1 {
		t.Fatalf("node %d holds %d COMMITs, want 1", r.id, len(ev.Commits))
	}
	got := ev.Commits[0]
	if !proto.Equal(got, full) {
		t.Fatalf("node %d stored a COMMIT other than the full one", r.id)
	}
	if _, err := r.validateCommit(got, ev.ClientRequest); err != nil { // the full check evaluateInstance runs
		t.Fatalf("stored COMMIT does not verify on its own: %v", err)
	}
	return got
}

// The wire COMMIT carries each RANKED's epoch only, plus one ES digest; the
// proposer's own COMMIT keeps every full ES.
func TestCommitWireStripsRankingsES(t *testing.T) {
	_, _, rank, full := rankingCommitRoundAt(t, 0)
	wire := commitWire(full)
	if !bytes.Equal(wire.RankingsEsDigest, esDigest(rank.Es)) {
		t.Fatalf("rankings_es_digest %x, want the round's ES digest", wire.RankingsEsDigest)
	}
	for i, r := range wire.Rankings {
		if len(r.Es.GetGs()) != 0 || r.Es.GetEpoch() != rank.Es.Epoch {
			t.Fatalf("wire RANKED %d carries ES %+v, want epoch %d only", i, r.Es, rank.Es.Epoch)
		}
		if !bytes.Equal(r.Signature, full.Rankings[i].Signature) {
			t.Fatalf("wire RANKED %d changed its signature", i)
		}
	}
	for i, r := range full.Rankings {
		if len(r.Es.GetGs()) == 0 {
			t.Fatalf("commitWire stripped the proposer's own RANKED %d", i)
		}
	}
	if !bytes.Equal(wire.ProposerSig, full.ProposerSig) || len(full.RankingsEsDigest) != 0 {
		t.Fatal("commitWire changed the signature or the proposer's own COMMIT")
	}
}

// A stripped RANKED with its ES put back is the RANKED as signed, field for
// field — a field added to Ranked but not copied by stripRankingsES fails here.
func TestStripRankingsESKeepsSignedFields(t *testing.T) {
	_, _, rank, full := rankingCommitRoundAt(t, 0)
	for i, r := range stripRankingsES(full.Rankings) {
		r.Es = rank.Es
		if !proto.Equal(r, full.Rankings[i]) {
			t.Fatalf("RANKED %d differs from the signed one after stripping and filling in", i)
		}
	}
}

// A replica at the round's epoch fills L's ES in from its own epoch state —
// no RANK needed — every RANKED pointing at one shared ES, and stores the
// full COMMIT.
func TestRankingsESFilledFromOwnState(t *testing.T) {
	nodes, prep, _, full := rankingCommitRoundAt(t, 0)
	ctx := commitCtx(t)
	nodes[1].recordPrepare(prep, config.ModeRanking) // no RANK
	if resp, err := nodes[1].Commit(ctx, withC(full)); err != nil || !resp.Applied {
		t.Fatalf("applied %v, err %v", resp.GetApplied(), err)
	}
	storedFull(t, nodes[1], full)
	held, _ := nodes[1].GetInstance(ctx, &pb.GetInstanceRequest{ProposerId: 0, SeqNum: 1}) // the stored objects, not copies
	shared := nodes[1].ownWireES(0).es                                                     // its own ES, not a RANK's (one may be fetched after applying, completeInstance)
	for i, r := range held.Commits[0].Rankings {
		if r.Es != shared {
			t.Fatalf("stored RANKED %d does not point at the shared ES", i)
		}
	}
}

// A replica with no epoch state for the round's epoch fills L's ES in from
// the RANK it holds.
func TestRankingsESFilledFromRank(t *testing.T) {
	nodes, prep, rank, full := rankingCommitRoundAt(t, 7) // no node is at epoch 7
	ctx := commitCtx(t)
	nodes[2].recordPrepare(prep, config.ModeRanking)
	nodes[2].recordRank(rank, nil)
	if nodes[2].ownWireES(7) != nil {
		t.Fatal("test needs a replica without its own ES for the epoch")
	}
	if resp, err := nodes[2].Commit(ctx, commitWire(full)); err != nil || !resp.Applied {
		t.Fatalf("applied %v, err %v", resp.GetApplied(), err)
	}
	storedFull(t, nodes[2], full)
}

// A replica holding neither the ES nor a RANK of the attempt fetches the RANK
// from the proposer, keeps it as evidence, and fills L's ES in from it.
func TestRankingsESFetchedWhenNotHeld(t *testing.T) {
	nodes, prep, _, full := rankingCommitRoundAt(t, 7)
	ctx := commitCtx(t)
	nodes[3].recordPrepare(prep, config.ModeRanking) // no RANK, no ES for epoch 7
	if resp, err := nodes[3].Commit(ctx, withC(full)); err != nil || !resp.Applied {
		t.Fatalf("applied %v, err %v", resp.GetApplied(), err)
	}
	if ev := nodes[3].InstanceEvidenceForTest(0, 1); len(ev.Ranks) != 1 {
		t.Fatalf("%d RANKs held after the fetch, want 1", len(ev.Ranks))
	}
	storedFull(t, nodes[3], full)
}

// A digest naming an ES nobody holds, or a full ES other than the one the
// digest names, is refused and nothing is stored.
func TestRankingsESWrongDigestRefused(t *testing.T) {
	nodes, prep, rank, full := rankingCommitRoundAt(t, 0)
	ctx := commitCtx(t)
	nodes[1].recordPrepare(prep, config.ModeRanking)
	nodes[1].recordRank(rank, nil)

	unknown := commitWire(full)
	unknown.RankingsEsDigest = crypto.HashFields([]byte("an ES nobody holds"))
	if resp, err := nodes[1].Commit(ctx, unknown); err == nil && resp.Applied {
		t.Fatal("COMMIT naming an unknown ES was applied")
	}
	mismatched := commitWire(full)
	mismatched.Rankings = full.Rankings // full ESs, but not the digest's
	mismatched.RankingsEsDigest = crypto.HashFields([]byte("another digest"))
	if resp, err := nodes[1].Commit(ctx, mismatched); err == nil && resp.Applied {
		t.Fatal("COMMIT whose ES is not its digest's was applied")
	}
	if ev := nodes[1].InstanceEvidenceForTest(0, 1); len(ev.Commits) != 0 {
		t.Fatalf("a refused COMMIT was stored: %d COMMITs", len(ev.Commits))
	}

	nodes[2].recordPrepare(prep, config.ModeRanking) // no RANK: fetches it, still no match, refused
	if resp, err := nodes[2].Commit(ctx, func() *pb.CommitRequest {
		w := commitWire(full)
		w.RankingsEsDigest = unknown.RankingsEsDigest
		return w
	}()); err == nil && resp.Applied {
		t.Fatal("COMMIT naming an unknown ES was applied after fetching the RANK")
	}
	if ev := nodes[2].InstanceEvidenceForTest(0, 1); len(ev.Commits) != 0 {
		t.Fatalf("a refused COMMIT was stored: %d COMMITs", len(ev.Commits))
	}

	if resp, err := nodes[1].Commit(ctx, full); err != nil || !resp.Applied { // the old form, every ES attached
		t.Fatalf("COMMIT carrying every ES: applied %v, err %v", resp.GetApplied(), err)
	}
}

// A proposer that names, by digest, a forged GS it put into its RANK gets the
// COMMIT refused: the forged ES is filled in, and every RANKED's signature —
// over the GS its author really holds — fails.
func TestRankingsESForgedTableRefused(t *testing.T) {
	nodes, prep, rank, full := rankingCommitRoundAt(t, 7)
	ctx := commitCtx(t)
	forged := proto.Clone(rank.Es).(*pb.EpochState)
	forged.Gs[1].Pr += 0.5 // node 1's reputation inflated
	forgedRank := proto.Clone(rank).(*pb.RankRequest)
	forgedRank.Es = forged
	forgedRank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(forgedRank))
	nodes[3].recordPrepare(prep, config.ModeRanking)
	nodes[3].recordRank(forgedRank, nil)

	lie := commitWire(full)
	lie.RankingsEsDigest = esDigest(forged)
	if resp, err := nodes[3].Commit(ctx, lie); err == nil && resp.Applied {
		t.Fatal("COMMIT filled in with a forged GS was applied")
	}
	if ev := nodes[3].InstanceEvidenceForTest(0, 1); len(ev.Commits) != 0 {
		t.Fatalf("a COMMIT with a forged GS was stored: %d COMMITs", len(ev.Commits))
	}
	if st := nodes[3].InstanceStatusForTest(0, 1); bytes.Contains([]byte(st), []byte("COMMITTED")) {
		t.Fatalf("status %s after a refused COMMIT", st)
	}
}
