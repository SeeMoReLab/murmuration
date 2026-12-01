package node

import (
	"strings"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"

	"google.golang.org/protobuf/proto"
)

// reuseRound is one ranking round's COMMIT for proposer 0, as replica sees it.
type reuseRound struct {
	nodes      []*Node
	replica    *Node
	m          *pb.ClientRequest
	candidates []*pb.Prepared
	rankings   []*pb.Ranked
}

func newReuseRound(t *testing.T) *reuseRound {
	t.Helper()
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, ClientRequestDigest(m))
	return &reuseRound{nodes: nodes, replica: nodes[1], m: m, candidates: candidates, rankings: rankings}
}

// commit signs a ranking COMMIT over the round's (possibly altered) sets.
func (r *reuseRound) commit() *pb.CommitRequest {
	req := &pb.CommitRequest{
		ProposerId:    0,
		SeqNum:        1,
		RequestDigest: ClientRequestDigest(r.m),
		MsgType:       MsgType(KindCommit, config.ModeRanking),
		Candidates:    r.candidates,
		Rankings:      r.rankings,
		Epoch:         esA.Epoch,
		PAgg:          pAggFor(r.rankings, esA),
		SolutionHash:  crypto.HashFields([]byte("winner")),
	}
	req.ProposerSig = SignCommitForTest(r.nodes[0].privKey, req)
	return req
}

// marks is what the replica would hold after verifying this round's RANK and signing its RANKED.
func (r *reuseRound) marks() *verifiedInfo {
	own := r.ownRanking()
	return &verifiedInfo{
		set: digest32(candidateSetHash(r.candidates)),
		req: digest32(ClientRequestDigest(r.m)),
		own: digest32(crypto.HashFields(rankingPayload(own), own.Signature)),
	}
}

func (r *reuseRound) ownRanking() *pb.Ranked {
	for _, rk := range r.rankings {
		if rk.NodeId == r.replica.id {
			return rk
		}
	}
	panic("replica has no ranking in L")
}

// check runs the COMMIT check with known and returns the error and the checks run / skipped.
func (r *reuseRound) check(known *verifiedInfo) (err error, checks, skipped uint64) {
	c0, s0 := r.replica.SigCheckStats()
	_, err = r.replica.validateCommitKnown(r.commit(), r.m, known)
	c1, s1 := r.replica.SigCheckStats()
	return err, c1 - c0, s1 - s0
}

// The very set, request and own RANKED the replica verified: their checks are skipped.
func TestReuseVerifiedSkipsWhatWasVerified(t *testing.T) {
	r := newReuseRound(t)
	err, checks, skipped := r.check(r.marks())
	if err != nil {
		t.Fatalf("valid COMMIT refused: %v", err)
	}
	if want := uint64(len(r.candidates) + 1 + 1); skipped != want { // C, m, own RANKED
		t.Errorf("skipped %d checks, want %d", skipped, want)
	}
	if want := uint64(1 + len(r.rankings) - 1); checks != want { // the COMMIT's own signature + others' RANKED
		t.Errorf("ran %d checks, want %d", checks, want)
	}
}

// No marks (evaluateInstance's path, or reuse off): every signature is checked.
func TestReuseVerifiedNilChecksEverything(t *testing.T) {
	r := newReuseRound(t)
	c0, s0 := r.replica.SigCheckStats()
	if _, err := r.replica.validateCommit(r.commit(), r.m); err != nil {
		t.Fatalf("valid COMMIT refused: %v", err)
	}
	c1, s1 := r.replica.SigCheckStats()
	if s1 != s0 {
		t.Errorf("validateCommit skipped %d checks, want 0", s1-s0)
	}
	if want := uint64(1 + 1 + len(r.candidates) + len(r.rankings)); c1-c0 != want {
		t.Errorf("ran %d checks, want %d", c1-c0, want)
	}
}

// One candidate changed after the replica verified the set: D(C) misses, every
// candidate is checked, and the changed one fails.
func TestReuseVerifiedChangedCandidateIsChecked(t *testing.T) {
	r := newReuseRound(t)
	known := r.marks()
	r.candidates[2].Answer = "a different answer" // signature no longer covers it
	err, _, _ := r.check(known)
	if err == nil || !strings.Contains(err.Error(), "invalid candidate signature from node 2") {
		t.Fatalf("COMMIT with an altered candidate: got %v", err)
	}
}

// A different, validly signed set than the one marked: checked in full and applied.
func TestReuseVerifiedOtherValidSetIsChecked(t *testing.T) {
	r := newReuseRound(t)
	known := r.marks()
	known.set = digest32(crypto.HashFields([]byte("another set")))
	err, _, skipped := r.check(known)
	if err != nil {
		t.Fatalf("valid COMMIT refused: %v", err)
	}
	if skipped != 2 { // m and own RANKED only
		t.Errorf("skipped %d checks, want 2", skipped)
	}
}

// A forged "own" RANKED in L: its digest differs from what the replica signed, so it is checked and refused.
func TestReuseVerifiedForgedOwnRankingIsChecked(t *testing.T) {
	r := newReuseRound(t)
	known := r.marks()
	own := r.ownRanking()
	own.Signature = corruptSig(own.Signature)
	err, _, _ := r.check(known)
	if err == nil || !strings.Contains(err.Error(), "invalid ranking signature from node 1") {
		t.Fatalf("COMMIT with a forged own RANKED: got %v", err)
	}
}

// Marks live on the instance record and only while reuse is on.
func TestReuseVerifiedMarksNeedRecordAndSwitch(t *testing.T) {
	r := newReuseRound(t)
	key := instanceKey{0, 1}
	r.replica.markVerifiedSet(key, candidateSetHash(r.candidates)) // no record yet: nothing kept
	if v := r.replica.verifiedFor(key); v != nil {
		t.Fatalf("marks without a record: %+v", v)
	}
	r.replica.reuseVerified = false
	if v := r.replica.verifiedFor(key); v != nil {
		t.Fatalf("reuse off: verifiedFor = %+v, want nil", v)
	}
}

// ownPreparedRound is replica node 1's view of proposer 0's selection round 1:
// the PREPARE it recorded, the PREPARED it signed, and C with that candidate.
func ownPreparedRound(t *testing.T) (replica *Node, own *pb.Prepared, cands []*pb.Prepared, ref roundRef) {
	t.Helper()
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "own-prepared", "summarize the plot", config.ModeSelection)
	prep := nodes[0].signPrepare(config.ModeSelection, m, 1, es.Epoch)
	nodes[1].recordPrepare(prep, config.ModeSelection)
	own = nodes[1].buildPrepared(prep, config.ModeSelection, "bb")
	ref = roundRef{config.ModeSelection, 0, 1, dmOf(m), es.Epoch, 1}
	cands = []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), own, nodes[2].ownCandidate(ref, "ccc")}
	return nodes[1], own, cands, ref
}

// checkCands runs verifyCandidates on replica and returns the error and the checks run / skipped.
func checkCands(replica *Node, cands []*pb.Prepared, ref roundRef) (err error, checks, skipped uint64) {
	c0, s0 := replica.SigCheckStats()
	err = replica.verifyCandidates(cands, ref)
	c1, s1 := replica.SigCheckStats()
	return err, c1 - c0, s1 - s0
}

// The replica's own PREPARED, exactly as it signed it, is not verified again;
// every other candidate is.
func TestOwnPreparedSkipped(t *testing.T) {
	replica, _, cands, ref := ownPreparedRound(t)
	err, checks, skipped := checkCands(replica, cands, ref)
	if err != nil || skipped != 1 || checks != uint64(len(cands)-1) {
		t.Fatalf("err %v, ran %d, skipped %d; want nil, %d, 1", err, checks, skipped, len(cands)-1)
	}
}

// A proposer that alters the replica's own candidate — its answer or its
// signature — misses the mark: the full check runs and refuses the set.
func TestOwnPreparedAlteredIsChecked(t *testing.T) {
	for name, alter := range map[string]func(c *pb.Prepared){
		"answer":    func(c *pb.Prepared) { c.Answer = "a different answer" },
		"signature": func(c *pb.Prepared) { c.Signature = corruptSig(c.Signature) },
	} {
		replica, own, cands, ref := ownPreparedRound(t)
		forged := proto.Clone(own).(*pb.Prepared)
		alter(forged)
		cands[1] = forged
		err, _, skipped := checkCands(replica, cands, ref)
		if err == nil || !strings.Contains(err.Error(), "invalid candidate signature from node 1") || skipped != 0 {
			t.Errorf("%s altered: err %v, skipped %d; want a signature failure, 0 skipped", name, err, skipped)
		}
	}
}

// Its own genuine PREPARED of another attempt is refused by the round
// binding, whatever the mark; with reuse off nothing is skipped.
func TestOwnPreparedOtherAttemptAndReuseOff(t *testing.T) {
	replica, _, cands, ref := ownPreparedRound(t)
	attempt2 := ref
	attempt2.attempt = 2
	if err, _, _ := checkCands(replica, cands, attempt2); err == nil {
		t.Fatal("an attempt-1 candidate set passed for attempt 2")
	}
	replica.reuseVerified = false
	if err, checks, skipped := checkCands(replica, cands, ref); err != nil || skipped != 0 || checks != uint64(len(cands)) {
		t.Fatalf("reuse off: err %v, ran %d, skipped %d; want nil, %d, 0", err, checks, skipped, len(cands))
	}
}

// Every signature a reply-proof check verifies is counted.
func TestReplyProofChecksCounted(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "reply-count", "what is the capital of France", config.ModeVerification)
	resp := &pb.ClientResponse{MsgType: KindReply, ClientId: m.ClientId, Timestamp: m.Timestamp,
		Answer: "Paris", ProposerId: 0, ProposerSig: []byte("not a signature")}
	before := ReplyProofChecks()
	if _, err := CheckReplyProof(resp, m, 0, nodes[0].reg.Nodes, 3, nodes[0].validator); err == nil {
		t.Fatal("a reply with a bad proposer signature passed")
	}
	if got := ReplyProofChecks() - before; got < 1 { // process-wide: other tests' goroutines may add to it
		t.Fatalf("counted %d reply-proof checks, want at least 1", got)
	}
}
