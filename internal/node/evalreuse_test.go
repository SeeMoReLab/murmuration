package node

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// sameOutcome reports whether two evaluations give the same score inputs.
func sameOutcome(a, b instanceOutcome) bool {
	return a.committed == b.committed && a.family == b.family &&
		reflect.DeepEqual(a.prRewards, b.prRewards) && reflect.DeepEqual(a.sqRewards, b.sqRewards) &&
		reflect.DeepEqual(a.prPenalty, b.prPenalty) && reflect.DeepEqual(a.sqPenalty, b.sqPenalty) &&
		reflect.DeepEqual(a.offenses, b.offenses)
}

// committedRankingInstance is replica node 1 holding an honest ranking COMMIT for (0, 1).
func committedRankingInstance(t *testing.T) (*Node, *pb.CommitRequest, *pb.InstanceEvidence) {
	t.Helper()
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	winner, err := aggregateRankings(rankings, candidates, rankerWeightsFromES(esA))
	if err != nil {
		t.Fatal(err)
	}
	c := rankingCommit(nodes, m, candidates, rankings, esA, pAggFor(rankings, esA), answerDigest(candidates, winner))
	return nodes[1], c, &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Commits: []*pb.CommitRequest{c}}
}

// An evaluation with the memo gives the outcome of one without it; a later
// evaluation of a larger set over the same items runs no ed25519 call.
func TestEvaluationMemoSameOutcome(t *testing.T) {
	r, _, ev := committedRankingInstance(t)
	c0, _ := r.SigCheckStats()
	fresh := r.evaluateInstance(0, 1, slotsOf(ev, ev, ev), nil)
	c1, _ := r.SigCheckStats()
	if !fresh.committed {
		t.Fatal("test setup: the instance should commit")
	}

	known := &verifiedInfo{memo: newSigMemo()}
	first := r.evaluateInstance(0, 1, slotsOf(ev, ev, ev), known)
	c2, _ := r.SigCheckStats()
	second := r.evaluateInstance(0, 1, slotsOf(ev, ev, ev, ev), known)
	c3, _ := r.SigCheckStats()

	if !sameOutcome(fresh, first) || !sameOutcome(fresh, second) {
		t.Fatalf("outcome changed with the memo:\nfresh  %+v\nfirst  %+v\nsecond %+v", fresh, first, second)
	}
	if c2-c1 >= c1-c0 {
		t.Errorf("first evaluation with the memo ran %d checks, without %d: a COMMIT repeated across reporters should be checked once", c2-c1, c1-c0)
	}
	if c3 != c2 {
		t.Errorf("second evaluation ran %d checks, want 0", c3-c2)
	}
}

// A copy that differs from the memoized message — its signature, an
// attached item — misses the memo and is rejected as without it.
func TestEvaluationMemoRejectsAlteredCopies(t *testing.T) {
	r, c, ev := committedRankingInstance(t)
	known := &verifiedInfo{memo: newSigMemo()}
	r.evaluateInstance(0, 1, slotsOf(ev, ev, ev), known) // the genuine COMMIT is in the memo now

	badSig := proto.Clone(c).(*pb.CommitRequest)
	badSig.ProposerSig[0] ^= 1
	badRanking := proto.Clone(c).(*pb.CommitRequest)
	badRanking.Rankings[0].Signature[0] ^= 1
	badCandidate := proto.Clone(c).(*pb.CommitRequest)
	badCandidate.Candidates[0].Answer += " (altered)"
	for name, alt := range map[string]*pb.CommitRequest{
		"proposer signature": badSig, "ranking signature": badRanking, "candidate answer": badCandidate,
	} {
		altEv := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: ev.ClientRequest, Commits: []*pb.CommitRequest{alt}}
		with := r.evaluateInstance(0, 1, slotsOf(altEv, altEv, altEv), known)
		without := r.evaluateInstance(0, 1, slotsOf(altEv, altEv, altEv), nil)
		if with.committed || !sameOutcome(with, without) {
			t.Errorf("%s: altered COMMIT accepted with the memo (committed %v), or outcome differs from a fresh check", name, with.committed)
		}
	}

	// An ACCEPT whose answer is altered keeps its signed digest, so its key
	// hits: the d_s check, which always runs, still refuses it.
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	acc := nodes[0].signAccept(config.ModeVerification, m, 1, "Paris", nil, nodes[0].currentES().Epoch)
	akn := &verifiedInfo{memo: newSigMemo()}
	if _, _, _, err := nodes[1].verifyProposerAcceptPartsKnown(acc, akn); err != nil {
		t.Fatal(err)
	}
	answer := proto.Clone(acc).(*pb.AcceptRequest)
	answer.ProposedAnswer = "Rome"
	sig := proto.Clone(acc).(*pb.AcceptRequest)
	sig.ProposerSig[0] ^= 1
	for name, alt := range map[string]*pb.AcceptRequest{"answer": answer, "signature": sig} {
		if _, _, _, err := nodes[1].verifyProposerAcceptPartsKnown(alt, akn); err == nil {
			t.Errorf("ACCEPT with altered %s accepted with the memo", name)
		}
	}
}

// A message stored in the evidence history is marked, and evaluation skips
// its ed25519 calls, with the outcome of a full check.
func TestStoredMessageMarkedForEvaluation(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	acc := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-1234", nil, nodes[0].currentES().Epoch)
	r := nodes[1]
	ev := holding(t, r, 1, acc)

	v := r.verifiedFor(instanceKey{0, 1})
	if !v.knownMsg(msgKey(crypto.HashFields(acceptSignedPayload(acc)), acc.ProposerSig)) {
		t.Fatal("stored ACCEPT has no mark")
	}
	c0, _ := r.SigCheckStats()
	full := r.evaluateInstance(0, 1, slotsOf(ev, ev, ev), nil)
	c1, _ := r.SigCheckStats()
	v.memo = newSigMemo()
	marked := r.evaluateInstance(0, 1, slotsOf(ev, ev, ev), v)
	c2, _ := r.SigCheckStats()
	if !sameOutcome(full, marked) {
		t.Fatalf("outcome with live marks %+v, without %+v", marked, full)
	}
	if c2-c1 >= c1-c0 {
		t.Errorf("with live marks %d checks, without %d", c2-c1, c1-c0)
	}

	nodes[2].reuseVerified = false
	holding(t, nodes[2], 1, acc)
	if v := nodes[2].verifiedFor(instanceKey{0, 1}); v != nil {
		t.Errorf("reuse off: marks %+v", v)
	}
}

// An interval's totals are the same evaluated once, again from the memo, and
// with reuse off; the memo is dropped once the interval is certified.
func TestIntervalTotalsSameWithMemo(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)

	first := nodes[1].intervalTotals(op)
	c0, _ := nodes[1].SigCheckStats()
	again := nodes[1].intervalTotals(op)
	c1, _ := nodes[1].SigCheckStats()
	nodes[2].reuseVerified = false
	off := nodes[2].intervalTotals(op)

	if len(first.penalties) == 0 {
		t.Fatal("test setup: the interval should carry penalties")
	}
	for name, got := range map[string]*intervalTotals{"from the memo": again, "reuse off": off} {
		if !reflect.DeepEqual(got.pr, first.pr) || !reflect.DeepEqual(got.sq, first.sq) || !samePenaltyList(got.penalties, first.penalties) {
			t.Errorf("totals %s differ from the first evaluation", name)
		}
	}
	if c1 != c0 {
		t.Errorf("re-evaluating the interval ran %d checks, want 0", c1-c0)
	}

	if nodes[1].ckpt.sigs[0][2] == nil {
		t.Fatal("no memo for the interval")
	}
	next, err := nodes[1].nextEpoch(nodes[1].es.clone(), nodes[1].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	nodes[1].pruneReports(next.es)
	if nodes[1].ckpt.sigs[0][2] != nil {
		t.Error("memo kept after the interval was certified")
	}
}
