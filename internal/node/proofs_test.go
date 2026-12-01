package node

import (
	"crypto/ed25519"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/validator"
)

// proofCluster is a 4-node, f=1 cluster on one in-memory PKI with the pure
// scored validator — enough to sign, store and judge evidence without any
// network or LLM. It returns the nodes and client-0's identity.
func proofCluster(t *testing.T) ([]*Node, string, ed25519.PrivateKey) {
	t.Helper()
	cfg := &config.Config{
		Consensus: config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3, CheckpointInterval: 10,
			ByzantineSilentSec: 1, CheckpointReport: config.ReportPessimistic}, // pessimistic reports: these tests read the records (optimistic reports: rows_test.go)
		Reputation: repCfg(),
		Nodes:      []config.NodeConfig{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
	}
	cfg.Consensus.SetNodeTimeoutForTest(2) // a 2 s round, t_retry its instance deadline
	reg, nodeKeys, clientKeys, err := pki.NewInMemory([]int32{0, 1, 2, 3}, 1)
	if err != nil {
		t.Fatal(err)
	}
	v, _ := validator.New(validator.Config{Type: "scored"})
	nodes := make([]*Node, 4)
	for i := range nodes {
		nodes[i] = New(int32(i), cfg, nil, v, nil, nodeKeys[int32(i)], reg)
	}
	clientID := pki.ClientID(0)
	return nodes, clientID, clientKeys[clientID]
}

// dmOf is d_m = D(m) for m.
func dmOf(m *pb.ClientRequest) []byte {
	return ClientRequestDigest(m)
}

// holding returns node r's record for (0, seq) after it stores the proposer
// messages msgs — each an *AcceptRequest, *PrepareRequest or *RankRequest.
func holding(t *testing.T, r *Node, seq int64, msgs ...proto.Message) *pb.InstanceEvidence {
	t.Helper()
	for _, m := range msgs {
		switch req := m.(type) {
		case *pb.AcceptRequest:
			protocol, err := r.verifyProposerAccept(req)
			if err != nil {
				t.Fatalf("node %d: ACCEPT does not verify: %v", r.id, err)
			}
			r.recordAccept(req, protocol)
		case *pb.PrepareRequest:
			protocol, err := r.verifyProposerPrepare(req)
			if err != nil {
				t.Fatalf("node %d: PREPARE does not verify: %v", r.id, err)
			}
			r.recordPrepare(req, protocol)
		}
	}
	return r.InstanceEvidenceForTest(0, seq)
}

// slotsOf keys records as a checkpoint quorum does — reporter → its record —
// giving the i-th record reporter id i+1 (the proposer, node 0, reports none).
func slotsOf(evs ...*pb.InstanceEvidence) map[int32]*pb.InstanceEvidence {
	out := make(map[int32]*pb.InstanceEvidence, len(evs))
	for i, ev := range evs {
		out[int32(i+1)] = ev
	}
	return out
}

// Two or three conflicting ACCEPTs for one (p, n) are one PR penalty on the
// proposer — equivocation is penalized once per instance.
func TestEvaluateEquivocationOncePerInstance(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is 6*7", config.ModeVerification)
	es := nodes[0].currentES()
	accept := func(answer string) *pb.AcceptRequest {
		return nodes[0].signAccept(config.ModeVerification, m, 1, answer, nil, es.Epoch)
	}
	a1, a2, a3 := accept("42"), accept("41"), accept("40")

	for name, reports := range map[string][]*pb.InstanceEvidence{
		"two":   {holding(t, nodes[1], 1, a1), holding(t, nodes[2], 1, a2), holding(t, nodes[3], 1, a1)},
		"three": {holding(t, nodes[1], 1, a1), holding(t, nodes[2], 1, a2), holding(t, nodes[3], 1, a3)},
	} {
		out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(reports...))
		if out.PRPenalty[0] != repPenaltyViolation || len(out.Offenses) != 1 {
			t.Errorf("%s conflicting ACCEPTs: PR penalty %v, offenses %v; want exactly one", name, out.PRPenalty, out.Offenses)
		}
	}
}

// The same signed ACCEPT delivered twice is not equivocation; nor is a
// conflicting ACCEPT whose signature doesn't verify (anyone could fabricate
// one).
func TestEvaluateRedeliveryAndForgeryAreNotEquivocation(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is 6*7", config.ModeVerification)
	es := nodes[0].currentES()
	a := nodes[0].signAccept(config.ModeVerification, m, 1, "42", nil, es.Epoch)
	resent := proto.Clone(a).(*pb.AcceptRequest)

	forged := proto.Clone(a).(*pb.AcceptRequest)
	forged.ProposedAnswer = "41"
	forged.SolutionHash = crypto.HashFields([]byte("41"))
	forged.ProposerSig = crypto.Sign(nodes[1].privKey, acceptSignedPayload(forged)) // not the proposer's key
	forgedRec := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, Accepts: []*pb.AcceptRequest{forged}}

	reports := []*pb.InstanceEvidence{holding(t, nodes[1], 1, a), holding(t, nodes[2], 1, resent), forgedRec}
	if out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(reports...)); len(out.Offenses) != 0 {
		t.Fatalf("re-delivery / forgery must not be penalized, got %v", out.Offenses)
	}
}

// A PREPARE and an ACCEPT of one instance signed under two different epoch
// states: the proposer signed two ESs for one instance — equivocation.
func TestEvaluatePrepareAndAcceptUnderDifferentES(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "pick one", config.ModeSelection)
	prep := nodes[0].signPrepare(config.ModeSelection, m, 1, esA.Epoch)
	ref := roundRef{config.ModeSelection, 0, 1, dmOf(m), esB.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "b"), nodes[2].ownCandidate(ref, "c")}
	accept := nodes[0].signAccept(config.ModeSelection, m, 1, "a", cands, esB.Epoch)

	reports := []*pb.InstanceEvidence{holding(t, nodes[1], 1, prep), holding(t, nodes[2], 1, accept), holding(t, nodes[3], 1, prep)}
	out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(reports...))
	if out.PRPenalty[0] != repPenaltyViolation || !strings.Contains(strings.Join(out.Offenses, ";"), "epoch") {
		t.Fatalf("PREPARE/ACCEPT under two ESs should be one PR penalty, got %v", out.Offenses)
	}
}

// refuseAs has node r store accept and record its refusal of it as st
// (WRONG_ANSWER, WRONG_SELECTION or MISMATCH).
func refuseAs(t *testing.T, r *Node, accept *pb.AcceptRequest, st pb.Status) *pb.InstanceEvidence {
	t.Helper()
	holding(t, r, accept.SeqNum, accept)
	key := instanceKey{accept.ProposerId, accept.SeqNum}
	if st == pb.Status_STATUS_WRONG_ANSWER {
		r.refuseWrongAnswer(key, "The capital of France is Paris.")
	} else {
		r.refuse(key, st, "")
	}
	return r.InstanceEvidenceForTest(accept.ProposerId, accept.SeqNum)
}

// Wrong answer (verification): f refusals are not enough, f+1 give one SQ
// penalty in the verification family — counted as reported, with no re-check
// (at least one of f+1 is honest) — and a COMMIT anywhere cancels it.
// MISMATCH and PARTIAL never count, however many.
func TestEvaluateWrongAnswerNeedsFPlusOne(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	es := nodes[0].currentES()
	wrong := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-1234", nil, es.Epoch)
	why := pb.Status_STATUS_WRONG_ANSWER

	one := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(
		refuseAs(t, nodes[1], wrong, why), holding(t, nodes[2], 1, wrong), holding(t, nodes[3], 1, wrong)))
	if len(one.SQPenalty) != 0 {
		t.Fatalf("f=1 refusal must not penalize, got %v", one.Offenses)
	}

	two := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(
		refuseAs(t, nodes[1], wrong, why), refuseAs(t, nodes[2], wrong, why), holding(t, nodes[3], 1, wrong)))
	if two.SQPenalty[0] != repPenaltyViolation || two.Family != "verification" || len(two.PRPenalty) != 0 {
		t.Fatalf("f+1 refusals should be one SQ(verification) penalty on the proposer, got %+v", two)
	}

	// No-penalty statuses, from every node.
	for i, st := range []pb.Status{pb.Status_STATUS_MISMATCH, pb.Status_STATUS_PARTIAL} {
		seq := int64(10 + i)
		mr := clientRequestFor(clientID, clientKey, "r"+st.String(), "what is the capital of France", config.ModeVerification)
		w := nodes[0].signAccept(config.ModeVerification, mr, seq, "byz-9", nil, es.Epoch)
		out := nodes[0].EvaluateInstanceForTest(0, seq, slotsOf(
			refuseAs(t, nodes[1], w, st), refuseAs(t, nodes[2], w, st), refuseAs(t, nodes[3], w, st)))
		if len(out.Offenses) != 0 {
			t.Errorf("%v must never penalize anyone, got %v", st, out.Offenses)
		}
	}
}

// A refusal counts only against the first ACCEPT in the refuser's record — the
// one it acted on. An equivocating proposer's two wrong ACCEPTs, each refused
// by one node, are two refusals of different ACCEPTs: one PR penalty for the
// equivocation, no SQ penalty, even though node 2 also holds the first ACCEPT.
func TestEvaluateRefusalBindsToFirstAccept(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	es := nodes[0].currentES()
	a1 := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-1", nil, es.Epoch)
	a2 := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-2", nil, es.Epoch)

	r1 := refuseAs(t, nodes[1], a1, pb.Status_STATUS_WRONG_ANSWER)
	holding(t, nodes[2], 1, a2, a1) // a2 first: that is the one node 2 acted on
	nodes[2].refuseWrongAnswer(instanceKey{0, 1}, "The capital of France is Paris.")
	r2 := nodes[2].InstanceEvidenceForTest(0, 1)

	out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(r1, r2, holding(t, nodes[3], 1, a1)))
	if len(out.SQPenalty) != 0 || out.PRPenalty[0] != repPenaltyViolation {
		t.Fatalf("want one PR (equivocation) and no SQ penalty, got %v", out.Offenses)
	}
}

// Wrong selection: a proposer picking a non-winner — or an answer not in C at
// all — is penalized at f+1 refusals. Refusals are counted as reported, with
// no re-rank over C: f+1 refusals of an honest pick would need more than f
// lying refusers, outside the fault model, so they are penalized too.
func TestEvaluateWrongSelection(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	why := pb.Status_STATUS_WRONG_SELECTION
	round := func(seq int64, pick func(winner, loser string) string) (*pb.AcceptRequest, []*pb.InstanceEvidence) {
		m := clientRequestFor(clientID, clientKey, "sel"+string(rune('0'+seq)), "summarize the plot", config.ModeSelection)
		ref := roundRef{config.ModeSelection, 0, seq, dmOf(m), es.Epoch, 1}
		cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a short one"), nodes[1].ownCandidate(ref, "a much longer and more complete answer"),
			nodes[2].ownCandidate(ref, "mid length answer")}
		answers := []string{cands[0].Answer, cands[1].Answer, cands[2].Answer}
		order := nodes[0].validator.Rank(m.Prompt, answers)
		a := nodes[0].signAccept(config.ModeSelection, m, seq, pick(answers[order[0]], answers[order[len(order)-1]]), cands, es.Epoch)
		// Each reporter got m with the PREPARE: an ACCEPT/selection carries none.
		prep := nodes[0].signPrepare(config.ModeSelection, m, seq, es.Epoch)
		for _, r := range nodes[1:4] {
			holding(t, r, seq, prep)
		}
		return a, []*pb.InstanceEvidence{refuseAs(t, nodes[1], a, why), refuseAs(t, nodes[2], a, why), holding(t, nodes[3], seq, a)}
	}

	_, nonWinner := round(1, func(_, loser string) string { return loser })
	if out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(nonWinner...)); out.SQPenalty[0] != repPenaltyViolation || out.Family != "selection" {
		t.Errorf("non-winner pick with f+1 refusals should be one SQ(selection) penalty, got %+v", out)
	}
	_, notInC := round(2, func(_, _ string) string { return "byz-not-a-candidate" })
	if out := nodes[0].EvaluateInstanceForTest(0, 2, slotsOf(notInC...)); out.SQPenalty[0] != repPenaltyViolation {
		t.Errorf("answer not in C with f+1 refusals should be penalized, got %+v", out)
	}
	_, honest := round(3, func(winner, _ string) string { return winner })
	if out := nodes[0].EvaluateInstanceForTest(0, 3, slotsOf(honest...)); out.SQPenalty[0] != repPenaltyViolation {
		t.Errorf("f+1 refusals are counted as reported (no re-rank), got %+v", out)
	}
}

// rankingCommit signs proposer 0's ranking COMMIT for m over C, L with
// pAgg, naming the solution with digest solHash. The COMMIT carries no m: a
// reporter holding it has m in its record (client_request).
func rankingCommit(nodes []*Node, m *pb.ClientRequest, candidates []*pb.Prepared, rankings []*pb.Ranked,
	es *pb.EpochState, pAgg []*pb.NodeWeight, solHash []byte) *pb.CommitRequest {
	c := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeRanking), ProposerId: 0,
		SeqNum: 1, RequestDigest: ClientRequestDigest(m), SolutionHash: solHash, Epoch: es.Epoch, PAgg: pAgg,
		Candidates: candidates, Rankings: rankings}
	c.ProposerSig = SignCommitForTest(nodes[0].privKey, c)
	return c
}

// answerDigest is d_s of node id's candidate in C.
func answerDigest(candidates []*pb.Prepared, id int32) []byte {
	return crypto.HashFields([]byte(candidateAnswerByNodeID(candidates, id)))
}

// A ranking COMMIT that contradicts its own aggregation — d_s naming a
// candidate other than the winner that C, L and the ES weights give, or a
// P_agg that misstates those weights — is the aggregation attack: one PR
// penalty on the proposer, and the instance does not count as committed.
func TestEvaluateRankingAggregationLie(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	honestPAgg := pAggFor(rankings, esA)
	winner, err := aggregateRankings(rankings, candidates, pAggWeights(honestPAgg))
	if err != nil {
		t.Fatal(err)
	}
	lyingPAgg := pAggFor(rankings, esA)
	lyingPAgg[0].Weight *= 3 // inflate one ranker's say

	for name, lie := range map[string]struct {
		commit *pb.CommitRequest
		reason string // what the one PR penalty must name
	}{
		"d_s of a non-winner": {rankingCommit(nodes, m, candidates, rankings, esA, honestPAgg,
			answerDigest(candidates, byzPickNonWinner(candidates, winner))), "aggregation lie"},
		"misstated P_agg": {rankingCommit(nodes, m, candidates, rankings, esA, lyingPAgg, answerDigest(candidates, winner)), "wrong aggregation weights"},
	} {
		ev := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Commits: []*pb.CommitRequest{lie.commit}}
		out := nodes[1].EvaluateInstanceForTest(0, 1, slotsOf(ev, ev, ev))
		if out.PRPenalty[0] != repPenaltyViolation || out.Status != "ABORTED" ||
			len(out.Offenses) != 1 || !strings.Contains(out.Offenses[0], lie.reason) {
			t.Errorf("%s: should be ABORTED with one %q PR penalty, got %+v", name, lie.reason, out)
		}
	}

	honest := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m,
		Commits: []*pb.CommitRequest{rankingCommit(nodes, m, candidates, rankings, esA, honestPAgg, answerDigest(candidates, winner))}}
	out := nodes[1].EvaluateInstanceForTest(0, 1, slotsOf(honest, honest, honest))
	if out.Status != "COMMITTED" || len(out.Offenses) != 0 || len(out.PRRewards) == 0 {
		t.Fatalf("honest ranking COMMIT should commit with rewards and no penalty, got %+v", out)
	}

	// A replica applying the lying COMMIT refuses it and records INVALID_COMMIT.
	lie := rankingCommit(nodes, m, candidates, rankings, esA, honestPAgg,
		answerDigest(candidates, byzPickNonWinner(candidates, winner)))
	if applied, err := nodes[1].applyCommit(lie, m); applied || err == nil || !strings.Contains(err.Error(), "d_s") {
		t.Fatalf("replica applied a ranking COMMIT naming a non-winner (applied=%v, err=%v)", applied, err)
	}
	if ev := nodes[1].InstanceEvidenceForTest(0, 1); ev.Status != pb.Status_STATUS_INVALID_COMMIT {
		t.Fatalf("replica should hold INVALID_COMMIT, got %v (%s)", ev.Status, ev.Detail)
	}
}

// A COMMIT in any one reporter's slot decides the outcome: the instance is
// COMMITTED however the other reporters left it, whatever the slot order.
func TestEvaluateCommitInAnySlotWins(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	winner, _ := aggregateRankings(rankings, candidates, rankerWeightsFromES(esA))
	c := rankingCommit(nodes, m, candidates, rankings, esA, pAggFor(rankings, esA), answerDigest(candidates, winner))

	with := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Commits: []*pb.CommitRequest{c}}
	without := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1}
	for _, order := range [][]*pb.InstanceEvidence{{with, without, without}, {without, without, with}} {
		if out := nodes[1].EvaluateInstanceForTest(0, 1, slotsOf(order...)); out.Status != "COMMITTED" {
			t.Errorf("a COMMIT in one slot should decide the instance, got %s", out.Status)
		}
	}
}

// f+1 wrong-answer refusals don't penalize an instance that committed anyway
// (the refusers were outvoted): a COMMIT in any slot means no SQ penalty.
func TestEvaluateRefusalsIgnoredWhenCommitted(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	es := nodes[0].currentES()
	a := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-1234", nil, es.Epoch)
	accepted := func(id int32) *pb.Accepted {
		x := &pb.Accepted{MsgType: MsgType(KindAccepted, config.ModeVerification), NodeId: id, ProposerId: 0, SeqNum: 1,
			RequestDigest: a.RequestDigest, SolutionHash: a.SolutionHash, Epoch: es.Epoch}
		x.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(x))
		return x
	}
	c := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeVerification), ProposerId: 0,
		SeqNum: 1, RequestDigest: a.RequestDigest, SolutionHash: a.SolutionHash, Epoch: es.Epoch,
		Accepted: []*pb.Accepted{accepted(2), accepted(3)}}
	c.ProposerSig = SignCommitForTest(nodes[0].privKey, c)

	why := pb.Status_STATUS_WRONG_ANSWER
	withCommit := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, Accepts: []*pb.AcceptRequest{a}, Commits: []*pb.CommitRequest{c}}
	out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(
		refuseAs(t, nodes[1], a, why), refuseAs(t, nodes[2], a, why), withCommit))
	if out.Status != "COMMITTED" || len(out.SQPenalty) != 0 {
		t.Fatalf("a committed instance must not be penalized for refusals, got %+v", out)
	}
}
