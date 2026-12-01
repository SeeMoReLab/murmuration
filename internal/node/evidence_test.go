package node

import (
	"bytes"
	"crypto/ed25519"
	"hash/fnv"
	"strings"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"

	"google.golang.org/protobuf/proto"
)

// evidenceCluster builds four nodes on an in-memory PKI, without any network —
// enough to sign and validate evidence.
func evidenceCluster(t *testing.T) ([]*Node, map[int32]ed25519.PublicKey) {
	t.Helper()
	nodes, keys, _, _ := evidenceClusterWithClient(t)
	return nodes, keys
}

// evidenceClusterWithClient is evidenceCluster plus the PKI's client-0, for
// tests that need a client-signed request (every COMMIT carries one).
func evidenceClusterWithClient(t *testing.T) ([]*Node, map[int32]ed25519.PublicKey, string, ed25519.PrivateKey) {
	t.Helper()
	cfg := &config.Config{
		Consensus:  config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3, CheckpointInterval: 10},
		Reputation: repCfg(),
		Nodes:      []config.NodeConfig{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
	}
	reg, nodeKeys, clientKeys, err := pki.NewInMemory([]int32{0, 1, 2, 3}, 1)
	if err != nil {
		t.Fatal(err)
	}
	nodes := make([]*Node, 4)
	for i := range nodes {
		nodes[i] = New(int32(i), cfg, nil, nil, nil, nodeKeys[int32(i)], reg)
	}
	clientID := pki.ClientID(0)
	return nodes, reg.Nodes, clientID, clientKeys[clientID]
}

// clientRequestFor builds a REQUEST for prompt of type protocol, signed by
// the client, with τc derived from label (testTimestamp): the same label
// gives the same request, a different label a different one.
func clientRequestFor(clientID string, key ed25519.PrivateKey, label, prompt string, protocol config.ConsensusMode) *pb.ClientRequest {
	m := &pb.ClientRequest{MsgType: KindRequest, Prompt: prompt,
		ClientId: clientID, Type: string(protocol), Timestamp: testTimestamp(label)}
	m.Signature = crypto.Sign(key, BuildClientRequestPayload(m))
	return m
}

// testTimestamp maps a test's request label to a τc ≥ 1, deterministically,
// so tests can name requests as they used to by request id.
func testTimestamp(label string) int64 {
	h := fnv.New32a()
	h.Write([]byte(label))
	return int64(h.Sum32()) + 1
}

var (
	esA = testES(5, 1.25)
	esB = testES(6, 1.5)
)

// testES builds a full wire ES = ⟨e, GS_e⟩ for the 4-node test cluster: the
// genesis snapshot relabeled as epoch e, with node 2's PR set to pr.
func testES(epoch uint64, pr float64) *pb.EpochState {
	es := genesisEpochState([]int32{0, 1, 2, 3})
	es.epoch = epoch
	nc := es.snapshot[2]
	nc.pr = pr
	es.snapshot[2] = nc
	return es.wire()
}

// withGS returns a copy of es with mutate applied to its GS — the original
// (often a shared fixture) is left untouched.
func withGS(es *pb.EpochState, mutate func(gs []*pb.NodeCheckpoint)) *pb.EpochState {
	out := proto.Clone(es).(*pb.EpochState)
	mutate(out.Gs)
	return out
}

// testDM stands in for d_m where a test needs no real client request.
var testDM = crypto.HashFields([]byte("d_m"))

// rankingRound signs a full RankingProtocol evidence set for proposer 0's
// round seq under es: one candidate and one ranking from every node.
func rankingRound(nodes []*Node, seq int64, es *pb.EpochState) ([]*pb.Prepared, []*pb.Ranked, roundRef) {
	return rankingRoundFor(nodes, seq, es, testDM)
}

// rankingRoundFor is rankingRound for the request with digest dm.
func rankingRoundFor(nodes []*Node, seq int64, es *pb.EpochState, dm []byte) ([]*pb.Prepared, []*pb.Ranked, roundRef) {
	ref := roundRef{protocol: config.ModeRanking, proposerID: 0, seqNum: seq, dm: dm, epoch: es.Epoch}
	candidates := make([]*pb.Prepared, 0, len(nodes))
	for _, n := range nodes {
		candidates = append(candidates, n.ownCandidate(ref, "answer from node "+string(rune('0'+n.id))))
	}
	setHash := candidateSetHash(candidates)
	rankings := make([]*pb.Ranked, 0, len(nodes))
	for _, n := range nodes {
		r := rankingFor(ref, setHash, es, n.id, []int32{2, 0, 1, 3})
		r.Signature = crypto.Sign(n.privKey, rankingPayload(r))
		rankings = append(rankings, r)
	}
	return candidates, rankings, ref
}

// resignCandidate re-signs node n's candidate under a different epoch, as a
// byzantine proposer mixing evidence from two epochs would present it (the
// author genuinely signed both).
func resignCandidate(n *Node, c *pb.Prepared, es *pb.EpochState) {
	c.Epoch = es.Epoch
	c.Signature = crypto.Sign(n.privKey, candidatePayload(c))
}

// testAccepted builds node id's signed ACCEPTED/verification for proposer 0's
// round 1 under es.
func testAccepted(nodes []*Node, id int32, es *pb.EpochState) *pb.Accepted {
	a := &pb.Accepted{MsgType: MsgType(KindAccepted, config.ModeVerification), NodeId: id, SeqNum: 1,
		RequestDigest: testDM, SolutionHash: []byte("s"), ProposerId: 0, Epoch: es.Epoch}
	a.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(a))
	return a
}

// Each piece of evidence carries every field it signs, so changing any of the
// paper's ⟨p, n, e⟩ fields on it (⟨p, n, ES⟩ on a ranking) — or its msg_type —
// breaks its signature.
func TestEvidenceSignatureCoversRoundFields(t *testing.T) {
	nodes, keys := evidenceCluster(t)
	candidates, rankings, _ := rankingRound(nodes, 1, esA)
	c, r := candidates[1], rankings[1]
	v := testAccepted(nodes, 1, esA)

	for name, check := range map[string]func() bool{
		"accepted":  func() bool { return crypto.Verify(keys[1], acceptedPayload(v), v.Signature) },
		"candidate": func() bool { return crypto.Verify(keys[1], candidatePayload(c), c.Signature) },
		"ranking":   func() bool { return crypto.Verify(keys[1], rankingPayload(r), r.Signature) },
	} {
		if !check() {
			t.Fatalf("%s: untampered signature should verify", name)
		}
	}

	tampers := map[string]func(){
		"accepted e":        func() { v.Epoch = esB.Epoch },
		"accepted proposer": func() { v.ProposerId = 2 },
		// The message type is signed too: relabelling a piece of evidence as
		// another protocol's (or another kind of message) breaks it.
		"accepted msg_type":  func() { v.MsgType = MsgType(KindAccepted, config.ModeSelection) },
		"candidate msg_type": func() { c.MsgType = MsgType(KindPrepared, config.ModeSelection) },
		"ranking msg_type":   func() { r.MsgType = MsgType(KindPrepared, config.ModeRanking) },
		"candidate e":        func() { c.Epoch = esB.Epoch },
		"candidate seq":      func() { c.SeqNum = 99 },
		"candidate proposer": func() { c.ProposerId = 2 },
		"ranking ES":         func() { r.Es = esB },
		// A ranking signs the whole GS_e, not just e: changing one node's cp,
		// PR or a single SQ_a under the same epoch breaks the signature too.
		"ranking GS cp":    func() { r.Es = withGS(esA, func(gs []*pb.NodeCheckpoint) { gs[0].Cp++ }) },
		"ranking GS PR":    func() { r.Es = withGS(esA, func(gs []*pb.NodeCheckpoint) { gs[2].Pr = 2 }) },
		"ranking GS SQ":    func() { r.Es = withGS(esA, func(gs []*pb.NodeCheckpoint) { gs[3].Sq[1].Sq = 0.5 }) },
		"ranking set hash": func() { r.CandidateSetHash = []byte("other set") },
	}
	for name, tamper := range tampers {
		_, rs, _ := rankingRound(nodes, 1, esA)
		cs, _, _ := rankingRound(nodes, 1, esA)
		c, r = cs[1], rs[1]
		v = testAccepted(nodes, 1, esA)

		tamper()
		ok := crypto.Verify(keys[1], acceptedPayload(v), v.Signature) &&
			crypto.Verify(keys[1], candidatePayload(c), c.Signature) &&
			crypto.Verify(keys[1], rankingPayload(r), r.Signature)
		if ok {
			t.Errorf("%s: tampered evidence still verifies", name)
		}
	}
}

// The wire ES is the paper's full ⟨e, GS_e⟩: at genesis, e=0 and one
// gs_i = ⟨cp=0, PR=1, {SQ_a=1}⟩ per node, in node-id order.
func TestCurrentESCarriesFullGenesisGS(t *testing.T) {
	nodes, _ := evidenceCluster(t)
	es := nodes[0].currentES()
	if es.Epoch != 0 {
		t.Fatalf("genesis epoch = %d, want 0", es.Epoch)
	}
	if len(es.Gs) != 4 {
		t.Fatalf("GS has %d entries, want one per node (4)", len(es.Gs))
	}
	for i, gs := range es.Gs {
		if gs.NodeId != int32(i) || gs.Cp != 0 || gs.Pr != 1 {
			t.Errorf("gs[%d] = {node %d, cp %d, pr %v}, want {node %d, cp 0, pr 1}",
				i, gs.NodeId, gs.Cp, gs.Pr, i)
		}
		if len(gs.Sq) != len(applicationFamilies) {
			t.Fatalf("gs[%d] has %d SQ entries, want %d", i, len(gs.Sq), len(applicationFamilies))
		}
		for j, sq := range gs.Sq {
			if sq.Family != applicationFamilies[j] || sq.Sq != 1 {
				t.Errorf("gs[%d].sq[%d] = {%s, %v}, want {%s, 1}", i, j, sq.Family, sq.Sq, applicationFamilies[j])
			}
		}
	}
	for _, n := range nodes[1:] {
		if !sameES(n.currentES(), es) {
			t.Fatalf("node %d's genesis ES differs from node 0's", n.id)
		}
	}
}

// The epoch gate compares e alone: with epoch_lag 0 a node's own e passes,
// any other e is refused (the lag window: TestEpochLag).
func TestEpochAcceptableComparesE(t *testing.T) {
	nodes, _ := evidenceCluster(t)
	n := nodes[0]
	own := n.currentES().Epoch
	if !n.epochAcceptable(own) {
		t.Error("a node's own e should pass")
	}
	if n.epochAcceptable(own + 1) {
		t.Error("another e should not pass")
	}
}

// Every protocol message but RANK and RANKED signs e alone: changing GS under
// the same e leaves its signed payload unchanged, changing e changes it.
func TestNonRankingPayloadsSignEpochOnly(t *testing.T) {
	gsChanged := withGS(esA, func(gs []*pb.NodeCheckpoint) { gs[2].Pr = 1.75 })
	selAccept := MsgType(KindAccept, config.ModeSelection)
	for name, build := range map[string]func(e uint64) []byte{
		"PREPARE": func(e uint64) []byte {
			return BuildPreparePayload(MsgType(KindPrepare, config.ModeSelection), 0, 7, 1, e, testDM)
		},
		"ACCEPT": func(e uint64) []byte {
			return BuildAcceptPayload(selAccept, 0, 7, 1, e, testDM, []byte("ds"), []byte("dc"))
		},
		"ACCEPTED": func(e uint64) []byte {
			return BuildAcceptedPayload(MsgType(KindAccepted, config.ModeVerification), 0, 7, 1, e, testDM, []byte("ds"), nil, 1)
		},
		"REJECT": func(e uint64) []byte {
			return BuildRejectPayload(RejectType(RejectWrongAnswer), 0, 7, 1, e, testDM, []byte("ds"), nil, 1)
		},
		"COMMIT": func(e uint64) []byte {
			return buildCommitPayload(MsgType(KindCommit, config.ModeVerification), 0, 7, 1, e, testDM, []byte("ds"), nil, nil, nil, nil)
		},
	} {
		if !bytes.Equal(build(esA.Epoch), build(gsChanged.Epoch)) {
			t.Errorf("%s: payload depends on GS", name)
		}
		if bytes.Equal(build(esA.Epoch), build(esB.Epoch)) {
			t.Errorf("%s: payload does not depend on e", name)
		}
	}
	// RANK still signs the full ES.
	if bytes.Equal(buildRankRequestPayload(MsgType(KindRank, config.ModeRanking), 0, 7, 1, esA, testDM, []byte("dc")),
		buildRankRequestPayload(MsgType(KindRank, config.ModeRanking), 0, 7, 1, gsChanged, testDM, []byte("dc"))) {
		t.Error("RANK: payload does not depend on GS")
	}
}

// A replica applies a validly signed round's COMMIT whatever its own current
// ES is — COMMIT is not gated on ES. But the evidence must all come from one
// round under one ES.
func TestValidateCommitUsesEvidenceESNotOwn(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	replica := nodes[1] // still at genesis, e=0 — nowhere near esA's e=5
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)

	commit := func(seq int64, candidates []*pb.Prepared, rankings []*pb.Ranked) *pb.CommitRequest {
		req := &pb.CommitRequest{
			ProposerId:    0,
			SeqNum:        seq,
			RequestDigest: ClientRequestDigest(m),
			MsgType:       MsgType(KindCommit, config.ModeRanking),
			Candidates:    candidates,
			Rankings:      rankings,
			Epoch:         esA.Epoch,
			PAgg:          pAggFor(rankings, esA),
			SolutionHash:  crypto.HashFields([]byte("the aggregation winner's answer")), // validateCommit checks presence; the value is checkCommitOutcome's
		}
		req.ProposerSig = SignCommitForTest(nodes[0].privKey, req)
		return req
	}

	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, ClientRequestDigest(m))
	if sameES(replica.currentES(), esA) {
		t.Fatalf("test setup: replica's own ES must differ from the round's")
	}
	if _, err := replica.validateCommit(commit(1, candidates, rankings), m); err != nil {
		t.Fatalf("valid COMMIT from another epoch should be applied, got: %v", err)
	}

	// Same round, but one candidate presented as signed under a different ES.
	candidates, rankings, _ = rankingRoundFor(nodes, 2, esA, ClientRequestDigest(m))
	resignCandidate(nodes[3], candidates[3], esB)
	_, err := replica.validateCommit(commit(2, candidates, rankings), m)
	if err == nil || !strings.Contains(err.Error(), "epoch") {
		t.Fatalf("COMMIT mixing two epochs should be rejected on e, got: %v", err)
	}
}

// The client re-verifies RankingProtocol evidence from the evidence alone:
// a REPLY whose candidates/rankings don't all share one epoch is rejected.
func TestCheckRankingSelectionRejectsMixedES(t *testing.T) {
	nodes, keys := evidenceCluster(t)
	candidates, rankings, ref := rankingRound(nodes, 1, esA)
	winner, err := aggregateRankings(rankings, candidates, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer := candidateAnswerByNodeID(candidates, winner)

	if err := CheckRankingSelection(answer, ref.proposerID, ref.seqNum, ref.attempt, ref.dm,
		candidates, rankings, pAggFor(rankings, esA), keys, 3); err != nil {
		t.Fatalf("untampered ranking evidence should verify: %v", err)
	}

	resignCandidate(nodes[2], candidates[2], esB)
	err = CheckRankingSelection(answer, ref.proposerID, ref.seqNum, ref.attempt, ref.dm,
		candidates, rankings, pAggFor(rankings, esA), keys, 3)
	if err == nil || !strings.Contains(err.Error(), "epoch") {
		t.Fatalf("mixed-epoch ranking evidence should be rejected on e, got: %v", err)
	}
}

// The same holds for Verification/Selection REPLY ACCEPTED messages.
func TestCheckReplyProofRejectsMixedESAccepted(t *testing.T) {
	nodes, keys, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeVerification)
	answer := "42"
	solHash := crypto.HashFields([]byte(answer))

	accepted := func(id int32, es *pb.EpochState) *pb.Accepted {
		a := &pb.Accepted{MsgType: MsgType(KindAccepted, config.ModeVerification), NodeId: id, SeqNum: 7,
			RequestDigest: ClientRequestDigest(m), SolutionHash: solHash, ProposerId: 0, Epoch: es.Epoch}
		a.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(a))
		return a
	}
	reply := func(acc ...*pb.Accepted) *pb.ClientResponse {
		resp := &pb.ClientResponse{MsgType: KindReply, Answer: answer, Success: true,
			SeqNum: 7, ClientId: m.ClientId, Timestamp: m.Timestamp, Accepted: acc}
		resp.ProposerSig = SignReplyForTest(nodes[0].privKey, resp, 0, config.ModeVerification)
		return resp
	}

	if _, err := CheckReplyProof(reply(accepted(1, esA), accepted(2, esA)), m, 0, keys, 3, nil); err != nil {
		t.Fatalf("untampered ACCEPTED should verify: %v", err)
	}
	_, err := CheckReplyProof(reply(accepted(1, esA), accepted(2, esB)), m, 0, keys, 3, nil)
	if err == nil || !strings.Contains(err.Error(), "epoch") {
		t.Fatalf("ACCEPTED signed under two epochs should be rejected on e, got: %v", err)
	}
}
