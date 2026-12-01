package node

import (
	"context"
	"crypto/ed25519"
	"strings"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"

	"google.golang.org/protobuf/proto"
)

// msgTypeCluster builds four nodes and one client on an in-memory PKI, with
// no network — enough to call handlers directly and to sign as the client.
func msgTypeCluster(t *testing.T) ([]*Node, map[int32]ed25519.PublicKey, string, ed25519.PrivateKey) {
	t.Helper()
	cfg := &config.Config{
		Consensus:  config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3, CheckpointInterval: 10, ByzantineSilentSec: 1},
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

// signedRequest builds a REQUEST of type protocol, signed by the client.
func signedRequest(clientID string, key ed25519.PrivateKey, prompt string, protocol config.ConsensusMode) *pb.ClientRequest {
	m := &pb.ClientRequest{
		MsgType:   KindRequest,
		Prompt:    prompt,
		ClientId:  clientID,
		Type:      string(protocol),
		Timestamp: testTimestamp("req-" + string(protocol)),
	}
	m.Signature = crypto.Sign(key, BuildClientRequestPayload(m))
	return m
}

// A signed PREPARE cannot be passed off as an ACCEPT. Before msg_type, the two
// signed byte-identical layouts, so a replica holding a proposer's PREPARE
// over prompt t held a valid ACCEPT signature over answer t — and with the
// real ACCEPT for the same (p, n), a fabricated equivocation proof against an
// honest proposer (§5).
func TestPrepareSignatureDoesNotVerifyAsAccept(t *testing.T) {
	nodes, keys, _, _ := msgTypeCluster(t)
	es := nodes[0].currentES()
	dm := crypto.HashFields([]byte("d_m"))

	prepareSig := crypto.Sign(nodes[0].privKey,
		BuildPreparePayload(MsgType(KindPrepare, config.ModeSelection), 0, 7, 1, es.Epoch, dm))

	for _, accept := range []string{MsgType(KindAccept, config.ModeSelection), MsgType(KindAccept, config.ModeVerification)} {
		if crypto.Verify(keys[0], BuildAcceptPayload(accept, 0, 7, 1, es.Epoch, dm, nil, nil), prepareSig) {
			t.Errorf("a PREPARE signature verifies as %s", accept)
		}
	}
	// Nor as the other protocol's PREPARE, nor as a RANK (whose tuple only
	// adds D(C) to PREPARE's).
	if crypto.Verify(keys[0], BuildPreparePayload(MsgType(KindPrepare, config.ModeRanking), 0, 7, 1, es.Epoch, dm), prepareSig) {
		t.Error("a PREPARE/selection signature verifies as PREPARE/ranking")
	}
	if crypto.Verify(keys[0], buildRankRequestPayload(MsgType(KindRank, config.ModeRanking), 0, 7, 1, es, dm, nil), prepareSig) {
		t.Error("a PREPARE/selection signature verifies as RANK/ranking")
	}
}

// Selection's ACCEPT binds D(C): a proposer that signs over one candidate set
// and attaches another is refused, so it cannot show different validators
// different sets under one signed ACCEPT.
func TestSelectionAcceptBindsCandidateSet(t *testing.T) {
	nodes, _, clientID, clientKey := msgTypeCluster(t)
	proposer, validator := nodes[0], nodes[1]
	es := proposer.currentES()

	m := signedRequest(clientID, clientKey, "pick the best", config.ModeSelection)
	dm := ClientRequestDigest(m)
	ref := roundRef{protocol: config.ModeSelection, proposerID: 0, seqNum: 1, dm: dm, epoch: es.Epoch}
	signed := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "b"), nodes[2].ownCandidate(ref, "c")}
	sent := signed[:2] // a genuinely signed subset — only D(C) tells them apart

	acceptType := MsgType(KindAccept, config.ModeSelection)
	req := &pb.AcceptRequest{
		MsgType:        acceptType,
		ProposedAnswer: "a",
		ProposerId:     0,
		SeqNum:         1,
		RequestDigest:  dm,
		SolutionHash:   crypto.HashFields([]byte("a")),
		Candidates:     sent,
		Epoch:          es.Epoch,
	}
	req.ProposerSig = crypto.Sign(proposer.privKey,
		BuildAcceptPayload(acceptType, 0, 1, 1, es.Epoch, dm, crypto.HashFields([]byte("a")), candidateSetHash(signed)))

	a, err := validator.Accept(context.Background(), req)
	if err == nil || !strings.Contains(err.Error(), "invalid proposer signature") {
		t.Fatalf("ACCEPT over a different candidate set should be refused on the proposer signature, got %v, %v", a, err)
	}
}

// A refusal that is not about the solution sends no ACCEPTED and no REJECT —
// nothing the proposer could count — and an ACCEPT for a protocol that has
// none is refused the same way instead of falling through.
func TestAcceptRefusalSendsNoAccepted(t *testing.T) {
	nodes, _, _, _ := msgTypeCluster(t)
	validator := nodes[1]
	base := func(msgType string, seq int64) *pb.AcceptRequest {
		return &pb.AcceptRequest{MsgType: msgType, ProposedAnswer: "x",
			ProposerId: 0, SeqNum: seq, Epoch: validator.currentES().Epoch}
	}

	for name, req := range map[string]*pb.AcceptRequest{
		"ranking has no ACCEPT": base(MsgType(KindAccept, config.ModeRanking), 1),
		"not an ACCEPT at all":  base(MsgType(KindPrepare, config.ModeSelection), 2),
		"no msg_type":           base("", 3),
	} {
		if a, err := validator.Accept(context.Background(), req); err == nil || a != nil || !strings.Contains(err.Error(), "msg_type") {
			t.Errorf("%s: got ACCEPTED %v, err %v; want no ACCEPTED, refused on msg_type", name, a, err)
		}
	}

	validator.SetByzantineMode(string(ByzantineAlwaysReject))
	if a, err := validator.Accept(context.Background(), base(MsgType(KindAccept, config.ModeVerification), 4)); err == nil || a != nil {
		t.Errorf("always_reject: got ACCEPTED %v, err %v; want no ACCEPTED", a, err)
	}
}

// commitWith signs a COMMIT of msgType from proposer 0 over the given evidence,
// for request m (bound by d_m; a COMMIT carries no m itself).
func commitWith(nodes []*Node, m *pb.ClientRequest, msgType string, seq int64, solHash []byte, es *pb.EpochState,
	accepted []*pb.Accepted, candidates []*pb.Prepared) *pb.CommitRequest {
	req := &pb.CommitRequest{MsgType: msgType, ProposerId: 0, SeqNum: seq,
		RequestDigest: ClientRequestDigest(m), SolutionHash: solHash, Accepted: accepted, Candidates: candidates,
		Epoch: es.Epoch}
	req.ProposerSig = SignCommitForTest(nodes[0].privKey, req)
	return req
}

// The protocol a COMMIT is applied under comes from its signed msg_type, and
// every piece of evidence must carry that protocol's msg_type: a genuinely
// signed ACCEPTED/verification cannot be counted in a COMMIT/selection, and a
// COMMIT naming no known protocol is refused rather than applied under an
// arbitrary reputation family.
func TestValidateCommitChecksMsgTypes(t *testing.T) {
	nodes, _, clientID, clientKey := msgTypeCluster(t)
	mFor := func(protocol config.ConsensusMode) *pb.ClientRequest { // the client request a COMMIT of protocol is for
		return clientRequestFor(clientID, clientKey, "req", "p", protocol)
	}
	replica := nodes[3]
	es := nodes[0].currentES()
	solHash := crypto.HashFields([]byte("x"))

	acceptedAs := func(protocol, mode config.ConsensusMode, id int32, seq int64, setHash []byte) *pb.Accepted {
		a := &pb.Accepted{MsgType: MsgType(KindAccepted, protocol), NodeId: id, ProposerId: 0, SeqNum: seq,
			RequestDigest: ClientRequestDigest(mFor(mode)), SolutionHash: solHash, CandidateSetHash: setHash, Epoch: es.Epoch}
		a.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(a))
		return a
	}
	v := config.ModeVerification

	// Sanity: a well-formed verification COMMIT applies.
	ok := commitWith(nodes, mFor(v), MsgType(KindCommit, v), 1, solHash, es,
		[]*pb.Accepted{acceptedAs(v, v, 1, 1, nil), acceptedAs(v, v, 2, 1, nil)}, nil)
	if protocol, err := replica.validateCommit(ok, mFor(v)); err != nil || protocol != v {
		t.Fatalf("valid verification COMMIT: protocol %q, err %v", protocol, err)
	}

	// Verification ACCEPTED presented as a selection round's quorum.
	sel := config.ModeSelection
	ref := roundRef{protocol: sel, proposerID: 0, seqNum: 2, dm: ClientRequestDigest(mFor(sel)), epoch: es.Epoch}
	candidates := []*pb.Prepared{nodes[0].ownCandidate(ref, "x"), nodes[1].ownCandidate(ref, "y"), nodes[2].ownCandidate(ref, "z")}
	mixed := commitWith(nodes, mFor(sel), MsgType(KindCommit, sel), 2, solHash, es,
		[]*pb.Accepted{acceptedAs(v, sel, 1, 2, nil), acceptedAs(v, sel, 2, 2, nil)}, candidates)
	if _, err := replica.validateCommit(mixed, mFor(sel)); err == nil || !strings.Contains(err.Error(), "msg_type") {
		t.Errorf("ACCEPTED/verification inside COMMIT/selection should be rejected on msg_type, got %v", err)
	}

	for i, bad := range []string{"COMMIT/foo", MsgType(KindAccept, v), ""} {
		req := commitWith(nodes, mFor(v), bad, int64(10+i), solHash, es,
			[]*pb.Accepted{acceptedAs(v, v, 1, int64(10+i), nil), acceptedAs(v, v, 2, int64(10+i), nil)}, nil)
		if _, err := replica.validateCommit(req, mFor(v)); err == nil || !strings.Contains(err.Error(), "msg_type") {
			t.Errorf("COMMIT with msg_type %q should be rejected, got %v", bad, err)
		}
	}

	// Evidence of a kind the protocol does not have.
	wrongShape := commitWith(nodes, mFor(v), MsgType(KindCommit, v), 20, solHash, es,
		[]*pb.Accepted{acceptedAs(v, v, 1, 20, nil), acceptedAs(v, v, 2, 20, nil)}, candidates)
	if _, err := replica.validateCommit(wrongShape, mFor(v)); err == nil || !strings.Contains(err.Error(), "carries candidates") {
		t.Errorf("verification COMMIT carrying candidates should be rejected, got %v", err)
	}

	// Every COMMIT names its solution: one without d_s is refused.
	noSolution := commitWith(nodes, mFor(v), MsgType(KindCommit, v), 22, nil, es,
		[]*pb.Accepted{acceptedAs(v, v, 1, 22, nil), acceptedAs(v, v, 2, 22, nil)}, nil)
	if _, err := replica.validateCommit(noSolution, mFor(v)); err == nil || !strings.Contains(err.Error(), "d_s") {
		t.Errorf("COMMIT without d_s should be rejected, got %v", err)
	}

	// The COMMIT signs its e, and every item must carry that same e.
	otherES := proto.Clone(es).(*pb.EpochState)
	otherES.Epoch++
	wrongES := commitWith(nodes, mFor(v), MsgType(KindCommit, v), 21, solHash, otherES,
		[]*pb.Accepted{acceptedAs(v, v, 1, 21, nil), acceptedAs(v, v, 2, 21, nil)}, nil)
	if _, err := replica.validateCommit(wrongES, mFor(v)); err == nil || !strings.Contains(err.Error(), "epoch") {
		t.Errorf("COMMIT whose e differs from its evidence's should be rejected on e, got %v", err)
	}
}

// A REQUEST's msg_type is the bare "REQUEST", as in the paper's
// ⟨REQUEST, t, type, τc, c⟩: the protocol is signed once, in type, and the
// proposer and every validator refuse any other msg_type.
func TestClientRequestMsgTypeIsRequest(t *testing.T) {
	nodes, _, clientID, clientKey := msgTypeCluster(t)

	good := signedRequest(clientID, clientKey, "p", config.ModeSelection)
	if err := nodes[0].verifyClientSignature(good); err != nil {
		t.Fatalf("well-formed request refused: %v", err)
	}

	// The old "<KIND>/<protocol>" form is refused: the protocol is only in type.
	suffixed := &pb.ClientRequest{MsgType: MsgType(KindRequest, config.ModeSelection), Prompt: "p",
		ClientId: clientID, Type: string(config.ModeSelection), Timestamp: 1}
	suffixed.Signature = crypto.Sign(clientKey, BuildClientRequestPayload(suffixed)) // genuinely signed
	if err := nodes[0].verifyClientSignature(suffixed); err == nil || !strings.Contains(err.Error(), "msg_type") {
		t.Errorf("request with msg_type REQUEST/selection should be refused, got %v", err)
	}
}
