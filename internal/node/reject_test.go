package node

import (
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// A REJECT signs its reason, and with it the protocol: a REJECT/WRONG_ANSWER
// doesn't verify as a REJECT/WRONG_SELECTION or as an ACCEPTED over the same
// fields, and each reason names one protocol.
func TestRejectSignatureBindsReason(t *testing.T) {
	nodes, _, _, _ := msgTypeCluster(t)
	es := nodes[1].currentES()
	r := nodes[1].buildReject(config.ModeVerification, 0, 7, 1, es.Epoch, []byte("dm"), []byte("ds"), nil)
	pub := nodes[1].pubKey
	if !crypto.Verify(pub, rejectPayload(r), r.Signature) {
		t.Fatal("honest REJECT does not verify")
	}
	asSelection := BuildRejectPayload(RejectType(RejectWrongSelection), 0, 7, 1, es.Epoch, []byte("dm"), []byte("ds"), nil, 1)
	asAccepted := BuildAcceptedPayload(MsgType(KindAccepted, config.ModeVerification), 0, 7, 1, es.Epoch, []byte("dm"), []byte("ds"), nil, 1)
	if crypto.Verify(pub, asSelection, r.Signature) || crypto.Verify(pub, asAccepted, r.Signature) {
		t.Fatal("a REJECT/WRONG_ANSWER signature verified as another message")
	}
	for reason, want := range map[string]config.ConsensusMode{
		RejectWrongAnswer: config.ModeVerification, RejectWrongSelection: config.ModeSelection, RejectWrongAggregation: config.ModeRanking,
	} {
		if got, err := rejectProtocolOf(RejectType(reason)); err != nil || got != want {
			t.Errorf("%s: protocol %q (%v), want %q", reason, got, err, want)
		}
	}
	if _, err := rejectProtocolOf("REJECT/MISMATCH"); err == nil {
		t.Error("REJECT/MISMATCH is not a REJECT reason")
	}
}

// The proposer ends an attempt once REJECTs put 2f+1 ACCEPTED out of reach —
// f+1 distinct validators at N = 3f+1 — and not before; a validator's second
// REJECT counts once.
func TestRecordRejectEndsRoundAtFPlusOne(t *testing.T) {
	nodes, _, _, _ := msgTypeCluster(t)
	p := nodes[0]
	state := &consensusState{done: make(chan *pb.ClientResponse, 1), accepts: 1}
	reject := func(id int32) *pb.Reject {
		return &pb.Reject{MsgType: RejectType(RejectWrongAnswer), NodeId: id}
	}
	p.recordReject(state, reject(1))
	p.recordReject(state, reject(1))
	select {
	case <-state.done:
		t.Fatal("ended after one validator's REJECT (sent twice)")
	default:
	}
	p.recordReject(state, reject(2))
	select {
	case resp := <-state.done:
		if resp.Success {
			t.Fatal("f+1 REJECTs signalled success")
		}
	default:
		t.Fatal("f+1 REJECTs did not end the attempt")
	}
}

// The proposer counts only a REJECT that is authentic and refuses exactly its
// round's solution.
func TestValidatePeerReject(t *testing.T) {
	nodes, _, _, _ := msgTypeCluster(t)
	es := nodes[0].currentES()
	state := &consensusState{mode: config.ModeVerification, seqNum: 7, attempt: 1, dm: []byte("dm"), solHash: []byte("ds"), epoch: es.Epoch}
	good := func() *pb.Reject {
		return nodes[1].buildReject(config.ModeVerification, 0, 7, 1, es.Epoch, []byte("dm"), []byte("ds"), nil)
	}
	if !nodes[0].validatePeerReject(1, good(), state, nil) {
		t.Fatal("honest REJECT dropped")
	}
	for name, mutate := range map[string]func(r *pb.Reject){
		"spoofed sender":   func(r *pb.Reject) { r.NodeId = 2 },
		"other solution":   func(r *pb.Reject) { r.SolutionHash = []byte("other") },
		"other attempt":    func(r *pb.Reject) { r.Attempt = 2 },
		"wrong protocol":   func(r *pb.Reject) { r.MsgType = RejectType(RejectWrongSelection) },
		"broken signature": func(r *pb.Reject) { r.Signature = corruptSig(r.Signature) },
	} {
		r := good()
		mutate(r)
		if nodes[0].validatePeerReject(1, r, state, nil) {
			t.Errorf("%s: REJECT counted", name)
		}
	}
}
