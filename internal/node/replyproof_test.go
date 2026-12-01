package node

import (
	"strings"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// RankingProtocol's weights are R = PR + SQ_ranking of each node's row in
// the ES — no other family's SQ counts.
func TestRankerWeightsFromES(t *testing.T) {
	es := &pb.EpochState{Epoch: 3, Gs: []*pb.NodeCheckpoint{
		{NodeId: 0, Pr: 1.5, Sq: []*pb.FamilySQ{{Family: "verification", Sq: 9}, {Family: "ranking", Sq: 0.5}}},
		{NodeId: 1, Pr: 0.2, Sq: []*pb.FamilySQ{{Family: "ranking", Sq: 1.8}}},
	}}
	got := rankerWeightsFromES(es)
	if got[0] != 2.0 || got[1] != 2.0 || len(got) != 2 {
		t.Fatalf("weights = %v, want {0: 2, 1: 2}", got)
	}
}

// The REPLY payload is the paper's ⟨REPLY, p, n, c, τc, s, E⟩: changing any
// of p, n, c, τc, s, or E (here P_agg and L on a ranking reply) changes the
// signed bytes.
func TestBuildReplyPayloadBindsTupleFields(t *testing.T) {
	replyType := config.ModeRanking // BuildReplyPayload takes the protocol; msg_type is always "REPLY"
	rankings := []*pb.Ranked{{NodeId: 1, Order: []int32{1}, Signature: []byte("s1")}}
	pAgg := []*pb.NodeWeight{{NodeId: 1, Weight: 2}}
	base := func() []byte {
		return BuildReplyPayload(replyType, 0, 42, 1, "client-0", 7, "answer", nil, nil, rankings, pAgg)
	}
	ref := string(base())
	for name, other := range map[string][]byte{
		"p":     BuildReplyPayload(replyType, 1, 42, 1, "client-0", 7, "answer", nil, nil, rankings, pAgg),
		"n":     BuildReplyPayload(replyType, 0, 43, 1, "client-0", 7, "answer", nil, nil, rankings, pAgg),
		"c":     BuildReplyPayload(replyType, 0, 42, 1, "client-1", 7, "answer", nil, nil, rankings, pAgg),
		"τc":    BuildReplyPayload(replyType, 0, 42, 1, "client-0", 8, "answer", nil, nil, rankings, pAgg),
		"s":     BuildReplyPayload(replyType, 0, 42, 1, "client-0", 7, "other", nil, nil, rankings, pAgg),
		"L":     BuildReplyPayload(replyType, 0, 42, 1, "client-0", 7, "answer", nil, nil, nil, pAgg),
		"P_agg": BuildReplyPayload(replyType, 0, 42, 1, "client-0", 7, "answer", nil, nil, rankings, []*pb.NodeWeight{{NodeId: 1, Weight: 3}}),
	} {
		if string(other) == ref {
			t.Errorf("REPLY payload does not bind %s", name)
		}
	}
	if !strings.Contains(ref, "answer") {
		t.Fatal("answer must be in the payload")
	}
}
