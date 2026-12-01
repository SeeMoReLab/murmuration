package node

import (
	"bytes"
	"math"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// testGS is a small GS whose rows vary by node.
func testGS(pr float64) []*pb.NodeCheckpoint {
	gs := make([]*pb.NodeCheckpoint, 3)
	for i := range gs {
		gs[i] = &pb.NodeCheckpoint{NodeId: int32(i), Cp: uint64(10 * i), Pr: pr + float64(i),
			Sq: []*pb.FamilySQ{{Family: "ranking", Sq: 1.5}, {Family: "selection", Sq: 0.5}}}
	}
	return gs
}

// TestSameGSMatchesEncoding pins sameGS to bytes.Equal of the encodings, -0 and NaN included.
func TestSameGSMatchesEncoding(t *testing.T) {
	cases := [][2][]*pb.NodeCheckpoint{
		{testGS(1), testGS(1)},
		{testGS(1), testGS(2)},
		{testGS(0), testGS(math.Copysign(0, -1))},
		{testGS(math.NaN()), testGS(math.NaN())},
		{testGS(1), testGS(1)[:2]},
		{nil, nil},
	}
	diffFamily := testGS(1)
	diffFamily[1].Sq[0].Family = "verification"
	cases = append(cases, [2][]*pb.NodeCheckpoint{testGS(1), diffFamily})
	for i, c := range cases {
		want := bytes.Equal(encodeGS(c[0]), encodeGS(c[1]))
		if got := sameGS(c[0], c[1]); got != want {
			t.Errorf("case %d: sameGS = %v, encodings equal = %v", i, got, want)
		}
	}
}

// TestGSBytesCacheReturnsEncoding checks a cached GS comes back with its own encoding, never another's.
func TestGSBytesCacheReturnsEncoding(t *testing.T) {
	for _, pr := range []float64{1, 2, 1, 3, 2} {
		gs := testGS(pr)
		if !bytes.Equal(gsBytes(gs), encodeGS(gs)) {
			t.Fatalf("gsBytes differs from encodeGS for pr=%v", pr)
		}
	}
}

// TestCommitPartsPayloadIsSignedPayload pins buildCommitParts to commitSignedPayload for every protocol.
func TestCommitPartsPayloadIsSignedPayload(t *testing.T) {
	es := &pb.EpochState{Epoch: 3, Gs: testGS(1)}
	accepted := []*pb.Accepted{
		{MsgType: MsgType(KindAccepted, config.ModeSelection), NodeId: 1, ProposerId: 0, SeqNum: 7, Epoch: 3, RequestDigest: []byte("dm"), SolutionHash: []byte("ds"), CandidateSetHash: []byte("c"), Signature: []byte("s1")},
		{MsgType: MsgType(KindAccepted, config.ModeSelection), NodeId: 2, ProposerId: 0, SeqNum: 7, Epoch: 3, RequestDigest: []byte("dm"), SolutionHash: []byte("ds"), CandidateSetHash: []byte("c"), Signature: []byte("s2")},
	}
	candidates := []*pb.Prepared{
		{MsgType: MsgType(KindPrepared, config.ModeRanking), NodeId: 0, Answer: "a", ProposerId: 0, SeqNum: 7, Epoch: 3, RequestDigest: []byte("dm"), Signature: []byte("p0")},
		{MsgType: MsgType(KindPrepared, config.ModeRanking), NodeId: 1, Answer: "b", ProposerId: 0, SeqNum: 7, Epoch: 3, RequestDigest: []byte("dm"), Signature: []byte("p1")},
	}
	rankings := []*pb.Ranked{
		{MsgType: MsgType(KindRanked, config.ModeRanking), NodeId: 1, Order: []int32{1, 0}, ProposerId: 0, SeqNum: 7, RequestDigest: []byte("dm"), CandidateSetHash: []byte("c"), Es: es, Signature: []byte("r1")},
		{MsgType: MsgType(KindRanked, config.ModeRanking), NodeId: 2, Order: []int32{0, 1}, ProposerId: 0, SeqNum: 7, RequestDigest: []byte("dm"), CandidateSetHash: []byte("c"), Es: es, Signature: []byte("r2")},
	}
	pAgg := []*pb.NodeWeight{{NodeId: 1, Weight: 2}, {NodeId: 2, Weight: 1.5}}
	for _, protocol := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		req := &pb.CommitRequest{MsgType: MsgType(KindCommit, protocol), ProposerId: 0, SeqNum: 7, Attempt: 2, Epoch: 3,
			RequestDigest: []byte("dm"), SolutionHash: []byte("ds"), Accepted: accepted, Candidates: candidates, Rankings: rankings, PAgg: pAgg}
		parts := buildCommitParts(req)
		if !bytes.Equal(parts.payload, commitSignedPayload(req)) {
			t.Errorf("%s: buildCommitParts payload differs from commitSignedPayload", protocol)
		}
		if !bytes.Equal(parts.setHash, candidateSetHash(candidates)) {
			t.Errorf("%s: buildCommitParts D(C) differs from candidateSetHash", protocol)
		}
		for i, a := range accepted {
			if !bytes.Equal(parts.accepted[i], acceptedPayload(a)) {
				t.Errorf("%s: accepted payload %d differs", protocol, i)
			}
		}
		for i, r := range rankings {
			if !bytes.Equal(parts.rankings[i], rankingPayload(r)) {
				t.Errorf("%s: ranking payload %d differs", protocol, i)
			}
		}
	}
}
