package node

import (
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// TestRecordAckIsAlwaysPlainCount is B2's core regression test: the
// accept/commit quorum decided by recordAck must be an unconditional plain
// count of n.cfg.Consensus.Quorum ACCEPTED messages, in every protocol.
// Before B2, a weighted commit could fire with fewer than 2f+1 distinct
// accepts once a marginalized node's weight dropped.
// consensusState no longer even has a weight field for recordAck
// to consult (see consensus.go), so this test is really pinning the
// observable behavior that fact guarantees.
func TestRecordAckIsAlwaysPlainCount(t *testing.T) {
	// config.ModeRanking removed from this loop: post-§4.3-redesign, recordAck
	// is never called for ranking rounds (RankingProtocol has no Accept/
	// Accepted round at all — see finalizeRankingRound in
	// ranking_consensus.go). This assertion is moot for ranking; left
	// commented rather than deleted. See
	// TestRankingFinalizeUsesRankingsCountNotRecordAck below for the
	// replacement coverage.
	for _, mode := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection /*, config.ModeRanking */} {
		cfg := &config.Config{
			Consensus: config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3},
			Reputation: config.ReputationConfig{
				Gamma: 0.9, Delta: 0.9, Lambda: 0.9, Mu: 0.9,
				PRFloor: 0.1, PRCeiling: 2.0, SQFloor: 0.1, SQCeiling: 2.0,
			},
			Nodes: []config.NodeConfig{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
		}
		n := New(0, cfg, nil, nil, nil, nil, nil)

		state := &consensusState{
			label:   "client-0/1",
			mode:    mode,
			accepts: 1, // proposer counts itself
			done:    make(chan *pb.ClientResponse, 1),
		}

		// One more accept (2 total) must NOT reach quorum=3 — under the
		// pre-B2 weighted scheme this could have fired early once a
		// marginalized peer's weight made the "accepting" side cross a
		// fractional threshold below 3 distinct ACCEPTED.
		n.recordAck(state, &pb.Accepted{NodeId: 1})
		select {
		case resp := <-state.done:
			t.Fatalf("[mode=%s] quorum fired early with only 2 accepts: %+v", mode, resp)
		default:
		}

		// The third accept must reach quorum — the plain count still
		// works at all.
		n.recordAck(state, &pb.Accepted{NodeId: 2})
		select {
		case resp := <-state.done:
			if !resp.Success {
				t.Fatalf("[mode=%s] expected success at 3 accepts, got failure: %s", mode, resp.Error)
			}
		default:
			t.Fatalf("[mode=%s] quorum did not fire at 3 accepts", mode)
		}
	}
}

// TestRankingFinalizeUsesRankingsCountNotRecordAck is the replacement
// coverage for RankingProtocol, now that it never calls recordAck (see the
// comment on TestRecordAckIsAlwaysPlainCount above): finalizeRankingRound's
// success gate must be purely len(rankings) >= quorum.
func TestRankingFinalizeUsesRankingsCountNotRecordAck(t *testing.T) {
	cfg := &config.Config{
		Consensus: config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3, CheckpointInterval: 10},
		Reputation: config.ReputationConfig{
			Gamma: 0.9, Delta: 0.9, Lambda: 0.9, Mu: 0.9,
			PRFloor: 0.1, PRCeiling: 2.0, SQFloor: 0.1, SQCeiling: 2.0,
		},
		Nodes: []config.NodeConfig{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
	}
	n := New(0, cfg, nil, nil, nil, nil, nil)

	candidates := []*pb.Prepared{{NodeId: 0, Answer: "a"}, {NodeId: 1, Answer: "b"}}
	req := &pb.ClientRequest{ClientId: "client-0", Timestamp: 1}

	belowQuorum := []*pb.Ranked{{NodeId: 0, Order: []int32{0, 1}}, {NodeId: 1, Order: []int32{0, 1}}}
	resp := n.finalizeRankingRound(req, 1, 1, nil, candidates, belowQuorum, nil, "a", nil)
	if resp.Success {
		t.Fatalf("expected failure with %d rankings < quorum 3, got success", len(belowQuorum))
	}

	atQuorum := append(belowQuorum, &pb.Ranked{NodeId: 2, Order: []int32{0, 1}})
	resp = n.finalizeRankingRound(req, 2, 1, nil, candidates, atQuorum, nil, "a", nil)
	if !resp.Success {
		t.Fatalf("expected success with %d rankings == quorum 3, got failure: %s", len(atQuorum), resp.Error)
	}
}
