package node

import (
	"fmt"
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// The leader proposes the oldest operation that has everything its
// E-PRE-PREPARE needs: proposer 0's interval, still gathering its disputed
// evidence, doesn't hold back proposer 1's, which gets epoch 1; once the
// gathering is in, proposer 0's goes first again (oldest cp, then lowest p).
func TestLeaderSkipsOperationStillGathering(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		// Proposer 0 equivocates: nodes 1 and 3 hold one ACCEPT, node 2 another — disputed.
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
		a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
		for _, nd := range nodes[1:] {
			a := a1
			if nd.id == 2 {
				a = a2
			}
			holding(t, nd, seq, a)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
		// Proposer 1: one ACCEPT everywhere — undisputed.
		m1 := clientRequestFor(clientID, clientKey, fmt.Sprintf("q%d", seq), "what is the capital of Spain", config.ModeVerification)
		b := nodes[1].signAccept(config.ModeVerification, m1, seq, "Madrid", nil, es.Epoch)
		for _, nd := range []*Node{nodes[0], nodes[2], nodes[3]} {
			holding(t, nd, seq, b)
			nd.setStatus(instanceKey{1, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			nd.recordClientTimestamp(m1.ClientId, m1.Timestamp)
		}
	}
	expireAll(nodes)

	leader := nodes[0]
	hold := func(p int32, reporters ...int) []*pb.CheckpointReport {
		t.Helper()
		var cq []*pb.CheckpointReport
		leader.ckpt.mu.Lock()
		defer leader.ckpt.mu.Unlock()
		if leader.ckpt.reports[p] == nil {
			leader.ckpt.reports[p] = map[int64]map[int32]*pb.CheckpointReport{2: {}}
		}
		for _, r := range reporters {
			rep := nodes[r].buildReport(p, 2)
			if rep == nil {
				t.Fatalf("node %d has no complete interval of proposer %d", r, p)
			}
			leader.ckpt.reports[p][2][int32(r)] = rep
			cq = append(cq, rep)
		}
		if leader.ckpt.quorumAt[p] == nil {
			leader.ckpt.quorumAt[p] = map[int64]time.Time{}
		}
		leader.ckpt.quorumAt[p][2] = time.Now().Add(-time.Hour) // past its grace
		return cq
	}
	cq0 := hold(0, 1, 2, 3)
	hold(1, 0, 2, 3)
	op0 := &checkpointOp{p: 0, cp: 2, cq: cq0}
	if len(leader.rowDisputes(op0)) == 0 {
		t.Fatal("proposer 0's interval is not disputed")
	}
	dcq0 := string(refsDigest(leader.reportRefsOf(cq0)))
	g := &gathered{cp: 2} // its gathering, still out
	leader.ckpt.mu.Lock()
	if leader.ckpt.gather[0] == nil {
		leader.ckpt.gather[0] = map[string]*gathered{}
	}
	leader.ckpt.gather[0][dcq0] = g
	leader.ckpt.mu.Unlock()

	genesis := genesisEpochState([]int32{0, 1, 2, 3})
	pp, _, _ := leader.buildProposal(0, 0, nil, genesis)
	if pp == nil || pp.Record.ProposerId != 1 || pp.Record.Epoch != 1 {
		t.Fatalf("while proposer 0's evidence is gathered, want proposer 1's interval as epoch 1; got %v", pp.GetRecord())
	}

	refs, evidence, _ := leader.gatherDisputed(op0, leader.rowDisputes(op0), 0)
	leader.ckpt.mu.Lock()
	g.refs, g.evidence, g.complete, g.done = refs, evidence, true, true
	leader.ckpt.mu.Unlock()
	pp, _, _ = leader.buildProposal(0, 0, nil, genesis)
	if pp == nil || pp.Record.ProposerId != 0 {
		t.Fatalf("with its evidence in, want proposer 0's interval (oldest cp, lowest p) first; got %v", pp.GetRecord())
	}
}
