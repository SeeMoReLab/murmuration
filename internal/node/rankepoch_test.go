package node

import (
	"context"
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	pb "murmuration/internal/pb"
)

// epochMovingRanker ranks after moving its node's stable epoch to e — epochs
// that became stable while the node's judge was thinking.
type epochMovingRanker struct {
	n *Node
	e uint64
}

func (r epochMovingRanker) Rank(_ context.Context, _ string, candidates []string) ([]int, error) {
	r.n.esMu.Lock()
	r.n.es.epoch = r.e
	r.n.esMu.Unlock()
	order := make([]int, len(candidates))
	for i := range order {
		order[i] = i
	}
	return order, nil
}

// A RANK's epoch is checked once, when it arrives: a validator whose epoch
// moves past the RANK's window while it ranks still signs its ranking, over
// its own ES of the RANK's e.
func TestRankEpochCheckedOnArrival(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	genesis := nodes[0].currentES() // e = 0
	r := nodes[3]
	r.cfg.Consensus.EpochLag = 0
	r.SetRanker(epochMovingRanker{n: r, e: 5}) // own e 0 → 5 during the judge call: e 0 out of the window

	m := clientRequestFor(clientID, clientKey, "rank-epoch", "pick one", config.ModeRanking)
	prep := nodes[0].signPrepare(config.ModeRanking, m, 1, genesis.Epoch)
	nodes[0].recordPrepare(prep, config.ModeRanking)
	ref := roundRef{config.ModeRanking, 0, 1, dmOf(m), genesis.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "bb"), nodes[2].ownCandidate(ref, "ccc")}
	rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), Candidates: cands, Es: genesis}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := r.Rank(ctx, rank)
	if err != nil {
		t.Fatalf("epochs that became stable while ranking ended the round: %v", err)
	}
	if !sameES(got.Es, genesis) {
		t.Fatalf("RANKED signs ES of e %d, want its own ES of the RANK's e 0", got.Es.GetEpoch())
	}
	if r.epochAcceptable(0) {
		t.Fatal("test setup: e 0 should be out of the window at own e 5")
	}
}
