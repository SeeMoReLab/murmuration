package node

import (
	"sort"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// This file implements the paper's epoch state (§4, before §4.1):
// ES = ⟨e, GS_e⟩, GS_e = ⟨gs_e_1,…,gs_e_N⟩, gs_e_i = ⟨cp_e_i, PR_e_i,
// {SQ_e_i,a}⟩ (no d_e_i — see NodeCheckpoint in the proto). Nodes at the same e
// hold the same ES, so a protocol message carries e alone — only RANK and
// RANKED carry the full ES, for the ranking weights — and a receiving node
// only responds if the message's e is its own stable e.
//
// Every node starts at the same genesis (e=0). ES then advances only when a
// checkpoint epoch becomes stable (paper §5.2, epoch.go): the epoch record
// ER_e carries GS_e, every replica recomputes it from GS_{e−1} and the
// certified checkpoint quorum (nextEpoch, checkpoint.go), and 2f+1 COMMITs
// make it stable. So every replica that certified the same epochs holds the
// same ES — nothing here moves on a COMMIT or a round count. Enforcement is
// unconditional: a node whose e differs from the proposer's stays silent.

// applicationFamilies lists the three families in a fixed, canonical order —
// used wherever GS_e's {SQ_e_i,a} map needs a deterministic iteration order
// (the wire ES).
var applicationFamilies = []string{
	string(config.ModeVerification),
	string(config.ModeSelection),
	string(config.ModeRanking),
}

// nodeCheckpoint is gs_e_i = ⟨cp_e_i, PR_e_i, {SQ_e_i,a}⟩ for one cluster
// node, as tracked locally by this node's observer.
type nodeCheckpoint struct {
	cp uint64             // paper's cp_e_i: the highest n of proposer i covered by a certified checkpoint
	pr float64            // paper's PR_e_i, derived from the certified history through epoch e
	sq map[string]float64 // paper's SQ_e_i,a, one entry per application family
}

// epochState is the paper's ES = ⟨e, GS_e⟩, as tracked locally by this node.
type epochState struct {
	epoch    uint64
	snapshot map[int32]nodeCheckpoint // GS_e — one entry per cluster node id
}

// genesisEpochState builds the paper's first epoch, e=0 (§4: e = 0,1,2,…),
// with every node at cp=0 (no checkpoint of any proposer yet), PR=1, SQ=1 for every
// application family — the scores of an empty certified history (the +1
// offset over an empty sum).
func genesisEpochState(ids []int32) epochState {
	snapshot := make(map[int32]nodeCheckpoint, len(ids))
	for _, id := range ids {
		sq := make(map[string]float64, len(applicationFamilies))
		for _, family := range applicationFamilies {
			sq[family] = 1
		}
		snapshot[id] = nodeCheckpoint{cp: 0, pr: 1, sq: sq}
	}
	return epochState{epoch: 0, snapshot: snapshot}
}

// clone returns an independent copy of es.
func (es epochState) clone() epochState {
	snapshot := make(map[int32]nodeCheckpoint, len(es.snapshot))
	for id, nc := range es.snapshot {
		sq := make(map[string]float64, len(nc.sq))
		for f, v := range nc.sq {
			sq[f] = v
		}
		nc.sq = sq
		snapshot[id] = nc
	}
	return epochState{epoch: es.epoch, snapshot: snapshot}
}

// wire returns es as the wire ES = ⟨e, GS_e⟩, carried in full: one
// NodeCheckpoint per node sorted by node id, each with its SQ entries in
// applicationFamilies order. Always a fresh message, so no caller can mutate
// this node's own state through it.
func (es epochState) wire() *pb.EpochState {
	ids := make([]int32, 0, len(es.snapshot))
	for id := range es.snapshot {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	gs := make([]*pb.NodeCheckpoint, 0, len(ids))
	for _, id := range ids {
		nc := es.snapshot[id]
		sq := make([]*pb.FamilySQ, 0, len(applicationFamilies))
		for _, family := range applicationFamilies {
			sq = append(sq, &pb.FamilySQ{Family: family, Sq: nc.sq[family]})
		}
		gs = append(gs, &pb.NodeCheckpoint{
			NodeId: id,
			Cp:     nc.cp,
			Pr:     nc.pr,
			Sq:     sq,
		})
	}
	return &pb.EpochState{Epoch: es.epoch, Gs: gs}
}

// currentES returns this node's own epoch state as the wire ES = ⟨e, GS_e⟩.
func (n *Node) currentES() *pb.EpochState {
	n.esMu.RLock()
	defer n.esMu.RUnlock()
	return n.es.wire()
}

// epochAcceptable reports whether this node answers a protocol message bound
// to epoch e: e must be one it has reached — no later than its own stable e,
// whose GS it couldn't vouch for — and at most 2x older (x =
// consensus.epoch_lag), in every protocol. A proposer binds its rounds to its
// own e − x (boundES), so nodes up to x stable epochs apart, either way,
// answer each other: one behind the proposer still holds e − x, one ahead
// still accepts it. With x = 0 only its own e passes (paper §4's ES_p = ES_r).
func (n *Node) epochAcceptable(e uint64) bool {
	n.esMu.RLock()
	defer n.esMu.RUnlock()
	own := n.es.epoch
	return e <= own && own-e <= 2*uint64(n.cfg.Consensus.EpochLag)
}

// boundES is the epoch state a new round binds to: this node's own stable ES,
// or with consensus.epoch_lag x > 0 the ES of max(e − x, 0) — its GS from
// this node's own kept epoch certificates, or genesis — so that nodes up to x
// epochs behind it hold it too.
func (n *Node) boundES() *pb.EpochState {
	n.esMu.RLock()
	own, lag := n.es.epoch, uint64(n.cfg.Consensus.EpochLag)
	if lag == 0 {
		defer n.esMu.RUnlock()
		return n.es.wire()
	}
	n.esMu.RUnlock()
	e := own - min(lag, own)
	if w := n.ownWireES(e); w != nil {
		return proto.Clone(w.es).(*pb.EpochState) // ownWireES's is shared, read-only
	}
	return n.currentES() // not reached while every certificate is kept
}

// rankerWeightsFromES is RankingProtocol's aggregation weight table, read from
// the epoch state the round is bound to: R = PR + SQ_ranking for each node's
// gs entry (paper §4.3: "each ranking is weighted using R^e_{r,a} derived from
// the epoch state ES to which the consensus instance is bound"). Every ranking
// in L signs this ES, so the proposer, every replica and the client compute
// the same table from signed data — the paper's P_agg is not needed. Nodes
// absent from GS get no entry (aggregateRankings then weighs them 1.0).
func rankerWeightsFromES(es *pb.EpochState) map[int32]float64 {
	return weightsFromES(es, applicationFamily(config.ModeRanking))
}

// weightsFromES is R^e_{i,a} = PR^e_i + SQ^e_{i,a} for every node in es's GS,
// family a (paper §3).
func weightsFromES(es *pb.EpochState, family string) map[int32]float64 {
	out := make(map[int32]float64, len(es.GetGs())) // node id → R^e_{i,a}
	for _, gs := range es.GetGs() {
		w := gs.Pr // R = PR + SQ_a, the SQ term added below
		for _, sq := range gs.Sq {
			if sq.Family == family {
				w += sq.Sq
			}
		}
		out[gs.NodeId] = w
	}
	return out
}
