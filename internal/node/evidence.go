package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is the single home of the message types every signed message
// carries, and of what a piece of replica evidence — an Accepted (ACCEPTED),
// Prepared (PREPARED) or Ranked (RANKED) — signs and how it is bound to its
// round.
//
// Every one of them is self-contained, like the paper's tuples
// ⟨ACCEPTED, p, n, e, d_m, d_s, r⟩σr, ⟨PREPARED, p, n, e, d_m, s_r(t), r⟩σr
// and ⟨RANKED, p, n, ES, d_m, D(C), π_r, r⟩σr: each item carries every field
// its signature covers, so it verifies on its own, outside the COMMIT or
// REPLY that happens to carry it. The container is then checked against the
// items (roundRef), never the other way round.
//
// The round's epoch e is signed into every item, and COMMIT signs it too: a
// replica requires the COMMIT's e to be the one every item carries, so a
// proposer cannot misstate it — changing an item's e breaks that item's
// signature, and evidence signed under two different epochs cannot all bind
// to one roundRef. Nodes at the same e hold the same ES, so only RANK and
// RANKED carry the full ES = ⟨e, GS_e⟩: the ranking weights come from the GS
// the rankings in L sign (rankerWeightsFromES, checkPAgg). REPLY carries no
// e (the paper's REPLY has none); the client reads it from the evidence.
//
// Every payload follows the paper's tuple field for field and in its order,
// ⟨KIND, p, n, a, e, d_m, …⟩ (⟨KIND, p, n, a, ES, d_m, …⟩ on RANK and
// RANKED), with msg_type as KIND. a, the attempt of
// (p, n), is an addition to the paper's tuples: a proposer whose round for a
// request failed runs it again under the same (p, n) as attempt a+1
// (request_handler.go), and signing a keeps two attempts' messages from
// looking like one equivocating instance. A set of signed items
// inside a payload (C, Q_a, L) is one field, its setDigest D(·); P_agg is one
// field too (pAggField). So every payload has a fixed number of fields.

// ── Message types ────────────────────────────────────────────────────────────
//
// Every signed message carries msg_type = "<KIND>/<protocol>" and signs it as
// its first payload field — except REQUEST and REPLY, whose msg_type is the
// bare kind, as in the paper's ⟨REQUEST, t, type, τc, c⟩ and
// ⟨REPLY, p, n, c, τc, s, E⟩: REQUEST signs its protocol in its own `type`
// field, and a REPLY's protocol is that of the request its signed (c, τc)
// names, so neither needs it twice. Without msg_type the signed layouts collide — a PREPARE
// over prompt t is byte-identical to an ACCEPT over answer t — so a stored
// signature could be passed off as a different message, which is exactly what
// a fabricated equivocation proof would need. Verifiers never read the type a
// message claims and trust it: they rebuild the payload with the type they
// expect in that context and reject a message whose field differs.

// Message kinds: the part of msg_type before the slash (all of it, for
// REQUEST and REPLY).
const (
	KindRequest  = "REQUEST"
	KindAccept   = "ACCEPT"
	KindAccepted = "ACCEPTED"
	KindPrepare  = "PREPARE"
	KindPrepared = "PREPARED"
	KindRank     = "RANK"
	KindRanked   = "RANKED"
	KindCommit   = "COMMIT"
	KindReply    = "REPLY"
	KindReject   = "REJECT" // a validator's signed refusal of the solution; its msg_type carries the reason, not the protocol

	// KindSoloReply is the msg_type of the solo baseline's reply (cmd/bench -solo-node: one agent, no
	// consensus; BuildSoloReplyPayload). Not a protocol message: its own type, so it can't pass for a REPLY.
	KindSoloReply = "REPLY/solo"

	// Checkpointing (paper §5.1–5.3), all under checkpointProtocol. The §5.2
	// votes carry the paper's E- prefix, distinct from §3's PREPARE/COMMIT.
	KindCheckpoint   = "CHECKPOINT"    // CP_{p,r}, a checkpoint report (checkpoint.go)
	KindEpoch        = "EPOCH"         // ER_e, an epoch record (checkpoint.go)
	KindPrePrepare   = "E-PRE-PREPARE" // the epoch leader's proposal (epoch.go)
	KindEpochPrepare = "E-PREPARE"     // §5.2's prepare vote
	KindEpochCommit  = "E-COMMIT"      // §5.2's commit vote
	KindViewChange   = "VIEW-CHANGE"   // §5.3, a node's request for the next view (viewchange.go)
	KindNewView      = "NEW-VIEW"      // §5.3, the new leader's view installation (viewchange.go)
	KindProofReq     = "PROOF-REQ"     // the epoch leader's request for disputed evidence (optimistic reports, rows.go)
)

// checkpointProtocol is the protocol part of every §5 message's msg_type. It
// is not a consensus mode: no request ever runs it.
const checkpointProtocol config.ConsensusMode = "checkpoint"

// kindProtocols lists, per kind, the protocols that have such a message.
// REQUEST and REPLY are not here: their msg_type carries no protocol.
var kindProtocols = map[string][]config.ConsensusMode{
	KindAccept:   {config.ModeVerification, config.ModeSelection},
	KindAccepted: {config.ModeVerification, config.ModeSelection},
	KindPrepare:  {config.ModeSelection, config.ModeRanking},
	KindPrepared: {config.ModeSelection, config.ModeRanking},
	KindRank:     {config.ModeRanking},
	KindRanked:   {config.ModeRanking},
	KindCommit:   {config.ModeVerification, config.ModeSelection, config.ModeRanking},

	KindCheckpoint:   {checkpointProtocol},
	KindEpoch:        {checkpointProtocol},
	KindPrePrepare:   {checkpointProtocol},
	KindEpochPrepare: {checkpointProtocol},
	KindEpochCommit:  {checkpointProtocol},
	KindViewChange:   {checkpointProtocol},
	KindNewView:      {checkpointProtocol},
	KindProofReq:     {checkpointProtocol},
}

// REJECT reasons: the part of a REJECT's msg_type after the slash. Each names
// one protocol (rejectReasons), so a REJECT signs its protocol too.
const (
	RejectWrongAnswer      = "WRONG_ANSWER"      // verification: own answer ranks ahead of the proposer's
	RejectWrongSelection   = "WRONG_SELECTION"   // selection: re-rank of C picks another winner
	RejectWrongAggregation = "WRONG_AGGREGATION" // ranking: the COMMIT's aggregation is wrong
)

// rejectReasons maps each REJECT reason to the protocol it refuses in.
var rejectReasons = map[string]config.ConsensusMode{
	RejectWrongAnswer:      config.ModeVerification,
	RejectWrongSelection:   config.ModeSelection,
	RejectWrongAggregation: config.ModeRanking,
}

// RejectType returns a REJECT's msg_type for reason, e.g.
// RejectType(RejectWrongAnswer) == "REJECT/WRONG_ANSWER".
func RejectType(reason string) string {
	return KindReject + "/" + reason
}

// rejectReasonFor is the REJECT reason a refusal of the solution has under
// protocol.
func rejectReasonFor(protocol config.ConsensusMode) string {
	for reason, p := range rejectReasons {
		if p == protocol {
			return reason
		}
	}
	return ""
}

// rejectProtocolOf parses a REJECT's msgType and returns the protocol its
// reason names.
func rejectProtocolOf(msgType string) (config.ConsensusMode, error) {
	k, reason, ok := strings.Cut(msgType, "/")
	if !ok || k != KindReject {
		return "", fmt.Errorf("msg_type %q is not a %s message", msgType, KindReject)
	}
	protocol, ok := rejectReasons[reason]
	if !ok {
		return "", fmt.Errorf("msg_type %q: %s has no reason %q", msgType, KindReject, reason)
	}
	return protocol, nil
}

// MsgType returns the msg_type of a kind of message under protocol, e.g.
// MsgType(KindAccept, config.ModeSelection) == "ACCEPT/selection".
func MsgType(kind string, protocol config.ConsensusMode) string {
	return kind + "/" + string(protocol)
}

// protocolOf parses msgType, requiring it to be a message of kind under a
// protocol that has one, and returns that protocol.
func protocolOf(msgType, kind string) (config.ConsensusMode, error) {
	k, p, ok := strings.Cut(msgType, "/")
	if !ok || k != kind {
		return "", fmt.Errorf("msg_type %q is not a %s message", msgType, kind)
	}
	for _, allowed := range kindProtocols[kind] {
		if config.ConsensusMode(p) == allowed {
			return allowed, nil
		}
	}
	return "", fmt.Errorf("msg_type %q: %s has no %q protocol", msgType, kind, p)
}

// attemptOf is the attempt a message's attempt field names: 1, 2, …. An
// unset field (0) is attempt 1, so a message built without one is the
// instance's first attempt and signs the same bytes as one built with 1.
func attemptOf(a int32) int32 {
	if a < 1 {
		return 1
	}
	return a
}

// epochField is the signed encoding of an epoch e: Int64(e). Every protocol
// message but RANK and RANKED signs e alone.
func epochField(e uint64) []byte {
	return crypto.Int64Bytes(int64(e))
}

// esFields is the signed encoding of an epoch state ES = ⟨e, GS_e⟩, carried
// in full on RANK and RANKED: Int64(epoch), GS — see gsBytes. A nil ES encodes as epoch 0 with
// an empty GS, which no real epoch state ever produces: even genesis (e=0)
// has one gs entry per node.
func esFields(es *pb.EpochState) [][]byte {
	return [][]byte{epochField(es.GetEpoch()), gsBytes(es.GetGs())}
}

// gsBytes encodes GS_e = ⟨gs_e_1,…,gs_e_N⟩ in wire order, every gs_e_i =
// ⟨cp, PR, {SQ_a}⟩ nested in its own MakePayload:
//
//	MakePayload(MakePayload(Int32(node_id), Int64(cp), Float64(pr),
//	                        family, Float64(sq), …) …)
//
// The nesting keeps the variable-length GS unambiguous inside payloads that
// append further lists after ES (RANK, RANKED).
func gsBytes(gss []*pb.NodeCheckpoint) []byte {
	if c := gsCache.Load(); c != nil {
		for _, e := range *c {
			if sameGS(e.rows, gss) {
				return e.enc
			}
		}
	}
	enc := encodeGS(gss)
	rows := make([]*pb.NodeCheckpoint, len(gss)) // a private copy, so the entry can't change under the cache
	for i, gs := range gss {
		rows[i] = proto.Clone(gs).(*pb.NodeCheckpoint)
	}
	next := []gsCacheEntry{{rows: rows, enc: enc}}
	if c := gsCache.Load(); c != nil {
		next = append(next, (*c)[:min(len(*c), gsCacheSize-1)]...)
	}
	gsCache.Store(&next) // a lost race only drops an entry
	return enc
}

// gsCacheEntry is one GS and its encoding.
type gsCacheEntry struct {
	rows []*pb.NodeCheckpoint
	enc  []byte
}

// gsCacheSize bounds the GS encodings kept, newest first.
const gsCacheSize = 8

// gsCache holds the latest GS encodings: GS changes only on a stable epoch.
var gsCache atomic.Pointer[[]gsCacheEntry]

// encodeGS is the GS encoding gsBytes returns, built once per distinct GS.
func encodeGS(gss []*pb.NodeCheckpoint) []byte {
	size := 0 // the encoding's exact length, so it is allocated once
	for _, gs := range gss {
		size += 4 + gsEntrySize(gs)
	}
	buf := make([]byte, 0, size)
	for _, gs := range gss {
		buf = binary.BigEndian.AppendUint32(buf, uint32(gsEntrySize(gs)))
		buf = appendUint32Field(buf, uint32(gs.NodeId))
		buf = appendUint64Field(buf, uint64(int64(gs.Cp)))
		buf = appendUint64Field(buf, math.Float64bits(gs.Pr))
		for _, sq := range gs.Sq {
			buf = appendField(buf, []byte(sq.Family))
			buf = appendUint64Field(buf, math.Float64bits(sq.Sq))
		}
	}
	return buf
}

// gsEntrySize is the length of one gs_e_i's MakePayload in gsBytes.
func gsEntrySize(gs *pb.NodeCheckpoint) int {
	size := (4 + 4) + (4 + 8) + (4 + 8) // node id, cp, PR
	for _, sq := range gs.Sq {
		size += (4 + len(sq.Family)) + (4 + 8)
	}
	return size
}

// appendField appends f to buf as one MakePayload field: its 4-byte length, then f.
func appendField(buf, f []byte) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(f)))
	return append(buf, f...)
}

// appendUint32Field appends v as one 4-byte big-endian MakePayload field.
func appendUint32Field(buf []byte, v uint32) []byte {
	buf = binary.BigEndian.AppendUint32(buf, 4)
	return binary.BigEndian.AppendUint32(buf, v)
}

// appendUint64Field appends v as one 8-byte big-endian MakePayload field.
func appendUint64Field(buf []byte, v uint64) []byte {
	buf = binary.BigEndian.AppendUint32(buf, 8)
	return binary.BigEndian.AppendUint64(buf, v)
}

// esDigest names an epoch state by the bytes RANK and RANKED sign of it,
// HashFields(esFields(es)) — a ranking COMMIT's rankings_es_digest.
func esDigest(es *pb.EpochState) []byte {
	return crypto.HashFields(esFields(es)...)
}

// sameES reports whether two wire epoch states are identical: the same e and
// the same GS_e, node by node and field by field.
func sameES(a, b *pb.EpochState) bool {
	return a.GetEpoch() == b.GetEpoch() && sameGS(a.GetGs(), b.GetGs())
}

// sameGS reports whether a and b encode to the same gsBytes: floats compared by their bits.
func sameGS(a, b []*pb.NodeCheckpoint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.NodeId != y.NodeId || x.Cp != y.Cp || math.Float64bits(x.Pr) != math.Float64bits(y.Pr) || len(x.Sq) != len(y.Sq) {
			return false
		}
		for j := range x.Sq {
			if x.Sq[j].Family != y.Sq[j].Family || math.Float64bits(x.Sq[j].Sq) != math.Float64bits(y.Sq[j].Sq) {
				return false
			}
		}
	}
	return true
}

// candidatePayload encodes what a candidate's author signs — the paper's
// ⟨PREPARED, p, n, e, d_m, s_r(t), r⟩σr, with the attempt a after n:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m, answer, Int32(r))
func candidatePayload(c *pb.Prepared) []byte {
	return crypto.MakePayload([]byte(c.MsgType), crypto.Int32Bytes(c.ProposerId), crypto.Int64Bytes(c.SeqNum),
		crypto.Int32Bytes(attemptOf(c.Attempt)), epochField(c.Epoch), c.RequestDigest, []byte(c.Answer), crypto.Int32Bytes(c.NodeId))
}

// rankingPayload encodes what a ranking's author signs — the paper's
// ⟨RANKED, p, n, ES, d_m, D(C), π_r, r⟩σr:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), GS, d_m, D(C),
//	            MakePayload(Int32(π_r[0]), Int32(π_r[1]), …), Int32(r))
//
// π_r is nested in one field so r keeps its place after it. Binding D(C)
// ties the ranking to the exact candidate set its author saw, so a proposer
// that equivocates the set across rankers cannot present both rankings
// against one set.
func rankingPayload(r *pb.Ranked) []byte {
	order := make([][]byte, len(r.Order)) // π_r, one Int32 per ranked position
	for i, nid := range r.Order {
		order[i] = crypto.Int32Bytes(nid)
	}
	fields := [][]byte{[]byte(r.MsgType), crypto.Int32Bytes(r.ProposerId), crypto.Int64Bytes(r.SeqNum), crypto.Int32Bytes(attemptOf(r.Attempt))}
	fields = append(fields, esFields(r.Es)...)
	fields = append(fields, r.RequestDigest, r.CandidateSetHash, crypto.MakePayload(order...), crypto.Int32Bytes(r.NodeId))
	return crypto.MakePayload(fields...)
}

// BuildRejectPayload encodes the validator-signed REJECT payload, the
// ACCEPTED tuple's counterpart for a refusal:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m, d_s, [D(C),] Int32(r))
//
// D(C) is a field on REJECT/WRONG_SELECTION and REJECT/WRONG_AGGREGATION (the
// set the refused solution was chosen from), not on REJECT/WRONG_ANSWER.
func BuildRejectPayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm, solHash, candidateSetHash []byte, nodeID int32) []byte {
	fields := [][]byte{[]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt)),
		epochField(epoch), dm, solHash}
	if msgType != RejectType(RejectWrongAnswer) {
		fields = append(fields, candidateSetHash)
	}
	return crypto.MakePayload(append(fields, crypto.Int32Bytes(nodeID))...)
}

// rejectPayload encodes what a Reject's author signed — BuildRejectPayload
// over the message's own fields.
func rejectPayload(r *pb.Reject) []byte {
	return BuildRejectPayload(r.MsgType, r.ProposerId, r.SeqNum, r.Attempt, r.Epoch, r.RequestDigest, r.SolutionHash,
		r.CandidateSetHash, r.NodeId)
}

// acceptedPayload encodes what an Accepted's author signed —
// BuildAcceptedPayload over the message's own fields.
func acceptedPayload(a *pb.Accepted) []byte {
	return BuildAcceptedPayload(a.MsgType, a.ProposerId, a.SeqNum, a.Attempt, a.Epoch, a.RequestDigest, a.SolutionHash,
		a.CandidateSetHash, a.NodeId)
}

// ── Set digests and P_agg ────────────────────────────────────────────────────

// setDigest is D(X) of a set of signed items — the paper's D(C) of the
// candidate set, and the digests of Q_a / Q'_a and L that REPLY and COMMIT
// sign: the digest of every item's signed payload and signature, in the order
// given, which every caller keeps ascending by node_id (checkAscending).
//
//	D(X) = HashFields(HashFields(payload_1, σ_1), HashFields(payload_2, σ_2), …)
//
// Covering each item's own signature means D(C) names the set of signed
// PREPARED messages, as the paper's C is, not just their answers.
func setDigest(payloads, sigs [][]byte) []byte {
	items := make([][]byte, len(payloads)) // one digest per signed item
	for i := range payloads {
		items[i] = crypto.HashFields(payloads[i], sigs[i])
	}
	return crypto.HashFields(items...)
}

// candidateSetHash is D(C), the setDigest of the candidate set C.
func candidateSetHash(candidates []*pb.Prepared) []byte {
	payloads := make([][]byte, len(candidates))
	sigs := make([][]byte, len(candidates))
	for i, c := range candidates {
		payloads[i], sigs[i] = candidatePayload(c), c.Signature
	}
	return setDigest(payloads, sigs)
}

// acceptedSetDigest is D(Q) of a set of ACCEPTED messages (Q_a or Q'_a).
func acceptedSetDigest(accepted []*pb.Accepted) []byte {
	payloads := make([][]byte, len(accepted))
	sigs := make([][]byte, len(accepted))
	for i, a := range accepted {
		payloads[i], sigs[i] = acceptedPayload(a), a.Signature
	}
	return setDigest(payloads, sigs)
}

// rankingSetDigest is D(L) of the ranking set L.
func rankingSetDigest(rankings []*pb.Ranked) []byte {
	payloads := make([][]byte, len(rankings))
	sigs := make([][]byte, len(rankings))
	for i, r := range rankings {
		payloads[i], sigs[i] = rankingPayload(r), r.Signature
	}
	return setDigest(payloads, sigs)
}

// checkAscending reports an error unless ids are strictly ascending: the
// canonical order of every evidence set (paper §3.5: "C is ordered
// canonically by node identifier"), which also rules out duplicates.
func checkAscending(what string, ids []int32) error {
	for i := 1; i < len(ids); i++ {
		if ids[i-1] >= ids[i] {
			return fmt.Errorf("%s is not in strictly ascending node_id order", what)
		}
	}
	return nil
}

func acceptedIDs(xs []*pb.Accepted) []int32 {
	ids := make([]int32, len(xs))
	for i, x := range xs {
		ids[i] = x.NodeId
	}
	return ids
}

func candidateIDs(xs []*pb.Prepared) []int32 {
	ids := make([]int32, len(xs))
	for i, x := range xs {
		ids[i] = x.NodeId
	}
	return ids
}

func rankingIDs(xs []*pb.Ranked) []int32 {
	ids := make([]int32, len(xs))
	for i, x := range xs {
		ids[i] = x.NodeId
	}
	return ids
}

// sortAcceptedByNodeID puts accepted in ascending node_id order in place.
func sortAcceptedByNodeID(accepted []*pb.Accepted) {
	sort.SliceStable(accepted, func(i, j int) bool { return accepted[i].NodeId < accepted[j].NodeId })
}

// sortRankingsByNodeID puts rankings in ascending node_id order in place.
func sortRankingsByNodeID(rankings []*pb.Ranked) {
	sort.SliceStable(rankings, func(i, j int) bool { return rankings[i].NodeId < rankings[j].NodeId })
}

// pAggFor is the paper's P_agg for ranking set L under es: the certified
// reputation R^e_{r,ranking} of every ranker r in L, read from es
// (rankerWeightsFromES), in L's (ascending node_id) order. The proposer puts
// it in the REPLY and COMMIT; the client and every replica recompute it from
// the ES the rankings sign and require it to be identical (checkPAgg).
func pAggFor(rankings []*pb.Ranked, es *pb.EpochState) []*pb.NodeWeight {
	weights := rankerWeightsFromES(es)
	out := make([]*pb.NodeWeight, len(rankings))
	for i, r := range rankings {
		out[i] = &pb.NodeWeight{NodeId: r.NodeId, Weight: weights[r.NodeId]}
	}
	return out
}

// checkPAgg requires pAgg to be exactly pAggFor(rankings, es): the same
// rankers, in the same order, with the weights es certifies.
func checkPAgg(pAgg []*pb.NodeWeight, rankings []*pb.Ranked, es *pb.EpochState) error {
	want := pAggFor(rankings, es)
	if len(pAgg) != len(want) {
		return fmt.Errorf("P_agg lists %d rankers, L has %d", len(pAgg), len(want))
	}
	for i := range want {
		if pAgg[i].GetNodeId() != want[i].NodeId || pAgg[i].GetWeight() != want[i].Weight {
			return fmt.Errorf("P_agg entry %d (node %d, weight %v) is not the certified weight of node %d (%v)",
				i, pAgg[i].GetNodeId(), pAgg[i].GetWeight(), want[i].NodeId, want[i].Weight)
		}
	}
	return nil
}

// pAggField is the signed encoding of P_agg, one payload field:
//
//	MakePayload(Int32(r_1), Float64(R_1), Int32(r_2), Float64(R_2), …)
func pAggField(pAgg []*pb.NodeWeight) []byte {
	fields := make([][]byte, 0, 2*len(pAgg))
	for _, w := range pAgg {
		fields = append(fields, crypto.Int32Bytes(w.GetNodeId()), crypto.Float64Bytes(w.GetWeight()))
	}
	return crypto.MakePayload(fields...)
}

// pAggWeights turns P_agg into the weight map aggregateRankings takes.
func pAggWeights(pAgg []*pb.NodeWeight) map[int32]float64 {
	out := make(map[int32]float64, len(pAgg))
	for _, w := range pAgg {
		out[w.GetNodeId()] = w.GetWeight()
	}
	return out
}

// roundRef identifies one attempt of one consensus instance — the protocol
// and the ⟨p, n, a, e, d_m⟩ prefix every piece of evidence from it must
// carry. protocol fixes the msg_type each kind of evidence must have.
type roundRef struct {
	protocol   config.ConsensusMode
	proposerID int32
	seqNum     int64
	dm         []byte // d_m = D(m) of the instance's client request
	epoch      uint64 // e, the epoch the instance is bound to
	attempt    int32  // a, the attempt of (p, n)
}

// bind checks one item's msg_type (kind under r's protocol) and round fields
// against r.
func (r roundRef) bind(kind, msgType string, proposerID int32, seqNum int64, attempt int32, dm []byte, epoch uint64) error {
	switch {
	case msgType != MsgType(kind, r.protocol):
		return fmt.Errorf("msg_type %q, expected %q", msgType, MsgType(kind, r.protocol))
	case proposerID != r.proposerID:
		return fmt.Errorf("proposer %d, expected %d", proposerID, r.proposerID)
	case seqNum != r.seqNum:
		return fmt.Errorf("seq %d, expected %d", seqNum, r.seqNum)
	case attemptOf(attempt) != attemptOf(r.attempt):
		return fmt.Errorf("attempt %d, expected %d", attemptOf(attempt), attemptOf(r.attempt))
	case !bytes.Equal(dm, r.dm):
		return fmt.Errorf("mismatched request digest d_m")
	case epoch != r.epoch:
		return fmt.Errorf("epoch %d differs from the round's (%d)", epoch, r.epoch)
	}
	return nil
}

func (r roundRef) checkAccepted(a *pb.Accepted) error {
	if err := r.bind(KindAccepted, a.MsgType, a.ProposerId, a.SeqNum, a.Attempt, a.RequestDigest, a.Epoch); err != nil {
		return fmt.Errorf("accepted from node %d: %w", a.NodeId, err)
	}
	return nil
}

func (r roundRef) checkCandidate(c *pb.Prepared) error {
	if err := r.bind(KindPrepared, c.MsgType, c.ProposerId, c.SeqNum, c.Attempt, c.RequestDigest, c.Epoch); err != nil {
		return fmt.Errorf("candidate from node %d: %w", c.NodeId, err)
	}
	return nil
}

// checkRanking also requires the ranking to have been signed over setHash,
// the digest of the candidate set it is presented with, and under es — the
// one ES every ranking of L signs, whose GS gives the ranking weights.
func (r roundRef) checkRanking(x *pb.Ranked, setHash []byte, es *pb.EpochState) error {
	if err := r.bind(KindRanked, x.MsgType, x.ProposerId, x.SeqNum, x.Attempt, x.RequestDigest, x.Es.GetEpoch()); err != nil {
		return fmt.Errorf("ranking from node %d: %w", x.NodeId, err)
	}
	if x.Es == nil || !sameES(x.Es, es) {
		return fmt.Errorf("ranking from node %d was signed under a different epoch state", x.NodeId)
	}
	if !bytes.Equal(x.CandidateSetHash, setHash) {
		return fmt.Errorf("ranking from node %d was signed over a different candidate set", x.NodeId)
	}
	return nil
}

// evidenceEpoch returns the e carried by the first piece of evidence — the
// value every other item is then required to match (via roundRef). 0 when
// there is no evidence at all.
func evidenceEpoch(accepted []*pb.Accepted, candidates []*pb.Prepared, rankings []*pb.Ranked) uint64 {
	switch {
	case len(accepted) > 0:
		return accepted[0].Epoch
	case len(candidates) > 0:
		return candidates[0].Epoch
	case len(rankings) > 0:
		return rankings[0].Es.GetEpoch()
	}
	return 0
}

// rankingsES returns the ES the first ranking of L signs — the one every
// ranking must sign (checkRanking), and the GS the ranking weights and P_agg
// are read from. nil when L is empty.
func rankingsES(rankings []*pb.Ranked) *pb.EpochState {
	if len(rankings) == 0 {
		return nil
	}
	return rankings[0].Es
}

// ── Signed payloads of the proposer's own messages ──────────────────────────
//
// Each rebuilds, from the message's own fields, exactly the bytes the
// proposer signed. Verifiers check the signature over it, and the evidence
// history dedupes on its digest (never on the raw proto, whose attached
// answer and sets are covered only by digests, so the bytes could otherwise
// differ between two deliveries).

// acceptSignedPayload is BuildAcceptPayload over req's own fields. d_s is
// recomputed from the attached answer, and on ACCEPT/selection D(C) from the
// attached candidates, so an answer or candidate set other than the one signed
// fails the signature. An unknown msg_type yields the verification layout,
// which simply fails to verify.
func acceptSignedPayload(req *pb.AcceptRequest) []byte {
	payload, _ := acceptSignedParts(req)
	return payload
}

// acceptSignedParts is acceptSignedPayload and the D(C) it signs (nil on verification).
func acceptSignedParts(req *pb.AcceptRequest) (payload, setHash []byte) {
	if protocol, err := protocolOf(req.MsgType, KindAccept); err == nil && protocol == config.ModeSelection {
		setHash = candidateSetHash(req.Candidates)
	}
	return BuildAcceptPayload(req.MsgType, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch, req.RequestDigest,
		crypto.HashFields([]byte(req.ProposedAnswer)), setHash), setHash
}

// prepareSignedPayload is BuildPreparePayload over req's own fields.
func prepareSignedPayload(req *pb.PrepareRequest) []byte {
	return BuildPreparePayload(req.MsgType, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch, req.RequestDigest)
}

// rankSignedPayload is buildRankRequestPayload over req's own fields, D(C)
// recomputed from the attached candidates.
func rankSignedPayload(req *pb.RankRequest) []byte {
	payload, _ := rankSignedParts(req)
	return payload
}

// rankSignedParts is rankSignedPayload and the D(C) it signs.
func rankSignedParts(req *pb.RankRequest) (payload, setHash []byte) {
	setHash = candidateSetHash(req.Candidates)
	return buildRankRequestPayload(req.MsgType, req.ProposerId, req.SeqNum, req.Attempt, req.Es, req.RequestDigest, setHash), setHash
}

// commitSignedPayload is buildCommitPayload over req's own fields, every set
// digest recomputed from the attached evidence.
func commitSignedPayload(req *pb.CommitRequest) []byte {
	return buildCommitPayload(req.MsgType, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch, req.RequestDigest, req.SolutionHash,
		req.Accepted, req.Candidates, req.Rankings, req.PAgg)
}
