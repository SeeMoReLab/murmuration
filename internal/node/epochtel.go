package node

import (
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// Checkpoint telemetry, for the bench only: each node's view of each epoch
// (paper §5) — when every step of it happened here, how long its compute
// took, and the bytes of the §5 messages it sent for it. Nothing here is
// sent or read by the protocol.

// EpochTelemetry is one node's view of one epoch. Times are Unix ms, 0 when
// the step did not happen at this node; compute durations are µs.
type EpochTelemetry struct {
	Node     int32  // this node
	Epoch    uint64 // e
	View     uint64 // the view it became stable in
	Leader   int32  // that view's leader (the E-PRE-PREPARE's)
	Proposer int32  // p, whose interval the epoch certifies
	CP       int64  // cp_p, the interval's last n
	Adopted  bool   // stable by catch-up from a certificate, not by agreement here

	ReportBuiltMs int64 // this node built its CHECKPOINT report for (p, cp): its interval was complete here
	QuorumMs      int64 // this node held 2f+1 reports for (p, cp)
	PrePrepareMs  int64 // the leader sent, a replica accepted, the E-PRE-PREPARE
	PreparedMs    int64 // this node formed its prepared certificate (2f+1 E-PREPAREs)
	StableMs      int64 // e became stable here

	BuildReportUs int64 // building and signing its report
	NextEpochUs   int64 // GS_{e−1} → GS_e on the epoch's path (nextEpoch: every report verified, every instance evaluated; nextEpochFrom: precomputed totals applied)
	PrecomputeUs  int64 // evaluating the reports it held for (p, cp) in the background (precomputeTotals), every evaluation summed
	AbsorbUs      int64 // taking in the certified evidence (absorbCertified)

	ReportBytes     int64 // its own CHECKPOINT report
	PrePrepareBytes int64 // the E-PRE-PREPARE, record included
	RecordBytes     int64 // ER_e (CQ of 2f+1 reports + GS_e)
	CertBytes       int64 // EC_e = ER_e + 2f+1 E-COMMITs

	// The leader's D(CQ) against the reports this replica held, at its first
	// check of an E-PRE-PREPARE for e (never set on the leader itself).
	CQDigestChecked   bool
	CQDigestMatch     bool // it held reports with that D(CQ): their precomputed totals were applied
	TotalsPrecomputed bool // on a match, their evaluation had started before the E-PRE-PREPARE
	CQFetched         int  // reports of the record's CQ this node fetched to fill it in (cqfill.go)

	// Optimistic reports (rows.go).
	Disputes            int   // instances of the interval its rows dispute
	ProofItems          int   // leader: disputed evidence items it lacked and asked for (PROOF-REQ)
	ProofWaitUs         int64 // leader: gathering the disputed evidence, PROOF-REQ to the end of t_proof or all in
	UnbackedRows        int   // (reporter, attempt) rows of disputed instances left out: a message they name was never backed
	InlineEvidenceBytes int64 // the disputed evidence the E-PRE-PREPARE carried inline

	// Attempt reports (attemptrows.go).
	Backfilled int // attempt sets this node pulled as reports arrived (backfillFromReport)
	Swept      int // attempt sets still missing once stable, pulled then (completeCertified)

	// The epoch's totals, as its record carries them (TOT_e; set when it
	// became stable through stabilizeLocked, by agreement or catch-up).
	Totals []EpochTotals `json:",omitempty"`

	Msgs  map[string]int64 // §5 kind → messages this node sent (requests and the replies it got)
	Bytes map[string]int64 // §5 kind → their bytes
}

// opKey names an interval (p, cp), before the epoch certifying it is known.
type opKey struct {
	p  int32
	cp int64
}

// epochTel is a node's checkpoint telemetry.
type epochTel struct {
	mu      sync.Mutex
	byEpoch map[uint64]*EpochTelemetry // e → this node's view of it
	byOp    map[opKey]*EpochTelemetry  // (p, cp) → what was seen before its epoch was known; folded in at stable
}

func nowMs() int64 { return time.Now().UnixMilli() }

// epochLocked is e's record, created if absent. t.mu must be held.
func (t *epochTel) epochLocked(node int32, e uint64) *EpochTelemetry {
	if t.byEpoch == nil {
		t.byEpoch = map[uint64]*EpochTelemetry{}
	}
	r := t.byEpoch[e]
	if r == nil {
		r = &EpochTelemetry{Node: node, Epoch: e, Msgs: map[string]int64{}, Bytes: map[string]int64{}}
		t.byEpoch[e] = r
	}
	return r
}

// opLocked is (p, cp)'s record, created if absent. t.mu must be held.
func (t *epochTel) opLocked(node int32, p int32, cp int64) *EpochTelemetry {
	if t.byOp == nil {
		t.byOp = map[opKey]*EpochTelemetry{}
	}
	r := t.byOp[opKey{p, cp}]
	if r == nil {
		r = &EpochTelemetry{Node: node, Proposer: p, CP: cp, Msgs: map[string]int64{}, Bytes: map[string]int64{}}
		t.byOp[opKey{p, cp}] = r
	}
	return r
}

// telReportBuilt notes this node's report for (p, cp): built now, b bytes, in d.
func (n *Node) telReportBuilt(p int32, cp int64, b int64, d time.Duration) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.opLocked(n.id, p, cp)
	r.ReportBuiltMs, r.ReportBytes, r.BuildReportUs = nowMs(), b, d.Microseconds()
}

// telQuorum notes that this node now holds 2f+1 reports for (p, cp).
func (n *Node) telQuorum(p int32, cp int64) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.opLocked(n.id, p, cp).QuorumMs = nowMs()
}

// telPrePrepare notes the E-PRE-PREPARE for its epoch: sent by this leader,
// or accepted by this replica. Sized here, off the epoch lock.
func (n *Node) telPrePrepare(pp *pb.PrePrepare) {
	ppB, recB := int64(proto.Size(pp)), int64(proto.Size(pp.GetRecord()))
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.epochLocked(n.id, pp.GetEpoch())
	r.PrePrepareMs, r.PrePrepareBytes, r.RecordBytes = nowMs(), ppB, recB
	if b := inlineBytes(pp.GetRecord()); b > 0 {
		r.InlineEvidenceBytes = b
	}
	r.View, r.Leader = pp.GetView(), pp.GetLeaderId()
	r.Proposer, r.CP = pp.GetRecord().GetProposerId(), pp.GetRecord().GetCp()
}

// telCQDigest notes, the first time this replica checks an E-PRE-PREPARE for
// e, whether the leader's D(CQ) was that of reports it held (match) and
// whether their evaluation had started before (pre).
func (n *Node) telCQDigest(e uint64, match, pre bool) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.epochLocked(n.id, e); !r.CQDigestChecked {
		r.CQDigestChecked, r.CQDigestMatch, r.TotalsPrecomputed = true, match, pre
	}
}

// telCQFetched notes k reports of e's CQ fetched to fill its record in.
func (n *Node) telCQFetched(e uint64, k int) {
	if k == 0 {
		return
	}
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).CQFetched += k
}

// telPrecompute notes one background evaluation of the reports held for
// (p, cp), which took d.
func (n *Node) telPrecompute(p int32, cp int64, d time.Duration) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.opLocked(n.id, p, cp).PrecomputeUs += d.Microseconds()
}

// telProof notes the leader's gathering of the disputed evidence of (p, cp):
// disputes instances, asked items it lacked, in d.
func (n *Node) telProof(p int32, cp int64, disputes, asked int, d time.Duration) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.opLocked(n.id, p, cp)
	r.Disputes, r.ProofItems, r.ProofWaitUs = disputes, asked, d.Microseconds()
}

// telBackfill notes sets attempt sets of (p, cp) this node pulled as reports
// arrived.
func (n *Node) telBackfill(p int32, cp int64, sets int) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.opLocked(n.id, p, cp).Backfilled += sets
}

// telSwept notes sets attempt sets the final sweep of stable epoch e pulled.
func (n *Node) telSwept(e uint64, sets int) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).Swept += sets
}

// telUnbacked notes an evaluation of (p, cp) with disputes disputed
// instances, unbacked (reporter, attempt) rows of which were left out.
func (n *Node) telUnbacked(p int32, cp int64, disputes, unbacked int) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.opLocked(n.id, p, cp)
	r.Disputes, r.UnbackedRows = disputes, unbacked
}

// telPrepared notes this node's prepared certificate for e.
func (n *Node) telPrepared(e uint64) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.epochLocked(n.id, e); r.PreparedMs == 0 {
		r.PreparedMs = nowMs()
	}
}

// telNextEpoch notes the time this node took to derive epoch e's GS_e.
func (n *Node) telNextEpoch(e uint64, d time.Duration) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).NextEpochUs += d.Microseconds()
}

// telStable notes that e, certifying (p, cp), became stable here in view,
// and folds in what was seen of (p, cp) before.
func (n *Node) telStable(e uint64, view uint64, p int32, cp int64, totals []*pb.NodeTotals) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.epochLocked(n.id, e)
	r.StableMs, r.View, r.Proposer, r.CP = nowMs(), view, p, cp
	r.Totals = epochTotalsOf(totals) // the record's TOT_e, for replaying reputation (cmd/repsim)
	if op := t.byOp[opKey{p, cp}]; op != nil {
		r.ReportBuiltMs, r.ReportBytes, r.BuildReportUs, r.QuorumMs = op.ReportBuiltMs, op.ReportBytes, op.BuildReportUs, op.QuorumMs
		r.PrecomputeUs += op.PrecomputeUs
		r.Disputes, r.ProofItems, r.ProofWaitUs, r.UnbackedRows = op.Disputes, op.ProofItems, op.ProofWaitUs, op.UnbackedRows
		r.Backfilled, r.Swept = op.Backfilled, op.Swept
		for k, v := range op.Msgs {
			r.Msgs[k] += v
		}
		for k, v := range op.Bytes {
			r.Bytes[k] += v
		}
		delete(t.byOp, opKey{p, cp})
	}
}

// telCertBytes notes the encoded size of e's certificate. Run in the
// background once e is stable, off the protocol's path.
func (n *Node) telCertBytes(e uint64, cert *pb.EpochCertificate) {
	if cert == nil {
		return
	}
	size := int64(proto.Size(cert))
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).CertBytes = size
}

// telAdopted marks e as stable by catch-up.
func (n *Node) telAdopted(e uint64) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).Adopted = true
}

// telAbsorb notes the time this node took to absorb e's certified evidence.
func (n *Node) telAbsorb(e uint64, d time.Duration) {
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epochLocked(n.id, e).AbsorbUs += d.Microseconds()
}

// countCheckpointMsg counts one §5 RPC this node made under its epoch (a
// CHECKPOINT report under its interval (p, cp), folded into the epoch that
// certifies it). Other RPCs are ignored.
func (n *Node) countCheckpointMsg(method string, req, reply any, reqB, repB int64, ok bool) {
	var (
		kind string
		e    uint64 // the epoch it is for, if known
		op   *opKey // the interval it is for, for a report
	)
	switch r := req.(type) {
	case *pb.CheckpointReport:
		kind, op = "CHECKPOINT", &opKey{r.GetProposerId(), r.GetCp()}
	case *pb.PrePrepare:
		kind, e = "E-PRE-PREPARE", r.GetEpoch()
	case *pb.EpochVote:
		kind, e = "E-PREPARE", r.GetEpoch()
		if method == "EpochCommit" {
			kind = "E-COMMIT"
		}
	case *pb.ViewChange:
		kind, e = "VIEW-CHANGE", r.GetEpoch()+1 // its sender's stable e: the view change is for the epoch after it
	case *pb.NewView:
		kind = "NEW-VIEW"
		if pp := r.GetProposal(); pp != nil {
			e = pp.GetEpoch()
		} else {
			e = n.stableE() + 1
		}
	case *pb.GetEpochRecordRequest:
		kind, e = "EPOCH-FETCH", r.GetEpoch()
	case *pb.GetEpochReportsRequest:
		kind, e = "CQ-FETCH", r.GetEpoch()
	case *pb.ProofReq:
		kind, e = "PROOF-REQ", n.stableE()+1 // counted toward the next epoch, as an evidence fetch is: it names none
	case *pb.EvidenceRequest:
		kind, e = "EVIDENCE-FETCH", n.stableE()+1
	default:
		return
	}
	msgs, b := int64(1), reqB
	if ok {
		msgs, b = 2, reqB+repB
	}
	t := &n.etel
	t.mu.Lock()
	defer t.mu.Unlock()
	var r *EpochTelemetry
	if op != nil {
		r = t.opLocked(n.id, op.p, op.cp)
	} else {
		r = t.epochLocked(n.id, e)
	}
	r.Msgs[kind] += msgs
	r.Bytes[kind] += b
}

// mismatchCount counts es_mismatch refusals per protocol.
type mismatchCount struct {
	mu sync.Mutex
	by map[string]int64
}

func (m *mismatchCount) add(protocol config.ConsensusMode) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.by == nil {
		m.by = map[string]int64{}
	}
	m.by[string(protocol)]++
}

// EpochMismatches returns how many protocol messages this node refused for
// their epoch (status MISMATCH, "es_mismatch"), per protocol.
func (n *Node) EpochMismatches() map[string]int64 {
	m := &n.esMismatches
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int64, len(m.by))
	for k, v := range m.by {
		out[k] = v
	}
	return out
}

// TakeEpochs returns and clears this node's telemetry of every epoch stable
// here; the others stay until they are.
func (n *Node) TakeEpochs() []EpochTelemetry {
	t := &n.etel
	t.mu.Lock()
	var out []EpochTelemetry
	for e, r := range t.byEpoch {
		if r.StableMs == 0 {
			continue
		}
		out = append(out, *r)
		delete(t.byEpoch, e)
	}
	t.mu.Unlock()
	return out
}
