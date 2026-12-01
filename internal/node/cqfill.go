package node

import (
	"bytes"
	"context"
	"fmt"

	"time"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// The epoch record's CQ by reference. ER_e names its checkpoint quorum by one
// ReportRef (reporter, D(report)) per report, in reporter order, instead of
// carrying the reports: D(CQ) = HashFields of their digests — exactly what
// cqDigest gives over the reports — so d_e is unchanged and the refs are
// bound by the leader's signature. Every replica already holds most of the
// reports (each reporter multicasts its own), so it fills the CQ in report by
// report from what it holds, using a report only if its digest is the ref's,
// and fetches the rest (GetEpochReports). A reporter that sent the leader one
// report and this node another is caught per report — that report alone is
// fetched, the E-PRE-PREPARE is never refused for it (one reporter must not
// be able to force view changes), and this node keeps both signed reports.
// E-PRE-PREPARE, the prepared and epoch certificates (VIEW-CHANGE, NEW-VIEW,
// GetEpochRecord) and the certificates a node keeps all carry the record in
// this form; the reports of each stable epoch's CQ are kept apart (epoch.cqs).

// cqArrivalPoll is how often fillLater looks for missing reports that may
// still be on their way, before fetching them.
const cqArrivalPoll = 25 * time.Millisecond

// resolvedCQ is a CQ filled in for a record: refs[i] names reports[i].
type resolvedCQ struct {
	refs    []*pb.ReportRef
	reports []*pb.CheckpointReport
}

// refsDigest is D(CQ) of the reports refs names: HashFields(digest …).
func refsDigest(refs []*pb.ReportRef) []byte {
	fields := make([][]byte, 0, len(refs))
	for _, r := range refs {
		fields = append(fields, r.GetDigest())
	}
	return crypto.HashFields(fields...)
}

// reportRefs names each report of cq by its reporter and digest.
func reportRefs(cq []*pb.CheckpointReport) []*pb.ReportRef {
	refs := make([]*pb.ReportRef, 0, len(cq))
	for _, r := range cq {
		refs = append(refs, &pb.ReportRef{ReporterId: r.ReporterId, Digest: reportDigest(r)})
	}
	return refs
}

// reportRefsOf is reportRefs with the digests of reports this node stored
// computed once (reportDigestOf).
func (n *Node) reportRefsOf(cq []*pb.CheckpointReport) []*pb.ReportRef {
	refs := make([]*pb.ReportRef, 0, len(cq))
	for _, r := range cq {
		refs = append(refs, &pb.ReportRef{ReporterId: r.ReporterId, Digest: n.reportDigestOf(r)})
	}
	return refs
}

// cqDigestOf is cqDigest with the digests of stored reports computed once.
func (n *Node) cqDigestOf(cq []*pb.CheckpointReport) []byte {
	return refsDigest(n.reportRefsOf(cq))
}

// reportDigestOf returns D(r), computed once per report while its interval
// is not yet certified (dropped in pruneReports).
func (n *Node) reportDigestOf(r *pb.CheckpointReport) []byte {
	n.ckpt.mu.Lock()
	d := n.ckpt.digests[r]
	n.ckpt.mu.Unlock()
	if d != nil {
		return d
	}
	d = reportDigest(r)
	n.ckpt.mu.Lock()
	n.ckpt.digests[r] = d
	n.ckpt.mu.Unlock()
	return d
}

// recordCQDigest is D(CQ) of er: over its refs, or over the reports it
// carries if it has no refs (a record from a test or an older sender).
func recordCQDigest(er *pb.EpochRecord) []byte {
	if len(er.GetCq()) > 0 {
		return refsDigest(er.Cq)
	}
	return cqDigest(er.GetReports())
}

// sameRefs reports whether a and b name the same reports in the same order.
func sameRefs(a, b []*pb.ReportRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ReporterId != b[i].ReporterId || !bytes.Equal(a[i].Digest, b[i].Digest) {
			return false
		}
	}
	return true
}

// recordHeader is er with its CQ by reference and no reports.
func recordHeader(er *pb.EpochRecord, refs []*pb.ReportRef) *pb.EpochRecord {
	out := &pb.EpochRecord{
		MsgType:    er.MsgType,
		Epoch:      er.Epoch,
		PrevDigest: er.PrevDigest,
		ProposerId: er.ProposerId,
		Cp:         er.Cp,
		Gs:         er.Gs,
		Cq:         refs,
		Disputed:   er.Disputed, // optimistic reports: the disputed evidence by digest; never the messages
		Totals:     er.Totals,
	}
	out.ProtoReflect().SetUnknown(er.ProtoReflect().GetUnknown())
	return out
}

// splitRecord returns er in reference form, and the reports it carried, if
// any (attached[i] is the report header.Cq[i] names). A record carrying both
// refs and reports must name exactly those reports. The header never carries
// inline disputed evidence (optimistic reports): the caller takes it from er.
func splitRecord(er *pb.EpochRecord) (header *pb.EpochRecord, attached []*pb.CheckpointReport, err error) {
	if er == nil {
		return nil, nil, fmt.Errorf("no epoch record")
	}
	if len(er.Reports) == 0 {
		if len(er.Evidence) > 0 {
			return recordHeader(er, er.Cq), nil, nil
		}
		return er, nil, nil
	}
	refs := reportRefs(er.Reports)
	if len(er.Cq) > 0 && !sameRefs(er.Cq, refs) {
		return nil, nil, fmt.Errorf("the record's reports are not the CQ its refs name")
	}
	return recordHeader(er, refs), er.Reports, nil
}

// prePrepareWithRecord is pp carrying rec (the same record, in another form).
func prePrepareWithRecord(pp *pb.PrePrepare, rec *pb.EpochRecord) *pb.PrePrepare {
	out := &pb.PrePrepare{
		MsgType:   pp.MsgType,
		View:      pp.View,
		Epoch:     pp.Epoch,
		Digest:    pp.Digest,
		LeaderId:  pp.LeaderId,
		Record:    rec,
		Signature: pp.Signature,
	}
	out.ProtoReflect().SetUnknown(pp.ProtoReflect().GetUnknown())
	return out
}

// checkRecordShape checks, on the record's refs alone and before any report
// is looked at or fetched, what checkOperationShape checks of a CQ: p is a
// proposer in GS_{e−1}, cp_p advances it by one interval, and the refs name
// at least 2f+1 distinct cluster reporters in ascending order.
func (n *Node) checkRecordShape(prev epochState, hdr *pb.EpochRecord) error {
	ids := make([]int32, 0, len(hdr.GetCq()))
	for _, r := range hdr.GetCq() {
		if len(r.GetDigest()) == 0 {
			return fmt.Errorf("the CQ ref of reporter %d has no digest", r.GetReporterId())
		}
		ids = append(ids, r.GetReporterId())
	}
	return n.checkCQShape(prev, hdr.GetProposerId(), hdr.GetCp(), ids)
}

// cqSlotLocked is the slot of epoch e for a CQ fill-in. n.epoch.mu must be held.
func (a *epochAgreement) cqSlotLocked(e uint64) *epochSlot {
	s := a.slotLocked(e)
	if s.cqs == nil {
		s.cqs = make(map[string]resolvedCQ)
	}
	if s.extra == nil {
		s.extra = make(map[string]*pb.CheckpointReport)
	}
	if s.filling == nil {
		s.filling = make(map[string]bool)
	}
	return s
}

// resolveCQ fills in the CQ that hdr (a record of epoch e) names, report by
// report: from a CQ already filled in for e with the same D(CQ), a report
// fetched or verified for e before (by digest), a report this node stored
// whose digest is the ref's, or one the record carried (verified first).
// missing holds the refs it has no report for. A stored report from a ref's
// reporter with another digest is a report mismatch (counted once): that
// reporter signed two reports for one interval.
func (n *Node) resolveCQ(e uint64, hdr *pb.EpochRecord, attached []*pb.CheckpointReport) (cq []*pb.CheckpointReport, missing []*pb.ReportRef) {
	refs := hdr.GetCq()
	dcq := string(refsDigest(refs))
	a := &n.epoch
	a.mu.Lock()
	if c := a.certs[e]; c != nil && a.cqs[e] != nil && string(refsDigest(c.Record.GetCq())) == dcq {
		cq = a.cqs[e]
		a.mu.Unlock()
		return cq, nil
	}
	s := a.cqSlotLocked(e)
	if r, ok := s.cqs[dcq]; ok {
		a.mu.Unlock()
		return r.reports, nil
	}
	cq = make([]*pb.CheckpointReport, len(refs))
	for i, ref := range refs {
		cq[i] = s.extra[string(ref.Digest)]
	}
	a.mu.Unlock()

	held := n.heldReports(hdr.ProposerId, hdr.Cp) // reporter → the report it sent this node
	for i, ref := range refs {
		if cq[i] != nil {
			continue
		}
		if r := held[ref.ReporterId]; r != nil {
			if bytes.Equal(n.reportDigestOf(r), ref.Digest) {
				cq[i] = r
				continue
			}
			n.noteReportMismatch(hdr.ProposerId, hdr.Cp, ref)
		}
		if i < len(attached) && attached[i].ReporterId == ref.ReporterId && n.verifyReport(attached[i]) == nil {
			cq[i] = n.keepFetched(e, hdr, ref, attached[i])
			continue
		}
		missing = append(missing, ref)
	}
	if len(missing) > 0 {
		return nil, missing
	}
	a.mu.Lock()
	a.cqSlotLocked(e).cqs[dcq] = resolvedCQ{refs: refs, reports: cq}
	a.mu.Unlock()
	return cq, nil
}

// noteReportMismatch counts, once per (p, cp, reporter, digest), a CQ ref
// whose reporter sent this node a different report.
func (n *Node) noteReportMismatch(p int32, cp int64, ref *pb.ReportRef) {
	key := fmt.Sprintf("%d/%d/%d/%x", p, cp, ref.ReporterId, ref.Digest)
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	if n.ckpt.mismatchSeen[key] {
		return
	}
	n.ckpt.mismatchSeen[key] = true
	n.ckpt.mismatches++
	nodeLog.Printf("[node %d] CHECKPOINT: node %d's report for proposer %d cp %d in the leader's quorum differs from the one it sent here",
		n.id, ref.ReporterId, p, cp)
}

// keepFetched keeps r — verified, the report ref names — for epoch e's
// fill-ins, its messages shared with the interval's other reports.
func (n *Node) keepFetched(e uint64, hdr *pb.EpochRecord, ref *pb.ReportRef, r *pb.CheckpointReport) *pb.CheckpointReport {
	r = n.trimAttached(r) // its unsigned attachments cut to what its rows sign
	r = n.internFor(hdr.ProposerId, hdr.Cp).report(r)
	a := &n.epoch
	a.mu.Lock()
	a.cqSlotLocked(e).extra[string(ref.Digest)] = r
	a.mu.Unlock()
	return r
}

// fetchCQ asks first, then every other peer, for the reports missing names
// (GetEpochReports), keeping each that is the report its ref names and
// verifies. It reports whether every one was found.
func (n *Node) fetchCQ(e uint64, hdr *pb.EpochRecord, missing []*pb.ReportRef, first []int32) bool {
	want := make(map[string]*pb.ReportRef, len(missing)) // digest → ref still missing
	for _, ref := range missing {
		want[string(ref.Digest)] = ref
	}
	order := append([]int32(nil), first...)
	order = append(order, sortedIDs(n.peers)...)
	asked := make(map[int32]bool)
	fetched := 0
	for _, id := range order {
		pc, ok := n.peers[id]
		if len(want) == 0 {
			break
		}
		if !ok || asked[id] {
			continue
		}
		asked[id] = true
		req := &pb.GetEpochReportsRequest{Epoch: e, ProposerId: hdr.ProposerId, Cp: hdr.Cp}
		for _, ref := range missing {
			if want[string(ref.Digest)] != nil {
				req.Refs = append(req.Refs, ref)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		reply, err := pc.GetEpochReports(ctx, req)
		cancel()
		if err != nil {
			continue
		}
		for _, r := range reply.GetReports() {
			if r.GetProposerId() != hdr.ProposerId || r.GetCp() != hdr.Cp {
				continue
			}
			d := reportDigest(r)
			ref := want[string(d)]
			if ref == nil || ref.ReporterId != r.ReporterId || n.verifyReport(r) != nil {
				continue
			}
			n.keepFetched(e, hdr, ref, r)
			delete(want, string(d))
			fetched++
		}
	}
	n.telCQFetched(e, fetched)
	if len(want) > 0 {
		nodeLog.Printf("[node %d] EPOCH: %d report(s) of the CQ of e=%d found at no peer", n.id, len(want), e)
	}
	return len(want) == 0
}

// fillLater gets in the background the reports pp's record names that this
// node lacks — waiting up to the checkpoint grace for them to arrive, then
// fetching the rest, the leader first — and processes pp again. One fill
// per record runs at a time; a fill that finds no source just ends (the
// epoch progress timer covers a leader that withholds them).
func (n *Node) fillLater(pp *pb.PrePrepare, hdr *pb.EpochRecord, missing []*pb.ReportRef) {
	dcq := string(refsDigest(hdr.Cq))
	a := &n.epoch
	a.mu.Lock()
	s := a.cqSlotLocked(pp.Epoch)
	if s.filling[dcq] {
		a.mu.Unlock()
		return
	}
	s.filling[dcq] = true
	a.mu.Unlock()
	go func() {
		// The reports are multicast by their reporters, and the E-PRE-PREPARE —
		// a few hundred bytes — usually overtakes some of them: wait up to the
		// checkpoint grace for them to arrive before fetching what is still missing.
		stableNow := func() bool { // the epoch became stable meanwhile (adopted from its certificate): nothing left to fill
			a.mu.Lock()
			defer a.mu.Unlock()
			return pp.Epoch <= a.stable
		}
		deadline := time.Now().Add(n.cfg.Consensus.CheckpointGrace())
		for len(missing) > 0 && time.Now().Before(deadline) {
			select {
			case <-n.stop:
				return
			case <-time.After(cqArrivalPoll):
			}
			if stableNow() {
				return
			}
			_, missing = n.resolveCQ(pp.Epoch, hdr, nil)
		}
		if stableNow() {
			return
		}
		ok := len(missing) == 0 || n.fetchCQ(pp.Epoch, hdr, missing, []int32{pp.LeaderId})
		a.mu.Lock()
		if s := a.slots[pp.Epoch]; s != nil {
			delete(s.filling, dcq)
		}
		a.mu.Unlock()
		if !ok {
			return
		}
		if err := n.onPrePrepare(pp); err != nil {
			nodeLog.Printf("[node %d] EPOCH: E-PRE-PREPARE e=%d refused once its CQ was filled in: %v", n.id, pp.Epoch, err)
			n.logEpochReject(KindPrePrepare, pp.GetLeaderId(), pp.GetView(), pp.GetEpoch(), err)
		}
	}()
}

// GetEpochReports answers a peer filling in an epoch record's CQ: every
// asked report this node holds — in a CQ it filled in or kept for that
// epoch, fetched for it, or stored for (p, cp) — whose digest is the ref's.
func (n *Node) GetEpochReports(_ context.Context, req *pb.GetEpochReportsRequest) (*pb.EpochReports, error) {
	byDigest := make(map[string]*pb.CheckpointReport)
	a := &n.epoch
	a.mu.Lock()
	if c := a.certs[req.Epoch]; c != nil {
		for i, ref := range c.Record.GetCq() {
			if i < len(a.cqs[req.Epoch]) {
				byDigest[string(ref.Digest)] = a.cqs[req.Epoch][i]
			}
		}
	}
	if s := a.slots[req.Epoch]; s != nil {
		for _, r := range s.cqs {
			for i, ref := range r.refs {
				byDigest[string(ref.Digest)] = r.reports[i]
			}
		}
		for d, r := range s.extra {
			byDigest[d] = r
		}
	}
	a.mu.Unlock()
	out := &pb.EpochReports{}
	var unfound []*pb.ReportRef
	for _, ref := range req.Refs {
		if r := byDigest[string(ref.Digest)]; r != nil && r.ReporterId == ref.ReporterId {
			out.Reports = append(out.Reports, r)
		} else {
			unfound = append(unfound, ref)
		}
	}
	if len(unfound) > 0 {
		held := n.heldReports(req.ProposerId, req.Cp)
		for _, ref := range unfound {
			if r := held[ref.ReporterId]; r != nil && bytes.Equal(n.reportDigestOf(r), ref.Digest) {
				out.Reports = append(out.Reports, r)
			}
		}
	}
	return out, nil
}
