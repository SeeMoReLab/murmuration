package node

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is paper §5.1, proposer checkpoint reports, and the deterministic
// step from one stable epoch state to the next that §5.2's agreement orders.
//
// Every replica r reports, per proposer p, p's next checkpoint interval
// (cp_p, cp_p + I] once it holds complete data for it (history.go:
// intervalComplete, after fillHoles) — cp_{r,p} only advances over a
// contiguous prefix. The report CP_{p,r} carries r's whole record of every
// instance in the interval, its own status included, and is multicast
// to every node (multicastProposerCP), each storing the reports it receives
// for every proposer's next interval. The reporter keeps the signed report
// and re-sends the same bytes to every node that hasn't acknowledged it until
// the interval is certified (sendReports; RP2 of the §5.3 design review), so
// a node that was down or behind still ends up with it — and the leader with
// 2f+1 — while an honest reporter never signs a second report for one
// interval.
//
// Every node counts them. Once it holds 2f+1 from distinct replicas for the
// same (p, cp_p), the interval (p, cp_p) with those reports as its checkpoint
// quorum CQ is eligible there:
//   - the epoch leader waits the checkpoint grace t_gc for the rest (or until
//     all N are in), then proposes it in an epoch record (epoch.go), the
//     reports kept whole as the checkpoint quorum CQ (a deviation from §5.1:
//     there is no OrderedUnion M*; every report's record of every instance is
//     evaluated as is, which is also what preserves "who reported what" for
//     the f+1 refusal count);
//   - every other replica starts its epoch progress timer, t_wait + t_gc
//     (epoch.go: startEpochTimer).
//
// Every node, the leader included, also evaluates the reports it holds once
// the leader's rule would propose them (t_gc after the 2f+1st, or all N) —
// in the background, cached by D(CQ) (precomputeTotals). A replica whose
// held reports have the D(CQ) of the leader's E-PRE-PREPARE verified each of
// them on receipt and has already evaluated them, so it only applies the
// cached totals to its GS_{e−1} (cachedTotals, nextEpochFrom); on any other
// CQ it cross-checks it against the reports it received itself
// (checkReportsAgainstCQ) and runs the full nextEpoch.
//
// A received report never changes this node's history or any status: only a
// stable epoch record does.
//
// nextEpoch turns GS_{e−1} and (p, cp_p, CQ) into GS_e: it evaluates every
// instance of the interval over the 2f+1 records (evaluateInstance,
// proofs.go), sums the rewards and penalties into this epoch's P^e, X^e_P,
// S^e_a, X^e_{S,a}, appends them to the certified reputation series
// (reputation.go), and sets p's cp to cp_p. It is deterministic, so the
// leader and every replica checking the proposal (condition (vii)) compute
// the same GS_e — and the same penalties, which every node derives from CQ
// itself (the epoch record carries none).
//
// Certified reports act as recovery messages: once an epoch is stable, every
// replica absorbs the evidence its CQ carries (absorbCertified), which is how
// an in-dark victim or a replica that missed messages ends up with them.

// checkpointTick is how often the background loop looks for reportable
// intervals (and, on the leader, for an operation to propose).
const checkpointTick = 100 * time.Millisecond

// deterministic is the proto encoding a reporter signs its instances with.
// Within one binary it is stable, so re-encoding a received report gives the
// bytes that were signed.
var deterministic = proto.MarshalOptions{Deterministic: true}

// reportResendEvery is how often a reporter re-sends its kept report to the
// peers that haven't acknowledged it yet (sendReports).
const reportResendEvery = 500 * time.Millisecond

// keptReport is the signed report this node built for one proposer's next
// interval, kept until that interval is certified, with its delivery state.
type keptReport struct {
	r        *pb.CheckpointReport // the signed report, re-sent byte for byte, never rebuilt
	acked    map[int32]bool       // peer → it answered (stored it, or already certified the interval)
	inFlight map[int32]bool       // peer → a send to it is running
	lastSent time.Time            // when the last round of sends started
}

// checkpointState is this node's checkpoint bookkeeping: the last interval it
// reported per proposer, the report it built for it (until certified), and the
// reports it received for each proposer's next interval.
type checkpointState struct {
	mu            sync.Mutex
	reported      map[int32]int64                                    // p → highest cp this node has reported for p
	kept          map[int32]*keptReport                              // p → this node's report for p's next interval, until certified
	reports       map[int32]map[int64]map[int32]*pb.CheckpointReport // p → cp → reporter → its report
	quorumAt      map[int32]map[int64]time.Time                      // p → cp → when its 2f+1st report arrived (the leader's grace, a replica's timer)
	mismatches    int                                                // reports in a leader's CQ that differ from the one the same reporter sent here
	totals        map[int32]map[string]*totalsEntry                  // p → D(CQ) → the evaluation of a CQ this node held (precomputeTotals)
	sigs          map[int32]map[int64]*sigMemo                       // p → cp → the signatures evaluating that interval checked (reuse_verified)
	intern        map[int32]map[int64]*evidenceIntern                // p → cp → the interval's signed messages, one copy each, shared by its stored reports (intern.go)
	digests       map[*pb.CheckpointReport][]byte                    // D(report) of a report of an uncertified interval, computed once (reportDigestOf)
	mismatchSeen  map[string]bool                                    // report mismatches already counted (noteReportMismatch)
	evidence      keptEvidence                                       // optimistic reports: disputed evidence held, by instance and digest (rows.go)
	gather        map[int32]map[string]*gathered                     // optimistic reports, leader: p → D(CQ) → the disputed evidence gathered for that CQ
	evFilling     map[string]bool                                    // optimistic reports: d_e → a fetch of its record's disputed evidence is running (fillEvidenceLater)
	backfillAsked map[backfillKey]bool                               // attempt reports: sets already asked for by backfill (backfillFromReport)
}

func newCheckpointState() checkpointState {
	return checkpointState{
		reported:      make(map[int32]int64),
		kept:          make(map[int32]*keptReport),
		reports:       make(map[int32]map[int64]map[int32]*pb.CheckpointReport),
		quorumAt:      make(map[int32]map[int64]time.Time),
		totals:        make(map[int32]map[string]*totalsEntry),
		sigs:          make(map[int32]map[int64]*sigMemo),
		intern:        make(map[int32]map[int64]*evidenceIntern),
		digests:       make(map[*pb.CheckpointReport][]byte),
		mismatchSeen:  make(map[string]bool),
		gather:        make(map[int32]map[string]*gathered),
		evFilling:     make(map[string]bool),
		backfillAsked: make(map[backfillKey]bool),
	}
}

// interval is I = consensus.checkpoint_interval, the number of instances of
// one proposer a checkpoint covers.
func (n *Node) interval() int64 {
	if i := n.cfg.Consensus.CheckpointInterval; i > 0 {
		return int64(i)
	}
	return 10
}

// certifiedCP is cp_p in this node's stable GS: the highest n of p covered by
// a certified checkpoint.
func (n *Node) certifiedCP(p int32) int64 {
	n.esMu.RLock()
	defer n.esMu.RUnlock()
	return int64(n.es.snapshot[p].cp)
}

// ── Signed encodings ─────────────────────────────────────────────────────────

// reportPayload encodes what a reporter signs:
//
//	MakePayload(msg_type, Int32(p), Int64(cp), Int32(r), HashFields(ev_1), …)
//
// ev_i is the deterministic encoding of each instance record, so every byte
// reported — each item's own signature included — is covered: a leader
// relaying the report can't corrupt an item to suppress it. A optimistic report
// (rows.go) signs its rows instead:
//
//	MakePayload(msg_type, Int32(p), Int64(cp), Int32(r), "rows", HashFields(row_1), …)
//
// and not its attached evidence, whose every message a signed row names.
func reportPayload(r *pb.CheckpointReport) []byte {
	fields := make([][]byte, 0, 5+len(r.Instances)+len(r.Rows))
	fields = append(fields,
		[]byte(r.MsgType),
		crypto.Int32Bytes(r.ProposerId),
		crypto.Int64Bytes(r.Cp),
		crypto.Int32Bytes(r.ReporterId),
	)
	if len(r.Rows) > 0 {
		fields = append(fields, []byte("rows"))
		for _, row := range r.Rows {
			b, err := deterministic.Marshal(row)
			if err != nil {
				b = nil // unencodable: the signature simply won't verify
			}
			fields = append(fields, crypto.HashFields(b))
		}
		return crypto.MakePayload(fields...)
	}
	for _, ev := range r.Instances {
		b, err := deterministic.Marshal(ev)
		if err != nil {
			b = nil // unencodable: the signature simply won't verify
		}
		fields = append(fields, crypto.HashFields(b))
	}
	return crypto.MakePayload(fields...)
}

// reportDigest names one signed report: HashFields(payload, σ).
func reportDigest(r *pb.CheckpointReport) []byte {
	return crypto.HashFields(reportPayload(r), r.Signature)
}

// checkpointOp is the checkpoint quorum one epoch certifies: proposer p, its
// new checkpoint position cp_p, and CQ — at least 2f+1 reports from distinct
// replicas for (p, cp_p), kept whole and sorted by reporter. The epoch record
// carries the three fields itself (recordOp); nothing else names the group.
type checkpointOp struct {
	p  int32
	cp int64
	cq []*pb.CheckpointReport

	disputed []*pb.DisputedRef              // optimistic reports: the record's disputed evidence by digest, ascending n
	evidence map[int64]*pb.InstanceEvidence // optimistic reports: those messages, filled in, by n

	instances []certifiedInstance // per instance of the interval, what its evaluation found (set at stable, for absorbCertified)
	epoch     uint64              // the epoch that certified it (set at stable)
}

// certifiedInstance is what the evaluation of one instance of a certified
// checkpoint quorum found, kept for absorbCertified to fold into the history:
// every distinct verified proposer message the reports hold (msgs, canonical
// order: by attempt, then kind), the verified client requests (requests), and
// the COMMIT rewards come from (commit, the lowest-digest authentic one; nil
// if the instance aborted) with its client request. Read-only: a cached
// evaluation is shared.
type certifiedInstance struct {
	msgs     []signedMsg
	requests map[string]*pb.ClientRequest
	m        *pb.ClientRequest // the request the instance's d_m names
	commit   *pb.CommitRequest
	commitM  *pb.ClientRequest

	commitDigest []byte // optimistic reports, an undisputed committed instance: d(COMMIT), fetched if this node lacks it (absorbRows)
}

// recordOp is the checkpoint quorum an epoch record certifies, cq being the
// reports its CQ names, filled in (resolveCQ).
func recordOp(er *pb.EpochRecord, cq []*pb.CheckpointReport) *checkpointOp {
	return &checkpointOp{p: er.GetProposerId(), cp: er.GetCp(), cq: cq, disputed: er.GetDisputed()}
}

// cqDigest is D(CQ) = HashFields(reportDigest…), over the reports in order.
func cqDigest(reports []*pb.CheckpointReport) []byte {
	fields := make([][]byte, 0, len(reports))
	for _, r := range reports {
		fields = append(fields, reportDigest(r))
	}
	return crypto.HashFields(fields...)
}

// recordDigest is d_e = D(ER_e):
//
//	HashFields(MakePayload(msg_type, Int64(e), d_{e−1}, Int32(p), Int64(cp_p), D(CQ), GS_e))
//
// The record carries GS_e, not ES_e = ⟨e, GS_e⟩, so e is signed once. The
// rewards and penalties are not in it: every node derives them from CQ, and
// GS_e is their effect.
func recordDigest(er *pb.EpochRecord) []byte {
	return recordDigestWith(er, recordCQDigest(er)) // over the CQ's refs (or, from a test or an older sender, its reports)
}

// recordDigestWith is recordDigest given D(CQ) = dcq of er's reports, so a
// caller that also needs D(CQ) hashes the CQ once.
func recordDigestWith(er *pb.EpochRecord, dcq []byte) []byte {
	fields := [][]byte{
		[]byte(er.MsgType),
		crypto.Int64Bytes(int64(er.Epoch)),
		er.PrevDigest,
		crypto.Int32Bytes(er.ProposerId),
		crypto.Int64Bytes(er.Cp),
		dcq,
		gsBytes(er.Gs),
		totalsBytes(er.Totals),
	}
	if len(er.GetDisputed()) > 0 { // optimistic reports: the disputed evidence, by digest (rows.go)
		fields = append(fields, disputedDigest(er.Disputed))
	}
	return crypto.HashFields(crypto.MakePayload(fields...))
}

// genesisDigest is d_0: the digest standing for the genesis epoch record,
// which no one proposes — every node starts from it.
func genesisDigest(genesis epochState) []byte {
	fields := []byte(MsgType(KindEpoch, checkpointProtocol))
	return crypto.HashFields(crypto.MakePayload(append([][]byte{fields}, esFields(genesis.wire())...)...))
}

// ── Reporting (every replica) ────────────────────────────────────────────────

// runCheckpointing is the background loop: report what is reportable, resend
// what is still uncertified, and, on the leader, propose the next epoch.
func (n *Node) runCheckpointing() {
	t := time.NewTicker(checkpointTick)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
		if n.crashSilent() { // a crash_silent node reports, proposes and fetches nothing
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		n.checkpointOnce(ctx)
		cancel()
	}
}

// checkpointOnce is one pass of the loop.
func (n *Node) checkpointOnce(ctx context.Context) {
	for _, p := range n.clusterNodeIDs() {
		n.reportIntervals(ctx, p)
		n.sendReports(p)
	}
	n.epochHousekeeping()
	n.maybePropose()
	n.writeResolvedHistory() // per-sequence history: hands off what resolved since the last tick
}

// highFor is the highest n of p this node knows of.
func (n *Node) highFor(p int32) int64 {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if ph := n.hist.byP[p]; ph != nil {
		return ph.high
	}
	return 0
}

// reportIntervals reports proposer p's next interval — the one right after
// p's certified position, and only that one — once this node holds complete
// data for it. An epoch moves one proposer's cp by exactly one interval, so
// that is the only interval of p the leader can propose next; later ones wait
// until it is certified. cp_{r,p} advances only over a contiguous prefix
// (paper §5.1).
func (n *Node) reportIntervals(ctx context.Context, p int32) {
	I := n.interval()
	next := n.certifiedCP(p) + I // the only cp of p the leader takes
	n.ckpt.mu.Lock()
	done := n.ckpt.reported[p] >= next // already multicast
	n.ckpt.mu.Unlock()
	if done {
		return
	}
	high := n.highFor(p)
	if next > high || !n.fillHolesInBackground(p, next/I, high) {
		return
	}
	built := time.Now()
	r := n.buildReport(p, next)
	if r == nil {
		return
	}
	n.telReportBuilt(p, next, int64(proto.Size(r)), time.Since(built))
	n.ckpt.mu.Lock()
	n.ckpt.reported[p] = next
	n.ckpt.mu.Unlock()
	n.multicastProposerCP(r)
}

// buildReport signs CP_{p,r} for the interval ending at cp, or returns nil if
// any instance in it lacks this node's final status. The records are cloned
// as a report carries them (reportedEvidence: every message and status, no
// detail), so the report's signature covers what it reports; a node builds
// each report once, so the status it reports is final (reportIntervals).
func (n *Node) buildReport(p int32, cp int64) *pb.CheckpointReport {
	I := n.interval()
	r := &pb.CheckpointReport{
		MsgType:    MsgType(KindCheckpoint, checkpointProtocol),
		ProposerId: p,
		Cp:         cp,
		ReporterId: n.id,
	}
	slot := n.digestReports()
	var snaps []rowSnapshot // optimistic and attempt reports: the records, taken under the lock, made rows outside it
	var recs []*instanceRecord
	n.hist.mu.Lock()
	for s := cp - I + 1; s <= cp; s++ {
		rec := n.hist.recordLocked(instanceKey{p, s})
		if rec == nil || rec.ev.Status == pb.Status_STATUS_UNSPECIFIED {
			n.hist.mu.Unlock()
			return nil
		}
		if slot {
			snaps = append(snaps, snapshotLocked(rec))
			recs = append(recs, rec)
		} else {
			r.Instances = append(r.Instances, reportedEvidence(rec.ev))
		}
	}
	if n.attemptReports() { // the copy of what it reports: it serves its reported h from it, whatever its record holds later
		for i, rec := range recs {
			rec.reported = messagesByAttempt(snaps[i].ev)
		}
	}
	n.hist.mu.Unlock()
	for _, snap := range snaps {
		row, conflict := n.buildRow(snap)
		r.Rows = append(r.Rows, row)
		if conflict {
			r.Evidence = append(r.Evidence, attachedEvidence(snap.ev)) // its messages go along: the conflicting ones
		}
	}
	r.Signature = crypto.Sign(n.privKey, reportPayload(r))
	return r
}

// multicastProposerCP delivers this node's report CP_{p,r} to every node: it
// stores it itself, keeps it, and sends it to every peer at once (sendReports).
// From then on the loop re-sends the same signed report to every peer that
// hasn't acknowledged it, every reportResendEvery, until the interval is
// certified — there is no deadline: a peer that was down, or refused it
// because it was behind, gets it once it is back and caught up, so any epoch
// leader ends up holding the reports (RP2). A report is built once per
// interval and never rebuilt: a status may still change until the report is
// built, so a second build could differ from the first, and two different
// signed reports from one reporter for one interval are what reporter
// equivocation looks like.
func (n *Node) multicastProposerCP(r *pb.CheckpointReport) {
	if err := n.storeReport(r); err != nil { // its own: built and signed here, nothing to verify
		nodeLog.Printf("[node %d] CHECKPOINT: own report for proposer %d cp %d not stored: %v", n.id, r.ProposerId, r.Cp, err)
	}
	n.ckpt.mu.Lock()
	n.ckpt.kept[r.ProposerId] = &keptReport{r: r, acked: make(map[int32]bool), inFlight: make(map[int32]bool)}
	n.ckpt.mu.Unlock()
	n.sendReports(r.ProposerId)
}

// sendReports (re-)sends this node's kept report for proposer p to every peer
// that hasn't acknowledged it and has no send running, at most once every
// reportResendEvery. Once p's interval is certified here the report is
// dropped: it is then part of a certified checkpoint quorum, whose evidence
// every replica absorbs, and peers ack any copy of it as already certified.
// A peer acknowledges by answering SubmitCheckpoint without error (stored,
// or older than its next interval); a refusal — the peer is behind — or a
// transport error leaves it unacknowledged, to be retried.
func (n *Node) sendReports(p int32) {
	certified := n.certifiedCP(p)
	n.ckpt.mu.Lock()
	k := n.ckpt.kept[p]
	switch {
	case k == nil:
		n.ckpt.mu.Unlock()
		return
	case k.r.Cp <= certified:
		delete(n.ckpt.kept, p)
		n.ckpt.mu.Unlock()
		return
	case time.Since(k.lastSent) < reportResendEvery:
		n.ckpt.mu.Unlock()
		return
	}
	k.lastSent = time.Now()
	var targets []int32 // peers still owed the report, with no send running
	for _, id := range sortedIDs(n.peers) {
		if !k.acked[id] && !k.inFlight[id] {
			k.inFlight[id] = true
			targets = append(targets, id)
		}
	}
	r := k.r
	n.ckpt.mu.Unlock()

	for _, id := range targets {
		go func(id int32, pc pb.PBFTNodeClient) {
			ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
			_, err := pc.SubmitCheckpoint(ctx, r)
			cancel()
			n.ckpt.mu.Lock()
			defer n.ckpt.mu.Unlock()
			k.inFlight[id] = false
			if err == nil {
				k.acked[id] = true
			}
		}(id, n.peers[id])
	}
}

// ── Collecting (every node) ──────────────────────────────────────────────────

// SubmitCheckpoint receives a replica's checkpoint report. Every node
// collects reports; only the epoch leader proposes from them.
func (n *Node) SubmitCheckpoint(_ context.Context, r *pb.CheckpointReport) (*pb.CheckpointAck, error) {
	if n.refuseCheckpoints.Load() {
		return nil, fmt.Errorf("TEST: refusing checkpoint reports")
	}
	if err := n.acceptReport(r); err != nil {
		nodeLog.Printf("[node %d] CHECKPOINT: report from node %d for proposer %d cp %d refused: %v",
			n.id, r.ReporterId, r.ProposerId, r.Cp, err)
		n.logLine(dirIncoming, fmt.Sprintf("rejected %s from %s (proposer %d cp %d): %v",
			KindCheckpoint, nodeLabel(r.ReporterId), r.ProposerId, r.Cp, err))
		return nil, err
	}
	return &pb.CheckpointAck{}, nil
}

// acceptReport verifies a report and stores it whole — nothing else: a
// received report never changes this node's history or any status (only a
// stable epoch record does, absorbCertified). A node stores only reports for
// the proposer's next interval (certified cp_p + I) — the only one an epoch
// can move it to — so it holds at most one report per (proposer p, reporter
// r). An older one is acked and dropped (already certified here); a later
// one is refused, so its sender retries until this node has caught up. That
// check (nextInterval) comes before verifyReport: a re-sent report for an
// interval already certified here is dropped without a signature check, and
// dropping or refusing an unverified report changes nothing here.
//
// On the 2f+1st report for an interval, the operation is eligible here: the
// epoch leader starts its checkpoint grace t_gc and proposes when it ends (or
// once all N are in); every other node starts its epoch progress timer,
// t_wait + t_gc (startEpochTimer). Every node also evaluates the reports it
// holds in the background when the leader's rule would propose them — t_gc
// after the 2f+1st, at once on the Nth or on any report after the grace
// (precomputeTotals).
func (n *Node) acceptReport(r *pb.CheckpointReport) error {
	if next, err := n.nextInterval(r); !next {
		return err
	}
	if err := n.verifyReport(r); err != nil {
		return err
	}
	return n.storeReport(r)
}

// nextInterval reports whether r is for p's next interval here (certified
// cp_p + I), the only one stored; otherwise err is nil for an older interval
// (already certified here: ack and drop) and an error for a later one (this
// node is behind: refuse, the sender retries).
func (n *Node) nextInterval(r *pb.CheckpointReport) (bool, error) {
	switch next := n.certifiedCP(r.ProposerId) + n.interval(); {
	case r.Cp < next:
		return false, nil
	case r.Cp > next:
		return false, fmt.Errorf("cp %d is past proposer %d's next interval (cp %d)", r.Cp, r.ProposerId, next)
	}
	return true, nil
}

// storeReport is acceptReport for a report already known valid: a peer's
// that verifyReport passed, or this node's own (multicastProposerCP), which
// it built and signed itself (buildReport) and so never verifies. A report
// from the network naming this node as reporter still goes through
// acceptReport: anyone can claim to be it.
func (n *Node) storeReport(r *pb.CheckpointReport) error {
	if next, err := n.nextInterval(r); !next { // again: an epoch may have become stable since acceptReport's check
		return err
	}
	r = n.trimAttached(r)                         // its unsigned attachments cut to what its rows sign
	r = n.internFor(r.ProposerId, r.Cp).report(r) // the same report, its messages shared with the other reports of the interval
	quorum := false                               // whether this report was the 2f+1st for its interval
	stored := false                               // whether this report is new here
	precompute := false                           // whether the leader's rule would now propose a different set: all N in, or a report past the grace
	grace := n.cfg.Consensus.CheckpointGrace()
	n.ckpt.mu.Lock()
	byCP := n.ckpt.reports[r.ProposerId]
	if byCP == nil {
		byCP = make(map[int64]map[int32]*pb.CheckpointReport)
		n.ckpt.reports[r.ProposerId] = byCP
	}
	if byCP[r.Cp] == nil {
		byCP[r.Cp] = make(map[int32]*pb.CheckpointReport)
	}
	if _, have := byCP[r.Cp][r.ReporterId]; !have {
		byCP[r.Cp][r.ReporterId] = r
		stored = true
		nodeLog.Printf("[node %d] CHECKPOINT: report %d/%d for proposer %d cp %d (from node %d)",
			n.id, len(byCP[r.Cp]), n.cfg.Consensus.Quorum, r.ProposerId, r.Cp, r.ReporterId)
		if len(byCP[r.Cp]) == n.cfg.Consensus.Quorum {
			if n.ckpt.quorumAt[r.ProposerId] == nil {
				n.ckpt.quorumAt[r.ProposerId] = make(map[int64]time.Time)
			}
			n.ckpt.quorumAt[r.ProposerId][r.Cp] = time.Now()
			n.telQuorum(r.ProposerId, r.Cp)
			quorum = true
		}
		held := len(byCP[r.Cp])
		precompute = held == len(n.cfg.Nodes) ||
			(held > n.cfg.Consensus.Quorum && time.Since(n.ckpt.quorumAt[r.ProposerId][r.Cp]) >= grace)
	}
	n.ckpt.mu.Unlock()
	if stored {
		n.backfillFromReport(r) // attempt reports: pull the sets its rows name that this node lacks
	}
	p, cp := r.ProposerId, r.Cp
	if precompute {
		go n.precomputeTotals(p, cp)
	}
	if quorum {
		time.AfterFunc(grace, func() { n.precomputeTotals(p, cp) })
		if n.epochLeader() == n.id {
			time.AfterFunc(grace, n.maybePropose)
		} else {
			n.startEpochTimer()
		}
	}
	go n.maybePropose()
	return nil
}

// pendingOperation reports whether this node holds 2f+1 reports for some
// proposer's next interval that no stable epoch has certified yet — an
// eligible operation still waiting for its epoch.
func (n *Node) pendingOperation() bool {
	n.esMu.RLock()
	prev := n.es.clone()
	n.esMu.RUnlock()
	I := n.interval()
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	for p, byCP := range n.ckpt.reports {
		if len(byCP[int64(prev.snapshot[p].cp)+I]) >= n.cfg.Consensus.Quorum {
			return true
		}
	}
	return false
}

// checkReportsAgainstCQ compares every report in a leader's checkpoint quorum
// with the report this node received from the same reporter for the same
// (p, cp_p), if it has one (one still in flight is not compared). A mismatch
// means that reporter signed two different reports for one interval — one
// for the leader, another for this node. An honest reporter can't: it builds
// each report once and multicasts the same signed report to everyone.
//
// TODO: decide what a mismatch should do — refuse the PRE-PREPARE, penalize
// the reporter (reporter equivocation, provable from the two signed reports),
// or both. For now it is only logged and counted; the PRE-PREPARE is judged
// as before (conditions (i)–(vii)).
//
// Run only on a CQ whose D(CQ) is not that of reports this node holds: on a
// match every report is byte-identical to the one held.
func (n *Node) checkReportsAgainstCQ(op *checkpointOp) {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	held := n.ckpt.reports[op.p][op.cp] // reporter → the report this node received
	for _, r := range op.cq {
		mine, ok := held[r.ReporterId]
		if !ok || bytes.Equal(reportDigest(mine), reportDigest(r)) {
			continue
		}
		n.ckpt.mismatches++
		nodeLog.Printf("[node %d] CHECKPOINT: node %d's report for proposer %d cp %d in the leader's quorum differs from the one it sent here",
			n.id, r.ReporterId, op.p, op.cp)
	}
}

// verifyReport checks one report on its own: its msg_type, the reporter's
// signature, that it covers exactly the interval ending at cp of a cluster
// proposer, and that every instance carries the reporter's own final status
// (signed by this very report) — a replica only reports what it holds
// complete data for. The items
// inside are not judged here: evaluateInstance ignores any that fail to
// verify, so a report can't make a node pay for a message it didn't sign.
func (n *Node) verifyReport(r *pb.CheckpointReport) error {
	if !n.isClusterNode(r.ProposerId) {
		return fmt.Errorf("proposer %d is not a cluster node", r.ProposerId)
	}
	pub, err := n.pubKeyFor(r.ReporterId) // the reporter's key, from the PKI
	if err != nil {
		return err
	}
	if !n.verify(pub, reportPayload(r), r.Signature) {
		return fmt.Errorf("invalid report signature from node %d", r.ReporterId)
	}
	I := n.interval()
	if r.Cp <= 0 || r.Cp%I != 0 {
		return fmt.Errorf("cp %d is not a checkpoint boundary (interval %d)", r.Cp, I)
	}
	if n.digestReports() {
		return n.verifyRows(r)
	}
	if len(r.Rows) > 0 {
		return fmt.Errorf("a pessimistic report carries rows")
	}
	if int64(len(r.Instances)) != I {
		return fmt.Errorf("report covers %d instances, want %d", len(r.Instances), I)
	}
	for i, ev := range r.Instances {
		want := r.Cp - I + 1 + int64(i) // the n this slot must hold
		if ev.ProposerId != r.ProposerId || ev.SeqNum != want {
			return fmt.Errorf("slot %d holds (%d, %d), want (%d, %d)", i, ev.ProposerId, ev.SeqNum, r.ProposerId, want)
		}
		if ev.Status == pb.Status_STATUS_UNSPECIFIED {
			return fmt.Errorf("no final status from node %d for seq %d", r.ReporterId, want)
		}
	}
	return nil
}

// reportedEvidence is ev as a report carries it: every message and this
// node's status for every attempt, without detail — diagnostic only, never
// read by an outcome or penalty, so it stays local.
func reportedEvidence(ev *pb.InstanceEvidence) *pb.InstanceEvidence {
	out := proto.Clone(ev).(*pb.InstanceEvidence)
	out.Detail = ""
	for _, a := range out.Previous {
		a.Detail = ""
	}
	return out
}

// attachedEvidence is ev as a self_conflict row's attachment carries it: m and
// the proposer's messages only. No status, attempt or previous — unsigned
// there, and never read: a reporter's statuses count only in its signed rows.
func attachedEvidence(ev *pb.InstanceEvidence) *pb.InstanceEvidence {
	return &pb.InstanceEvidence{
		ProposerId:    ev.ProposerId,
		SeqNum:        ev.SeqNum,
		ClientRequest: ev.ClientRequest,
		Prepares:      ev.Prepares,
		Accepts:       ev.Accepts,
		Ranks:         ev.Ranks,
		Commits:       ev.Commits,
	}
}

// isClusterNode reports whether id is a configured node.
func (n *Node) isClusterNode(id int32) bool {
	for _, nc := range n.cfg.Nodes {
		if nc.ID == id {
			return true
		}
	}
	return false
}

// eligibleOperation is the first of eligibleOperations, or nil.
func (n *Node) eligibleOperation(prev epochState) *checkpointOp {
	if ops := n.eligibleOperations(prev); len(ops) > 0 {
		return ops[0]
	}
	return nil
}

// eligibleOperations returns every eligible checkpoint operation given the
// stable state prev, in the order the leader tries them: an (p, cp_p) whose
// cp_p is the interval right after p's certified position (condition (iv) —
// so a later interval of p never goes before this one), for which it holds
// reports from at least 2f+1 distinct replicas, and whose checkpoint grace
// t_gc has run out since the 2f+1st arrived — unless all N reports are
// already in, when there is nothing left to wait for. Lowest cp_p first,
// then lowest p — the oldest pending evidence first. Every report held is
// included, sorted by reporter.
func (n *Node) eligibleOperations(prev epochState) []*checkpointOp {
	I := n.interval()
	grace := n.cfg.Consensus.CheckpointGrace()
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	var ops []*checkpointOp
	for _, p := range sortedIDs(n.ckpt.reports) {
		cp := int64(prev.snapshot[p].cp) + I // the only cp_p that advances p contiguously
		byReporter := n.ckpt.reports[p][cp]
		if len(byReporter) < n.cfg.Consensus.Quorum {
			continue
		}
		if len(byReporter) < len(n.cfg.Nodes) && time.Since(n.ckpt.quorumAt[p][cp]) < grace {
			continue // still in its grace: the remaining reports may yet arrive
		}
		op := &checkpointOp{p: p, cp: cp}
		for _, r := range sortedIDs(byReporter) {
			op.cq = append(op.cq, byReporter[r])
		}
		ops = append(ops, op)
	}
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].cp < ops[j].cp }) // p ascending within a cp: sortedIDs
	return ops
}

// pruneReports drops the collected reports, and their evaluations, a stable
// epoch has made obsolete.
func (n *Node) pruneReports(prev epochState) {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	for p, byCP := range n.ckpt.reports {
		for cp := range byCP {
			if cp <= int64(prev.snapshot[p].cp) {
				delete(byCP, cp)
				delete(n.ckpt.quorumAt[p], cp)
			}
		}
	}
	for p, byD := range n.ckpt.totals {
		for d, e := range byD {
			if e.cp <= int64(prev.snapshot[p].cp) {
				delete(byD, d)
			}
		}
	}
	for p, byCP := range n.ckpt.sigs {
		for cp := range byCP {
			if cp <= int64(prev.snapshot[p].cp) {
				delete(byCP, cp)
			}
		}
	}
	for p, byCP := range n.ckpt.intern { // the shared messages live on in the reports that point at them
		for cp := range byCP {
			if cp <= int64(prev.snapshot[p].cp) {
				delete(byCP, cp)
			}
		}
	}
	for r := range n.ckpt.digests {
		if r.Cp <= int64(prev.snapshot[r.ProposerId].cp) {
			delete(n.ckpt.digests, r)
		}
	}
	for p, byD := range n.ckpt.gather {
		for d, g := range byD {
			if g.cp <= int64(prev.snapshot[p].cp) {
				delete(byD, d)
			}
		}
	}
	for bk := range n.ckpt.backfillAsked {
		if bk.seq <= int64(prev.snapshot[bk.p].cp) {
			delete(n.ckpt.backfillAsked, bk)
		}
	}
}

// heldReports is a copy of the reports this node stored for (p, cp), by reporter.
func (n *Node) heldReports(p int32, cp int64) map[int32]*pb.CheckpointReport {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	out := make(map[int32]*pb.CheckpointReport, len(n.ckpt.reports[p][cp]))
	for id, r := range n.ckpt.reports[p][cp] {
		out[id] = r
	}
	return out
}

// sigMemoFor returns the signature memo of interval (p, cp), creating it;
// nil when reuse of verified signatures is off.
func (n *Node) sigMemoFor(p int32, cp int64) *sigMemo {
	if !n.reuseVerified {
		return nil
	}
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	byCP := n.ckpt.sigs[p]
	if byCP == nil {
		byCP = make(map[int64]*sigMemo)
		n.ckpt.sigs[p] = byCP
	}
	m := byCP[cp]
	if m == nil {
		m = newSigMemo()
		byCP[cp] = m
	}
	return m
}

// ── GS_{e−1} → GS_e ──────────────────────────────────────────────────────────

// pendingEpoch is what certifying one operation on top of a stable state
// yields: the next epoch state, the reputation series behind it, and the
// penalties this node derived from CQ (never sent: every node derives the same).
type pendingEpoch struct {
	es        epochState
	rep       *reputationTable
	penalties []*pb.Penalty
	instances []certifiedInstance // per instance, what the evaluation found (absorbCertified folds it in)
	totals    []*pb.NodeTotals    // the epoch's totals as the record carries them (wireTotals)
}

// checkOperationShape checks (p, cp_p, CQ) against the stable state prev
// — conditions (iii) and (iv) of §5.2 but the report signatures: 2f+1
// reports from distinct cluster replicas, sorted by reporter, agreeing on p
// and cp_p — and cp_p advancing p's certified position by exactly one
// interval, so no evidence is incorporated twice (condition (vi)) or skipped.
func (n *Node) checkOperationShape(prev epochState, op *checkpointOp) error {
	if op == nil {
		return fmt.Errorf("no checkpoint operation")
	}
	ids := make([]int32, 0, len(op.cq))
	for _, r := range op.cq {
		ids = append(ids, r.ReporterId)
	}
	if err := n.checkCQShape(prev, op.p, op.cp, ids); err != nil {
		return err
	}
	for _, r := range op.cq {
		if r.ProposerId != op.p || r.Cp != op.cp {
			return fmt.Errorf("report from node %d is for (%d, %d), not (%d, %d)", r.ReporterId, r.ProposerId, r.Cp, op.p, op.cp)
		}
	}
	if n.digestReports() {
		return n.checkDisputedShape(op)
	}
	if len(op.disputed) > 0 {
		return fmt.Errorf("a full checkpoint quorum carries disputed evidence")
	}
	return nil
}

// checkCQShape checks a checkpoint quorum of proposer p ending at cp, by its
// reporters ids, against the stable state prev: p is in GS, cp advances p's
// certified position by exactly one interval, and ids are at least 2f+1
// distinct cluster nodes in ascending order. Needs no report (a record's
// refs give the ids: checkRecordShape).
func (n *Node) checkCQShape(prev epochState, p int32, cp int64, ids []int32) error {
	gs, ok := prev.snapshot[p]
	if !ok {
		return fmt.Errorf("proposer %d is not in GS", p)
	}
	if want := int64(gs.cp) + n.interval(); cp != want {
		return fmt.Errorf("cp %d does not advance proposer %d's certified %d by one interval", cp, p, gs.cp)
	}
	if len(ids) < n.cfg.Consensus.Quorum {
		return fmt.Errorf("checkpoint quorum has %d reports, need %d", len(ids), n.cfg.Consensus.Quorum)
	}
	for i, id := range ids {
		if i > 0 && id <= ids[i-1] {
			return fmt.Errorf("checkpoint quorum is not sorted by distinct reporter")
		}
		if !n.isClusterNode(id) {
			return fmt.Errorf("reporter %d is not a cluster node", id)
		}
	}
	return nil
}

// verifyOperation checks (p, cp_p, CQ) against the stable state prev:
// checkOperationShape, and every report valid on its own (verifyReport).
func (n *Node) verifyOperation(prev epochState, op *checkpointOp) error {
	if err := n.checkOperationShape(prev, op); err != nil {
		return err
	}
	for _, r := range op.cq {
		if err := n.verifyReport(r); err != nil {
			return err
		}
	}
	return nil
}

// intervalTotals is what evaluating one checkpoint quorum yields before any
// epoch state is involved: every node's P^e, X^e_P and, per family, S^e_a,
// X^e_{S,a}, and every penalty CQ proves, in instance order. Read-only once
// built (a cached one is shared).
type intervalTotals struct {
	pr        map[int32]*prEntry            // node → P^e, X^e_P
	sq        map[string]map[int32]*sqEntry // family → node → S^e_a, X^e_{S,a}
	penalties []*pb.Penalty
	instances []certifiedInstance // per instance, in order: what its evaluation found
}

// intervalTotals evaluates every instance of op's interval over CQ's records
// (evaluateInstance) and sums the outcomes. A pure function of (p, cp_p, CQ),
// the PKI, the config and the pure validator — no epoch state — so the
// totals of one CQ hold whichever epoch certifies it. Signatures this node
// already checked — live (its records' marks) or in an earlier evaluation of
// the interval (sigMemoFor) — are not checked again; that changes no outcome.
func (n *Node) intervalTotals(op *checkpointOp) *intervalTotals {
	I := n.interval()
	memo := n.sigMemoFor(op.p, op.cp) // nil: reuse off, every signature checked
	ids := n.clusterNodeIDs()
	t := &intervalTotals{
		pr: make(map[int32]*prEntry, len(ids)),
		sq: make(map[string]map[int32]*sqEntry, len(applicationFamilies)),
	}
	for _, id := range ids {
		t.pr[id] = &prEntry{}
	}
	for _, f := range applicationFamilies {
		t.sq[f] = make(map[int32]*sqEntry, len(ids))
		for _, id := range ids {
			t.sq[f][id] = &sqEntry{}
		}
	}
	slot := n.digestReports()
	unbacked := 0 // optimistic and attempt reports: (reporter, attempt) rows of disputed instances left out, unbacked
	for i := int64(0); i < I; i++ {
		seq := op.cp - I + 1 + i
		known := func() *verifiedInfo { // what this node already checked for (p, seq)
			if memo == nil {
				return nil
			}
			k := n.verifiedFor(instanceKey{op.p, seq})
			if k == nil {
				k = &verifiedInfo{}
			}
			k.memo = memo
			return k
		}
		var o instanceOutcome
		if slot {
			rows := rowsAt(op, int(i))
			v := n.judge(op.p, seq, rows)
			if !v.disputed {
				o = v.o
				t.instances = append(t.instances, certifiedInstance{commitDigest: v.commit})
			} else {
				var u int
				if n.attemptReports() {
					o, u = n.evaluateAttemptDisputed(op.p, seq, rows, disputedRefFor(op.disputed, seq), op.evidence[seq], known())
				} else {
					o, u = n.evaluateDisputed(op.p, seq, rows, op.evidence[seq], known())
				}
				unbacked += u
				t.instances = append(t.instances, certifiedInstance{msgs: o.msgs, requests: o.requests, m: o.proposerM, commit: o.commit, commitM: o.commitM})
			}
		} else {
			slots := make(map[int32]*pb.InstanceEvidence, len(op.cq)) // reporter → its record of (p, seq)
			for _, r := range op.cq {
				slots[r.ReporterId] = r.Instances[i]
			}
			o = n.evaluateInstance(op.p, seq, slots, known())
			t.instances = append(t.instances, certifiedInstance{msgs: o.msgs, requests: o.requests, m: o.proposerM, commit: o.commit, commitM: o.commitM})
		}
		for id, v := range o.prRewards {
			if e := t.pr[id]; e != nil {
				e.p += v
			}
		}
		for id, v := range o.prPenalty {
			if e := t.pr[id]; e != nil {
				e.x += v
			}
		}
		if bySQ := t.sq[o.family]; bySQ != nil {
			for id, v := range o.sqRewards {
				if e := bySQ[id]; e != nil {
					e.s += v
				}
			}
			for id, v := range o.sqPenalty {
				if e := bySQ[id]; e != nil {
					e.x += v
				}
			}
		}
		for _, x := range o.offenses {
			pen := &pb.Penalty{Track: x.track, Offender: x.offender, ProposerId: op.p, SeqNum: seq, Reason: x.reason}
			if x.track == trackSQ {
				pen.Family = o.family
			}
			t.penalties = append(t.penalties, pen)
		}
	}
	if slot && len(op.disputed) > 0 {
		n.telUnbacked(op.p, op.cp, len(op.disputed), unbacked)
	}
	return t
}

// applyTotals is what certifying op, evaluated as t, yields on top of the
// stable state prev and its reputation series rep (none of them modified):
// t appended as this epoch's entry of every series, PR/SQ recomputed for
// every node, and p's cp set to cp_p.
func (n *Node) applyTotals(prev epochState, rep *reputationTable, op *checkpointOp, t *intervalTotals) *pendingEpoch {
	ids := n.clusterNodeIDs()
	next := rep.clone()
	for _, id := range ids {
		next.appendPR(id, *t.pr[id])
		for _, f := range applicationFamilies {
			next.appendSQ(f, id, *t.sq[f][id])
		}
	}
	es := prev.clone()
	es.epoch++
	for _, id := range ids {
		nc := es.snapshot[id]
		nc.pr = next.prScore(id)
		for _, f := range applicationFamilies {
			nc.sq[f] = next.sqScore(f, id)
		}
		if id == op.p {
			nc.cp = uint64(op.cp)
		}
		es.snapshot[id] = nc
	}
	return &pendingEpoch{es: es, rep: next, penalties: append([]*pb.Penalty(nil), t.penalties...), instances: t.instances, totals: wireTotals(ids, t)}
}

// wireTotals is t as an epoch record carries it: one entry per node, by
// ascending id, each family in applicationFamilies order.
func wireTotals(ids []int32, t *intervalTotals) []*pb.NodeTotals {
	sorted := append([]int32(nil), ids...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	out := make([]*pb.NodeTotals, 0, len(sorted))
	for _, id := range sorted {
		e := t.pr[id]
		nt := &pb.NodeTotals{NodeId: id, P: e.p, Xp: e.x}
		for _, f := range applicationFamilies {
			s := t.sq[f][id]
			nt.Sq = append(nt.Sq, &pb.FamilyTotals{Family: f, S: s.s, X: s.x})
		}
		out = append(out, nt)
	}
	return out
}

// totalsFromWire is a record's totals as intervalTotals (no penalties, no
// instances), if they have the shape wireTotals gives for this cluster.
func (n *Node) totalsFromWire(wt []*pb.NodeTotals) (*intervalTotals, error) {
	ids := n.clusterNodeIDs()
	sorted := append([]int32(nil), ids...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if len(wt) != len(sorted) {
		return nil, fmt.Errorf("the record's totals have %d entries, the cluster %d nodes", len(wt), len(sorted))
	}
	t := &intervalTotals{pr: make(map[int32]*prEntry, len(ids)), sq: make(map[string]map[int32]*sqEntry, len(applicationFamilies))}
	for _, f := range applicationFamilies {
		t.sq[f] = make(map[int32]*sqEntry, len(ids))
	}
	for i, nt := range wt {
		if nt.GetNodeId() != sorted[i] {
			return nil, fmt.Errorf("the record's totals are not one entry per node by ascending id")
		}
		if len(nt.GetSq()) != len(applicationFamilies) {
			return nil, fmt.Errorf("the totals of node %d have %d families", nt.GetNodeId(), len(nt.GetSq()))
		}
		t.pr[nt.NodeId] = &prEntry{p: nt.GetP(), x: nt.GetXp()}
		for j, f := range applicationFamilies {
			ft := nt.Sq[j]
			if ft.GetFamily() != f {
				return nil, fmt.Errorf("the totals of node %d name family %q where %q belongs", nt.GetNodeId(), ft.GetFamily(), f)
			}
			t.sq[f][nt.NodeId] = &sqEntry{s: ft.GetS(), x: ft.GetX()}
		}
	}
	return t, nil
}

// totalsBytes is what d_e binds a record's totals by:
// MakePayload(MakePayload(Int32(id), Float64(P), Float64(X_P), family, Float64(S), Float64(X_S) …) …).
func totalsBytes(wt []*pb.NodeTotals) []byte {
	nodes := make([][]byte, 0, len(wt))
	for _, nt := range wt {
		fields := [][]byte{crypto.Int32Bytes(nt.GetNodeId()), crypto.Float64Bytes(nt.GetP()), crypto.Float64Bytes(nt.GetXp())}
		for _, ft := range nt.GetSq() {
			fields = append(fields, []byte(ft.GetFamily()), crypto.Float64Bytes(ft.GetS()), crypto.Float64Bytes(ft.GetX()))
		}
		nodes = append(nodes, crypto.MakePayload(fields...))
	}
	return crypto.MakePayload(nodes...)
}

// nextEpoch computes, from the stable state prev and its reputation series
// rep (neither modified), what certifying op yields. Deterministic: it
// depends only on its inputs, the PKI, the config and the pure validator.
func (n *Node) nextEpoch(prev epochState, rep *reputationTable, op *checkpointOp) (*pendingEpoch, error) {
	start := time.Now()
	defer func() { n.telNextEpoch(prev.epoch+1, time.Since(start)) }()
	if err := n.verifyOperation(prev, op); err != nil {
		return nil, err
	}
	return n.applyTotals(prev, rep, op, n.intervalTotals(op)), nil
}

// nextEpochFrom is nextEpoch for a CQ this node holds and has evaluated as t
// (cachedTotals): its reports are byte for byte the ones it verified on
// receipt (acceptReport), so only their shape is checked, and t is applied.
// It gives what nextEpoch would.
func (n *Node) nextEpochFrom(prev epochState, rep *reputationTable, op *checkpointOp, t *intervalTotals) (*pendingEpoch, error) {
	start := time.Now()
	defer func() { n.telNextEpoch(prev.epoch+1, time.Since(start)) }()
	if err := n.checkOperationShape(prev, op); err != nil {
		return nil, err
	}
	return n.applyTotals(prev, rep, op, t), nil
}

// ── Precomputed totals ───────────────────────────────────────────────────────

// totalsEntry is one evaluation of a CQ this node held: done is closed once
// t is set.
type totalsEntry struct {
	cp   int64
	cq   []*pb.CheckpointReport // the reports evaluated, sorted by reporter
	done chan struct{}
	t    *intervalTotals
}

// heldCQ returns the reports this node holds for (p, cp), sorted by
// reporter — the CQ the leader's rule would propose from them
// (eligibleOperation).
func (n *Node) heldCQ(p int32, cp int64) []*pb.CheckpointReport {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	byReporter := n.ckpt.reports[p][cp]
	cq := make([]*pb.CheckpointReport, 0, len(byReporter))
	for _, r := range sortedIDs(byReporter) {
		cq = append(cq, byReporter[r])
	}
	return cq
}

// startTotals returns the evaluation of (p, cp_p, cq), whose digest is dcq —
// registering it and evaluating it in the background if absent. existed:
// it was already registered.
func (n *Node) startTotals(p int32, cp int64, cq []*pb.CheckpointReport, dcq []byte) (e *totalsEntry, existed bool) {
	n.ckpt.mu.Lock()
	byD := n.ckpt.totals[p]
	if byD == nil {
		byD = make(map[string]*totalsEntry)
		n.ckpt.totals[p] = byD
	}
	if e := byD[string(dcq)]; e != nil {
		n.ckpt.mu.Unlock()
		return e, true
	}
	n.ckpt.mu.Unlock()
	if n.digestReports() && len(n.rowDisputes(&checkpointOp{p: p, cp: cp, cq: cq})) > 0 {
		return nil, false // its totals depend on the evidence a record carries, not on the CQ alone
	}
	n.ckpt.mu.Lock()
	if e := byD[string(dcq)]; e != nil {
		n.ckpt.mu.Unlock()
		return e, true
	}
	e = &totalsEntry{cp: cp, cq: cq, done: make(chan struct{})}
	byD[string(dcq)] = e
	n.ckpt.mu.Unlock()
	go func() {
		start := time.Now()
		e.t = n.intervalTotals(&checkpointOp{p: p, cp: cp, cq: cq})
		n.telPrecompute(p, cp, time.Since(start))
		close(e.done)
	}()
	return e, false
}

// precomputeTotals evaluates, in the background, the reports this node holds
// for (p, cp) as one CQ, unless that set was already evaluated. Called when
// the leader's rule would propose that set: t_gc after the 2f+1st report, on
// the Nth, and on any report after the grace (acceptReport).
func (n *Node) precomputeTotals(p int32, cp int64) {
	cq := n.heldCQ(p, cp)
	if len(cq) < n.cfg.Consensus.Quorum {
		return // certified and pruned meanwhile
	}
	n.startTotals(p, cp, cq, n.cqDigestOf(cq))
}

// cachedTotals returns the evaluation of the CQ of (p, cp) whose digest is
// dcq if this node holds that very set of reports — evaluated in the
// background, waited for if still running, or evaluated now if its held
// reports have that digest and none was started — and nil otherwise.
// precomputed: an evaluation had started before this call.
func (n *Node) cachedTotals(p int32, cp int64, dcq []byte) (t *intervalTotals, precomputed bool) {
	n.ckpt.mu.Lock()
	e := n.ckpt.totals[p][string(dcq)]
	n.ckpt.mu.Unlock()
	precomputed = e != nil && e.cp == cp
	if !precomputed {
		cq := n.heldCQ(p, cp)
		if len(cq) < n.cfg.Consensus.Quorum || !bytes.Equal(n.cqDigestOf(cq), dcq) {
			return nil, false
		}
		if e, _ = n.startTotals(p, cp, cq, dcq); e == nil {
			return nil, false // disputed: evaluated with the record's evidence
		}
	}
	<-e.done
	return e.t, precomputed
}

// ── Recovery from a certified quorum ─────────────────────────────────────────

// absorbCertified folds, once op's epoch is stable, the certified checkpoint
// quorum's evidence into this node's history (paper §5.3) — taken from the
// interval's evaluation, which verified every item on the CQ's very bytes,
// so nothing is verified again. For each instance of the interval it stores
// every distinct proposer message the reports hold, of every attempt, oldest
// first, as if received (record: a later attempt moves the record to it, an
// earlier one is kept as evidence, a conflicting one as equivocation
// evidence); then the COMMIT the evaluation chose (lowest digest), applied if
// this node holds none — the request becomes applied here, the client's list
// rotates, a replica REPLY can be built — and every other authentic COMMIT,
// kept as evidence (a ranking COMMIT caught lying with its status). A COMMIT
// is validated again on the way in (applyCommitKnown), but every ed25519 call
// it would make passed in the evaluation (memo). An instance still without a
// final status is recorded PARTIAL — "fetched_only", or
// "no_commit_after_fetch" if it had responded. Then p's certified position
// (history.go) moves to cp_p, which makes later messages for those
// instances stale and every one of them RESOLVED here. Nothing from a report
// enters the history before this: only a certified quorum is folded in.
func (n *Node) absorbCertified(op *checkpointOp) {
	I := n.interval()
	if len(op.cq) == 0 && len(op.instances) == 0 { // adopted from its totals: no CQ to fold, only the COMMITs this node lacks
		go n.absorbWithoutCQ(op)
		return
	}
	if n.attemptReports() {
		n.completeCertified(op)
		return
	}
	if n.optimisticReports() {
		if int64(len(op.instances)) == I {
			n.absorbRows(op)
		} else {
			n.moveCertified(op) // rows carry no messages to take in
		}
		return
	}
	if int64(len(op.instances)) != I { // no evaluation result came with op: verify and take in the whole CQ, as before
		n.absorbAll(op)
		return
	}
	memo := n.sigMemoFor(op.p, op.cp) // what the interval's evaluation checked (nil: reuse off)
	for i := int64(0); i < I; i++ {
		key := instanceKey{op.p, op.cp - I + 1 + i}
		n.foldInstance(key, op.instances[i], memo)
		n.finalizeFetched(key)
	}
	n.moveCertified(op)
}

// foldInstance stores in key's record what the evaluation of a certified
// quorum found for it (absorbCertified): its phase messages, oldest first,
// then its COMMITs, the one rewards come from first.
func (n *Node) foldInstance(key instanceKey, ci certifiedInstance, memo *sigMemo) {
	var commits []signedMsg // its authentic COMMITs, the chosen one first
	for _, m := range ci.msgs {
		switch req := m.item.(type) {
		case *pb.PrepareRequest:
			n.recordPrepareDigest(req, m.protocol, m.digest)
		case *pb.AcceptRequest:
			n.recordAcceptDigest(req, m.protocol, m.digest)
		case *pb.RankRequest:
			n.recordRankDigest(req, ci.requests[string(req.RequestDigest)], m.digest)
		case *pb.CommitRequest:
			if req == ci.commit {
				commits = append([]signedMsg{m}, commits...)
			} else {
				commits = append(commits, m)
			}
		}
	}
	if ci.m != nil {
		n.adoptClientRequest(key, ci.m) // kept only if the record has none and it names the record's d_m
	}
	for _, m := range commits {
		req := m.item.(*pb.CommitRequest)
		if n.holdsMessage(key, KindCommit, m.digest) {
			continue // already held here (applied or kept as evidence)
		}
		cm := ci.requests[string(req.RequestDigest)] // a COMMIT carries no m
		if cm == nil {
			continue // no verified request for it: it can't be validated here
		}
		if _, err := n.applyCommitKnown(req, cm, memo); err != nil {
			nodeLog.Printf("[node %d] CHECKPOINT: certified COMMIT for proposer %d seq %d kept as evidence or refused: %v", n.id, key.proposer, key.seq, err)
		}
	}
}

// absorbAll is absorbCertified's former body: every item of every report is
// verified and, if it verifies, stored; every COMMIT found is applied. Kept
// for an op that carries no evaluation result (absorbCertified's guard).
func (n *Node) absorbAll(op *checkpointOp) {
	I := n.interval()
	for i := int64(0); i < I; i++ {
		key := instanceKey{op.p, op.cp - I + 1 + i}
		for _, r := range op.cq {
			n.absorb(key, r.Instances[i])
		}
		n.finalizeFetched(key)
	}
	n.moveCertified(op)
}

// moveCertified moves p's certified position (and high-water mark) in the
// history to cp_p.
func (n *Node) moveCertified(op *checkpointOp) {
	n.moveCertifiedTo(op.p, op.cp, op.epoch)
}

// moveCertifiedTo moves p's certified position (and high-water mark) to cp,
// certified by epoch, and queues the newly certified range for shrinking.
func (n *Node) moveCertifiedTo(p int32, cp int64, epoch uint64) {
	n.hist.mu.Lock()
	ph := n.hist.proposerLocked(p)
	if cp > ph.certified {
		n.hist.certifiedAt = append(n.hist.certifiedAt, certifiedRange{p: p, from: ph.certified, to: cp, epoch: epoch})
		ph.certified = cp
	}
	if cp > ph.high {
		ph.high = cp
	}
	n.hist.mu.Unlock()
}

// ── Test accessors ───────────────────────────────────────────────────────────

// CheckpointNowForTest runs one pass of the checkpoint loop synchronously.
// Production code must never use this.
func (n *Node) CheckpointNowForTest(ctx context.Context) {
	n.checkpointOnce(ctx)
}

// CertifiedCPForTest returns cp_p in this node's stable GS.
func (n *Node) CertifiedCPForTest(p int32) int64 {
	return n.certifiedCP(p)
}

// ReportMismatchesForTest returns how many reports in leaders' checkpoint
// quorums differed from the one the same reporter sent this node.
func (n *Node) ReportMismatchesForTest() int {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	return n.ckpt.mismatches
}

// ReportsHeldForTest returns how many reports this node holds for p's
// interval ending at cp.
func (n *Node) ReportsHeldForTest(p int32, cp int64) int {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	return len(n.ckpt.reports[p][cp])
}

// KeptReportForTest returns the signed report this node keeps for p's next
// interval and is still delivering (nil once certified, or before it is
// built). Production code must never use this.
func (n *Node) KeptReportForTest(p int32) *pb.CheckpointReport {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	if k := n.ckpt.kept[p]; k != nil {
		return k.r
	}
	return nil
}

// SetRefuseCheckpointsForTest makes this node refuse every checkpoint report
// it is sent (as a node that is down or behind would). Production code must
// never use this.
func (n *Node) SetRefuseCheckpointsForTest(refuse bool) { n.refuseCheckpoints.Store(refuse) }

// BuildReportForTest signs this node's report for p's interval ending at cp
// (nil if incomplete). Production code must never use this.
func (n *Node) BuildReportForTest(p int32, cp int64) *pb.CheckpointReport {
	return n.buildReport(p, cp)
}
