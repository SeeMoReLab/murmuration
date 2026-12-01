package node

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is paper §5.2: ordering checkpoint epochs globally with a
// PBFT-style agreement. Epoch e runs in view v with leader ℓ(v). The leader
// takes one eligible interval of a proposer p — its new position cp_p and
// checkpoint quorum CQ (checkpoint.go) — computes GS_e from GS_{e−1}
// (nextEpoch), builds
//
//	ER_e = ⟨EPOCH, e, d_{e−1}, p, cp_p, CQ, GS_e⟩,   d_e = D(ER_e)
//
// and multicasts ⟨⟨E-PRE-PREPARE, v, e, d_e⟩σℓ, ER_e⟩. A replica accepts it
// only if (i) e is the epoch after its latest stable one; (ii) d_{e−1} is the
// digest of its latest stable record; (iii) CQ has 2f+1 valid reports
// from distinct replicas agreeing on p and cp_p; (iv) cp_p advances p's
// position in GS_{e−1}; (vi) none of it was incorporated before — which (iv)
// already guarantees, since each interval of p can be certified once; and
// (vii) applying the rewards and penalties it derives from CQ itself to
// GS_{e−1} gives exactly the proposed GS_e. The record carries no penalty
// list: every node derives the penalties from CQ. Condition (v), the
// canonical union M*, does not apply: the CQ is kept whole (checkpoint.go).
//
// A replica that accepts multicasts ⟨E-PREPARE, v, e, d_e, i⟩σi; with 2f+1
// matching E-PREPAREs of view v (its own included) it holds the prepared
// certificate PC and multicasts ⟨E-COMMIT, v, e, d_e, i⟩σi. With 2f+1
// matching E-COMMITs of one view it holds the epoch certificate
// EC_e = (ER_e, those E-COMMITs), marks ER_e stable, and adopts ES_e = ⟨e, GS_e⟩
// and the reputation series behind it — whether or not it sent an E-COMMIT
// itself: an EC is proof on its own (S1). Rewards and penalties take effect
// only then. Every stable epoch's EC is kept, to serve a replica catching up.
//
// Votes are kept per (view, digest), and a vote for a view up to viewMaxAhead
// past this node's is buffered, so it counts once the view is installed.
//
// Epoch progress timer (§5.3's trigger): a replica other than the leader
// starts it once it holds 2f+1 reports for some proposer's next interval, or
// accepts an E-PRE-PREPARE (T1). It runs t_wait·2^k + t_gc — the checkpoint
// grace is added because an honest leader may hold the operation that long
// before proposing, and k counts the view changes since the last stable epoch
// (T3). Each stable epoch resets it (restarting it if work is still pending,
// T2); if it expires, the replica asks for the next view (viewchange.go).

// epochMaxAhead bounds how far past its stable epoch a replica keeps messages
// for, so a Byzantine sender can't make it store unboundedly many slots.
// Catching up (viewchange.go: catchUpTo) is not bound by it.
const epochMaxAhead = 8

// epochSendTimeout bounds one send of an epoch message to one peer; epoch
// votes and PRE-PREPAREs are retried until the peer answers or
// epochSendDeadline passes (multicastEpoch). Checkpoint reports have no
// deadline: they are re-sent until certified (sendReports).
const epochSendTimeout = 2 * time.Second

// maxTimeoutDoublings caps the exponent k of the doubling epoch timeout.
const maxTimeoutDoublings = 10

// epochSendDeadlineNs is epochSendDeadline in nanoseconds; a variable only so
// a test can shorten it (SetEpochSendDeadlineForTest), atomic since nodes read
// it concurrently.
var epochSendDeadlineNs atomic.Int64

func init() { epochSendDeadlineNs.Store(int64(30 * time.Second)) }

// epochSendDeadline is how long an epoch message is retried: 30 s.
func epochSendDeadline() time.Duration { return time.Duration(epochSendDeadlineNs.Load()) }

// SetEpochSendDeadlineForTest sets how long epoch messages are retried, for
// every node in the process, and returns a func restoring the old value.
// Production code must never use this.
func SetEpochSendDeadlineForTest(d time.Duration) (restore func()) {
	old := epochSendDeadlineNs.Swap(int64(d))
	return func() { epochSendDeadlineNs.Store(old) }
}

// epochAgreement is this node's view of the epoch agreement.
type epochAgreement struct {
	mu               sync.Mutex
	view             uint64                            // v; changed only by installView (viewchange.go)
	stable           uint64                            // e of the latest stable epoch (mirrors n.es.epoch)
	stableDigest     []byte                            // d_e of the latest stable record; d_0 at genesis
	genesisDigest    []byte                            // d_0
	certs            map[uint64]*pb.EpochCertificate   // EC_e (ER_e + its E-COMMITs) of every stable epoch e ≥ 1, ER_e by reference
	cqs              map[uint64][]*pb.CheckpointReport // the CQ of every stable epoch e ≥ 1, filled in: certs[e].Record.Cq[i] names cqs[e][i]
	penalties        []*pb.Penalty                     // every penalty certified so far, in epoch order
	slots            map[uint64]*epochSlot             // epoch → agreement in progress
	proposing        bool                              // leader: a proposal for the next epoch is out
	progressTimer    *time.Timer                       // the epoch progress timer (replicas)
	progressDeadline time.Time                         // when it expires
	k                int                               // view changes since the last stable epoch: the timeout doubles per one (T3)

	// View change (paper §5.3, viewchange.go).
	viewChangeRequests int                                 // how many VIEW-CHANGEs this node has sent
	changing           bool                                // sent VIEW-CHANGE for vcTarget, not yet in that view: votes in no view (VC4)
	vcTarget           uint64                              // the highest view asked for; == view when not changing
	vcs                map[uint64]map[int32]*pb.ViewChange // view → sender → its VIEW-CHANGE
	builtNewView       uint64                              // the highest view this node, as its leader, built a NEW-VIEW for
	viewTimer          *time.Timer                         // the new-view timer (T4)
	vcSentAt           time.Time                           // when this node last multicast its VIEW-CHANGE for vcTarget
	pendingNewView     *pb.NewView                         // a NEW-VIEW not yet installed because this node couldn't catch up
	catchMu            sync.Mutex                          // serializes catch-ups (catchUpTo)
	catchQueued        atomic.Bool                         // a delayed catch-up is queued (catchUpLater)
	catchTarget        atomic.Uint64                       // the epoch it catches up to
}

// epochSlot is the agreement on one epoch.
type epochSlot struct {
	pp         *pb.PrePrepare                     // the E-PRE-PREPARE accepted in view pp.View
	next       *pendingEpoch                      // what pp's record yields, computed when it was accepted
	cq         []*pb.CheckpointReport             // pp's CQ, filled in (resolveCQ): the reports its refs name
	cqs        map[string]resolvedCQ              // D(CQ) → a CQ filled in for a record of this epoch; kept across views, served to peers (GetEpochReports)
	extra      map[string]*pb.CheckpointReport    // D(report) → a report fetched or verified for this epoch, not stored as received
	filling    map[string]bool                    // D(CQ) → a fetch of that CQ's missing reports is running (fillLater)
	early      []*pb.PrePrepare                   // E-PRE-PREPAREs that arrived before the previous epoch was stable here
	prepares   map[string]map[int32]*pb.EpochVote // voteKey(v, d_e) → node → its E-PREPARE
	commits    map[string]map[int32]*pb.EpochVote // voteKey(v, d_e) → node → its E-COMMIT
	sentCommit bool                               // this node multicast its E-COMMIT in pp's view
	prepared   *pb.PreparedCertificate            // the highest-view PC this node holds for this epoch; kept across views
	fetching   bool                               // a record fetch (F1) is running
}

func newEpochAgreement(genesis epochState) epochAgreement {
	d0 := genesisDigest(genesis)
	return epochAgreement{
		stableDigest:  d0,
		genesisDigest: d0,
		certs:         make(map[uint64]*pb.EpochCertificate),
		cqs:           make(map[uint64][]*pb.CheckpointReport),
		slots:         make(map[uint64]*epochSlot),
		vcs:           make(map[uint64]map[int32]*pb.ViewChange),
	}
}

// slotLocked returns the slot for epoch e, creating it. a.mu must be held.
func (a *epochAgreement) slotLocked(e uint64) *epochSlot {
	s := a.slots[e]
	if s == nil {
		s = &epochSlot{
			prepares: make(map[string]map[int32]*pb.EpochVote),
			commits:  make(map[string]map[int32]*pb.EpochVote),
		}
		a.slots[e] = s
	}
	return s
}

// voteKey identifies the votes that can form one certificate: same view v,
// same digest d_e.
func voteKey(v uint64, d []byte) string {
	return string(crypto.Int64Bytes(int64(v))) + string(d)
}

// addVote stores v in by (voteKey(v, d_e) → node → vote).
func addVote(by map[string]map[int32]*pb.EpochVote, v *pb.EpochVote) {
	k := voteKey(v.View, v.Digest)
	if by[k] == nil {
		by[k] = make(map[int32]*pb.EpochVote)
	}
	by[k][v.NodeId] = v
}

// sortedVotes returns a node → vote map's votes in node-id order.
func sortedVotes(m map[int32]*pb.EpochVote) []*pb.EpochVote {
	out := make([]*pb.EpochVote, 0, len(m))
	for _, id := range sortedIDs(m) {
		out = append(out, m[id])
	}
	return out
}

// quorumOfVotes returns, sorted by node, the votes of some (view, digest)
// held by at least q distinct nodes for which ok(any of its votes) holds, or
// nil. Keys are tried in order, so the choice is deterministic.
func quorumOfVotes(by map[string]map[int32]*pb.EpochVote, q int, ok func(*pb.EpochVote) bool) []*pb.EpochVote {
	keys := make([]string, 0, len(by))
	for k := range by {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		m := by[k]
		if len(m) < q {
			continue
		}
		votes := sortedVotes(m)
		if ok == nil || ok(votes[0]) {
			return votes
		}
	}
	return nil
}

// leaderOf is ℓ(v): the cluster's node ids in ascending order, indexed by
// v mod N.
func (n *Node) leaderOf(v uint64) int32 {
	ids := n.clusterNodeIDs()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids[v%uint64(len(ids))]
}

// epochLeader is the leader of this node's current view.
func (n *Node) epochLeader() int32 {
	n.epoch.mu.Lock()
	v := n.epoch.view
	n.epoch.mu.Unlock()
	return n.leaderOf(v)
}

// ── Signed encodings ─────────────────────────────────────────────────────────

// prePreparePayload: MakePayload(msg_type, Int64(v), Int64(e), d_e, Int32(ℓ)).
func prePreparePayload(pp *pb.PrePrepare) []byte {
	return crypto.MakePayload([]byte(pp.MsgType), crypto.Int64Bytes(int64(pp.View)),
		crypto.Int64Bytes(int64(pp.Epoch)), pp.Digest, crypto.Int32Bytes(pp.LeaderId))
}

// votePayload: MakePayload(msg_type, Int64(v), Int64(e), d_e, Int32(i)).
func votePayload(v *pb.EpochVote) []byte {
	return crypto.MakePayload([]byte(v.MsgType), crypto.Int64Bytes(int64(v.View)),
		crypto.Int64Bytes(int64(v.Epoch)), v.Digest, crypto.Int32Bytes(v.NodeId))
}

// signVote signs this node's E-PREPARE or E-COMMIT (kind) for pp.
func (n *Node) signVote(kind string, pp *pb.PrePrepare) *pb.EpochVote {
	v := &pb.EpochVote{
		MsgType: MsgType(kind, checkpointProtocol),
		View:    pp.View,
		Epoch:   pp.Epoch,
		Digest:  pp.Digest,
		NodeId:  n.id,
	}
	v.Signature = crypto.Sign(n.privKey, votePayload(v))
	return v
}

// signPrePrepare signs an E-PRE-PREPARE of view for record er, whose
// reports have D(CQ) = dcq, as this node.
func (n *Node) signPrePrepare(view uint64, er *pb.EpochRecord, dcq []byte) *pb.PrePrepare {
	pp := &pb.PrePrepare{
		MsgType:  MsgType(KindPrePrepare, checkpointProtocol),
		View:     view,
		Epoch:    er.Epoch,
		Digest:   recordDigestWith(er, dcq),
		LeaderId: n.id,
		Record:   er,
	}
	pp.Signature = crypto.Sign(n.privKey, prePreparePayload(pp))
	return pp
}

// ── Leader ───────────────────────────────────────────────────────────────────

// buildProposal builds the leader's E-PRE-PREPARE for the next epoch, stable+1,
// from the first eligible operation (eligibleOperations: oldest cp_p, then
// lowest p) that has everything it needs: its disputed instances' evidence
// gathered (optimistic and attempt reports) and its GS_e computed. One still
// gathering — waiting on peers — is skipped, and the gathering goes on in the
// background (maybePropose runs again when it ends), so it never holds back
// another proposer's interval; the epoch number is given only to the
// operation proposed. A later interval of the skipped proposer is never
// eligible before this one (condition (iv)).
func (n *Node) buildProposal(view, stable uint64, prevDigest []byte, prev epochState) (*pb.PrePrepare, *pendingEpoch, []*pb.CheckpointReport) {
	for _, op := range n.eligibleOperations(prev) {
		if pp, next, cq := n.proposalFor(op, view, stable, prevDigest, prev); pp != nil {
			return pp, next, cq
		}
	}
	return nil, nil, nil
}

// proposalFor is buildProposal for one operation: nil while its disputed
// evidence is still being gathered, or if it is not proposable.
func (n *Node) proposalFor(op *checkpointOp, view, stable uint64, prevDigest []byte, prev epochState) (*pb.PrePrepare, *pendingEpoch, []*pb.CheckpointReport) {
	refs := n.reportRefsOf(op.cq)
	dcq := refsDigest(refs)
	var inline []*pb.InstanceEvidence // optimistic reports: the disputed evidence, carried in the E-PRE-PREPARE
	if n.digestReports() {
		if disputes := n.rowDisputes(op); len(disputes) > 0 {
			g := n.gatheredFor(op, dcq, disputes, view) // nil until gathered: maybePropose runs again then
			if g == nil {
				return nil, nil, nil
			}
			op.disputed, inline = g.refs, g.evidence
			op.evidence = make(map[int64]*pb.InstanceEvidence, len(inline))
			for _, ev := range inline {
				op.evidence[ev.SeqNum] = ev
			}
		}
	}
	var next *pendingEpoch
	var err error
	if t, _ := n.cachedTotals(op.p, op.cp, dcq); t != nil { // its own held reports: evaluated already, or now
		next, err = n.nextEpochFrom(prev, n.rep.clone(), op, t)
	} else {
		next, err = n.nextEpoch(prev, n.rep.clone(), op)
	}
	if err != nil {
		nodeLog.Printf("[node %d] EPOCH: operation (proposer %d, cp %d) not proposable: %v", n.id, op.p, op.cp, err)
		return nil, nil, nil
	}
	er := &pb.EpochRecord{
		MsgType:    MsgType(KindEpoch, checkpointProtocol),
		Epoch:      stable + 1,
		PrevDigest: prevDigest,
		ProposerId: op.p,
		Cp:         op.cp,
		Cq:         refs, // the CQ by reference: every replica fills it in from the reports it holds
		Gs:         next.es.wire().Gs,
		Totals:     next.totals,
		Disputed:   op.disputed,
		Evidence:   inline,
	}
	return n.signPrePrepare(view, er, dcq), next, op.cq
}

// maybePropose, on the epoch leader, proposes the next epoch if no proposal
// is out, no view change is in progress, and an operation is eligible. It
// computes GS_e itself (nextEpoch), accepts its own E-PRE-PREPARE, and
// multicasts it with its E-PREPARE.
func (n *Node) maybePropose() {
	if n.epochLeader() != n.id {
		return
	}
	a := &n.epoch
	a.mu.Lock()
	if a.proposing || a.changing {
		a.mu.Unlock()
		return
	}
	if s := a.slots[a.stable+1]; s != nil && s.pp != nil && s.pp.View == a.view {
		a.mu.Unlock()
		return
	}
	stable, prevDigest, view := a.stable, a.stableDigest, a.view
	n.esMu.RLock()
	prev := n.es.clone() // GS_{e−1}
	n.esMu.RUnlock()
	a.proposing = true
	a.mu.Unlock()

	done := false // whether a PRE-PREPARE went out; if not, proposing is cleared below
	defer func() {
		if !done {
			a.mu.Lock()
			a.proposing = false
			a.mu.Unlock()
		}
	}()

	pp, next, cq := n.buildProposal(view, stable, prevDigest, prev)
	if pp == nil {
		return
	}

	a.mu.Lock()
	if a.stable != stable || a.view != view || a.changing {
		a.mu.Unlock()
		return
	}
	slot := a.slotLocked(pp.Epoch)
	kept := pp // kept and passed on (PC) with the disputed evidence by reference
	if len(pp.Record.Evidence) > 0 {
		kept = prePrepareWithRecord(pp, recordHeader(pp.Record, pp.Record.Cq))
	}
	slot.pp, slot.next, slot.cq, slot.sentCommit = kept, next, cq, false                                         // its own stored reports
	a.cqSlotLocked(pp.Epoch).cqs[string(refsDigest(pp.Record.Cq))] = resolvedCQ{refs: pp.Record.Cq, reports: cq} // served to replicas that lack some
	prepare := n.signVote(KindEpochPrepare, pp)
	addVote(slot.prepares, prepare)
	a.mu.Unlock()
	done = true

	op := recordOp(pp.Record, cq)
	nodeLog.Printf("[node %d] EPOCH: proposing e=%d in view %d — proposer %d cp %d, %d reports, %d penalties",
		n.id, pp.Epoch, view, op.p, op.cp, len(op.cq), len(next.penalties))
	n.telPrePrepare(pp)
	n.multicastEpoch(func(ctx context.Context, pc pb.PBFTNodeClient) error {
		_, err := pc.EpochPrePrepare(ctx, pp)
		return err
	})
	n.multicastVote(prepare)
	n.advanceEpoch(pp.Epoch)
}

// ── Replica ──────────────────────────────────────────────────────────────────

// EpochPrePrepare receives the leader's proposal. It always acks: a refused
// proposal is logged, and the sender has nothing to retry.
func (n *Node) EpochPrePrepare(_ context.Context, pp *pb.PrePrepare) (*pb.EpochAck, error) {
	if err := n.onPrePrepare(pp); err != nil {
		nodeLog.Printf("[node %d] EPOCH: E-PRE-PREPARE e=%d refused: %v", n.id, pp.GetEpoch(), err)
		n.logEpochReject(KindPrePrepare, pp.GetLeaderId(), pp.GetView(), pp.GetEpoch(), err)
	}
	return &pb.EpochAck{}, nil
}

// EpochPrepare receives a replica's E-PREPARE.
func (n *Node) EpochPrepare(_ context.Context, v *pb.EpochVote) (*pb.EpochAck, error) {
	if err := n.onVote(v, KindEpochPrepare); err != nil {
		nodeLog.Printf("[node %d] EPOCH: E-PREPARE from node %d refused: %v", n.id, v.GetNodeId(), err)
		n.logEpochReject(KindEpochPrepare, v.GetNodeId(), v.GetView(), v.GetEpoch(), err)
	}
	return &pb.EpochAck{}, nil
}

// EpochCommit receives a replica's E-COMMIT.
func (n *Node) EpochCommit(_ context.Context, v *pb.EpochVote) (*pb.EpochAck, error) {
	if err := n.onVote(v, KindEpochCommit); err != nil {
		nodeLog.Printf("[node %d] EPOCH: E-COMMIT from node %d refused: %v", n.id, v.GetNodeId(), err)
		n.logEpochReject(KindEpochCommit, v.GetNodeId(), v.GetView(), v.GetEpoch(), err)
	}
	return &pb.EpochAck{}, nil
}

// verifyPrePrepare checks an E-PRE-PREPARE on its own: its msg_type, that it
// is signed by the leader of its view, and that its record is the one d_e
// names.
func (n *Node) verifyPrePrepare(pp *pb.PrePrepare) error {
	_, _, _, err := n.verifyPrePrepareCQ(pp)
	return err
}

// verifyPrePrepareCQ is verifyPrePrepare, also returning the record in
// reference form (hdr), the reports it carried if any (attached, from a test
// or an older sender), and D(CQ), hashed once.
func (n *Node) verifyPrePrepareCQ(pp *pb.PrePrepare) (hdr *pb.EpochRecord, attached []*pb.CheckpointReport, dcq []byte, err error) {
	if pp == nil {
		return nil, nil, nil, fmt.Errorf("no E-PRE-PREPARE")
	}
	if _, err := protocolOf(pp.MsgType, KindPrePrepare); err != nil {
		return nil, nil, nil, err
	}
	if leader := n.leaderOf(pp.View); pp.LeaderId != leader {
		return nil, nil, nil, fmt.Errorf("sent by node %d, the leader of view %d is node %d", pp.LeaderId, pp.View, leader)
	}
	pub, err := n.pubKeyFor(pp.LeaderId)
	if err != nil {
		return nil, nil, nil, err
	}
	if !n.verify(pub, prePreparePayload(pp), pp.Signature) {
		return nil, nil, nil, fmt.Errorf("invalid leader signature")
	}
	if pp.Record == nil || pp.Record.Epoch != pp.Epoch {
		return nil, nil, nil, fmt.Errorf("the record does not match d_e")
	}
	hdr, attached, err = splitRecord(pp.Record)
	if err != nil {
		return nil, nil, nil, err
	}
	dcq = refsDigest(hdr.Cq) // an empty or short CQ is refused by checkRecordShape, after the view and epoch gates
	if !bytes.Equal(recordDigestWith(hdr, dcq), pp.Digest) {
		return nil, nil, nil, fmt.Errorf("the record does not match d_e")
	}
	return hdr, attached, dcq, nil
}

// onPrePrepare checks an E-PRE-PREPARE and, if it is for the next epoch in
// this node's view and its record passes conditions (i)–(vii), accepts it and
// multicasts this node's E-PREPARE. One for a later epoch is kept until this
// node is stable up to the epoch before it — and tells this node it is behind,
// so it catches up. While a view change is in progress nothing is accepted
// (VC4).
func (n *Node) onPrePrepare(pp *pb.PrePrepare) error {
	hdr, attached, dcq, err := n.verifyPrePrepareCQ(pp)
	if err != nil {
		return err
	}
	a := &n.epoch
	a.mu.Lock()
	view, changing, target := a.view, a.changing, a.vcTarget
	a.mu.Unlock()
	if changing {
		return fmt.Errorf("a view change to view %d is in progress", target)
	}
	if pp.View != view {
		return fmt.Errorf("view %d, this node is in view %d", pp.View, view)
	}

	a.mu.Lock()
	stable := a.stable
	switch {
	case pp.Epoch <= stable:
		a.mu.Unlock()
		return nil // already stable here
	case pp.Epoch > stable+epochMaxAhead:
		a.mu.Unlock()
		n.catchUpLater(pp.Epoch - 1)
		return fmt.Errorf("epoch %d is too far ahead of stable %d", pp.Epoch, stable)
	}
	slot := a.slotLocked(pp.Epoch)
	if slot.pp != nil && slot.pp.View == pp.View {
		same := bytes.Equal(slot.pp.Digest, pp.Digest)
		a.mu.Unlock()
		if same {
			return nil // a re-delivery
		}
		return fmt.Errorf("a different E-PRE-PREPARE for e=%d was already accepted in view %d", pp.Epoch, pp.View)
	}
	if pp.Epoch > stable+1 {
		slot.early = append(slot.early, pp)
		a.mu.Unlock()
		n.catchUpLater(pp.Epoch - 1) // the leader is stable at pp.Epoch−1
		return nil
	}
	prevDigest := a.stableDigest
	n.esMu.RLock()
	prev := n.es.clone()
	n.esMu.RUnlock()
	a.mu.Unlock()

	if err := n.checkRecordShape(prev, hdr); err != nil { // on the refs alone: nothing looked at or fetched yet
		return err
	}
	cq, missing := n.resolveCQ(pp.Epoch, hdr, attached) // from the reports this node holds
	if len(missing) > 0 {
		nodeLog.Printf("[node %d] EPOCH: E-PRE-PREPARE e=%d: fetching %d of its %d reports", n.id, pp.Epoch, len(missing), len(hdr.Cq))
		n.fillLater(pp, hdr, missing) // processed again once they are in
		return nil
	}
	if n.digestReports() { // the disputed evidence refs against the rows, before anything is fetched
		if err := n.checkDisputedShape(recordOp(hdr, cq)); err != nil {
			return err
		}
	}
	ev, evMissing, err := n.resolveDisputed(hdr, pp.Record.GetEvidence()) // optimistic reports: the disputed evidence, inline or held
	if err != nil {
		return err
	}
	if len(evMissing) > 0 {
		nodeLog.Printf("[node %d] EPOCH: E-PRE-PREPARE e=%d: fetching %d disputed evidence item(s)", n.id, pp.Epoch, len(evMissing))
		n.fillEvidenceLater(pp, hdr, evMissing) // processed again once they are in
		return nil
	}
	op := recordOp(hdr, cq)
	t, pre := n.cachedTotals(op.p, op.cp, dcq) // the leader's D(CQ) against the reports this node holds
	n.telCQDigest(pp.Epoch, t != nil, pre)
	next, err := n.validateRecord(hdr, cq, ev, prev, n.rep.clone(), prevDigest, t) // conditions (i)–(vii), without the lock
	if err != nil {
		return err
	}
	pp = prePrepareWithRecord(pp, hdr) // kept and passed on (PC) by reference

	a.mu.Lock()
	if a.stable != stable || a.view != pp.View || a.changing || (slot.pp != nil && slot.pp.View == pp.View) {
		a.mu.Unlock()
		return nil // moved on, or accepted concurrently
	}
	slot.pp, slot.next, slot.cq, slot.sentCommit = pp, next, cq, false
	prepare := n.signVote(KindEpochPrepare, pp)
	addVote(slot.prepares, prepare)
	a.mu.Unlock()

	nodeLog.Printf("[node %d] EPOCH: accepted E-PRE-PREPARE e=%d in view %d (proposer %d cp %d)",
		n.id, pp.Epoch, pp.View, hdr.ProposerId, hdr.Cp)
	n.telPrePrepare(pp)
	n.multicastVote(prepare)
	if pp.LeaderId != n.id {
		n.startEpochTimer() // T1: an accepted proposal that never becomes stable is a stalled leader
	}
	n.advanceEpoch(pp.Epoch)
	return nil
}

// validateRecord checks ER_e, whose CQ filled in is cq, against this node's
// stable state prev (its reputation series rep, its latest stable digest
// prevDigest) — conditions (i)–(vii) — and returns what it yields. t, if not nil, is this node's own
// evaluation of ER_e's CQ (cachedTotals): its reports' signatures and its
// evaluation are then taken from it, never from the leader. ev is the
// disputed evidence its refs name, filled in (optimistic reports; resolveDisputed).
func (n *Node) validateRecord(er *pb.EpochRecord, cq []*pb.CheckpointReport, ev map[int64]*pb.InstanceEvidence, prev epochState, rep *reputationTable, prevDigest []byte, t *intervalTotals) (*pendingEpoch, error) {
	if _, err := protocolOf(er.MsgType, KindEpoch); err != nil {
		return nil, err
	}
	if er.Epoch != prev.epoch+1 { // (i)
		return nil, fmt.Errorf("epoch %d is not the one after stable %d", er.Epoch, prev.epoch)
	}
	if !bytes.Equal(er.PrevDigest, prevDigest) { // (ii)
		return nil, fmt.Errorf("d_{e−1} does not match this node's latest stable record")
	}
	var next *pendingEpoch
	var err error
	op := recordOp(er, cq)
	op.evidence = ev
	if t != nil {
		next, err = n.nextEpochFrom(prev, rep, op, t) // (iii), (iv), (vi) on reports this node verified on receipt
	} else {
		next, err = n.nextEpoch(prev, rep, op) // (iii), (iv), (vi); the penalties come from CQ, never from the leader
	}
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(gsBytes(next.es.wire().Gs), gsBytes(er.Gs)) { // (vii)
		return nil, fmt.Errorf("the proposed GS_e is not what the certified evidence gives")
	}
	if !bytes.Equal(totalsBytes(next.totals), totalsBytes(er.Totals)) { // (vii): the totals behind GS_e too
		return nil, fmt.Errorf("the record's totals are not what the certified evidence gives")
	}
	return next, nil
}

// onVote checks and stores an E-PREPARE or E-COMMIT (kind), then advances.
// A vote for a view up to viewMaxAhead past this node's is buffered; an
// E-PREPARE of an older view can no longer matter and is dropped, but an
// E-COMMIT of any view is kept — 2f+1 of them are an epoch certificate, which
// a node adopts even mid view change (S1, VC4's exception).
func (n *Node) onVote(v *pb.EpochVote, kind string) error {
	if v.MsgType != MsgType(kind, checkpointProtocol) {
		return fmt.Errorf("msg_type %q, expected %q", v.MsgType, MsgType(kind, checkpointProtocol))
	}
	if !n.isClusterNode(v.NodeId) {
		return fmt.Errorf("node %d is not a cluster node", v.NodeId)
	}
	pub, err := n.pubKeyFor(v.NodeId)
	if err != nil {
		return err
	}
	if !n.verify(pub, votePayload(v), v.Signature) {
		return fmt.Errorf("invalid signature")
	}
	a := &n.epoch
	a.mu.Lock()
	if kind == KindEpochCommit && v.Epoch > a.stable+1 {
		// An E-COMMIT for a later epoch: some node is past this one's next
		// epoch, so this node may be behind — catch up unless it gets there
		// by itself.
		n.catchUpLater(v.Epoch)
	}
	if v.Epoch <= a.stable || v.Epoch > a.stable+epochMaxAhead || v.View > a.view+viewMaxAhead ||
		(kind == KindEpochPrepare && v.View < a.view) {
		a.mu.Unlock()
		return nil // already stable, too far ahead, or a stale E-PREPARE: nothing to do with it
	}
	slot := a.slotLocked(v.Epoch)
	if kind == KindEpochPrepare {
		addVote(slot.prepares, v)
	} else {
		addVote(slot.commits, v)
	}
	a.mu.Unlock()
	n.advanceEpoch(v.Epoch)
	return nil
}

// advanceEpoch moves epoch e's agreement forward as far as the votes held
// allow: stable as soon as 2f+1 matching E-COMMITs of one view are held for a
// record this node has (S1) — fetching the record if it lacks it (F1); else,
// in its current view and outside a view change (VC4), prepared (2f+1
// matching E-PREPAREs: the PC, then this node's E-COMMIT).
func (n *Node) advanceEpoch(e uint64) {
	a := &n.epoch
	q := n.cfg.Consensus.Quorum
	for {
		a.mu.Lock()
		slot := a.slots[e]
		if slot == nil || e != a.stable+1 {
			a.mu.Unlock()
			return
		}
		if commits := quorumOfVotes(slot.commits, q, nil); commits != nil {
			d := commits[0].Digest
			if slot.pp != nil && slot.next != nil && bytes.Equal(slot.pp.Digest, d) {
				op, early := n.stabilizeLocked(e, slot.pp.Record, d, slot.next, slot.cq, commits)
				a.mu.Unlock()
				n.afterStable(op, early)
				return
			}
			n.fetchRecordLocked(slot, e, d, commits) // certified elsewhere; this node lacks the record (F1)
			a.mu.Unlock()
			return
		}
		if slot.pp == nil {
			view := a.view
			if prepares := quorumOfVotes(slot.prepares, q, func(v *pb.EpochVote) bool { return v.View == view }); prepares != nil {
				n.fetchRecordLocked(slot, e, prepares[0].Digest, prepares) // prepared elsewhere; this node lacks the proposal (F1)
			}
			a.mu.Unlock()
			return
		}
		if a.changing || slot.pp.View != a.view {
			a.mu.Unlock()
			return // VC4: no vote in a view this node has left
		}
		key := voteKey(slot.pp.View, slot.pp.Digest)
		if len(slot.prepares[key]) >= q {
			if slot.prepared == nil || slot.prepared.PrePrepare.View < slot.pp.View {
				slot.prepared = &pb.PreparedCertificate{PrePrepare: slot.pp, Prepares: sortedVotes(slot.prepares[key])}
				n.telPrepared(e)
			}
			if !slot.sentCommit {
				slot.sentCommit = true
				commit := n.signVote(KindEpochCommit, slot.pp)
				addVote(slot.commits, commit)
				a.mu.Unlock()
				n.multicastVote(commit)
				continue
			}
		}
		a.mu.Unlock()
		return
	}
}

// stabilizeLocked marks epoch e stable with record rec (digest d), what it
// yields (next) and its certificate's E-COMMITs: this node adopts ES_e and
// the reputation series behind it, keeps EC_e = (ER_e, commits), and hands
// back the certified operation and any E-PRE-PREPAREs held for e+1. rec is
// in reference form and cq is its CQ filled in; the certificate keeps rec,
// and cq is kept apart (a.cqs), for catch-up and peers filling a CQ in.
// n.epoch.mu must be held.
func (n *Node) stabilizeLocked(e uint64, rec *pb.EpochRecord, d []byte, next *pendingEpoch, cq []*pb.CheckpointReport, commits []*pb.EpochVote) (*checkpointOp, []*pb.PrePrepare) {
	a := &n.epoch

	n.esMu.Lock()
	n.es = next.es
	n.esMu.Unlock()
	n.rep.replaceWith(next.rep)

	a.stable = e
	a.stableDigest = d
	a.certs[e] = &pb.EpochCertificate{Record: rec, Commits: commits}
	a.cqs[e] = cq
	n.pruneEpochStoresLocked(e)
	a.penalties = append(a.penalties, next.penalties...) // derived from CQ by this node itself
	a.proposing = false
	a.k = 0
	delete(a.slots, e)
	var early []*pb.PrePrepare // E-PRE-PREPAREs for e+1 received before now
	if s := a.slots[e+1]; s != nil {
		early, s.early = s.early, nil
	}

	op := recordOp(rec, cq)
	op.instances = next.instances // what absorbCertified folds into the history
	op.epoch = e
	n.telStable(e, commits[0].View, op.p, op.cp, rec.GetTotals())
	nodeLog.Printf("[node %d] EPOCH: e=%d stable (view %d) — proposer %d certified through %d, %d penalties",
		n.id, e, commits[0].View, op.p, op.cp, len(next.penalties))
	for _, x := range next.penalties {
		nodeLog.Printf("[node %d] EPOCH: e=%d penalty %s on node %d (instance %d/%d): %s",
			n.id, e, x.Track, x.Offender, x.ProposerId, x.SeqNum, x.Reason)
	}
	return op, early
}

// afterStable does what a new stable epoch unlocks, outside the lock: take in
// the certified evidence, drop obsolete reports, process an E-PRE-PREPARE that
// arrived early, and — on the leader — propose the next epoch.
func (n *Node) afterStable(op *checkpointOp, early []*pb.PrePrepare) {
	e, absorb := n.stableE(), time.Now()
	n.absorbCertified(op)
	n.telAbsorb(e, time.Since(absorb))
	n.forgetOutOfMemory()
	n.shrinkCertified(e)
	n.epoch.mu.Lock()
	cert := n.epoch.certs[op.epoch]
	n.epoch.mu.Unlock()
	go n.telCertBytes(op.epoch, cert) // sized off the protocol's path
	n.esMu.RLock()
	stable := n.es.clone()
	n.esMu.RUnlock()
	n.pruneReports(stable)
	n.resetEpochTimer()
	for _, pp := range early {
		if err := n.onPrePrepare(pp); err != nil {
			nodeLog.Printf("[node %d] EPOCH: held E-PRE-PREPARE e=%d refused: %v", n.id, pp.Epoch, err)
		}
	}
	go n.maybePropose()
}

// ── Epoch progress timer ─────────────────────────────────────────────────────

// epochWaitFallback is t_wait when the config sets none (a config built in
// code, not loaded): the loader's default, epoch_wait_ms = 2000.
const epochWaitFallback = 2 * time.Second

// epochTimeoutLocked is the epoch progress (and new-view) timeout,
// t_wait·2^k + t_gc (EpochTimeout): it doubles with each view change since
// the last stable epoch (T3). n.epoch.mu must be held.
func (n *Node) epochTimeoutLocked() time.Duration {
	k := n.epoch.k
	if k > maxTimeoutDoublings {
		k = maxTimeoutDoublings
	}
	wait := n.cfg.Consensus.EpochWait()
	if wait <= 0 {
		wait = epochWaitFallback
	}
	return n.cfg.Consensus.EpochTimeout(wait << k) // t_wait·2^k + t_gc (+ t_proof with digest reports)
}

// startEpochTimer starts the epoch progress timer unless it is already
// running. Called on a non-leader when it receives the 2f+1st report for some
// proposer's next interval, or accepts an E-PRE-PREPARE (T1).
func (n *Node) startEpochTimer() {
	a := &n.epoch
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.progressTimer != nil || a.changing {
		return
	}
	d := n.epochTimeoutLocked()
	a.progressDeadline = time.Now().Add(d)
	a.progressTimer = time.AfterFunc(d, n.onEpochTimeout)
}

// openProposal reports whether this node has accepted an E-PRE-PREPARE for
// the next epoch that is not stable yet.
func (n *Node) openProposal() bool {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	s := n.epoch.slots[n.epoch.stable+1]
	return s != nil && s.pp != nil
}

// resetEpochTimer is what a stable epoch (or a new view) does to the timer:
// that is progress, so it stops, and starts afresh if work is still pending
// (T2) — the timer measures time without a stable epoch while work waits,
// not the age of one operation, so operations served one per epoch don't
// trip it.
func (n *Node) resetEpochTimer() {
	a := &n.epoch
	a.mu.Lock()
	if a.progressTimer != nil {
		a.progressTimer.Stop()
		a.progressTimer = nil
	}
	a.mu.Unlock()
	if n.epochLeader() != n.id && (n.pendingOperation() || n.openProposal()) {
		n.startEpochTimer()
	}
}

// onEpochTimeout runs when the epoch progress timer expires: no epoch became
// stable for t_wait·2^k + t_gc while work was pending, so the replica asks
// for the next view.
func (n *Node) onEpochTimeout() {
	a := &n.epoch
	a.mu.Lock()
	a.progressTimer = nil
	target, d := a.view+1, n.epochTimeoutLocked()
	a.mu.Unlock()
	select {
	case <-n.stop:
		return
	default:
	}
	if !n.pendingOperation() && !n.openProposal() {
		return
	}
	n.startViewChange(target, fmt.Sprintf("no epoch became stable within t_wait·2^k + t_gc = %v", d))
}

// ── Delivery ─────────────────────────────────────────────────────────────────

// multicastEpoch runs send against every peer in the background, retrying a
// peer until it answers or epochSendDeadline passes. Epoch messages go to
// every peer regardless of any Byzantine mode set for the §4 protocols.
func (n *Node) multicastEpoch(send func(ctx context.Context, pc pb.PBFTNodeClient) error) {
	deadline := time.Now().Add(epochSendDeadline())
	for _, pc := range n.peers {
		go func(pc pb.PBFTNodeClient) {
			backoff := 50 * time.Millisecond
			for {
				ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
				err := send(ctx, pc)
				cancel()
				if err == nil || time.Now().Add(backoff).After(deadline) {
					return
				}
				select {
				case <-n.stop:
					return
				case <-time.After(backoff):
				}
				if backoff *= 2; backoff > epochSendTimeout {
					backoff = epochSendTimeout
				}
			}
		}(pc)
	}
}

// multicastVote multicasts this node's E-PREPARE or E-COMMIT.
func (n *Node) multicastVote(v *pb.EpochVote) {
	n.multicastEpoch(func(ctx context.Context, pc pb.PBFTNodeClient) error {
		var err error
		if v.MsgType == MsgType(KindEpochPrepare, checkpointProtocol) {
			_, err = pc.EpochPrepare(ctx, v)
		} else {
			_, err = pc.EpochCommit(ctx, v)
		}
		return err
	})
}

// ── Test accessors ───────────────────────────────────────────────────────────

// StableEpochForTest returns this node's latest stable epoch e.
func (n *Node) StableEpochForTest() uint64 {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	return n.epoch.stable
}

// StableDigestForTest returns d_e of this node's latest stable epoch record.
func (n *Node) StableDigestForTest() []byte {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	return append([]byte(nil), n.epoch.stableDigest...)
}

// EpochCertificateSizeForTest returns how many E-COMMITs the latest stable
// epoch's certificate holds.
func (n *Node) EpochCertificateSizeForTest() int {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	if c := n.epoch.certs[n.epoch.stable]; c != nil {
		return len(c.Commits)
	}
	return 0
}

// ViewChangeRequestsForTest returns how many VIEW-CHANGEs this node has sent.
func (n *Node) ViewChangeRequestsForTest() int {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	return n.epoch.viewChangeRequests
}

// ViewForTest returns this node's current view.
func (n *Node) ViewForTest() uint64 {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	return n.epoch.view
}

// CertifiedPenaltiesForTest returns every penalty certified so far, as
// "<track> node <id> (<p>/<n>): <reason>".
func (n *Node) CertifiedPenaltiesForTest() []string {
	n.epoch.mu.Lock()
	defer n.epoch.mu.Unlock()
	out := make([]string, 0, len(n.epoch.penalties))
	for _, x := range n.epoch.penalties {
		out = append(out, fmt.Sprintf("%s node %d (%d/%d): %s", x.Track, x.Offender, x.ProposerId, x.SeqNum, x.Reason))
	}
	return out
}

// pruneEpochStoresLocked drops, on stable epoch e, the certificates older
// than the last max(T, W) epochs (T = memory.window: the reputation series
// and the epoch_lag lookups need no more), the CQs older than the last W
// (fullWindow), and every slot of an epoch at or below e. n.epoch.mu must be
// held.
func (n *Node) pruneEpochStoresLocked(e uint64) {
	a := &n.epoch
	w := n.fullWindow()
	keepCerts := max(uint64(n.cfg.Memory.Epochs()), w)
	for x := range a.certs {
		if x+keepCerts <= e {
			delete(a.certs, x)
		}
	}
	for x := range a.cqs {
		if x+w <= e {
			delete(a.cqs, x)
		}
	}
	for x := range a.slots {
		if x <= e {
			delete(a.slots, x)
		}
	}
}
