package node

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is paper §5.3: replacing an epoch leader that fails to make
// progress, and bringing a node that fell behind up to the latest stable
// epoch. Condition IDs: T1–T4, VC1–VC5, J1, NC1–NC3, NV1–NV6, A1–A4, F1, S1.
//
// View change. When its epoch progress timer expires (epoch.go), node i sends
// ⟨VIEW-CHANGE, v+1, e, EC, PC, i⟩σi: e is its latest stable epoch, EC = EC_e
// proves it (with ER_e inside, so it is self-contained), and PC is the
// prepared certificate it holds for e+1, if any. From then on it takes no
// part in any view ≤ v (VC4) — it sends no E-PREPARE or E-COMMIT and accepts
// no E-PRE-PREPARE — except that it still adopts a complete EC, which adds no
// vote of its own. That keeps PC the whole truth: a record that may already
// be stable somewhere is in some PC of every 2f+1 VIEW-CHANGEs.
//
// A node seeing VIEW-CHANGEs from f+1 others for views above its own joins
// the smallest (J1). Holding 2f+1 for its target it starts the new-view timer
// (T4); the leader ℓ(v+1) instead builds ⟨NEW-VIEW, v+1, V, O⟩: V the 2f+1
// VIEW-CHANGEs, e_max the highest stable epoch among them, and O — for epoch
// e_max+1 — the record of the highest-view PC in V re-proposed as is (d_e has
// no view in it, so it keeps its digest), else a fresh record, else nothing.
// A node accepts it only if V is valid and O follows those rules (NV1–NV6),
// then enters v+1 and votes on O afresh.

// Catch-up (adopting stable epochs from their certificates) is in catchup.go.

// viewMaxAhead bounds how far past its view a node keeps VIEW-CHANGEs,
// NEW-VIEWs and votes for.
const viewMaxAhead = 4

// ── Signed encodings ─────────────────────────────────────────────────────────

// certDigest is the d_e an EC certifies, or nil for none.
func certDigest(ec *pb.EpochCertificate) []byte {
	if ec == nil || ec.Record == nil {
		return nil
	}
	return recordDigest(ec.Record)
}

// pcRef names a prepared certificate in a signature: MakePayload(Int64(v),
// Int64(e), d), or nil for none.
func pcRef(pc *pb.PreparedCertificate) []byte {
	if pc == nil || pc.PrePrepare == nil {
		return nil
	}
	return proposalRef(pc.PrePrepare)
}

// proposalRef names an E-PRE-PREPARE in a signature: MakePayload(Int64(v),
// Int64(e), d_e), or nil for none.
func proposalRef(pp *pb.PrePrepare) []byte {
	if pp == nil {
		return nil
	}
	return crypto.MakePayload(crypto.Int64Bytes(int64(pp.View)), crypto.Int64Bytes(int64(pp.Epoch)), pp.Digest)
}

// viewChangePayload: MakePayload(msg_type, Int64(v+1), Int64(e), d_e, pcRef, Int32(i)).
// The certificates verify on their own, so the signature binds them by digest.
func viewChangePayload(vc *pb.ViewChange) []byte {
	return crypto.MakePayload([]byte(vc.MsgType), crypto.Int64Bytes(int64(vc.NewView)),
		crypto.Int64Bytes(int64(vc.Epoch)), certDigest(vc.Ec), pcRef(vc.Pc), crypto.Int32Bytes(vc.NodeId))
}

// viewChangeDigest names one signed VIEW-CHANGE: HashFields(payload, σ).
func viewChangeDigest(vc *pb.ViewChange) []byte {
	return crypto.HashFields(viewChangePayload(vc), vc.Signature)
}

// newViewPayload: MakePayload(msg_type, Int64(v+1), HashFields(viewChangeDigest
// of each VC, in order), proposalRef(O), Int32(ℓ)).
func newViewPayload(nv *pb.NewView) []byte {
	digests := make([][]byte, 0, len(nv.ViewChanges))
	for _, vc := range nv.ViewChanges {
		digests = append(digests, viewChangeDigest(vc))
	}
	return crypto.MakePayload([]byte(nv.MsgType), crypto.Int64Bytes(int64(nv.View)),
		crypto.HashFields(digests...), proposalRef(nv.Proposal), crypto.Int32Bytes(nv.LeaderId))
}

// ── Verifying certificates ───────────────────────────────────────────────────

// verifyVotes checks that votes are at least 2f+1 validly signed votes of
// kind from distinct cluster nodes, all for the same view, epoch e and
// digest d, and returns that view.
func (n *Node) verifyVotes(votes []*pb.EpochVote, kind string, e uint64, d []byte) (uint64, error) {
	if len(votes) == 0 {
		return 0, fmt.Errorf("no %s votes", kind)
	}
	view := votes[0].View
	seen := make(map[int32]bool, len(votes))
	for _, v := range votes {
		if v.MsgType != MsgType(kind, checkpointProtocol) {
			return 0, fmt.Errorf("msg_type %q, expected %q", v.MsgType, MsgType(kind, checkpointProtocol))
		}
		if v.View != view || v.Epoch != e || !bytes.Equal(v.Digest, d) {
			return 0, fmt.Errorf("%s from node %d is not for (v=%d, e=%d, d)", kind, v.NodeId, view, e)
		}
		if !n.isClusterNode(v.NodeId) || seen[v.NodeId] {
			return 0, fmt.Errorf("%s from node %d is not from a distinct cluster node", kind, v.NodeId)
		}
		seen[v.NodeId] = true
		pub, err := n.pubKeyFor(v.NodeId)
		if err != nil {
			return 0, err
		}
		if !n.verify(pub, votePayload(v), v.Signature) {
			return 0, fmt.Errorf("invalid %s signature from node %d", kind, v.NodeId)
		}
	}
	if len(seen) < n.cfg.Consensus.Quorum {
		return 0, fmt.Errorf("%d %s votes, need %d", len(seen), kind, n.cfg.Consensus.Quorum)
	}
	return view, nil
}

// verifyCertificate checks an epoch certificate on its own: an epoch record,
// and 2f+1 matching E-COMMITs for its digest (A1, A2).
func (n *Node) verifyCertificate(ec *pb.EpochCertificate) error {
	if ec == nil || ec.Record == nil {
		return fmt.Errorf("no epoch certificate")
	}
	if _, err := protocolOf(ec.Record.MsgType, KindEpoch); err != nil {
		return err
	}
	_, err := n.verifyVotes(ec.Commits, KindEpochCommit, ec.Record.Epoch, recordDigest(ec.Record))
	return err
}

// verifyPrepared checks a prepared certificate on its own: an E-PRE-PREPARE
// signed by the leader of its view, and 2f+1 matching E-PREPAREs of that view.
func (n *Node) verifyPrepared(pc *pb.PreparedCertificate) error {
	if pc == nil {
		return fmt.Errorf("no prepared certificate")
	}
	pp := pc.PrePrepare
	if err := n.verifyPrePrepare(pp); err != nil {
		return fmt.Errorf("prepared certificate: %w", err)
	}
	view, err := n.verifyVotes(pc.Prepares, KindEpochPrepare, pp.Epoch, pp.Digest)
	if err != nil {
		return fmt.Errorf("prepared certificate: %w", err)
	}
	if view != pp.View {
		return fmt.Errorf("prepared certificate: E-PREPAREs of view %d for an E-PRE-PREPARE of view %d", view, pp.View)
	}
	return nil
}

// verifyViewChange checks a VIEW-CHANGE on its own (VC1–VC3): msg_type and
// sender signature; EC certifies its epoch e (none at e = 0); PC, if present,
// is for e+1, of a view below the one asked for, and chains on EC's record.
func (n *Node) verifyViewChange(vc *pb.ViewChange) error {
	if vc == nil {
		return fmt.Errorf("no VIEW-CHANGE")
	}
	if _, err := protocolOf(vc.MsgType, KindViewChange); err != nil {
		return err
	}
	if !n.isClusterNode(vc.NodeId) {
		return fmt.Errorf("node %d is not a cluster node", vc.NodeId)
	}
	pub, err := n.pubKeyFor(vc.NodeId)
	if err != nil {
		return err
	}
	if !n.verify(pub, viewChangePayload(vc), vc.Signature) {
		return fmt.Errorf("invalid VIEW-CHANGE signature from node %d", vc.NodeId)
	}
	if vc.NewView == 0 {
		return fmt.Errorf("VIEW-CHANGE to view 0")
	}
	prevDigest := n.epoch.genesisDigest
	if vc.Epoch == 0 {
		if vc.Ec != nil {
			return fmt.Errorf("VIEW-CHANGE at genesis carries an EC")
		}
	} else {
		if err := n.verifyCertificate(vc.Ec); err != nil {
			return fmt.Errorf("VIEW-CHANGE from node %d: %w", vc.NodeId, err)
		}
		if vc.Ec.Record.Epoch != vc.Epoch {
			return fmt.Errorf("VIEW-CHANGE from node %d: EC for epoch %d, claims %d", vc.NodeId, vc.Ec.Record.Epoch, vc.Epoch)
		}
		prevDigest = certDigest(vc.Ec)
	}
	if vc.Pc != nil {
		if err := n.verifyPrepared(vc.Pc); err != nil {
			return fmt.Errorf("VIEW-CHANGE from node %d: %w", vc.NodeId, err)
		}
		pp := vc.Pc.PrePrepare
		if pp.Epoch != vc.Epoch+1 || pp.View >= vc.NewView || !bytes.Equal(pp.Record.PrevDigest, prevDigest) {
			return fmt.Errorf("VIEW-CHANGE from node %d: PC is not for the epoch after its EC", vc.NodeId)
		}
	}
	return nil
}

// highestPrepared returns the prepared certificate with the highest view
// among vcs for epoch e, or nil.
func highestPrepared(vcs []*pb.ViewChange, e uint64) *pb.PreparedCertificate {
	var best *pb.PreparedCertificate
	for _, vc := range vcs {
		if pc := vc.Pc; pc != nil && pc.PrePrepare.Epoch == e && (best == nil || pc.PrePrepare.View > best.PrePrepare.View) {
			best = pc
		}
	}
	return best
}

// maxEpoch is e_max: the highest stable epoch any of vcs proves.
func maxEpoch(vcs []*pb.ViewChange) uint64 {
	var e uint64
	for _, vc := range vcs {
		if vc.Epoch > e {
			e = vc.Epoch
		}
	}
	return e
}

// ── Requesting a view change ─────────────────────────────────────────────────

// startViewChange asks for view target: unless already asking for it or a
// later one, this node stops taking part in its view (VC4), and multicasts
// ⟨VIEW-CHANGE, target, e, EC_e, PC, i⟩σi.
func (n *Node) startViewChange(target uint64, reason string) {
	a := &n.epoch
	a.mu.Lock()
	if target <= a.view || (a.changing && target <= a.vcTarget) {
		a.mu.Unlock()
		return
	}
	a.changing, a.vcTarget = true, target
	a.k++
	a.viewChangeRequests++
	if a.progressTimer != nil {
		a.progressTimer.Stop()
		a.progressTimer = nil
	}
	if a.viewTimer != nil {
		a.viewTimer.Stop()
		a.viewTimer = nil
	}
	vc := &pb.ViewChange{
		MsgType: MsgType(KindViewChange, checkpointProtocol),
		NewView: target,
		Epoch:   a.stable,
		Ec:      a.certs[a.stable], // nil at genesis
		NodeId:  n.id,
	}
	if s := a.slots[a.stable+1]; s != nil {
		vc.Pc = s.prepared
	}
	vc.Signature = crypto.Sign(n.privKey, viewChangePayload(vc))
	a.storeViewChangeLocked(vc)
	a.vcSentAt = time.Now()
	view := a.view
	a.mu.Unlock()

	nodeLog.Printf("[node %d] EPOCH: VIEW-CHANGE %d → %d at stable e=%d (prepared: %v): %s",
		n.id, view, target, vc.Epoch, vc.Pc != nil, reason)
	n.multicastViewChange(vc)
	n.viewChangeProgress()
}

// multicastViewChange multicasts this node's VIEW-CHANGE.
func (n *Node) multicastViewChange(vc *pb.ViewChange) {
	n.multicastEpoch(func(ctx context.Context, pc pb.PBFTNodeClient) error {
		_, err := pc.EpochViewChange(ctx, vc)
		return err
	})
}

// resendViewChange re-multicasts this node's VIEW-CHANGE once per epoch
// timeout while the view change is pending: a lost VIEW-CHANGE — or a lost
// answer from a node ahead of this one (sendCommitsTo) — is not the end of it.
func (n *Node) resendViewChange() {
	a := &n.epoch
	a.mu.Lock()
	vc := a.vcs[a.vcTarget][n.id]
	due := a.changing && vc != nil && time.Since(a.vcSentAt) >= n.epochTimeoutLocked()
	if due {
		a.vcSentAt = time.Now()
	}
	a.mu.Unlock()
	if due {
		n.multicastViewChange(vc)
	}
}

// storeViewChangeLocked keeps vc, the first from its sender for its view.
// n.epoch.mu must be held.
func (a *epochAgreement) storeViewChangeLocked(vc *pb.ViewChange) {
	byNode := a.vcs[vc.NewView]
	if byNode == nil {
		byNode = make(map[int32]*pb.ViewChange)
		a.vcs[vc.NewView] = byNode
	}
	if _, have := byNode[vc.NodeId]; !have {
		byNode[vc.NodeId] = vc
	}
}

// EpochViewChange receives a node's VIEW-CHANGE. It always acks.
func (n *Node) EpochViewChange(_ context.Context, vc *pb.ViewChange) (*pb.EpochAck, error) {
	if err := n.onViewChange(vc); err != nil {
		nodeLog.Printf("[node %d] EPOCH: VIEW-CHANGE from node %d refused: %v", n.id, vc.GetNodeId(), err)
		n.logEpochReject(KindViewChange, vc.GetNodeId(), vc.GetNewView(), vc.GetEpoch(), err)
	}
	return &pb.EpochAck{}, nil
}

// onViewChange checks and keeps a VIEW-CHANGE (VC1–VC3, VC5), catches up if
// it proves a later stable epoch, then lets the view change progress.
func (n *Node) onViewChange(vc *pb.ViewChange) error {
	if err := n.verifyViewChange(vc); err != nil {
		return err
	}
	a := &n.epoch
	a.mu.Lock()
	var help *pb.EpochCertificate // the sender is behind: show it this node's latest certificate
	if vc.Epoch < a.stable {
		help = a.certs[a.stable]
	}
	a.mu.Unlock()
	if help != nil {
		n.sendCommitsTo(vc.NodeId, help)
	}

	a.mu.Lock()
	if vc.NewView <= a.view {
		a.mu.Unlock()
		return nil // for a view this node is already in or past
	}
	if vc.NewView > a.view+viewMaxAhead {
		a.mu.Unlock()
		return fmt.Errorf("view %d is too far ahead of view %d", vc.NewView, a.view)
	}
	a.storeViewChangeLocked(vc)
	behind := vc.Epoch > a.stable
	a.mu.Unlock()
	if behind {
		go n.catchUpTo(vc.Epoch, []*pb.ViewChange{vc})
	}
	n.viewChangeProgress()
	return nil
}

// sendCommitsTo sends node id the E-COMMITs of certificate ec, once each: a
// node that is behind learns from them that a later epoch is stable, and
// catches up (onVote, F1).
func (n *Node) sendCommitsTo(id int32, ec *pb.EpochCertificate) {
	pc, ok := n.peers[id]
	if !ok {
		return
	}
	go func() {
		for _, c := range ec.Commits {
			ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
			_, err := pc.EpochCommit(ctx, c)
			cancel()
			if err != nil {
				return
			}
		}
	}()
}

// viewChangeProgress does whatever the VIEW-CHANGEs held now allow: join the
// smallest higher view f+1 others ask for (J1); holding 2f+1 for its target,
// start the new-view timer (T4) and — as that view's leader — build the
// NEW-VIEW.
func (n *Node) viewChangeProgress() {
	a := &n.epoch
	f, q := n.cfg.Consensus.MaxFaults, n.cfg.Consensus.Quorum
	a.mu.Lock()
	cur := a.view
	if a.changing {
		cur = a.vcTarget
	}
	asked := make(map[int32]uint64) // node → the smallest view above cur it asked for
	for v, byNode := range a.vcs {
		if v <= cur {
			continue
		}
		for id := range byNode {
			if have, ok := asked[id]; !ok || v < have {
				asked[id] = v
			}
		}
	}
	if len(asked) >= f+1 {
		join := uint64(0)
		for _, v := range asked {
			if join == 0 || v < join {
				join = v
			}
		}
		a.mu.Unlock()
		n.startViewChange(join, fmt.Sprintf("%d nodes asked for views above %d", len(asked), cur))
		return
	}
	if !a.changing {
		a.mu.Unlock()
		return
	}
	held := len(a.vcs[cur])
	if held >= q && a.viewTimer == nil {
		target := cur
		a.viewTimer = time.AfterFunc(n.epochTimeoutLocked(), func() { n.onViewTimeout(target) })
	}
	build := held >= q && n.leaderOf(cur) == n.id && a.builtNewView < cur
	if build {
		a.builtNewView = cur
	}
	a.mu.Unlock()
	if build {
		go n.buildNewView(cur)
	}
}

// onViewTimeout runs when the new-view timer for target expires without a
// valid NEW-VIEW: ask for the view after it (T4).
func (n *Node) onViewTimeout(target uint64) {
	a := &n.epoch
	a.mu.Lock()
	a.viewTimer = nil
	waiting := a.changing && a.vcTarget == target
	a.mu.Unlock()
	select {
	case <-n.stop:
		return
	default:
	}
	if waiting {
		n.startViewChange(target+1, fmt.Sprintf("no NEW-VIEW for view %d", target))
	}
}

// ── The new leader ───────────────────────────────────────────────────────────

// buildNewView, on ℓ(v) holding 2f+1 VIEW-CHANGEs for v, catches up to e_max
// (NC1), picks O (NC2, NC3), installs v and multicasts ⟨NEW-VIEW, v, V, O⟩.
func (n *Node) buildNewView(v uint64) {
	a := &n.epoch
	a.mu.Lock()
	if !a.changing || a.vcTarget != v {
		a.mu.Unlock()
		return
	}
	V := make([]*pb.ViewChange, 0, len(a.vcs[v]))
	for _, id := range sortedIDs(a.vcs[v]) {
		V = append(V, a.vcs[v][id])
	}
	a.mu.Unlock()

	eMax := maxEpoch(V)
	n.catchUpTo(eMax, V) // NC1
	a.mu.Lock()
	if a.stable < eMax || !a.changing || a.vcTarget != v {
		if a.builtNewView == v {
			a.builtNewView = v - 1 // retry later (epochHousekeeping)
		}
		stable := a.stable
		a.mu.Unlock()
		nodeLog.Printf("[node %d] EPOCH: NEW-VIEW %d deferred: stable e=%d, e_max=%d", n.id, v, stable, eMax)
		return
	}
	stable, prevDigest := a.stable, a.stableDigest
	a.mu.Unlock()

	var O *pb.PrePrepare
	best := highestPrepared(V, eMax+1)
	switch {
	case stable > eMax:
		// This node is already past every node in V: e_max+1 is stable
		// here, so there is nothing to re-propose; the next proposal follows
		// once the view is installed.
	case best != nil: // NC2: keep a record that may already be stable somewhere
		O = n.signPrePrepare(v, best.PrePrepare.Record, recordCQDigest(best.PrePrepare.Record))
	default: // NC3: a fresh record, or nothing
		n.esMu.RLock()
		prev := n.es.clone()
		n.esMu.RUnlock()
		O, _, _ = n.buildProposal(v, stable, prevDigest, prev)
	}

	nv := &pb.NewView{
		MsgType:     MsgType(KindNewView, checkpointProtocol),
		View:        v,
		ViewChanges: V,
		Proposal:    O,
		LeaderId:    n.id,
	}
	nv.Signature = crypto.Sign(n.privKey, newViewPayload(nv))

	n.installView(v)
	nodeLog.Printf("[node %d] EPOCH: NEW-VIEW %d — %d VIEW-CHANGEs, e_max=%d, proposal: %s",
		n.id, v, len(V), eMax, describeProposal(O, best != nil))
	n.multicastEpoch(func(ctx context.Context, pc pb.PBFTNodeClient) error {
		_, err := pc.EpochNewView(ctx, nv)
		return err
	})
	if O != nil {
		if err := n.onPrePrepare(O); err != nil {
			nodeLog.Printf("[node %d] EPOCH: own NEW-VIEW proposal refused: %v", n.id, err)
		}
	}
}

// describeProposal is O for the log.
func describeProposal(O *pb.PrePrepare, reproposed bool) string {
	switch {
	case O == nil:
		return "none"
	case reproposed:
		return fmt.Sprintf("re-proposed e=%d", O.Epoch)
	default:
		return fmt.Sprintf("fresh e=%d", O.Epoch)
	}
}

// ── Installing a new view ────────────────────────────────────────────────────

// EpochNewView receives the new leader's NEW-VIEW. It always acks.
func (n *Node) EpochNewView(_ context.Context, nv *pb.NewView) (*pb.EpochAck, error) {
	if err := n.onNewView(nv); err != nil {
		nodeLog.Printf("[node %d] EPOCH: NEW-VIEW %d refused: %v", n.id, nv.GetView(), err)
		n.logEpochReject(KindNewView, nv.GetLeaderId(), nv.GetView(), 0, err)
	}
	return &pb.EpochAck{}, nil
}

// onNewView checks a NEW-VIEW (NV1–NV5), catches up to its e_max, installs
// the view and votes on O afresh (NV6). One this node can't yet catch up for
// is kept and retried (epochHousekeeping).
func (n *Node) onNewView(nv *pb.NewView) error {
	if _, err := protocolOf(nv.MsgType, KindNewView); err != nil {
		return err
	}
	if leader := n.leaderOf(nv.View); nv.LeaderId != leader { // NV1
		return fmt.Errorf("sent by node %d, the leader of view %d is node %d", nv.LeaderId, nv.View, leader)
	}
	pub, err := n.pubKeyFor(nv.LeaderId)
	if err != nil {
		return err
	}
	if !n.verify(pub, newViewPayload(nv), nv.Signature) {
		return fmt.Errorf("invalid NEW-VIEW signature")
	}
	a := &n.epoch
	a.mu.Lock()
	switch {
	case nv.View <= a.view:
		a.mu.Unlock()
		return nil // already in it, or past it
	case nv.View > a.view+viewMaxAhead:
		a.mu.Unlock()
		return fmt.Errorf("view %d is too far ahead of view %d", nv.View, a.view)
	case a.changing && nv.View < a.vcTarget:
		a.mu.Unlock()
		return fmt.Errorf("this node already asked for view %d", a.vcTarget)
	}
	a.mu.Unlock()

	seen := make(map[int32]bool, len(nv.ViewChanges)) // NV2
	for _, vc := range nv.ViewChanges {
		if vc.GetNewView() != nv.View || seen[vc.GetNodeId()] {
			return fmt.Errorf("V holds a VIEW-CHANGE for another view, or two from node %d", vc.GetNodeId())
		}
		if err := n.verifyViewChange(vc); err != nil {
			return fmt.Errorf("V: %w", err)
		}
		seen[vc.NodeId] = true
	}
	if len(seen) < n.cfg.Consensus.Quorum {
		return fmt.Errorf("V holds %d VIEW-CHANGEs, need %d", len(seen), n.cfg.Consensus.Quorum)
	}
	O := nv.Proposal
	if O != nil {
		if err := n.verifyPrePrepare(O); err != nil {
			return fmt.Errorf("O: %w", err)
		}
		if O.View != nv.View {
			return fmt.Errorf("O is of view %d, not %d", O.View, nv.View)
		}
	}

	eMax := maxEpoch(nv.ViewChanges)
	n.catchUpTo(eMax, nv.ViewChanges) // NV3
	a.mu.Lock()
	stable := a.stable
	if stable < eMax {
		a.pendingNewView = nv
		a.mu.Unlock()
		return fmt.Errorf("stable e=%d is behind e_max=%d; catching up", stable, eMax)
	}
	var ownNext []byte // this node's d_{e_max+1}, if stable there
	if c := a.certs[eMax+1]; c != nil {
		ownNext = certDigest(c)
	}
	a.mu.Unlock()

	if best := highestPrepared(nv.ViewChanges, eMax+1); best != nil { // NV4
		want := best.PrePrepare.Digest
		if ownNext != nil {
			want = ownNext
		}
		if O == nil || O.Epoch != eMax+1 || !bytes.Equal(O.Digest, want) {
			return fmt.Errorf("V holds a prepared record for e=%d, but O does not re-propose it", eMax+1)
		}
	} else if O != nil && O.Epoch != eMax+1 { // NV5 (the record itself is checked by onPrePrepare)
		return fmt.Errorf("O is for e=%d, not e_max+1=%d", O.Epoch, eMax+1)
	}

	n.installView(nv.View) // NV6
	nodeLog.Printf("[node %d] EPOCH: installed view %d from node %d's NEW-VIEW (e_max=%d)", n.id, nv.View, nv.LeaderId, eMax)
	if O != nil {
		if err := n.onPrePrepare(O); err != nil {
			return fmt.Errorf("O refused: %w", err)
		}
	}
	return nil
}

// installView enters view v: the view change is over, the E-PRE-PREPAREs and
// E-PREPAREs of older views are dropped (prepared certificates and E-COMMITs
// are kept), and the timers start afresh.
func (n *Node) installView(v uint64) {
	a := &n.epoch
	a.mu.Lock()
	if v <= a.view {
		a.mu.Unlock()
		return
	}
	a.view, a.vcTarget, a.changing = v, v, false
	a.proposing = false
	if a.viewTimer != nil {
		a.viewTimer.Stop()
		a.viewTimer = nil
	}
	if a.pendingNewView != nil && a.pendingNewView.View <= v {
		a.pendingNewView = nil
	}
	for _, s := range a.slots {
		s.pp, s.next, s.cq, s.sentCommit, s.early, s.fetching = nil, nil, nil, false, nil, false // cqs and extra are kept, like prepared
		for k, byNode := range s.prepares {
			for _, vote := range byNode {
				if vote.View < v {
					delete(s.prepares, k)
				}
				break
			}
		}
	}
	for vv := range a.vcs {
		if vv <= v {
			delete(a.vcs, vv)
		}
	}
	a.mu.Unlock()
	n.resetEpochTimer()
	go n.maybePropose()
}

// epochHousekeeping retries, on each checkpoint tick, what a lost message or
// a peer that wasn't ready yet left undone: a NEW-VIEW held back for a
// catch-up, a view change's progress (J1, T4, building the NEW-VIEW), this
// node's own VIEW-CHANGE, and a record fetch (F1).
func (n *Node) epochHousekeeping() {
	a := &n.epoch
	a.mu.Lock()
	nv := a.pendingNewView
	a.pendingNewView = nil
	changing, next, held := a.changing, a.stable+1, len(a.vcs)
	a.mu.Unlock()
	if nv != nil {
		if err := n.onNewView(nv); err != nil {
			nodeLog.Printf("[node %d] EPOCH: held NEW-VIEW %d: %v", n.id, nv.View, err)
		}
	}
	if changing || held > 0 {
		n.viewChangeProgress()
	}
	if changing {
		n.resendViewChange()
	}
	n.advanceEpoch(next)
}
