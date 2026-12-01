package node

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is the catch-up half of paper §5.3 (condition IDs A1–A4, F1): a node behind e_max — or told it is
// behind by an E-PRE-PREPARE, VIEW-CHANGE or EC — adopts the missing epochs
// one by one from their certificates (A1–A4): 2f+1 valid E-COMMITs for
// D(ER_e), ER_e naming its own d_{e−1}, and the replay of GS_{e−1} → GS_e
// from ER_e's CQ giving its GS_e. A node holding 2f+1 matching votes for a
// digest it has no record for fetches the record from the voters (F1).

// catchUpDelay is how long a node told it may be behind waits before
// fetching: usually the epoch is just about to become stable here too.
const catchUpDelay = 250 * time.Millisecond

// ── Catch-up and recovery ────────────────────────────────────────────────────

// adoptCertificate makes epoch e stable here from its certificate EC_e
// (A1–A4): the EC verifies and e is the epoch after this node's stable one.
// A node holding ER_e's CQ and its evaluation (cachedTotals) replays it as
// before — instances and penalties included; any other node applies the
// record's totals to its GS_{e−1} and reputation series, trusting the 2f+1
// E-COMMITs (each signer checked them, (vii)), and fetches only the COMMITs
// it lacks (absorbWithoutCQ).
func (n *Node) adoptCertificate(ec *pb.EpochCertificate) error {
	if err := n.verifyCertificate(ec); err != nil {
		return err
	}
	rec, _, err := splitRecord(ec.Record) // by reference
	if err != nil {
		return err
	}
	a := &n.epoch
	a.mu.Lock()
	if rec.Epoch <= a.stable {
		a.mu.Unlock()
		return nil // already stable here
	}
	if rec.Epoch != a.stable+1 {
		a.mu.Unlock()
		return fmt.Errorf("epoch %d is not the one after stable %d", rec.Epoch, a.stable)
	}
	stable, prevDigest := a.stable, a.stableDigest
	n.esMu.RLock()
	prev := n.es.clone()
	n.esMu.RUnlock()
	a.mu.Unlock()

	if err := n.checkRecordShape(prev, rec); err != nil {
		return fmt.Errorf("certified record for e=%d: %w", rec.Epoch, err)
	}
	dcq := refsDigest(rec.Cq)
	var next *pendingEpoch
	var cq []*pb.CheckpointReport
	if t, _ := n.cachedTotals(rec.ProposerId, rec.Cp, dcq); t != nil { // a CQ this node holds and evaluated
		var missing []*pb.ReportRef
		if cq, missing = n.resolveCQ(rec.Epoch, rec, nil); len(missing) == 0 {
			next, err = n.validateRecord(rec, cq, nil, prev, n.rep.clone(), prevDigest, t)
		} else {
			cq = nil
		}
	}
	if next == nil && err == nil {
		next, err = n.adoptFromTotals(rec, prev, n.rep.clone(), prevDigest)
	}
	if err != nil {
		return fmt.Errorf("certified record for e=%d does not follow this node's state: %w", rec.Epoch, err)
	}
	commits := append([]*pb.EpochVote(nil), ec.Commits...)
	sort.Slice(commits, func(i, j int) bool { return commits[i].NodeId < commits[j].NodeId })

	a.mu.Lock()
	if a.stable != stable {
		a.mu.Unlock()
		return nil // moved on concurrently
	}
	op, early := n.stabilizeLocked(rec.Epoch, rec, recordDigestWith(rec, dcq), next, cq, commits)
	a.mu.Unlock()
	nodeLog.Printf("[node %d] EPOCH: adopted e=%d from its certificate (CQ replayed: %v)", n.id, rec.Epoch, cq != nil)
	n.telAdopted(rec.Epoch)
	n.afterStable(op, early)
	return nil
}

// adoptFromTotals is what certified record er yields on this node's stable
// state prev, its series rep and digest prevDigest, from er's totals alone:
// (i), (ii), and the totals applied giving exactly er's GS_e. No penalties,
// no instances (nothing was evaluated here).
func (n *Node) adoptFromTotals(er *pb.EpochRecord, prev epochState, rep *reputationTable, prevDigest []byte) (*pendingEpoch, error) {
	if _, err := protocolOf(er.MsgType, KindEpoch); err != nil {
		return nil, err
	}
	if er.Epoch != prev.epoch+1 { // (i)
		return nil, fmt.Errorf("epoch %d is not the one after stable %d", er.Epoch, prev.epoch)
	}
	if !bytes.Equal(er.PrevDigest, prevDigest) { // (ii)
		return nil, fmt.Errorf("d_{e−1} does not match this node's latest stable record")
	}
	t, err := n.totalsFromWire(er.Totals)
	if err != nil {
		return nil, err
	}
	next := n.applyTotals(prev, rep, &checkpointOp{p: er.ProposerId, cp: er.Cp}, t)
	if !bytes.Equal(gsBytes(next.es.wire().Gs), gsBytes(er.Gs)) {
		return nil, fmt.Errorf("the record's totals do not give its GS_e")
	}
	return next, nil
}

// absorbWithoutCQ is absorbCertified for an epoch adopted from its totals:
// no CQ to fold in, so this node fetches the COMMIT of every instance of the
// interval it holds none for, applies it, settles the rest and moves p's
// certified position.
func (n *Node) absorbWithoutCQ(op *checkpointOp) {
	I := n.interval()
	seqs := make([]int64, 0, I)
	for s := op.cp - I + 1; s <= op.cp; s++ {
		if !n.commitApplied(instanceKey{op.p, s}) {
			seqs = append(seqs, s)
		}
	}
	n.fetchCertifiedCommits(op.p, seqs)
	for s := op.cp - I + 1; s <= op.cp; s++ {
		n.finalizeFetched(instanceKey{op.p, s})
	}
	n.moveCertified(op)
}

// fetchCertifiedCommits asks p, then every other peer, for the applied
// COMMIT (with m, and the answer on verification) of each of p's sequences
// seqs, and applies each one that verifies. Best effort: one pass.
func (n *Node) fetchCertifiedCommits(p int32, seqs []int64) {
	want := make(map[int64]bool, len(seqs))
	for _, s := range seqs {
		want[s] = true
	}
	for _, id := range n.askOrder(p) {
		if len(want) == 0 {
			return
		}
		items := make([]*pb.EvidenceRef, 0, len(want))
		for _, s := range sortedSeqs(want) {
			items = append(items, &pb.EvidenceRef{SeqNum: s, Commit: true})
		}
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		proof, err := n.peers[id].GetEvidence(ctx, &pb.EvidenceRequest{ProposerId: p, Items: items})
		cancel()
		if err != nil {
			continue
		}
		for _, ev := range proof.GetInstances() {
			s := ev.GetSeqNum()
			if ev.GetProposerId() != p || !want[s] || len(ev.GetCommits()) != 1 {
				continue
			}
			key := instanceKey{p, s}
			only := &pb.InstanceEvidence{ProposerId: p, SeqNum: s, ClientRequest: ev.GetClientRequest(), Commits: ev.GetCommits()}
			if n.absorb(key, only) || n.commitApplied(key) {
				n.keepAnswer(key, ev.GetCommittedAnswer())
				delete(want, s)
			}
		}
	}
}

// keepAnswer keeps answer as key's committed answer if its hash is the
// applied COMMIT's d_s (verification: the answer without its ACCEPT).
func (n *Node) keepAnswer(key instanceKey, answer string) {
	if answer == "" {
		return
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil && rec.applied != nil &&
		bytes.Equal(crypto.HashFields([]byte(answer)), rec.applied.SolutionHash) {
		rec.answer = answer
	}
}

// appliedEvidence is key's applied COMMIT with its m and, on verification,
// the committed answer (serveEvidence, for EvidenceRef.commit); nil if no
// COMMIT is applied here.
func (n *Node) appliedEvidence(key instanceKey) *pb.InstanceEvidence {
	n.hist.mu.Lock()
	rec := n.hist.recordLocked(key)
	var c *pb.CommitRequest
	var m *pb.ClientRequest
	if rec != nil {
		c, m = rec.applied, rec.ev.ClientRequest
	}
	n.hist.mu.Unlock()
	if c == nil {
		return nil
	}
	ev := &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq, ClientRequest: m, Commits: []*pb.CommitRequest{c}}
	if protocol, err := protocolOf(c.MsgType, KindCommit); err == nil && protocol == config.ModeVerification {
		ev.CommittedAnswer, _ = n.committedAnswer(key, c, protocol)
	}
	return ev
}

// sortedSeqs returns set's sequence numbers, ascending.
func sortedSeqs(set map[int64]bool) []int64 {
	out := make([]int64, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// catchUpTo adopts every epoch from this node's stable one up to target, in
// order, each from its certificate: one carried by hints if any, else one
// fetched from a peer (GetEpochRecord). It is not bound by epochMaxAhead.
// Catch-ups run one at a time.
func (n *Node) catchUpTo(target uint64, hints []*pb.ViewChange) {
	a := &n.epoch
	a.catchMu.Lock()
	defer a.catchMu.Unlock()
	for {
		a.mu.Lock()
		e := a.stable + 1
		done := a.stable >= target
		a.mu.Unlock()
		if done {
			return
		}
		adopted := false
		for _, vc := range hints {
			if vc.Ec != nil && vc.Ec.Record != nil && vc.Ec.Record.Epoch == e && n.adoptCertificate(vc.Ec) == nil {
				adopted = true
				break
			}
		}
		for _, id := range sortedIDs(n.peers) {
			if adopted {
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
			reply, err := n.peers[id].GetEpochRecord(ctx, &pb.GetEpochRecordRequest{Epoch: e})
			cancel()
			if err == nil && reply.GetCertificate() != nil && n.adoptCertificate(reply.Certificate) == nil {
				adopted = true
			}
		}
		if !adopted && n.skipAhead() { // e is no longer kept anywhere: jump from the peers' last certificates
			continue
		}
		if !adopted {
			nodeLog.Printf("[node %d] EPOCH: catch-up to e=%d stopped at e=%d: no peer supplied its certificate", n.id, target, e)
			return
		}
	}
}

// catchUpLater catches up to target after catchUpDelay, unless this node
// has got there by itself by then. Requests made while one is queued raise
// its target instead of queueing another. Safe to call with n.epoch.mu held.
func (n *Node) catchUpLater(target uint64) {
	a := &n.epoch
	for {
		old := a.catchTarget.Load()
		if target <= old || a.catchTarget.CompareAndSwap(old, target) {
			break
		}
	}
	if !a.catchQueued.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer a.catchQueued.Store(false)
		select {
		case <-n.stop:
			return
		case <-time.After(catchUpDelay):
		}
		n.catchUpTo(a.catchTarget.Load(), nil)
	}()
}

// fetchRecordLocked starts fetching the record with digest d for epoch e from
// the nodes that voted for it (F1), unless a fetch is already running.
// n.epoch.mu must be held.
func (n *Node) fetchRecordLocked(slot *epochSlot, e uint64, d []byte, votes []*pb.EpochVote) {
	if slot.fetching {
		return
	}
	slot.fetching = true
	voters := make([]int32, 0, len(votes))
	for _, v := range votes {
		voters = append(voters, v.NodeId)
	}
	go func() {
		n.fetchRecord(e, d, voters)
		a := &n.epoch
		a.mu.Lock()
		if s := a.slots[e]; s != nil {
			s.fetching = false
		}
		a.mu.Unlock()
	}()
}

// fetchRecord asks voters, then every other peer, for epoch e's record with
// digest d (F1): a certificate is adopted; an E-PRE-PREPARE completes a
// certificate from the E-COMMITs this node already holds, or is processed as
// a proposal of its current view.
func (n *Node) fetchRecord(e uint64, d []byte, voters []int32) {
	order := append([]int32(nil), voters...)
	for _, id := range sortedIDs(n.peers) {
		order = append(order, id)
	}
	asked := make(map[int32]bool)
	for _, id := range order {
		pc, ok := n.peers[id]
		if !ok || asked[id] {
			continue
		}
		asked[id] = true
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		reply, err := pc.GetEpochRecord(ctx, &pb.GetEpochRecordRequest{Epoch: e, Digest: d})
		cancel()
		if err != nil {
			continue
		}
		if c := reply.GetCertificate(); c != nil && bytes.Equal(certDigest(c), d) && n.adoptCertificate(c) == nil {
			return
		}
		if pp := reply.GetPrePrepare(); pp != nil && bytes.Equal(pp.Digest, d) && pp.Record != nil &&
			bytes.Equal(recordDigest(pp.Record), d) {
			if n.adoptHeldCommits(e, pp.Record, d) {
				return
			}
			if n.onPrePrepare(pp) == nil {
				return
			}
		}
	}
	nodeLog.Printf("[node %d] EPOCH: no peer supplied the record of e=%d", n.id, e)
}

// adoptHeldCommits adopts epoch e with record rec (digest d) if this node
// already holds 2f+1 matching E-COMMITs for d: together they are its EC.
func (n *Node) adoptHeldCommits(e uint64, rec *pb.EpochRecord, d []byte) bool {
	a := &n.epoch
	a.mu.Lock()
	var commits []*pb.EpochVote
	if s := a.slots[e]; s != nil {
		commits = quorumOfVotes(s.commits, n.cfg.Consensus.Quorum, func(v *pb.EpochVote) bool { return bytes.Equal(v.Digest, d) })
	}
	a.mu.Unlock()
	if commits == nil {
		return false
	}
	return n.adoptCertificate(&pb.EpochCertificate{Record: rec, Commits: commits}) == nil
}

// GetEpochRecord answers a peer catching up or missing a record: the
// certificate of epoch e if it is stable here (and has the asked digest),
// else the E-PRE-PREPARE held for it.
func (n *Node) GetEpochRecord(_ context.Context, req *pb.GetEpochRecordRequest) (*pb.EpochRecordReply, error) {
	a := &n.epoch
	a.mu.Lock()
	defer a.mu.Unlock()
	if req.GetLatest() { // skip-ahead: the last min(T, stable) certificates, ascending
		return &pb.EpochRecordReply{Chain: n.latestCertsLocked()}, nil
	}
	match := func(d []byte) bool { return len(req.Digest) == 0 || bytes.Equal(d, req.Digest) }
	if c := a.certs[req.Epoch]; c != nil && match(certDigest(c)) {
		if len(c.GetRecord().GetDisputed()) > 0 { // digest reports: the disputed evidence inline, so a node catching up fetches only the CQ's reports
			a.mu.Unlock()
			out := n.withInlineEvidence(c)
			a.mu.Lock()
			return &pb.EpochRecordReply{Certificate: out}, nil
		}
		return &pb.EpochRecordReply{Certificate: c}, nil
	}
	if s := a.slots[req.Epoch]; s != nil {
		if s.pp != nil && match(s.pp.Digest) {
			return &pb.EpochRecordReply{PrePrepare: s.pp}, nil
		}
		if s.prepared != nil && match(s.prepared.PrePrepare.Digest) {
			return &pb.EpochRecordReply{PrePrepare: s.prepared.PrePrepare}, nil
		}
	}
	return &pb.EpochRecordReply{}, nil
}

// withInlineEvidence returns c with its record carrying the disputed messages
// its refs name, inline — those this node holds (history or kept evidence);
// d_e covers the refs only, so the certificate is the same one. c itself, as
// kept, is never changed. Called without n.epoch.mu.
func (n *Node) withInlineEvidence(c *pb.EpochCertificate) *pb.EpochCertificate {
	rec := c.GetRecord()
	p := rec.GetProposerId()
	var inline []*pb.InstanceEvidence
	for _, ref := range rec.GetDisputed() {
		key := instanceKey{p, ref.GetSeqNum()}
		ev := &pb.InstanceEvidence{ProposerId: p, SeqNum: key.seq}
		for _, d := range ref.GetDigests() {
			if m := n.localMessage(key, d); m != nil {
				addMessage(ev, m)
			}
		}
		if dm := ref.GetRequestDigest(); len(dm) > 0 {
			ev.ClientRequest = n.localRequest(key, dm)
		}
		inline = append(inline, ev)
	}
	out := proto.Clone(rec).(*pb.EpochRecord)
	out.Evidence = inline
	return &pb.EpochCertificate{Record: out, Commits: c.GetCommits()}
}

// ── Skip-ahead ───────────────────────────────────────────────────────────────

// latestCertsLocked is this node's last min(T, stable) certificates,
// ascending by epoch (T = memory.window). n.epoch.mu must be held.
func (n *Node) latestCertsLocked() []*pb.EpochCertificate {
	a := &n.epoch
	T := uint64(n.cfg.Memory.Epochs())
	var out []*pb.EpochCertificate
	for e := a.stable - min(T, a.stable) + 1; e <= a.stable && e > 0; e++ {
		c := a.certs[e]
		if c == nil {
			return nil // not a contiguous chain
		}
		out = append(out, c)
	}
	return out
}

// skipAhead asks each peer, in id order, for its last certificates and
// adopts the first chain that takes this node past its stable epoch
// (adoptChain). Reports whether it moved.
func (n *Node) skipAhead() bool {
	before := n.stableE()
	for _, id := range sortedIDs(n.peers) {
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		reply, err := n.peers[id].GetEpochRecord(ctx, &pb.GetEpochRecordRequest{Latest: true})
		cancel()
		if err != nil || len(reply.GetChain()) == 0 {
			continue
		}
		if err := n.adoptChain(reply.Chain); err != nil {
			nodeLog.Printf("[node %d] EPOCH: chain from node %d not adopted: %v", n.id, id, err)
			continue
		}
		if n.stableE() > before {
			return true
		}
	}
	return false
}

// adoptChain makes the last epoch of chain — the last min(T, e) certificates
// up to e, ascending — stable here. Each certificate verifies and names the
// one before it (the first, at e=1, names genesis). If the chain reaches this
// node's next epoch from its own stable digest, its epochs are adopted one
// by one (adoptCertificate). Otherwise the reputation series is rebuilt from
// the chain's totals, PR/SQ recomputed must equal the last record's GS bit
// for bit, and every proposer's cp is taken from it; the COMMITs this node
// lacks in the skipped ranges are fetched before its certified positions move.
func (n *Node) adoptChain(chain []*pb.EpochCertificate) error {
	T := uint64(n.cfg.Memory.Epochs())
	recs := make([]*pb.EpochRecord, len(chain))
	for i, c := range chain {
		if err := n.verifyCertificate(c); err != nil {
			return fmt.Errorf("certificate %d: %w", i, err)
		}
		rec, _, err := splitRecord(c.Record)
		if err != nil {
			return err
		}
		recs[i] = rec
		if i > 0 && (rec.Epoch != recs[i-1].Epoch+1 || !bytes.Equal(rec.PrevDigest, certDigest(chain[i-1]))) {
			return fmt.Errorf("certificate of e=%d does not follow e=%d", rec.Epoch, recs[i-1].Epoch)
		}
	}
	last := recs[len(recs)-1]
	a := &n.epoch
	a.mu.Lock()
	stable, stableDigest, genesis := a.stable, a.stableDigest, a.genesisDigest
	a.mu.Unlock()
	if last.Epoch <= stable {
		return nil // nothing new
	}
	for i, rec := range recs { // reaches this node's next epoch from its own state: the ordinary way
		if rec.Epoch == stable+1 && bytes.Equal(rec.PrevDigest, stableDigest) {
			for _, c := range chain[i:] {
				if err := n.adoptCertificate(c); err != nil {
					return err
				}
			}
			return nil
		}
	}
	want := min(T, last.Epoch)
	if uint64(len(recs)) < want {
		return fmt.Errorf("chain of %d certificates, want the last %d", len(recs), want)
	}
	chain, recs = chain[uint64(len(chain))-want:], recs[uint64(len(recs))-want:]
	if recs[0].Epoch == 1 && !bytes.Equal(recs[0].PrevDigest, genesis) {
		return fmt.Errorf("the certificate of e=1 does not name genesis")
	}

	ids := n.clusterNodeIDs()
	rep := newReputationTable(n.cfg.Reputation, int(T))
	for _, rec := range recs {
		t, err := n.totalsFromWire(rec.Totals)
		if err != nil {
			return fmt.Errorf("e=%d: %w", rec.Epoch, err)
		}
		for _, id := range ids {
			rep.appendPR(id, *t.pr[id])
			for _, f := range applicationFamilies {
				rep.appendSQ(f, id, *t.sq[f][id])
			}
		}
	}
	es := genesisEpochState(ids)
	es.epoch = last.Epoch
	cps := make(map[int32]int64, len(ids))
	for _, gs := range last.Gs {
		nc, ok := es.snapshot[gs.NodeId]
		if !ok {
			return fmt.Errorf("e=%d: GS names node %d, not in the cluster", last.Epoch, gs.NodeId)
		}
		nc.cp = gs.Cp
		nc.pr = rep.prScore(gs.NodeId)
		for _, f := range applicationFamilies {
			nc.sq[f] = rep.sqScore(f, gs.NodeId)
		}
		es.snapshot[gs.NodeId] = nc
		cps[gs.NodeId] = int64(gs.Cp)
	}
	if !bytes.Equal(gsBytes(es.wire().Gs), gsBytes(last.Gs)) {
		return fmt.Errorf("e=%d: the chain's totals do not give its GS_e", last.Epoch)
	}

	a.mu.Lock()
	if a.stable != stable {
		a.mu.Unlock()
		return nil // moved on concurrently
	}
	n.esMu.Lock()
	n.es = es
	n.esMu.Unlock()
	n.rep.replaceWith(rep)
	a.stable, a.stableDigest = last.Epoch, certDigest(chain[len(chain)-1])
	for i, c := range chain {
		a.certs[recs[i].Epoch] = c
	}
	n.pruneEpochStoresLocked(last.Epoch)
	a.proposing, a.k = false, 0
	var early []*pb.PrePrepare // E-PRE-PREPAREs for the next epoch received before now
	if s := a.slots[last.Epoch+1]; s != nil {
		early, s.early = s.early, nil
	}
	a.mu.Unlock()
	nodeLog.Printf("[node %d] EPOCH: skipped ahead from e=%d to e=%d (%d certificates)", n.id, stable, last.Epoch, len(chain))
	n.telAdopted(last.Epoch)

	for _, p := range sortedIDs(cps) { // the skipped ranges: COMMITs held for none, then the certified positions
		n.fetchCertifiedCommits(p, n.uncommittedHeld(p, cps[p]))
		n.finalizeHeld(p, cps[p])
		n.moveCertifiedTo(p, cps[p], last.Epoch)
	}
	n.forgetOutOfMemory()
	n.shrinkCertified(last.Epoch)
	n.esMu.RLock()
	now := n.es.clone()
	n.esMu.RUnlock()
	n.pruneReports(now)
	n.resetEpochTimer()
	for _, pp := range early {
		if err := n.onPrePrepare(pp); err != nil {
			nodeLog.Printf("[node %d] EPOCH: held E-PRE-PREPARE e=%d refused: %v", n.id, pp.Epoch, err)
		}
	}
	go n.maybePropose()
	return nil
}

// uncommittedHeld is p's sequences in (certified, cp] this node holds a
// record of with no applied COMMIT, ascending.
func (n *Node) uncommittedHeld(p int32, cp int64) []int64 {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	ph := n.hist.proposerLocked(p)
	var out []int64
	for s, rec := range ph.recs {
		if s > ph.certified && s <= cp && rec.applied == nil {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// finalizeHeld settles every record of p's in (certified, cp] still without
// a final status (finalizeFetched).
func (n *Node) finalizeHeld(p int32, cp int64) {
	n.hist.mu.Lock()
	ph := n.hist.proposerLocked(p)
	var seqs []int64
	for s := range ph.recs {
		if s > ph.certified && s <= cp {
			seqs = append(seqs, s)
		}
	}
	n.hist.mu.Unlock()
	for _, s := range seqs {
		n.finalizeFetched(instanceKey{p, s})
	}
}
