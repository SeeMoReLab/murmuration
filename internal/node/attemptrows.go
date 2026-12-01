package node

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// Attempt reports (consensus.checkpoint_report: attempt). Like optimistic
// reports (rows.go) a report carries one row per sequence, but each attempt
// the reporter took part in is one digest
//
//	h(n, a) = HashFields(P, A|R, C)
//
// each field the d(msg) of its messages of that kind in attempt a (ACCEPT and
// RANK together), concatenated in ascending order, empty if none — plus its
// status. An attempt a reporter never saw is absent from its row: never
// compared, never a conflict. Rows that have attempt a and disagree on h
// dispute the instance: the leader carries the message set behind every
// (a, h) its rows name inline, and every replica evaluates it with
// evaluateInstance over those sets. Every node backfills, as reports arrive,
// the sets it lacks (backfillFromReport), and sweeps what is left once the
// epoch is stable (completeCertified), so it ends up holding every message
// the quorum's reports would carry in full.
//
// Known gap (common §3.2, partly closed): a reporter whose own messages
// disagree on protocol or d_m, or on e within an attempt, marks self_conflict;
// attempts binding different d_m or protocols that different reporters hold,
// none holding both, are still not penalized.

// setKey names one attempt set: an attempt and its h(n, a).
type setKey struct {
	attempt int32
	h       string
}

// attemptDigestFields is HashFields(P, A|R, C), each field its digests
// concatenated in ascending order.
func attemptDigestFields(p, ar, c [][]byte) []byte {
	join := func(ds [][]byte) []byte {
		sorted := append([][]byte(nil), ds...)
		sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i], sorted[j]) < 0 })
		return bytes.Join(sorted, nil)
	}
	return crypto.HashFields(join(p), join(ar), join(c))
}

// emptyAttemptDigest is the h of an attempt of which the reporter holds no
// message: anyone can back it.
var emptyAttemptDigest = attemptDigestFields(nil, nil, nil)

// attemptDigest is h of msgs, one attempt's messages, dig giving each d(msg).
func attemptDigest(msgs []any, dig func(any) []byte) []byte {
	var p, ar, c [][]byte
	for _, m := range msgs {
		switch _, _, kind, _ := msgSlot(m); kind {
		case KindPrepare:
			p = append(p, dig(m))
		case KindAccept, KindRank:
			ar = append(ar, dig(m))
		case KindCommit:
			c = append(c, dig(m))
		}
	}
	return attemptDigestFields(p, ar, c)
}

// attemptSetDigest is the h a record's attempt set names.
func attemptSetDigest(s *pb.AttemptSet) []byte {
	ar := append(append([][]byte(nil), s.GetAccepts()...), s.GetRanks()...)
	return attemptDigestFields(s.GetPrepares(), ar, s.GetCommits())
}

// attemptMessages returns ev's messages of attempt a, kind by kind.
func attemptMessages(ev *pb.InstanceEvidence, a int32) []any {
	var out []any
	for _, m := range messagesOf(ev) {
		if _, _, _, ma := msgSlot(m); ma == a {
			out = append(out, m)
		}
	}
	return out
}

// messagesByAttempt groups ev's messages by attempt.
func messagesByAttempt(ev *pb.InstanceEvidence) map[int32][]any {
	out := make(map[int32][]any)
	for _, m := range messagesOf(ev) {
		_, _, _, a := msgSlot(m)
		out[a] = append(out[a], m)
	}
	return out
}

// recDigest returns rec's d(msg) of a stored message: the one kept when it was
// stored, else computed. n.hist.mu must be held while it is used.
func recDigest(rec *instanceRecord) func(any) []byte {
	return func(item any) []byte {
		if k, ok := rec.keys[item]; ok {
			return k[:]
		}
		return msgDigest(item)
	}
}

// ── Building and checking a row ──────────────────────────────────────────────

// buildAttemptRow is the attempt row of one record: per attempt its status
// and h, self_conflict, and the scores of the COMMIT applied here. It returns
// whether the row is self_conflict: the report then carries the record.
func (n *Node) buildAttemptRow(s rowSnapshot) (*pb.ReportRow, bool) {
	ev := s.ev
	row := &pb.ReportRow{SeqNum: ev.SeqNum}
	sets := messagesByAttempt(ev)
	statuses := reporterStatuses(ev)
	attempts := make(map[int32]bool, len(sets)+len(statuses))
	for a := range sets {
		attempts[a] = true
	}
	for a := range statuses {
		attempts[a] = true
	}
	for _, a := range sortedAttempts(attempts) {
		row.Attempts = append(row.Attempts, &pb.RowAttempt{Attempt: a, Status: statuses[a], Digest: attemptDigest(sets[a], s.digestOf)})
	}
	setBindings(row, ev)
	row.SelfConflict = candidatesConflict(ev) || ownConflict(s) != ""
	if s.applied != nil {
		row.Scores = n.rowScores(s.applied)
	}
	return row, row.SelfConflict
}

// ownConflict is why the reporter's own messages prove equivocation — two of
// one kind in one attempt, two COMMITs, or messages disagreeing on protocol or
// d_m, or on e within an attempt (proposerConflict, what evaluateInstance
// penalizes) — or "".
func ownConflict(s rowSnapshot) string {
	var msgs []signedMsg
	seen := make(map[string]bool)
	for _, m := range messagesOf(s.ev) {
		d := s.digestOf(m)
		if seen[string(d)] {
			continue
		}
		seen[string(d)] = true
		_, _, kind, a := msgSlot(m)
		sm := signedMsg{kind: kind, digest: d, attempt: a, item: m}
		sm.protocol, sm.dm, sm.epoch = messageBinding(m)
		msgs = append(msgs, sm)
	}
	if len(msgs) == 0 {
		return ""
	}
	return proposerConflict(msgs)
}

// verifyAttemptRows checks an attempt report's rows on their own: one per n
// of the interval, in order, attempts ascending, each with a 32-byte h and no
// slots, at least one final status.
func (n *Node) verifyAttemptRows(r *pb.CheckpointReport) error {
	I := n.interval()
	if len(r.Instances) > 0 {
		return fmt.Errorf("an attempt report carries full records")
	}
	if int64(len(r.Rows)) != I {
		return fmt.Errorf("report covers %d rows, want %d", len(r.Rows), I)
	}
	for i, row := range r.Rows {
		want := r.Cp - I + 1 + int64(i)
		if row.SeqNum != want {
			return fmt.Errorf("row %d holds n=%d, want %d", i, row.SeqNum, want)
		}
		final := false
		for j, ra := range row.Attempts {
			if ra.Attempt < 1 || (j > 0 && ra.Attempt <= row.Attempts[j-1].Attempt) {
				return fmt.Errorf("row of n=%d: attempts not ascending", want)
			}
			if len(ra.Digest) != 32 {
				return fmt.Errorf("row of n=%d: attempt %d has no 32-byte digest", want, ra.Attempt)
			}
			if len(ra.Prepares)+len(ra.Accepts)+len(ra.Ranks)+len(ra.Commits) > 0 {
				return fmt.Errorf("row of n=%d: an attempt report carries slots", want)
			}
			if ra.Status != pb.Status_STATUS_UNSPECIFIED {
				final = true
			}
		}
		if !final {
			return fmt.Errorf("no final status from node %d for seq %d", r.ReporterId, want)
		}
		if err := checkBindings(row); err != nil {
			return err
		}
	}
	return nil
}

// ── Deciding an instance from the rows ───────────────────────────────────────

// attemptSetsNamed is every (attempt, h) the rows name, ascending.
func attemptSetsNamed(rows []reporterRow) []setKey {
	seen := make(map[setKey]bool)
	for _, rr := range rows {
		for _, ra := range rr.row.Attempts {
			seen[setKey{ra.Attempt, string(ra.Digest)}] = true
		}
	}
	out := make([]setKey, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return setKeyLess(out[i], out[j]) })
	return out
}

// setKeyLess orders sets by attempt, then h.
func setKeyLess(a, b setKey) bool {
	if a.attempt != b.attempt {
		return a.attempt < b.attempt
	}
	return a.h < b.h
}

// judgeAttemptRows decides instance (p, seq) from its attempt rows.
// Disputed: rows having an attempt disagree on its h, a row is self_conflict,
// rows name two committed attempts, a row holds a lying ranking COMMIT, or no
// ⟨a*, scores⟩ is carried by f+1 rows. Otherwise rewards come from that score
// set and f+1 WRONG_ANSWER / WRONG_SELECTION on an attempt other than a* is
// an SQ penalty (equal h: the claimants refused the same ACCEPT).
// Deterministic: it depends only on the rows and the config.
func (n *Node) judgeAttemptRows(p int32, seq int64, rows []reporterRow) rowVerdict {
	v := rowVerdict{o: instanceOutcome{prPenalty: make(map[int32]float64), sqPenalty: make(map[int32]float64)}}
	dispute := func(why string) rowVerdict {
		return rowVerdict{disputed: true, reason: why, sets: attemptSetsNamed(rows)}
	}
	f := n.cfg.Consensus.MaxFaults

	digests := make(map[int32]map[string]bool) // attempt → the h rows give it
	committed := make(map[int32]bool)          // attempts rows name committed
	for _, rr := range rows {
		row := rr.row
		if row.SelfConflict {
			return dispute(fmt.Sprintf("node %d holds conflicting messages", rr.reporter))
		}
		if row.Scores != nil {
			committed[attemptOf(row.Scores.Attempt)] = true
		}
		for _, ra := range row.Attempts {
			switch ra.Status {
			case pb.Status_STATUS_INVALID_COMMIT, pb.Status_STATUS_WRONG_AGGREGATION:
				return dispute(fmt.Sprintf("node %d holds a lying ranking COMMIT (%v)", rr.reporter, ra.Status))
			case pb.Status_STATUS_COMMITTED:
				committed[ra.Attempt] = true
			}
			if digests[ra.Attempt] == nil {
				digests[ra.Attempt] = make(map[string]bool)
			}
			digests[ra.Attempt][string(ra.Digest)] = true
		}
	}
	if len(committed) > 1 {
		return dispute("rows name two committed attempts")
	}
	for _, a := range sortedAttempts(digests) {
		if len(digests[a]) > 1 {
			return dispute(fmt.Sprintf("rows hold different messages of attempt %d", a))
		}
	}
	if why := bindingConflict(rows); why != "" {
		return dispute(why)
	}

	aStar := int32(-1)
	for a := range committed {
		aStar = a
	}
	family := applicationFamily(config.ModeVerification) // a WRONG_ANSWER refuses a verification ACCEPT
	if aStar >= 1 {
		counts := make(map[string]int)
		byKey := make(map[string]*pb.RowScores)
		for _, rr := range rows {
			if s := rr.row.Scores; s != nil && attemptOf(s.Attempt) == aStar {
				k := scoresKey(nil, s)
				counts[k]++
				byKey[k] = s
			}
		}
		var best *pb.RowScores
		for _, k := range sortedKeys(counts) {
			if counts[k] >= f+1 {
				best = byKey[k]
				break
			}
		}
		if best == nil {
			return dispute("no score set reaches f+1")
		}
		pr, sq, fam, ok := n.decodeScores(best)
		if !ok {
			return dispute("the f+1 score set is malformed")
		}
		v.o.committed, v.o.prRewards, v.o.sqRewards, family = true, pr, sq, fam
	}
	v.o.family = family

	for _, a := range sortedAttempts(digests) {
		if a == aStar {
			continue
		}
		answer, selection := 0, 0
		for _, rr := range rows {
			if rr.reporter == p {
				continue
			}
			for _, ra := range rr.row.Attempts {
				if ra.Attempt != a {
					continue
				}
				switch ra.Status {
				case pb.Status_STATUS_WRONG_ANSWER:
					answer++
				case pb.Status_STATUS_WRONG_SELECTION:
					selection++
				}
			}
		}
		if answer >= f+1 {
			v.o.penalizeAttempt(trackSQ, p, a, fmt.Sprintf("%d nodes refused the proposer's %s in attempt %d", answer, MsgType(KindAccept, config.ModeVerification), a))
		}
		if selection >= f+1 {
			if !v.o.committed {
				v.o.family = applicationFamily(config.ModeSelection) // a WRONG_SELECTION refuses a selection ACCEPT
			}
			v.o.penalizeAttempt(trackSQ, p, a, fmt.Sprintf("%d nodes refused the proposer's %s in attempt %d", selection, MsgType(KindAccept, config.ModeSelection), a))
		}
	}
	return v
}

// ── Attempt sets: this node's, kept, fetched ─────────────────────────────────

// attemptSetFor returns the messages of attempt a of key that hash to h, if
// this node can produce them — from the copy it reported (an instance record's
// report-time set), its current record, or a set it kept (fetched, backfilled,
// attached to a report) — else nil. An empty h is always backed (an empty,
// non-nil set).
func (n *Node) attemptSetFor(key instanceKey, a int32, h []byte) []any {
	msgs, _, _ := n.attemptSetSource(key, a, h)
	return msgs
}

// keptSet is a set of messages this node checked and kept, with each one's
// d(msg), computed once when it was taken (takeAttemptSets).
type keptSet struct {
	msgs    []any
	digests [][]byte // digests[i] is d(msgs[i])
}

// attemptSetSource is attemptSetFor, also telling where the set came from:
// own (its report-time copy or its current record — in its history by
// construction, so nothing to store) or kept evidence, with the kept set's
// per-message digests (nil for an own set). h is built from the digests
// already held (rec.keys, a kept set's own); no message payload is rehashed.
func (n *Node) attemptSetSource(key instanceKey, a int32, h []byte) (msgs []any, digests [][]byte, own bool) {
	if bytes.Equal(h, emptyAttemptDigest) {
		return []any{}, nil, true
	}
	n.hist.mu.Lock()
	if rec := n.hist.recordLocked(key); rec != nil {
		dig := recDigest(rec)
		if msgs, ok := rec.reported[a]; ok && bytes.Equal(attemptDigest(msgs, dig), h) {
			n.hist.mu.Unlock()
			return msgs, nil, true
		}
		if cur := attemptMessages(rec.ev, a); len(cur) > 0 && bytes.Equal(attemptDigest(cur, dig), h) {
			n.hist.mu.Unlock()
			return cur, nil, true
		}
	}
	n.hist.mu.Unlock()
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	if ks, ok := n.ckpt.evidence.sets[key][setKey{a, string(h)}]; ok {
		return ks.msgs, ks.digests, false
	}
	return nil, nil, false
}

// keepSetLocked keeps msgs (checked), with their digests, as the set of
// (attempt, h) of key. n.ckpt.mu must be held.
func (n *Node) keepSetLocked(key instanceKey, a int32, h []byte, msgs []any, digests [][]byte) {
	if n.ckpt.evidence.sets == nil {
		n.ckpt.evidence.sets = make(map[instanceKey]map[setKey]keptSet)
	}
	if n.ckpt.evidence.sets[key] == nil {
		n.ckpt.evidence.sets[key] = make(map[setKey]keptSet)
	}
	n.ckpt.evidence.sets[key][setKey{a, string(h)}] = keptSet{msgs, digests}
}

// takeAttemptSets keeps, for every wanted attempt set of ev's instance (w),
// ev's messages of that attempt if they hash to its h and every one checks
// out — with their client request — and returns how many it took. A responder
// sends each set as its own InstanceEvidence (serveEvidence), so ev's
// messages of one attempt are one set.
func (n *Node) takeAttemptSets(p int32, ev *pb.InstanceEvidence, w map[wantKey]bool) int {
	wanted := false
	for k := range w {
		if k.attempt != 0 {
			wanted = true
			break
		}
	}
	if !wanted {
		return 0
	}
	seq := ev.GetSeqNum()
	key := instanceKey{p, seq}
	byAttempt := make(map[int32][]any)
	digestOf := make(map[any][]byte) // d(msg) of each message, computed once
	seen := make(map[string]bool)
	for _, m := range messagesOf(ev) {
		mp, ms, _, a := msgSlot(m)
		if mp != p || ms != seq {
			continue
		}
		d := msgDigest(m)
		if seen[string(d)] {
			continue
		}
		seen[string(d)] = true
		digestOf[m] = d
		byAttempt[a] = append(byAttempt[a], m)
	}
	dig := func(m any) []byte { return digestOf[m] }
	took := 0
	for _, a := range sortedAttempts(byAttempt) {
		msgs := byAttempt[a]
		h := attemptDigest(msgs, dig)
		k := wantKey{a, string(h)}
		if !w[k] {
			continue
		}
		ok := true
		for _, m := range msgs {
			if n.checkEvidenceMsg(p, seq, m) != nil {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		digests := make([][]byte, len(msgs))
		n.ckpt.mu.Lock()
		for i, m := range msgs {
			digests[i] = digestOf[m]
			n.keepEvidenceLocked(digests[i], m)
		}
		n.keepSetLocked(key, a, h, msgs, digests)
		n.ckpt.mu.Unlock()
		if m := ev.GetClientRequest(); m != nil && n.verifyClientSignature(m) == nil {
			n.ckpt.mu.Lock()
			n.keepRequestLocked(key, ClientRequestDigest(m), m)
			n.ckpt.mu.Unlock()
		}
		delete(w, k)
		took++
	}
	return took
}

// ── Leader: the sets of the disputed instances ───────────────────────────────

// gatherAttemptDisputed collects, for every disputed instance of op, the
// message set behind every (attempt, h) its rows name — agreed attempts
// included, so evaluateInstance sees the whole instance. A set comes from
// this node (attemptSetFor: usually backfilled already) or a self_conflict
// reporter's attached record; the rest is asked of every node with
// GetEvidence, again every proofReask, until all is in or t_proof runs out.
// An (attempt, h) nobody backs is left out (its rows are unbacked). It
// returns the record's refs and inline evidence, ascending by n, and whether
// the gathering is complete, as gatherDisputed.
func (n *Node) gatherAttemptDisputed(op *checkpointOp, disputes []disputedInstance) ([]*pb.DisputedRef, []*pb.InstanceEvidence, bool) {
	start := time.Now()
	for _, r := range op.cq { // a self_conflict row's record came with its report
		n.takeAttached(op.p, r)
	}
	want := make(wantSet)
	for _, di := range disputes {
		for _, sk := range di.verdict.sets {
			if n.attemptSetFor(instanceKey{op.p, di.seq}, sk.attempt, []byte(sk.h)) == nil {
				want.add(di.seq, sk.attempt, []byte(sk.h))
			}
		}
	}
	asked := missingCount(want)
	answered := false // some round got an answer from every peer
	if asked > 0 {
		deadline := start.Add(n.cfg.Consensus.ProofGrace())
		for {
			req := &pb.EvidenceRequest{ProposerId: op.p, Items: missingItems(want)}
			if n.askEvidence(op.p, want, deadline, func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Proof, error) {
				return pc.GetEvidence(ctx, req)
			}) {
				answered = true
			}
			if missingCount(want) == 0 || !time.Now().Before(deadline) {
				break
			}
			select {
			case <-n.stop:
				return nil, nil, false
			case <-time.After(min(proofReask, time.Until(deadline))):
			}
		}
	}

	var refs []*pb.DisputedRef
	var evidence []*pb.InstanceEvidence
	unbacked := 0
	for _, di := range disputes {
		key := instanceKey{op.p, di.seq}
		ev := &pb.InstanceEvidence{ProposerId: op.p, SeqNum: di.seq}
		ref := &pb.DisputedRef{SeqNum: di.seq}
		inline := make(map[string]bool) // digests already inline
		for _, sk := range di.verdict.sets {
			msgs := n.attemptSetFor(key, sk.attempt, []byte(sk.h))
			if msgs == nil {
				unbacked++
				continue
			}
			ref.Sets = append(ref.Sets, attemptSetOf(sk.attempt, msgs, inline, ev))
		}
		ref.Digests = make([][]byte, 0, len(inline))
		for _, d := range sortedKeys(inline) {
			ref.Digests = append(ref.Digests, []byte(d))
		}
		if m, dm := n.evidenceRequest(key, ev); m != nil {
			ev.ClientRequest, ref.RequestDigest = m, dm
		}
		refs = append(refs, ref)
		evidence = append(evidence, ev)
	}
	n.telProof(op.p, op.cp, len(disputes), asked, time.Since(start))
	nodeLog.Printf("[node %d] EPOCH: proposer %d cp %d: %d disputed instance(s), %d attempt set(s) asked, %d never backed",
		n.id, op.p, op.cp, len(disputes), asked, unbacked)
	return refs, evidence, unbacked == 0 || answered
}

// attemptSetOf is the AttemptSet of msgs (attempt a), each kind's digests
// ascending; every message not yet in ev is added to it, its digest to inline.
func attemptSetOf(a int32, msgs []any, inline map[string]bool, ev *pb.InstanceEvidence) *pb.AttemptSet {
	set := &pb.AttemptSet{Attempt: a}
	for _, m := range msgs {
		d := msgDigest(m)
		switch _, _, kind, _ := msgSlot(m); kind {
		case KindPrepare:
			set.Prepares = append(set.Prepares, d)
		case KindAccept:
			set.Accepts = append(set.Accepts, d)
		case KindRank:
			set.Ranks = append(set.Ranks, d)
		case KindCommit:
			set.Commits = append(set.Commits, d)
		}
		if !inline[string(d)] {
			inline[string(d)] = true
			addMessage(ev, m)
		}
	}
	for _, ds := range [][][]byte{set.Prepares, set.Accepts, set.Ranks, set.Commits} {
		sort.Slice(ds, func(i, j int) bool { return bytes.Compare(ds[i], ds[j]) < 0 })
	}
	return set
}

// ── Replica: the record's sets ───────────────────────────────────────────────

// checkAttemptDisputedShape checks, in attempt mode, that op's record carries
// evidence refs for exactly the instances its rows dispute, ascending; that
// each ref's sets are distinct and ascending by (attempt, h), each kind's
// digests ascending, each set hashing to an (attempt, h) some row of the
// instance names; and that the ref's digests are exactly the sets' union.
// Nothing is fetched before this passes.
func (n *Node) checkAttemptDisputedShape(op *checkpointOp) error {
	I := n.interval()
	for _, r := range op.cq {
		if int64(len(r.Rows)) != I || len(r.Instances) > 0 {
			return fmt.Errorf("the report of node %d is not a row report of %d rows", r.ReporterId, I)
		}
	}
	disputes := n.rowDisputes(op)
	if len(op.disputed) != len(disputes) {
		return fmt.Errorf("the record carries evidence for %d instances, its rows dispute %d", len(op.disputed), len(disputes))
	}
	for i, di := range disputes {
		ref := op.disputed[i]
		if ref.GetSeqNum() != di.seq {
			return fmt.Errorf("the record's evidence is for n=%d, the rows dispute n=%d", ref.GetSeqNum(), di.seq)
		}
		named := make(map[setKey]bool, len(di.verdict.sets))
		for _, sk := range di.verdict.sets {
			named[sk] = true
		}
		union := make(map[string]bool)
		var prev *setKey
		for _, set := range ref.GetSets() {
			if set.GetAttempt() < 1 {
				return fmt.Errorf("n=%d: a set of attempt %d", di.seq, set.GetAttempt())
			}
			for _, ds := range [][][]byte{set.GetPrepares(), set.GetAccepts(), set.GetRanks(), set.GetCommits()} {
				for j, d := range ds {
					if len(d) != 32 || (j > 0 && bytes.Compare(d, ds[j-1]) <= 0) {
						return fmt.Errorf("n=%d: a set's digests are malformed or not ascending", di.seq)
					}
					union[string(d)] = true
				}
			}
			sk := setKey{set.GetAttempt(), string(attemptSetDigest(set))}
			if !named[sk] {
				return fmt.Errorf("the record carries a set for n=%d, attempt %d that no row names", di.seq, sk.attempt)
			}
			if prev != nil && !setKeyLess(*prev, sk) {
				return fmt.Errorf("n=%d: the sets are not distinct and ascending", di.seq)
			}
			prev = &sk
		}
		if len(ref.GetDigests()) != len(union) {
			return fmt.Errorf("n=%d: the ref's digests are not its sets' union", di.seq)
		}
		for j, d := range sortedKeys(union) {
			if !bytes.Equal(ref.Digests[j], []byte(d)) {
				return fmt.Errorf("n=%d: the ref's digests are not its sets' union", di.seq)
			}
		}
	}
	return nil
}

// disputedRefFor returns the ref of refs for seq, or nil.
func disputedRefFor(refs []*pb.DisputedRef, seq int64) *pb.DisputedRef {
	for _, r := range refs {
		if r.GetSeqNum() == seq {
			return r
		}
	}
	return nil
}

// evaluateAttemptDisputed evaluates disputed instance (p, seq) with
// evaluateInstance over records rebuilt from its rows and the record's sets
// (ref, filled in as ev): a set is valid if every message it names is in ev
// with that kind and attempt; each reporter's record holds, per attempt, the
// valid set matching its h and its status — an attempt with none is unbacked
// and left out, status and all. unbacked is how many (reporter, attempt)
// were left out.
func (n *Node) evaluateAttemptDisputed(p int32, seq int64, rows []reporterRow, ref *pb.DisputedRef, ev *pb.InstanceEvidence, known *verifiedInfo) (o instanceOutcome, unbacked int) {
	byDigest := make(map[string]any) // d(msg) → message
	for _, m := range messagesOf(ev) {
		if mp, ms, _, _ := msgSlot(m); mp == p && ms == seq {
			byDigest[string(msgDigest(m))] = m
		}
	}
	valid := make(map[setKey][]any)
	for _, set := range ref.GetSets() {
		var msgs []any
		ok := true
		take := func(ds [][]byte, kind string) {
			for _, d := range ds {
				m := byDigest[string(d)]
				if _, _, k, a := msgSlot(m); m == nil || k != kind || a != set.GetAttempt() {
					ok = false
					return
				}
				msgs = append(msgs, m)
			}
		}
		take(set.GetPrepares(), KindPrepare)
		take(set.GetAccepts(), KindAccept)
		take(set.GetRanks(), KindRank)
		take(set.GetCommits(), KindCommit)
		if ok {
			valid[setKey{set.GetAttempt(), string(attemptSetDigest(set))}] = msgs
		}
	}
	slots := make(map[int32]*pb.InstanceEvidence, len(rows))
	for _, rr := range rows {
		rec := &pb.InstanceEvidence{ProposerId: p, SeqNum: seq, ClientRequest: ev.GetClientRequest()}
		var statuses []*pb.AttemptStatus
		for _, ra := range rr.row.Attempts {
			msgs, ok := valid[setKey{ra.Attempt, string(ra.Digest)}]
			if !ok && !bytes.Equal(ra.Digest, emptyAttemptDigest) {
				unbacked++
				continue
			}
			for _, m := range msgs {
				addMessage(rec, m)
			}
			if ra.Status != pb.Status_STATUS_UNSPECIFIED {
				statuses = append(statuses, &pb.AttemptStatus{Attempt: ra.Attempt, Status: ra.Status})
			}
		}
		if k := len(statuses); k > 0 {
			rec.Attempt, rec.Status = statuses[k-1].Attempt, statuses[k-1].Status
			rec.Previous = statuses[:k-1]
		}
		slots[rr.reporter] = rec
	}
	return n.evaluateInstance(p, seq, slots, known), unbacked
}

// ── Backfill: every node pulls the sets it lacks as reports arrive ────────────

// backfillKey names one set asked for by backfill.
type backfillKey struct {
	p   int32
	seq int64
	set setKey
}

// backfillFromReport pulls, in the background, every attempt set r's rows
// name that this node can't produce — r's reporter first, then the proposer,
// then every other peer — and stores the messages in its history as fetched
// evidence (absorbSet). Each set is asked for once. Only proposer-signed,
// verified messages enter the history, as with any fetch; nothing of a
// report's own content does.
func (n *Node) backfillFromReport(r *pb.CheckpointReport) {
	if !n.attemptReports() || r.ReporterId == n.id {
		return
	}
	p := r.ProposerId
	want := make(wantSet)
	for _, row := range r.Rows {
		key := instanceKey{p, row.SeqNum}
		for _, ra := range row.Attempts {
			if n.attemptSetFor(key, ra.Attempt, ra.Digest) != nil {
				continue
			}
			bk := backfillKey{p, row.SeqNum, setKey{ra.Attempt, string(ra.Digest)}}
			n.ckpt.mu.Lock()
			asked := n.ckpt.backfillAsked[bk]
			n.ckpt.backfillAsked[bk] = true
			n.ckpt.mu.Unlock()
			if !asked {
				want.add(row.SeqNum, ra.Attempt, ra.Digest)
			}
		}
	}
	if missingCount(want) == 0 {
		return
	}
	items := missingItems(want)
	go func() {
		n.fetchEvidence(p, items, []int32{r.ReporterId, p})
		took := 0
		for _, it := range items {
			set, digests, own := n.attemptSetSource(instanceKey{p, it.SeqNum}, it.Attempt, it.Digest)
			if set == nil {
				continue
			}
			if !own { // an own set is in the history already
				n.absorbSet(instanceKey{p, it.SeqNum}, set, digests)
			}
			took++
		}
		n.telBackfill(p, r.Cp, took)
	}()
}

// absorbSet stores the messages of a kept set this node's history lacks,
// verified and recorded as if they had arrived (absorb: a COMMIT is applied).
// digests are the set's d(msg), computed when it was taken (keptSet): each is
// looked up among the history's own (rec.keys), never recomputed; nil (no
// digests known) falls back to msgDigest. If the messages move its record to
// a later attempt it never took part in, that attempt is settled PARTIAL
// ("fetched_only"), as a fetched one is.
func (n *Node) absorbSet(key instanceKey, set []any, digests [][]byte) {
	ev := &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq}
	for i, m := range set {
		var d []byte
		if i < len(digests) {
			d = digests[i]
		} else {
			d = msgDigest(m)
		}
		if n.localMessageInHistory(key, d) == nil {
			addMessage(ev, m)
		}
	}
	if len(messagesOf(ev)) == 0 {
		return
	}
	ev.ClientRequest, _ = n.evidenceRequest(key, ev)
	before := n.recordAttempt(key)
	n.setsAbsorbed.Add(1)
	n.absorb(key, ev)
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil && rec.attempt > before && rec.ev.Status == pb.Status_STATUS_UNSPECIFIED {
		n.setStatusLocked(key, pb.Status_STATUS_PARTIAL, "fetched_only")
	}
}

// recordAttempt is the attempt key's record is at, 0 if there is none.
func (n *Node) recordAttempt(key instanceKey) int32 {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		return rec.attempt
	}
	return 0
}

// ── After stable: the final sweep ────────────────────────────────────────────

// completeCertified is absorbCertified for an attempt quorum: the disputed
// instances' evaluated messages are folded in (foldInstance), and every set
// the certified rows name that this node still can't produce — backfill
// failed or hasn't run — is pulled from the reporters, then the proposer,
// then every peer, and stored (absorbSet); then every set it holds only as
// kept evidence goes into its history too. p's certified position moves once
// that is done (in the background when there is any to fetch): the history
// refuses messages at or below it.
func (n *Node) completeCertified(op *checkpointOp) {
	I := n.interval()
	if int64(len(op.instances)) == I {
		memo := n.sigMemoFor(op.p, op.cp)
		for i := int64(0); i < I; i++ {
			if ci := op.instances[i]; ci.msgs != nil {
				n.foldInstance(instanceKey{op.p, op.cp - I + 1 + i}, ci, memo)
			}
		}
	}
	want := make(wantSet)
	var notOwn []backfillKey // every set the certified rows name that is not this node's own: kept, or missing (fetched below)
	for i := int64(0); i < I; i++ {
		seq := op.cp - I + 1 + i
		for _, sk := range attemptSetsNamed(rowsAt(op, int(i))) {
			set, _, own := n.attemptSetSource(instanceKey{op.p, seq}, sk.attempt, []byte(sk.h))
			if own {
				continue // its report-time copy or record: in the history already
			}
			notOwn = append(notOwn, backfillKey{op.p, seq, sk})
			if set == nil {
				want.add(seq, sk.attempt, []byte(sk.h))
			}
		}
	}
	finish := func() {
		for _, bk := range notOwn {
			key := instanceKey{bk.p, bk.seq}
			if set, digests, own := n.attemptSetSource(key, bk.set.attempt, []byte(bk.set.h)); len(set) > 0 && !own {
				n.absorbSet(key, set, digests)
			}
		}
		for i := int64(0); i < I; i++ {
			n.finalizeFetched(instanceKey{op.p, op.cp - I + 1 + i})
		}
		n.moveCertified(op)
	}
	missing := missingCount(want)
	if missing == 0 {
		finish()
		return
	}
	first := make([]int32, 0, len(op.cq)+1)
	for _, r := range op.cq {
		first = append(first, r.ReporterId)
	}
	first = append(first, op.p)
	items := missingItems(want)
	go func() {
		n.fetchEvidence(op.p, items, first)
		n.telSwept(op.epoch, missing)
		finish()
	}()
}
