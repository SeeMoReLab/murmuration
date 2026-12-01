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

// Optimistic reports (consensus.checkpoint_report: optimistic, the default).
// A deviation from paper §5.1, whose reports carry M: a report carries, per
// sequence n of the interval, one row — for every attempt the reporter took
// part in, its final status and one slot per proposer message kind (PREPARE,
// ACCEPT, RANK, COMMIT) holding the digest d(msg) of each message of that kind
// and attempt it holds; and the scores the
// COMMIT it applied rewards. Every replica decides each instance from the
// CQ's rows alone (judgeRows), the same way, unless the rows disagree — two
// digests in one slot, a COMMIT in two attempts, a self-seen conflict, a
// lying ranking COMMIT, no f+1 score set. Such an
// instance is disputed: the leader gathers the messages its rows name
// (PROOF-REQ, GetEvidence) and carries them inline in its E-PRE-PREPARE, and
// every replica evaluates it with evaluateInstance over records rebuilt from
// the rows and those messages (evaluateDisputed). d_e covers the disputed
// evidence by digest (DisputedRef), never the messages.
//
// Known gap (common §3.2, deferred): rows carry no binding fields, so a
// proposer whose attempts bind different d_m or protocols, or whose messages
// of one attempt carry two e, is not penalized in slot mode.

// slotReports reports whether this cluster's checkpoint reports are slot rows.
func (n *Node) optimisticReports() bool {
	return n.cfg.Consensus.ReportFormat() == config.ReportOptimistic
}

// attemptReports reports whether this cluster's checkpoint reports are
// attempt rows (attemptrows.go).
func (n *Node) attemptReports() bool { return n.cfg.Consensus.ReportFormat() == config.ReportAttempt }

// digestReports reports whether checkpoint reports carry rows (slot or
// attempt) rather than whole records.
func (n *Node) digestReports() bool { return n.cfg.Consensus.DigestReports() }

// ── Message digests ──────────────────────────────────────────────────────────

// msgDigest is d(msg) = HashFields(D(signed payload), σ) of one proposer
// message (msgKey of the digest the history dedupes on), or nil for anything
// else.
func msgDigest(item any) []byte {
	var payload, sig []byte
	switch m := item.(type) {
	case *pb.PrepareRequest:
		payload, sig = prepareSignedPayload(m), m.ProposerSig
	case *pb.AcceptRequest:
		payload, sig = acceptSignedPayload(m), m.ProposerSig
	case *pb.RankRequest:
		payload, sig = rankSignedPayload(m), m.ProposerSig
	case *pb.CommitRequest:
		payload, sig = commitSignedPayload(m), m.ProposerSig
	default:
		return nil
	}
	k := msgKey(crypto.HashFields(payload), sig)
	return k[:]
}

// msgSlot is the instance, kind and attempt of one proposer message.
func msgSlot(item any) (p int32, seq int64, kind string, attempt int32) {
	switch m := item.(type) {
	case *pb.PrepareRequest:
		return m.ProposerId, m.SeqNum, KindPrepare, attemptOf(m.Attempt)
	case *pb.AcceptRequest:
		return m.ProposerId, m.SeqNum, KindAccept, attemptOf(m.Attempt)
	case *pb.RankRequest:
		return m.ProposerId, m.SeqNum, KindRank, attemptOf(m.Attempt)
	case *pb.CommitRequest:
		return m.ProposerId, m.SeqNum, KindCommit, attemptOf(m.Attempt)
	}
	return 0, 0, "", 0
}

// messagesOf is every proposer message ev holds, kind by kind, each in its
// order.
func messagesOf(ev *pb.InstanceEvidence) []any {
	out := make([]any, 0, len(ev.GetPrepares())+len(ev.GetAccepts())+len(ev.GetRanks())+len(ev.GetCommits()))
	for _, m := range ev.GetPrepares() {
		out = append(out, m)
	}
	for _, m := range ev.GetAccepts() {
		out = append(out, m)
	}
	for _, m := range ev.GetRanks() {
		out = append(out, m)
	}
	for _, m := range ev.GetCommits() {
		out = append(out, m)
	}
	return out
}

// addMessage appends item to ev's list of its kind.
func addMessage(ev *pb.InstanceEvidence, item any) {
	switch m := item.(type) {
	case *pb.PrepareRequest:
		ev.Prepares = append(ev.Prepares, m)
	case *pb.AcceptRequest:
		ev.Accepts = append(ev.Accepts, m)
	case *pb.RankRequest:
		ev.Ranks = append(ev.Ranks, m)
	case *pb.CommitRequest:
		ev.Commits = append(ev.Commits, m)
	}
}

// sortedClusterIDs is the cluster's node ids, ascending: the order of a
// row's scores.
func (n *Node) sortedClusterIDs() []int32 {
	ids := n.clusterNodeIDs()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ── Building a row (reporter) ────────────────────────────────────────────────

// rowSnapshot is what buildRow needs of one record, taken under the history
// lock: the messages are read-only once stored.
type rowSnapshot struct {
	ev      *pb.InstanceEvidence // a shallow copy: its lists and statuses as they were
	keys    map[any][32]byte     // d(msg) of the stored messages, as far as known
	applied *pb.CommitRequest    // the COMMIT applied here, if any
}

// snapshotLocked takes rec's snapshot. n.hist.mu must be held.
func snapshotLocked(rec *instanceRecord) rowSnapshot {
	ev := &pb.InstanceEvidence{
		ProposerId:    rec.ev.ProposerId,
		SeqNum:        rec.ev.SeqNum,
		ClientRequest: rec.ev.ClientRequest,
		Prepares:      append([]*pb.PrepareRequest(nil), rec.ev.Prepares...),
		Accepts:       append([]*pb.AcceptRequest(nil), rec.ev.Accepts...),
		Ranks:         append([]*pb.RankRequest(nil), rec.ev.Ranks...),
		Commits:       append([]*pb.CommitRequest(nil), rec.ev.Commits...),
		Status:        rec.ev.Status,
		Attempt:       rec.ev.Attempt,
	}
	for _, a := range rec.ev.Previous {
		ev.Previous = append(ev.Previous, &pb.AttemptStatus{Attempt: a.Attempt, Status: a.Status})
	}
	keys := make(map[any][32]byte, len(rec.keys))
	for k, v := range rec.keys {
		keys[k] = v
	}
	return rowSnapshot{ev: ev, keys: keys, applied: rec.applied}
}

// digestOf is item's d(msg): the one kept when it was stored, else computed.
func (s rowSnapshot) digestOf(item any) []byte {
	if k, ok := s.keys[item]; ok {
		return k[:]
	}
	return msgDigest(item)
}

// buildRow is the row of one record: per attempt its status and slots (the
// COMMIT's included), self_conflict, and the scores of the COMMIT applied here. It
// returns whether the row is self_conflict: the report then carries the
// record (reportedEvidence).
func (n *Node) buildRow(s rowSnapshot) (*pb.ReportRow, bool) {
	if n.attemptReports() {
		return n.buildAttemptRow(s)
	}
	ev := s.ev
	row := &pb.ReportRow{SeqNum: ev.SeqNum}
	byAttempt := make(map[int32]*pb.RowAttempt)
	at := func(a int32) *pb.RowAttempt {
		ra := byAttempt[a]
		if ra == nil {
			ra = &pb.RowAttempt{Attempt: a}
			byAttempt[a] = ra
		}
		return ra
	}
	for a, st := range reporterStatuses(ev) {
		at(a).Status = st
	}
	for _, m := range ev.Prepares {
		ra := at(attemptOf(m.Attempt))
		ra.Prepares = append(ra.Prepares, s.digestOf(m))
	}
	for _, m := range ev.Accepts {
		ra := at(attemptOf(m.Attempt))
		ra.Accepts = append(ra.Accepts, s.digestOf(m))
	}
	for _, m := range ev.Ranks {
		ra := at(attemptOf(m.Attempt))
		ra.Ranks = append(ra.Ranks, s.digestOf(m))
	}
	for _, c := range ev.Commits {
		ra := at(attemptOf(c.Attempt))
		ra.Commits = append(ra.Commits, s.digestOf(c))
	}
	for _, a := range sortedAttempts(byAttempt) {
		row.Attempts = append(row.Attempts, byAttempt[a])
	}
	setBindings(row, ev)
	row.SelfConflict = len(ev.Commits) > 1 || candidatesConflict(ev) || ownConflict(s) != ""
	for _, ra := range row.Attempts {
		if len(ra.Prepares) > 1 || len(ra.Accepts) > 1 || len(ra.Ranks) > 1 {
			row.SelfConflict = true
		}
	}
	if s.applied != nil {
		row.Scores = n.rowScores(s.applied)
	}
	return row, row.SelfConflict
}

// sortedAttempts returns m's attempts ascending.
func sortedAttempts[V any](m map[int32]V) []int32 {
	out := make([]int32, 0, len(m))
	for a := range m {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// candidatesConflict reports whether ev's messages carry two different
// candidates of one author in one attempt — replica equivocation, which
// evaluateInstance penalizes but no slot digest shows (the messages carrying
// them may all agree across reporters).
func candidatesConflict(ev *pb.InstanceEvidence) bool {
	seen := make(map[authorAttempt]*pb.Prepared)
	check := func(cs []*pb.Prepared) bool {
		for _, c := range cs {
			k := authorAttempt{c.NodeId, attemptOf(c.Attempt)}
			if have := seen[k]; have != nil {
				if have.Answer != c.Answer || have.Epoch != c.Epoch {
					return true
				}
				continue
			}
			seen[k] = c
		}
		return false
	}
	for _, m := range ev.Accepts {
		if check(m.Candidates) {
			return true
		}
	}
	for _, m := range ev.Ranks {
		if check(m.Candidates) {
			return true
		}
	}
	for _, m := range ev.Commits {
		if check(m.Candidates) {
			return true
		}
	}
	return false
}

// rowScores encodes what the applied COMMIT c rewards (deriveRoundRewards,
// as evaluateInstance computes it for a committed instance), the same bytes
// at every honest reporter; nil if it can't be encoded.
func (n *Node) rowScores(c *pb.CommitRequest) *pb.RowScores {
	protocol, err := protocolOf(c.MsgType, KindCommit)
	if err != nil {
		return nil
	}
	winner, err := commitWinner(c, protocol)
	if err != nil {
		return nil
	}
	part, sol := deriveRoundRewards(c.ProposerId, protocol, winner, c.Accepted, c.Candidates, c.Rankings)
	ids := n.sortedClusterIDs()
	s := &pb.RowScores{Attempt: attemptOf(c.Attempt), Protocol: string(protocol), Participation: make([]byte, len(ids)), Winner: noWinner}
	for i, id := range ids {
		v := part[id]
		if v < 0 || v > 255 || v != float64(byte(v)) {
			return nil // participation is a whole number of phases
		}
		s.Participation[i] = byte(v)
	}
	if protocol == config.ModeRanking {
		s.Shares = make([]float64, len(ids))
		for i, id := range ids {
			s.Shares[i] = sol[id]
		}
	} else {
		s.Winner = winner
	}
	return s
}

// decodeScores is what s rewards: participation and solution rewards per
// node, and the family; ok is false for a malformed score set.
func (n *Node) decodeScores(s *pb.RowScores) (pr, sq map[int32]float64, family string, ok bool) {
	protocol := config.ConsensusMode(s.GetProtocol())
	switch protocol {
	case config.ModeVerification, config.ModeSelection, config.ModeRanking:
	default:
		return nil, nil, "", false
	}
	ids := n.sortedClusterIDs()
	if len(s.Participation) != len(ids) {
		return nil, nil, "", false
	}
	pr = make(map[int32]float64)
	for i, id := range ids {
		if v := s.Participation[i]; v > 0 {
			pr[id] = float64(v)
		}
	}
	sq = make(map[int32]float64)
	if protocol == config.ModeRanking {
		if len(s.Shares) != len(ids) {
			return nil, nil, "", false
		}
		for i, id := range ids {
			if v := s.Shares[i]; v != 0 {
				sq[id] = v
			}
		}
	} else if s.Winner != noWinner {
		if !n.isClusterNode(s.Winner) || len(s.Shares) > 0 {
			return nil, nil, "", false
		}
		sq[s.Winner] = repRewardSolution
	}
	return pr, sq, applicationFamily(protocol), true
}

// scoresKey is a score set's match key: the COMMIT's digest and the scores'
// deterministic encoding.
func scoresKey(commit []byte, s *pb.RowScores) string {
	b, err := deterministic.Marshal(s)
	if err != nil {
		return ""
	}
	return string(commit) + "\x00" + string(b)
}

// ── Checking a row (every node) ──────────────────────────────────────────────

// verifyRows checks a optimistic report's rows on their own: one per n of the
// interval, in order, attempts ascending, at least one final status, every
// digest 32 bytes.
func (n *Node) verifyRows(r *pb.CheckpointReport) error {
	if n.attemptReports() {
		return n.verifyAttemptRows(r)
	}
	I := n.interval()
	if len(r.Instances) > 0 {
		return fmt.Errorf("a optimistic report carries full records")
	}
	if int64(len(r.Rows)) != I {
		return fmt.Errorf("report covers %d rows, want %d", len(r.Rows), I)
	}
	okDigest := func(d []byte) bool { return len(d) == 32 }
	for i, row := range r.Rows {
		want := r.Cp - I + 1 + int64(i) // the n this row must hold
		if row.SeqNum != want {
			return fmt.Errorf("row %d holds n=%d, want %d", i, row.SeqNum, want)
		}
		final := false
		for j, ra := range row.Attempts {
			if ra.Attempt < 1 || (j > 0 && ra.Attempt <= row.Attempts[j-1].Attempt) {
				return fmt.Errorf("row of n=%d: attempts not ascending", want)
			}
			if ra.Status != pb.Status_STATUS_UNSPECIFIED {
				final = true
			}
			for _, ds := range [][][]byte{ra.Prepares, ra.Accepts, ra.Ranks, ra.Commits} {
				for _, d := range ds {
					if !okDigest(d) {
						return fmt.Errorf("row of n=%d: a slot digest is not 32 bytes", want)
					}
				}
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

// ── Deciding an instance from the rows (every node) ──────────────────────────

// reporterRow is one reporter's row of an instance.
type reporterRow struct {
	reporter int32
	row      *pb.ReportRow
}

// rowsAt returns every report's row i of op, by reporter (the CQ's order).
func rowsAt(op *checkpointOp, i int) []reporterRow {
	out := make([]reporterRow, 0, len(op.cq))
	for _, r := range op.cq {
		if i < len(r.Rows) {
			out = append(out, reporterRow{r.ReporterId, r.Rows[i]})
		}
	}
	return out
}

// rowVerdict is what the rows of one instance decide.
type rowVerdict struct {
	disputed bool
	reason   string          // why it is disputed (logs)
	o        instanceOutcome // not disputed: the outcome, from the rows
	commit   []byte          // not disputed, committed: d(COMMIT) of the committed attempt
	named    [][]byte        // disputed: every digest its rows name, ascending, distinct
	sets     []setKey        // attempt reports, disputed: every (attempt, h) its rows name, ascending
}

// slotKey names one slot: an attempt and a kind.
type slotKey struct {
	attempt int32
	kind    string
}

// judge decides instance (p, seq) from its rows in this cluster's format.
func (n *Node) judge(p int32, seq int64, rows []reporterRow) rowVerdict {
	if n.attemptReports() {
		return n.judgeAttemptRows(p, seq, rows)
	}
	return n.judgeRows(p, seq, rows)
}

// judgeRows decides instance (p, seq) from its rows (common §4, slot plan
// §2–4). Deterministic: it depends only on the rows and the config.
func (n *Node) judgeRows(p int32, seq int64, rows []reporterRow) rowVerdict {
	v := rowVerdict{o: instanceOutcome{prPenalty: make(map[int32]float64), sqPenalty: make(map[int32]float64)}}
	dispute := func(why string) rowVerdict {
		return rowVerdict{disputed: true, reason: why, named: namedDigests(rows)}
	}
	f := n.cfg.Consensus.MaxFaults

	commitAttempt := make(map[string]int32) // d(COMMIT) → the attempt rows name it in
	slots := make(map[slotKey]map[string]bool)
	for _, rr := range rows {
		row := rr.row
		if row.SelfConflict {
			return dispute(fmt.Sprintf("node %d holds conflicting messages", rr.reporter))
		}
		commits := rowCommits(row)
		if len(commits) > 1 {
			return dispute(fmt.Sprintf("node %d holds two COMMITs", rr.reporter))
		}
		for _, c := range commits {
			if a, ok := commitAttempt[string(c.digest)]; ok && a != c.attempt {
				return dispute("one COMMIT named in two attempts")
			}
			commitAttempt[string(c.digest)] = c.attempt
		}
		for _, ra := range row.Attempts {
			switch ra.Status {
			case pb.Status_STATUS_INVALID_COMMIT, pb.Status_STATUS_WRONG_AGGREGATION:
				return dispute(fmt.Sprintf("node %d holds a lying ranking COMMIT (%v)", rr.reporter, ra.Status))
			}
			for kind, ds := range map[string][][]byte{KindPrepare: ra.Prepares, KindAccept: ra.Accepts, KindRank: ra.Ranks} {
				if len(ds) > 1 {
					return dispute(fmt.Sprintf("node %d holds two %s in attempt %d", rr.reporter, kind, ra.Attempt))
				}
				for _, d := range ds {
					k := slotKey{ra.Attempt, kind}
					if slots[k] == nil {
						slots[k] = make(map[string]bool)
					}
					slots[k][string(d)] = true
				}
			}
		}
	}
	if len(commitAttempt) > 1 {
		return dispute("two different COMMITs")
	}
	for k, ds := range slots {
		if len(ds) > 1 {
			return dispute(fmt.Sprintf("two different %s in attempt %d", k.kind, k.attempt))
		}
	}
	if why := bindingConflict(rows); why != "" {
		return dispute(why)
	}

	// The committed attempt a*, its COMMIT and the score set ≥ f+1 rows carry.
	committed := int32(-1)
	var commit string
	for d, a := range commitAttempt {
		commit, committed = d, a
	}
	family := applicationFamily(config.ModeVerification) // a WRONG_ANSWER refuses a verification ACCEPT
	if commit != "" {
		counts := make(map[string]int)
		byKey := make(map[string]*pb.RowScores)
		for _, rr := range rows {
			if cs := rowCommits(rr.row); len(cs) == 1 && string(cs[0].digest) == commit && rr.row.Scores != nil {
				k := scoresKey([]byte(commit), rr.row.Scores)
				counts[k]++
				byKey[k] = rr.row.Scores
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
		if !ok || attemptOf(best.Attempt) != committed {
			return dispute("the f+1 score set is malformed")
		}
		v.o.committed, v.o.prRewards, v.o.sqRewards, family = true, pr, sq, fam
		v.commit = []byte(commit)
	}
	v.o.family = family

	// Claims on every attempt but a*: f+1 WRONG_ANSWER or WRONG_SELECTION
	// against one ACCEPT is an SQ penalty from the rows (no re-check).
	attempts := make(map[int32]bool)
	for _, rr := range rows {
		for _, ra := range rr.row.Attempts {
			attempts[ra.Attempt] = true
		}
	}
	for _, a := range sortedAttempts(attempts) {
		if a == committed {
			continue
		}
		answer := make(map[string]int)    // d(ACCEPT) → WRONG_ANSWER claimants
		selection := make(map[string]int) // d(ACCEPT) → WRONG_SELECTION claimants
		for _, rr := range rows {
			if rr.reporter == p {
				continue
			}
			for _, ra := range rr.row.Attempts {
				if ra.Attempt != a || len(ra.Accepts) != 1 {
					continue
				}
				switch ra.Status {
				case pb.Status_STATUS_WRONG_ANSWER:
					answer[string(ra.Accepts[0])]++
				case pb.Status_STATUS_WRONG_SELECTION:
					selection[string(ra.Accepts[0])]++
				}
			}
		}
		for _, d := range sortedKeys(answer) {
			if c := answer[d]; c >= f+1 {
				v.o.penalizeAttempt(trackSQ, p, a, fmt.Sprintf("%d nodes refused the proposer's %s in attempt %d", c, MsgType(KindAccept, config.ModeVerification), a))
			}
		}
		for _, d := range sortedKeys(selection) {
			if c := selection[d]; c >= f+1 {
				if !v.o.committed {
					v.o.family = applicationFamily(config.ModeSelection) // a WRONG_SELECTION refuses a selection ACCEPT
				}
				v.o.penalizeAttempt(trackSQ, p, a, fmt.Sprintf("%d nodes refused the proposer's %s in attempt %d", c, MsgType(KindAccept, config.ModeSelection), a))
			}
		}
	}
	return v
}

// namedDigests is every digest the rows name, in any slot (COMMIT's
// included), ascending and distinct.
func namedDigests(rows []reporterRow) [][]byte {
	seen := make(map[string]bool)
	for _, rr := range rows {
		for _, ra := range rr.row.Attempts {
			for _, ds := range [][][]byte{ra.Prepares, ra.Accepts, ra.Ranks, ra.Commits} {
				for _, d := range ds {
					seen[string(d)] = true
				}
			}
		}
	}
	out := make([][]byte, 0, len(seen))
	for _, d := range sortedKeys(seen) {
		out = append(out, []byte(d))
	}
	return out
}

// ── Binding fields (common §3.2) ─────────────────────────────────────────────

// messageBinding is what a proposer message binds: the protocol its msg_type
// names, its d_m and its e.
func messageBinding(item any) (protocol config.ConsensusMode, dm []byte, e uint64) {
	switch m := item.(type) {
	case *pb.PrepareRequest:
		protocol, _ = protocolOf(m.MsgType, KindPrepare)
		return protocol, m.RequestDigest, m.Epoch
	case *pb.AcceptRequest:
		protocol, _ = protocolOf(m.MsgType, KindAccept)
		return protocol, m.RequestDigest, m.Epoch
	case *pb.RankRequest:
		return config.ModeRanking, m.RequestDigest, m.Es.GetEpoch()
	case *pb.CommitRequest:
		protocol, _ = protocolOf(m.MsgType, KindCommit)
		return protocol, m.RequestDigest, m.Epoch
	}
	return "", nil, 0
}

// setBindings sets each attempt's d_m in row from ev, the reporter's own
// messages: the d_m of its first message of that attempt, empty when it holds
// none. No protocol: d_m names m, whose signed type fixes it. No e: an epoch
// matters for ranking, and RANK carries its ES. Its own messages disagreeing
// is self_conflict (ownConflict); these let rows of reporters holding
// different attempts be compared (bindingConflict).
func setBindings(row *pb.ReportRow, ev *pb.InstanceEvidence) {
	first := make(map[int32]any)
	for _, m := range messagesOf(ev) {
		if _, _, _, a := msgSlot(m); first[a] == nil {
			first[a] = m
		}
	}
	for _, ra := range row.Attempts {
		if m := first[ra.Attempt]; m != nil {
			_, ra.RequestDigest, _ = messageBinding(m)
		}
	}
}

// checkBindings checks a row's binding fields on their own: each attempt's
// d_m is empty or 32 bytes.
func checkBindings(row *pb.ReportRow) error {
	for _, ra := range row.Attempts {
		if len(ra.RequestDigest) != 0 && len(ra.RequestDigest) != 32 {
			return fmt.Errorf("row of n=%d: attempt %d's d_m is not 32 bytes", row.SeqNum, ra.Attempt)
		}
	}
	return nil
}

// bindingConflict is why rows disagree on the request the sequence's
// attempts bind — two different d_m across every attempt any row names — or
// "". An attempt without a d_m (no message held) is never compared.
func bindingConflict(rows []reporterRow) string {
	var dm []byte
	for _, rr := range rows {
		for _, ra := range rr.row.Attempts {
			switch {
			case len(ra.RequestDigest) == 0:
			case dm == nil:
				dm = ra.RequestDigest
			case !bytes.Equal(ra.RequestDigest, dm):
				return "attempts for two different requests"
			}
		}
	}
	return ""
}

// commitRef is one COMMIT a row names: its attempt and d(COMMIT).
type commitRef struct {
	attempt int32
	digest  []byte
}

// rowCommits is every COMMIT row names, attempt by attempt, each attempt's in
// the reporter's order.
func rowCommits(row *pb.ReportRow) []commitRef {
	var out []commitRef
	for _, ra := range row.Attempts {
		for _, d := range ra.Commits {
			out = append(out, commitRef{ra.Attempt, d})
		}
	}
	return out
}

// sortedKeys returns m's string keys ascending.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// disputedInstance is one disputed instance of an interval.
type disputedInstance struct {
	seq     int64
	verdict rowVerdict
}

// rowDisputes judges every instance of op from its rows and returns the
// disputed ones, ascending — Δ's instances, a function of the CQ alone.
func (n *Node) rowDisputes(op *checkpointOp) []disputedInstance {
	I := n.interval()
	var out []disputedInstance
	for i := int64(0); i < I; i++ {
		seq := op.cp - I + 1 + i
		if v := n.judge(op.p, seq, rowsAt(op, int(i))); v.disputed {
			out = append(out, disputedInstance{seq, v})
		}
	}
	return out
}

// ── Evaluating a disputed instance (every node) ──────────────────────────────

// evaluateDisputed evaluates disputed instance (p, seq) with evaluateInstance
// over records rebuilt from its rows and ev, the messages the record carries
// for it (common §6.2): each reporter's record holds, per attempt, its status
// and the messages its row names in that attempt's slots — an attempt naming
// a message ev lacks, or one of another kind or attempt, is unbacked and
// left out, status and all — and the COMMITs its COMMIT slots name, each
// backed on its own. unbacked
// is how many (reporter, attempt) were left out.
func (n *Node) evaluateDisputed(p int32, seq int64, rows []reporterRow, ev *pb.InstanceEvidence, known *verifiedInfo) (o instanceOutcome, unbacked int) {
	byDigest := make(map[string]any) // d(msg) → message
	for _, m := range messagesOf(ev) {
		if mp, ms, _, _ := msgSlot(m); mp == p && ms == seq {
			byDigest[string(msgDigest(m))] = m
		}
	}
	slots := make(map[int32]*pb.InstanceEvidence, len(rows))
	for _, rr := range rows {
		rec := &pb.InstanceEvidence{ProposerId: p, SeqNum: seq, ClientRequest: ev.GetClientRequest()}
		var statuses []*pb.AttemptStatus
		commits := rowCommits(rr.row) // backed or not on their own, apart from their attempt's other messages
		for _, ra := range rr.row.Attempts {
			var msgs []any
			backed := true
			for kind, ds := range map[string][][]byte{KindPrepare: ra.Prepares, KindAccept: ra.Accepts, KindRank: ra.Ranks} {
				for _, d := range ds {
					m := byDigest[string(d)]
					if _, _, k, a := msgSlot(m); m == nil || k != kind || a != ra.Attempt {
						backed = false
					}
				}
			}
			if !backed {
				unbacked++
				continue
			}
			// Kind by kind, each slot in the reporter's order (the first ACCEPT of an attempt is the one it acted on).
			for _, ds := range [][][]byte{ra.Prepares, ra.Accepts, ra.Ranks} {
				for _, d := range ds {
					msgs = append(msgs, byDigest[string(d)])
				}
			}
			for _, m := range msgs {
				addMessage(rec, m)
			}
			if ra.Status != pb.Status_STATUS_UNSPECIFIED {
				statuses = append(statuses, &pb.AttemptStatus{Attempt: ra.Attempt, Status: ra.Status})
			}
		}
		for _, c := range commits {
			m := byDigest[string(c.digest)]
			if _, _, k, a := msgSlot(m); m == nil || k != KindCommit || a != c.attempt {
				unbacked++
				continue
			}
			addMessage(rec, m)
		}
		if k := len(statuses); k > 0 {
			rec.Attempt, rec.Status = statuses[k-1].Attempt, statuses[k-1].Status
			rec.Previous = statuses[:k-1]
		}
		slots[rr.reporter] = rec
	}
	return n.evaluateInstance(p, seq, slots, known), unbacked
}

// ── Disputed evidence: digest, store, lookup ─────────────────────────────────

// disputedDigest is what d_e binds a record's disputed evidence by:
// HashFields(MakePayload(Int64(n), MakePayload(d…), D(m)[, set…]) …), each
// set (attempt reports) MakePayload(Int32(a), MakePayload(d_PREPARE…),
// MakePayload(d_ACCEPT…), MakePayload(d_RANK…), MakePayload(d_COMMIT…)).
func disputedDigest(refs []*pb.DisputedRef) []byte {
	fields := make([][]byte, 0, len(refs))
	for _, r := range refs {
		f := [][]byte{crypto.Int64Bytes(r.GetSeqNum()), crypto.MakePayload(r.GetDigests()...), r.GetRequestDigest()}
		for _, set := range r.GetSets() { // attempt reports: the message set behind each (a, h); slot refs have none
			f = append(f, crypto.MakePayload(crypto.Int32Bytes(set.GetAttempt()), crypto.MakePayload(set.GetPrepares()...),
				crypto.MakePayload(set.GetAccepts()...), crypto.MakePayload(set.GetRanks()...), crypto.MakePayload(set.GetCommits()...)))
		}
		fields = append(fields, crypto.MakePayload(f...))
	}
	return crypto.HashFields(fields...)
}

// keptEvidence is the disputed evidence this node holds — gathered as
// leader, carried inline, fetched, or attached to a report — kept to evaluate
// and to answer GetEvidence: per instance, d(msg) → message, D(m) → m. Each
// message is kept once, after its check passed; nothing is pruned (disputes
// are rare).
type keptEvidence struct {
	msgs     map[instanceKey]map[string]any
	requests map[instanceKey]map[string]*pb.ClientRequest
	sets     map[instanceKey]map[setKey]keptSet // attempt reports: (attempt, h) → its messages and their digests (attemptrows.go)
}

// keepEvidenceLocked keeps item (checked) for its instance. n.ckpt.mu must be held.
func (n *Node) keepEvidenceLocked(d []byte, item any) {
	p, seq, _, _ := msgSlot(item)
	key := instanceKey{p, seq}
	if n.ckpt.evidence.msgs == nil {
		n.ckpt.evidence.msgs = make(map[instanceKey]map[string]any)
	}
	if n.ckpt.evidence.msgs[key] == nil {
		n.ckpt.evidence.msgs[key] = make(map[string]any)
	}
	n.ckpt.evidence.msgs[key][string(d)] = item
}

// keepRequestLocked keeps client request m (checked) for key. n.ckpt.mu must be held.
func (n *Node) keepRequestLocked(key instanceKey, dm []byte, m *pb.ClientRequest) {
	if n.ckpt.evidence.requests == nil {
		n.ckpt.evidence.requests = make(map[instanceKey]map[string]*pb.ClientRequest)
	}
	if n.ckpt.evidence.requests[key] == nil {
		n.ckpt.evidence.requests[key] = make(map[string]*pb.ClientRequest)
	}
	n.ckpt.evidence.requests[key][string(dm)] = m
}

// localMessage returns the proposer message of key with digest d this node
// holds — in its history or its kept evidence — or nil.
func (n *Node) localMessage(key instanceKey, d []byte) any {
	want := digest32(d)
	n.hist.mu.Lock()
	if rec := n.hist.recordLocked(key); rec != nil {
		for item, k := range rec.keys {
			if k == want {
				n.hist.mu.Unlock()
				return item
			}
		}
	}
	n.hist.mu.Unlock()
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	return n.ckpt.evidence.msgs[key][string(d)]
}

// localRequest returns the client request of key with digest dm this node
// holds — its record's, or kept — or nil.
func (n *Node) localRequest(key instanceKey, dm []byte) *pb.ClientRequest {
	if m := n.clientRequestFor(key, dm); m != nil {
		return m
	}
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	return n.ckpt.evidence.requests[key][string(dm)]
}

// checkEvidenceMsg checks one proposer message of evidence for (p, seq): of
// that instance, a proposer kind, and validly signed (PREPARE and
// ACCEPT/verification with their m).
func (n *Node) checkEvidenceMsg(p int32, seq int64, item any) error {
	mp, ms, kind, _ := msgSlot(item)
	if kind == "" || mp != p || ms != seq {
		return fmt.Errorf("not a proposer message of (%d, %d)", p, seq)
	}
	switch m := item.(type) {
	case *pb.PrepareRequest:
		_, err := n.verifyProposerPrepare(m)
		return err
	case *pb.AcceptRequest:
		_, err := n.verifyProposerAccept(m)
		return err
	case *pb.RankRequest:
		return n.verifyProposerRank(m)
	case *pb.CommitRequest:
		if _, err := protocolOf(m.MsgType, KindCommit); err != nil {
			return err
		}
		return n.verifyProposerSig(m.ProposerId, commitSignedPayload(m), m.ProposerSig)
	}
	return fmt.Errorf("not a proposer message")
}

// checkEvidenceRequest checks client request m against dm.
func (n *Node) checkEvidenceRequest(m *pb.ClientRequest, dm []byte) error {
	if m == nil || !bytes.Equal(ClientRequestDigest(m), dm) {
		return fmt.Errorf("not the client request %x", dm)
	}
	return n.verifyClientSignature(m)
}

// wantKey names one wanted item of an instance: a message or client request
// by its digest (attempt 0), or — attempt reports — the messages of an
// attempt that hash to h(n, attempt) = d.
type wantKey struct {
	attempt int32
	d       string
}

// wantSet is the items still wanted, by n.
type wantSet map[int64]map[wantKey]bool

// add marks item (seq, attempt, d) wanted.
func (w wantSet) add(seq int64, attempt int32, d []byte) {
	if w[seq] == nil {
		w[seq] = make(map[wantKey]bool)
	}
	w[seq][wantKey{attempt, string(d)}] = true
}

// takeProof keeps every message of proof that is evidence for p, of an
// instance and digest want names, checked; every client request of a wanted
// D(m); and every wanted attempt set (takeAttemptSets). It returns how many
// wanted items it took.
func (n *Node) takeProof(p int32, proof *pb.Proof, want wantSet) int {
	took := 0
	for _, ev := range proof.GetInstances() {
		if ev.GetProposerId() != p {
			continue
		}
		seq := ev.GetSeqNum()
		w := want[seq]
		if w == nil {
			continue
		}
		took += n.takeAttemptSets(p, ev, w)
		for _, m := range messagesOf(ev) {
			d := msgDigest(m)
			if !w[wantKey{0, string(d)}] || n.checkEvidenceMsg(p, seq, m) != nil {
				continue
			}
			n.ckpt.mu.Lock()
			n.keepEvidenceLocked(d, m)
			n.ckpt.mu.Unlock()
			delete(w, wantKey{0, string(d)})
			took++
		}
		if m := ev.GetClientRequest(); m != nil {
			dm := ClientRequestDigest(m)
			if w[wantKey{0, string(dm)}] && n.verifyClientSignature(m) == nil {
				n.ckpt.mu.Lock()
				n.keepRequestLocked(instanceKey{p, seq}, dm, m)
				n.ckpt.mu.Unlock()
				delete(w, wantKey{0, string(dm)})
				took++
			}
		}
	}
	return took
}

// ── Serving evidence (every node) ────────────────────────────────────────────

// GetEvidence answers a peer asking for proposer messages, or a client
// request, by digest: those this node holds, per instance, with the
// instance's client request whenever it holds one (a COMMIT needs it).
func (n *Node) GetEvidence(_ context.Context, req *pb.EvidenceRequest) (*pb.Proof, error) {
	return n.serveEvidence(req.GetProposerId(), req.GetItems()), nil
}

// serveEvidence is the Proof of items of proposer p this node holds.
func (n *Node) serveEvidence(p int32, items []*pb.EvidenceRef) *pb.Proof {
	out := &pb.Proof{}
	bySeq := make(map[int64]*pb.InstanceEvidence)
	for _, it := range items {
		key := instanceKey{p, it.GetSeqNum()}
		if it.GetCommit() { // the applied COMMIT with its m (and the verification answer)
			if ev := n.appliedEvidence(key); ev != nil {
				out.Instances = append(out.Instances, ev)
			}
			continue
		}
		if it.GetAttempt() != 0 { // attempt reports: one entry per set, so the asker can recompute its h
			if set := n.attemptSetFor(key, it.GetAttempt(), it.GetDigest()); set != nil {
				ev := &pb.InstanceEvidence{ProposerId: p, SeqNum: key.seq}
				for _, m := range set {
					addMessage(ev, m)
				}
				ev.ClientRequest, _ = n.evidenceRequest(key, ev)
				out.Instances = append(out.Instances, ev)
			}
			continue
		}
		ev := bySeq[key.seq]
		if ev == nil {
			ev = &pb.InstanceEvidence{ProposerId: p, SeqNum: key.seq}
		}
		if m := n.localMessage(key, it.GetDigest()); m != nil {
			addMessage(ev, m)
		} else if m := n.localRequest(key, it.GetDigest()); m != nil {
			ev.ClientRequest = m
		} else {
			continue
		}
		if ev.ClientRequest == nil {
			n.hist.mu.Lock()
			if rec := n.hist.recordLocked(key); rec != nil {
				ev.ClientRequest = rec.ev.ClientRequest
			}
			n.hist.mu.Unlock()
		}
		if bySeq[key.seq] == nil {
			bySeq[key.seq] = ev
			out.Instances = append(out.Instances, ev)
		}
	}
	return out
}

// proofReqPayload: MakePayload(msg_type, Int64(v), Int64(e), Int32(p), Int64(cp),
// HashFields(MakePayload(Int64(n), d) …), Int32(ℓ)).
func proofReqPayload(r *pb.ProofReq) []byte {
	items := make([][]byte, 0, len(r.GetItems()))
	for _, it := range r.GetItems() {
		items = append(items, crypto.MakePayload(crypto.Int64Bytes(it.GetSeqNum()), it.GetDigest()))
	}
	return crypto.MakePayload([]byte(r.GetMsgType()), crypto.Int64Bytes(int64(r.GetView())),
		crypto.Int32Bytes(r.GetProposerId()), crypto.Int64Bytes(r.GetCp()), crypto.HashFields(items...), crypto.Int32Bytes(r.GetLeaderId()))
}

// ProofRequest answers the epoch leader's PROOF-REQ with the PROOF of the
// items this node holds. (It no longer extends the epoch progress timer: in
// digest modes every epoch timeout includes t_proof, EpochTimeout.)
func (n *Node) ProofRequest(_ context.Context, r *pb.ProofReq) (*pb.Proof, error) {
	if _, err := protocolOf(r.GetMsgType(), KindProofReq); err != nil {
		return nil, err
	}
	if leader := n.leaderOf(r.GetView()); r.GetLeaderId() != leader {
		return nil, fmt.Errorf("sent by node %d, the leader of view %d is node %d", r.GetLeaderId(), r.GetView(), leader)
	}
	pub, err := n.pubKeyFor(r.GetLeaderId())
	if err != nil {
		return nil, err
	}
	if !n.verify(pub, proofReqPayload(r), r.GetSignature()) {
		return nil, fmt.Errorf("invalid leader signature")
	}
	return n.serveEvidence(r.GetProposerId(), r.GetItems()), nil
}

// ── Leader: gathering the disputed evidence ──────────────────────────────────

// proofReask is how often the leader asks again for disputed evidence still
// missing, within t_proof.
const proofReask = 250 * time.Millisecond

// gathered is the evidence the leader gathered for one CQ's disputes: the
// record's refs and the messages, one InstanceEvidence per disputed instance.
type gathered struct {
	cp       int64
	done     bool
	complete bool // every named item backed, or every peer answered without the rest
	refs     []*pb.DisputedRef
	evidence []*pb.InstanceEvidence
}

// gatheredFor returns the evidence gathered for the CQ of (p, cp) with
// digest dcq, starting the gathering (in the background, re-running
// maybePropose when done) if none was started; nil until it is done. An
// incomplete gathering is handed out once: the next proposal of this CQ
// gathers again — what it got is kept evidence by then, found locally, so
// only what is still missing is asked for.
func (n *Node) gatheredFor(op *checkpointOp, dcq []byte, disputes []disputedInstance, view uint64) *gathered {
	n.ckpt.mu.Lock()
	byD := n.ckpt.gather[op.p]
	if byD == nil {
		byD = make(map[string]*gathered)
		n.ckpt.gather[op.p] = byD
	}
	g := byD[string(dcq)]
	if g != nil {
		done := g.done
		if done && !g.complete {
			delete(byD, string(dcq))
		}
		n.ckpt.mu.Unlock()
		if done {
			return g
		}
		return nil
	}
	g = &gathered{cp: op.cp}
	byD[string(dcq)] = g
	n.ckpt.mu.Unlock()
	go func() {
		refs, evidence, complete := n.gatherDisputed(op, disputes, view)
		n.ckpt.mu.Lock()
		g.refs, g.evidence, g.complete, g.done = refs, evidence, complete, true
		n.ckpt.mu.Unlock()
		n.maybePropose()
	}()
	return nil
}

// gatherDisputed collects, for every disputed instance of op, the messages
// its rows name: from this node's history, its kept evidence and the CQ's
// attached records; what is still missing is asked of every node with a
// signed PROOF-REQ, then again every proofReask, until all is in or t_proof
// runs out. A digest nobody backs is left out (its rows are unbacked). It
// returns the record's refs and inline evidence, ascending by n, and whether
// the gathering is complete: nothing unbacked, or every peer answered
// without it (nobody reachable holds it, so asking again can't back it).
func (n *Node) gatherDisputed(op *checkpointOp, disputes []disputedInstance, view uint64) ([]*pb.DisputedRef, []*pb.InstanceEvidence, bool) {
	if n.attemptReports() {
		return n.gatherAttemptDisputed(op, disputes)
	}
	start := time.Now()
	for _, r := range op.cq { // a self_conflict row's record came with its report
		n.takeAttached(op.p, r)
	}
	want := make(wantSet) // seq → digest → still missing
	var items []*pb.EvidenceRef
	for _, di := range disputes {
		for _, d := range di.verdict.named {
			if n.localMessage(instanceKey{op.p, di.seq}, d) != nil {
				continue
			}
			want.add(di.seq, 0, d)
			items = append(items, &pb.EvidenceRef{SeqNum: di.seq, Digest: d})
		}
	}
	asked := len(items)
	answered := false // some round got an answer from every peer
	if asked > 0 {
		pr := &pb.ProofReq{MsgType: MsgType(KindProofReq, checkpointProtocol), View: view, ProposerId: op.p, Cp: op.cp, Items: items, LeaderId: n.id}
		pr.Signature = crypto.Sign(n.privKey, proofReqPayload(pr))
		deadline := start.Add(n.cfg.Consensus.ProofGrace())
		answered = n.askEvidence(op.p, want, deadline, func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Proof, error) {
			return pc.ProofRequest(ctx, pr)
		})
		for missingCount(want) > 0 && time.Now().Before(deadline) {
			select {
			case <-n.stop:
				return nil, nil, false
			case <-time.After(min(proofReask, time.Until(deadline))):
			}
			req := &pb.EvidenceRequest{ProposerId: op.p, Items: missingItems(want)}
			if n.askEvidence(op.p, want, deadline, func(ctx context.Context, pc pb.PBFTNodeClient) (*pb.Proof, error) {
				return pc.GetEvidence(ctx, req)
			}) {
				answered = true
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
		for _, d := range di.verdict.named {
			m := n.localMessage(key, d)
			if m == nil {
				unbacked++
				continue
			}
			addMessage(ev, m)
			ref.Digests = append(ref.Digests, d)
		}
		if m, dm := n.evidenceRequest(key, ev); m != nil {
			ev.ClientRequest, ref.RequestDigest = m, dm
		}
		refs = append(refs, ref)
		evidence = append(evidence, ev)
	}
	n.telProof(op.p, op.cp, len(disputes), asked, time.Since(start))
	nodeLog.Printf("[node %d] EPOCH: proposer %d cp %d: %d disputed instance(s), %d item(s) asked, %d never backed",
		n.id, op.p, op.cp, len(disputes), asked, unbacked)
	return refs, evidence, unbacked == 0 || answered
}

// trimAttached is r with its unsigned parts cut to what its signed rows
// commit to, before it is stored: per self_conflict row at most one
// attachment, of that row's sequence and r's proposer, holding only the
// messages the row names (attachedFor) and no unknown fields. Junk that a
// Byzantine reporter, or a peer serving the report, attached is dropped. r is
// not modified; the signed fields are r's, so D(report) is unchanged.
func (n *Node) trimAttached(r *pb.CheckpointReport) *pb.CheckpointReport {
	if len(r.Evidence) == 0 && len(r.ProtoReflect().GetUnknown()) == 0 {
		return r
	}
	conflicts := make(map[int64]*pb.ReportRow) // n → its self_conflict row, until an attachment is taken for it
	for _, row := range r.Rows {
		if row.SelfConflict {
			conflicts[row.SeqNum] = row
		}
	}
	out := &pb.CheckpointReport{
		MsgType:    r.MsgType,
		ProposerId: r.ProposerId,
		Cp:         r.Cp,
		ReporterId: r.ReporterId,
		Instances:  r.Instances,
		Signature:  r.Signature,
		Rows:       r.Rows,
	}
	for _, ev := range r.Evidence {
		row := conflicts[ev.GetSeqNum()]
		if row == nil || ev.GetProposerId() != r.ProposerId {
			continue
		}
		delete(conflicts, ev.GetSeqNum()) // one attachment per row
		if kept := n.attachedFor(r.ProposerId, row, ev); kept != nil {
			out.Evidence = append(out.Evidence, kept)
		}
	}
	return out
}

// attachedFor is ev, the attachment of self_conflict row, cut to what the row
// signs — optimistic reports: each message whose d(msg) the row names in a slot of
// its kind and attempt; attempt reports: each attempt's messages, only if
// they hash to that attempt's h — and the client request whose d_m an attempt
// names; nil if nothing is left.
func (n *Node) attachedFor(p int32, row *pb.ReportRow, ev *pb.InstanceEvidence) *pb.InstanceEvidence {
	digest := make(map[any][]byte)     // each message of (p, n) → its d(msg), computed once
	byAttempt := make(map[int32][]any) // distinct messages of (p, n) by attempt
	seen := make(map[string]bool)
	for _, m := range messagesOf(ev) {
		mp, ms, _, a := msgSlot(m)
		if mp != p || ms != row.SeqNum {
			continue
		}
		d := msgDigest(m)
		if seen[string(d)] {
			continue
		}
		seen[string(d)] = true
		digest[m] = d
		byAttempt[a] = append(byAttempt[a], m)
	}
	keep := make(map[any]bool)
	for _, ra := range row.Attempts {
		msgs := byAttempt[ra.Attempt]
		if n.attemptReports() {
			if len(msgs) > 0 && bytes.Equal(attemptDigest(msgs, func(m any) []byte { return digest[m] }), ra.Digest) {
				for _, m := range msgs {
					keep[m] = true
				}
			}
			continue
		}
		named := make(map[string]string) // d(msg) → the kind of the slot naming it
		for kind, ds := range map[string][][]byte{KindPrepare: ra.Prepares, KindAccept: ra.Accepts, KindRank: ra.Ranks, KindCommit: ra.Commits} {
			for _, d := range ds {
				named[string(d)] = kind
			}
		}
		for _, m := range msgs {
			if _, _, kind, _ := msgSlot(m); named[string(digest[m])] == kind {
				keep[m] = true
			}
		}
	}
	out := &pb.InstanceEvidence{ProposerId: p, SeqNum: row.SeqNum}
	for _, m := range messagesOf(ev) { // in the attachment's order
		if keep[m] {
			addMessage(out, m)
		}
	}
	if m := ev.GetClientRequest(); m != nil {
		dm := ClientRequestDigest(m)
		for _, ra := range row.Attempts {
			if bytes.Equal(ra.RequestDigest, dm) {
				out.ClientRequest = m
				break
			}
		}
	}
	if len(keep) == 0 && out.ClientRequest == nil {
		return nil
	}
	return out
}

// takeAttached keeps the messages of r's attached records (self_conflict
// rows) that its rows name and that check out.
func (n *Node) takeAttached(p int32, r *pb.CheckpointReport) {
	if len(r.Evidence) == 0 {
		return
	}
	want := make(wantSet)
	for _, row := range r.Rows {
		if !row.SelfConflict {
			continue
		}
		if n.attemptReports() {
			for _, ra := range row.Attempts {
				want.add(row.SeqNum, ra.Attempt, ra.Digest)
			}
			continue
		}
		for _, d := range namedDigests([]reporterRow{{r.ReporterId, row}}) {
			want.add(row.SeqNum, 0, d)
		}
	}
	n.takeProof(p, &pb.Proof{Instances: r.Evidence}, want)
}

// evidenceRequest is the client request the evidence of key carries: the
// one the first of ev's messages (by attempt, then kind) names by d_m, if
// this node holds it — attached to a message, in its record or kept — and
// its D(m).
func (n *Node) evidenceRequest(key instanceKey, ev *pb.InstanceEvidence) (*pb.ClientRequest, []byte) {
	msgs := messagesOf(ev)
	if len(msgs) == 0 {
		return nil, nil
	}
	sort.SliceStable(msgs, func(i, j int) bool {
		_, _, ki, ai := msgSlot(msgs[i])
		_, _, kj, aj := msgSlot(msgs[j])
		if ai != aj {
			return ai < aj
		}
		return kindOrder[ki] < kindOrder[kj]
	})
	var dm []byte
	switch m := msgs[0].(type) {
	case *pb.PrepareRequest:
		dm = m.RequestDigest
	case *pb.AcceptRequest:
		dm = m.RequestDigest
	case *pb.RankRequest:
		dm = m.RequestDigest
	case *pb.CommitRequest:
		dm = m.RequestDigest
	}
	for _, it := range msgs {
		var m *pb.ClientRequest
		switch x := it.(type) {
		case *pb.PrepareRequest:
			m = x.ClientRequest
		case *pb.AcceptRequest:
			m = x.ClientRequest
		}
		if m != nil && bytes.Equal(ClientRequestDigest(m), dm) {
			return m, dm
		}
	}
	if m := n.localRequest(key, dm); m != nil {
		return m, dm
	}
	return nil, nil
}

// askEvidence asks every peer at once (ask), until deadline, and keeps what
// the answers back of want. It reports whether every peer answered (or
// nothing is missing any more).
func (n *Node) askEvidence(p int32, want wantSet, deadline time.Time, ask func(context.Context, pb.PBFTNodeClient) (*pb.Proof, error)) bool {
	type answer struct{ proof *pb.Proof }
	out := make(chan answer, len(n.peers))
	for _, id := range sortedIDs(n.peers) {
		go func(pc pb.PBFTNodeClient) {
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			proof, err := ask(ctx, pc)
			if err != nil {
				proof = nil
			}
			out <- answer{proof}
		}(n.peers[id])
	}
	all := true
	for range n.peers {
		if a := <-out; a.proof != nil {
			n.takeProof(p, a.proof, want)
		} else {
			all = false
		}
		if missingCount(want) == 0 {
			return true // the rest finish in the background
		}
	}
	return all
}

// missingCount is how many items want still lacks.
func missingCount(want wantSet) int {
	c := 0
	for _, w := range want {
		c += len(w)
	}
	return c
}

// missingItems lists want's items still missing, by n, then attempt, then digest.
func missingItems(want wantSet) []*pb.EvidenceRef {
	seqs := make([]int64, 0, len(want))
	for s := range want {
		seqs = append(seqs, s)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	var out []*pb.EvidenceRef
	for _, s := range seqs {
		keys := make([]wantKey, 0, len(want[s]))
		for k := range want[s] {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].attempt != keys[j].attempt {
				return keys[i].attempt < keys[j].attempt
			}
			return keys[i].d < keys[j].d
		})
		for _, k := range keys {
			out = append(out, &pb.EvidenceRef{SeqNum: s, Digest: []byte(k.d), Attempt: k.attempt})
		}
	}
	return out
}

// ── Replica: the record's disputed evidence ──────────────────────────────────

// checkDisputedShape checks, in slot mode, that op's record carries evidence
// refs for exactly the instances its rows dispute, ascending, each naming
// distinct digests in ascending order that some row of the instance names.
func (n *Node) checkDisputedShape(op *checkpointOp) error {
	if n.attemptReports() {
		return n.checkAttemptDisputedShape(op)
	}
	I := n.interval()
	for _, r := range op.cq {
		if int64(len(r.Rows)) != I || len(r.Instances) > 0 {
			return fmt.Errorf("the report of node %d is not a optimistic report of %d rows", r.ReporterId, I)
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
		named := make(map[string]bool, len(di.verdict.named))
		for _, d := range di.verdict.named {
			named[string(d)] = true
		}
		for j, d := range ref.GetDigests() {
			if j > 0 && bytes.Compare(d, ref.Digests[j-1]) <= 0 {
				return fmt.Errorf("the evidence digests of n=%d are not ascending", di.seq)
			}
			if !named[string(d)] {
				return fmt.Errorf("the record carries a message for n=%d that no row names", di.seq)
			}
		}
	}
	return nil
}

// resolveDisputed fills in the evidence hdr's refs name: from inline (the
// E-PRE-PREPARE's messages, each checked and kept), this node's history, or
// its kept evidence. missing is what it has nowhere. An inline message no
// ref names, or one that doesn't check out, refuses the record.
func (n *Node) resolveDisputed(hdr *pb.EpochRecord, inline []*pb.InstanceEvidence) (map[int64]*pb.InstanceEvidence, []*pb.EvidenceRef, error) {
	p := hdr.GetProposerId()
	if len(hdr.GetDisputed()) == 0 {
		if len(inline) > 0 {
			return nil, nil, fmt.Errorf("the record carries evidence it names no ref for")
		}
		return nil, nil, nil
	}
	refs := make(map[int64]*pb.DisputedRef, len(hdr.Disputed))
	for _, ref := range hdr.Disputed {
		refs[ref.GetSeqNum()] = ref
	}
	for _, ev := range inline {
		ref := refs[ev.GetSeqNum()]
		if ref == nil || ev.GetProposerId() != p {
			return nil, nil, fmt.Errorf("the record carries evidence for n=%d it names no ref for", ev.GetSeqNum())
		}
		named := make(map[string]bool, len(ref.Digests))
		for _, d := range ref.Digests {
			named[string(d)] = true
		}
		for _, m := range messagesOf(ev) {
			d := msgDigest(m)
			if !named[string(d)] {
				return nil, nil, fmt.Errorf("the record carries a message for n=%d its ref doesn't name", ev.GetSeqNum())
			}
			if n.localMessage(instanceKey{p, ev.GetSeqNum()}, d) != nil {
				continue
			}
			if err := n.checkEvidenceMsg(p, ev.GetSeqNum(), m); err != nil {
				return nil, nil, fmt.Errorf("inline evidence for n=%d: %w", ev.GetSeqNum(), err)
			}
			n.ckpt.mu.Lock()
			n.keepEvidenceLocked(d, m)
			n.ckpt.mu.Unlock()
		}
		if m := ev.GetClientRequest(); m != nil && len(ref.RequestDigest) > 0 {
			if err := n.checkEvidenceRequest(m, ref.RequestDigest); err == nil {
				n.ckpt.mu.Lock()
				n.keepRequestLocked(instanceKey{p, ev.GetSeqNum()}, ref.RequestDigest, m)
				n.ckpt.mu.Unlock()
			}
		}
	}
	out := make(map[int64]*pb.InstanceEvidence, len(hdr.Disputed))
	var missing []*pb.EvidenceRef
	for _, ref := range hdr.Disputed {
		key := instanceKey{p, ref.GetSeqNum()}
		ev := &pb.InstanceEvidence{ProposerId: p, SeqNum: key.seq}
		for _, d := range ref.GetDigests() {
			if m := n.localMessage(key, d); m != nil {
				addMessage(ev, m)
			} else {
				missing = append(missing, &pb.EvidenceRef{SeqNum: key.seq, Digest: d})
			}
		}
		if dm := ref.GetRequestDigest(); len(dm) > 0 {
			if m := n.localRequest(key, dm); m != nil {
				ev.ClientRequest = m
			} else {
				missing = append(missing, &pb.EvidenceRef{SeqNum: key.seq, Digest: dm})
			}
		}
		out[key.seq] = ev
	}
	if len(missing) > 0 {
		return nil, missing, nil
	}
	return out, nil, nil
}

// fetchEvidence asks first, then every other peer, for the evidence missing
// names (GetEvidence), keeping what checks out. It reports whether all was found.
func (n *Node) fetchEvidence(p int32, missing []*pb.EvidenceRef, first []int32) bool {
	want := make(wantSet)
	for _, it := range missing {
		want.add(it.SeqNum, it.Attempt, it.Digest)
	}
	order := append([]int32(nil), first...)
	order = append(order, sortedIDs(n.peers)...)
	asked := make(map[int32]bool)
	for _, id := range order {
		pc, ok := n.peers[id]
		if missingCount(want) == 0 {
			break
		}
		if !ok || asked[id] {
			continue
		}
		asked[id] = true
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		proof, err := pc.GetEvidence(ctx, &pb.EvidenceRequest{ProposerId: p, Items: missingItems(want)})
		cancel()
		if err == nil {
			n.takeProof(p, proof, want)
		}
	}
	if c := missingCount(want); c > 0 {
		nodeLog.Printf("[node %d] EPOCH: %d disputed evidence item(s) of proposer %d found at no peer", n.id, c, p)
		return false
	}
	return true
}

// fillEvidenceLater fetches, in the background, the disputed evidence pp's
// record names that this node lacks — the leader first — and processes pp
// again. One fill per record runs at a time; a fill that finds no source
// just ends (the epoch progress timer covers a leader that withholds it).
func (n *Node) fillEvidenceLater(pp *pb.PrePrepare, hdr *pb.EpochRecord, missing []*pb.EvidenceRef) {
	key := string(pp.Digest)
	n.ckpt.mu.Lock()
	if n.ckpt.evFilling[key] {
		n.ckpt.mu.Unlock()
		return
	}
	n.ckpt.evFilling[key] = true
	n.ckpt.mu.Unlock()
	go func() {
		ok := n.fetchEvidence(hdr.GetProposerId(), missing, []int32{pp.LeaderId})
		n.ckpt.mu.Lock()
		delete(n.ckpt.evFilling, key)
		n.ckpt.mu.Unlock()
		if !ok {
			return
		}
		if err := n.onPrePrepare(pp); err != nil {
			nodeLog.Printf("[node %d] EPOCH: E-PRE-PREPARE e=%d refused once its evidence was filled in: %v", n.id, pp.Epoch, err)
			n.logEpochReject(KindPrePrepare, pp.GetLeaderId(), pp.GetView(), pp.GetEpoch(), err)
		}
	}()
}

// ── Absorb (slot) ────────────────────────────────────────────────────────────

// absorbRows is absorbCertified for a slot quorum (common §7.1): the
// disputed instances' evidence the record carried is folded in as today,
// and for every committed instance whose COMMIT this node lacks, that COMMIT
// is fetched by its digest (GetEvidence) and applied — in the background
// when there is any to fetch; p's certified position moves once that is done.
func (n *Node) absorbRows(op *checkpointOp) {
	I := n.interval()
	memo := n.sigMemoFor(op.p, op.cp)
	type fetch struct {
		key instanceKey
		d   []byte
	}
	var fetches []fetch
	for i := int64(0); i < I; i++ {
		key := instanceKey{op.p, op.cp - I + 1 + i}
		ci := op.instances[i]
		switch {
		case ci.msgs != nil:
			n.foldInstance(key, ci, memo)
		case ci.commitDigest != nil && n.localMessageInHistory(key, ci.commitDigest) == nil:
			fetches = append(fetches, fetch{key, ci.commitDigest})
		}
	}
	finish := func() {
		for i := int64(0); i < I; i++ {
			n.finalizeFetched(instanceKey{op.p, op.cp - I + 1 + i})
		}
		n.moveCertified(op)
	}
	if len(fetches) == 0 {
		finish()
		return
	}
	go func() {
		for _, f := range fetches {
			n.fetchCertifiedCommit(f.key, f.d)
		}
		finish()
	}()
}

// localMessageInHistory is localMessage, in the history only.
func (n *Node) localMessageInHistory(key instanceKey, d []byte) any {
	want := digest32(d)
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		for item, k := range rec.keys {
			if k == want {
				return item
			}
		}
	}
	return nil
}

// fetchCertifiedCommit asks key's proposer, then every peer, for the
// certified COMMIT of key with digest d and applies it (absorb: verified,
// validated against the client request that comes with it).
func (n *Node) fetchCertifiedCommit(key instanceKey, d []byte) {
	for _, id := range n.askOrder(key.proposer) {
		pc, ok := n.peers[id]
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), epochSendTimeout)
		proof, err := pc.GetEvidence(ctx, &pb.EvidenceRequest{ProposerId: key.proposer, Items: []*pb.EvidenceRef{{SeqNum: key.seq, Digest: d}}})
		cancel()
		if err != nil {
			continue
		}
		for _, ev := range proof.GetInstances() {
			if ev.GetProposerId() != key.proposer || ev.GetSeqNum() != key.seq {
				continue
			}
			for _, c := range ev.GetCommits() {
				if !bytes.Equal(msgDigest(c), d) {
					continue
				}
				if n.absorb(key, &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq, ClientRequest: ev.GetClientRequest(), Commits: []*pb.CommitRequest{c}}) {
					return
				}
			}
		}
	}
	nodeLog.Printf("[node %d] CHECKPOINT: certified COMMIT of proposer %d seq %d found at no peer", n.id, key.proposer, key.seq)
}

// inlineBytes is the encoded size of a record's inline evidence.
func inlineBytes(er *pb.EpochRecord) int64 {
	var b int64
	for _, ev := range er.GetEvidence() {
		b += int64(proto.Size(ev))
	}
	return b
}
