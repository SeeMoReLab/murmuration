package node

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file turns the evidence of one instance (p, n) — what each of the
// 2f+1 reporters of a checkpoint quorum holds for it — into its outcome,
// rewards and penalties. There is no merged union: the reports are kept
// whole, and evaluateInstance reads every reporter's record, keyed by
// reporter. A record's status is attributed to the reporter whose report
// carries (and signs) it. It is deterministic: it depends only on the
// records, the PKI, the cluster config and the pure validator, which every
// node shares, so every node evaluating the same quorum derives the same
// result. nextEpoch (checkpoint.go) applies it at a certified epoch.
//
// An instance may have several attempts a = 1, 2, … (a proposer re-running a
// request under the same (p, n), request_handler.go); every signed message
// carries its a. The evaluation reads them in a canonical order: reporters by
// ascending id, then (after dedupe) messages by ascending a and kind
// (PREPARE, ACCEPT, RANK, COMMIT), and every map through sorted keys.
//
// PR penalties at most once per (offender, instance); SQ penalties at most
// once per (offender, instance, attempt):
//
//   - PR, proposer equivocation: two validly signed proposer messages of one
//     kind in one attempt of (p, n) that differ; two COMMITs for (p, n),
//     whatever their attempts; attempts disagreeing on the instance
//     (protocol, d_m); or two ES within one attempt. However many conflicting
//     messages, one penalty.
//   - PR, replica equivocation: two validly signed PREPARED in one attempt,
//     or RANKED over the same D(C), by one node, that differ. (A node
//     contradicting itself about its status would have to sign two reports
//     for one interval — the report-mismatch check, checkReportsAgainstCQ.)
//   - PR, ranking aggregation lie: an authentic COMMIT/ranking whose P_agg
//     misstates the weights the ES L signs certifies (wrong aggregation), or
//     whose d_s is not the answer of the winner that aggregating its own L
//     over C with those weights gives (checkCommitOutcome).
//   - SQ (the instance's family), wrong answer / wrong selection, per
//     attempt: ≥ f+1 distinct reporters hold WRONG_ANSWER / WRONG_SELECTION
//     for attempt a against the same proposer ACCEPT — the first ACCEPT of
//     attempt a in each one's record, the one it acted on — whether or not a
//     later attempt committed. f+1 means at least one refusal is honest, so
//     the f Byzantine nodes alone can't frame an honest proposer (a wrong
//     selection is not re-checked against C: the honest refuser already
//     re-ranked it). MISMATCH and PARTIAL never count.
//
// Messages that fail verification are ignored: nobody can fabricate a proof
// against a node it cannot forge the signature of.

// penalty tracks.
const (
	trackPR = "PR"
	trackSQ = "SQ"
)

// offense is one penalty evaluateInstance found.
type offense struct {
	track    string // trackPR | trackSQ
	offender int32  // the node penalized
	attempt  int32  // the attempt an SQ penalty is for; 0 for PR (once per instance)
	reason   string // human-readable, for logs and tests
}

// instanceOutcome is evaluateInstance's result for one (p, n).
type instanceOutcome struct {
	committed bool                         // whether some record holds a valid COMMIT (else the instance aborted)
	commit    *pb.CommitRequest            // the COMMIT rewards come from; nil unless committed
	commitM   *pb.ClientRequest            // the client request commit's d_m names, from the reports (verified); nil if none holds it
	msgs      []signedMsg                  // every distinct verified proposer message, COMMITs included, in canonical order (absorbCertified folds them in)
	requests  map[string]*pb.ClientRequest // D(m) → every verified client request the reports hold
	family    string                       // the instance's application family
	prRewards map[int32]float64            // participation rewards (committed only)
	sqRewards map[int32]float64            // solution-quality rewards (committed only)
	prPenalty map[int32]float64            // node → PR penalty
	sqPenalty map[int32]float64            // node → SQ penalty, in family
	offenses  []offense                    // every penalty, deduped per (track, offender)
	proposerM *pb.ClientRequest            // the client request the instance's d_m names, if the reports hold it
	protocol  config.ConsensusMode         // from the proposer's signed messages
}

// penalize records one offense, once per (track, offender).
func (o *instanceOutcome) penalize(track string, offender int32, reason string) {
	o.penalizeAttempt(track, offender, 0, reason)
}

// penalizeAttempt records one offense, once per (track, offender, attempt).
func (o *instanceOutcome) penalizeAttempt(track string, offender int32, attempt int32, reason string) {
	for _, x := range o.offenses {
		if x.track == track && x.offender == offender && x.attempt == attempt {
			return
		}
	}
	o.offenses = append(o.offenses, offense{track: track, offender: offender, attempt: attempt, reason: reason})
	switch track {
	case trackPR:
		o.prPenalty[offender] += repPenaltyViolation
	case trackSQ:
		o.sqPenalty[offender] += repPenaltyViolation
	}
}

// signedMsg is one verified proposer message of the instance, reduced to what
// the equivocation check compares.
type signedMsg struct {
	kind     string
	digest   []byte
	protocol config.ConsensusMode
	dm       []byte // d_m it signs
	epoch    uint64 // the e it signs
	attempt  int32  // the attempt of (p, n) it belongs to
	item     any    // the message itself (*pb.PrepareRequest, *pb.AcceptRequest, *pb.RankRequest, *pb.CommitRequest), verified
}

// kindOrder is the canonical order of proposer message kinds within one
// attempt.
var kindOrder = map[string]int{KindPrepare: 0, KindAccept: 1, KindRank: 2, KindCommit: 3}

// authorAttempt keys a replica's evidence by author and attempt: two PREPARED
// of one author are equivocation only within one attempt.
type authorAttempt struct {
	author  int32
	attempt int32
}

// reporterStatuses returns ev's status per attempt: its latest attempt's and
// every earlier one's.
func reporterStatuses(ev *pb.InstanceEvidence) map[int32]pb.Status {
	out := make(map[int32]pb.Status, 1+len(ev.Previous))
	for _, prev := range ev.Previous {
		out[attemptOf(prev.Attempt)] = prev.Status
	}
	out[attemptOf(ev.Attempt)] = ev.Status
	return out
}

// evaluateInstance judges instance (p, seq) from slots: each reporter of the
// checkpoint quorum → its own record of the instance, status included.
// known (nil: check everything) is what this node already verified for the
// instance — its record's marks and the interval's memo: only ed25519 calls
// those cover are skipped, so the outcome is the same either way.
func (n *Node) evaluateInstance(p int32, seq int64, slots map[int32]*pb.InstanceEvidence, known *verifiedInfo) instanceOutcome {
	out := instanceOutcome{
		prPenalty: make(map[int32]float64),
		sqPenalty: make(map[int32]float64),
	}

	// ── Collect every verified item across all slots, deduped ────────────────
	var (
		msgs        []signedMsg                              // every distinct verified proposer message
		seenMsg     = make(map[string]bool)                  // kind + digest, for dedupe
		accepts     []*pb.AcceptRequest                      // distinct verified ACCEPTs, of every attempt
		commits     []*pb.CommitRequest                      // distinct authentic COMMITs whose outcome checks out
		wrongAgg    []*pb.CommitRequest                      // authentic ranking COMMITs whose P_agg misstates the ES's weights
		lies        []*pb.CommitRequest                      // authentic ranking COMMITs whose d_s is not their aggregation's winner
		candidates  = make(map[authorAttempt][]*pb.Prepared) // (author, attempt) → distinct verified candidates seen anywhere
		rankings    = make(map[int32][]*pb.Ranked)           // author → distinct verified rankings seen anywhere
		statuses    = make(map[int32]map[int32]pb.Status)    // attempt → reporter → its status for that attempt
		firstAccept = make(map[int32]map[int32][]byte)       // attempt → reporter → signed-payload digest of the first valid ACCEPT of that attempt in its record (the one it acted on)
	)
	requests := n.reportedRequests(p, seq, slots, known) // D(m) → m, every client-signed request the reports hold
	addMsg := func(m signedMsg) bool {
		k := m.kind + "\x00" + string(m.digest)
		if seenMsg[k] {
			return false
		}
		seenMsg[k] = true
		msgs = append(msgs, m)
		return true
	}
	for _, reporter := range sortedIDs(slots) {
		ev := slots[reporter]
		if ev == nil || ev.ProposerId != p || ev.SeqNum != seq {
			continue
		}
		for a, st := range reporterStatuses(ev) {
			if statuses[a] == nil {
				statuses[a] = make(map[int32]pb.Status)
			}
			statuses[a][reporter] = st
		}
		for _, req := range ev.Prepares {
			if req.ProposerId != p || req.SeqNum != seq {
				continue
			}
			if protocol, digest, err := n.verifyProposerPrepareKnown(req, known); err == nil {
				addMsg(signedMsg{KindPrepare, digest, protocol, req.RequestDigest, req.Epoch, attemptOf(req.Attempt), req})
			}
		}
		for _, req := range ev.Accepts {
			if req.ProposerId != p || req.SeqNum != seq {
				continue
			}
			if protocol, _, digest, err := n.verifyProposerAcceptPartsKnown(req, known); err == nil { // digest: this ACCEPT's signed payload
				a := attemptOf(req.Attempt) // the attempt it belongs to
				if firstAccept[a] == nil {
					firstAccept[a] = make(map[int32][]byte)
				}
				if firstAccept[a][reporter] == nil {
					firstAccept[a][reporter] = digest
				}
				if addMsg(signedMsg{KindAccept, digest, protocol, req.RequestDigest, req.Epoch, a, req}) {
					accepts = append(accepts, req)
				}
				n.collectCandidates(req.Candidates, roundRef{protocol, p, seq, req.RequestDigest, req.Epoch, a}, candidates, known)
			}
		}
		for _, req := range ev.Ranks {
			if req.ProposerId != p || req.SeqNum != seq {
				continue
			}
			if _, digest, err := n.verifyProposerRankPartsKnown(req, known); err == nil {
				a := attemptOf(req.Attempt) // the attempt it belongs to
				addMsg(signedMsg{KindRank, digest, config.ModeRanking, req.RequestDigest, req.Es.GetEpoch(), a, req})
				n.collectCandidates(req.Candidates, roundRef{config.ModeRanking, p, seq, req.RequestDigest, req.Es.GetEpoch(), a}, candidates, known)
			}
		}
		for _, req := range ev.Commits {
			if req.ProposerId != p || req.SeqNum != seq {
				continue
			}
			protocol, digest, err := n.validateCommitDigest(req, requests[string(req.RequestDigest)], known) // a COMMIT carries no m; the reports' m for its d_m
			if err != nil {
				continue
			}
			a := attemptOf(req.Attempt) // the attempt that committed
			if !addMsg(signedMsg{KindCommit, digest, protocol, req.RequestDigest, req.Epoch, a, req}) {
				continue
			}
			switch err := checkCommitOutcome(req, protocol); {
			case errors.Is(err, errWrongAggregation):
				wrongAgg = append(wrongAgg, req)
			case err != nil:
				lies = append(lies, req)
			default:
				commits = append(commits, req)
			}
			ref := roundRef{protocol, p, seq, req.RequestDigest, req.Epoch, a}
			n.collectCandidates(req.Candidates, ref, candidates, known)
			for _, r := range req.Rankings {
				rankings[r.NodeId] = appendDistinctRanking(rankings[r.NodeId], r)
			}
		}
	}
	if len(msgs) == 0 {
		return out // nothing verifiable for this instance
	}
	// Canonical order: by attempt, then kind; reporter order within that.
	sort.SliceStable(msgs, func(i, j int) bool {
		if msgs[i].attempt != msgs[j].attempt {
			return msgs[i].attempt < msgs[j].attempt
		}
		return kindOrder[msgs[i].kind] < kindOrder[msgs[j].kind]
	})
	out.protocol = msgs[0].protocol
	out.family = applicationFamily(out.protocol)
	out.proposerM = requests[string(msgs[0].dm)]
	out.msgs, out.requests = msgs, requests

	// ── Proposer equivocation (PR) ────────────────────────────────────────────
	if reason := proposerConflict(msgs); reason != "" {
		out.penalize(trackPR, p, "proposer equivocation: "+reason)
	}

	// ── Ranking aggregation lie (PR) ──────────────────────────────────────────
	if len(wrongAgg) > 0 {
		out.penalize(trackPR, p, "ranking COMMIT's P_agg is not the reputation its ES certifies (wrong aggregation weights)")
	}
	if len(lies) > 0 {
		out.penalize(trackPR, p, "ranking COMMIT's d_s is not the answer of its own aggregation's winner (aggregation lie)")
	}

	// ── Replica equivocation (PR) ─────────────────────────────────────────────
	for _, k := range sortedAuthorAttempts(candidates) {
		if len(candidates[k]) > 1 {
			out.penalize(trackPR, k.author, fmt.Sprintf("two different signed PREPARED in attempt %d of one instance", k.attempt))
		}
	}
	for _, id := range sortedIDs(rankings) {
		if rankingsConflict(rankings[id]) {
			out.penalize(trackPR, id, "two different signed RANKED over the same candidate set")
		}
	}

	// ── Wrong answer / wrong selection (SQ), per attempt ──────────────────────
	// Each attempt that did not commit is judged on its own: a later attempt's
	// commit doesn't undo an earlier wrong one. The attempt that committed is
	// never penalized for refusals.
	committedAttempt := int32(-1) // the attempt of the COMMIT rewards come from, if any
	if len(commits) > 0 {
		committedAttempt = attemptOf(lowestDigestCommit(commits).Attempt)
	}
	if _, ok := out.verifiedPrompt(msgs[0].dm); ok { // the instance's client-signed m is among the reports
		for _, acc := range accepts {
			a := attemptOf(acc.Attempt) // the attempt this ACCEPT opened
			if a == committedAttempt {
				continue
			}
			if refusers := n.countWrongRefusals(acc, statuses[a], firstAccept[a]); refusers >= n.cfg.Consensus.MaxFaults+1 {
				out.penalizeAttempt(trackSQ, p, a, fmt.Sprintf("%d nodes refused the proposer's %s in attempt %d", refusers, acc.MsgType, a))
			}
		}
	}

	// ── Resolution ────────────────────────────────────────────────────────────
	if len(commits) > 0 {
		c := lowestDigestCommit(commits) // rewards come from the lowest-digest COMMIT if the proposer signed several (already penalized)
		out.committed = true
		out.commit = c
		out.commitM = requests[string(c.RequestDigest)]
		winner, _ := commitWinner(c, out.protocol) // checked by validateCommit
		out.prRewards, out.sqRewards = deriveRoundRewards(p, out.protocol, winner, c.Accepted, c.Candidates, c.Rankings)
	}
	return out
}

// lowestDigestCommit returns the COMMIT of commits with the lowest digest —
// the one rewards come from when a proposer signed several.
func lowestDigestCommit(commits []*pb.CommitRequest) *pb.CommitRequest {
	best, bestDigest := commits[0], commitDigest(commits[0])
	for _, c := range commits[1:] {
		if d := commitDigest(c); bytes.Compare(d, bestDigest) < 0 {
			best, bestDigest = c, d
		}
	}
	return best
}

// sortedAuthorAttempts returns m's keys by ascending author, then attempt, so
// evaluation is deterministic.
func sortedAuthorAttempts[V any](m map[authorAttempt]V) []authorAttempt {
	keys := make([]authorAttempt, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].author != keys[j].author {
			return keys[i].author < keys[j].author
		}
		return keys[i].attempt < keys[j].attempt
	})
	return keys
}

// reportedRequests collects, keyed by D(m), every client request the reports
// for (p, seq) hold — each record's client_request, and the m each PREPARE
// and verification ACCEPT carries — that its client signed. Only the first
// message of an instance carries m, so an ACCEPT/selection, RANK or COMMIT
// finds its m here by its d_m. Reporters are read in id order, the first m
// per digest kept: like everything in evaluateInstance it depends only on
// the reports.
func (n *Node) reportedRequests(p int32, seq int64, slots map[int32]*pb.InstanceEvidence, known *verifiedInfo) map[string]*pb.ClientRequest {
	out := make(map[string]*pb.ClientRequest)
	add := func(m *pb.ClientRequest) {
		if m == nil {
			return
		}
		dm := ClientRequestDigest(m) // D(m): its signed bytes and signature
		d := string(dm)
		if _, ok := out[d]; ok {
			return
		}
		if known.knownReq(dm) {
			n.skipVerify() // this very request passed here already
		} else if n.verifyClientSignature(m) != nil {
			return
		} else {
			known.remember(digest32(dm))
		}
		out[d] = m
	}
	for _, reporter := range sortedIDs(slots) {
		ev := slots[reporter]
		if ev == nil || ev.ProposerId != p || ev.SeqNum != seq {
			continue
		}
		add(ev.ClientRequest)
		for _, req := range ev.Prepares {
			add(req.ClientRequest)
		}
		for _, req := range ev.Accepts {
			add(req.ClientRequest)
		}
	}
	return out
}

// verifiedPrompt returns the prompt the proofs re-rank with: the client's
// signed m.prompt, and only if m is the request the instance's d_m names.
func (o *instanceOutcome) verifiedPrompt(dm []byte) (string, bool) {
	m := o.proposerM
	if checkRequestDigest(dm, m) != nil {
		return "", false
	}
	return m.Prompt, true
}

// proposerConflict returns why msgs — every distinct verified proposer
// message of one instance, of every attempt, in canonical order — prove
// equivocation, or "". Two messages of one kind are a conflict within one
// attempt; two valid COMMITs, in any attempts — a ranking COMMIT failing the
// outcome check commits nothing, so a later attempt's COMMIT is not a second
// one (the lie itself is penalized apart). Protocol and d_m must agree across
// all attempts, the ES within each attempt (it may change between them).
func proposerConflict(msgs []signedMsg) string {
	type kindAttempt struct {
		kind    string
		attempt int32
	}
	perKind := make(map[kindAttempt]int) // (kind, attempt) → distinct signed payloads seen
	commits := 0                         // COMMITs of every attempt
	for _, m := range msgs {
		k := kindAttempt{m.kind, m.attempt}
		perKind[k]++
		if perKind[k] > 1 {
			return fmt.Sprintf("two different signed %s messages in attempt %d", m.kind, m.attempt)
		}
		if m.kind == KindCommit {
			commits++
		}
	}
	if commits > 1 {
		valid := 0 // COMMITs passing the outcome check: an instance commits at most once, whatever the attempt
		for _, m := range msgs {
			if m.kind == KindCommit && commitValid(m) {
				if valid++; valid > 1 {
					return "two different signed COMMIT messages"
				}
			}
		}
	}
	first := msgs[0]
	epochOf := make(map[int32]uint64) // attempt → the e of its first message
	for _, m := range msgs {
		switch {
		case m.protocol != first.protocol:
			return fmt.Sprintf("messages under two protocols (%s, %s)", first.protocol, m.protocol)
		case !bytes.Equal(m.dm, first.dm):
			return "messages for two different requests"
		}
		if e, ok := epochOf[m.attempt]; !ok {
			epochOf[m.attempt] = m.epoch
		} else if e != m.epoch {
			return fmt.Sprintf("messages of attempt %d under two different epochs", m.attempt)
		}
	}
	return ""
}

// commitValid reports whether COMMIT m passes the outcome check every
// replica runs on it (checkCommitOutcome; only a ranking COMMIT can fail it).
func commitValid(m signedMsg) bool {
	req, ok := m.item.(*pb.CommitRequest)
	if !ok {
		return true
	}
	protocol, err := protocolOf(req.MsgType, KindCommit) // m.protocol may be unset (attempt rows)
	return err != nil || checkCommitOutcome(req, protocol) == nil
}

// collectCandidates adds every candidate that verifies for round ref to by,
// keyed by (author, attempt), keeping distinct answers only.
func (n *Node) collectCandidates(cands []*pb.Prepared, ref roundRef, by map[authorAttempt][]*pb.Prepared, known *verifiedInfo) {
	allKnown := known != nil && known.knownSetDigest(candidateSetHash(cands)) // every signature in cands passed here
	for _, c := range cands {
		if allKnown {
			if ref.checkCandidate(c) != nil {
				continue
			}
			n.skipVerify()
		} else if n.verifyCandidatesKnown([]*pb.Prepared{c}, ref, known) != nil {
			continue
		}
		k := authorAttempt{c.NodeId, attemptOf(c.Attempt)} // its author, in its attempt
		dup := false
		for _, have := range by[k] {
			if have.Answer == c.Answer && have.Epoch == c.Epoch {
				dup = true
				break
			}
		}
		if !dup {
			by[k] = append(by[k], c)
		}
	}
}

// appendDistinctRanking adds r unless an identical ranking is already held.
// Rankings inside a COMMIT were already signature-checked by validateCommit.
func appendDistinctRanking(have []*pb.Ranked, r *pb.Ranked) []*pb.Ranked {
	for _, h := range have {
		if bytes.Equal(rankingPayload(h), rankingPayload(r)) {
			return have
		}
	}
	return append(have, r)
}

// rankingsConflict reports whether one author signed two different orders
// over the same candidate set. Over different sets it's the proposer's
// doing, not the author's.
func rankingsConflict(rs []*pb.Ranked) bool {
	bySet := make(map[string]bool) // D(C) → already seen a ranking over it
	for _, r := range rs {
		k := string(r.CandidateSetHash)
		if bySet[k] {
			return true
		}
		bySet[k] = true
	}
	return false
}

// countWrongRefusals counts the distinct reporters whose status refuses ACCEPT
// a — WRONG_ANSWER on verification, WRONG_SELECTION on selection — where a is
// the first ACCEPT of its attempt in that reporter's record (firstAccept: the
// one it acted on, so with an equivocating proposer a refusal of one ACCEPT
// never counts against another). statuses and firstAccept are a's attempt's.
// The proposer's own record is skipped.
//
// Every refusal is counted as reported: with f+1 of them at least one is
// honest, and an honest node refuses only after judging the ACCEPT itself —
// on selection, after re-ranking C with the same deterministic validator —
// so a re-check here would change a result only if more than f nodes lied.
func (n *Node) countWrongRefusals(a *pb.AcceptRequest, statuses map[int32]pb.Status, firstAccept map[int32][]byte) int {
	protocol, err := protocolOf(a.MsgType, KindAccept)
	if err != nil {
		return 0
	}
	digest := crypto.HashFields(acceptSignedPayload(a)) // the ACCEPT a refusal must have acted on
	count := 0
	for _, id := range sortedIDs(statuses) {
		if id == a.ProposerId || !bytes.Equal(firstAccept[id], digest) {
			continue
		}
		switch st := statuses[id]; {
		case protocol == config.ModeVerification && st == pb.Status_STATUS_WRONG_ANSWER:
			count++
		case protocol == config.ModeSelection && st == pb.Status_STATUS_WRONG_SELECTION:
			count++
		}
	}
	return count
}

// sortedIDs returns a map's node-id keys in ascending order, so evaluation is
// deterministic.
func sortedIDs[V any](m map[int32]V) []int32 {
	ids := make([]int32, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ── Test accessor ────────────────────────────────────────────────────────────

// InstanceOutcome is evaluateInstance's result in exported form, for tests.
type InstanceOutcome struct {
	Status    string            // COMMITTED or ABORTED
	PRPenalty map[int32]float64 // node → PR penalty
	SQPenalty map[int32]float64 // node → SQ penalty, in Family
	Family    string            // the instance's application family
	PRRewards map[int32]float64 // participation rewards (committed only)
	SQRewards map[int32]float64 // solution-quality rewards (committed only)
	Offenses  []string          // "<track> node <id>: <reason>"
}

// EvaluateInstanceForTest runs evaluateInstance over slots — reporter → its
// record — and returns the result. Production code must never use this.
func (n *Node) EvaluateInstanceForTest(p int32, seq int64, slots map[int32]*pb.InstanceEvidence) InstanceOutcome {
	o := n.evaluateInstance(p, seq, slots, nil)
	status := "ABORTED" // the instance's outcome: COMMITTED if some record holds a valid COMMIT
	if o.committed {
		status = "COMMITTED"
	}
	out := InstanceOutcome{
		Status:    status,
		PRPenalty: o.prPenalty,
		SQPenalty: o.sqPenalty,
		Family:    o.family,
		PRRewards: o.prRewards,
		SQRewards: o.sqRewards,
	}
	for _, x := range o.offenses {
		out.Offenses = append(out.Offenses, fmt.Sprintf("%s node %d: %s", x.track, x.offender, x.reason))
	}
	return out
}
