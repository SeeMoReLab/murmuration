package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// This file is the replica's local protocol history (paper §5: "each replica
// maintains a local protocol history for the consensus instances it
// observes"), the first step of checkpointing.
//
// Per instance (p, n) a node keeps one record (pb.InstanceEvidence):
//
//   - every distinct proposer-signed message it received for the instance
//     (PREPARE, ACCEPT, RANK, COMMIT), of every attempt a, in arrival order,
//     together with the client's signed REQUEST m — what exposes an
//     equivocating proposer once reports are compared;
//   - its own status for the instance's latest attempt it took part in (and,
//     in previous, its final status for each earlier one) — the attempt's
//     status, a plain field. It has no signature of
//     its own: the record is signed whole by the checkpoint report that
//     carries it, and a node builds that report once per interval, so the
//     reported status is final and an honest node never shows two. A node's
//     own ACCEPTED/PREPARED/RANKED is never stored by itself — only inside
//     the COMMIT that carries it.
//
// Nothing here is sent during a round. The statuses (paper §5.1):
//
//	IN_PROGRESS      saw a message, deadline not passed                   (transient)
//	MISSING          a gap: a later n of p is known, nothing for n         (transient)
//	COMMITTED        holds a valid COMMIT                                  (final)
//	WRONG_ANSWER     verification: refused, its own answer ranks higher   (final)
//	WRONG_SELECTION  selection: refused, its re-rank picks another winner (final)
//	MISMATCH         refused for a reason other than the solution         (final)
//	PARTIAL          holds part of the instance and no valid COMMIT       (final)
//	INVALID_COMMIT   holds a ranking COMMIT whose d_s is not the winner   (final)
//	WRONG_AGGREGATION holds a ranking COMMIT whose P_agg misstates the GS (final)
//
// A final status may be updated until the interval is reported (setStatus),
// except that a refusal is never replaced by MISMATCH/PARTIAL, MISMATCH is
// never replaced by COMMITTED, and COMMITTED, INVALID_COMMIT and
// WRONG_AGGREGATION are never replaced.
//
// Attempts. A proposer whose attempt a of (p, n) failed may run the request
// again as attempt a+1 under the same n (request_handler.go). A node moves its
// record to attempt a+1 on that attempt's first message it gets — only once
// its own part in attempt a is over (awaitAttempt) — keeping attempt a's
// final status in previous. Messages of an earlier attempt are still stored
// as evidence, never acted on.
//
// Besides the per-attempt status, every sequence (p, n) has one resolution
// (resolution): RESOLVED once this node holds a valid COMMIT for it, once the
// client request assigned to it was committed — at p or at any other
// proposer, its COMMIT applied here — or once a certified checkpoint covers
// it; UNRESOLVED until then.
//
// A checkpoint interval of a proposer is only reportable when every n in it
// is complete (recordComplete): its latest attempt has a final status and
// the sequence is RESOLVED. A node holding any UNRESOLVED sequence of an
// interval sends no report for it. fillHoles fetches what is missing from
// peers.

// instanceKey identifies one consensus instance: proposer p and its
// per-proposer sequence number n.
type instanceKey struct {
	proposer int32 // p
	seq      int64 // n
}

// instanceStatus is a node's own view of one instance.
type instanceStatus int

const (
	statusMissing          instanceStatus = iota // no record, but a later n of p is known
	statusInProgress                             // no final status yet (before the deadline, or awaiting a fetch)
	statusCommitted                              // holds a valid COMMIT
	statusWrongAnswer                            // refused a verification ACCEPT: own answer ranks higher
	statusWrongSelection                         // refused a selection ACCEPT: re-rank picks another winner
	statusMismatch                               // refused for a reason other than the solution
	statusPartial                                // part of the instance, no valid COMMIT
	statusInvalidCommit                          // holds a ranking COMMIT whose d_s is not its aggregation's winner
	statusWrongAggregation                       // holds a ranking COMMIT whose P_agg misstates the instance's GS
)

func (s instanceStatus) String() string {
	switch s {
	case statusMissing:
		return "MISSING"
	case statusInProgress:
		return "IN_PROGRESS"
	case statusCommitted:
		return "COMMITTED"
	case statusWrongAnswer:
		return "WRONG_ANSWER"
	case statusWrongSelection:
		return "WRONG_SELECTION"
	case statusMismatch:
		return "MISMATCH"
	case statusPartial:
		return "PARTIAL"
	case statusInvalidCommit:
		return "INVALID_COMMIT"
	case statusWrongAggregation:
		return "WRONG_AGGREGATION"
	}
	return fmt.Sprintf("instanceStatus(%d)", int(s))
}

// complete reports whether s is a final status — one that lets the instance
// count toward a reportable checkpoint interval.
func (s instanceStatus) complete() bool {
	return s >= statusCommitted
}

// localStatus maps a stored final status to the local view.
func localStatus(st pb.Status) instanceStatus {
	switch st {
	case pb.Status_STATUS_COMMITTED:
		return statusCommitted
	case pb.Status_STATUS_WRONG_ANSWER:
		return statusWrongAnswer
	case pb.Status_STATUS_WRONG_SELECTION:
		return statusWrongSelection
	case pb.Status_STATUS_MISMATCH:
		return statusMismatch
	case pb.Status_STATUS_PARTIAL:
		return statusPartial
	case pb.Status_STATUS_INVALID_COMMIT:
		return statusInvalidCommit
	case pb.Status_STATUS_WRONG_AGGREGATION:
		return statusWrongAggregation
	}
	return statusInProgress
}

// historyCapPerProposer bounds how many instances of one proposer are kept:
// past it the oldest certified ones are dropped (pruneLocked), never one
// still to be reported. Below it, a record a stable checkpoint covers is kept
// while the epoch it ran under is in memory (memory.window,
// forgetOutOfMemory); a message for one is refused as stale. A var for tests.
var historyCapPerProposer = 32768

// historyHighWater is H: a message for n > p's certified position + H is
// refused (recordTooFar), so a proposer flooding sequence numbers can make a
// node hold at most H uncertified records of it. A var for tests.
var historyHighWater int64 = 32768

// instanceRecord is everything one node holds for one instance.
type instanceRecord struct {
	createdAt  time.Time            // when the instance's first message arrived here, of any attempt (local)
	attempt    int32                // the attempt the record is at: the latest one this node took part in
	firstSeen  time.Time            // when the current attempt's first proposer message arrived; its deadline runs from here (local, never exported)
	responded  bool                 // this node sent an ACCEPTED / PREPARED / RANKED in the current attempt (local: decides whether to fetch a missing COMMIT)
	designated int32                // the attempt whose PREPARE this node admitted as from m's designated proposer: that attempt's ACCEPT/RANK keeps it designated (local, gate)
	fetched    bool                 // settle has asked its peers for this instance's COMMIT (local: one fetch per timed-out attempt)
	protocol   config.ConsensusMode // from the first proposer message's signed msg_type
	dm         []byte               // d_m, from the first proposer message
	epoch      uint64               // the current attempt's e, from its first proposer message
	seen       map[string]bool      // kind + signed-payload digest of every stored proposer message
	ev         *pb.InstanceEvidence // the stored evidence, this node's status included
	ownAnswer  string               // WRONG_ANSWER: this node's own answer (local diagnostics only, never sent)
	applied    *pb.CommitRequest    // the COMMIT applied here — received (applyCommit) or, as proposer, its own (broadcastCommit); nil if none
	invalid    int                  // how many of ev.Commits fail the ranking outcome check (recordInvalidCommit): evidence only, never the instance's COMMIT
	askedReq   time.Time            // when resolveByRequest last asked the peers whether this record's request committed elsewhere (local)
	verified   verifiedInfo         // what this node verified itself for the instance (local, never reported; reuseverified.go)
	reqDigest  []byte               // D(ev.ClientRequest), once clientRequestFor computed it (local)
	keys       map[any][32]byte     // stored proposer message → its d(msg) = msgKey(digest, σ): a optimistic report's digests (rows.go)
	reported   map[int32][]any      // attempt reports: the messages it reported, per attempt — it serves its reported h from them (attemptrows.go)
	completing bool                 // completeCommitted is fetching the committed attempt's phase messages (attempt reports: not yet complete to report)
	answer     string               // verification, certified: the committed answer without its ACCEPT (shrunk, or fetched with the COMMIT); its hash is applied's d_s
}

// proposerHistory is one proposer's instances.
type proposerHistory struct {
	high      int64                     // highest n known for this proposer (seen here, or learned from others)
	certified int64                     // n covered by a certified checkpoint (cp_p of the stable GS); messages at or below it are stale
	low       int64                     // pruneLocked's cursor: no record below it is held
	recs      map[int64]*instanceRecord // n → record
}

// history is a node's whole evidence store.
type history struct {
	mu        sync.Mutex
	byP       map[int32]*proposerHistory // proposer id → its instances
	byReq     map[string][]instanceKey   // RequestKey (c, τc) → the instances whose record holds that request's m
	commitSig chan struct{}              // closed and replaced whenever a COMMIT is applied here, waking awaitCommitFor

	certifiedAt []certifiedRange // certified ranges not yet shrunk, oldest first (shrinkCertified, memory.go)

	settling map[instanceKey]bool // sequences a background settleSeq is running for (fillHolesInBackground)
}

// certifiedRange is one move of p's certified position: (from, to], made
// certified by epoch.
type certifiedRange struct {
	p        int32
	from, to int64 // sequences from+1 … to
	epoch    uint64
}

func newHistory() *history {
	return &history{byP: make(map[int32]*proposerHistory), byReq: make(map[string][]instanceKey)}
}

// indexLocked notes that key's record holds the client request m. h.mu must
// be held.
func (h *history) indexLocked(key instanceKey, m *pb.ClientRequest) {
	rk := RequestKey(m)
	for _, k := range h.byReq[rk] {
		if k == key {
			return
		}
	}
	h.byReq[rk] = append(h.byReq[rk], key)
}

// dropLocked deletes p's record for n, and its entry in the request index.
// h.mu must be held.
func (h *history) dropLocked(p int32, ph *proposerHistory, s int64) {
	rec := ph.recs[s]
	delete(ph.recs, s)
	if rec == nil || rec.ev.ClientRequest == nil {
		return
	}
	rk := RequestKey(rec.ev.ClientRequest)
	keys := h.byReq[rk][:0]
	for _, k := range h.byReq[rk] {
		if k != (instanceKey{p, s}) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		delete(h.byReq, rk)
	} else {
		h.byReq[rk] = keys
	}
}

// proposerLocked returns p's history, creating it. h.mu must be held.
func (h *history) proposerLocked(p int32) *proposerHistory {
	ph := h.byP[p]
	if ph == nil {
		ph = &proposerHistory{recs: make(map[int64]*instanceRecord)}
		h.byP[p] = ph
	}
	return ph
}

// recordLocked returns the record for key, or nil. h.mu must be held.
func (h *history) recordLocked(key instanceKey) *instanceRecord {
	if ph := h.byP[key.proposer]; ph != nil {
		return ph.recs[key.seq]
	}
	return nil
}

// recordResult says what storing one proposer message did.
type recordResult int

const (
	recordNew          recordResult = iota // first message of its kind for the instance: act on it
	recordDuplicate                        // the identical signed message was already held: a re-delivery, don't respond again
	recordConflict                         // a different message of the same kind in the same attempt (or disagreeing on the instance) was already held: stored as equivocation evidence, not acted on
	recordStale                            // n is at or below p's certified checkpoint position: refused, not stored
	recordStaleAttempt                     // a message of an attempt before the record's: stored as evidence, not acted on
	recordTooFar                           // n is past p's certified position + historyHighWater: refused, not stored
)

// proposerMsg is one proposer-signed message, as the history stores it.
type proposerMsg struct {
	kind     string               // KindPrepare | KindAccept | KindRank | KindCommit
	protocol config.ConsensusMode // from its signed msg_type
	p        int32
	n        int64
	attempt  int32             // a, the attempt it belongs to
	dm       []byte            // d_m it signs
	epoch    uint64            // the e it signs
	m        *pb.ClientRequest // the client request it carries or was resolved for it (bound by D(m)); nil if none
	digest   []byte            // HashFields of its signed payload
	sig      []byte            // its proposer signature (for the reuse mark, msgKey)
	item     any               // the message itself (its d(msg) is kept, rec.keys)
	invalid  bool              // a COMMIT failing the ranking outcome check (recordInvalidCommit)
	add      func(ev *pb.InstanceEvidence)
}

// record stores one verified proposer message. The caller must already have
// verified its signature and sanitized it (verifyProposer*): nothing unsigned
// is ever stored.
func (n *Node) record(msg proposerMsg) recordResult {
	h := n.hist
	h.mu.Lock()
	defer h.mu.Unlock()

	ph := h.proposerLocked(msg.p)
	if msg.n <= ph.certified {
		return recordStale
	}
	if msg.n > ph.certified+historyHighWater {
		return recordTooFar
	}
	rec := ph.recs[msg.n]
	a := attemptOf(msg.attempt) // the attempt this message belongs to
	if rec == nil {
		now := time.Now()
		rec = &instanceRecord{
			createdAt: now,
			attempt:   a,
			firstSeen: now,
			protocol:  msg.protocol,
			dm:        msg.dm,
			epoch:     msg.epoch,
			seen:      make(map[string]bool),
			ev:        &pb.InstanceEvidence{ProposerId: msg.p, SeqNum: msg.n, Attempt: a},
		}
		ph.recs[msg.n] = rec
		if msg.n > ph.high {
			ph.high = msg.n
		}
		h.pruneLocked(msg.p, ph)
		n.historyTrack(instanceKey{msg.p, msg.n}) // written to the per-sequence history once it resolves
	}
	key := msg.kind + "\x00" + string(msg.digest) // what makes two deliveries "the same message"
	if rec.seen[key] {
		return recordDuplicate
	}

	// A message of a later attempt moves the record to it; one of an earlier
	// attempt is kept as evidence but never acted on (a COMMIT, of whichever
	// attempt, is the instance's and is judged below).
	stale := false
	switch {
	case a > rec.attempt:
		n.advanceAttemptLocked(rec, a, msg.epoch)
	case a < rec.attempt && msg.kind != KindCommit:
		stale = true
	}

	// A second message of the same kind in one attempt (a second COMMIT in
	// any attempt), or one disagreeing with the instance (protocol, d_m) or
	// with its attempt's e, is kept — it is the proof of an equivocating
	// proposer — but never acted on. A COMMIT that failed the ranking outcome
	// check is not the instance's COMMIT: a later attempt's may still be.
	held := kindCount(rec.ev, msg.kind, a) // messages of this kind it would be a second one to
	if msg.kind == KindCommit {
		held -= rec.invalid
	}
	conflict := !stale && (held > 0 ||
		msg.protocol != rec.protocol ||
		!bytes.Equal(msg.dm, rec.dm) ||
		(a == rec.attempt && msg.epoch != rec.epoch))

	msg.add(rec.ev)
	rec.seen[key] = true
	if msg.invalid {
		rec.invalid++
	}
	if msg.item != nil {
		if rec.keys == nil {
			rec.keys = make(map[any][32]byte)
		}
		rec.keys[msg.item] = msgKey(msg.digest, msg.sig)
	}
	if n.reuseVerified { // stored only once its check passed (or this node signed it): checkpoint evaluation skips its ed25519 calls
		rec.verified.msgs = append(rec.verified.msgs, msgKey(msg.digest, msg.sig))
	}
	// Keep m only for the record's own d_m: a conflicting message's m names
	// another request.
	if rec.ev.ClientRequest == nil && msg.m != nil && bytes.Equal(msg.dm, rec.dm) {
		rec.ev.ClientRequest = msg.m
		h.indexLocked(instanceKey{msg.p, msg.n}, msg.m)
	}
	if stale {
		nodeLog.Printf("[node %d] EVIDENCE: %s of attempt %d for proposer %d seq %d stored (the record is at attempt %d)",
			n.id, msg.kind, a, msg.p, msg.n, rec.attempt)
		return recordStaleAttempt
	}
	if conflict {
		nodeLog.Printf("[node %d] EVIDENCE: conflicting %s for proposer %d seq %d stored (equivocation evidence)",
			n.id, msg.kind, msg.p, msg.n)
		return recordConflict
	}
	return recordNew
}

// advanceAttemptLocked moves rec to attempt a: the current attempt's final
// status — PARTIAL if it has none yet — is kept in previous, and attempt a
// starts with no status, its own deadline, and epoch. h.mu must be held.
func (n *Node) advanceAttemptLocked(rec *instanceRecord, a int32, epoch uint64) {
	st, detail := rec.ev.Status, rec.ev.Detail // the current attempt's final status
	if st == pb.Status_STATUS_UNSPECIFIED {
		st, detail = pb.Status_STATUS_PARTIAL, "no_response"
		if rec.responded {
			detail = "no_commit"
		}
	}
	rec.ev.Previous = append(rec.ev.Previous, &pb.AttemptStatus{Attempt: rec.attempt, Status: st, Detail: detail})
	nodeLog.Printf("[node %d] ATTEMPT %d of proposer %d seq %d (attempt %d ended %s)",
		n.id, a, rec.ev.ProposerId, rec.ev.SeqNum, rec.attempt, statusLabel(st, detail))
	rec.attempt, rec.ev.Attempt = a, a
	rec.ev.Status, rec.ev.Detail = pb.Status_STATUS_UNSPECIFIED, ""
	rec.firstSeen = time.Now()
	rec.responded, rec.fetched = false, false
	rec.epoch = epoch
}

// pruneLocked drops p's oldest certified records while more than
// historyCapPerProposer are held — never one still to be reported (n >
// certified; those are bounded by historyHighWater). A cursor, no sort.
// h.mu must be held.
func (h *history) pruneLocked(p int32, ph *proposerHistory) {
	for len(ph.recs) > historyCapPerProposer && ph.low <= ph.certified {
		if _, ok := ph.recs[ph.low]; ok {
			h.dropLocked(p, ph, ph.low)
		}
		ph.low++
	}
}

// kindCount is how many proposer messages of kind ev already holds for
// attempt a — for COMMIT, of any attempt: an instance commits at most once.
func kindCount(ev *pb.InstanceEvidence, kind string, a int32) int {
	count := 0
	switch kind {
	case KindPrepare:
		for _, x := range ev.Prepares {
			if attemptOf(x.Attempt) == a {
				count++
			}
		}
	case KindAccept:
		for _, x := range ev.Accepts {
			if attemptOf(x.Attempt) == a {
				count++
			}
		}
	case KindRank:
		for _, x := range ev.Ranks {
			if attemptOf(x.Attempt) == a {
				count++
			}
		}
	case KindCommit:
		count = len(ev.Commits)
	}
	return count
}

// attemptWait bounds how long awaitAttempt waits for this node's part in the
// previous attempt to end: the gap between the proposer's round timeout and
// this node's instance deadline (vote grace + 1 s), plus RetryMargin for
// delivery — so an attempt started when the previous round timed out waits
// here instead of being refused; past it, the new attempt is refused.
// broadcastPoll is how often awaitAttempt looks again for a client broadcast
// that hasn't arrived yet.
const broadcastPoll = 20 * time.Millisecond

func (n *Node) attemptWait(protocol config.ConsensusMode) time.Duration {
	gap := n.instanceDeadline(protocol) - n.cfg.Consensus.RoundTimeout(protocol)
	if protocol == "" {
		gap = n.instanceDeadline(protocol) - n.cfg.Consensus.MaxRoundTimeout()
	}
	return max(gap, 0) + config.RetryMargin
}

// awaitAttempt is the gate for a message of attempt a of key, before it is
// recorded. A node moves to a new attempt only if it is justified:
//
//   - by proof — the f+1 signed REJECTs of attempt a−1 (prev_rejects, on a
//     self-started attempt's first message; verifyRejectProof): attempt a−1
//     can't reach 2f+1, so the node moves at once, even if its own part in
//     the current attempt is still running;
//   - else by failover — this node holds the client's broadcast for the
//     request (m: the message's, else the record's) — and only once its own
//     part in the current attempt is over (a final status, or past that
//     attempt's deadline), waiting for that when the deadline is within
//     attemptWait — the gap between the proposer's round timeout and this
//     node's instance deadline, plus RetryMargin — else refusing
//     ("attempt_not_ready").
//
// With no proof and no broadcast here yet, it waits for the broadcast, polling
// every broadcastPoll, up to the same attemptWait from the message's arrival:
// a proposer's own relay visit starts the attempt the moment the broadcast
// reaches it, so its first message can arrive here just before the broadcast.
// Anything else is "attempt_unjustified". It refuses, too, an attempt of an
// instance that already committed here, or whose record is already final
// (recordComplete — its report may be built; "attempt_too_late"). An attempt
// at or below the record's is left to record, which stores it as evidence.
func (n *Node) awaitAttempt(ctx context.Context, key instanceKey, a int32, proof []*pb.Reject, m *pb.ClientRequest) error {
	a = attemptOf(a)
	start := time.Now()    // when this attempt's message arrived here
	var deadline time.Time // the longest this node waits for its part in the current attempt
	for {
		n.hist.mu.Lock()
		rec := n.hist.recordLocked(key)
		if rec == nil || a <= rec.attempt {
			n.hist.mu.Unlock()
			return nil
		}
		cur := rec.attempt                     // the attempt the record is at
		if len(rec.ev.Commits) > rec.invalid { // a COMMIT that failed the ranking outcome check commits nothing
			n.hist.mu.Unlock()
			return fmt.Errorf("attempt %d of proposer %d seq %d: the instance already committed here", a, key.proposer, key.seq)
		}
		if m == nil {
			m = rec.ev.ClientRequest
		}
		dm, protocol := rec.dm, rec.protocol                        // the instance's request and protocol
		over := n.statusLocked(key, time.Now()) != statusInProgress // this node's part in attempt cur has ended
		ends := rec.firstSeen.Add(n.instanceDeadline(protocol))     // when attempt cur's deadline passes here
		n.hist.mu.Unlock()
		if deadline.IsZero() {
			deadline = start.Add(n.attemptWait(protocol))
		}

		if over && n.recordComplete(key) {
			return fmt.Errorf("attempt %d of proposer %d seq %d is too late: attempt %d is final here (attempt_too_late)", a, key.proposer, key.seq, cur)
		}
		if len(proof) > 0 {
			if err := n.verifyRejectProof(key, a-1, dm, protocol, proof); err != nil {
				return fmt.Errorf("attempt %d of proposer %d seq %d: %v (attempt_unjustified)", a, key.proposer, key.seq, err)
			}
			return nil
		}
		if m == nil || !n.broadcastSeen(m) {
			if wait := time.Until(deadline); wait > 0 { // the broadcast may still be on its way here: wait for it
				select {
				case <-time.After(min(broadcastPoll, wait)):
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return fmt.Errorf("attempt %d of proposer %d seq %d: no proof that attempt %d failed, and no client broadcast here (attempt_unjustified)",
				a, key.proposer, key.seq, a-1)
		}
		if over {
			return nil
		}
		if ends.After(deadline) {
			return fmt.Errorf("attempt %d of proposer %d seq %d: this node's part in attempt %d is not over (attempt_not_ready)", a, key.proposer, key.seq, cur)
		}
		select {
		case <-time.After(time.Until(ends) + time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// verifyRejectProof checks that rejects prove attempt `attempt` of key could
// not reach 2f+1: at least N − (2f+1) + 1 (f+1 at N = 3f+1) REJECTs from
// distinct nodes other than the proposer, each of the REJECT kind protocol
// has, naming key's proposer, seq, that attempt and d_m, and validly signed.
// f+1 refusers and 2f+1 acceptors would share an honest node, which never
// does both — so with the proof in hand a node may leave that attempt at once.
func (n *Node) verifyRejectProof(key instanceKey, attempt int32, dm []byte, protocol config.ConsensusMode, rejects []*pb.Reject) error {
	want := RejectType(rejectReasonFor(protocol)) // the REJECT kind of this protocol
	need := len(n.cfg.Nodes) - n.cfg.Consensus.Quorum + 1
	seen := make(map[int32]bool, len(rejects)) // distinct valid refusers
	for _, r := range rejects {
		switch {
		case r.MsgType != want || r.ProposerId != key.proposer || r.SeqNum != key.seq ||
			attemptOf(r.Attempt) != attemptOf(attempt) || !bytes.Equal(r.RequestDigest, dm):
			return fmt.Errorf("proof holds a REJECT from node %d that is not of attempt %d's %s", r.NodeId, attempt, want)
		case r.NodeId == key.proposer || seen[r.NodeId]:
			continue
		}
		pub, err := n.pubKeyFor(r.NodeId) // the refuser's key
		if err != nil || !n.verify(pub, rejectPayload(r), r.Signature) {
			return fmt.Errorf("proof holds an invalid REJECT signature from node %d", r.NodeId)
		}
		seen[r.NodeId] = true
	}
	if len(seen) < need {
		return fmt.Errorf("proof has %d REJECTs of attempt %d, need %d", len(seen), attempt, need)
	}
	return nil
}

// ── Recording each kind ──────────────────────────────────────────────────────

// recordAccept stores a verified ACCEPT (the attached answer, candidates and,
// on verification, client request were checked against the signed digests in
// verifyProposerAccept). An ACCEPT/selection carries no m; the record has it
// from the PREPARE.
func (n *Node) recordAccept(req *pb.AcceptRequest, protocol config.ConsensusMode) recordResult {
	return n.recordAcceptDigest(req, protocol, crypto.HashFields(acceptSignedPayload(req)))
}

// recordAcceptDigest is recordAccept given digest, the hash of req's signed payload.
func (n *Node) recordAcceptDigest(req *pb.AcceptRequest, protocol config.ConsensusMode, digest []byte) recordResult {
	return n.record(proposerMsg{
		kind: KindAccept, protocol: protocol, p: req.ProposerId, n: req.SeqNum, attempt: req.Attempt,
		dm: req.RequestDigest, epoch: req.Epoch, m: req.ClientRequest,
		digest: digest,
		sig:    req.ProposerSig,
		item:   req,
		add:    func(ev *pb.InstanceEvidence) { ev.Accepts = append(ev.Accepts, req) },
	})
}

// recordPrepare stores a verified PREPARE.
func (n *Node) recordPrepare(req *pb.PrepareRequest, protocol config.ConsensusMode) recordResult {
	return n.recordPrepareDigest(req, protocol, crypto.HashFields(prepareSignedPayload(req)))
}

// recordPrepareDigest is recordPrepare given digest, the hash of req's signed payload.
func (n *Node) recordPrepareDigest(req *pb.PrepareRequest, protocol config.ConsensusMode, digest []byte) recordResult {
	return n.record(proposerMsg{
		kind: KindPrepare, protocol: protocol, p: req.ProposerId, n: req.SeqNum, attempt: req.Attempt,
		dm: req.RequestDigest, epoch: req.Epoch, m: req.ClientRequest,
		digest: digest,
		sig:    req.ProposerSig,
		item:   req,
		add:    func(ev *pb.InstanceEvidence) { ev.Prepares = append(ev.Prepares, req) },
	})
}

// recordRank stores a verified RANK. A RANK carries no m (the paper's
// ⟨⟨RANK, …⟩σp, C⟩); m is the client request already verified for it, or nil.
func (n *Node) recordRank(req *pb.RankRequest, m *pb.ClientRequest) recordResult {
	return n.recordRankDigest(req, m, crypto.HashFields(rankSignedPayload(req)))
}

// recordRankDigest is recordRank given digest, the hash of req's signed payload.
func (n *Node) recordRankDigest(req *pb.RankRequest, m *pb.ClientRequest, digest []byte) recordResult {
	return n.record(proposerMsg{
		kind: KindRank, protocol: config.ModeRanking, p: req.ProposerId, n: req.SeqNum, attempt: req.Attempt,
		dm: req.RequestDigest, epoch: req.Es.GetEpoch(), m: m,
		digest: digest,
		sig:    req.ProposerSig,
		item:   req,
		add:    func(ev *pb.InstanceEvidence) { ev.Ranks = append(ev.Ranks, req) },
	})
}

// recordCommit stores a COMMIT whose proposer signature and evidence have
// been validated against m, the client request it was validated with (a
// COMMIT carries none).
func (n *Node) recordCommit(req *pb.CommitRequest, protocol config.ConsensusMode, m *pb.ClientRequest) recordResult {
	return n.recordCommitDigest(req, protocol, m, commitDigest(req))
}

// recordCommitDigest is recordCommit given digest = commitDigest(req), already built by the caller.
func (n *Node) recordCommitDigest(req *pb.CommitRequest, protocol config.ConsensusMode, m *pb.ClientRequest, digest []byte) recordResult {
	return n.record(proposerMsg{
		kind: KindCommit, protocol: protocol, p: req.ProposerId, n: req.SeqNum, attempt: req.Attempt,
		dm: req.RequestDigest, epoch: req.Epoch, m: m,
		digest: digest,
		sig:    req.ProposerSig,
		item:   req,
		add:    func(ev *pb.InstanceEvidence) { ev.Commits = append(ev.Commits, req) },
	})
}

// recordInvalidCommit stores an authentic ranking COMMIT that failed the
// outcome check (checkCommitOutcome) as evidence of the lie — never as the
// instance's COMMIT, so a later attempt may still commit — and sets st
// (INVALID_COMMIT or WRONG_AGGREGATION) as this node's status for its
// attempt, if the record is at that attempt.
func (n *Node) recordInvalidCommit(req *pb.CommitRequest, protocol config.ConsensusMode, m *pb.ClientRequest, digest []byte, st pb.Status) {
	n.record(proposerMsg{
		kind: KindCommit, protocol: protocol, p: req.ProposerId, n: req.SeqNum, attempt: req.Attempt,
		dm: req.RequestDigest, epoch: req.Epoch, m: m,
		digest:  digest,
		sig:     req.ProposerSig,
		item:    req,
		invalid: true,
		add:     func(ev *pb.InstanceEvidence) { ev.Commits = append(ev.Commits, req) },
	})
	key := instanceKey{req.ProposerId, req.SeqNum} // this instance
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil && rec.attempt == attemptOf(req.Attempt) {
		n.setStatusLocked(key, st, "")
	}
}

// invalidCommitStatus is the status a checkCommitOutcome error gives:
// WRONG_AGGREGATION for a P_agg that is not the GS's reputation, else
// INVALID_COMMIT (d_s is not the aggregation's winner).
func invalidCommitStatus(err error) pb.Status {
	if errors.Is(err, errWrongAggregation) {
		return pb.Status_STATUS_WRONG_AGGREGATION
	}
	return pb.Status_STATUS_INVALID_COMMIT
}

// ── The client request of an instance ────────────────────────────────────────
//
// Only the first message of an instance carries the client's signed request
// m: the PREPARE (selection, ranking) or the ACCEPT (verification), as in the
// paper's tuples. ACCEPT/selection, RANK and COMMIT carry none — a node takes
// m from its own record of (p, n), and one that never saw the first message
// fetches it from the proposer.

// clientRequestFor returns the client request this node holds for key, if it
// is the one dm names. Every m in a record was verified (client signature,
// d_m) before it was stored.
func (n *Node) clientRequestFor(key instanceKey, dm []byte) *pb.ClientRequest {
	n.hist.mu.Lock()
	rec := n.hist.recordLocked(key)
	var m *pb.ClientRequest // the record's client request, if any
	var known []byte        // its digest, if already computed
	if rec != nil {
		m, known = rec.ev.ClientRequest, rec.reqDigest
	}
	n.hist.mu.Unlock()
	if m == nil {
		return nil
	}
	if known == nil {
		known = ClientRequestDigest(m) // a record's m is set once, never replaced: its digest is kept
		n.hist.mu.Lock()
		if rec.ev.ClientRequest == m {
			rec.reqDigest = known
		}
		n.hist.mu.Unlock()
	}
	if !bytes.Equal(dm, known) {
		return nil
	}
	return m
}

// requestFor returns the client request for key that dm names: this node's
// own, else the first of others that is client-signed and matches dm — which
// is then kept in the record. nil if there is none. others come from fetched
// evidence (a record's client_request), so each is verified here.
func (n *Node) requestFor(key instanceKey, dm []byte, others ...*pb.ClientRequest) *pb.ClientRequest {
	if m := n.clientRequestFor(key, dm); m != nil {
		return m
	}
	for _, m := range others {
		if m == nil || n.verifyClientAuthorization(m, dm) != nil {
			continue
		}
		n.adoptClientRequest(key, m)
		n.markVerifiedReq(key, dm)
		return m
	}
	return nil
}

// adoptClientRequest keeps m, already verified against the d_m of key's
// record, if the record has no client request yet.
func (n *Node) adoptClientRequest(key instanceKey, m *pb.ClientRequest) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil && rec.ev.ClientRequest == nil && checkRequestDigest(rec.dm, m) == nil {
		rec.ev.ClientRequest = m
		n.hist.indexLocked(key, m)
	}
}

// requestFetchTimeout bounds fetchFirstMessage's call to the proposer.
const requestFetchTimeout = 5 * time.Second

// fetchFirstMessage asks key's proposer for the instance (GetInstance) and
// keeps, of what it returns, only the messages that carry m — PREPAREs, and
// verification ACCEPTs — each verified and recorded exactly as if it had
// arrived directly, so the fetched first message is also evidence. Returns
// the client request dm names, now held, or nil. It asks the proposer only:
// it is the one party sure to hold its own first message, and it is the one
// that just sent this node a later message of the instance.
func (n *Node) fetchFirstMessage(ctx context.Context, key instanceKey, dm []byte) *pb.ClientRequest {
	pc, ok := n.peers[key.proposer] // the proposer's connection
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
	defer cancel()
	ev, err := pc.GetInstance(ctx, &pb.GetInstanceRequest{ProposerId: key.proposer, SeqNum: key.seq})
	if err != nil {
		nodeLog.Printf("[node %d] fetch of proposer %d seq %d's first message failed: %v", n.id, key.proposer, key.seq, err)
		return nil
	}
	for _, req := range ev.GetPrepares() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq {
			continue
		}
		if protocol, err := n.verifyProposerPrepare(req); err == nil {
			n.recordPrepare(req, protocol)
		}
	}
	for _, req := range ev.GetAccepts() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq || req.ClientRequest == nil {
			continue
		}
		if protocol, err := n.verifyProposerAccept(req); err == nil {
			n.recordAccept(req, protocol)
		}
	}
	return n.clientRequestFor(key, dm)
}

// requestOrFetch returns the client request for key that dm names: this
// node's own, else fetched from the proposer (fetchFirstMessage). An error
// means neither has it — the node can't tell what was asked, or by whom.
func (n *Node) requestOrFetch(ctx context.Context, key instanceKey, dm []byte) (*pb.ClientRequest, error) {
	if m := n.clientRequestFor(key, dm); m != nil {
		return m, nil
	}
	if m := n.fetchFirstMessage(ctx, key, dm); m != nil {
		return m, nil
	}
	return nil, fmt.Errorf("no client request for proposer %d seq %d: its first message is neither held here nor supplied by the proposer", key.proposer, key.seq)
}

// commitDigest is the digest of a COMMIT's signed payload: what a
// COMMITTED STATUS names as the COMMIT its signer holds.
func commitDigest(req *pb.CommitRequest) []byte {
	return crypto.HashFields(commitSignedPayload(req))
}

// markResponded notes that this node sent its signed response for key. The
// response itself is not stored (it lives only inside the COMMIT); the local
// bit decides whether an instance past its deadline without a COMMIT waits
// for a fetch (it may have committed without this node seeing the COMMIT).
func (n *Node) markResponded(key instanceKey) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		rec.responded = true
	}
}

// ── Final status ─────────────────────────────────────────────────────────────

// setStatus records this node's final status for key, with an optional
// diagnostic detail. The status is a plain field of the record: it is signed
// only by the checkpoint report that carries the record, which is built once
// per interval, so it may be updated until then — within one rule that keeps
// evidence from being lost:
//
//   - COMMITTED (this node holds a valid COMMIT) is never replaced;
//   - INVALID_COMMIT and WRONG_AGGREGATION (this node holds a ranking COMMIT
//     caught lying) are never replaced: the lie is what it reports;
//   - a refusal, WRONG_ANSWER or WRONG_SELECTION, is only ever replaced by
//     COMMITTED — never by MISMATCH or PARTIAL;
//   - MISMATCH is never replaced by COMMITTED: the node refused, and reports
//     that refusal (the COMMIT it received is still stored as evidence);
//   - MISMATCH and PARTIAL may otherwise be replaced by anything.
//
// On an upgrade to COMMITTED the earlier status is kept in the detail.
func (n *Node) setStatus(key instanceKey, st pb.Status, detail string) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	n.setStatusLocked(key, st, detail)
}

// setStatusLocked is setStatus with n.hist.mu held.
func (n *Node) setStatusLocked(key instanceKey, st pb.Status, detail string) {
	rec := n.hist.recordLocked(key)
	if rec == nil {
		return
	}
	cur := rec.ev.Status // the status this node holds now
	switch {
	case cur == pb.Status_STATUS_COMMITTED || cur == pb.Status_STATUS_INVALID_COMMIT || cur == pb.Status_STATUS_WRONG_AGGREGATION:
		return
	case cur == pb.Status_STATUS_MISMATCH && st == pb.Status_STATUS_COMMITTED:
		return
	case st == pb.Status_STATUS_COMMITTED:
		if cur != pb.Status_STATUS_UNSPECIFIED {
			detail = "committed after " + statusLabel(cur, rec.ev.Detail)
		}
	case cur == pb.Status_STATUS_WRONG_ANSWER || cur == pb.Status_STATUS_WRONG_SELECTION:
		return
	}
	rec.ev.Status, rec.ev.Detail = st, detail
	nodeLog.Printf("[node %d] STATUS %s for proposer %d seq %d", n.id, statusLabel(st, detail), key.proposer, key.seq)
	n.logLine(dirLocal, fmt.Sprintf("status %s for proposer %d seq %d", statusLabel(st, detail), key.proposer, key.seq))
}

// statusLabel renders a status and its detail for logs and details, e.g.
// "mismatch (es_mismatch: own epoch 3)".
func statusLabel(st pb.Status, detail string) string {
	label := strings.ToLower(strings.TrimPrefix(st.String(), "STATUS_"))
	if detail != "" {
		label += " (" + detail + ")"
	}
	return label
}

// markCommitted records key as COMMITTED: this node holds a valid COMMIT.
func (n *Node) markCommitted(req *pb.CommitRequest) {
	n.setStatus(instanceKey{req.ProposerId, req.SeqNum}, pb.Status_STATUS_COMMITTED, "")
}

// keepApplied marks req as the COMMIT applied here for its instance — the one
// a replica REPLY is built from (replicaReply) — and wakes every relay
// waiting for a COMMIT (commitSignal).
func (n *Node) keepApplied(req *pb.CommitRequest) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(instanceKey{req.ProposerId, req.SeqNum}); rec != nil && rec.applied == nil {
		rec.applied = req
	}
	if n.hist.commitSig != nil {
		close(n.hist.commitSig)
	}
	n.hist.commitSig = make(chan struct{})
}

// commitSignal returns a channel closed when the next COMMIT is applied here.
func (n *Node) commitSignal() <-chan struct{} {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if n.hist.commitSig == nil {
		n.hist.commitSig = make(chan struct{})
	}
	return n.hist.commitSig
}

// appliedCommitFor returns the COMMIT applied here for an instance of m — one
// whose d_m is D(m) — and that instance; a nil COMMIT if none is held.
func (n *Node) appliedCommitFor(m *pb.ClientRequest) (instanceKey, *pb.CommitRequest) {
	dm := ClientRequestDigest(m) // the d_m an instance of m signs
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	for _, key := range n.hist.byReq[RequestKey(m)] {
		if rec := n.hist.recordLocked(key); rec != nil && rec.applied != nil && bytes.Equal(rec.dm, dm) {
			return key, rec.applied
		}
	}
	return instanceKey{}, nil
}

// appliedCommitForKey returns the COMMIT applied here for request rk — (c, τc),
// whatever prompt — with the client request its record holds and that
// instance; a nil COMMIT if none is held.
func (n *Node) appliedCommitForKey(rk string) (instanceKey, *pb.CommitRequest, *pb.ClientRequest) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	for _, key := range n.hist.byReq[rk] {
		if rec := n.hist.recordLocked(key); rec != nil && rec.applied != nil {
			return key, rec.applied, rec.ev.ClientRequest
		}
	}
	return instanceKey{}, nil, nil
}

// instancesOf returns the instances of m — d_m = D(m) — this node holds a
// record of, with or without a COMMIT.
func (n *Node) instancesOf(m *pb.ClientRequest) []instanceKey {
	dm := ClientRequestDigest(m) // the d_m an instance of m signs
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	var out []instanceKey
	for _, key := range n.hist.byReq[RequestKey(m)] {
		if rec := n.hist.recordLocked(key); rec != nil && bytes.Equal(rec.dm, dm) {
			out = append(out, key)
		}
	}
	return out
}

// commitApplied reports whether a COMMIT for key is applied here.
func (n *Node) commitApplied(key instanceKey) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	return rec != nil && rec.applied != nil
}

// phaseKinds are the proposer messages an instance of protocol carries before
// its COMMIT: its first phase, then its second.
func phaseKinds(protocol config.ConsensusMode) []string {
	switch protocol {
	case config.ModeSelection:
		return []string{KindPrepare, KindAccept}
	case config.ModeRanking:
		return []string{KindPrepare, KindRank}
	}
	return []string{KindAccept}
}

// completeInstance makes sure this node holds the phase messages of attempt a
// of key (phaseKinds) — the attempt a COMMIT applied here committed. Each one
// missing is asked of the proposer (fetchProposerMessage), then of every other
// peer (fetchKindFromPeers), and kept only if it verifies (absorb). Returns
// whether all of them are held.
func (n *Node) completeInstance(ctx context.Context, key instanceKey, a int32, protocol config.ConsensusMode) bool {
	complete := true
	for _, kind := range phaseKinds(protocol) {
		if n.holds(key, kind, a) {
			continue
		}
		if ok, _ := n.fetchProposerMessage(ctx, key, kind, a); ok {
			continue
		}
		if !n.fetchKindFromPeers(ctx, key, kind, a) {
			nodeLog.Printf("[node %d] proposer %d seq %d: no peer supplied the %s of attempt %d", n.id, key.proposer, key.seq, kind, a)
			complete = false
		}
	}
	return complete
}

// fetchKindFromPeers asks every peer but key's proposer, in id order, for
// key's messages of kind and attempt a (GetInstance), keeping only those
// (absorb), until this node holds one. Returns whether it does.
func (n *Node) fetchKindFromPeers(ctx context.Context, key instanceKey, kind string, a int32) bool {
	for _, id := range n.askOrder(key.proposer) {
		if id == key.proposer {
			continue
		}
		fctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
		ev, err := n.peers[id].GetInstance(fctx, &pb.GetInstanceRequest{ProposerId: key.proposer, SeqNum: key.seq})
		cancel()
		if err != nil {
			continue
		}
		asked := &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq, ClientRequest: ev.GetClientRequest()} // only what was asked for
		kindOf(asked, ev, kind, a)
		n.absorb(key, asked)
		if n.holds(key, kind, a) {
			return true
		}
	}
	return false
}

// refuse records that this node refused a proposer message for key: st is
// WRONG_SELECTION or MISMATCH (WRONG_ANSWER goes through refuseWrongAnswer).
func (n *Node) refuse(key instanceKey, st pb.Status, detail string) {
	n.setStatus(key, st, detail)
}

// refuseWrongAnswer records WRONG_ANSWER for key and keeps this node's own
// answer — the one that out-ranked the proposer's — locally, for diagnostics.
// The answer is never sent: f+1 WRONG_ANSWER statuses carry the penalty on
// their own (proofs.go).
func (n *Node) refuseWrongAnswer(key instanceKey, ownAnswer string) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		rec.ownAnswer = ownAnswer
	}
	n.setStatusLocked(key, pb.Status_STATUS_WRONG_ANSWER, "")
}

// refuseESMismatch records MISMATCH for key because the message's epoch
// was outside this node's window (epochAcceptable), noting this node's own
// epoch — a diagnostic of where epoch states diverged — and counts it under
// protocol (EpochMismatches). No penalty ever follows from it.
func (n *Node) refuseESMismatch(key instanceKey, protocol config.ConsensusMode) {
	own := n.currentES() // this node's own ES, which the message's did not match
	n.refuse(key, pb.Status_STATUS_MISMATCH, fmt.Sprintf("es_mismatch: own epoch %d", own.Epoch))
	n.esMismatches.add(protocol)
}

// instanceDeadline is how long after an instance's first proposer message a
// node waits before concluding no COMMIT is coming (config.InstanceDeadline
// of its protocol; the longest type's when the protocol isn't known).
func (n *Node) instanceDeadline(protocol config.ConsensusMode) time.Duration {
	if protocol == "" {
		return n.cfg.Consensus.MaxInstanceDeadline()
	}
	return n.cfg.Consensus.InstanceDeadline(protocol)
}

// roundLeft is how long the round ctx belongs to has left: up to its
// deadline (a proposer's round runs under RoundTimeout), else mode's node
// timeout — the longest type's for an empty mode.
func (n *Node) roundLeft(ctx context.Context, mode config.ConsensusMode) time.Duration {
	if dl, ok := ctx.Deadline(); ok {
		return time.Until(dl)
	}
	if mode == "" {
		return n.cfg.Consensus.MaxRoundTimeout()
	}
	return n.cfg.Consensus.RoundTimeout(mode)
}

// status returns this node's current view of key. It is lazy: the first read
// of a record past its deadline with no final status records PARTIAL —
// "no_response" if this node never responded, "no_commit" if it did (the
// round may still have committed without this node seeing the COMMIT;
// settle then asks its peers for it once, and a COMMIT found upgrades the
// PARTIAL, before the report is built).
func (n *Node) status(key instanceKey) instanceStatus {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	return n.statusLocked(key, time.Now())
}

// statusLocked is status with n.hist.mu held.
func (n *Node) statusLocked(key instanceKey, now time.Time) instanceStatus {
	rec := n.hist.recordLocked(key)
	if rec == nil {
		return statusMissing
	}
	if rec.ev.Status != pb.Status_STATUS_UNSPECIFIED {
		return localStatus(rec.ev.Status)
	}
	if now.Sub(rec.firstSeen) < n.instanceDeadline(rec.protocol) {
		return statusInProgress
	}
	detail := "no_response"
	if rec.responded {
		detail = "no_commit"
	}
	n.setStatusLocked(key, pb.Status_STATUS_PARTIAL, detail)
	return statusPartial
}

// awaitingFetch reports whether key timed out to PARTIAL without a COMMIT
// although this node responded, and settle has not yet asked its peers for
// the COMMIT.
func (n *Node) awaitingFetch(key instanceKey) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	return rec != nil && rec.responded && !rec.fetched &&
		rec.ev.Status == pb.Status_STATUS_PARTIAL && len(rec.ev.Commits) == 0
}

// markFetched notes that settle has asked its peers for key's COMMIT.
func (n *Node) markFetched(key instanceKey) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		rec.fetched = true
	}
}

// ── Recovery: GetInstance, fetch, holes ─────────────────────────────────────

// GetInstance answers a peer's evidence request for one instance with the
// proposer-signed messages and COMMIT this node holds — never its status,
// which belongs only in its own report. Empty if it holds none.
func (n *Node) GetInstance(_ context.Context, req *pb.GetInstanceRequest) (*pb.InstanceEvidence, error) {
	out := &pb.InstanceEvidence{ProposerId: req.ProposerId, SeqNum: req.SeqNum}
	if n.refuseGetInstance.Load() {
		return out, nil
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(instanceKey{req.ProposerId, req.SeqNum})
	if rec == nil {
		return out, nil
	}
	out.ClientRequest = rec.ev.ClientRequest
	out.Prepares = append(out.Prepares, rec.ev.Prepares...)
	out.Accepts = append(out.Accepts, rec.ev.Accepts...)
	out.Ranks = append(out.Ranks, rec.ev.Ranks...)
	out.Commits = append(out.Commits, rec.ev.Commits...)
	return out, nil
}

// isProposerKind reports whether kind names a proposer-signed message the
// history stores: PREPARE, ACCEPT, RANK or COMMIT.
func isProposerKind(kind string) bool {
	switch kind {
	case KindPrepare, KindAccept, KindRank, KindCommit:
		return true
	}
	return false
}

// ofAttempt returns the messages of xs that belong to attempt a (0: all of them).
func ofAttempt[T interface{ GetAttempt() int32 }](xs []T, a int32) []T {
	var out []T
	for _, x := range xs {
		if a == 0 || attemptOf(x.GetAttempt()) == a {
			out = append(out, x)
		}
	}
	return out
}

// kindOf copies ev's messages of kind and attempt a (0: every attempt) into out.
func kindOf(out, ev *pb.InstanceEvidence, kind string, a int32) {
	switch kind {
	case KindPrepare:
		out.Prepares = ofAttempt(ev.Prepares, a)
	case KindAccept:
		out.Accepts = ofAttempt(ev.Accepts, a)
	case KindRank:
		out.Ranks = ofAttempt(ev.Ranks, a)
	case KindCommit:
		out.Commits = ofAttempt(ev.Commits, a)
	}
}

// GetProposerMessage answers a replica asking this node, as proposer p of
// (p, n), for its own signed messages of one kind — PREPARE, ACCEPT, RANK or
// COMMIT — of one attempt (0: every attempt), with the client request m: only
// the first message carries m, and the asker needs it to verify an
// ACCEPT/selection, RANK or COMMIT. Only p is asked, as the one node sure to
// hold every message it signed (its own history keeps each before sending
// it). Never its status. Empty if it holds none.
func (n *Node) GetProposerMessage(_ context.Context, req *pb.ProposerMessageRequest) (*pb.InstanceEvidence, error) {
	if req.ProposerId != n.id {
		return nil, fmt.Errorf("node %d is not proposer %d: ask the proposer for its messages", n.id, req.ProposerId)
	}
	if !isProposerKind(req.Kind) {
		return nil, fmt.Errorf("unknown message kind %q: want %s, %s, %s or %s", req.Kind, KindPrepare, KindAccept, KindRank, KindCommit)
	}
	if req.Attempt < 0 {
		return nil, fmt.Errorf("invalid attempt %d", req.Attempt)
	}
	out := &pb.InstanceEvidence{ProposerId: req.ProposerId, SeqNum: req.SeqNum}
	if n.refuseGetInstance.Load() {
		return out, nil
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(instanceKey{req.ProposerId, req.SeqNum})
	if rec == nil {
		return out, nil
	}
	out.ClientRequest = rec.ev.ClientRequest
	kindOf(out, rec.ev, req.Kind, req.Attempt)
	return out, nil
}

// holds reports whether this node's record of key has a message of kind of
// attempt a (0: of any attempt).
func (n *Node) holds(key instanceKey, kind string, a int32) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	if rec == nil {
		return false
	}
	got := &pb.InstanceEvidence{} // rec's messages of kind and attempt a
	kindOf(got, rec.ev, kind, a)
	return len(got.Prepares)+len(got.Accepts)+len(got.Ranks)+len(got.Commits) > 0
}

// fetchProposerMessage asks key's proposer for its signed messages of kind
// (attempt a; 0: every attempt) that this node is missing
// (GetProposerMessage), and verifies and records each exactly as if it had
// arrived directly (absorb): a fetched PREPARE or ACCEPT is evidence like a
// received one, and a fetched COMMIT is applied. Of what the proposer
// returns, only messages of kind and attempt a are kept. Returns whether
// this node now holds such a message; the error says why the fetch failed.
func (n *Node) fetchProposerMessage(ctx context.Context, key instanceKey, kind string, a int32) (bool, error) {
	if !isProposerKind(kind) {
		return false, fmt.Errorf("unknown message kind %q", kind)
	}
	if n.holds(key, kind, a) {
		return true, nil
	}
	return n.fetchFromProposer(ctx, key, kind, a)
}

// fetchFromProposer is fetchProposerMessage without its shortcut: it asks
// the proposer even when this node holds a message of that kind and attempt
// — one an equivocating proposer may have sent it in place of the one a
// COMMIT names (fetchCandidates).
func (n *Node) fetchFromProposer(ctx context.Context, key instanceKey, kind string, a int32) (bool, error) {
	pc, ok := n.peers[key.proposer] // the proposer's connection
	if !ok {
		return false, fmt.Errorf("no connection to proposer %d", key.proposer)
	}
	ctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
	defer cancel()
	ev, err := pc.GetProposerMessage(ctx, &pb.ProposerMessageRequest{ProposerId: key.proposer, SeqNum: key.seq, Kind: kind, Attempt: a})
	if err != nil {
		nodeLog.Printf("[node %d] fetch of proposer %d seq %d's %s (attempt %d) failed: %v", n.id, key.proposer, key.seq, kind, a, err)
		return false, err
	}
	asked := &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq, ClientRequest: ev.GetClientRequest()} // only what was asked for
	kindOf(asked, ev, kind, a)
	n.absorb(key, asked)
	if !n.holds(key, kind, a) {
		return false, fmt.Errorf("proposer %d supplied no valid %s for seq %d (attempt %d)", key.proposer, kind, key.seq, a)
	}
	return true, nil
}

// sequencePollEvery is how often pollSequences asks the proposer again for
// the sequences still unresolved here.
const sequencePollEvery = 500 * time.Millisecond

// pollSequences asks proposer p, one GetInstance per sequence, for its
// sequences seqs this node is missing data for, and verifies and records
// every item it returns exactly as if it had arrived directly (absorb; a
// COMMIT is applied). It asks again every sequencePollEvery for the
// sequences still UNRESOLVED here, until each is RESOLVED or ctx ends. Only
// p is asked: it is the one node sure to hold every message it signed.
// Returns the sequences still unresolved, in ascending order (nil: all
// resolved).
func (n *Node) pollSequences(ctx context.Context, p int32, seqs []int64) []int64 {
	pending := make([]int64, 0, len(seqs)) // the asked n, deduped and ascending
	seen := make(map[int64]bool, len(seqs))
	for _, s := range seqs {
		if !seen[s] {
			seen[s] = true
			pending = append(pending, s)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })

	ticker := time.NewTicker(sequencePollEvery)
	defer ticker.Stop()
	for {
		pending = n.unresolvedOf(p, pending)
		if len(pending) == 0 {
			return nil
		}
		if pc, ok := n.peers[p]; ok {
			for _, s := range pending {
				n.fetchSequence(ctx, pc, instanceKey{p, s})
			}
			pending = n.unresolvedOf(p, pending)
			if len(pending) == 0 {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return pending
		case <-ticker.C:
		}
	}
}

// fetchSequence makes one GetInstance call to key's proposer, through pc,
// and absorbs what it returns.
func (n *Node) fetchSequence(ctx context.Context, pc pb.PBFTNodeClient, key instanceKey) {
	ctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
	defer cancel()
	ev, err := pc.GetInstance(ctx, &pb.GetInstanceRequest{ProposerId: key.proposer, SeqNum: key.seq})
	if err != nil {
		nodeLog.Printf("[node %d] poll of proposer %d seq %d failed: %v", n.id, key.proposer, key.seq, err)
		return
	}
	n.absorb(key, ev)
}

// unresolvedOf returns the sequences of p in seqs that are UNRESOLVED here.
func (n *Node) unresolvedOf(p int32, seqs []int64) []int64 {
	var out []int64
	for _, s := range seqs {
		if n.resolution(instanceKey{p, s}) == unresolved {
			out = append(out, s)
		}
	}
	return out
}

// absorb verifies every item of a fetched record for key and stores those
// that verify — a fetched item is trusted exactly as far as a directly
// received one. Items for any other instance are ignored. The messages that
// carry m (PREPARE, verification ACCEPT) go first; ACCEPT/selection, RANK and
// COMMIT carry none, so theirs is this node's own or the record's
// client_request, verified against their d_m (requestFor). Returns whether a
// valid COMMIT was among them.
func (n *Node) absorb(key instanceKey, ev *pb.InstanceEvidence) (gotCommit bool) {
	for _, req := range ev.GetPrepares() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq {
			continue
		}
		if protocol, err := n.verifyProposerPrepare(req); err == nil {
			n.recordPrepare(req, protocol)
		}
	}
	for _, req := range ev.GetAccepts() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq {
			continue
		}
		if protocol, err := n.verifyProposerAccept(req); err == nil {
			n.recordAccept(req, protocol)
			if req.ClientRequest == nil { // ACCEPT/selection: keep the record's m if it names this d_m
				n.requestFor(key, req.RequestDigest, ev.GetClientRequest())
			}
		}
	}
	for _, req := range ev.GetRanks() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq {
			continue
		}
		if err := n.verifyProposerRank(req); err == nil {
			n.recordRank(req, n.requestFor(key, req.RequestDigest, ev.GetClientRequest()))
		}
	}
	for _, req := range ev.GetCommits() {
		if req.ProposerId != key.proposer || req.SeqNum != key.seq {
			continue
		}
		m := n.requestFor(key, req.RequestDigest, ev.GetClientRequest()) // nil: the COMMIT can't be validated
		if applied, _ := n.applyCommit(req, m); applied {
			gotCommit = true
		}
	}
	return gotCommit
}

// holdsMessage reports whether key's record holds the proposer message of
// kind whose signed payload has digest (record's dedupe key).
func (n *Node) holdsMessage(key instanceKey, kind string, digest []byte) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	return rec != nil && rec.seen[kind+"\x00"+string(digest)]
}

// fetch asks p first, then every other peer, for key, absorbing whatever
// verifies, until one supplies a valid COMMIT. It never *knows* the instance
// reached others: it asks because this node lacks something (a hole, or a
// round it responded to without receiving a COMMIT), and the answers say
// whether anyone holds it. One honest
// holder is enough; a Byzantine peer answering "empty" can't hide it, and
// can't forge it either.
func (n *Node) fetch(ctx context.Context, key instanceKey) (gotCommit bool) {
	for _, id := range n.askOrder(key.proposer) {
		ev, err := n.peers[id].GetInstance(ctx, &pb.GetInstanceRequest{ProposerId: key.proposer, SeqNum: key.seq})
		if err != nil {
			continue
		}
		if n.absorb(key, ev) {
			return true
		}
	}
	return false
}

// GetRequestCommit answers a peer asking whether the client request m — its
// (c, τc) — committed here, at any instance: the COMMIT applied here for it,
// with the client request its record holds, and that instance's (p, n). Empty
// if none is held. The asker re-verifies everything (resolveByRequest).
func (n *Node) GetRequestCommit(_ context.Context, m *pb.ClientRequest) (*pb.InstanceEvidence, error) {
	out := &pb.InstanceEvidence{}
	if n.refuseGetInstance.Load() || m == nil {
		return out, nil
	}
	key, commit, cm := n.appliedCommitForKey(RequestKey(m))
	if commit == nil {
		return out, nil
	}
	out.ProposerId, out.SeqNum, out.ClientRequest = key.proposer, key.seq, cm
	out.Commits = []*pb.CommitRequest{commit}
	return out, nil
}

// requestCommitAskEvery is how often resolveByRequest may ask the peers again
// about one sequence.
const requestCommitAskEvery = time.Second

// resolveByRequest resolves key — a sequence whose latest attempt is final
// here but whose request this node has seen commit nowhere — by asking every
// peer, p first, whether that request (c, τc) committed at any instance
// (GetRequestCommit). A COMMIT a peer returns is applied exactly as if it had
// arrived directly (absorb, validated against the client request it names),
// which records the request as applied and so makes key RESOLVED. Without
// this a node that missed the COMMIT of the instance that committed the
// request — another proposer's, after failover — can't name that instance,
// so it never asks for it, and key stays UNRESOLVED until a checkpoint epoch
// covers it. At most once per requestCommitAskEvery per sequence. Returns
// whether key's request is now applied here.
func (n *Node) resolveByRequest(ctx context.Context, key instanceKey) bool {
	n.hist.mu.Lock()
	rec := n.hist.recordLocked(key)
	if rec == nil || rec.ev.ClientRequest == nil || time.Since(rec.askedReq) < requestCommitAskEvery {
		n.hist.mu.Unlock()
		return false
	}
	rec.askedReq = time.Now()
	m := rec.ev.ClientRequest // the request key's instance ran
	n.hist.mu.Unlock()

	for _, id := range n.askOrder(key.proposer) {
		fctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
		ev, err := n.peers[id].GetRequestCommit(fctx, m)
		cancel()
		if err != nil {
			continue
		}
		for _, c := range ev.GetCommits() {
			cm := ev.GetClientRequest() // the request that instance ran; absorb checks it against the COMMIT's d_m
			if cm == nil {
				cm = m
			}
			n.absorb(instanceKey{c.ProposerId, c.SeqNum},
				&pb.InstanceEvidence{ProposerId: c.ProposerId, SeqNum: c.SeqNum, ClientRequest: cm, Commits: []*pb.CommitRequest{c}})
		}
		if n.requestApplied(m) {
			nodeLog.Printf("[node %d] proposer %d seq %d: RESOLVED — its request %s committed at another instance (COMMIT from peer %d)",
				n.id, key.proposer, key.seq, RequestKey(m), id)
			return true
		}
	}
	return false
}

// fetchCommit asks p first, then every other peer, for key's COMMIT, until
// one supplies a valid one, and keeps only that: the instance's other
// messages would move this node's record to attempts it never took part in.
// The committed attempt's phase messages follow (completeCommitted). m — the
// client request key names, already verified — is offered to absorb when a
// peer's record carries none, so a node with no record of key can still
// validate the COMMIT.
func (n *Node) fetchCommit(ctx context.Context, key instanceKey, m *pb.ClientRequest) (gotCommit bool) {
	for _, id := range n.askOrder(key.proposer) {
		ev, err := n.peers[id].GetInstance(ctx, &pb.GetInstanceRequest{ProposerId: key.proposer, SeqNum: key.seq})
		if err != nil {
			continue
		}
		only := &pb.InstanceEvidence{ProposerId: key.proposer, SeqNum: key.seq, ClientRequest: ev.GetClientRequest(), Commits: ev.GetCommits()} // the COMMIT alone
		if only.ClientRequest == nil {
			only.ClientRequest = m
		}
		if n.absorb(key, only) {
			return true
		}
	}
	return false
}

// askOrder is the peers to ask for an instance of proposer p: p first, then
// every other peer in id order.
func (n *Node) askOrder(p int32) []int32 {
	order := make([]int32, 0, len(n.peers)) // p first, then every other peer in id order
	if _, ok := n.peers[p]; ok {
		order = append(order, p)
	}
	others := make([]int32, 0, len(n.peers))
	for id := range n.peers {
		if id != p {
			others = append(others, id)
		}
	}
	sort.Slice(others, func(i, j int) bool { return others[i] < others[j] })
	return append(order, others...)
}

// settle fetches key if this node lacks it (MISSING) or responded to it
// without receiving a COMMIT by the deadline (awaitingFetch: already PARTIAL,
// fetched once), then records its final status: COMMITTED if a COMMIT turned
// up, else PARTIAL —
// "no_commit_after_fetch" if this node had responded, "fetched_only" if it
// only has the round's messages because it fetched them. Any other record is
// left alone.
func (n *Node) settle(ctx context.Context, key instanceKey) instanceStatus {
	before := n.status(key) // this node's view before fetching (lazily PARTIAL past the deadline)
	awaiting := n.awaitingFetch(key)
	if before != statusMissing && !awaiting {
		return before
	}
	if awaiting {
		n.markFetched(key)
	}
	if n.fetch(ctx, key) {
		return statusCommitted
	}
	if awaiting {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "no_commit_after_fetch")
	} else {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "fetched_only")
	}
	return n.status(key)
}

// finalizeFetched records PARTIAL for key if this node holds a record for it
// but no final status yet — the instance is settled elsewhere (a certified
// checkpoint covers it), so there is nothing left to wait for. The detail is
// "no_commit_after_fetch" if this node had responded, "fetched_only"
// otherwise.
func (n *Node) finalizeFetched(key instanceKey) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	if rec == nil || rec.ev.Status != pb.Status_STATUS_UNSPECIFIED {
		return
	}
	detail := "fetched_only"
	if rec.responded {
		detail = "no_commit_after_fetch"
	}
	n.setStatusLocked(key, pb.Status_STATUS_PARTIAL, detail)
}

// intervalBounds returns the n range of proposer checkpoint interval k
// (1-based): [(k−1)·I+1, k·I] with I = consensus.checkpoint_interval.
func (n *Node) intervalBounds(k int64) (lo, hi int64) {
	interval := int64(n.cfg.Consensus.CheckpointInterval)
	if interval <= 0 {
		interval = 10
	}
	return (k-1)*interval + 1, k * interval
}

// intervalComplete reports whether this node holds complete data for every
// n of p's interval k (recordComplete). Only then may it report the interval:
// one hole blocks the whole interval.
func (n *Node) intervalComplete(p int32, k int64) bool {
	lo, hi := n.intervalBounds(k)
	for s := lo; s <= hi; s++ {
		if !n.recordComplete(instanceKey{p, s}) {
			return false
		}
	}
	return true
}

// resolution is a sequence's per-(p, n) status, beside its per-attempt one:
// RESOLVED or UNRESOLVED.
type resolution int

const (
	unresolved resolution = iota // neither committed nor its request committed elsewhere, nor certified
	resolved                     // committed, its request committed at some proposer, or covered by a certified checkpoint
)

func (r resolution) String() string {
	if r == resolved {
		return "RESOLVED"
	}
	return "UNRESOLVED"
}

// resolution reports key's resolution: RESOLVED if this node holds a valid
// COMMIT for (p, n) — status COMMITTED: one it validated and applied — or if
// the client request assigned to it was committed (requestApplied: at p or at
// any other proposer, its COMMIT applied here). A ranking COMMIT caught lying
// (INVALID_COMMIT, WRONG_AGGREGATION) does not resolve it: only a Byzantine
// node would take it as committed, so the sequence stays UNRESOLVED until the
// request commits honestly somewhere. A sequence a certified checkpoint
// covers (n ≤ p's certified position) is RESOLVED whatever this node holds:
// its outcome is settled, later messages for it are stale, and — since an
// honest reporter reports only RESOLVED sequences and a certified quorum has
// f+1 of them — its request committed somewhere. That marks nothing applied:
// the request is applied here only once a COMMIT for it is. Computed from
// current state each time, so it never goes stale.
func (n *Node) resolution(key instanceKey) resolution {
	n.hist.mu.Lock()
	if ph := n.hist.byP[key.proposer]; ph != nil && key.seq <= ph.certified {
		n.hist.mu.Unlock()
		return resolved // a certified checkpoint covers it: its outcome is settled, and its request committed somewhere
	}
	rec := n.hist.recordLocked(key)
	if rec == nil {
		n.hist.mu.Unlock()
		return unresolved
	}
	m, committed := rec.ev.ClientRequest, rec.ev.Status == pb.Status_STATUS_COMMITTED
	n.hist.mu.Unlock()
	if committed || n.requestApplied(m) {
		return resolved
	}
	return unresolved
}

// recordComplete reports whether this node's record of key is final — what it
// reports will not change: its latest attempt has a final status and the
// sequence is RESOLVED (resolution), so no further attempt is needed. A
// sequence whose request never commits anywhere stays UNRESOLVED, and keeps
// p's interval from being reported here. With attempt reports a COMMITTED
// record is also not final while completeCommitted still runs.
func (n *Node) recordComplete(key instanceKey) bool {
	if n.attemptReports() && n.completingNow(key) {
		return false // attempt reports: a COMMITTED record waits for its committed attempt's phase messages, so honest reporters agree on its h
	}
	return n.status(key).complete() && n.resolution(key) == resolved
}

// setCompleting marks whether completeCommitted is fetching key's committed
// attempt's phase messages.
func (n *Node) setCompleting(key instanceKey, on bool) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		rec.completing = on
	}
}

// completingNow reports whether completeCommitted is still fetching for key.
func (n *Node) completingNow(key instanceKey) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	return rec != nil && rec.completing
}

// missing lists the holes in p's sequence: every n below the highest n known
// for p with no record at all.
func (n *Node) missing(p int32) []int64 {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	ph := n.hist.byP[p]
	if ph == nil {
		return nil
	}
	var out []int64 // holes in ascending order
	for s := ph.certified + 1; s < ph.high; s++ {
		if ph.recs[s] == nil {
			out = append(out, s)
		}
	}
	return out
}

// fillHoles settles every incomplete n of p's interval k up to high — this
// node's own high-water mark for p, or a higher one learned from others (in
// step 2, from their checkpoint reports; a node p withheld everything from
// knows no n of p at all otherwise). Returns intervalComplete afterwards.
func (n *Node) fillHoles(ctx context.Context, p int32, k int64, high int64) bool {
	lo, hi := n.holeRange(p, k, high)
	for s := lo; s <= hi; s++ {
		n.settleSeq(ctx, instanceKey{p, s})
	}
	return n.intervalComplete(p, k)
}

// holeRange raises p's known high-water mark to high and returns the n range
// of p's interval k up to it.
func (n *Node) holeRange(p int32, k int64, high int64) (lo, hi int64) {
	n.hist.mu.Lock()
	ph := n.hist.proposerLocked(p)
	if high > ph.high {
		ph.high = high
	}
	known := ph.high // the highest n of p this node now knows of
	n.hist.mu.Unlock()

	lo, hi = n.intervalBounds(k)
	if hi > known {
		hi = known
	}
	return lo, hi
}

// settleSeq settles key (settle) and, if its latest attempt is final here but
// its sequence UNRESOLVED, asks whether its request committed at another
// instance (resolveByRequest).
func (n *Node) settleSeq(ctx context.Context, key instanceKey) {
	if st := n.settle(ctx, key); st.complete() && n.resolution(key) == unresolved {
		n.resolveByRequest(ctx, key)
	}
}

// settleTimeout bounds one background settleSeq: the peers it asks one by one
// may include one that never answers (a crash_silent node).
const settleTimeout = 10 * time.Second

// fillHolesInBackground is fillHoles for the checkpoint loop: every n of p's
// interval k that needs a peer asked — MISSING, waiting for its one COMMIT
// fetch, or final but UNRESOLVED — is settled by a goroutine of its own, at
// most one per n at a time, and the loop never waits on a peer. A peer that
// takes every call and answers none would otherwise hold the loop for each
// call's timeout, and with it every proposer's report (and, with f such
// peers, every epoch: the remaining 2f+1 must all report). Returns
// intervalComplete now; the loop checks again on its next tick.
func (n *Node) fillHolesInBackground(p int32, k int64, high int64) bool {
	lo, hi := n.holeRange(p, k, high)
	for s := lo; s <= hi; s++ {
		key := instanceKey{p, s}
		if !n.needsSettling(key) || !n.startSettling(key) {
			continue
		}
		go func() {
			ctx, cancel := n.ownContext(settleTimeout)
			defer cancel()
			defer n.doneSettling(key)
			n.settleSeq(ctx, key)
		}()
	}
	return n.intervalComplete(p, k)
}

// needsSettling reports whether settleSeq would ask a peer for key: it is
// MISSING, or responded to without a COMMIT by its deadline (awaitingFetch),
// or final here but UNRESOLVED.
func (n *Node) needsSettling(key instanceKey) bool {
	st := n.status(key)
	return st == statusMissing || n.awaitingFetch(key) || (st.complete() && n.resolution(key) == unresolved)
}

// startSettling marks key as being settled in the background; false if it
// already is.
func (n *Node) startSettling(key instanceKey) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if n.hist.settling[key] {
		return false
	}
	if n.hist.settling == nil {
		n.hist.settling = make(map[instanceKey]bool)
	}
	n.hist.settling[key] = true
	return true
}

// doneSettling clears startSettling's mark.
func (n *Node) doneSettling(key instanceKey) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	delete(n.hist.settling, key)
}

// ── Test accessors ───────────────────────────────────────────────────────────

// InstanceEvidenceForTest returns a copy of this node's record for (p, seq),
// statements included, or nil. Production code must never use this.
func (n *Node) InstanceEvidenceForTest(p int32, seq int64) *pb.InstanceEvidence {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(instanceKey{p, seq})
	if rec == nil {
		return nil
	}
	return proto.Clone(rec.ev).(*pb.InstanceEvidence)
}

// InstanceStatusForTest returns this node's status for (p, seq)'s latest
// attempt as a string (MISSING, IN_PROGRESS, COMMITTED, WRONG_ANSWER,
// WRONG_SELECTION, MISMATCH, PARTIAL, INVALID_COMMIT, WRONG_AGGREGATION).
func (n *Node) InstanceStatusForTest(p int32, seq int64) string {
	return n.status(instanceKey{p, seq}).String()
}

// ResolutionForTest returns this node's resolution of sequence (p, seq):
// RESOLVED or UNRESOLVED.
func (n *Node) ResolutionForTest(p int32, seq int64) string {
	return n.resolution(instanceKey{p, seq}).String()
}

// IntervalCompleteForTest reports intervalComplete(p, k).
func (n *Node) IntervalCompleteForTest(p int32, k int64) bool {
	return n.intervalComplete(p, k)
}

// FillHolesForTest runs fillHoles(p, k, high).
func (n *Node) FillHolesForTest(ctx context.Context, p int32, k int64, high int64) bool {
	return n.fillHoles(ctx, p, k, high)
}

// MissingForTest returns the holes in p's sequence.
func (n *Node) MissingForTest(p int32) []int64 {
	return n.missing(p)
}

// SettlePendingForTest settles every record this node holds that is past its
// deadline without a final status — fetching a COMMIT for the ones it
// responded to — as the checkpoint loop does before building a report.
// Production code must never use this.
func (n *Node) SettlePendingForTest(ctx context.Context) {
	n.hist.mu.Lock()
	var keys []instanceKey // every stored instance, settled below without the lock held
	for p, ph := range n.hist.byP {
		for s := range ph.recs {
			keys = append(keys, instanceKey{p, s})
		}
	}
	n.hist.mu.Unlock()
	for _, k := range keys {
		n.settle(ctx, k)
	}
}

// ExpireInstancesForTest moves every record's first-seen and created times
// back past the deadline and t_retry, so tests needn't sleep through them. It
// completes no UNRESOLVED sequence (recordComplete needs RESOLVED).
// Production code must never use this.
func (n *Node) ExpireInstancesForTest() {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	back := 2 * n.instanceDeadline("") // how far back every record moves
	if r := n.cfg.Consensus.MaxRetryTimeout() + n.instanceDeadline(""); r > back {
		back = r
	}
	past := time.Now().Add(-back)
	for _, ph := range n.hist.byP {
		for _, rec := range ph.recs {
			rec.firstSeen = past
			rec.createdAt = past
		}
	}
}

// ForgetInstanceForTest drops this node's record of (p, seq), as if it had
// left memory (forgetOutOfMemory). Production code must never use this.
func (n *Node) ForgetInstanceForTest(p int32, seq int64) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if ph := n.hist.byP[p]; ph != nil {
		n.hist.dropLocked(p, ph, seq)
	}
}

// RecordCompleteForTest reports recordComplete(p, seq).
func (n *Node) RecordCompleteForTest(p int32, seq int64) bool {
	return n.recordComplete(instanceKey{p, seq})
}

// pastHighWater reports whether this node's next sequence number would be
// past its own certified position + historyHighWater, which every peer
// refuses (recordTooFar).
func (n *Node) pastHighWater() bool {
	next := atomic.LoadInt64(&n.seqNum) + 1
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	return next > n.hist.proposerLocked(n.id).certified+historyHighWater
}

// SetHistoryLimitsForTest sets the history cap and the high-water mark H,
// returning a func that restores them. Production code must never use this.
func SetHistoryLimitsForTest(capPerProposer int, highWater int64) (restore func()) {
	oldCap, oldH := historyCapPerProposer, historyHighWater
	historyCapPerProposer, historyHighWater = capPerProposer, highWater
	return func() { historyCapPerProposer, historyHighWater = oldCap, oldH }
}

// markDesignated records that this node admitted key's current attempt's
// PREPARE as coming from the request's designated proposer (gate).
func (n *Node) markDesignated(key instanceKey) {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		rec.designated = attemptOf(rec.attempt)
	}
}

// designatedAttempt reports whether this node admitted the PREPARE of key's
// current attempt as coming from the designated proposer: that attempt's
// ACCEPT/selection or RANK is then answered whatever the client's list says
// now (gate) — designation is decided once per attempt, at its first message.
func (n *Node) designatedAttempt(key instanceKey) bool {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	return rec != nil && rec.designated != 0 && rec.designated == attemptOf(rec.attempt)
}
