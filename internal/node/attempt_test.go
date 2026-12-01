package node

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// Attempts: a proposer whose round for a request failed runs it again under
// the same (p, n) as attempt a+1 (request_handler.go). Every message signs
// its attempt, so attempts are distinct messages, never equivocation.

// An ACCEPT signed for attempt 2 does not verify as attempt 1's, and an unset
// attempt is attempt 1.
func TestAttemptSignaturesDiffer(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeVerification)
	es := nodes[0].currentES()
	a1 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "42", nil, es.Epoch, nil)
	a2 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 2, "42", nil, es.Epoch, nil)

	moved := proto.Clone(a2).(*pb.AcceptRequest) // attempt 2's signature presented as attempt 1
	moved.Attempt = 1
	if _, err := nodes[1].verifyProposerAccept(moved); err == nil {
		t.Fatal("attempt 2's signature verified as attempt 1")
	}
	unset := proto.Clone(a1).(*pb.AcceptRequest) // attempt left unset: attempt 1
	unset.Attempt = 0
	if _, err := nodes[1].verifyProposerAccept(unset); err != nil {
		t.Fatalf("an unset attempt must be attempt 1: %v", err)
	}
}

// A record moves to a later attempt and keeps the earlier one's final status;
// a message of an earlier attempt is then stored but not acted on.
func TestRecordMovesToLaterAttempt(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	es := nodes[0].currentES()
	wrong := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "byz-1234", nil, es.Epoch, nil)
	retry := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 2, "Paris", nil, es.Epoch, nil)
	r := nodes[1]

	refuseAs(t, r, wrong, pb.Status_STATUS_WRONG_ANSWER)
	if got := r.recordAccept(retry, config.ModeVerification); got != recordNew {
		t.Fatalf("attempt 2's ACCEPT: %v, want recordNew (a new attempt, not a conflict)", got)
	}
	ev := r.InstanceEvidenceForTest(0, 1)
	if ev.Attempt != 2 || ev.Status != pb.Status_STATUS_UNSPECIFIED ||
		len(ev.Previous) != 1 || ev.Previous[0].Attempt != 1 || ev.Previous[0].Status != pb.Status_STATUS_WRONG_ANSWER {
		t.Fatalf("record after attempt 2: attempt %d status %v previous %v", ev.Attempt, ev.Status, ev.Previous)
	}

	late := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "byz-5678", nil, es.Epoch, nil) // another attempt-1 ACCEPT, arriving late
	if got := r.recordAccept(late, config.ModeVerification); got != recordStaleAttempt {
		t.Fatalf("a late attempt-1 ACCEPT: %v, want recordStaleAttempt", got)
	}
	if n := len(r.InstanceEvidenceForTest(0, 1).Accepts); n != 3 {
		t.Fatalf("record holds %d ACCEPTs, want all 3 kept as evidence", n)
	}
}

// A node moves to attempt a+1 only when it is justified — by proof (f+1
// REJECTs of attempt a), at once; or by failover (it holds the broadcast),
// once its part in attempt a is over — and never once its record is final.
func TestAwaitAttemptGates(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	r := nodes[1]
	ctx := context.Background()
	broadcastHeld := func(m *pb.ClientRequest) {
		r.requests.mu.Lock()
		if r.requests.relays == nil {
			r.requests.relays = map[string]*relayChain{}
		}
		r.requests.relays[RequestKey(m)] = &relayChain{done: make(chan struct{})}
		r.requests.mu.Unlock()
	}
	rejectsOf := func(a *pb.AcceptRequest, ids ...int32) []*pb.Reject {
		var out []*pb.Reject
		for _, id := range ids {
			out = append(out, nodes[id].buildReject(config.ModeVerification, 0, a.SeqNum, a.Attempt, a.Epoch,
				a.RequestDigest, a.SolutionHash, nil))
		}
		return out
	}

	// In progress (no status, deadline far off).
	m1 := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeVerification)
	a1 := nodes[0].signAcceptAt(config.ModeVerification, m1, 1, 1, "42", nil, es.Epoch, nil)
	holding(t, r, 1, a1)
	r.cfg.Consensus.SetNodeTimeoutForTest(30) // a deadline past awaitAttempt's wait
	unjustified := r.awaitAttempt(ctx, instanceKey{0, 1}, 2, nil, nil)
	tooFew := r.awaitAttempt(ctx, instanceKey{0, 1}, 2, rejectsOf(a1, 2), nil)
	proven := r.awaitAttempt(ctx, instanceKey{0, 1}, 2, rejectsOf(a1, 2, 3), nil)
	broadcastHeld(m1)
	notReady := r.awaitAttempt(ctx, instanceKey{0, 1}, 2, nil, nil)
	r.cfg.Consensus.SetNodeTimeoutForTest(1)
	if unjustified == nil || !strings.Contains(unjustified.Error(), "attempt_unjustified") {
		t.Errorf("attempt 2 with no proof and no broadcast: %v, want attempt_unjustified", unjustified)
	}
	if tooFew == nil || !strings.Contains(tooFew.Error(), "attempt_unjustified") {
		t.Errorf("attempt 2 with one REJECT as proof: %v, want attempt_unjustified", tooFew)
	}
	if proven != nil {
		t.Errorf("attempt 2 with f+1 REJECTs of attempt 1, while attempt 1 runs here: %v, want admitted at once", proven)
	}
	if notReady == nil || !strings.Contains(notReady.Error(), "attempt_not_ready") {
		t.Errorf("failover attempt 2 while attempt 1 runs here: %v, want attempt_not_ready", notReady)
	}

	// Refused (final status) and the broadcast held: a failover attempt 2 may come.
	m2 := clientRequestFor(clientID, clientKey, "r2", "q", config.ModeVerification)
	refuseAs(t, r, nodes[0].signAcceptAt(config.ModeVerification, m2, 2, 1, "byz-1", nil, es.Epoch, nil), pb.Status_STATUS_WRONG_ANSWER)
	broadcastHeld(m2)
	if err := r.awaitAttempt(ctx, instanceKey{0, 2}, 2, nil, nil); err != nil {
		t.Errorf("attempt 2 after a refused attempt 1, broadcast held: %v", err)
	}

	// Refused, and the request committed elsewhere: RESOLVED and final, so
	// attempt 2 is too late.
	m3 := clientRequestFor(clientID, clientKey, "r3", "q", config.ModeVerification)
	a3 := nodes[0].signAcceptAt(config.ModeVerification, m3, 3, 1, "byz-2", nil, es.Epoch, nil)
	refuseAs(t, r, a3, pb.Status_STATUS_WRONG_ANSWER)
	r.recordClientTimestamp(m3.ClientId, m3.Timestamp) // committed at another proposer
	if err := r.awaitAttempt(ctx, instanceKey{0, 3}, 2, rejectsOf(a3, 2, 3), nil); err == nil || !strings.Contains(err.Error(), "attempt_too_late") {
		t.Errorf("attempt 2 of a final record: %v, want attempt_too_late", err)
	}
}

// A failover attempt started as soon as the proposer's round timed out — before
// the replica's instance deadline, which adds the vote grace and 1 s — waits
// for the replica's part in the previous attempt to end, instead of being
// refused (seen live: every replica refused such a ranking attempt 2 with
// attempt_not_ready, and the relays waited a whole t_retry).
func TestAwaitAttemptWaitsOutRoundTimeoutGap(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	r := nodes[1]
	r.cfg.Consensus.SetNodeTimeoutForTest(1) // round 1 s
	r.cfg.Consensus.VoteGraceMs = 1000       // instance deadline 1 + 1 + 1 = 3 s: a 2 s gap
	m := clientRequestFor(clientID, clientKey, "gap", "q", config.ModeVerification)
	holding(t, r, 1, nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "42", nil, es.Epoch, nil))
	r.requests.mu.Lock()
	if r.requests.relays == nil {
		r.requests.relays = map[string]*relayChain{}
	}
	r.requests.relays[RequestKey(m)] = &relayChain{done: make(chan struct{})} // the client's broadcast is here
	r.requests.mu.Unlock()

	time.Sleep(r.cfg.Consensus.RoundTimeout(config.ModeVerification)) // the proposer's round has just timed out
	start := time.Now()
	if err := r.awaitAttempt(context.Background(), instanceKey{0, 1}, 2, nil, nil); err != nil {
		t.Fatalf("attempt 2 right after the round timed out: %v, want admitted once attempt 1's deadline passes here", err)
	}
	if waited := time.Since(start); waited < 1500*time.Millisecond {
		t.Errorf("admitted after %v, want after attempt 1's deadline here (about 2 s)", waited)
	}
}

// A failover attempt whose first message arrives just before the client's
// broadcast — the proposer's own relay visit starts the attempt the moment the
// broadcast reaches it — waits for the broadcast instead of being refused as
// unjustified (seen live in exp 3.3: every validator refused such an attempt 2,
// and the relays then waited a whole t_retry on a round that had already failed).
// With no broadcast at all it is still refused, after the wait.
func TestAwaitAttemptWaitsForBroadcast(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	r := nodes[1]
	r.cfg.Consensus.SetNodeTimeoutForTest(1)
	r.cfg.Consensus.VoteGraceMs = 1000 // attemptWait 2 s + RetryMargin
	m := clientRequestFor(clientID, clientKey, "late-bcast", "q", config.ModeVerification)
	refuseAs(t, r, nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "byz-1", nil, es.Epoch, nil), pb.Status_STATUS_WRONG_ANSWER)

	go func() { // the broadcast lands 200 ms after attempt 2's first message
		time.Sleep(200 * time.Millisecond)
		r.requests.mu.Lock()
		if r.requests.relays == nil {
			r.requests.relays = map[string]*relayChain{}
		}
		r.requests.relays[RequestKey(m)] = &relayChain{done: make(chan struct{})}
		r.requests.mu.Unlock()
	}()
	start := time.Now()
	if err := r.awaitAttempt(context.Background(), instanceKey{0, 1}, 2, nil, nil); err != nil {
		t.Fatalf("attempt 2 just before its broadcast: %v, want admitted once the broadcast arrives", err)
	}
	if waited := time.Since(start); waited < 150*time.Millisecond || waited > time.Second {
		t.Errorf("admitted after %v, want about 200 ms (when the broadcast arrived)", waited)
	}

	// No broadcast ever: refused, after the wait.
	m2 := clientRequestFor(clientID, clientKey, "no-bcast", "q", config.ModeVerification)
	refuseAs(t, r, nodes[0].signAcceptAt(config.ModeVerification, m2, 2, 1, "byz-2", nil, es.Epoch, nil), pb.Status_STATUS_WRONG_ANSWER)
	start = time.Now()
	err := r.awaitAttempt(context.Background(), instanceKey{0, 2}, 2, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "attempt_unjustified") {
		t.Fatalf("attempt 2 with no proof and no broadcast: %v, want attempt_unjustified", err)
	}
	if waited := time.Since(start); waited < 2*time.Second {
		t.Errorf("refused after %v, want after attemptWait (about 3 s)", waited)
	}
}

// A failed instance's sequence stays UNRESOLVED — and its interval
// unreportable — whatever the time and whether or not this node holds the
// request's broadcast, until the request commits at some proposer; a sequence
// whose COMMIT this node holds is RESOLVED.
func TestFailedInstanceFinality(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	r := nodes[1]
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeVerification)
	refuseAs(t, r, nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "byz-1", nil, es.Epoch, nil), pb.Status_STATUS_WRONG_ANSWER)
	key := instanceKey{0, 1}

	unresolvedHere := func(when string) {
		t.Helper()
		if got := r.ResolutionForTest(0, 1); got != "UNRESOLVED" || r.recordComplete(key) {
			t.Fatalf("%s: resolution %s, complete %v; want UNRESOLVED and not complete", when, got, r.recordComplete(key))
		}
	}
	unresolvedHere("refused")
	r.ExpireInstancesForTest()
	unresolvedHere("past t_retry, no broadcast")
	r.requests.mu.Lock()
	r.requests.relays = map[string]*relayChain{RequestKey(m): {done: make(chan struct{})}}
	r.requests.mu.Unlock()
	unresolvedHere("broadcast held")
	r.recordClientTimestamp(m.ClientId, m.Timestamp) // the request committed (at some proposer)
	if got := r.ResolutionForTest(0, 1); got != "RESOLVED" || !r.recordComplete(key) {
		t.Fatalf("after its request committed: resolution %s, complete %v; want RESOLVED and complete", got, r.recordComplete(key))
	}

	// A sequence whose valid COMMIT this node holds (status COMMITTED) is
	// RESOLVED; merely storing a COMMIT is not enough.
	m2 := clientRequestFor(clientID, clientKey, "r2", "q", config.ModeVerification)
	a2 := nodes[0].signAcceptAt(config.ModeVerification, m2, 2, 1, "Paris", nil, es.Epoch, nil)
	if got := r.ResolutionForTest(0, 2); got != "UNRESOLVED" {
		t.Fatalf("unseen sequence: %s, want UNRESOLVED", got)
	}
	r.recordAccept(a2, config.ModeVerification)
	c2 := verificationCommit(nodes, a2)
	r.recordCommit(c2, config.ModeVerification, m2)
	if got := r.ResolutionForTest(0, 2); got != "UNRESOLVED" {
		t.Fatalf("sequence with a stored, unvalidated COMMIT: %s, want UNRESOLVED", got)
	}
	r.markCommitted(c2)
	if got := r.ResolutionForTest(0, 2); got != "RESOLVED" {
		t.Fatalf("sequence with a valid COMMIT: %s, want RESOLVED", got)
	}
}

// accepted is node id's signed ACCEPTED of accept.
func acceptedFor(nodes []*Node, id int32, accept *pb.AcceptRequest) *pb.Accepted {
	x := &pb.Accepted{MsgType: MsgType(KindAccepted, config.ModeVerification), NodeId: id, ProposerId: accept.ProposerId,
		SeqNum: accept.SeqNum, Attempt: accept.Attempt, RequestDigest: accept.RequestDigest, SolutionHash: accept.SolutionHash, Epoch: accept.Epoch}
	x.Signature = crypto.Sign(nodes[id].privKey, acceptedPayload(x))
	return x
}

// verificationCommit is proposer 0's COMMIT of accept with Q'_a from nodes 2, 3.
func verificationCommit(nodes []*Node, accept *pb.AcceptRequest) *pb.CommitRequest {
	c := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeVerification), ProposerId: 0,
		SeqNum: accept.SeqNum, Attempt: accept.Attempt, RequestDigest: accept.RequestDigest, SolutionHash: accept.SolutionHash,
		Epoch: accept.Epoch, Accepted: []*pb.Accepted{acceptedFor(nodes, 2, accept), acceptedFor(nodes, 3, accept)}}
	c.ProposerSig = SignCommitForTest(nodes[0].privKey, c)
	return c
}

// Two attempts' messages are not equivocation, but two COMMITs for one
// (p, n) are, whatever their attempts.
func TestTwoCommitsOneInstanceIsEquivocation(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	es := nodes[0].currentES()
	a1 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "Paris", nil, es.Epoch, nil)
	a2 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 2, "Paris, France", nil, es.Epoch, nil)

	clean := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Accepts: []*pb.AcceptRequest{a1, a2},
		Commits: []*pb.CommitRequest{verificationCommit(nodes, a2)}}
	if out := nodes[1].EvaluateInstanceForTest(0, 1, slotsOf(clean, clean, clean)); out.Status != "COMMITTED" || len(out.PRPenalty) != 0 {
		t.Fatalf("one ACCEPT per attempt and one COMMIT: want COMMITTED, no PR penalty, got %+v", out)
	}

	both := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Accepts: []*pb.AcceptRequest{a1, a2},
		Commits: []*pb.CommitRequest{verificationCommit(nodes, a1), verificationCommit(nodes, a2)}}
	out := nodes[1].EvaluateInstanceForTest(0, 1, slotsOf(both, both, both))
	if out.PRPenalty[0] != repPenaltyViolation || !strings.Contains(strings.Join(out.Offenses, ";"), "COMMIT") {
		t.Fatalf("COMMITs of attempts 1 and 2: want one PR equivocation penalty, got %+v", out)
	}
}

// An honest node's PREPARED in two attempts is not replica equivocation; two
// different ones in one attempt are.
func TestHonestPreparedAcrossAttemptsNotEquivocation(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeSelection)
	es := nodes[0].currentES()
	ref1 := roundRef{protocol: config.ModeSelection, proposerID: 0, seqNum: 1, dm: dmOf(m), epoch: es.Epoch, attempt: 1}
	ref2 := ref1
	ref2.attempt = 2
	set := func(ref roundRef, answer1 string) []*pb.Prepared {
		return []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, answer1), nodes[2].ownCandidate(ref, "c")}
	}
	acceptOf := func(ref roundRef, cands []*pb.Prepared) *pb.AcceptRequest {
		return nodes[0].signAcceptAt(config.ModeSelection, m, 1, ref.attempt, cands[0].Answer, cands, es.Epoch, nil)
	}
	prep := nodes[0].signPrepareAt(config.ModeSelection, m, 1, 1, es.Epoch, nil)

	acrossAttempts := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m,
		Prepares: []*pb.PrepareRequest{prep}, Accepts: []*pb.AcceptRequest{acceptOf(ref1, set(ref1, "b")), acceptOf(ref2, set(ref2, "b2"))}}
	if out := nodes[3].EvaluateInstanceForTest(0, 1, slotsOf(acrossAttempts, acrossAttempts, acrossAttempts)); out.PRPenalty[1] != 0 {
		t.Fatalf("node 1's PREPARED in attempts 1 and 2 penalized as equivocation: %v", out.Offenses)
	}

	oneAttempt := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m,
		Prepares: []*pb.PrepareRequest{prep}, Accepts: []*pb.AcceptRequest{acceptOf(ref1, set(ref1, "b"))}}
	other := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m,
		Prepares: []*pb.PrepareRequest{prep}, Accepts: []*pb.AcceptRequest{acceptOf(ref1, set(ref1, "b-again"))}}
	if out := nodes[3].EvaluateInstanceForTest(0, 1, slotsOf(oneAttempt, other, oneAttempt)); out.PRPenalty[1] != repPenaltyViolation {
		t.Fatalf("node 1's two PREPARED in attempt 1 not penalized: %v", out.Offenses)
	}
}

// refusedTwice is reporter r's record of an instance whose attempts 1 and 2
// it both refused as WRONG_ANSWER.
func refusedTwice(t *testing.T, r *Node, a1, a2 *pb.AcceptRequest) *pb.InstanceEvidence {
	t.Helper()
	refuseAs(t, r, a1, pb.Status_STATUS_WRONG_ANSWER)
	return refuseAs(t, r, a2, pb.Status_STATUS_WRONG_ANSWER)
}

// Each attempt refused by f+1 is its own SQ penalty; the attempt that
// committed is never penalized, an earlier wrong one still is.
func TestWrongAnswerPenalizedPerAttempt(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()

	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	a1 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 1, "byz-1", nil, es.Epoch, nil)
	a2 := nodes[0].signAcceptAt(config.ModeVerification, m, 1, 2, "byz-2", nil, es.Epoch, nil)
	out := nodes[0].EvaluateInstanceForTest(0, 1, slotsOf(
		refusedTwice(t, nodes[1], a1, a2), refusedTwice(t, nodes[2], a1, a2), holding(t, nodes[3], 1, a1, a2)))
	if out.SQPenalty[0] != 2*repPenaltyViolation || len(out.PRPenalty) != 0 {
		t.Fatalf("two wrong attempts, each refused by f+1: want two SQ penalties, got %+v", out)
	}

	m2 := clientRequestFor(clientID, clientKey, "r2", "what is the capital of France", config.ModeVerification)
	w := nodes[0].signAcceptAt(config.ModeVerification, m2, 2, 1, "byz-3", nil, es.Epoch, nil)
	ok := nodes[0].signAcceptAt(config.ModeVerification, m2, 2, 2, "Paris", nil, es.Epoch, nil)
	committed := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 2, ClientRequest: m2, Accepts: []*pb.AcceptRequest{w, ok},
		Commits: []*pb.CommitRequest{verificationCommit(nodes, ok)}}
	out = nodes[0].EvaluateInstanceForTest(0, 2, slotsOf(
		refuseAs(t, nodes[1], w, pb.Status_STATUS_WRONG_ANSWER), refuseAs(t, nodes[2], w, pb.Status_STATUS_WRONG_ANSWER), committed))
	if out.Status != "COMMITTED" || out.SQPenalty[0] != repPenaltyViolation {
		t.Fatalf("wrong attempt 1, committed attempt 2: want COMMITTED with one SQ penalty, got %+v", out)
	}
}

// The benchmarks' rate-driven attacks fire on attempt 1 only; a Byzantine
// mode misbehaves on every attempt.
func TestByzantineOnlyOnFirstAttempt(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	n := nodes[0]
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeVerification)
	n.SetByzantineConfig(&ByzantineConfig{RateDriven: true, Rate: 100, Seed: 1})
	if got := n.byzAttack(m, config.ModeVerification, true, 1); got != AttackWrongAnswer {
		t.Fatalf("attempt 1 at rate 100%%: attack %q, want %q", got, AttackWrongAnswer)
	}
	if got := n.byzAttack(m, config.ModeVerification, true, 2); got != "" {
		t.Fatalf("attempt 2: attack %q, want none", got)
	}
	n.SetByzantineMode(string(ByzantineWrongAnswer))
	if n.proposerByzantine(1) == nil || n.proposerByzantine(2) == nil {
		t.Fatal("a Byzantine mode must apply to every attempt")
	}
}

// A ranking COMMIT whose P_agg misstates the GS's reputation is
// WRONG_AGGREGATION; one with the right weights but a non-winner's d_s is
// INVALID_COMMIT.
func TestWrongAggregationStatus(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	honest := pAggFor(rankings, esA)
	winner, err := aggregateRankings(rankings, candidates, pAggWeights(honest))
	if err != nil {
		t.Fatal(err)
	}
	shaded := pAggFor(rankings, esA)
	shaded[0].Weight *= 3

	for name, tc := range map[string]struct {
		commit *pb.CommitRequest
		want   pb.Status
	}{
		"misstated P_agg":     {rankingCommit(nodes, m, candidates, rankings, esA, shaded, answerDigest(candidates, winner)), pb.Status_STATUS_WRONG_AGGREGATION},
		"d_s of a non-winner": {rankingCommit(nodes, m, candidates, rankings, esA, honest, answerDigest(candidates, byzPickNonWinner(candidates, winner))), pb.Status_STATUS_INVALID_COMMIT},
	} {
		r := nodes[1]
		r.hist = newHistory()
		if applied, err := r.applyCommit(tc.commit, m); applied || err == nil {
			t.Fatalf("%s: applied=%v err=%v, want refused", name, applied, err)
		}
		if got := r.InstanceEvidenceForTest(0, 1).GetStatus(); got != tc.want {
			t.Errorf("%s: status %v, want %v", name, got, tc.want)
		}
		// A lying COMMIT doesn't resolve the sequence: it stays UNRESOLVED,
		// and so unreportable, until the request commits honestly somewhere.
		if got := r.ResolutionForTest(0, 1); got != "UNRESOLVED" || r.recordComplete(instanceKey{0, 1}) {
			t.Errorf("%s: resolution %s, complete %v; want UNRESOLVED, not complete", name, got, r.recordComplete(instanceKey{0, 1}))
		}
	}
}

// The head of this node's list is designated, chain or not; the next one is
// not answered while this node's chain gives the head its t_retry, nor is any
// other proposer. A commit rotating the list to another proposer mid-visit
// makes that proposer designated at once — the divergent-lists livelock the
// broadcast-time snapshot allowed.
func TestAwaitDesignatedFollowsListHead(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[3]
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeVerification)
	r.rotatePreference(clientID, 1, 1)                               // list [1 2 3 0]
	c := &relayChain{target: 1, visit: 5, done: make(chan struct{})} // second lap, at node 1 again
	r.requests.mu.Lock()
	r.requests.relays = map[string]*relayChain{RequestKey(m): c}
	r.requests.mu.Unlock()

	if !r.awaitDesignated(context.Background(), m, 1) {
		t.Fatal("the list's head refused")
	}
	if r.awaitDesignated(context.Background(), m, 3) {
		t.Fatal("a proposer that is neither head nor next accepted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if r.awaitDesignated(ctx, m, 2) {
		t.Fatal("the next proposer accepted while the chain gives node 1 its t_retry")
	}

	// The chain moves on to node 2, but a commit rotates the list to node 0:
	// node 0 is designated now, without waiting for the chain.
	r.requests.mu.Lock()
	c.target, c.visit = 2, 6
	r.requests.mu.Unlock()
	r.rotatePreference(clientID, 0, 2)
	if !r.awaitDesignated(context.Background(), m, 0) {
		t.Fatal("the head after a commit refused while the chain was elsewhere")
	}
}

// A relay's expired t_retry moves only its own request on: that request is
// designated to the next proposer of the list, the client's other requests
// stay with the list's head, and the list itself doesn't move (only a commit
// moves it). After a commit the request goes to the first proposer it hasn't
// failed at; once every proposer has failed it, a new lap starts at the head.
func TestRelayTimeoutMovesOnlyItsRequest(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[3]
	bg := context.Background()
	short := func() context.Context {
		ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
		t.Cleanup(cancel)
		return ctx
	}
	slow := clientRequestFor(clientID, clientKey, "slow", "q1", config.ModeVerification)
	other := clientRequestFor(clientID, clientKey, "other", "q2", config.ModeVerification)
	r.rotatePreference(clientID, 0, 1) // list [0 1 2 3]
	c := &relayChain{target: 0, visit: 1, done: make(chan struct{})}
	r.requests.mu.Lock()
	r.requests.relays = map[string]*relayChain{RequestKey(slow): c}
	r.requests.mu.Unlock()
	if !r.awaitDesignated(bg, slow, 0) {
		t.Fatal("the head refused before any t_retry expired")
	}

	// t_retry for node 0 expires for slow (what runRelayChain does).
	r.requests.mu.Lock()
	c.failed = map[int32]bool{0: true}
	c.target, c.visit = c.targetLocked(r.PreferenceOrder(clientID)), 2
	r.requests.mu.Unlock()
	if c.target != 1 {
		t.Fatalf("next visit goes to node %d, want 1", c.target)
	}
	if !r.awaitDesignated(bg, slow, 1) || r.awaitDesignated(short(), slow, 0) {
		t.Fatal("the request did not move on from node 0 to node 1")
	}
	if !r.awaitDesignated(bg, other, 0) || r.awaitDesignated(short(), other, 1) {
		t.Fatal("the client's other request moved on with it")
	}
	if got := r.PreferenceOrder(clientID); got[0] != 0 {
		t.Fatalf("the client's list moved to %v on a relay timeout", got)
	}
	if r.awaitDesignated(short(), slow, 2) {
		t.Fatal("node 2, after node 1, accepted while node 1 still has its t_retry")
	}

	// A commit of a later request at node 2 moves the list there: slow, which
	// failed only at node 0, is now designated to node 2, as is other.
	r.rotatePreference(clientID, 2, 2) // list [2 3 0 1]
	if !r.awaitDesignated(bg, slow, 2) || !r.awaitDesignated(bg, other, 2) {
		t.Fatal("the head after a commit is not designated")
	}

	// Every proposer failed slow: a new lap from the head.
	r.requests.mu.Lock()
	c.failed = map[int32]bool{0: true, 1: true, 2: true, 3: true}
	if got := c.targetLocked(r.PreferenceOrder(clientID)); got != 2 || c.failed != nil {
		t.Fatalf("after a full lap the target is %d (failed %v), want the head 2 and a new lap", got, c.failed)
	}
	r.requests.mu.Unlock()
}

// Designation is decided once per attempt, at its first message: once this
// node admitted an attempt's PREPARE, that attempt's ACCEPT/selection and
// RANK are answered even if the client's list moved meanwhile, while a new
// attempt's PREPARE, or a verification ACCEPT, is checked against the list as
// it is now.
func TestDesignationDecidedAtFirstMessage(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[3]
	m := clientRequestFor(clientID, clientKey, "sel", "q", config.ModeSelection)
	key := instanceKey{0, 1}
	r.rotatePreference(clientID, 0, 1) // list [0 1 2 3]: node 0 designated
	r.hist.mu.Lock()
	r.hist.proposerLocked(0).recs[1] = &instanceRecord{attempt: 1, seen: map[string]bool{}, ev: &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, Attempt: 1}}
	r.hist.mu.Unlock()

	if err := r.gate(context.Background(), key, KindPrepare, config.ModeSelection, m, 0); err != nil {
		t.Fatalf("PREPARE of the designated proposer refused: %v", err)
	}
	r.rotatePreference(clientID, 1, 2) // a commit moves the client to node 1 mid-round
	for _, kind := range []string{KindAccept, KindRank} {
		if err := r.gate(context.Background(), key, kind, config.ModeSelection, m, 0); err != nil {
			t.Fatalf("%s of the attempt whose PREPARE passed was refused after the list moved: %v", kind, err)
		}
	}

	// The next attempt starts against the list as it is now.
	r.hist.mu.Lock()
	r.hist.proposerLocked(0).recs[1].attempt = 2
	r.hist.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.gate(ctx, key, KindAccept, config.ModeSelection, m, 0); err == nil {
		t.Fatal("an ACCEPT of an attempt whose PREPARE this node never admitted was answered for a proposer the list moved past")
	}
	vm := clientRequestFor(clientID, clientKey, "ver", "q", config.ModeVerification)
	vkey := instanceKey{0, 2}
	r.hist.mu.Lock()
	r.hist.proposerLocked(0).recs[2] = &instanceRecord{attempt: 1, seen: map[string]bool{}, ev: &pb.InstanceEvidence{ProposerId: 0, SeqNum: 2, Attempt: 1}}
	r.hist.mu.Unlock()
	if err := r.gate(ctx, vkey, KindAccept, config.ModeVerification, vm, 0); err == nil {
		t.Fatal("a verification ACCEPT, the first message of its round, skipped the designation check")
	}
}
