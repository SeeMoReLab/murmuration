package node

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// The history recognizes a re-delivered message by the digest of its signed
// payload (so out-of-order and repeated deliveries are fine), and keeps a
// different message of the same kind as equivocation evidence without acting
// on it. This replaces the old per-proposer seq window.
func TestHistoryRedeliveryConflictAndOrder(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	es := nodes[0].currentES()
	accept := func(seq int64, answer string) *pb.AcceptRequest {
		m := clientRequestFor(clientID, clientKey, "r", "q", config.ModeVerification)
		return nodes[0].signAccept(config.ModeVerification, m, seq, answer, nil, es.Epoch)
	}
	// Out of order: 5 then 3 are both fresh.
	for _, seq := range []int64{5, 3} {
		if got := r.recordAccept(accept(seq, "42"), config.ModeVerification); got != recordNew {
			t.Fatalf("fresh seq %d: got %v", seq, got)
		}
	}
	if got := r.recordAccept(accept(5, "42"), config.ModeVerification); got != recordDuplicate {
		t.Fatalf("re-delivery: got %v, want duplicate", got)
	}
	if got := r.recordAccept(accept(5, "41"), config.ModeVerification); got != recordConflict {
		t.Fatalf("different ACCEPT for the same (p, n): got %v, want conflict", got)
	}
	ev := r.InstanceEvidenceForTest(0, 5)
	if len(ev.Accepts) != 2 {
		t.Fatalf("both ACCEPTs should be stored: %d stored", len(ev.Accepts))
	}
}

// A node's status may be updated until it reports, within one rule: MISMATCH
// and PARTIAL can be replaced by anything; a refusal (WRONG_ANSWER /
// WRONG_SELECTION) only by COMMITTED; COMMITTED by nothing. An upgrade to
// COMMITTED keeps the earlier status in the detail.
func TestSetStatusRule(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	es := nodes[0].currentES()
	statusOf := func(seq int64) (pb.Status, string) {
		ev := r.InstanceEvidenceForTest(0, seq)
		return ev.Status, ev.Detail
	}
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "q", config.ModeVerification)
		r.recordAccept(nodes[0].signAccept(config.ModeVerification, m, seq, "42", nil, es.Epoch), config.ModeVerification)
	}

	// MISMATCH is not replaced by COMMITTED; MISMATCH → PARTIAL → COMMITTED,
	// then nothing replaces COMMITTED.
	k1 := instanceKey{0, 1}
	r.refuse(k1, pb.Status_STATUS_MISMATCH, "es_mismatch: own epoch 0")
	r.setStatus(k1, pb.Status_STATUS_COMMITTED, "")
	if st, _ := statusOf(1); st != pb.Status_STATUS_MISMATCH {
		t.Fatalf("MISMATCH must not be replaced by COMMITTED, got %v", st)
	}
	r.setStatus(k1, pb.Status_STATUS_PARTIAL, "no_response")
	if st, _ := statusOf(1); st != pb.Status_STATUS_PARTIAL {
		t.Fatalf("MISMATCH should be replaceable by PARTIAL, got %v", st)
	}
	r.setStatus(k1, pb.Status_STATUS_COMMITTED, "")
	if st, d := statusOf(1); st != pb.Status_STATUS_COMMITTED || !strings.Contains(d, "partial") {
		t.Fatalf("upgrade to COMMITTED should keep the earlier status in the detail, got %v (%q)", st, d)
	}
	r.setStatus(k1, pb.Status_STATUS_PARTIAL, "no_response")
	if st, _ := statusOf(1); st != pb.Status_STATUS_COMMITTED {
		t.Fatalf("COMMITTED must never be replaced, got %v", st)
	}

	// A refusal is never replaced by MISMATCH or PARTIAL — only by COMMITTED.
	k2 := instanceKey{0, 2}
	r.refuseWrongAnswer(k2, "my own answer")
	r.setStatus(k2, pb.Status_STATUS_PARTIAL, "no_response")
	r.refuse(k2, pb.Status_STATUS_MISMATCH, "already_processed")
	if st, _ := statusOf(2); st != pb.Status_STATUS_WRONG_ANSWER {
		t.Fatalf("a refusal must not be replaced by MISMATCH/PARTIAL, got %v", st)
	}
	r.setStatus(k2, pb.Status_STATUS_COMMITTED, "")
	if st, _ := statusOf(2); st != pb.Status_STATUS_COMMITTED {
		t.Fatalf("a refusal should upgrade to COMMITTED, got %v", st)
	}

	// INVALID_COMMIT replaces MISMATCH, and nothing replaces it.
	m3 := clientRequestFor(clientID, clientKey, "r3", "q", config.ModeVerification)
	r.recordAccept(nodes[0].signAccept(config.ModeVerification, m3, 3, "42", nil, es.Epoch), config.ModeVerification)
	k3 := instanceKey{0, 3}
	r.refuse(k3, pb.Status_STATUS_MISMATCH, "not_designated")
	r.setStatus(k3, pb.Status_STATUS_INVALID_COMMIT, "")
	for _, st := range []pb.Status{pb.Status_STATUS_PARTIAL, pb.Status_STATUS_MISMATCH, pb.Status_STATUS_COMMITTED} {
		r.setStatus(k3, st, "")
	}
	if st, _ := statusOf(3); st != pb.Status_STATUS_INVALID_COMMIT {
		t.Fatalf("INVALID_COMMIT must never be replaced, got %v", st)
	}
}

// Past the deadline an instance with no COMMIT gets PARTIAL: "no_response"
// if this node never responded, "no_commit" if it did — and then settle asks
// its peers for the COMMIT once (the round may have committed without it).
// A late COMMIT still upgrades PARTIAL.
func TestStatusLazyDeadline(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	es := nodes[0].currentES()
	for seq, responded := range map[int64]bool{1: false, 2: true} {
		m := clientRequestFor(clientID, clientKey, "r", "q", config.ModeSelection)
		r.recordPrepare(nodes[0].signPrepare(config.ModeSelection, m, seq, es.Epoch), config.ModeSelection)
		if responded {
			r.markResponded(instanceKey{0, seq})
		}
		if s := r.status(instanceKey{0, seq}); s != statusInProgress {
			t.Fatalf("seq %d before the deadline: %v", seq, s)
		}
	}
	r.ExpireInstancesForTest()
	if s := r.status(instanceKey{0, 1}); s != statusPartial {
		t.Fatalf("no response, past deadline: %v, want PARTIAL", s)
	}
	if ev := r.InstanceEvidenceForTest(0, 1); ev.Detail != "no_response" {
		t.Fatalf("want detail no_response, got %q", ev.Detail)
	}
	if s := r.status(instanceKey{0, 2}); s != statusPartial || !r.awaitingFetch(instanceKey{0, 2}) {
		t.Fatalf("responded, past deadline: %v, want PARTIAL awaiting a fetch", s)
	}
	if ev := r.InstanceEvidenceForTest(0, 2); ev.Detail != "no_commit" {
		t.Fatalf("want detail no_commit, got %q", ev.Detail)
	}
	if s := r.settle(context.Background(), instanceKey{0, 2}); s != statusPartial { // no peers: nobody supplies a COMMIT
		t.Fatalf("after a fruitless fetch: %v, want PARTIAL", s)
	}
	if r.awaitingFetch(instanceKey{0, 2}) {
		t.Fatal("settle fetches a timed-out instance once")
	}
	r.setStatus(instanceKey{0, 1}, pb.Status_STATUS_COMMITTED, "")
	if s := r.status(instanceKey{0, 1}); s != statusCommitted {
		t.Fatalf("late COMMIT should upgrade PARTIAL, got %v", s)
	}
}

// One hole blocks the whole checkpoint interval: with I=10, complete data for
// 11–20 except 15 leaves interval 2 unreportable; filling 15 completes it.
func TestIntervalCompleteNeedsEveryN(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	es := nodes[0].currentES()
	add := func(seq int64) {
		m := clientRequestFor(clientID, clientKey, "r", "q", config.ModeSelection)
		r.recordPrepare(nodes[0].signPrepare(config.ModeSelection, m, seq, es.Epoch), config.ModeSelection)
		r.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		r.recordClientTimestamp(m.ClientId, m.Timestamp) // the request committed elsewhere: RESOLVED
	}
	for seq := int64(11); seq <= 20; seq++ {
		if seq != 15 {
			add(seq)
		}
	}
	if r.intervalComplete(0, 2) {
		t.Fatal("interval 11–20 with 15 missing must not be complete")
	}
	if got := r.MissingForTest(0); len(got) != 11 || got[len(got)-1] != 15 { // 1–10 and 15
		t.Fatalf("missing = %v, want 1…10 and 15", got)
	}
	add(15)
	if !r.intervalComplete(0, 2) {
		t.Fatal("interval 11–20 should be complete once 15 is filled")
	}
	if r.intervalComplete(0, 3) {
		t.Fatal("interval 21–30 has no data and must not be complete")
	}
}

// ALREADY_PROCESSED is exact per (c, τc): a client's request 4 is still
// served after its request 5 committed out of order.
func TestRequestAppliedIsExact(t *testing.T) {
	nodes, clientID, _ := proofCluster(t)
	r := nodes[1]
	r.recordClientTimestamp(clientID, 5)
	for ts, want := range map[int64]bool{5: true, 4: false, 6: false, 0: false} {
		if got := r.requestApplied(&pb.ClientRequest{ClientId: clientID, Timestamp: ts}); got != want {
			t.Errorf("τc=%d applied=%v, want %v", ts, got, want)
		}
	}
}

// gateAccept calls validator r's Accept on a with a short deadline (an
// ES-mismatched node stays silent until its context ends).
func gateAccept(r *Node, a *pb.AcceptRequest) error {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := r.Accept(ctx, a)
	return err
}

// The first-phase gates each end in MISMATCH with a detail saying why, and
// none of them is a penalty: the protocol the proposer runs ≠ the one the
// client signed ("wrong_protocol"), a request already applied here
// ("already_processed"), an epoch state that is neither the current nor the
// just-superseded one ("es_mismatch", noting this node's own epoch).
func TestAcceptGates(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	es := nodes[0].currentES()
	reasonOf := func(seq int64) string {
		ev := r.InstanceEvidenceForTest(0, seq)
		if ev.Status != pb.Status_STATUS_MISMATCH {
			t.Fatalf("seq %d: want MISMATCH, got %v", seq, ev.Status)
		}
		return ev.Detail
	}

	// WRONG_PROTOCOL: an ACCEPT/verification for a request the client signed as selection.
	m := clientRequestFor(clientID, clientKey, "r1", "q", config.ModeSelection)
	if err := gateAccept(r, nodes[0].signAccept(config.ModeVerification, m, 1, "42", nil, es.Epoch)); err == nil {
		t.Fatal("protocol switch was accepted")
	}
	if got := reasonOf(1); got != "wrong_protocol" {
		t.Fatalf("detail %q, want wrong_protocol", got)
	}

	// ALREADY_PROCESSED.
	m2 := clientRequestFor(clientID, clientKey, "r2", "q", config.ModeVerification)
	m2.Timestamp = 7
	m2.Signature = crypto.Sign(clientKey, BuildClientRequestPayload(m2))
	r.recordClientTimestamp(clientID, 7)
	if err := gateAccept(r, nodes[0].signAccept(config.ModeVerification, m2, 2, "42", nil, es.Epoch)); err == nil {
		t.Fatal("already-processed request was accepted")
	}
	if got := reasonOf(2); got != "already_processed" {
		t.Fatalf("detail %q, want already_processed", got)
	}

	// es_mismatch, with this node's own epoch noted.
	m3 := clientRequestFor(clientID, clientKey, "r3", "q", config.ModeVerification)
	if err := gateAccept(r, nodes[0].signAccept(config.ModeVerification, m3, 3, "42", nil, esB.Epoch)); err == nil {
		t.Fatal("ES-mismatched ACCEPT was accepted")
	}
	if got, want := reasonOf(3), fmt.Sprintf("es_mismatch: own epoch %d", r.currentES().Epoch); got != want {
		t.Fatalf("detail %q, want %q", got, want)
	}

	// Unsigned proposer messages are refused and never stored.
	m4 := clientRequestFor(clientID, clientKey, "r4", "q", config.ModeVerification)
	unsigned := nodes[0].signAccept(config.ModeVerification, m4, 4, "42", nil, es.Epoch)
	unsigned.ProposerSig = nil
	if err := gateAccept(r, unsigned); err == nil || !strings.Contains(err.Error(), "unsigned") {
		t.Fatalf("unsigned ACCEPT: %v", err)
	}
	if r.InstanceEvidenceForTest(0, 4) != nil {
		t.Fatal("an unsigned ACCEPT must not be stored")
	}
}

// A selection candidate set out of node_id order is malformed (paper §4.2's
// canonical order): refused as PARTIAL ("unjudged"), not as a verdict.
func TestSelectionUnsortedCandidatesUnjudged(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "r", "q", config.ModeSelection)
	ref := roundRef{config.ModeSelection, 0, 1, dmOf(m), es.Epoch, 1}
	cands := []*pb.Prepared{nodes[2].ownCandidate(ref, "b"), nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "c")}
	nodes[3].recordPrepare(nodes[0].signPrepare(config.ModeSelection, m, 1, es.Epoch), config.ModeSelection) // m comes with the PREPARE
	if err := gateAccept(nodes[3], nodes[0].signAccept(config.ModeSelection, m, 1, "a", cands, es.Epoch)); err == nil {
		t.Fatal("unsorted candidate set was accepted")
	}
	if ev := nodes[3].InstanceEvidenceForTest(0, 1); ev.Status != pb.Status_STATUS_PARTIAL || ev.Detail != "unjudged" {
		t.Fatalf("want PARTIAL (unjudged), got %v (%q)", ev.Status, ev.Detail)
	}
}

// d_m binds the client request: swapping it for another genuinely
// client-signed request with the same prompt but a different τc is refused —
// on PREPARE and verification ACCEPT, which carry m, and on COMMIT, which is
// validated against the m it is given — on d_m. An ACCEPT/selection carries
// no m at all, and re-pointing a RANK's d_m (it carries none either) at the
// swapped request breaks the proposer's signature. A record keeps only the m
// its own d_m names.
func TestClientRequestBoundByDigest(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "r", "q", config.ModeSelection)
	other := proto.Clone(m).(*pb.ClientRequest)
	other.Timestamp = 99
	other.Signature = crypto.Sign(clientKey, BuildClientRequestPayload(other))

	prep := nodes[0].signPrepare(config.ModeSelection, m, 1, es.Epoch)
	prep.ClientRequest = other
	if _, err := nodes[1].verifyProposerPrepare(prep); err == nil || !strings.Contains(err.Error(), "d_m") {
		t.Fatalf("PREPARE with a swapped m: %v", err)
	}
	vm := clientRequestFor(clientID, clientKey, "rv", "q", config.ModeVerification)
	vacc := nodes[0].signAccept(config.ModeVerification, vm, 2, "a", nil, es.Epoch)
	vother := proto.Clone(vm).(*pb.ClientRequest)
	vother.Timestamp = 98
	vother.Signature = crypto.Sign(clientKey, BuildClientRequestPayload(vother))
	vacc.ClientRequest = vother
	if _, err := nodes[1].verifyProposerAccept(vacc); err == nil || !strings.Contains(err.Error(), "d_m") {
		t.Fatalf("ACCEPT/verification with a swapped m: %v", err)
	}

	ref := roundRef{config.ModeSelection, 0, 1, dmOf(m), es.Epoch, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a"), nodes[1].ownCandidate(ref, "b")}
	acc := nodes[0].signAccept(config.ModeSelection, m, 1, "a", cands, es.Epoch)
	if acc.ClientRequest != nil {
		t.Fatal("ACCEPT/selection carries m; the paper's ⟨⟨ACCEPT, …, D(C)⟩σp, s*(t), C⟩ has none")
	}
	acc.ClientRequest = m
	if _, err := nodes[1].verifyProposerAccept(acc); err == nil || !strings.Contains(err.Error(), "client request") {
		t.Fatalf("ACCEPT/selection carrying m should be refused: %v", err)
	}

	rank := &pb.RankRequest{MsgType: MsgType(KindRank, config.ModeRanking), ProposerId: 0,
		SeqNum: 1, RequestDigest: dmOf(m), Candidates: cands, Es: es}
	rank.ProposerSig = crypto.Sign(nodes[0].privKey, rankSignedPayload(rank))
	if err := nodes[1].verifyProposerRank(rank); err != nil {
		t.Fatalf("genuine RANK refused: %v", err)
	}
	rank.RequestDigest = dmOf(other)
	if err := nodes[1].verifyProposerRank(rank); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("RANK with d_m re-pointed at a swapped m: %v", err)
	}

	c := &pb.CommitRequest{MsgType: MsgType(KindCommit, config.ModeSelection), ProposerId: 0, SeqNum: 1,
		RequestDigest: dmOf(m), SolutionHash: crypto.HashFields([]byte("a")), Epoch: es.Epoch}
	c.ProposerSig = SignCommitForTest(nodes[0].privKey, c)
	if _, err := nodes[1].validateCommit(c, other); err == nil || !strings.Contains(err.Error(), "d_m") {
		t.Fatalf("COMMIT validated against a swapped m: %v", err)
	}
	if _, err := nodes[1].validateCommit(c, nil); err == nil {
		t.Fatal("COMMIT validated with no client request at all")
	}

	// A record keeps only the m its d_m names: node 2 holds the PREPARE (and
	// so m); a fetched record offering the swapped request changes nothing.
	r := nodes[2]
	r.recordPrepare(nodes[0].signPrepare(config.ModeSelection, m, 1, es.Epoch), config.ModeSelection)
	key := instanceKey{0, 1}
	if got := r.requestFor(key, dmOf(m), other); got == nil || !bytes.Equal(dmOf(got), dmOf(m)) {
		t.Fatalf("requestFor should return the record's own m, got %v", got)
	}
	r.requestFor(key, dmOf(other), other)
	if ev := r.InstanceEvidenceForTest(0, 1); !bytes.Equal(dmOf(ev.ClientRequest), dmOf(m)) {
		t.Fatal("a swapped request replaced the record's own m")
	}
}

// A replica missing one of a proposer's messages asks the proposer for that
// kind and attempt (GetProposerMessage): it gets only what it asked for, with
// the client request it needs to verify it, and records it as evidence. Only
// the proposer answers, and only for a kind the history stores.
func TestFetchProposerMessage(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	m := clientRequestFor(clientID, clientKey, "fetch-msg", "summarize the plot", config.ModeSelection)
	prep, acc := selectionAccept(nodes, m, 1, es)
	nodes[0].recordPrepare(prep, config.ModeSelection)
	nodes[0].recordAccept(acc, config.ModeSelection)
	key := instanceKey{0, 1}
	ctx := context.Background()

	// The ACCEPT alone, with m.
	if ok, err := nodes[2].fetchProposerMessage(ctx, key, KindAccept, 0); !ok || err != nil {
		t.Fatalf("fetch of the ACCEPT: got %v, %v", ok, err)
	}
	ev := nodes[2].InstanceEvidenceForTest(0, 1)
	if len(ev.Accepts) != 1 || len(ev.Prepares) != 0 || !proto.Equal(ev.ClientRequest, m) {
		t.Fatalf("want the ACCEPT and m only, got %d ACCEPTs, %d PREPAREs, m %v", len(ev.Accepts), len(ev.Prepares), ev.ClientRequest != nil)
	}

	// The PREPARE of attempt 1; there is no attempt 2.
	if ok, _ := nodes[2].fetchProposerMessage(ctx, key, KindPrepare, 2); ok {
		t.Fatal("fetched a PREPARE of an attempt the proposer never ran")
	}
	if ok, err := nodes[2].fetchProposerMessage(ctx, key, KindPrepare, 1); !ok || err != nil {
		t.Fatalf("fetch of the PREPARE: got %v, %v", ok, err)
	}

	// Nothing of a kind the proposer never sent.
	for _, kind := range []string{KindRank, KindCommit} {
		if ok, err := nodes[3].fetchProposerMessage(ctx, key, kind, 0); ok || err == nil {
			t.Fatalf("fetch of a %s the proposer never sent: got %v, %v", kind, ok, err)
		}
	}

	// Only the proposer answers, and only for a stored kind.
	if _, err := nodes[1].GetProposerMessage(ctx, &pb.ProposerMessageRequest{ProposerId: 0, SeqNum: 1, Kind: KindAccept}); err == nil {
		t.Fatal("a non-proposer answered for proposer 0")
	}
	if _, err := nodes[0].GetProposerMessage(ctx, &pb.ProposerMessageRequest{ProposerId: 0, SeqNum: 1, Kind: KindAccepted}); err == nil {
		t.Fatal("the proposer answered for a kind it does not sign")
	}
}

// A replica missing some of a proposer's sequences polls the proposer for
// them (GetInstance per sequence): each poll absorbs whatever verifies, and
// it asks again for the sequences still UNRESOLVED until they resolve or ctx
// ends.
func TestPollSequences(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	connectLoopbackNet(nodes, nil)
	es := nodes[0].currentES()
	p := nodes[0]
	var accepts []*pb.AcceptRequest // proposer 0's ACCEPT of seq 1, 2
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, "", "what is the capital of France", config.ModeVerification)
		m.Timestamp = seq // τc 1, 2
		m.Signature = crypto.Sign(clientKey, BuildClientRequestPayload(m))
		a := p.signAcceptAt(config.ModeVerification, m, seq, 1, "Paris", nil, es.Epoch, nil)
		p.recordAccept(a, config.ModeVerification)
		accepts = append(accepts, a)
	}
	commit := func(i int) { // proposer 0 commits accepts[i]
		c := verificationCommit(nodes, accepts[i])
		p.recordCommit(c, config.ModeVerification, p.clientRequestFor(instanceKey{0, accepts[i].SeqNum}, accepts[i].RequestDigest))
		p.markCommitted(c)
	}
	commit(0)

	// Seq 1 resolves at once; seq 2 has no COMMIT yet, so it stays pending.
	r := nodes[2]
	ctx, cancel := context.WithTimeout(context.Background(), 3*sequencePollEvery/2)
	left := r.pollSequences(ctx, 0, []int64{2, 1, 2})
	cancel()
	if fmt.Sprint(left) != "[2]" {
		t.Fatalf("unresolved after polling: %v, want [2]", left)
	}
	if got := r.InstanceStatusForTest(0, 1); got != "COMMITTED" {
		t.Fatalf("seq 1 after polling: %s, want COMMITTED", got)
	}
	if ev := r.InstanceEvidenceForTest(0, 2); ev == nil || len(ev.Accepts) != 1 || len(ev.Commits) != 0 {
		t.Fatalf("seq 2 after polling: want its ACCEPT and no COMMIT, got %v", ev)
	}

	// A later poll picks up seq 2's COMMIT once the proposer has it.
	done := make(chan []int64)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { done <- r.pollSequences(ctx, 0, []int64{2}) }()
	time.Sleep(sequencePollEvery + sequencePollEvery/2)
	commit(1)
	if left := <-done; left != nil {
		t.Fatalf("unresolved after the proposer committed: %v, want none", left)
	}
	if got := r.InstanceStatusForTest(0, 2); got != "COMMITTED" {
		t.Fatalf("seq 2 after polling: %s, want COMMITTED", got)
	}
}
