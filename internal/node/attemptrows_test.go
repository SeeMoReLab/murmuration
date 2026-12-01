package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// attemptCluster is ckptCluster (interval 2) with attempt reports.
func attemptCluster(t *testing.T) ([]*Node, string, ed25519.PrivateKey) {
	t.Helper()
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.CheckpointReport = config.ReportAttempt // the nodes share one config
	return nodes, clientID, clientKey
}

// wrongSelectionInterval has proposer 0 pick C's worst candidate for seqs 1
// and 2, refused by nodes 1 and 2 (WRONG_SELECTION); node 3 holds the ACCEPT,
// PARTIAL.
func wrongSelectionInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) {
	t.Helper()
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m, prep, a := selectionRound(t, nodes, clientID, clientKey, seq, es.Epoch)
		for _, nd := range nodes[1:] {
			holding(t, nd, seq, prep)
		}
		refuseAs(t, nodes[1], a, pb.Status_STATUS_WRONG_SELECTION)
		refuseAs(t, nodes[2], a, pb.Status_STATUS_WRONG_SELECTION)
		holding(t, nodes[3], seq, a)
		nodes[3].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		for _, nd := range nodes {
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
	}
	expireAll(nodes)
}

// selectionRound signs proposer 0's PREPARE and an ACCEPT/selection of C's
// worst candidate for seq.
func selectionRound(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey, seq int64, e uint64) (*pb.ClientRequest, *pb.PrepareRequest, *pb.AcceptRequest) {
	t.Helper()
	m := clientRequestFor(clientID, clientKey, fmt.Sprintf("sel%d", seq), "summarize the plot", config.ModeSelection)
	ref := roundRef{config.ModeSelection, 0, seq, dmOf(m), e, 1}
	cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a short one"), nodes[1].ownCandidate(ref, "a much longer and more complete answer"),
		nodes[2].ownCandidate(ref, "mid length answer")}
	answers := []string{cands[0].Answer, cands[1].Answer, cands[2].Answer}
	order := nodes[0].validator.Rank(m.Prompt, answers)
	prep := nodes[0].signPrepare(config.ModeSelection, m, seq, e)
	a := nodes[0].signAccept(config.ModeSelection, m, seq, answers[order[len(order)-1]], cands, e)
	return m, prep, a
}

// gapInterval is wrongSelectionInterval with node 3 holding only the PREPARE
// (it never got the ACCEPT): its h of attempt 1 differs from nodes 1 and 2's —
// an honest gap. holders are the nodes that hold the PREPARE and ACCEPT.
func gapInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) {
	t.Helper()
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m, prep, a := selectionRound(t, nodes, clientID, clientKey, seq, es.Epoch)
		for _, nd := range nodes[1:] {
			holding(t, nd, seq, prep)
		}
		refuseAs(t, nodes[1], a, pb.Status_STATUS_WRONG_SELECTION)
		refuseAs(t, nodes[2], a, pb.Status_STATUS_WRONG_SELECTION)
		nodes[3].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		for _, nd := range nodes {
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
	}
	expireAll(nodes)
}

// Undisputed instances are decided from the rows alone and give exactly the
// GS_e and penalties pessimistic reports give: committed instances, f+1 WRONG_ANSWER
// and f+1 WRONG_SELECTION (SQ penalties counted from the rows), a retry after
// a wrong answer that one reporter missed, and a reporter that missed a whole
// attempt — absent, never compared, nothing fetched.
func TestAttemptRowsMatchPessimisticReports(t *testing.T) {
	for _, tc := range []struct {
		name      string
		build     func(*testing.T, []*Node, string, ed25519.PrivateKey)
		reporters []int
		penalties int
	}{
		{"committed", func(t *testing.T, nodes []*Node, c string, k ed25519.PrivateKey) { committedInterval(t, nodes, c, k) }, []int{0, 1, 2}, 0},
		{"wrong answer refused by f+1", wrongAnswerInterval, []int{1, 2, 3}, 2},
		{"wrong selection refused by f+1", wrongSelectionInterval, []int{1, 2, 3}, 2},
		{"retry after a wrong answer", retriedInterval, []int{1, 2, 3}, 2},
		{"a reporter missed an attempt", missedAttemptInterval, []int{1, 2, 3}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, clientID, clientKey := attemptCluster(t)
			tc.build(t, nodes, clientID, clientKey)
			expireAll(nodes)
			got, disputes := sameAsPessimisticIn(t, nodes, nodes[1], config.ReportAttempt, tc.reporters...)
			if disputes != 0 {
				t.Errorf("%d disputed instances, want none", disputes)
			}
			if len(got.penalties) != tc.penalties {
				t.Errorf("penalties %v, want %d", got.penalties, tc.penalties)
			}
		})
	}
}

// Rows that hold different messages of one attempt (node 3 never got the
// ACCEPT) dispute the instance. The leader backs each h — its own record if
// it holds that set, else asking the reporters — carries every set inline,
// and evaluateInstance gives what pessimistic reports give: here the f+1
// WRONG_SELECTION penalty, and no penalty for the gap itself. Whether the
// leader holds a set itself (node 1) or nothing at all (node 0), the result
// is the same.
func TestAttemptHonestGapIsFetched(t *testing.T) {
	for _, leader := range []int{0, 1} {
		t.Run(fmt.Sprintf("leader %d", leader), func(t *testing.T) {
			nodes, clientID, clientKey := attemptCluster(t)
			connectLoopback(nodes)
			gapInterval(t, nodes, clientID, clientKey)
			got, disputes := sameAsPessimisticIn(t, nodes, nodes[leader], config.ReportAttempt, 1, 2, 3)
			if disputes != 2 {
				t.Errorf("%d disputed instances, want 2 (h differs in attempt 1)", disputes)
			}
			if len(got.penalties) != 2 || got.penalties[0].Family != "selection" {
				t.Errorf("penalties %v, want an SQ(selection) penalty per instance", got.penalties)
			}
		})
	}
}

// A node that lacks a set a peer's report names pulls it as soon as the
// report arrives (backfillFromReport) — before building its own report — so
// its own row then gives the same h and nothing is disputed.
func TestAttemptBackfillBeforeOwnReport(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	gapInterval(t, nodes, clientID, clientKey)
	r1 := nodes[1].buildReport(0, 2)
	if err := nodes[3].acceptReport(r1); err != nil {
		t.Fatalf("node 3 refused node 1's report: %v", err)
	}
	waitFor(t, 5*time.Second, "node 3 backfills the ACCEPTs it never got", func() bool {
		return nodes[3].holds(instanceKey{0, 1}, KindAccept, 1) && nodes[3].holds(instanceKey{0, 2}, KindAccept, 1)
	})
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	if d := nodes[1].rowDisputes(op); len(d) != 0 {
		t.Fatalf("after backfill, want no dispute, got %d (%s)", len(d), d[0].verdict.reason)
	}
}

// A reporter serves the h it reported from the copy it reported, even after
// its record grew (a message arrived later).
func TestAttemptReportedCopyServed(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	gapInterval(t, nodes, clientID, clientKey)
	r3 := nodes[3].buildReport(0, 2)
	reported := r3.Rows[0].Attempts[0].Digest
	key := instanceKey{0, 1}
	accept := nodes[1].InstanceEvidenceForTest(0, 1).Accepts[0]
	holding(t, nodes[3], 1, accept) // its record grows after it reported
	set := nodes[3].attemptSetFor(key, 1, reported)
	if len(set) != 1 {
		t.Fatalf("the reported h: want its one-message set (the PREPARE), got %d messages", len(set))
	}
	if cur := attemptDigest(attemptMessages(nodes[3].InstanceEvidenceForTest(0, 1), 1), msgDigest); bytes.Equal(cur, reported) {
		t.Fatal("the record grew: its current h must differ from the reported one")
	}
}

// Equivocation is seen in the rows — different h in one attempt, or COMMITs
// in two attempts — disputed, and penalized as pessimistic reports penalize it.
func TestAttemptEquivocationIsDisputed(t *testing.T) {
	t.Run("two ACCEPTs in one attempt", func(t *testing.T) {
		nodes, clientID, clientKey := attemptCluster(t)
		connectLoopback(nodes)
		es := nodes[0].currentES()
		for seq := int64(1); seq <= 2; seq++ {
			m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
			a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
			a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
			for _, nd := range nodes[1:] {
				a := a1
				if nd.id == 2 {
					a = a2
				}
				holding(t, nd, seq, a)
				nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
				nd.recordClientTimestamp(m.ClientId, m.Timestamp)
			}
		}
		expireAll(nodes)
		got, disputes := sameAsPessimisticIn(t, nodes, nodes[0], config.ReportAttempt, 1, 2, 3)
		if disputes != 2 || len(got.penalties) != 2 || got.penalties[0].Track != trackPR {
			t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, penalties %v", disputes, got.penalties)
		}
	})
	t.Run("COMMITs in two attempts", func(t *testing.T) {
		nodes, clientID, clientKey := attemptCluster(t)
		connectLoopback(nodes)
		es := nodes[0].currentES()
		for seq := int64(1); seq <= 2; seq++ {
			m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
			a1 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "Paris", nil, es.Epoch, nil)
			a2 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 2, "Paris, France", nil, es.Epoch, nil)
			c1, c2 := verificationCommit(nodes, a1), verificationCommit(nodes, a2)
			for _, nd := range nodes[1:] {
				a, c := a1, c1
				if nd.id == 3 {
					a, c = a2, c2
				}
				holding(t, nd, seq, a)
				if ok, err := nd.applyCommit(c, m); !ok {
					t.Fatalf("node %d: %v", nd.id, err)
				}
			}
		}
		expireAll(nodes)
		got, disputes := sameAsPessimisticIn(t, nodes, nodes[1], config.ReportAttempt, 1, 2, 3)
		if disputes != 2 || len(got.penalties) != 2 || got.penalties[0].Track != trackPR {
			t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, penalties %v", disputes, got.penalties)
		}
	})
}

// Binding fields (common §3.2): attempts binding different requests are
// penalized like pessimistic reports when a reporter holds both (self_conflict, its
// messages attached), and when different reporters hold the two attempts and
// none holds both (the rows' d_m differ).
func TestAttemptBindingFields(t *testing.T) {
	build := func(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey, split bool) {
		es := nodes[0].currentES()
		for seq := int64(1); seq <= 2; seq++ {
			m1 := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
			m2 := clientRequestFor(clientID, clientKey, fmt.Sprintf("other%d", seq), "what is the capital of Spain", config.ModeVerification)
			a1 := nodes[0].signAcceptAt(config.ModeVerification, m1, seq, 1, "byz-1", nil, es.Epoch, nil)
			a2 := nodes[0].signAcceptAt(config.ModeVerification, m2, seq, 2, "byz-2", nil, es.Epoch, nil)
			for _, nd := range nodes[1:] {
				if !split || nd.id != 3 {
					holding(t, nd, seq, a1)
					nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
				}
				if !split || nd.id == 3 {
					holding(t, nd, seq, a2)
					nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
				}
				nd.recordClientTimestamp(m1.ClientId, m1.Timestamp)
				nd.recordClientTimestamp(m2.ClientId, m2.Timestamp)
			}
		}
		expireAll(nodes)
	}
	t.Run("one reporter holds both attempts", func(t *testing.T) {
		nodes, clientID, clientKey := attemptCluster(t)
		connectLoopback(nodes)
		build(t, nodes, clientID, clientKey, false)
		got, disputes := sameAsPessimisticIn(t, nodes, nodes[1], config.ReportAttempt, 1, 2, 3)
		if disputes != 2 || len(got.penalties) != 2 || got.penalties[0].Track != trackPR {
			t.Fatalf("want a self_conflict dispute and a PR penalty per instance, got %d disputes, %v", disputes, got.penalties)
		}
	})
	t.Run("different reporters hold the two attempts", func(t *testing.T) {
		nodes, clientID, clientKey := attemptCluster(t)
		connectLoopback(nodes)
		build(t, nodes, clientID, clientKey, true)
		got, disputes := sameAsPessimisticIn(t, nodes, nodes[1], config.ReportAttempt, 1, 2, 3)
		if disputes != 2 || len(got.penalties) != 2 || got.penalties[0].Track != trackPR {
			t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, %v", disputes, got.penalties)
		}
	})
}

// A ranking COMMIT caught lying (INVALID_COMMIT) disputes the instance; its
// set carries the COMMIT, and evaluateInstance gives the PR penalty.
func TestAttemptLyingRankingCommitDisputed(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	pAgg := pAggFor(rankings, esA)
	winner, _ := aggregateRankings(rankings, candidates, pAggWeights(pAgg))
	lie := rankingCommit(nodes, m, candidates, rankings, esA, pAgg, answerDigest(candidates, byzPickNonWinner(candidates, winner)))
	h := attemptDigest([]any{lie}, msgDigest)
	row := &pb.ReportRow{SeqNum: 1, Attempts: []*pb.RowAttempt{{Attempt: 1, Status: pb.Status_STATUS_INVALID_COMMIT, Digest: h}}}
	rows := []reporterRow{{1, row}, {2, row}, {3, row}}
	nodes[1].cfg.Consensus.CheckpointReport = config.ReportAttempt
	v := nodes[1].judge(0, 1, rows)
	if !v.disputed || len(v.sets) != 1 {
		t.Fatalf("INVALID_COMMIT rows: want disputed naming one set, got %+v", v)
	}
	ref := &pb.DisputedRef{SeqNum: 1, Digests: [][]byte{msgDigest(lie)}, Sets: []*pb.AttemptSet{{Attempt: 1, Commits: [][]byte{msgDigest(lie)}}}}
	o, unbacked := nodes[1].evaluateAttemptDisputed(0, 1, rows, ref, &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Commits: []*pb.CommitRequest{lie}}, nil)
	if unbacked != 0 || o.committed || o.prPenalty[0] != repPenaltyViolation {
		t.Fatalf("want ABORTED with one PR penalty, got committed=%v penalties %v unbacked %d", o.committed, o.offenses, unbacked)
	}
}

// A Byzantine reporter naming an h nobody can back disputes the instances,
// but its rows are left out (unbacked) and the epoch is what the honest rows
// give; one that sends wrong scores is outvoted by f+1 matching score sets.
func TestAttemptByzantineReporterRows(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	committedInterval(t, nodes, clientID, clientKey)
	honest := optimisticOp(t, nodes, nodes[1], 2, 0, 1, 2)
	genesis := genesisEpochState([]int32{0, 1, 2, 3})
	want, err := nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), honest)
	if err != nil {
		t.Fatal(err)
	}

	fake := cloneOp(honest)
	for _, row := range fake.cq[2].Rows {
		row.Attempts[0].Digest = bytes.Repeat([]byte{0xab}, 32) // a set nobody holds
	}
	resign(nodes, fake.cq[2])
	if err := nodes[1].verifyReport(fake.cq[2]); err != nil {
		t.Fatalf("the Byzantine reporter's own signed report: %v", err)
	}
	disputes := nodes[1].rowDisputes(fake)
	if len(disputes) != 2 {
		t.Fatalf("fake h: want both instances disputed, got %d", len(disputes))
	}
	refs, evidence, _ := nodes[1].gatherDisputed(fake, disputes, 0)
	fake.disputed, fake.evidence = refs, map[int64]*pb.InstanceEvidence{}
	for _, ev := range evidence {
		fake.evidence[ev.SeqNum] = ev
	}
	got, err := nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), fake)
	if err != nil {
		t.Fatal(err)
	}
	if !sameES(got.es.wire(), want.es.wire()) || len(got.penalties) != 0 {
		t.Errorf("fake h: GS_e or penalties differ from the honest rows'")
	}

	lying := cloneOp(honest)
	for _, row := range lying.cq[2].Rows {
		row.Scores.Participation[2] = 2 // credits itself one phase more
	}
	resign(nodes, lying.cq[2])
	if d := nodes[1].rowDisputes(lying); len(d) != 0 {
		t.Fatalf("lying scores: want nothing disputed, got %d", len(d))
	}
	if got, err = nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), lying); err != nil {
		t.Fatal(err)
	}
	if !sameES(got.es.wire(), want.es.wire()) {
		t.Errorf("lying scores: GS_e differs from the honest rows'")
	}
}

// d_e covers the record's sets by digest: the record has the same d_e with
// its messages inline or by reference, and a different d_e without its sets.
// A record whose sets name an h no row names, or that lacks a disputed
// instance, is refused before anything is fetched.
func TestAttemptRecordDisputedEvidence(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	gapInterval(t, nodes, clientID, clientKey)
	op := optimisticOp(t, nodes, nodes[1], 2, 1, 2, 3)
	if len(op.disputed) != 2 || len(op.disputed[0].Sets) != 2 {
		t.Fatalf("want both instances disputed with two attempt-1 sets each, got %v", op.disputed)
	}
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1, ProposerId: 0, Cp: 2,
		Cq: reportRefs(op.cq), Disputed: op.disputed, Evidence: []*pb.InstanceEvidence{op.evidence[1], op.evidence[2]}}
	hdr, _, err := splitRecord(er)
	if err != nil {
		t.Fatal(err)
	}
	if len(hdr.Evidence) != 0 || !bytes.Equal(recordDigest(er), recordDigest(hdr)) {
		t.Fatal("the record by reference must carry no messages and have the inline record's d_e")
	}
	noSets := proto.Clone(hdr).(*pb.EpochRecord)
	for _, ref := range noSets.Disputed {
		ref.Sets = nil
	}
	if bytes.Equal(recordDigest(noSets), recordDigest(hdr)) {
		t.Fatal("d_e must cover the sets")
	}
	if err := nodes[3].checkDisputedShape(recordOp(hdr, op.cq)); err != nil {
		t.Fatalf("the leader's record: %v", err)
	}
	foreign := proto.Clone(hdr).(*pb.EpochRecord)
	foreign.Disputed[0].Sets[0].Prepares = nil // an h no row names
	if err := nodes[3].checkDisputedShape(recordOp(foreign, op.cq)); err == nil || !strings.Contains(err.Error(), "no row names") {
		t.Errorf("a set whose h no row names must be refused, got %v", err)
	}
	missing := proto.Clone(hdr).(*pb.EpochRecord)
	missing.Disputed = missing.Disputed[:1]
	if err := nodes[3].checkDisputedShape(recordOp(missing, op.cq)); err == nil {
		t.Error("a record lacking a disputed instance must be refused")
	}
	ev, miss, err := nodes[3].resolveDisputed(hdr, er.Evidence)
	if err != nil || len(miss) != 0 || len(ev[1].Accepts) != 1 || len(ev[1].Prepares) != 1 {
		t.Fatalf("inline evidence: want the PREPARE and ACCEPT filled in, got %v, missing %v, err %v", ev[1], miss, err)
	}
}

// The whole path with attempt reports over the loopback network: reports are
// multicast (and backfilled), the leader proposes the equivocating proposer's
// interval with its sets inline, every node certifies the same ES_1 with the
// PR penalties, and a node catching up gets the sets inline from
// GetEpochRecord.
func TestAttemptEpochAgreementWithDispute(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
		a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
		for _, nd := range nodes[1:] {
			a := a1
			if nd.id == 2 {
				a = a2
			}
			holding(t, nd, seq, a)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		}
		for _, nd := range nodes {
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
	}
	expireAll(nodes)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1)
	want := nodes[0].currentES()
	for _, nd := range nodes {
		if !sameES(nd.currentES(), want) {
			t.Fatalf("node %d holds a different ES_1", nd.id)
		}
		got := nd.CertifiedPenaltiesForTest()
		if len(got) != 2 || !strings.HasPrefix(got[0], "PR node 0") {
			t.Errorf("node %d: certified penalties %v, want a PR penalty on node 0 per instance", nd.id, got)
		}
	}
	reply, err := nodes[1].GetEpochRecord(ctx, &pb.GetEpochRecordRequest{Epoch: 1})
	if err != nil || reply.Certificate == nil {
		t.Fatalf("GetEpochRecord: %v", err)
	}
	rec := reply.Certificate.Record
	if len(rec.Disputed) != 2 || len(rec.Evidence) != 2 || len(rec.Evidence[0].Accepts) != 2 {
		t.Errorf("served certificate: want 2 disputed refs with both ACCEPTs inline, got %d refs, %d inline", len(rec.Disputed), len(rec.Evidence))
	}
	nodes[1].epoch.mu.Lock()
	kept := nodes[1].epoch.certs[1].Record
	nodes[1].epoch.mu.Unlock()
	if len(kept.Evidence) != 0 {
		t.Error("the kept certificate must stay by reference")
	}
}

// Once stable, a node that never got a certified instance's messages pulls
// the sets the certified rows name (completeCertified) and applies the COMMIT.
func TestAttemptSweepAfterStable(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	ms := committedInterval(t, nodes, clientID, clientKey)
	op := optimisticOp(t, nodes, nodes[1], 2, 0, 1, 2)
	if len(op.disputed) != 0 {
		t.Fatalf("an honest committed interval disputed %d instances", len(op.disputed))
	}
	victim := nodes[3]
	victim.absorbCertified(stableOp(t, victim, op))
	waitFor(t, 5*time.Second, "the in-dark node holds the instances and applies both COMMITs", func() bool {
		return victim.requestApplied(ms[0]) && victim.requestApplied(ms[1]) &&
			victim.InstanceStatusForTest(0, 1) == "COMMITTED" && victim.InstanceStatusForTest(0, 2) == "COMMITTED" &&
			victim.holds(instanceKey{0, 1}, KindAccept, 1) && certifiedPosition(victim, 0) == 2
	})
}

// certifiedPosition is p's certified position in nd's history.
func certifiedPosition(nd *Node, p int32) int64 {
	nd.hist.mu.Lock()
	defer nd.hist.mu.Unlock()
	if ph := nd.hist.byP[p]; ph != nil {
		return ph.certified
	}
	return 0
}

// Rule 4: with attempt reports, a COMMITTED record is not complete for
// reporting while completeCommitted still fetches its phase messages.
func TestAttemptRecordWaitsForCompleteCommitted(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	committedInterval(t, nodes, clientID, clientKey)
	key := instanceKey{0, 1}
	waitFor(t, 5*time.Second, "completeCommitted ends", func() bool { return !nodes[1].completingNow(key) })
	if !nodes[1].recordComplete(key) {
		t.Fatal("a COMMITTED record with its phase messages must be complete")
	}
	nodes[1].setCompleting(key, true)
	if nodes[1].recordComplete(key) {
		t.Error("a COMMITTED record must not be complete while completeCommitted runs")
	}
	nodes[1].setCompleting(key, false)
	settleCommits(t, nodes)
	nodes[1].setCompleting(key, true)
	nodes[0].cfg.Consensus.CheckpointReport = config.ReportOptimistic
	if !nodes[1].recordComplete(key) {
		t.Error("optimistic reports don't wait for completeCommitted")
	}
}

// A self_conflict row carries the reporter's record with its signed report.
func TestAttemptSelfConflictCarriesRecord(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
		a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
		holding(t, nodes[1], seq, a1, a2)
		nodes[1].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		nodes[1].recordClientTimestamp(m.ClientId, m.Timestamp)
	}
	expireAll(nodes)
	r := nodes[1].buildReport(0, 2)
	if r == nil || len(r.Rows) != 2 || !r.Rows[0].SelfConflict || len(r.Evidence) != 2 || len(r.Evidence[0].Accepts) != 2 {
		t.Fatalf("want two self_conflict rows and their records attached, got %v", r)
	}
	if err := nodes[2].verifyReport(r); err != nil {
		t.Fatalf("the report: %v", err)
	}
	if len(r.Rows[0].Attempts[0].Accepts) != 0 || len(r.Rows[0].Attempts[0].Digest) != 32 {
		t.Error("an attempt row carries one h per attempt, no slots")
	}
}

// The d(msg) the history keeps for every stored message (rec.keys, set by
// record() from the digest computed when its signature was checked) is what
// msgDigest computes from the message: the after-stable step and the attempt
// h compare these instead of recomputing them. Covers PREPARE, ACCEPT (with
// and without C), RANK and COMMIT (verification, ranking).
func TestStoredDigestIsMsgDigest(t *testing.T) {
	check := func(t *testing.T, nodes []*Node) int {
		t.Helper()
		seen := 0
		for _, nd := range nodes {
			nd.hist.mu.Lock()
			for _, ph := range nd.hist.byP {
				for _, rec := range ph.recs {
					for item, k := range rec.keys {
						if !bytes.Equal(k[:], msgDigest(item)) {
							_, _, kind, a := msgSlot(item)
							t.Errorf("node %d: the stored digest of a %s (attempt %d) is not msgDigest's", nd.id, kind, a)
						}
						seen++
					}
				}
			}
			nd.hist.mu.Unlock()
		}
		return seen
	}

	nodes, clientID, clientKey := attemptCluster(t)
	committedInterval(t, nodes, clientID, clientKey) // ACCEPT/verification, COMMIT/verification
	es := nodes[0].currentES()
	_, prep, a := selectionRound(t, nodes, clientID, clientKey, 3, es.Epoch) // PREPARE/selection, ACCEPT/selection with C
	holding(t, nodes[1], 3, prep, a)
	settleCommits(t, nodes)
	if got := check(t, nodes); got == 0 {
		t.Fatal("no stored digest was checked")
	}

	rnodes, _, rank, full := rankingCommitRoundAt(t, 0) // PREPARE/ranking, RANK
	m := rnodes[0].InstanceEvidenceForTest(0, 1).GetClientRequest()
	if ok, err := rnodes[0].applyCommit(full, m); !ok { // COMMIT/ranking
		t.Fatalf("ranking COMMIT not applied: %v", err)
	}
	settleCommits(t, rnodes)
	if !rnodes[0].holds(instanceKey{0, 1}, KindRank, 1) || rank == nil {
		t.Fatal("node 0 must hold the RANK")
	}
	if got := check(t, rnodes); got < 3 {
		t.Fatalf("want the PREPARE, RANK and COMMIT checked, got %d digests", got)
	}
}

// After stable, a node that holds every set the certified rows name stores
// nothing (no absorbSet: its own copy or record is in its history already),
// and its certified position moves at once.
func TestAttemptAfterStableSkipsOwnSets(t *testing.T) {
	nodes, clientID, clientKey := attemptCluster(t)
	connectLoopback(nodes)
	committedInterval(t, nodes, clientID, clientKey)
	op := optimisticOp(t, nodes, nodes[1], 2, 0, 1, 2)
	nd := nodes[1]
	before := nd.setsAbsorbed.Load()
	nd.absorbCertified(stableOp(t, nd, op))
	if got := nd.setsAbsorbed.Load() - before; got != 0 {
		t.Errorf("a node holding every certified set absorbed %d sets, want none", got)
	}
	if pos := certifiedPosition(nd, 0); pos != 2 {
		t.Errorf("certified position %d, want 2 at once", pos)
	}
}
