package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// optimisticCluster is ckptCluster (interval 2) with optimistic reports.
func optimisticCluster(t *testing.T) ([]*Node, string, ed25519.PrivateKey) {
	t.Helper()
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.CheckpointReport = config.ReportOptimistic // the nodes share one config
	return nodes, clientID, clientKey
}

// optimisticOp is the optimistic-report quorum of reporters for proposer 0's interval ending at
// cp, with the disputed evidence leader gathers for it (its peers asked if
// it lacks some).
func optimisticOp(t *testing.T, nodes []*Node, leader *Node, cp int64, reporters ...int) *checkpointOp {
	t.Helper()
	op := quorumOf(t, nodes, cp, reporters...)
	if disputes := leader.rowDisputes(op); len(disputes) > 0 {
		refs, evidence, _ := leader.gatherDisputed(op, disputes, 0)
		op.disputed = refs
		op.evidence = make(map[int64]*pb.InstanceEvidence)
		for _, ev := range evidence {
			op.evidence[ev.SeqNum] = ev
		}
	}
	return op
}

// epochIn is what nd derives from genesis for proposer 0's interval ending
// at 2 reported by reporters, with reports of format (full, slot or
// attempt), and how many instances the rows dispute.
func epochIn(t *testing.T, nodes []*Node, nd *Node, format string, reporters ...int) (*pendingEpoch, int) {
	t.Helper()
	settleCommits(t, nodes) // the format is switched in the shared config: nothing may still be reading it
	prev := nodes[0].cfg.Consensus.CheckpointReport
	nodes[0].cfg.Consensus.CheckpointReport = format
	defer func() { nodes[0].cfg.Consensus.CheckpointReport = prev }()
	var op *checkpointOp
	disputes := 0
	if format != config.ReportPessimistic {
		op = optimisticOp(t, nodes, nd, 2, reporters...)
		disputes = len(op.disputed)
	} else {
		op = quorumOf(t, nodes, 2, reporters...)
	}
	next, err := nd.nextEpoch(genesisEpochState([]int32{0, 1, 2, 3}), nd.rep.clone(), op)
	if err != nil {
		t.Fatalf("%s reports: nextEpoch: %v", format, err)
	}
	return next, disputes
}

// settleCommits waits until no node still runs completeCommitted for an
// applied COMMIT (it reads the config the tests switch formats in).
func settleCommits(t *testing.T, nodes []*Node) {
	t.Helper()
	waitFor(t, 5*time.Second, "completeCommitted ends everywhere", func() bool {
		for _, nd := range nodes {
			nd.hist.mu.Lock()
			for _, ph := range nd.hist.byP {
				for _, rec := range ph.recs {
					if rec.completing {
						nd.hist.mu.Unlock()
						return false
					}
				}
			}
			nd.hist.mu.Unlock()
		}
		return true
	})
}

// samePenaltyCore reports whether two penalty lists name the same offenses,
// in order (track, offender, instance, family).
func samePenaltyCore(a, b []*pb.Penalty) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Track != b[i].Track || a[i].Offender != b[i].Offender || a[i].SeqNum != b[i].SeqNum || a[i].Family != b[i].Family {
			return false
		}
	}
	return true
}

// sameAsPessimistic checks that optimistic reports give nd the GS_e and penalties full
// reports give, and returns the slot epoch and its dispute count.
func sameAsPessimistic(t *testing.T, nodes []*Node, nd *Node, reporters ...int) (*pendingEpoch, int) {
	t.Helper()
	return sameAsPessimisticIn(t, nodes, nd, config.ReportOptimistic, reporters...)
}

// sameAsPessimisticIn is sameAsPessimistic for reports of format (optimistic or attempt).
func sameAsPessimisticIn(t *testing.T, nodes []*Node, nd *Node, format string, reporters ...int) (*pendingEpoch, int) {
	t.Helper()
	full, _ := epochIn(t, nodes, nd, config.ReportPessimistic, reporters...)
	rows, disputes := epochIn(t, nodes, nd, format, reporters...)
	if !sameES(full.es.wire(), rows.es.wire()) {
		t.Errorf("%s reports give another GS_e than pessimistic reports:\npessimistic %v\n%s %v", format, full.es.wire(), format, rows.es.wire())
	}
	if !samePenaltyCore(full.penalties, rows.penalties) {
		t.Errorf("%s reports give other penalties than pessimistic reports:\npessimistic %v\n%s %v", format, full.penalties, format, rows.penalties)
	}
	return rows, disputes
}

// retriedInterval has proposer 0 propose a wrong answer for seqs 1 and 2 in
// attempt 1, refused by nodes 1 and 2 (WRONG_ANSWER), and commit Paris in
// attempt 2 at nodes 1–3; node 3 never saw attempt 1.
func retriedInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) {
	t.Helper()
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "byz-1", nil, es.Epoch, nil)
		a2 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 2, "Paris", nil, es.Epoch, nil)
		c := verificationCommit(nodes, a2)
		refuseAs(t, nodes[1], a1, pb.Status_STATUS_WRONG_ANSWER)
		refuseAs(t, nodes[2], a1, pb.Status_STATUS_WRONG_ANSWER)
		for _, nd := range nodes[1:] {
			holding(t, nd, seq, a2)
			if ok, err := nd.applyCommit(c, m); !ok {
				t.Fatalf("node %d: COMMIT of seq %d not applied: %v", nd.id, seq, err)
			}
		}
	}
}

// missedAttemptInterval has proposer 0 run two attempts of seqs 1 and 2,
// neither committing (the request committed elsewhere); nodes 1 and 2 saw
// both, node 3 only attempt 2.
func missedAttemptInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) {
	t.Helper()
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "byz-1", nil, es.Epoch, nil)
		a2 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 2, "byz-2", nil, es.Epoch, nil)
		for _, nd := range nodes[1:] {
			if nd.id != 3 {
				holding(t, nd, seq, a1)
				nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			}
			holding(t, nd, seq, a2)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			nd.recordClientTimestamp(m.ClientId, m.Timestamp) // committed at another proposer: RESOLVED
		}
	}
}

// Undisputed instances are decided from the rows alone and give exactly the
// GS_e and penalties pessimistic reports give: committed instances (rewards from
// f+1 matching score sets), f+1 WRONG_ANSWER (an SQ penalty, no fetch), a
// retry after a wrong answer seen by only some reporters, and a reporter
// that missed a whole attempt (absent, never a conflict).
func TestOptimisticRowsMatchPessimisticReports(t *testing.T) {
	for _, tc := range []struct {
		name      string
		build     func(*testing.T, []*Node, string, ed25519.PrivateKey)
		reporters []int
		penalties int
	}{
		{"committed", func(t *testing.T, nodes []*Node, c string, k ed25519.PrivateKey) { committedInterval(t, nodes, c, k) }, []int{0, 1, 2}, 0},
		{"wrong answer refused by f+1", wrongAnswerInterval, []int{1, 2, 3}, 2},
		{"retry after a wrong answer", retriedInterval, []int{1, 2, 3}, 2},
		{"a reporter missed an attempt", missedAttemptInterval, []int{1, 2, 3}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, clientID, clientKey := optimisticCluster(t)
			tc.build(t, nodes, clientID, clientKey)
			expireAll(nodes)
			slot, disputes := sameAsPessimistic(t, nodes, nodes[1], tc.reporters...)
			if disputes != 0 {
				t.Errorf("%d disputed instances, want none", disputes)
			}
			if len(slot.penalties) != tc.penalties {
				t.Errorf("penalties %v, want %d", slot.penalties, tc.penalties)
			}
		})
	}
}

// Equivocation is seen in the rows — two digests in one slot, or COMMITs in
// two attempts — and disputed: the leader gathers the messages the rows name
// from the reporters, and evaluateInstance gives the PR penalty pessimistic reports
// give.
func TestOptimisticEquivocationIsDisputed(t *testing.T) {
	t.Run("two ACCEPTs in one attempt", func(t *testing.T) {
		nodes, clientID, clientKey := optimisticCluster(t)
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
		slot, disputes := sameAsPessimistic(t, nodes, nodes[0], 1, 2, 3) // node 0, the leader, holds neither ACCEPT
		if disputes != 2 || len(slot.penalties) != 2 || slot.penalties[0].Track != trackPR {
			t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, penalties %v", disputes, slot.penalties)
		}
	})
	t.Run("COMMITs in two attempts", func(t *testing.T) {
		nodes, clientID, clientKey := optimisticCluster(t)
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
		slot, disputes := sameAsPessimistic(t, nodes, nodes[1], 1, 2, 3)
		if disputes != 2 || len(slot.penalties) != 2 || slot.penalties[0].Track != trackPR {
			t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, penalties %v", disputes, slot.penalties)
		}
	})
}

// f+1 WRONG_SELECTION is counted from the rows, like WRONG_ANSWER: nothing
// is disputed or fetched, and it gives the SQ(selection) penalty full
// reports give.
func TestOptimisticWrongSelectionCounted(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
	connectLoopback(nodes)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("sel%d", seq), "summarize the plot", config.ModeSelection)
		ref := roundRef{config.ModeSelection, 0, seq, dmOf(m), es.Epoch, 1}
		cands := []*pb.Prepared{nodes[0].ownCandidate(ref, "a short one"), nodes[1].ownCandidate(ref, "a much longer and more complete answer"),
			nodes[2].ownCandidate(ref, "mid length answer")}
		answers := []string{cands[0].Answer, cands[1].Answer, cands[2].Answer}
		order := nodes[0].validator.Rank(m.Prompt, answers)
		prep := nodes[0].signPrepare(config.ModeSelection, m, seq, es.Epoch)
		a := nodes[0].signAccept(config.ModeSelection, m, seq, answers[order[len(order)-1]], cands, es.Epoch)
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
	slot, disputes := sameAsPessimistic(t, nodes, nodes[0], 1, 2, 3)
	if disputes != 0 || len(slot.penalties) != 2 || slot.penalties[0].Family != "selection" {
		t.Fatalf("want no dispute and an SQ(selection) penalty per instance, got %d disputes, penalties %v", disputes, slot.penalties)
	}
}

// A row holding a ranking COMMIT caught lying (INVALID_COMMIT) disputes the
// instance; evaluated over that COMMIT, it is the PR penalty.
func TestOptimisticLyingRankingCommitDisputed(t *testing.T) {
	nodes, _, clientID, clientKey := evidenceClusterWithClient(t)
	m := clientRequestFor(clientID, clientKey, "req", "prompt", config.ModeRanking)
	candidates, rankings, _ := rankingRoundFor(nodes, 1, esA, dmOf(m))
	pAgg := pAggFor(rankings, esA)
	winner, _ := aggregateRankings(rankings, candidates, pAggWeights(pAgg))
	lie := rankingCommit(nodes, m, candidates, rankings, esA, pAgg, answerDigest(candidates, byzPickNonWinner(candidates, winner)))
	d := msgDigest(lie)
	row := &pb.ReportRow{SeqNum: 1, Attempts: []*pb.RowAttempt{{Attempt: 1, Status: pb.Status_STATUS_INVALID_COMMIT, Commits: [][]byte{d}}}}
	rows := []reporterRow{{1, row}, {2, row}, {3, row}}
	v := nodes[1].judgeRows(0, 1, rows)
	if !v.disputed || len(v.named) != 1 || !bytes.Equal(v.named[0], d) {
		t.Fatalf("INVALID_COMMIT rows: want disputed naming the COMMIT, got %+v", v)
	}
	o, unbacked := nodes[1].evaluateDisputed(0, 1, rows, &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, ClientRequest: m, Commits: []*pb.CommitRequest{lie}}, nil)
	if unbacked != 0 || o.committed || o.prPenalty[0] != repPenaltyViolation {
		t.Fatalf("want ABORTED with one PR penalty, got committed=%v penalties %v unbacked %d", o.committed, o.offenses, unbacked)
	}
}

// resign has reporter re-sign r after a test altered it (a Byzantine
// reporter's own report).
func resign(nodes []*Node, r *pb.CheckpointReport) {
	r.Signature = crypto.Sign(nodes[r.ReporterId].privKey, reportPayload(r))
}

// A Byzantine reporter naming digests nobody holds disputes the instances,
// but nobody backs them: its rows are left out of them, and the epoch is
// what the honest rows give. One that sends wrong scores with the right
// COMMIT is outvoted by f+1 matching score sets: nothing is disputed.
func TestOptimisticByzantineReporterRows(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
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
		row.Attempts[0].Accepts = [][]byte{bytes.Repeat([]byte{0xab}, 32)} // an ACCEPT nobody holds
	}
	resign(nodes, fake.cq[2])
	if err := nodes[1].verifyReport(fake.cq[2]); err != nil {
		t.Fatalf("the Byzantine reporter's own signed report: %v", err)
	}
	disputes := nodes[1].rowDisputes(fake)
	if len(disputes) != 2 {
		t.Fatalf("fake digests: want both instances disputed, got %d", len(disputes))
	}
	fake.disputed, fake.evidence = nil, map[int64]*pb.InstanceEvidence{}
	refs, evidence, _ := nodes[1].gatherDisputed(fake, disputes, 0)
	fake.disputed = refs
	for _, ev := range evidence {
		fake.evidence[ev.SeqNum] = ev
	}
	got, err := nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), fake)
	if err != nil {
		t.Fatal(err)
	}
	if !sameES(got.es.wire(), want.es.wire()) || len(got.penalties) != 0 {
		t.Errorf("fake digests: GS_e or penalties differ from the honest rows'")
	}

	lying := cloneOp(honest)
	for _, row := range lying.cq[2].Rows {
		row.Scores.Participation[2] = 2 // credits itself one phase more
	}
	resign(nodes, lying.cq[2])
	if d := nodes[1].rowDisputes(lying); len(d) != 0 {
		t.Fatalf("lying scores: want nothing disputed, got %d", len(d))
	}
	got, err = nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), lying)
	if err != nil {
		t.Fatal(err)
	}
	if !sameES(got.es.wire(), want.es.wire()) {
		t.Errorf("lying scores: GS_e differs from the honest rows'")
	}
}

// Binding fields (common §3.2): attempts binding different requests are
// penalized as with pessimistic reports — when a reporter holds both attempts
// (ownConflict: self_conflict) and when different reporters hold them and
// none holds both (the rows' d_m differ).
func TestOptimisticBindingFields(t *testing.T) {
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
	for _, split := range []bool{false, true} {
		name := "one reporter holds both attempts"
		if split {
			name = "different reporters hold the two attempts"
		}
		t.Run(name, func(t *testing.T) {
			nodes, clientID, clientKey := optimisticCluster(t)
			connectLoopback(nodes)
			build(t, nodes, clientID, clientKey, split)
			got, disputes := sameAsPessimisticIn(t, nodes, nodes[1], config.ReportOptimistic, 1, 2, 3)
			if disputes != 2 || len(got.penalties) != 2 || got.penalties[0].Track != trackPR {
				t.Fatalf("want 2 disputed instances and a PR penalty each, got %d disputes, %v", disputes, got.penalties)
			}
		})
	}
}

// A row carries each attempt's d_m from the reporter's own messages; rows
// whose attempts name different d_m dispute the instance, an attempt without
// one is never compared, and a malformed one is refused.
func TestRowBindingFields(t *testing.T) {
	for _, format := range []string{config.ReportOptimistic, config.ReportAttempt} {
		t.Run(format, func(t *testing.T) {
			nodes, clientID, clientKey := ckptCluster(t)
			nodes[0].cfg.Consensus.CheckpointReport = format // the nodes share one config
			ms := committedInterval(t, nodes, clientID, clientKey)
			row := quorumOf(t, nodes, 2, 0, 1, 2).cq[1].Rows[0]
			if len(row.Attempts) != 1 || !bytes.Equal(row.Attempts[0].RequestDigest, ClientRequestDigest(ms[0])) {
				t.Fatalf("honest row: want one attempt naming d_m of m, got %+v", row)
			}
			if err := checkBindings(row); err != nil {
				t.Fatalf("honest row refused: %v", err)
			}
		})
	}

	dm1, dm2 := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	rowOf := func(ras ...*pb.RowAttempt) *pb.ReportRow { return &pb.ReportRow{SeqNum: 1, Attempts: ras} }
	cases := []struct {
		name string
		rows []reporterRow
		want string
	}{
		{"agree across attempts", []reporterRow{{1, rowOf(&pb.RowAttempt{Attempt: 1, RequestDigest: dm1})}, {2, rowOf(&pb.RowAttempt{Attempt: 2, RequestDigest: dm1})}}, ""},
		{"two requests across rows", []reporterRow{{1, rowOf(&pb.RowAttempt{Attempt: 1, RequestDigest: dm1})}, {2, rowOf(&pb.RowAttempt{Attempt: 2, RequestDigest: dm2})}}, "attempts for two different requests"},
		{"two requests in one row", []reporterRow{{1, rowOf(&pb.RowAttempt{Attempt: 1, RequestDigest: dm1}, &pb.RowAttempt{Attempt: 2, RequestDigest: dm2})}}, "attempts for two different requests"},
		{"no d_m is never compared", []reporterRow{{1, rowOf(&pb.RowAttempt{Attempt: 1, RequestDigest: dm1})}, {2, rowOf(&pb.RowAttempt{Attempt: 2})}}, ""},
	}
	for _, c := range cases {
		if got := bindingConflict(c.rows); got != c.want {
			t.Errorf("%s: want %q, got %q", c.name, c.want, got)
		}
	}
	if checkBindings(rowOf(&pb.RowAttempt{Attempt: 1, RequestDigest: dm1[:5]})) == nil {
		t.Error("a 5-byte d_m: want the row refused")
	}
}

// d_e covers the disputed evidence by digest: the record has the same d_e
// with its messages inline or by reference. A record whose refs don't match
// the rows' disputes, or that inlines a message no ref names, is refused.
func TestOptimisticRecordDisputedEvidence(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
	connectLoopback(nodes)
	es := nodes[0].currentES()
	var other *pb.AcceptRequest // a message of an undisputed instance
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
		a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
		for _, nd := range nodes[1:] {
			a := a1
			if nd.id == 2 && seq == 1 { // only seq 1 is disputed
				a = a2
			}
			holding(t, nd, seq, a)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
		if seq == 2 {
			other = a1
		}
	}
	expireAll(nodes)
	op := optimisticOp(t, nodes, nodes[1], 2, 1, 2, 3)
	if len(op.disputed) != 1 || op.disputed[0].SeqNum != 1 || len(op.disputed[0].Digests) != 2 {
		t.Fatalf("want seq 1 disputed with its two ACCEPTs, got %v", op.disputed)
	}
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1, ProposerId: 0, Cp: 2,
		Cq: reportRefs(op.cq), Disputed: op.disputed, Evidence: []*pb.InstanceEvidence{op.evidence[1]}}
	hdr, _, err := splitRecord(er)
	if err != nil {
		t.Fatal(err)
	}
	if len(hdr.Evidence) != 0 || !bytes.Equal(recordDigest(er), recordDigest(hdr)) {
		t.Fatal("the record by reference must carry no messages and have the inline record's d_e")
	}
	noRefs := proto.Clone(hdr).(*pb.EpochRecord)
	noRefs.Disputed = nil
	if bytes.Equal(recordDigest(noRefs), recordDigest(hdr)) {
		t.Fatal("d_e must cover the disputed evidence refs")
	}

	if err := nodes[3].checkDisputedShape(recordOp(noRefs, op.cq)); err == nil {
		t.Error("a record without refs for a disputed instance must be refused")
	}
	foreign := &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, Accepts: []*pb.AcceptRequest{other}}
	if _, _, err := nodes[3].resolveDisputed(hdr, []*pb.InstanceEvidence{foreign}); err == nil {
		t.Error("an inline message no ref names must be refused")
	}
	ev, missing, err := nodes[3].resolveDisputed(hdr, er.Evidence)
	if err != nil || len(missing) != 0 || len(ev[1].Accepts) != 2 {
		t.Fatalf("inline evidence: want both ACCEPTs filled in, got %v, missing %v, err %v", ev[1], missing, err)
	}
}

// The whole path with optimistic reports over the loopback network: the leader,
// holding nothing for an equivocating proposer's interval, gathers the
// disputed ACCEPTs (PROOF-REQ), proposes them inline, and every node
// certifies the same ES_1 with the PR penalties.
func TestOptimisticEpochAgreementWithDispute(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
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
	nodes[0].epoch.mu.Lock()
	rec := nodes[0].epoch.certs[1].Record
	nodes[0].epoch.mu.Unlock()
	if len(rec.Disputed) != 2 || len(rec.Evidence) != 0 {
		t.Errorf("the kept certificate: want 2 disputed refs and no inline messages, got %d refs, %d inline", len(rec.Disputed), len(rec.Evidence))
	}
}

// A node that never got a certified instance's COMMIT fetches it by its
// digest once the epoch is stable (absorbRows) and applies it.
func TestOptimisticAbsorbFetchesCommit(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
	connectLoopback(nodes)
	ms := committedInterval(t, nodes, clientID, clientKey)
	op := optimisticOp(t, nodes, nodes[1], 2, 0, 1, 2)
	if len(op.disputed) != 0 {
		t.Fatalf("an honest committed interval disputed %d instances", len(op.disputed))
	}
	victim := nodes[3]
	victim.absorbCertified(stableOp(t, victim, op))
	waitFor(t, 5*time.Second, "the in-dark node applies both COMMITs", func() bool {
		return victim.requestApplied(ms[0]) && victim.requestApplied(ms[1]) &&
			victim.InstanceStatusForTest(0, 1) == "COMMITTED" && victim.InstanceStatusForTest(0, 2) == "COMMITTED"
	})
}

// A report's unsigned attachments are cut, before it is stored, to what its
// signed rows commit to: the honest attachment survives whole, and a second
// attachment for a row, one for a sequence no self_conflict row names, a
// signed message no row names, a client request no attempt names, and
// unknown fields are dropped. D(report) and the signature are unchanged.
func TestTrimAttached(t *testing.T) {
	for _, format := range []string{config.ReportOptimistic, config.ReportAttempt} {
		t.Run(format, func(t *testing.T) {
			nodes, clientID, clientKey := ckptCluster(t)
			nodes[0].cfg.Consensus.CheckpointReport = format // the nodes share one config
			es := nodes[0].currentES()
			var extra []*pb.AcceptRequest // seq → a signed ACCEPT no row names
			var other *pb.ClientRequest   // a client request no attempt names
			for seq := int64(1); seq <= 2; seq++ {
				m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
				a1 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1", nil, es.Epoch)
				a2 := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-2", nil, es.Epoch)
				extra = append(extra, nodes[0].signAcceptAt(config.ModeVerification, m, seq, 5, "byz-5", nil, es.Epoch, nil))
				holding(t, nodes[1], seq, a1, a2)
				nodes[1].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
				nodes[1].recordClientTimestamp(m.ClientId, m.Timestamp)
			}
			other = clientRequestFor(clientID, clientKey, "other", "what is the capital of Spain", config.ModeVerification)
			expireAll(nodes)
			r := nodes[1].buildReport(0, 2)
			if r == nil || len(r.Evidence) != 2 {
				t.Fatalf("want a report with 2 attachments, got %v", r)
			}
			honest := nodes[1].trimAttached(r)
			if len(honest.Evidence) != 2 || len(honest.Evidence[0].Accepts) != 2 || honest.Evidence[0].ClientRequest == nil {
				t.Fatalf("honest attachments: want both kept whole, got %v", honest.Evidence)
			}

			junk := proto.Clone(r).(*pb.CheckpointReport)
			junk.Evidence[0].Accepts = append(junk.Evidence[0].Accepts, extra[0]) // slot: not named; attempt: an attempt no row has
			junk.Evidence[1].ClientRequest = other
			junk.Evidence = append(junk.Evidence,
				&pb.InstanceEvidence{ProposerId: 0, SeqNum: 1, Accepts: []*pb.AcceptRequest{extra[0]}},  // a second attachment for row 1
				&pb.InstanceEvidence{ProposerId: 0, SeqNum: 99, Accepts: []*pb.AcceptRequest{extra[1]}}) // no such row
			junk.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 999, protowire.BytesType), bytes.Repeat([]byte{7}, 4096)))
			got := nodes[1].trimAttached(junk)
			if len(got.Evidence) != 2 || len(got.Evidence[0].Accepts) != 2 || got.Evidence[0].ClientRequest == nil ||
				len(got.Evidence[1].Accepts) != 2 || got.Evidence[1].ClientRequest != nil {
				t.Fatalf("want the 2 honest attachments, without the extra ACCEPT or the other request, got %v", got.Evidence)
			}
			if len(got.ProtoReflect().GetUnknown()) != 0 {
				t.Fatal("unknown fields kept")
			}
			if !bytes.Equal(reportDigest(got), reportDigest(r)) {
				t.Fatal("trimming changed D(report)")
			}
			if err := nodes[2].verifyReport(got); err != nil {
				t.Fatalf("the trimmed report no longer verifies: %v", err)
			}
		})
	}
}

// A reporter whose own record conflicts marks the row and sends the record
// with its signed report.
func TestOptimisticSelfConflictCarriesRecord(t *testing.T) {
	nodes, clientID, clientKey := optimisticCluster(t)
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
	if len(r.Instances) != 0 {
		t.Error("a optimistic report must carry no full records")
	}
}

// In digest modes every epoch timeout already includes t_proof (the leader
// may gather disputed evidence that long), so a PROOF-REQ no longer moves a
// running epoch progress timer; one from a node that is not the leader is
// refused.
func TestProofRequestDoesNotMoveTimer(t *testing.T) {
	nodes, _, _ := optimisticCluster(t)
	r := nodes[2]
	r.epoch.mu.Lock()
	timeout := r.epochTimeoutLocked()
	r.epoch.mu.Unlock()
	full := r.cfg.Consensus
	full.CheckpointReport = config.ReportPessimistic
	if got := timeout - full.EpochTimeout(epochWaitFallback); got != r.cfg.Consensus.ProofGrace() {
		t.Errorf("epoch timeout %v exceeds pessimistic reports' by %v, want t_proof = %v", timeout, got, r.cfg.Consensus.ProofGrace())
	}
	r.startEpochTimer()
	r.epoch.mu.Lock()
	d0 := r.epoch.progressDeadline
	r.epoch.mu.Unlock()
	pr := &pb.ProofReq{MsgType: MsgType(KindProofReq, checkpointProtocol), View: 0, ProposerId: 0, Cp: 2, LeaderId: 0}
	pr.Signature = crypto.Sign(nodes[0].privKey, proofReqPayload(pr))
	if _, err := r.ProofRequest(context.Background(), pr); err != nil {
		t.Fatal(err)
	}
	r.epoch.mu.Lock()
	d1 := r.epoch.progressDeadline
	r.epoch.progressTimer.Stop()
	r.epoch.mu.Unlock()
	if !d1.Equal(d0) {
		t.Errorf("a PROOF-REQ moved the deadline by %v; it must not", d1.Sub(d0))
	}
	forged := proto.Clone(pr).(*pb.ProofReq)
	forged.LeaderId = 1
	forged.Signature = crypto.Sign(nodes[1].privKey, proofReqPayload(forged))
	if _, err := r.ProofRequest(context.Background(), forged); err == nil {
		t.Error("a PROOF-REQ from a node that is not the leader must be refused")
	}
}

// The leader keeps a gathering for a CQ only if it is complete. Proposer 0
// signs two ACCEPTs per sequence; node 2, the only holder of the second, is
// down while leader 0 gathers, so the result backs only the first and gives
// no penalty: it is handed out once, then dropped. Gathering again with node
// 2 back and nodes 1 and 3 down finds the first ACCEPT among the leader's
// kept evidence (nobody reachable holds it any more), fetches the second,
// and gives a PR penalty per sequence; that result is kept and reused.
func TestGatheringRefreshedUntilComplete(t *testing.T) {
	for _, format := range []string{config.ReportOptimistic, config.ReportAttempt} {
		t.Run(format, func(t *testing.T) {
			nodes, clientID, clientKey := ckptCluster(t)
			nodes[0].cfg.Consensus.CheckpointReport = format // the nodes share one config
			net := newLoopNet()
			connectLoopbackNet(nodes, net)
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
			op := quorumOf(t, nodes, 2, 1, 2, 3)
			leader := nodes[0] // ℓ(0), holds neither ACCEPT
			disputes := leader.rowDisputes(op)
			if len(disputes) != 2 {
				t.Fatalf("want both instances disputed, got %d", len(disputes))
			}
			dcq := refsDigest(leader.reportRefsOf(op.cq))
			gather := func() *gathered {
				t.Helper()
				var g *gathered
				waitFor(t, 5*time.Second, "the gathering ends", func() bool {
					g = leader.gatheredFor(op, dcq, disputes, 0)
					return g != nil
				})
				return g
			}
			penalties := func(g *gathered) int {
				t.Helper()
				o := cloneOp(op)
				o.disputed, o.evidence = g.refs, map[int64]*pb.InstanceEvidence{}
				for _, ev := range g.evidence {
					o.evidence[ev.SeqNum] = ev
				}
				next, err := leader.nextEpoch(genesisEpochState([]int32{0, 1, 2, 3}), leader.rep.clone(), o)
				if err != nil {
					t.Fatal(err)
				}
				return len(next.penalties)
			}
			kept := func() *gathered {
				leader.ckpt.mu.Lock()
				defer leader.ckpt.mu.Unlock()
				return leader.ckpt.gather[0][string(dcq)]
			}

			net.setDown(2, true)
			first := gather()
			if first.complete || len(first.refs[0].Digests) != 1 || penalties(first) != 0 {
				t.Fatalf("node 2 down: want an incomplete gathering backing one ACCEPT, no penalty; got complete=%v, %d digests, %d penalties",
					first.complete, len(first.refs[0].Digests), penalties(first))
			}
			if kept() != nil {
				t.Fatal("an incomplete gathering is kept after it was handed out")
			}

			net.setDown(2, false)
			net.setDown(1, true)
			net.setDown(3, true)
			second := gather()
			if second == first || !second.complete || len(second.refs[0].Digests) != 2 || penalties(second) != 2 {
				t.Fatalf("node 2 back: want a new complete gathering backing both ACCEPTs, 2 penalties; got complete=%v, %d digests, %d penalties",
					second.complete, len(second.refs[0].Digests), penalties(second))
			}
			if g := leader.gatheredFor(op, dcq, disputes, 0); g != second {
				t.Fatal("a complete gathering is not reused")
			}
		})
	}
}

// A digest (slot) or h (attempt) nobody holds can never be backed: once
// every peer has answered without it, the gathering is complete as it is,
// and kept — the next proposal of the CQ doesn't wait t_proof for it again.
func TestGatheringNobodyHoldsIsKept(t *testing.T) {
	for _, format := range []string{config.ReportOptimistic, config.ReportAttempt} {
		t.Run(format, func(t *testing.T) {
			nodes, clientID, clientKey := ckptCluster(t)
			nodes[0].cfg.Consensus.CheckpointReport = format // the nodes share one config
			connectLoopback(nodes)
			committedInterval(t, nodes, clientID, clientKey)
			op := quorumOf(t, nodes, 2, 0, 1, 2)
			for _, row := range op.cq[2].Rows {
				if format == config.ReportOptimistic {
					row.Attempts[0].Accepts = [][]byte{bytes.Repeat([]byte{0xab}, 32)} // an ACCEPT nobody holds
				} else {
					row.Attempts[0].Digest = bytes.Repeat([]byte{0xab}, 32) // a set nobody holds
				}
			}
			resign(nodes, op.cq[2])
			leader := nodes[0]
			disputes := leader.rowDisputes(op)
			if len(disputes) != 2 {
				t.Fatalf("want both instances disputed, got %d", len(disputes))
			}
			dcq := refsDigest(leader.reportRefsOf(op.cq))
			var g *gathered
			waitFor(t, 5*time.Second, "the gathering ends", func() bool {
				g = leader.gatheredFor(op, dcq, disputes, 0)
				return g != nil
			})
			if !g.complete {
				t.Fatal("every peer answered without the fake item: want the gathering complete")
			}
			if again := leader.gatheredFor(op, dcq, disputes, 0); again != g {
				t.Fatal("a complete gathering is not reused")
			}
		})
	}
}
