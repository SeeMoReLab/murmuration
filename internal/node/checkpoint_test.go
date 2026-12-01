package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// ckptCluster is proofCluster with a checkpoint interval of 2, so one
// interval of proposer 0 is seqs 1–2.
func ckptCluster(t *testing.T) ([]*Node, string, ed25519.PrivateKey) {
	t.Helper()
	nodes, clientID, clientKey := proofCluster(t)
	nodes[0].cfg.Consensus.CheckpointInterval = 2 // the nodes share one config
	return nodes, clientID, clientKey
}

// wrongAnswerInterval makes proposer 0 send a wrong ACCEPT for seqs 1 and 2:
// nodes 1 and 2 refuse it as WRONG_ANSWER (f+1 = 2 refusals, so each
// instance is one SQ penalty), node 3 holds it and gives up (PARTIAL).
func wrongAnswerInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) {
	t.Helper()
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		wrong := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1234", nil, es.Epoch)
		refuseAs(t, nodes[1], wrong, pb.Status_STATUS_WRONG_ANSWER)
		refuseAs(t, nodes[2], wrong, pb.Status_STATUS_WRONG_ANSWER)
		holding(t, nodes[3], seq, wrong)
		nodes[3].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		for _, nd := range nodes { // the request committed at another proposer: every sequence RESOLVED
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
	}
	expireAll(nodes)
}

// expireAll moves every node's records past the deadline, so the failed
// instances' statuses are final; they are reportable (recordComplete) once
// their sequences are RESOLVED too.
func expireAll(nodes []*Node) {
	for _, nd := range nodes {
		nd.ExpireInstancesForTest()
	}
}

// quorumOf is the checkpoint quorum over the reports of reporters for
// proposer 0's interval ending at cp.
func quorumOf(t *testing.T, nodes []*Node, cp int64, reporters ...int) *checkpointOp {
	t.Helper()
	op := &checkpointOp{p: 0, cp: cp}
	for _, r := range reporters {
		rep := nodes[r].buildReport(0, cp)
		if rep == nil {
			t.Fatalf("node %d has no complete interval ending at %d", r, cp)
		}
		op.cq = append(op.cq, rep)
	}
	return op
}

// cloneOp deep-copies op, so a test can tamper with one report.
func cloneOp(op *checkpointOp) *checkpointOp {
	c := &checkpointOp{p: op.p, cp: op.cp}
	for _, r := range op.cq {
		c.cq = append(c.cq, proto.Clone(r).(*pb.CheckpointReport))
	}
	return c
}

// samePenaltyList reports whether two derived penalty lists are identical, in
// order.
func samePenaltyList(a, b []*pb.Penalty) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// A report covers exactly one complete interval and its signature covers
// every byte reported, so a relaying leader can't corrupt an item inside it.
func TestCheckpointReportSignsEveryByte(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	r := nodes[1].buildReport(0, 2)
	if r == nil {
		t.Fatal("node 1 holds a complete interval (1, 2] but built no report")
	}
	if err := nodes[0].verifyReport(r); err != nil {
		t.Fatalf("honest report refused: %v", err)
	}
	if nodes[1].buildReport(0, 4) != nil {
		t.Fatal("a report for an interval with no records must not be built")
	}

	tampered := proto.Clone(r).(*pb.CheckpointReport)
	tampered.Instances[0].Accepts[0].ProposerSig[0] ^= 1 // an item's own signature, inside the report
	if err := nodes[0].verifyReport(tampered); err == nil {
		t.Fatal("a report with a corrupted item must not verify")
	}

	// An instance still IN_PROGRESS at the reporter blocks its report.
	m := clientRequestFor(clientID, clientKey, "r3", "what is the capital of France", config.ModeVerification)
	a := nodes[0].signAccept(config.ModeVerification, m, 3, "Paris", nil, nodes[0].currentES().Epoch)
	holding(t, nodes[3], 3, a)
	if nodes[3].buildReport(0, 4) != nil {
		t.Fatal("an interval with an unfinalized instance must not be reported")
	}

	// A MISSING instance — seq 5 never seen, seq 6 finalized — blocks the
	// interval (4, 6], and stays blocking after fillHoles when no peer holds it.
	m6 := clientRequestFor(clientID, clientKey, "r6", "what is the capital of France", config.ModeVerification)
	a6 := nodes[0].signAccept(config.ModeVerification, m6, 6, "Paris", nil, nodes[0].currentES().Epoch)
	holding(t, nodes[1], 6, a6)
	nodes[1].setStatus(instanceKey{0, 6}, pb.Status_STATUS_PARTIAL, "no_response")
	if got := nodes[1].InstanceStatusForTest(0, 5); got != "MISSING" {
		t.Fatalf("status of the hole = %s, want MISSING", got)
	}
	if nodes[1].fillHoles(context.Background(), 0, 3, 6) || nodes[1].buildReport(0, 6) != nil {
		t.Fatal("an interval with a MISSING instance must not be reported")
	}

	// A Byzantine reporter can't pass off a hole either: a slot without its
	// own signed final STATUS makes the whole report invalid.
	holey := proto.Clone(r).(*pb.CheckpointReport)
	holey.Instances[0] = &pb.InstanceEvidence{ProposerId: 0, SeqNum: 1}
	holey.Signature = crypto.Sign(nodes[1].privKey, reportPayload(holey))
	if err := nodes[0].verifyReport(holey); err == nil {
		t.Fatal("a report with a slot lacking the reporter's STATUS must be refused")
	}

	// The status travels, its detail stays local.
	if r3 := nodes[3].buildReport(0, 2); r3.Instances[0].Status != pb.Status_STATUS_PARTIAL || r3.Instances[0].Detail != "" {
		t.Errorf("node 3's report: status %v, detail %q; want PARTIAL and no detail", r3.Instances[0].Status, r3.Instances[0].Detail)
	}
}

// nextEpoch is deterministic across replicas, applies the interval's
// penalties to GS, advances only proposer 0's cp and d, and refuses a
// checkpoint quorum that is short, unsorted, tampered, or not contiguous.
func TestNextEpochIsDeterministic(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	genesis := genesisEpochState([]int32{0, 1, 2, 3})

	a, err := nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), op)
	if err != nil {
		t.Fatalf("nextEpoch: %v", err)
	}
	b, err := nodes[2].nextEpoch(genesis, nodes[2].rep.clone(), op)
	if err != nil {
		t.Fatalf("nextEpoch: %v", err)
	}
	if !sameES(a.es.wire(), b.es.wire()) || !samePenaltyList(a.penalties, b.penalties) {
		t.Fatal("two replicas derived different GS_e / penalties from one checkpoint quorum")
	}
	if a.es.epoch != 1 || a.es.snapshot[0].cp != 2 {
		t.Fatalf("GS_e: e=%d cp_0=%d; want e=1, cp_0=2", a.es.epoch, a.es.snapshot[0].cp)
	}
	for id := int32(1); id < 4; id++ {
		if a.es.snapshot[id].cp != 0 {
			t.Errorf("node %d's cp moved, but only proposer 0 was checkpointed", id)
		}
	}
	if len(a.penalties) != 2 {
		t.Fatalf("want one SQ penalty per wrong instance (2), got %v", a.penalties)
	}
	for _, x := range a.penalties {
		if x.Track != trackSQ || x.Offender != 0 || x.Family != "verification" {
			t.Errorf("unexpected penalty %+v", x)
		}
	}
	if sq := a.es.snapshot[0].sq["verification"]; sq >= 1 {
		t.Errorf("penalized proposer's SQ(verification) = %v, want below the neutral 1", sq)
	}
	if sq := a.es.snapshot[1].sq["verification"]; sq != 1 {
		t.Errorf("unpenalized node's SQ(verification) = %v, want 1", sq)
	}

	short := cloneOp(op)
	short.cq = short.cq[:2]
	unsorted := cloneOp(op)
	unsorted.cq[0], unsorted.cq[1] = unsorted.cq[1], unsorted.cq[0]
	tampered := cloneOp(op)
	tampered.cq[2].Instances[1].Status = pb.Status_STATUS_COMMITTED // a status the reporter never signed
	skipping := cloneOp(op)
	skipping.cp = 4
	for name, bad := range map[string]*checkpointOp{
		"2 reports": short, "unsorted": unsorted, "tampered": tampered, "skips an interval": skipping,
	} {
		if _, err := nodes[1].nextEpoch(genesis, nodes[1].rep.clone(), bad); err == nil {
			t.Errorf("%s: checkpoint quorum accepted", name)
		}
	}
}

// loopbackPeer is a peer client that calls the target node's handlers
// directly, so the epoch agreement runs in-process without a network. With a
// loopNet, a message can be lost: a call to or from a node marked down, or
// one the net's drop rule matches, fails as if the peer were unreachable.
type loopbackPeer struct {
	pb.PBFTNodeClient // nil: every RPC the checkpoint code doesn't use panics
	from              int32
	to                *Node
	net               *loopNet // nil: every message is delivered
}

// loopNet is a simulated network for loopback peers: crashed nodes and lost
// messages.
type loopNet struct {
	mu   sync.Mutex
	down map[int32]bool
	drop func(from, to int32, kind string) bool // kind: the RPC's message kind

	fetches []cqFetch // every GetEpochReports delivered, in order
}

// cqFetch is one GetEpochReports a loopback peer delivered.
type cqFetch struct {
	from, to int32
	req      *pb.GetEpochReportsRequest
}

// fetchLog returns the GetEpochReports delivered so far.
func (ln *loopNet) fetchLog() []cqFetch {
	ln.mu.Lock()
	defer ln.mu.Unlock()
	return append([]cqFetch(nil), ln.fetches...)
}

func newLoopNet() *loopNet { return &loopNet{down: make(map[int32]bool)} }

// setDown marks node id crashed (true) or back (false).
func (ln *loopNet) setDown(id int32, down bool) {
	ln.mu.Lock()
	defer ln.mu.Unlock()
	ln.down[id] = down
}

// setDrop sets the rule deciding which messages are lost (nil: none).
func (ln *loopNet) setDrop(drop func(from, to int32, kind string) bool) {
	ln.mu.Lock()
	defer ln.mu.Unlock()
	ln.drop = drop
}

var errUnreachable = fmt.Errorf("loopback: peer unreachable")

// deliver reports whether a kind message from → to gets through.
func (l loopbackPeer) deliver(kind string) error {
	if l.net == nil {
		return nil
	}
	l.net.mu.Lock()
	defer l.net.mu.Unlock()
	if l.net.down[l.from] || l.net.down[l.to.id] || (l.net.drop != nil && l.net.drop(l.from, l.to.id, kind)) {
		return errUnreachable
	}
	return nil
}

func (l loopbackPeer) SubmitCheckpoint(ctx context.Context, in *pb.CheckpointReport, _ ...grpc.CallOption) (*pb.CheckpointAck, error) {
	if err := l.deliver(KindCheckpoint); err != nil {
		return nil, err
	}
	return l.to.SubmitCheckpoint(ctx, in)
}
func (l loopbackPeer) EpochPrePrepare(ctx context.Context, in *pb.PrePrepare, _ ...grpc.CallOption) (*pb.EpochAck, error) {
	if err := l.deliver(KindPrePrepare); err != nil {
		return nil, err
	}
	return l.to.EpochPrePrepare(ctx, in)
}
func (l loopbackPeer) EpochPrepare(ctx context.Context, in *pb.EpochVote, _ ...grpc.CallOption) (*pb.EpochAck, error) {
	if err := l.deliver(KindEpochPrepare); err != nil {
		return nil, err
	}
	return l.to.EpochPrepare(ctx, in)
}
func (l loopbackPeer) EpochCommit(ctx context.Context, in *pb.EpochVote, _ ...grpc.CallOption) (*pb.EpochAck, error) {
	if err := l.deliver(KindEpochCommit); err != nil {
		return nil, err
	}
	return l.to.EpochCommit(ctx, in)
}
func (l loopbackPeer) EpochViewChange(ctx context.Context, in *pb.ViewChange, _ ...grpc.CallOption) (*pb.EpochAck, error) {
	if err := l.deliver(KindViewChange); err != nil {
		return nil, err
	}
	return l.to.EpochViewChange(ctx, in)
}
func (l loopbackPeer) EpochNewView(ctx context.Context, in *pb.NewView, _ ...grpc.CallOption) (*pb.EpochAck, error) {
	if err := l.deliver(KindNewView); err != nil {
		return nil, err
	}
	return l.to.EpochNewView(ctx, in)
}
func (l loopbackPeer) GetEpochRecord(ctx context.Context, in *pb.GetEpochRecordRequest, _ ...grpc.CallOption) (*pb.EpochRecordReply, error) {
	if err := l.deliver(KindEpoch); err != nil {
		return nil, err
	}
	return l.to.GetEpochRecord(ctx, in)
}
func (l loopbackPeer) GetEpochReports(ctx context.Context, in *pb.GetEpochReportsRequest, _ ...grpc.CallOption) (*pb.EpochReports, error) {
	if err := l.deliver("CQ-FETCH"); err != nil {
		return nil, err
	}
	if l.net != nil {
		l.net.mu.Lock()
		l.net.fetches = append(l.net.fetches, cqFetch{from: l.from, to: l.to.id, req: in})
		l.net.mu.Unlock()
	}
	return l.to.GetEpochReports(ctx, in)
}
func (l loopbackPeer) GetInstance(ctx context.Context, in *pb.GetInstanceRequest, _ ...grpc.CallOption) (*pb.InstanceEvidence, error) {
	if err := l.deliver("GET-INSTANCE"); err != nil {
		return nil, err
	}
	return l.to.GetInstance(ctx, in)
}
func (l loopbackPeer) GetProposerMessage(ctx context.Context, in *pb.ProposerMessageRequest, _ ...grpc.CallOption) (*pb.InstanceEvidence, error) {
	if err := l.deliver("GET-PROPOSER-MESSAGE"); err != nil {
		return nil, err
	}
	return l.to.GetProposerMessage(ctx, in)
}
func (l loopbackPeer) GetRequestCommit(ctx context.Context, in *pb.ClientRequest, _ ...grpc.CallOption) (*pb.InstanceEvidence, error) {
	if err := l.deliver("GET-REQUEST-COMMIT"); err != nil {
		return nil, err
	}
	return l.to.GetRequestCommit(ctx, in)
}

func (l loopbackPeer) ProofRequest(ctx context.Context, in *pb.ProofReq, _ ...grpc.CallOption) (*pb.Proof, error) {
	if err := l.deliver(KindProofReq); err != nil {
		return nil, err
	}
	return l.to.ProofRequest(ctx, in)
}
func (l loopbackPeer) GetEvidence(ctx context.Context, in *pb.EvidenceRequest, _ ...grpc.CallOption) (*pb.Proof, error) {
	if err := l.deliver("EVIDENCE-FETCH"); err != nil {
		return nil, err
	}
	return l.to.GetEvidence(ctx, in)
}

// connectLoopback makes every node a loopback peer of every other.
func connectLoopback(nodes []*Node) {
	connectLoopbackNet(nodes, nil)
}

// connectLoopbackNet makes every node a loopback peer of every other over
// net (nil: a perfect network).
func connectLoopbackNet(nodes []*Node, net *loopNet) {
	for _, a := range nodes {
		for _, b := range nodes {
			if a != b {
				a.peers[b.id] = loopbackPeer{from: a.id, to: b, net: net}
			}
		}
	}
}

// waitStable waits until every node's stable epoch is at least e.
func waitStable(t *testing.T, nodes []*Node, e uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		done := true
		for _, nd := range nodes {
			if nd.StableEpochForTest() < e {
				done = false
			}
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			for _, nd := range nodes {
				t.Logf("node %d: stable e=%d", nd.id, nd.StableEpochForTest())
			}
			t.Fatalf("epoch %d did not become stable on every node", e)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The whole §5.1–5.2 path in-process: replicas report the interval to the
// leader, which proposes ER_1; every replica checks it, PREPAREs, COMMITs,
// and adopts the same ES_1 with the certified penalty applied. The leader,
// which held nothing for the interval, recovers it from the certified quorum,
// and a message for a certified instance is stale afterwards.
func TestEpochAgreementCertifiesAcrossReplicas(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	connectLoopback(nodes)
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1)

	want := nodes[0].currentES()
	for _, nd := range nodes {
		if !sameES(nd.currentES(), want) || string(nd.StableDigestForTest()) != string(nodes[0].StableDigestForTest()) {
			t.Fatalf("node %d holds a different ES_1 / d_1 than the leader", nd.id)
		}
		if nd.CertifiedCPForTest(0) != 2 {
			t.Errorf("node %d: cp_0 = %d, want 2", nd.id, nd.CertifiedCPForTest(0))
		}
		if got := nd.CertifiedPenaltiesForTest(); len(got) != 2 || !strings.HasPrefix(got[0], "SQ node 0") {
			t.Errorf("node %d: certified penalties %v, want two SQ penalties on node 0", nd.id, got)
		}
		if nd.EpochCertificateSizeForTest() < nd.cfg.Consensus.Quorum {
			t.Errorf("node %d: epoch certificate has %d COMMITs, want ≥ 2f+1", nd.id, nd.EpochCertificateSizeForTest())
		}
		if w := nd.ReputationWeights("verification"); w[0] >= w[1] {
			t.Errorf("node %d: penalized proposer's weight %v not below node 1's %v", nd.id, w[0], w[1])
		}
	}
	// The CQ's evidence is absorbed just after the epoch turns stable: every
	// node ends with a final status for the interval and p's certified
	// position at 2 — the leader, which held nothing, with PARTIAL.
	certified := func(nd *Node) int64 {
		nd.hist.mu.Lock()
		defer nd.hist.mu.Unlock()
		return nd.hist.proposerLocked(0).certified
	}
	for _, nd := range nodes {
		deadline := time.Now().Add(5 * time.Second)
		for !nd.intervalComplete(0, 1) || certified(nd) != 2 {
			if time.Now().After(deadline) {
				t.Fatalf("node %d: interval (0, 2] not recovered and certified from the CQ", nd.id)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if got := nodes[0].InstanceStatusForTest(0, 1); got != "PARTIAL" {
		t.Errorf("leader's status for (0, 1) after recovery from the CQ = %s, want PARTIAL", got)
	}

	m := clientRequestFor(clientID, clientKey, "r1", "what is the capital of France", config.ModeVerification)
	late := nodes[0].signAccept(config.ModeVerification, m, 1, "byz-1234", nil, want.Epoch)
	if res := nodes[3].recordAccept(late, config.ModeVerification); res != recordStale {
		t.Errorf("a message for a certified instance recorded as %v, want stale", res)
	}
}

// A replica refuses a PRE-PREPARE whose GS_e isn't what the certified
// evidence gives (condition vii), one not signed by the leader, and one whose
// d_{e−1} isn't its latest stable record (condition ii).
func TestPrePrepareConditions(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	build := func(signer *Node, mutate func(er *pb.EpochRecord)) *pb.PrePrepare {
		er := &pb.EpochRecord{
			MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1,
			PrevDigest: nodes[0].StableDigestForTest(), ProposerId: op.p, Cp: op.cp, Reports: op.cq, Gs: next.es.wire().Gs, Totals: next.totals,
		}
		if mutate != nil {
			mutate(er)
		}
		pp := &pb.PrePrepare{MsgType: MsgType(KindPrePrepare, checkpointProtocol), Epoch: 1,
			Digest: recordDigest(er), LeaderId: signer.id, Record: er}
		pp.Signature = crypto.Sign(signer.privKey, prePreparePayload(pp))
		return pp
	}

	cases := map[string]*pb.PrePrepare{
		"inflated GS":    build(nodes[0], func(er *pb.EpochRecord) { er.Gs[0].Pr = 2 }),
		"short CQ":       build(nodes[0], func(er *pb.EpochRecord) { er.Reports = er.Reports[:2] }),
		"wrong d_{e-1}":  build(nodes[0], func(er *pb.EpochRecord) { er.PrevDigest = []byte("not the genesis") }),
		"not the leader": build(nodes[1], nil),
	}
	for name, pp := range cases {
		if err := nodes[2].onPrePrepare(pp); err == nil {
			t.Errorf("%s: PRE-PREPARE accepted", name)
		}
	}
	accepted := func() bool { // whether node 2 holds an accepted PRE-PREPARE for e=1
		nodes[2].epoch.mu.Lock()
		defer nodes[2].epoch.mu.Unlock()
		s := nodes[2].epoch.slots[1]
		return s != nil && s.pp != nil
	}
	if accepted() {
		t.Fatal("a refused PRE-PREPARE must not be accepted")
	}
	if err := nodes[2].onPrePrepare(build(nodes[0], nil)); err != nil {
		t.Fatalf("the honest PRE-PREPARE was refused: %v", err)
	}
	if !accepted() {
		t.Fatal("the honest PRE-PREPARE should be accepted")
	}
}

// The epoch leader holds an operation for the checkpoint grace after its
// 2f+1st report, so late reports can still join the checkpoint quorum — and
// proposes at once when all N reports are in, since there is nothing left to
// wait for.
func TestLeaderWaitsCheckpointGrace(t *testing.T) {
	const grace = 300 * time.Millisecond
	genesis := genesisEpochState([]int32{0, 1, 2, 3})

	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.CheckpointGraceMs = int(grace / time.Millisecond)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	for _, r := range quorumOf(t, nodes, 2, 1, 2, 3).cq {
		if err := nodes[0].acceptReport(r); err != nil {
			t.Fatalf("report from node %d refused: %v", r.ReporterId, err)
		}
	}
	if op := nodes[0].eligibleOperation(genesis); op != nil {
		t.Fatal("with 2f+1 of N reports the leader must wait out the checkpoint grace")
	}
	time.Sleep(grace + 50*time.Millisecond)
	if op := nodes[0].eligibleOperation(genesis); op == nil || len(op.cq) != 3 {
		t.Fatalf("after the grace the 2f+1 reports should be eligible, got %v", op)
	}

	// All N reports in: no grace to wait.
	nodes, clientID, clientKey = ckptCluster(t)
	nodes[0].cfg.Consensus.CheckpointGraceMs = int(grace / time.Millisecond)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ { // the proposer's own record of its (refused) instances
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		holding(t, nodes[0], seq, nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1234", nil, es.Epoch))
		nodes[0].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "round_failed")
	}
	for _, r := range quorumOf(t, nodes, 2, 0, 1, 2, 3).cq {
		if err := nodes[0].acceptReport(r); err != nil {
			t.Fatalf("report from node %d refused: %v", r.ReporterId, err)
		}
	}
	if op := nodes[0].eligibleOperation(genesis); op == nil || len(op.cq) != 4 {
		t.Fatalf("with all N reports in, the operation should be eligible at once, got %v", op)
	}
}

// waitFor polls cond until it holds or fails after within.
func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Reports are multicast: every node — not just the leader — holds them. A
// received report changes no status: a node that lacks an instance stays
// MISSING until the epoch certifying it is stable, and only then takes the
// evidence in.
func TestReportsMulticastToAll(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.CheckpointGraceMs = 1000 // the leader waits for node 3, which has nothing to report
	nodes[0].cfg.Consensus.EpochWaitMs = 10000      // no view change during the test
	connectLoopback(nodes)

	// Proposer 0's wrong ACCEPTs reach nodes 1 and 2 only; node 3 holds nothing.
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		wrong := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1234", nil, es.Epoch)
		holding(t, nodes[0], seq, wrong)
		nodes[0].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "round_failed")
		refuseAs(t, nodes[1], wrong, pb.Status_STATUS_WRONG_ANSWER)
		refuseAs(t, nodes[2], wrong, pb.Status_STATUS_WRONG_ANSWER)
		for _, nd := range nodes[:3] { // the request committed at another proposer: RESOLVED
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
	}
	expireAll(nodes)
	ctx := context.Background()
	for _, nd := range nodes[:3] {
		nd.CheckpointNowForTest(ctx)
	}
	for _, nd := range nodes {
		nd := nd
		waitFor(t, 5*time.Second, fmt.Sprintf("node %d to hold 3 reports", nd.id), func() bool { return nd.ReportsHeldForTest(0, 2) == 3 })
	}
	if got := nodes[3].InstanceStatusForTest(0, 1); got != "MISSING" || nodes[3].StableEpochForTest() != 0 {
		t.Fatalf("node 3 before the epoch: status %s, stable e=%d; received reports must change nothing", got, nodes[3].StableEpochForTest())
	}
	waitStable(t, nodes, 1)
	waitFor(t, 5*time.Second, "node 3 to absorb the certified quorum", func() bool { return nodes[3].InstanceStatusForTest(0, 1) == "PARTIAL" })
	for _, nd := range nodes {
		if nd.ReportMismatchesForTest() != 0 || nd.ViewChangeRequestsForTest() != 0 {
			t.Errorf("node %d: %d report mismatches, %d view-change requests; want none", nd.id, nd.ReportMismatchesForTest(), nd.ViewChangeRequestsForTest())
		}
	}
}

// A replica holding 2f+1 reports starts its epoch progress timer, t_wait +
// t_gc; if no epoch becomes stable before it expires — here the leader, node
// 0, is unreachable — it starts a view change, and not before.
func TestReplicaEpochTimerStartsViewChange(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 200
	nodes[0].cfg.Consensus.CheckpointGraceMs = 100
	connectLoopback(nodes[1:]) // the leader is cut off
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	for _, nd := range nodes[1:] {
		nd := nd
		waitFor(t, 5*time.Second, fmt.Sprintf("node %d to hold 3 reports", nd.id), func() bool { return nd.ReportsHeldForTest(0, 2) == 3 })
		if got := nd.ViewChangeRequestsForTest(); got != 0 {
			t.Fatalf("node %d asked for a view change before t_wait + t_gc", nd.id)
		}
	}
	for _, nd := range nodes[1:] {
		nd := nd
		waitFor(t, 2*time.Second, fmt.Sprintf("node %d to start a view change", nd.id), func() bool { return nd.ViewChangeRequestsForTest() == 1 })
	}
}

// A stable epoch is progress: it stops the timer, so an honest leader never
// triggers a view change.
func TestStableEpochStopsEpochTimer(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 300
	nodes[0].cfg.Consensus.CheckpointGraceMs = 50
	connectLoopback(nodes)
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1)
	time.Sleep(500 * time.Millisecond) // past t_wait + t_gc
	for _, nd := range nodes {
		if got := nd.ViewChangeRequestsForTest(); got != 0 {
			t.Errorf("node %d asked for %d view changes after the epoch was stable", nd.id, got)
		}
	}
}

// A reporter that signs two different reports for one interval — one to the
// leader, another to a replica — is caught when the replica cross-checks the
// leader's checkpoint quorum. What to do about it is still open, so for now
// the PRE-PREPARE is accepted and the mismatch only counted.
func TestReportMismatchDetected(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 10000
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	toReplica := nodes[3].buildReport(0, 2) // what node 3 sent node 2
	if err := nodes[2].acceptReport(toReplica); err != nil {
		t.Fatal(err)
	}
	toLeader := proto.Clone(toReplica).(*pb.CheckpointReport) // what node 3 sent the leader: different evidence, validly signed
	toLeader.Instances[0].Accepts = nil
	toLeader.Signature = crypto.Sign(nodes[3].privKey, reportPayload(toLeader))

	op := quorumOf(t, nodes, 2, 1, 2)
	op.cq = append(op.cq, toLeader)
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1,
		PrevDigest: nodes[0].StableDigestForTest(), ProposerId: op.p, Cp: op.cp, Reports: op.cq, Gs: next.es.wire().Gs, Totals: next.totals}
	pp := &pb.PrePrepare{MsgType: MsgType(KindPrePrepare, checkpointProtocol), Epoch: 1,
		Digest: recordDigest(er), LeaderId: 0, Record: er}
	pp.Signature = crypto.Sign(nodes[0].privKey, prePreparePayload(pp))

	if err := nodes[2].onPrePrepare(pp); err != nil {
		t.Fatalf("PRE-PREPARE refused: %v (a mismatch must not block it yet)", err)
	}
	if got := nodes[2].ReportMismatchesForTest(); got != 1 {
		t.Fatalf("report mismatches = %d, want 1", got)
	}
}

// A record's status is signed by the report that carries it, and a report is
// built once: a status the node updates afterwards changes its local record,
// never the report already built. A reporter that does sign a second report
// differing only in one status is caught by the cross-check as a mismatch.
func TestReportFixesStatusAtBuild(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 10000
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	built := nodes[3].buildReport(0, 2) // node 3 holds PARTIAL for both instances
	nodes[3].setStatus(instanceKey{0, 1}, pb.Status_STATUS_COMMITTED, "")
	if built.Instances[0].Status != pb.Status_STATUS_PARTIAL {
		t.Fatalf("the built report's status changed with the record: %v", built.Instances[0].Status)
	}
	if err := nodes[0].verifyReport(built); err != nil {
		t.Fatalf("the built report no longer verifies: %v", err)
	}

	// Node 3 signs a second report for the same interval: same records, one
	// status differs. Node 2 holds the first; the leader's quorum carries the second.
	second := nodes[3].buildReport(0, 2)
	if second.Instances[0].Status == built.Instances[0].Status {
		t.Fatal("test setup: the second report should carry the updated status")
	}
	if err := nodes[2].acceptReport(built); err != nil {
		t.Fatal(err)
	}
	op := quorumOf(t, nodes, 2, 1, 2)
	op.cq = append(op.cq, second)
	if tot, _ := nodes[2].cachedTotals(op.p, op.cp, cqDigest(op.cq)); tot != nil {
		t.Fatal("a CQ whose D(CQ) is not that of the reports held took the precomputed path")
	}
	nodes[2].checkReportsAgainstCQ(op)
	if got := nodes[2].ReportMismatchesForTest(); got != 1 {
		t.Fatalf("a second report differing only in one status: %d mismatches, want 1", got)
	}
}

// prePrepareFor signs, as leader 0, an E-PRE-PREPARE for epoch 1 certifying
// op with GS_e gs (and op's honest totals).
func prePrepareFor(t *testing.T, nodes []*Node, op *checkpointOp, gs []*pb.NodeCheckpoint) *pb.PrePrepare {
	t.Helper()
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1,
		PrevDigest: nodes[0].StableDigestForTest(), ProposerId: op.p, Cp: op.cp, Reports: op.cq, Gs: gs, Totals: honestTotals(t, nodes, op)}
	pp := &pb.PrePrepare{MsgType: MsgType(KindPrePrepare, checkpointProtocol), Epoch: 1,
		Digest: recordDigest(er), LeaderId: 0, Record: er}
	pp.Signature = crypto.Sign(nodes[0].privKey, prePreparePayload(pp))
	return pp
}

// honestTotals is op's totals as node 0 evaluates them.
func honestTotals(t *testing.T, nodes []*Node, op *checkpointOp) []*pb.NodeTotals {
	t.Helper()
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	return next.totals
}

// A replica holding exactly the reports of the leader's CQ applies its own
// precomputed totals: no report is re-verified, and it derives the same
// GS_e and penalties as the full path. A tampered GS_e is still refused.
// A replica holding a different set takes the full path and also accepts.
func TestPrecomputedTotalsMatchLeaderCQ(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 10000
	wrongAnswerInterval(t, nodes, clientID, clientKey) // f+1 refusals: SQ penalties to evaluate

	op := quorumOf(t, nodes, 2, 1, 2, 3)
	for _, r := range op.cq {
		if err := nodes[2].acceptReport(r); err != nil { // node 2 holds the leader's CQ exactly
			t.Fatal(err)
		}
	}
	for _, r := range op.cq[:2] {
		if err := nodes[1].acceptReport(r); err != nil { // node 1 lacks node 3's report
			t.Fatal(err)
		}
	}
	full, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	if len(full.penalties) == 0 {
		t.Fatal("test setup: the interval should carry penalties")
	}

	dcq := cqDigest(op.cq)
	nodes[2].precomputeTotals(op.p, op.cp)
	if tot, pre := nodes[2].cachedTotals(op.p, op.cp, dcq); tot == nil || !pre { // waits for the evaluation
		t.Fatalf("no precomputed totals for the held reports (pre %v)", pre)
	}

	tampered := full.es.clone()
	nc := tampered.snapshot[1]
	nc.pr += 0.5
	tampered.snapshot[1] = nc
	if err := nodes[2].onPrePrepare(prePrepareFor(t, nodes, op, tampered.wire().Gs)); err == nil || !strings.Contains(err.Error(), "GS_e") {
		t.Fatalf("tampered GS_e on a matching CQ: %v, want a GS_e refusal", err)
	}

	pp := prePrepareFor(t, nodes, op, full.es.wire().Gs)
	before, _ := nodes[2].SigCheckStats()
	if err := nodes[2].onPrePrepare(pp); err != nil {
		t.Fatalf("E-PRE-PREPARE refused on the precomputed path: %v", err)
	}
	if after, _ := nodes[2].SigCheckStats(); after-before != 1 {
		t.Errorf("%d signature checks, want 1 (the leader's)", after-before)
	}
	nodes[2].epoch.mu.Lock()
	got := nodes[2].epoch.slots[1].next
	nodes[2].epoch.mu.Unlock()
	if !bytes.Equal(gsBytes(got.es.wire().Gs), gsBytes(full.es.wire().Gs)) || len(got.penalties) != len(full.penalties) {
		t.Fatalf("precomputed path: %d penalties and GS_e %v, full path: %d and %v", len(got.penalties), got.es.wire().Gs, len(full.penalties), full.es.wire().Gs)
	}
	for i := range got.penalties {
		if !proto.Equal(got.penalties[i], full.penalties[i]) {
			t.Fatalf("penalty %d: %v, full path %v", i, got.penalties[i], full.penalties[i])
		}
	}

	if err := nodes[1].onPrePrepare(pp); err != nil {
		t.Fatalf("E-PRE-PREPARE refused on the full path: %v", err)
	}
	for _, c := range []struct {
		nd         *Node
		match, pre bool
	}{{nodes[2], true, true}, {nodes[1], false, false}} {
		c.nd.etel.mu.Lock()
		r := c.nd.etel.byEpoch[1]
		c.nd.etel.mu.Unlock()
		if r == nil || !r.CQDigestChecked || r.CQDigestMatch != c.match || r.TotalsPrecomputed != c.pre {
			t.Errorf("node %d telemetry: %+v, want match %v precomputed %v", c.nd.id, r, c.match, c.pre)
		}
	}
	if got := nodes[1].ReportMismatchesForTest(); got != 0 {
		t.Errorf("node 1: %d report mismatches, want 0 (it lacks a report, none differs)", got)
	}
}

// A node stores its own report without verifying it (it built and signed it);
// the same report arriving from the network is verified like any other.
func TestOwnReportNotVerified(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	own := nodes[1].buildReport(0, 2)
	before, _ := nodes[1].SigCheckStats()
	nodes[1].multicastProposerCP(own) // no peers connected: stored here only
	if after, _ := nodes[1].SigCheckStats(); after != before {
		t.Errorf("storing its own report ran %d signature checks, want 0", after-before)
	}
	if got := nodes[1].ReportsHeldForTest(0, 2); got != 1 {
		t.Fatalf("own report not stored: %d held", got)
	}

	forged := proto.Clone(own).(*pb.CheckpointReport) // claims node 1, signed by someone else
	forged.Instances[0].Accepts = nil
	forged.Signature = crypto.Sign(nodes[2].privKey, reportPayload(forged))
	if err := nodes[2].acceptReport(forged); err == nil {
		t.Fatal("a report claiming another reporter was accepted without its signature")
	}
}

// A report for an interval already certified here is acked and dropped
// before its signature is checked; one past the next interval is refused,
// also unchecked.
func TestOldReportDroppedUnverified(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)

	old := nodes[1].buildReport(0, 2)
	old.Cp = 0 // at or below p's certified cp (0 at genesis): already certified
	old.Signature = []byte("garbage")
	later := proto.Clone(old).(*pb.CheckpointReport)
	later.Cp = 4 // past the next interval (cp 2)

	before, _ := nodes[2].SigCheckStats()
	if err := nodes[2].acceptReport(old); err != nil {
		t.Fatalf("report for a certified interval: %v, want an ack", err)
	}
	if err := nodes[2].acceptReport(later); err == nil || !strings.Contains(err.Error(), "past proposer") {
		t.Fatalf("report past the next interval: %v, want a refusal", err)
	}
	if after, _ := nodes[2].SigCheckStats(); after != before {
		t.Errorf("%d signature checks, want 0", after-before)
	}
	if got := nodes[2].ReportsHeldForTest(0, 0) + nodes[2].ReportsHeldForTest(0, 4); got != 0 {
		t.Errorf("%d reports stored, want 0", got)
	}
}

// committedInterval has proposer 0 commit seqs 1 and 2 as verification
// instances, held by nodes 0–2 (each holds the ACCEPT and applied the
// COMMIT); node 3 is kept in the dark. It returns the client requests.
func committedInterval(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey) []*pb.ClientRequest {
	t.Helper()
	es := nodes[0].currentES()
	var ms []*pb.ClientRequest
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		accept := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "Paris", nil, es.Epoch, nil)
		c := verificationCommit(nodes, accept)
		for _, nd := range nodes[:3] {
			holding(t, nd, seq, accept)
			if ok, err := nd.applyCommit(c, m); !ok {
				t.Fatalf("node %d: COMMIT of seq %d not applied: %v", nd.id, seq, err)
			}
		}
		ms = append(ms, m)
	}
	return ms
}

// stableOp is op as stabilizeLocked hands it to absorbCertified: with what
// nd's own evaluation of it found.
func stableOp(t *testing.T, nd *Node, op *checkpointOp) *checkpointOp {
	t.Helper()
	next, err := nd.nextEpoch(nd.es.clone(), nd.rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	out := cloneOp(op)
	out.instances = next.instances
	return out
}

// absorbCertified folds the certified quorum into the history from the
// interval's evaluation, verifying nothing again: a node holding everything
// runs no signature check and is left as it was; a node kept in the dark ends
// with every message, the COMMIT applied and the request applied.
func TestAbsorbCertifiedFoldsCQ(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	ms := committedInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 0, 1, 2)

	holder := nodes[1]
	hop := stableOp(t, holder, op)
	before := []*pb.InstanceEvidence{holder.InstanceEvidenceForTest(0, 1), holder.InstanceEvidenceForTest(0, 2)}
	c0, _ := holder.SigCheckStats()
	holder.absorbCertified(hop)
	if c1, _ := holder.SigCheckStats(); c1 != c0 {
		t.Errorf("node holding everything: %d signature checks, want 0", c1-c0)
	}
	for i, seq := range []int64{1, 2} {
		if !proto.Equal(holder.InstanceEvidenceForTest(0, seq), before[i]) {
			t.Errorf("node holding everything: record of seq %d changed", seq)
		}
	}

	victim := nodes[3]
	vop := stableOp(t, victim, op)
	c0, _ = victim.SigCheckStats()
	victim.absorbCertified(vop)
	if c1, _ := victim.SigCheckStats(); c1 != c0 {
		t.Errorf("in-dark node: %d signature checks, want 0 (all in the evaluation memo)", c1-c0)
	}
	for i, seq := range []int64{1, 2} {
		if got := victim.InstanceStatusForTest(0, seq); got != "COMMITTED" {
			t.Errorf("in-dark node, seq %d: %s, want COMMITTED", seq, got)
		}
		if ev := victim.InstanceEvidenceForTest(0, seq); ev == nil || len(ev.Accepts) != 1 || len(ev.Commits) != 1 {
			t.Errorf("in-dark node, seq %d: want the ACCEPT and the COMMIT held, got %v", seq, ev)
		}
		if !victim.requestApplied(ms[i]) {
			t.Errorf("in-dark node, seq %d: request not applied", seq)
		}
	}
	victim.hist.mu.Lock()
	certified := victim.hist.proposerLocked(0).certified
	victim.hist.mu.Unlock()
	if certified != 2 {
		t.Errorf("in-dark node: history's certified position %d, want 2", certified)
	}
}

// An aborted instance a node still holds UNRESOLVED (it never learned where
// its request committed) is RESOLVED, with status PARTIAL, once a certified
// checkpoint covers it — and its request is still not applied there: only a
// COMMIT applies a request.
func TestCertifiedSequenceIsResolved(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	es := nodes[0].currentES()
	var ms []*pb.ClientRequest
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		wrong := nodes[0].signAccept(config.ModeVerification, m, seq, "byz-1234", nil, es.Epoch)
		holding(t, nodes[0], seq, wrong)
		nodes[0].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "round_failed")
		refuseAs(t, nodes[1], wrong, pb.Status_STATUS_WRONG_ANSWER)
		refuseAs(t, nodes[2], wrong, pb.Status_STATUS_WRONG_ANSWER)
		holding(t, nodes[3], seq, wrong)
		nodes[3].setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
		for _, nd := range nodes[:3] { // committed at another proposer: nodes 0–2 know, node 3 doesn't
			nd.recordClientTimestamp(m.ClientId, m.Timestamp)
		}
		ms = append(ms, m)
	}
	op := quorumOf(t, nodes, 2, 0, 1, 2)
	behind := nodes[3]
	if got := behind.ResolutionForTest(0, 1); got != "UNRESOLVED" {
		t.Fatalf("before certification: %s, want UNRESOLVED", got)
	}
	behind.absorbCertified(stableOp(t, behind, op))
	for i, seq := range []int64{1, 2} {
		if got := behind.ResolutionForTest(0, seq); got != "RESOLVED" {
			t.Errorf("seq %d after certification: %s, want RESOLVED", seq, got)
		}
		if got := behind.InstanceStatusForTest(0, seq); got != "PARTIAL" {
			t.Errorf("seq %d after certification: status %s, want PARTIAL", seq, got)
		}
		if behind.requestApplied(ms[i]) {
			t.Errorf("seq %d: request marked applied without its COMMIT", seq)
		}
	}
}

// A node that saw nothing of an aborted instance ends, once its interval is
// certified, with the whole record the quorum carries — every attempt's
// ACCEPT, the record at the latest attempt, the earlier one in previous — and
// status PARTIAL ("fetched_only"), without a signature check.
func TestAbsorbCertifiedFoldsEveryAttempt(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, fmt.Sprintf("r%d", seq), "what is the capital of France", config.ModeVerification)
		a1 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "byz-1", nil, es.Epoch, nil)
		a2 := nodes[0].signAcceptAt(config.ModeVerification, m, seq, 2, "byz-2", nil, es.Epoch, nil)
		for _, nd := range nodes[:3] { // nodes 0–2 saw both attempts; node 3 nothing
			holding(t, nd, seq, a1)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			holding(t, nd, seq, a2)
			nd.setStatus(instanceKey{0, seq}, pb.Status_STATUS_PARTIAL, "no_response")
			nd.recordClientTimestamp(m.ClientId, m.Timestamp) // committed at another proposer: RESOLVED
		}
	}
	op := quorumOf(t, nodes, 2, 0, 1, 2)
	victim := nodes[3]
	vop := stableOp(t, victim, op)
	c0, _ := victim.SigCheckStats()
	victim.absorbCertified(vop)
	if c1, _ := victim.SigCheckStats(); c1 != c0 {
		t.Errorf("%d signature checks, want 0", c1-c0)
	}
	for _, seq := range []int64{1, 2} {
		ev := victim.InstanceEvidenceForTest(0, seq)
		if ev == nil || len(ev.Accepts) != 2 || ev.Attempt != 2 || len(ev.Previous) != 1 || ev.Previous[0].Attempt != 1 {
			t.Fatalf("seq %d: want both attempts' ACCEPTs, the record at attempt 2 and attempt 1 in previous, got %v", seq, ev)
		}
		if got := victim.InstanceStatusForTest(0, seq); got != "PARTIAL" {
			t.Errorf("seq %d: status %s, want PARTIAL", seq, got)
		}
		if got := ev.Detail; got != "fetched_only" {
			t.Errorf("seq %d: detail %q, want fetched_only", seq, got)
		}
	}
}
