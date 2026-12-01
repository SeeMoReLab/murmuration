package node

import (
	"bytes"
	"context"
	"testing"
	"time"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// refPrePrepare signs, as leader 0, an E-PRE-PREPARE for epoch 1 whose record
// names op's CQ by reference, after mutate (nil: none) edits the record.
func refPrePrepare(t *testing.T, nodes []*Node, op *checkpointOp, gs []*pb.NodeCheckpoint, mutate func(er *pb.EpochRecord)) *pb.PrePrepare {
	t.Helper()
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1,
		PrevDigest: nodes[0].StableDigestForTest(), ProposerId: op.p, Cp: op.cp, Cq: reportRefs(op.cq), Gs: gs, Totals: honestTotals(t, nodes, op)}
	if mutate != nil {
		mutate(er)
	}
	pp := &pb.PrePrepare{MsgType: MsgType(KindPrePrepare, checkpointProtocol), Epoch: 1,
		Digest: recordDigest(er), LeaderId: 0, Record: er}
	pp.Signature = crypto.Sign(nodes[0].privKey, prePreparePayload(pp))
	return pp
}

// acceptedCQ returns the CQ of the E-PRE-PREPARE nd accepted for epoch e, or nil.
func acceptedCQ(nd *Node, e uint64) []*pb.CheckpointReport {
	nd.epoch.mu.Lock()
	defer nd.epoch.mu.Unlock()
	if s := nd.epoch.slots[e]; s != nil && s.pp != nil {
		return s.cq
	}
	return nil
}

// cqSetup is an interval of proposer 0 reported by nodes 1–3 (CQ op), the
// GS_e it gives, and a loopback network logging CQ fetches.
func cqSetup(t *testing.T) ([]*Node, *checkpointOp, []*pb.NodeCheckpoint, *loopNet) {
	t.Helper()
	nodes, clientID, clientKey := ckptCluster(t)
	for _, nd := range nodes {
		nd.cfg.Consensus.EpochWaitMs = 10000 // no view change while a test waits
	}
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	net := newLoopNet()
	connectLoopbackNet(nodes, net)
	return nodes, op, next.es.wire().Gs, net
}

// hold makes nd store reports as if their reporters had sent them.
func hold(t *testing.T, nd *Node, reports ...*pb.CheckpointReport) {
	t.Helper()
	for _, r := range reports {
		if err := nd.acceptReport(r); err != nil {
			t.Fatal(err)
		}
	}
}

// The E-PRE-PREPARE names its CQ by reference — smaller than one report — and
// a replica holding every report fills it in from them: no fetch, and the
// CQ it keeps is the very reports it stored.
func TestPrePrepareByReferenceFillsFromHeldReports(t *testing.T) {
	nodes, op, gs, net := cqSetup(t)
	hold(t, nodes[2], op.cq...)
	pp := refPrePrepare(t, nodes, op, gs, nil)
	if len(pp.Record.Reports) != 0 || proto.Size(pp) >= proto.Size(op.cq[0]) {
		t.Fatalf("E-PRE-PREPARE is %d B with %d reports; want no report, smaller than one report (%d B)",
			proto.Size(pp), len(pp.Record.Reports), proto.Size(op.cq[0]))
	}
	if err := nodes[2].onPrePrepare(pp); err != nil {
		t.Fatal(err)
	}
	cq := acceptedCQ(nodes[2], 1)
	if cq == nil {
		t.Fatal("not accepted at once although every report is held")
	}
	if got := net.fetchLog(); len(got) != 0 {
		t.Fatalf("%d fetches, want none", len(got))
	}
	held := nodes[2].heldReports(op.p, op.cp)
	for _, r := range cq {
		if held[r.ReporterId] != r {
			t.Errorf("reporter %d: the kept CQ is not the stored report", r.ReporterId)
		}
	}
}

// A replica missing one report asks for that report alone — the leader
// first, then the other peers — and accepts once it is in; the fetched report
// is not added to its store. (The leader here holds no report, so it doesn't
// run the epoch itself.)
func TestPrePrepareFetchesOnlyMissingReport(t *testing.T) {
	nodes, op, gs, net := cqSetup(t)
	hold(t, nodes[2], op.cq...)
	hold(t, nodes[1], op.cq[0], op.cq[1]) // lacks node 3's
	if err := nodes[1].onPrePrepare(refPrePrepare(t, nodes, op, gs, nil)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "node 1 to accept", func() bool { return acceptedCQ(nodes[1], 1) != nil })
	got := net.fetchLog()
	if len(got) == 0 || got[0].to != 0 {
		t.Fatalf("fetches %+v, want the leader asked first", got)
	}
	for _, f := range got {
		if f.from != 1 || len(f.req.Refs) != 1 || f.req.Refs[0].ReporterId != 3 {
			t.Fatalf("fetch %+v (refs %v), want node 1 asking for node 3's report only", f, f.req.Refs)
		}
	}
	if n := nodes[1].ReportsHeldForTest(op.p, op.cp); n != 2 {
		t.Errorf("node 1 stores %d reports, want 2 (a fetched report is not stored as received)", n)
	}
	nodes[1].etel.mu.Lock()
	fetched := nodes[1].etel.byEpoch[1].CQFetched
	nodes[1].etel.mu.Unlock()
	if fetched != 1 {
		t.Errorf("telemetry: %d reports fetched, want 1", fetched)
	}
}

// A record whose refs name a short, unsorted or foreign quorum, or the wrong
// interval, is refused on the refs alone, before any report is fetched; one
// whose refs were altered after signing does not match d_e.
func TestRecordShapeRefusedBeforeFetch(t *testing.T) {
	nodes, op, gs, net := cqSetup(t)
	cases := map[string]func(er *pb.EpochRecord){
		"short CQ":          func(er *pb.EpochRecord) { er.Cq = er.Cq[:2] },
		"repeated reporter": func(er *pb.EpochRecord) { er.Cq[2] = er.Cq[1] },
		"foreign reporter":  func(er *pb.EpochRecord) { er.Cq[2] = &pb.ReportRef{ReporterId: 9, Digest: er.Cq[2].Digest} },
		"wrong interval":    func(er *pb.EpochRecord) { er.Cp = 4 },
	}
	for name, mutate := range cases {
		if err := nodes[1].onPrePrepare(refPrePrepare(t, nodes, op, gs, mutate)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	pp := refPrePrepare(t, nodes, op, gs, nil)
	pp.Record.Cq[0] = &pb.ReportRef{ReporterId: 1, Digest: crypto.HashFields([]byte("another report"))}
	if err := nodes[1].onPrePrepare(pp); err == nil {
		t.Error("refs altered after signing: accepted")
	}
	if got := net.fetchLog(); len(got) != 0 {
		t.Fatalf("%d fetches for refused records, want none", len(got))
	}
}

// lyingPeer answers GetEpochReports with a report other than the one asked for.
type lyingPeer struct {
	loopbackPeer
	wrong *pb.CheckpointReport
}

func (l lyingPeer) GetEpochReports(context.Context, *pb.GetEpochReportsRequest, ...grpc.CallOption) (*pb.EpochReports, error) {
	return &pb.EpochReports{Reports: []*pb.CheckpointReport{l.wrong}}, nil
}

// A report a peer returns that is not the one its ref names is ignored; the
// next peer supplies the right one.
func TestFetchSkipsWrongReport(t *testing.T) {
	nodes, op, gs, _ := cqSetup(t)
	hold(t, nodes[2], op.cq...)
	hold(t, nodes[1], op.cq[0], op.cq[1])
	other := nodes[3].BuildReportForTest(0, 2) // node 3's report, but not the one in the CQ: rebuilt and re-signed
	other.Instances[0].Detail = "rebuilt"
	other.Signature = crypto.Sign(nodes[3].privKey, reportPayload(other))
	nodes[1].peers[0] = lyingPeer{loopbackPeer: nodes[1].peers[0].(loopbackPeer), wrong: other}
	if err := nodes[1].onPrePrepare(refPrePrepare(t, nodes, op, gs, nil)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "node 1 to accept", func() bool { return acceptedCQ(nodes[1], 1) != nil })
	if r := acceptedCQ(nodes[1], 1)[2]; !bytes.Equal(reportDigest(r), reportDigest(op.cq[2])) {
		t.Fatal("the CQ was filled in with the wrong report")
	}
}

// A reporter that sent the leader one report and a replica another: the
// replica fetches that reporter's report alone, accepts the leader's CQ,
// counts one mismatch, and still stores the report it was sent. A replica
// holding the leader's version fetches nothing. (Node 1 stands in for the
// leader's holdings, so the leader doesn't run the epoch itself.)
func TestEquivocatingReporterFetchedAlone(t *testing.T) {
	nodes, _, _, net := cqSetup(t)
	toReplica := nodes[3].BuildReportForTest(0, 2)
	toLeader := proto.Clone(toReplica).(*pb.CheckpointReport)
	toLeader.Instances[0].Detail = "for the leader"
	toLeader.Signature = crypto.Sign(nodes[3].privKey, reportPayload(toLeader))
	op := quorumOf(t, nodes, 2, 1, 2)
	op.cq = append(op.cq, toLeader)
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	pp := refPrePrepare(t, nodes, op, next.es.wire().Gs, nil)
	hold(t, nodes[2], op.cq[0], op.cq[1], toReplica)
	hold(t, nodes[1], op.cq...)

	if err := nodes[1].onPrePrepare(pp); err != nil || acceptedCQ(nodes[1], 1) == nil {
		t.Fatalf("node 1, holding the leader's version: not accepted at once (%v)", err)
	}
	if err := nodes[2].onPrePrepare(pp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "node 2 to accept", func() bool { return acceptedCQ(nodes[2], 1) != nil })
	got := net.fetchLog()
	if len(got) == 0 {
		t.Fatal("node 2 fetched nothing")
	}
	for _, f := range got {
		if f.from != 2 || len(f.req.Refs) != 1 || f.req.Refs[0].ReporterId != 3 {
			t.Fatalf("fetch %+v (refs %v), want node 2 asking for node 3's report only", f, f.req.Refs)
		}
	}
	if m := nodes[2].ReportMismatchesForTest(); m != 1 {
		t.Errorf("node 2: %d report mismatches, want 1", m)
	}
	if r := nodes[2].heldReports(0, 2)[3]; !bytes.Equal(reportDigest(r), reportDigest(toReplica)) {
		t.Error("node 2 no longer stores the report node 3 sent it")
	}
	if r := acceptedCQ(nodes[2], 1)[2]; !bytes.Equal(reportDigest(r), reportDigest(toLeader)) {
		t.Error("node 2's CQ does not hold the leader's version")
	}
}

// A node that missed an epoch and most of its reports catches up from a
// certificate in reference form: it holds no evaluation of that CQ, so it
// adopts the record's totals, fetching no report, and ends with the same
// epoch state; it moves its certified position once the COMMITs it lacks are
// asked for. Kept certificates and VIEW-CHANGEs carry no report.
func TestCatchUpFetchesCQ(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	for _, nd := range nodes {
		nd.cfg.Consensus.EpochWaitMs = 10000
	}
	net := newLoopNet()
	net.setDrop(func(_, to int32, kind string) bool {
		return to == 3 && (kind == KindCheckpoint || kind == KindPrePrepare || kind == KindEpochPrepare || kind == KindEpochCommit)
	})
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(context.Background())
	}
	waitStable(t, nodes[:3], 1)
	if nodes[3].StableEpochForTest() != 0 || nodes[3].ReportsHeldForTest(0, 2) != 1 {
		t.Fatalf("test setup: node 3 at e=%d holding %d reports, want e=0 and its own only",
			nodes[3].StableEpochForTest(), nodes[3].ReportsHeldForTest(0, 2))
	}

	nodes[3].catchUpTo(1, nil)
	if nodes[3].StableEpochForTest() != 1 || !sameES(nodes[3].currentES(), nodes[0].currentES()) ||
		!bytes.Equal(nodes[3].StableDigestForTest(), nodes[0].StableDigestForTest()) {
		t.Fatalf("node 3 did not catch up to the cluster's e=1 (stable %d)", nodes[3].StableEpochForTest())
	}
	fetched := 0
	for _, f := range net.fetchLog() {
		if f.from == 3 {
			fetched += len(f.req.Refs)
		}
	}
	if fetched != 0 {
		t.Errorf("node 3 asked for %d reports, want 0 (adopted from the record's totals)", fetched)
	}
	waitFor(t, 5*time.Second, "node 3's certified position", func() bool {
		nodes[3].hist.mu.Lock()
		defer nodes[3].hist.mu.Unlock()
		return nodes[3].hist.proposerLocked(0).certified == 2
	})

	reportSize := 0 // one report of the CQ
	nodes[0].epoch.mu.Lock()
	reportSize = proto.Size(nodes[0].epoch.cqs[1][0])
	nodes[0].epoch.mu.Unlock()
	withoutTotals := func(c *pb.EpochCertificate) int { // the certificate's size less its record's totals
		return proto.Size(c) - proto.Size(&pb.EpochRecord{Totals: c.GetRecord().GetTotals()})
	}
	for _, nd := range nodes {
		nd.epoch.mu.Lock()
		c, cq := nd.epoch.certs[1], nd.epoch.cqs[1]
		nd.epoch.mu.Unlock()
		wantCQ := len(c.Record.Cq) // replayed: the CQ is kept
		if nd.id == 3 {
			wantCQ = 0 // adopted from totals: no CQ held
		}
		if len(c.Record.Reports) != 0 || len(cq) != wantCQ || withoutTotals(c) >= reportSize {
			t.Errorf("node %d: kept certificate %d B with %d reports, CQ %d reports", nd.id, proto.Size(c), len(c.Record.Reports), len(cq))
		}
	}
	nodes[1].startViewChange(nodes[1].ViewForTest()+1, "test")
	nodes[1].epoch.mu.Lock()
	vc := nodes[1].epoch.vcs[nodes[1].epoch.vcTarget][1]
	nodes[1].epoch.mu.Unlock()
	if vc == nil || len(vc.Ec.Record.Reports) != 0 || proto.Size(vc)-proto.Size(&pb.EpochRecord{Totals: vc.Ec.Record.Totals}) >= reportSize {
		t.Errorf("VIEW-CHANGE carries reports or is larger than one report (%d B)", proto.Size(vc))
	}
}
