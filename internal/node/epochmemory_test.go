package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// committedSeqs has proposer 0 commit seqs from..to as verification
// instances held by nodes 0–2 (node 3 in the dark), like committedInterval.
func committedSeqs(t *testing.T, nodes []*Node, clientID string, clientKey ed25519.PrivateKey, from, to int64) []*pb.ClientRequest {
	t.Helper()
	es := nodes[0].currentES()
	var ms []*pb.ClientRequest
	for seq := from; seq <= to; seq++ {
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

// certifiedPos is p's certified position in nd's history.
func certifiedPos(nd *Node, p int32) int64 {
	nd.hist.mu.Lock()
	defer nd.hist.mu.Unlock()
	return nd.hist.proposerLocked(p).certified
}

// The epoch's totals are in the record: d_e covers them, recordHeader keeps
// them, and a replica refuses a record whose totals are wrong or missing.
func TestRecordTotalsInDigest(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	next, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.totals) != len(nodes) {
		t.Fatalf("totals of %d nodes, want %d", len(next.totals), len(nodes))
	}
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1, PrevDigest: nodes[0].StableDigestForTest(),
		ProposerId: op.p, Cp: op.cp, Cq: reportRefs(op.cq), Gs: next.es.wire().Gs, Totals: next.totals}
	tampered := proto.Clone(er).(*pb.EpochRecord)
	tampered.Totals[1].Xp++
	if bytes.Equal(recordDigest(er), recordDigest(tampered)) {
		t.Error("d_e does not cover the totals")
	}
	if hdr := recordHeader(er, er.Cq); totalsBytes(hdr.Totals) == nil || !bytes.Equal(totalsBytes(hdr.Totals), totalsBytes(er.Totals)) {
		t.Error("recordHeader drops the totals")
	}

	build := func(mutate func(er *pb.EpochRecord)) *pb.PrePrepare {
		r := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 1, PrevDigest: nodes[0].StableDigestForTest(),
			ProposerId: op.p, Cp: op.cp, Reports: op.cq, Gs: next.es.wire().Gs, Totals: next.totals}
		mutate(r)
		return signedPrePrepare(nodes[0], r)
	}
	for name, mutate := range map[string]func(er *pb.EpochRecord){
		"wrong totals":   func(er *pb.EpochRecord) { er.Totals = proto.Clone(tampered).(*pb.EpochRecord).Totals },
		"missing totals": func(er *pb.EpochRecord) { er.Totals = nil },
	} {
		if err := nodes[2].onPrePrepare(build(mutate)); err == nil || !strings.Contains(err.Error(), "totals") {
			t.Errorf("%s: E-PRE-PREPARE not refused for its totals (err %v)", name, err)
		}
	}
	if err := nodes[2].onPrePrepare(build(func(*pb.EpochRecord) {})); err != nil {
		t.Errorf("the honest record was refused: %v", err)
	}
}

// signedPrePrepare signs er as leader 0's E-PRE-PREPARE of view 0.
func signedPrePrepare(leader *Node, er *pb.EpochRecord) *pb.PrePrepare {
	pp := &pb.PrePrepare{MsgType: MsgType(KindPrePrepare, checkpointProtocol), Epoch: er.Epoch,
		Digest: recordDigest(er), LeaderId: leader.id, Record: er}
	pp.Signature = crypto.Sign(leader.privKey, prePreparePayload(pp))
	return pp
}

// A node that missed an epoch and holds none of its CQ adopts it from the
// record's totals — the same epoch state as the voters — and fetches the
// COMMITs it lacks (with m and the verification answer): its requests are
// applied and it can answer the client with its own REPLY.
func TestAdoptFromTotalsFetchesCommit(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	for _, nd := range nodes {
		nd.cfg.Consensus.EpochWaitMs = 10000
	}
	net := newLoopNet()
	net.setDrop(func(_, to int32, kind string) bool {
		return to == 3 && (kind == KindCheckpoint || kind == KindPrePrepare || kind == KindEpochPrepare || kind == KindEpochCommit)
	})
	connectLoopbackNet(nodes, net)
	ms := committedInterval(t, nodes, clientID, clientKey)
	for _, nd := range nodes[:3] {
		nd.CheckpointNowForTest(context.Background())
	}
	waitStable(t, nodes[:3], 1)

	nodes[3].catchUpTo(1, nil)
	if nodes[3].StableEpochForTest() != 1 || !sameES(nodes[3].currentES(), nodes[0].currentES()) {
		t.Fatalf("node 3 did not adopt e=1 (stable %d)", nodes[3].StableEpochForTest())
	}
	waitFor(t, 5*time.Second, "node 3's certified position", func() bool { return certifiedPos(nodes[3], 0) == 2 })
	for i, m := range ms {
		if !nodes[3].requestApplied(m) {
			t.Errorf("seq %d: request not applied on node 3", i+1)
		}
	}
	resp, err := nodes[3].replicaReply(context.Background(), ms[0])
	if err != nil || resp.Answer != "Paris" {
		t.Fatalf("node 3's REPLY from the fetched COMMIT: %v (answer %q)", err, resp.GetAnswer())
	}
}

// A node more than T (memory.window) epochs behind, whose next epoch's
// certificate no peer keeps any more, skips ahead from the peers' last T
// certificates: the same epoch state, digest and reputation series as the
// cluster, every proposer's certified position moved. Certificates and CQs
// older than the windows are pruned.
func TestSkipAheadFromLastCertificates(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Memory.Window = 2 // the nodes share one config: T = 2, W = 2
	for _, nd := range nodes {
		nd.cfg.Consensus.EpochWaitMs = 10000
		nd.rep = newReputationTable(nd.cfg.Reputation, nd.cfg.Memory.Epochs())
	}
	net := newLoopNet()
	net.setDrop(func(_, to int32, kind string) bool {
		return to == 3 && (kind == KindCheckpoint || kind == KindPrePrepare || kind == KindEpochPrepare || kind == KindEpochCommit)
	})
	connectLoopbackNet(nodes, net)
	committedSeqs(t, nodes, clientID, clientKey, 1, 6)
	for e := uint64(1); e <= 3; e++ {
		for _, nd := range nodes[:3] {
			nd.CheckpointNowForTest(context.Background())
		}
		waitStable(t, nodes[:3], e)
	}
	nodes[0].epoch.mu.Lock()
	_, cert1 := nodes[0].epoch.certs[1]
	_, cq1 := nodes[0].epoch.cqs[1]
	kept := len(nodes[0].epoch.certs)
	nodes[0].epoch.mu.Unlock()
	if cert1 || cq1 || kept != 2 {
		t.Errorf("node 0 at e=3 keeps e=1's certificate %v / CQ %v, %d certificates; want the last 2 only", cert1, cq1, kept)
	}

	nodes[3].catchUpTo(3, nil)
	if nodes[3].StableEpochForTest() != 3 || !sameES(nodes[3].currentES(), nodes[0].currentES()) ||
		!bytes.Equal(nodes[3].StableDigestForTest(), nodes[0].StableDigestForTest()) {
		t.Fatalf("node 3 did not skip ahead to the cluster's e=3 (stable %d)", nodes[3].StableEpochForTest())
	}
	for _, id := range nodes[0].clusterNodeIDs() {
		if nodes[3].rep.prScore(id) != nodes[0].rep.prScore(id) {
			t.Errorf("node %d: PR %v on node 3, %v on node 0", id, nodes[3].rep.prScore(id), nodes[0].rep.prScore(id))
		}
		for _, f := range applicationFamilies {
			if nodes[3].rep.sqScore(f, id) != nodes[0].rep.sqScore(f, id) {
				t.Errorf("node %d %s: SQ differs after skip-ahead", id, f)
			}
		}
	}
	if got := certifiedPos(nodes[3], 0); got != 6 {
		t.Errorf("node 3's certified position for proposer 0: %d, want 6", got)
	}
}

// A certified instance is kept whole for W stable epochs, then shrunk to what
// a replica REPLY needs: m, the COMMIT and the verification answer; its
// per-sequence history entry is handed off first and its kept evidence
// dropped. The REPLY, GetInstance and GetRequestCommit still work. An
// instance with no COMMIT here is dropped.
func TestShrinkCertified(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nd := nodes[1]
	if err := nd.OpenSequenceHistory(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer nd.CloseSequenceHistory()
	ms := committedInterval(t, nodes, clientID, clientKey)
	key := instanceKey{0, 1}
	nd.ckpt.mu.Lock()
	nd.ckpt.evidence.msgs = map[instanceKey]map[string]any{key: {"d": struct{}{}}}
	nd.ckpt.mu.Unlock()

	nd.moveCertifiedTo(0, 2, 1)
	nd.shrinkCertified(2) // 1 + W > 2: kept whole
	if ev := nd.InstanceEvidenceForTest(0, 1); len(ev.GetAccepts()) != 1 {
		t.Fatalf("shrunk before W epochs: %v", ev)
	}
	nd.shrinkCertified(3)
	for seq := int64(1); seq <= 2; seq++ {
		ev := nd.InstanceEvidenceForTest(0, seq)
		if ev == nil || len(ev.Accepts)+len(ev.Prepares)+len(ev.Ranks) != 0 || len(ev.Commits) != 1 || ev.ClientRequest == nil {
			t.Errorf("seq %d not shrunk to m + COMMIT: %v", seq, ev)
		}
	}
	nd.shist.mu.Lock()
	pending := nd.shist.pending[key]
	nd.shist.mu.Unlock()
	if pending {
		t.Error("the per-sequence history entry was not handed off before shrinking")
	}
	nd.ckpt.mu.Lock()
	_, kept := nd.ckpt.evidence.msgs[key]
	nd.ckpt.mu.Unlock()
	if kept {
		t.Error("kept evidence of a shrunk instance not dropped")
	}
	resp, err := nd.replicaReply(context.Background(), ms[0])
	if err != nil || resp.Answer != "Paris" {
		t.Fatalf("REPLY from a shrunk record: %v (answer %q)", err, resp.GetAnswer())
	}
	if ev, _ := nd.GetInstance(context.Background(), &pb.GetInstanceRequest{ProposerId: 0, SeqNum: 1}); len(ev.GetCommits()) != 1 {
		t.Error("GetInstance of a shrunk record has no COMMIT")
	}
	if ev, _ := nd.GetRequestCommit(context.Background(), ms[1]); len(ev.GetCommits()) != 1 {
		t.Error("GetRequestCommit of a shrunk record has no COMMIT")
	}

	aborted, cid2, key2 := ckptCluster(t)
	wrongAnswerInterval(t, aborted, cid2, key2)
	a := aborted[1]
	a.moveCertifiedTo(0, 2, 1)
	a.shrinkCertified(3)
	if ev := a.InstanceEvidenceForTest(0, 1); ev != nil {
		t.Errorf("an aborted certified instance is still held: %v", ev)
	}
	m := clientRequestFor(cid2, key2, "r1", "what is the capital of France", config.ModeVerification)
	if _, err := a.replicaReply(context.Background(), m); !errors.Is(err, errNoCommit) {
		t.Errorf("REPLY for a dropped aborted instance: %v, want errNoCommit", err)
	}
}

// The history cap drops only certified records, by a cursor; a message past
// the certified position + H is refused; a proposer past its own mark fails
// before assigning n.
func TestHistoryCapAndHighWater(t *testing.T) {
	defer SetHistoryLimitsForTest(4, 8)()
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	rec := func(seq int64) recordResult {
		return n.record(proposerMsg{kind: KindAccept, protocol: config.ModeVerification, p: 1, n: seq, attempt: 1,
			dm: []byte("d"), digest: []byte(fmt.Sprintf("a%d", seq)), add: func(*pb.InstanceEvidence) {}})
	}
	if got := rec(9); got != recordTooFar {
		t.Errorf("n=9 past certified 0 + H 8: %v, want recordTooFar", got)
	}
	for s := int64(1); s <= 8; s++ {
		if got := rec(s); got != recordNew {
			t.Fatalf("n=%d: %v", s, got)
		}
	}
	held := func() int {
		n.hist.mu.Lock()
		defer n.hist.mu.Unlock()
		return len(n.hist.proposerLocked(1).recs)
	}
	if held() != 8 {
		t.Fatalf("uncertified records dropped by the cap: %d held, want 8", held())
	}
	n.moveCertifiedTo(1, 6, 1)
	rec(9)
	for _, s := range []int64{7, 8, 9} {
		if n.InstanceEvidenceForTest(1, s) == nil {
			t.Errorf("uncertified n=%d dropped", s)
		}
	}
	if held() != 4 {
		t.Errorf("%d records held, want the cap 4", held())
	}
	if n.pastHighWater() {
		t.Error("a fresh proposer is past its high-water mark")
	}
	atomic.StoreInt64(&n.seqNum, 8)
	if !n.pastHighWater() {
		t.Error("next n 9 > certified 0 + H 8 not past the mark")
	}
}
