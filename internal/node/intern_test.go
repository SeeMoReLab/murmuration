package node

import (
	"bytes"
	"context"
	"testing"
	"time"

	"murmuration/internal/pb"

	"google.golang.org/protobuf/proto"
)

// encode is the deterministic encoding of m.
func encode(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Interned reports share each identical signed message — one object for
// every reporter — and still encode to exactly the bytes their reporters
// signed, with each reporter's own status. The reports passed in are left
// untouched.
func TestInternSharesIdenticalMessages(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey) // nodes 1–3 hold the same ACCEPT; 1, 2 WRONG_ANSWER, 3 PARTIAL
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	before := make([][]byte, len(op.cq))
	origAccept := make([]*pb.AcceptRequest, len(op.cq))
	for i, r := range op.cq {
		before[i] = encode(t, r)
		origAccept[i] = r.Instances[0].Accepts[0]
	}

	x := newEvidenceIntern()
	shared := make([]*pb.CheckpointReport, len(op.cq))
	for i, r := range op.cq {
		shared[i] = x.report(r)
	}
	for i, r := range shared {
		if !bytes.Equal(encode(t, r), before[i]) {
			t.Fatalf("report %d encodes differently once interned", i)
		}
		if !bytes.Equal(reportDigest(r), reportDigest(op.cq[i])) {
			t.Fatalf("report %d: digest changed", i)
		}
		if err := nodes[0].verifyReport(r); err != nil {
			t.Fatalf("report %d no longer verifies: %v", i, err)
		}
		if op.cq[i].Instances[0].Accepts[0] != origAccept[i] {
			t.Fatalf("report %d passed in was modified", i)
		}
		for k := range r.Instances {
			if r.Instances[k].Accepts[0] != shared[0].Instances[k].Accepts[0] {
				t.Errorf("report %d, instance %d: ACCEPT not shared", i, k)
			}
			if r.Instances[k].Status != op.cq[i].Instances[k].Status {
				t.Errorf("report %d, instance %d: status %v, want its own %v", i, k, r.Instances[k].Status, op.cq[i].Instances[k].Status)
			}
		}
	}
	if shared[0].Instances[0].Accepts[0] != origAccept[0] {
		t.Error("the first copy seen is not the one kept")
	}
}

// A message under the same signature that is not the same bytes keeps its
// own copy and is not kept in place of the first one.
func TestInternKeepsDifferentMessage(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	odd := proto.Clone(op.cq[1]).(*pb.CheckpointReport)
	odd.Instances[0].Accepts[0].ProposedAnswer = "altered" // same proposer_sig, different bytes

	x := newEvidenceIntern()
	first := x.report(op.cq[0])
	altered := x.report(odd)
	third := x.report(op.cq[2])
	if altered.Instances[0].Accepts[0] == first.Instances[0].Accepts[0] {
		t.Fatal("a different ACCEPT was shared")
	}
	if altered.Instances[0].Accepts[0].ProposedAnswer != "altered" {
		t.Fatal("the different ACCEPT lost its content")
	}
	if third.Instances[0].Accepts[0] != first.Instances[0].Accepts[0] {
		t.Fatal("the third report did not share the first copy")
	}
	if altered.Instances[1].Accepts[0] != first.Instances[1].Accepts[0] {
		t.Fatal("an identical ACCEPT of another instance was not shared")
	}
}

// Interning changes no outcome: the same GS_e and penalties from the
// interned CQ as from the original.
func TestInternKeepsEvaluation(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	op := quorumOf(t, nodes, 2, 1, 2, 3)
	x := newEvidenceIntern()
	shared := &checkpointOp{p: op.p, cp: op.cp}
	for _, r := range op.cq {
		shared.cq = append(shared.cq, x.report(r))
	}
	want, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), op)
	if err != nil {
		t.Fatal(err)
	}
	got, err := nodes[0].nextEpoch(nodes[0].es.clone(), nodes[0].rep.clone(), shared)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gsBytes(got.es.wire().Gs), gsBytes(want.es.wire().Gs)) || !samePenaltyList(got.penalties, want.penalties) {
		t.Fatalf("interned CQ: GS_e %v, %d penalties; original: %v, %d", got.es.wire().Gs, len(got.penalties), want.es.wire().Gs, len(want.penalties))
	}
	if len(want.penalties) == 0 {
		t.Fatal("test setup: the interval should carry penalties")
	}
}

// Once an epoch is stable, every node's kept CQ shares each signed message
// across its reports, and its kept certificate still has the record's digest.
func TestStableCertificateSharesReports(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	connectLoopback(nodes)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1)

	for _, nd := range nodes {
		waitFor(t, 5*time.Second, "a shared certificate", func() bool {
			nd.epoch.mu.Lock()
			cq := nd.epoch.cqs[1] // the certificate's CQ, kept apart from its record
			nd.epoch.mu.Unlock()
			if len(cq) < nd.cfg.Consensus.Quorum {
				return false
			}
			for _, r := range cq[1:] {
				for k := range r.Instances {
					if len(r.Instances[k].Accepts) == 0 || r.Instances[k].Accepts[0] != cq[0].Instances[k].Accepts[0] {
						return false
					}
				}
			}
			return true
		})
		nd.epoch.mu.Lock()
		c := nd.epoch.certs[1]
		nd.epoch.mu.Unlock()
		if !bytes.Equal(certDigest(c), nd.StableDigestForTest()) {
			t.Fatalf("node %d: kept certificate no longer has d_1", nd.id)
		}
	}
}
