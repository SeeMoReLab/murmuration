package node

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// fastEpochTimers makes the epoch timers short: t_wait 200 ms, t_gc 100 ms
// (the nodes share one config).
func fastEpochTimers(nodes []*Node) {
	nodes[0].cfg.Consensus.EpochWaitMs = 200
	nodes[0].cfg.Consensus.CheckpointGraceMs = 100
}

// ticking runs the checkpoint loop of nodes every 50 ms, as runCheckpointing
// does in production (report re-sends, proposals, housekeeping), until the
// returned stop is called.
func ticking(nodes []*Node) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(50 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
			}
			for _, nd := range nodes {
				nd.CheckpointNowForTest(context.Background())
			}
		}
	}()
	return func() { close(done) }
}

// preparedDigest is d of the prepared certificate nd holds for epoch e, or nil.
func preparedDigest(nd *Node, e uint64) []byte {
	nd.epoch.mu.Lock()
	defer nd.epoch.mu.Unlock()
	if s := nd.epoch.slots[e]; s != nil && s.prepared != nil {
		return s.prepared.PrePrepare.Digest
	}
	return nil
}

// sameStable fails unless every node is stable at e with the same d_e and ES.
func sameStable(t *testing.T, nodes []*Node, e uint64) {
	t.Helper()
	want := nodes[0].StableDigestForTest()
	for _, nd := range nodes {
		if nd.StableEpochForTest() != e || !bytes.Equal(nd.StableDigestForTest(), want) || !sameES(nd.currentES(), nodes[0].currentES()) {
			t.Fatalf("node %d: stable e=%d with a different d_e / ES than node %d", nd.id, nd.StableEpochForTest(), nodes[0].id)
		}
	}
}

// The epoch leader, node 0, is down before it proposes: the survivors' epoch
// timers expire, they ask for view 1, its leader (node 1) proposes a fresh
// record in its NEW-VIEW, and the interval is certified without node 0.
func TestViewChangeLeaderCrashBeforeProposal(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	fastEpochTimers(nodes)
	net := newLoopNet()
	connectLoopbackNet(nodes, net)
	net.setDown(0, true)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	defer ticking(nodes[1:])()

	waitStable(t, nodes[1:], 1)
	sameStable(t, nodes[1:], 1)
	for _, nd := range nodes[1:] {
		if v := nd.ViewForTest(); v != 1 {
			t.Errorf("node %d is in view %d, want 1", nd.id, v)
		}
		if cp := nd.CertifiedCPForTest(0); cp != 2 {
			t.Errorf("node %d: cp_0 = %d, want 2", nd.id, cp)
		}
	}
}

// Every node prepared node 0's record d for e=1, but no E-COMMIT got through
// before node 0 crashed: d may already be stable somewhere, so the new leader
// must re-propose d — the same digest — rather than a fresh record.
func TestViewChangeReproposesPreparedRecord(t *testing.T) {
	defer SetEpochSendDeadlineForTest(200 * time.Millisecond)()
	nodes, clientID, clientKey := ckptCluster(t)
	fastEpochTimers(nodes)
	net := newLoopNet()
	net.setDrop(func(_, _ int32, kind string) bool { return kind == KindEpochCommit })
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	stop := ticking(nodes)

	for _, nd := range nodes {
		nd := nd
		waitFor(t, 5*time.Second, fmt.Sprintf("node %d to prepare e=1", nd.id), func() bool { return preparedDigest(nd, 1) != nil })
	}
	d := preparedDigest(nodes[1], 1)
	time.Sleep(400 * time.Millisecond) // the dropped E-COMMITs are no longer retried
	stop()
	net.setDown(0, true)
	net.setDrop(nil)
	defer ticking(nodes[1:])()

	waitStable(t, nodes[1:], 1)
	sameStable(t, nodes[1:], 1)
	for _, nd := range nodes[1:] {
		if !bytes.Equal(nd.StableDigestForTest(), d) {
			t.Fatalf("node %d made a different record stable for e=1, not the prepared one", nd.id)
		}
		if nd.ViewForTest() == 0 {
			t.Errorf("node %d is still in view 0", nd.id)
		}
	}
}

// Once a node has sent VIEW-CHANGE it takes part in no view it left (VC4):
// it refuses its old view's E-PRE-PREPARE — but it still adopts an epoch the
// others certify, from their E-COMMITs, without a vote of its own.
func TestNoVotesAfterViewChange(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	connectLoopback(nodes)
	nodes[3].startViewChange(1, "test")

	wrongAnswerInterval(t, nodes, clientID, clientKey)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1) // node 3 adopts e=1 from the others' E-COMMITs
	sameStable(t, nodes, 1)

	nodes[0].epoch.mu.Lock()
	cert := nodes[0].epoch.certs[1]
	nodes[0].epoch.mu.Unlock()
	for _, c := range cert.Commits {
		if c.NodeId == 3 {
			t.Fatalf("node 3 sent an E-COMMIT in the view it left")
		}
	}
	nodes[3].epoch.mu.Lock()
	changing := nodes[3].epoch.changing
	nodes[3].epoch.mu.Unlock()
	if !changing {
		t.Fatalf("node 3 left its view change behind")
	}

	// Any E-PRE-PREPARE of view 0 is refused before it is even judged.
	er := &pb.EpochRecord{MsgType: MsgType(KindEpoch, checkpointProtocol), Epoch: 2}
	pp := nodes[0].signPrePrepare(0, er, cqDigest(er.Reports))
	if err := nodes[3].onPrePrepare(pp); err == nil || !strings.Contains(err.Error(), "view change") {
		t.Errorf("node 3 accepted an E-PRE-PREPARE of the view it left (err %v)", err)
	}
}

// VIEW-CHANGEs from f+1 nodes make a node join the view change without its
// own timer (J1); with 2f+1 the leader of view 1 installs it with an empty
// proposal, since nothing is eligible.
func TestJoinOnFPlusOneViewChanges(t *testing.T) {
	nodes, _, _ := ckptCluster(t)
	connectLoopback(nodes)
	nodes[1].startViewChange(1, "test")
	nodes[2].startViewChange(1, "test")
	for _, nd := range nodes {
		nd := nd
		waitFor(t, 5*time.Second, fmt.Sprintf("node %d to enter view 1", nd.id), func() bool { return nd.ViewForTest() == 1 })
		if got := nd.ViewChangeRequestsForTest(); got != 1 {
			t.Errorf("node %d sent %d VIEW-CHANGEs, want 1", nd.id, got)
		}
	}
}

// A NEW-VIEW whose V holds a prepared record for e_max+1 must re-propose it
// (NV4): one proposing nothing is refused.
func TestNewViewRejectsProposalIgnoringPC(t *testing.T) {
	defer SetEpochSendDeadlineForTest(200 * time.Millisecond)()
	nodes, clientID, clientKey := ckptCluster(t)
	fastEpochTimers(nodes)
	net := newLoopNet()
	net.setDrop(func(_, _ int32, kind string) bool { return kind == KindEpochCommit || kind == KindNewView })
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	stop := ticking(nodes)
	for _, nd := range nodes {
		nd := nd
		waitFor(t, 5*time.Second, fmt.Sprintf("node %d to prepare e=1", nd.id), func() bool { return preparedDigest(nd, 1) != nil })
	}
	stop()
	net.setDown(0, true)
	for _, nd := range nodes[1:] {
		nd.startViewChange(1, "test")
	}
	waitFor(t, 5*time.Second, "node 2 to hold 3 VIEW-CHANGEs", func() bool {
		nodes[2].epoch.mu.Lock()
		defer nodes[2].epoch.mu.Unlock()
		return len(nodes[2].epoch.vcs[1]) >= 3
	})
	nodes[2].epoch.mu.Lock()
	V := make([]*pb.ViewChange, 0, 3)
	for _, id := range sortedIDs(nodes[2].epoch.vcs[1]) {
		V = append(V, nodes[2].epoch.vcs[1][id])
	}
	nodes[2].epoch.mu.Unlock()

	bad := &pb.NewView{MsgType: MsgType(KindNewView, checkpointProtocol), View: 1, ViewChanges: V, LeaderId: 1}
	bad.Signature = crypto.Sign(nodes[1].privKey, newViewPayload(bad))
	if err := nodes[2].onNewView(bad); err == nil || !strings.Contains(err.Error(), "re-propose") {
		t.Fatalf("a NEW-VIEW ignoring a prepared record was not refused (err %v)", err)
	}
}

// A node that missed epoch 1 entirely adopts it from its certificate (A1–A4),
// fetched from a peer, and ends with the same d_1 and ES_1.
func TestLaggingReplicaCatchesUpFromEC(t *testing.T) {
	defer SetEpochSendDeadlineForTest(200 * time.Millisecond)()
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 60000 // no view change in this test
	net := newLoopNet()
	isAgreement := func(kind string) bool {
		return kind == KindPrePrepare || kind == KindEpochPrepare || kind == KindEpochCommit
	}
	net.setDrop(func(_, to int32, kind string) bool { return to == 3 && isAgreement(kind) })
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes[:3], 1)
	time.Sleep(400 * time.Millisecond) // nothing more reaches node 3 by retry
	if nodes[3].StableEpochForTest() != 0 {
		t.Fatalf("node 3 is not behind")
	}
	net.setDrop(nil)

	nodes[3].catchUpTo(1, nil)
	sameStable(t, nodes, 1)
	if cp := nodes[3].CertifiedCPForTest(0); cp != 2 {
		t.Errorf("node 3: cp_0 = %d after catching up, want 2", cp)
	}
}

// A node that fell behind and whose epoch timer fires asks for a view change;
// the others, ahead of it, answer with their latest certificate's E-COMMITs,
// and it catches up from them.
func TestLaggingReplicaCatchesUpAfterViewChange(t *testing.T) {
	defer SetEpochSendDeadlineForTest(200 * time.Millisecond)()
	nodes, clientID, clientKey := ckptCluster(t)
	fastEpochTimers(nodes)
	net := newLoopNet()
	isAgreement := func(kind string) bool {
		return kind == KindPrePrepare || kind == KindEpochPrepare || kind == KindEpochCommit
	}
	net.setDrop(func(_, to int32, kind string) bool { return to == 3 && isAgreement(kind) })
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes[:3], 1)
	time.Sleep(400 * time.Millisecond) // nothing more reaches node 3 by retry
	if nodes[3].StableEpochForTest() != 0 {
		t.Fatalf("node 3 is not behind")
	}
	net.setDrop(nil)
	defer ticking(nodes)()

	waitFor(t, 5*time.Second, "node 3 to catch up", func() bool { return nodes[3].StableEpochForTest() == 1 })
	sameStable(t, nodes, 1)
	if nodes[3].ViewChangeRequestsForTest() == 0 {
		t.Errorf("node 3 caught up without asking for a view change")
	}
}

// Only node 3's E-PRE-PREPARE is lost: it sees 2f+1 votes for a record it
// doesn't have, fetches it from a voter (F1), and becomes stable with the rest.
func TestStrandedReplicaFetchesRecord(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	nodes[0].cfg.Consensus.EpochWaitMs = 60000
	net := newLoopNet()
	net.setDrop(func(_, to int32, kind string) bool { return to == 3 && kind == KindPrePrepare })
	connectLoopbackNet(nodes, net)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	ctx := context.Background()
	for _, nd := range nodes[1:] {
		nd.CheckpointNowForTest(ctx)
	}
	waitStable(t, nodes, 1)
	sameStable(t, nodes, 1)
}

// A vote for a view ahead of this node's is kept, so it counts once the view
// is installed.
func TestHigherViewVotesBuffered(t *testing.T) {
	nodes, _, _ := ckptCluster(t)
	pp := &pb.PrePrepare{View: 1, Epoch: 1, Digest: []byte("d1")}
	v := nodes[1].signVote(KindEpochPrepare, pp)
	if err := nodes[3].onVote(v, KindEpochPrepare); err != nil {
		t.Fatal(err)
	}
	nodes[3].epoch.mu.Lock()
	defer nodes[3].epoch.mu.Unlock()
	s := nodes[3].epoch.slots[1]
	if s == nil || len(s.prepares[voteKey(1, []byte("d1"))]) != 1 {
		t.Fatalf("a view-1 E-PREPARE received in view 0 was dropped")
	}
}

// The epoch timeout doubles with each view change since the last stable
// epoch: t_wait·2^k + t_gc (T3).
func TestEpochTimeoutDoubles(t *testing.T) {
	nodes, _, _ := ckptCluster(t)
	fastEpochTimers(nodes)
	nd := nodes[1]
	for k, want := range []time.Duration{300 * time.Millisecond, 500 * time.Millisecond, 900 * time.Millisecond} {
		nd.epoch.mu.Lock()
		nd.epoch.k = k
		got := nd.epochTimeoutLocked()
		nd.epoch.mu.Unlock()
		if got != want {
			t.Errorf("k=%d: timeout %v, want %v", k, got, want)
		}
	}
}

// A node that refused the reports (it was behind) becomes the leader of view
// 1 after node 0 crashes: the reporters keep re-sending their reports (RP2),
// so once it accepts them it proposes, and the interval is certified.
func TestNewLeaderGetsReports(t *testing.T) {
	nodes, clientID, clientKey := ckptCluster(t)
	fastEpochTimers(nodes)
	net := newLoopNet()
	connectLoopbackNet(nodes, net)
	net.setDown(0, true)
	nodes[1].SetRefuseCheckpointsForTest(true)
	wrongAnswerInterval(t, nodes, clientID, clientKey)
	defer ticking(nodes[1:])()

	waitFor(t, 5*time.Second, "node 1 to enter view 1", func() bool { return nodes[1].ViewForTest() == 1 })
	nodes[1].SetRefuseCheckpointsForTest(false)
	waitStable(t, nodes[1:], 1)
	sameStable(t, nodes[1:], 1)
}
