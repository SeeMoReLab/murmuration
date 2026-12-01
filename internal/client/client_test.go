package client

import (
	"context"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/node"
	"murmuration/internal/pb"
)

// stubConn is a node connection whose Submit and Broadcast answer with a
// failure (no proof to check), counting the calls. Every other RPC is the
// nil embedded interface: a client never calls one.
type stubConn struct {
	pb.PBFTNodeClient
	id         int32
	submits    atomic.Int32
	broadcasts atomic.Int32
}

func (s *stubConn) Submit(_ context.Context, _ *pb.ClientRequest, _ ...grpc.CallOption) (*pb.ClientResponse, error) {
	s.submits.Add(1)
	return &pb.ClientResponse{Success: false, Error: "stub: round failed", ProposerId: s.id}, nil
}

func (s *stubConn) Broadcast(_ context.Context, _ *pb.ClientRequest, _ ...grpc.CallOption) (*pb.ClientResponse, error) {
	s.broadcasts.Add(1)
	return &pb.ClientResponse{Success: false, Error: "stub: list exhausted"}, nil
}

// newTestClient builds client-<index> of a 4-node cluster over stub
// connections.
func newTestClient(t *testing.T, index int, failover bool, seqPath string) (*Client, map[int32]*stubConn, ed25519.PublicKey) {
	t.Helper()
	pub, priv, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	ids := []int32{0, 1, 2, 3}
	stubs := make(map[int32]*stubConn, len(ids))
	conns := make(map[int32]pb.PBFTNodeClient, len(ids))
	for _, id := range ids {
		stubs[id] = &stubConn{id: id}
		conns[id] = stubs[id]
	}
	c, err := New(Config{
		ID:           "client-" + strconv.Itoa(index),
		Index:        index,
		Key:          priv,
		NodeIDs:      ids,
		Conns:        conns,
		Quorum:       3,
		Timeout:      Fixed(time.Second),
		RetryTimeout: Fixed(time.Second),
		Failover:     failover,
		SeqPath:      seqPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, stubs, pub
}

// TestNewRequestConcurrentTimestamps guards the τc reserve-and-persist (moved
// from cmd/client's TestNextClientSeqConcurrent): concurrent callers each get
// a unique τc, the persisted file ends at the true high-water mark, and a new
// instance over the same file resumes above it.
func TestNewRequestConcurrentTimestamps(t *testing.T) {
	seqPath := filepath.Join(t.TempDir(), "client.seq")
	c, _, pub := newTestClient(t, 1, false, seqPath)

	const n = 200
	reqs := make([]*pb.ClientRequest, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reqs[i] = c.NewRequest("q", config.ModeVerification)
		}(i)
	}
	wg.Wait()

	seqs := make([]int64, n)
	for i, r := range reqs {
		seqs[i] = r.Timestamp
		if !crypto.Verify(pub, node.BuildClientRequestPayload(r), r.Signature) {
			t.Fatalf("request τc=%d: signature does not verify", r.Timestamp)
		}
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for i, s := range seqs {
		if s != int64(i+1) {
			t.Fatalf("τc values = %v, want each of 1..%d exactly once", seqs, n)
		}
	}

	data, err := os.ReadFile(seqPath)
	if err != nil {
		t.Fatalf("read persisted seq file: %v", err)
	}
	if persisted, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); persisted != n {
		t.Fatalf("persisted τc = %d, want %d (the true high-water mark)", persisted, n)
	}

	resumed, _, _ := newTestClient(t, 1, false, seqPath)
	if got := resumed.NewRequest("q", config.ModeVerification).Timestamp; got != n+1 {
		t.Fatalf("restarted client's first τc = %d, want %d", got, n+1)
	}
}

// TestNewRequestAtAdvancesCounter: a caller-chosen τc (a test set's) moves the
// counter up to it, never down, so a later NewRequest can't reuse it.
func TestNewRequestAtAdvancesCounter(t *testing.T) {
	c, _, _ := newTestClient(t, 0, false, "")
	if got := c.NewRequestAt("q", config.ModeSelection, 10).Timestamp; got != 10 {
		t.Fatalf("NewRequestAt τc = %d, want 10", got)
	}
	if got := c.NewRequestAt("q", config.ModeSelection, 5).Timestamp; got != 5 {
		t.Fatalf("NewRequestAt τc = %d, want 5", got)
	}
	if got := c.NewRequest("q", config.ModeSelection).Timestamp; got != 11 {
		t.Fatalf("NewRequest after τc 10 and 5 = %d, want 11", got)
	}
}

// TestSendWithoutFailoverStopsAtHead: with Failover off, a failed direct
// attempt at the list's head is the outcome — no broadcast.
func TestSendWithoutFailoverStopsAtHead(t *testing.T) {
	c, stubs, _ := newTestClient(t, 2, false, "")
	res, err := c.Send(context.Background(), c.NewRequest("q", config.ModeVerification))
	if err == nil {
		t.Fatal("Send succeeded on a failure answer")
	}
	if res.Designated != 2 || res.FailedOver || res.DirectErr == nil || res.Proposer != -1 {
		t.Fatalf("result = %+v, want a failed direct attempt at head 2, no failover", res)
	}
	for id, s := range stubs {
		want := int32(0) // only the head is submitted to
		if id == 2 {
			want = 1
		}
		if s.submits.Load() != want {
			t.Fatalf("node %d: %d submits, want %d", id, s.submits.Load(), want)
		}
		if s.broadcasts.Load() != 0 {
			t.Fatalf("node %d: broadcast with failover off", id)
		}
	}
}

// TestSendBroadcastsOnFailure: with Failover on, a failed direct attempt
// broadcasts the same request to every node, once; no verified reply leaves
// the list as it was.
func TestSendBroadcastsOnFailure(t *testing.T) {
	c, stubs, _ := newTestClient(t, 1, true, "")
	res, err := c.SendTo(context.Background(), c.NewRequest("q", config.ModeVerification), 3)
	if err == nil {
		t.Fatal("Send succeeded with every relay failing")
	}
	if res.Designated != 3 || !res.FailedOver {
		t.Fatalf("result = %+v, want a failover after the direct attempt at node 3", res)
	}
	for id, s := range stubs {
		if s.broadcasts.Load() != 1 {
			t.Fatalf("node %d: %d broadcasts, want 1", id, s.broadcasts.Load())
		}
	}
	if got := c.Preference(); got[0] != 1 {
		t.Fatalf("preference = %v after no verified reply, want it unchanged (head 1)", got)
	}
}

// TestConcurrentSendsOnOneClient runs many requests of one client at once —
// building, sending, failing over, reading the list — so `go test -race`
// checks the instance's locking.
func TestConcurrentSendsOnOneClient(t *testing.T) {
	c, stubs, _ := newTestClient(t, 0, true, "")
	const n = 64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.Preference()
			res, _ := c.Send(context.Background(), c.NewRequest("q", config.ModeRanking))
			if res.Designated != 0 {
				t.Errorf("designated %d, want the head 0", res.Designated)
			}
			c.rotate(0, 1) // a verified reply from the head: a no-op rotation, under the same lock
		}()
	}
	wg.Wait()
	if got := stubs[0].submits.Load(); got != n {
		t.Fatalf("head got %d submits, want %d", got, n)
	}
}

// A verified reply to an older request arriving after a newer one's leaves the
// client's list where the newer reply put it, as the nodes do.
func TestRotateIgnoresOlderReply(t *testing.T) {
	c := &Client{pref: []int32{0, 1, 2, 3}}
	c.rotate(1, 5) // τc 5 answered by 1
	c.rotate(2, 4) // τc 4's reply arrives late
	if c.pref[0] != 1 {
		t.Fatalf("head %d after replies to τc 5 (from 1) then τc 4 (from 2), want 1: %v", c.pref[0], c.pref)
	}
	c.rotate(3, 6)
	if c.pref[0] != 3 {
		t.Fatalf("head %d after a reply to τc 6 from 3, want 3", c.pref[0])
	}
}
