package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"murmuration/internal/pb"
)

// silentPeer takes every GetInstance and GetRequestCommit and answers none
// until its caller gives up, as a crash_silent node does.
type silentPeer struct {
	pb.PBFTNodeClient
	calls atomic.Int32
}

func (s *silentPeer) GetInstance(ctx context.Context, _ *pb.GetInstanceRequest, _ ...grpc.CallOption) (*pb.InstanceEvidence, error) {
	s.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *silentPeer) GetRequestCommit(ctx context.Context, _ *pb.ClientRequest, _ ...grpc.CallOption) (*pb.InstanceEvidence, error) {
	s.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// The checkpoint loop never waits on a peer: a hole of proposer 3 whose only
// peer never answers is settled in the background, one ask at a time per
// sequence, and the loop goes on at once.
func TestFillHolesInBackgroundNeverWaits(t *testing.T) {
	cfg := simConfig()
	cfg.Consensus.CheckpointInterval = 2
	n := New(0, cfg, nil, nil, nil, nil, nil)
	defer n.Close()
	peer := &silentPeer{}
	n.peers = map[int32]pb.PBFTNodeClient{3: peer}

	start := time.Now()
	for i := 0; i < 3; i++ { // three ticks of the loop
		if n.fillHolesInBackground(3, 1, 2) {
			t.Fatal("an interval with holes reported complete")
		}
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("the loop waited %v on a silent peer", d)
	}
	deadline := time.Now().Add(time.Second)
	for peer.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := peer.calls.Load(); got != 2 {
		t.Fatalf("%d asks in flight, want one per missing sequence (2)", got)
	}
}
