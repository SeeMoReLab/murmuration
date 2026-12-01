package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// simConfig is a 4-node config with node 0 on the mock LLM.
func simConfig() *config.Config {
	cfg := &config.Config{
		Consensus: config.ConsensusConfig{TotalNodes: 4, MaxFaults: 1, Quorum: 3},
		Nodes:     []config.NodeConfig{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}},
	}
	cfg.Consensus.SetNodeTimeoutForTest(5)
	cfg.Nodes[0].LLM.MockLLM = true
	return cfg
}

// delayPeer answers after a fixed delay.
type delayPeer struct {
	pb.PBFTNodeClient
	d time.Duration
}

// collectWith runs collectFromPeers over peers answering after delays (ms,
// by node id 1..3) and returns its phase timing; ownMs is the proposer's own
// work (0: none).
func collectWith(t *testing.T, delays map[int32]int, grace time.Duration, ownMs int) PhaseTiming {
	t.Helper()
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	for id, ms := range delays {
		n.peers[id] = delayPeer{d: time.Duration(ms) * time.Millisecond}
	}
	var own *background[struct{}] // the proposer's own work, if any
	if ownMs > 0 {
		own = runInBackground(func() (struct{}, error) {
			time.Sleep(time.Duration(ownMs) * time.Millisecond)
			return struct{}{}, nil
		})
	}
	start := time.Now()
	_, _, ct := collectFromPeers(context.Background(), n, "test", nil, config.ModeSelection, 1, 2, grace, own, 0,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*int, error) {
			select { // the peer's delay, cut short if ctx ends
			case <-time.After(pc.(delayPeer).d):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			v := 1
			return &v, nil
		})
	var ownDone time.Time // when the proposer's own work finished
	if own != nil {
		own.wait()
		ownDone = own.doneAt
	}
	return n.phaseFromCollect(PhasePrepare, start, ct, ownDone)
}

// A collection phase names what ended it and whose work that was.
func TestCollectPhaseCriticalPath(t *testing.T) {
	// Everyone answers inside the grace: the last peer ends it.
	pt := collectWith(t, map[int32]int{1: 10, 2: 20, 3: 40}, time.Second, 0)
	if pt.EndedBy != EndedAll || pt.Critical != 3 || pt.WaitMs != 0 || len(pt.Responses) != 3 {
		t.Fatalf("all: got %+v", pt)
	}

	// Node 3 misses the grace: node 2's response armed it, the grace ended it.
	pt = collectWith(t, map[int32]int{1: 10, 2: 20, 3: 2000}, 50*time.Millisecond, 0)
	if pt.EndedBy != EndedGrace || pt.Critical != 2 || pt.WaitMs < 40 {
		t.Fatalf("grace: got %+v", pt)
	}

	// The proposer's own work outlasts every peer.
	pt = collectWith(t, map[int32]int{1: 10, 2: 20, 3: 30}, time.Second, 150)
	if pt.EndedBy != EndedOwn || pt.Critical != 0 || pt.WallMs < 140 {
		t.Fatalf("own: got %+v", pt)
	}
}

// collectOwnOptional is collectWith with ownOptional set: the proposer's own
// work counts toward the phase only if it finished by the time collection
// returned (as rankingPhase2 does).
func collectOwnOptional(t *testing.T, delays map[int32]int, grace time.Duration, ownMs, ownOptional int) PhaseTiming {
	t.Helper()
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	for id, ms := range delays {
		n.peers[id] = delayPeer{d: time.Duration(ms) * time.Millisecond}
	}
	own := runInBackground(func() (struct{}, error) {
		time.Sleep(time.Duration(ownMs) * time.Millisecond)
		return struct{}{}, nil
	})
	start := time.Now()
	_, _, ct := collectFromPeers(context.Background(), n, "test", nil, config.ModeRanking, 1, 2, grace, own, ownOptional,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*int, error) {
			select {
			case <-time.After(pc.(delayPeer).d):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			v := 1
			return &v, nil
		})
	var ownDone time.Time // zero if the own work was not waited for
	select {
	case <-own.done:
		ownDone = own.doneAt
	default:
	}
	return n.phaseFromCollect(PhaseRank, start, ct, ownDone)
}

// The grace starts only once a quorum (2f+1, own included) is in; with
// ownOptional peer responses in, the own is no longer needed but still gets
// the grace; with fewer, it is waited for.
func TestCollectOwnOptional(t *testing.T) {
	// The peers make the quorum at 30 ms; the own lands inside the grace and is in.
	pt := collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 30}, time.Second, 200, 3)
	if pt.EndedBy != EndedOwn || pt.Critical != 0 || pt.WallMs < 190 || pt.WallMs > 900 {
		t.Fatalf("own in grace: got %+v", pt)
	}

	// Every peer is in but the own misses the grace: left out when the grace expires.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 30}, 100*time.Millisecond, 2000, 3)
	if pt.EndedBy != EndedGrace || pt.Critical != 3 || pt.WallMs < 120 || pt.WallMs > 1000 {
		t.Fatalf("own left out: got %+v", pt)
	}

	// No grace before the quorum: 2 peers in, the own still running; the third peer
	// makes the quorum at 300 ms and starts the grace.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 300}, 50*time.Millisecond, 2000, 3)
	if pt.EndedBy != EndedGrace || pt.Critical != 3 || pt.WallMs < 340 || pt.WallMs > 1000 {
		t.Fatalf("quorum starts grace: got %+v", pt)
	}

	// No grace at all: ends the moment the quorum is in.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 30}, 0, 2000, 3)
	if pt.EndedBy != EndedQuorum || pt.WallMs > 1000 {
		t.Fatalf("no grace: got %+v", pt)
	}
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 40, 4: 3000}, 50*time.Millisecond, 2000, 3)
	if pt.EndedBy != EndedGrace || pt.Critical != 3 || pt.WallMs > 1000 {
		t.Fatalf("grace: got %+v", pt)
	}

	// Only 2 peers answer: the own makes the quorum at 200 ms and starts the grace.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 3000}, 50*time.Millisecond, 200, 3)
	if pt.EndedBy != EndedGrace || pt.Critical != 0 || pt.WallMs < 240 || pt.WallMs > 1000 {
		t.Fatalf("own makes quorum: got %+v", pt)
	}

	// A slow own doesn't use up the peers' grace: the third peer, at 300 ms, lands
	// inside the grace the own started at 250 ms.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 300}, 100*time.Millisecond, 250, 3)
	if pt.EndedBy != EndedAll || pt.Critical != 3 || len(pt.Responses) != 3 {
		t.Fatalf("slow own: got %+v", pt)
	}

	// ownOptional 0: the own is always needed; the grace starts once it is in.
	pt = collectOwnOptional(t, map[int32]int{1: 10, 2: 20, 3: 30, 4: 3000}, 50*time.Millisecond, 300, 0)
	if pt.EndedBy != EndedGrace || pt.Critical != 0 || pt.WallMs < 340 {
		t.Fatalf("off: got %+v", pt)
	}
}

// An own contribution that failed doesn't count toward the quorum: the grace
// starts only with the third peer.
func TestCollectOwnErrorNotCounted(t *testing.T) {
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	for id, ms := range map[int32]int{1: 10, 2: 20, 3: 300} {
		n.peers[id] = delayPeer{d: time.Duration(ms) * time.Millisecond}
	}
	own := runInBackground(func() (struct{}, error) { return struct{}{}, errors.New("llm error") })
	start := time.Now()
	got, _, ct := collectFromPeers(context.Background(), n, "test", nil, config.ModeRanking, 1, 2, 50*time.Millisecond, own, 3,
		func(ctx context.Context, pc pb.PBFTNodeClient) (*int, error) {
			select {
			case <-time.After(pc.(delayPeer).d):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			v := 1
			return &v, nil
		})
	pt := n.phaseFromCollect(PhaseRank, start, ct, time.Time{})
	if len(got) != 3 || pt.EndedBy != EndedAll || pt.Critical != 3 {
		t.Fatalf("got %d responses, %+v", len(got), pt)
	}
}
