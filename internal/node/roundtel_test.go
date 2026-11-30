package node

import (
	"testing"
	"time"
)

// A request retried under the same n: the committed attempt's record replaces
// the failed one, counts it, and is what TakeCommittedRound returns — even
// when the failed record was stored first and the committed one lands later.
func TestTakeCommittedRoundSkipsFailedAttempt(t *testing.T) {
	cfg := simConfig()
	cfg.Consensus.VoteGraceMs = 100
	n := New(0, cfg, nil, nil, nil, nil, nil)
	key := "client-3/2"
	n.storeRound(&RoundTelemetry{Key: key, Answer: "lie", Success: false, Rejects: 2})
	go func() {
		time.Sleep(50 * time.Millisecond)
		n.storeRound(&RoundTelemetry{Key: key, Answer: "540", Success: true})
	}()
	rt := n.TakeCommittedRound(key)
	if rt == nil || rt.Answer != "540" || rt.PrevAttempts != 1 || rt.PrevRejects != 2 {
		t.Fatalf("committed round = %+v", rt)
	}
	if n.TakeRoundNow(key) != nil {
		t.Fatal("record left behind")
	}

	// No committed record ever comes: past the wait the failed one is taken.
	n.storeRound(&RoundTelemetry{Key: key, Answer: "lie", Success: false, Rejects: 2})
	if rt := n.TakeCommittedRound(key); rt == nil || rt.Answer != "lie" {
		t.Fatalf("fallback round = %+v", rt)
	}
}
