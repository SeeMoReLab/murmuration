package node

import (
	"testing"

	"murmuration/internal/pb"
)

// TestClientTableMonotonic guards against regressing recordClientTimestamp back to
// an unconditional overwrite. Two in-flight requests from the same client
// (e.g. timestamp 4 and 5) can commit out of order; a later-completing lower
// timestamp must never move the table backwards, or the higher one it displaced
// becomes replayable.
func TestClientTableMonotonic(t *testing.T) {
	n := &Node{clientTable: make(map[string]int64)}
	const client = "client-1"

	n.recordClientTimestamp(client, 5)
	n.recordClientTimestamp(client, 4) // out-of-order completion of an earlier request

	if got := n.clientTable[client]; got != 5 {
		t.Fatalf("clientTable[%s] = %d, want 5 (must not regress)", client, got)
	}

	// Freshness (propose and every validator) is exact per τc: 4 and 5 were
	// applied, 6 was not — and neither was 3, which still runs (a client's
	// concurrent requests may commit out of order).
	for ts, want := range map[int64]bool{3: false, 4: true, 5: true, 6: false} {
		if got := n.requestApplied(&pb.ClientRequest{ClientId: client, Timestamp: ts}); got != want {
			t.Errorf("requestApplied(τc=%d) = %v, want %v", ts, got, want)
		}
	}
}
