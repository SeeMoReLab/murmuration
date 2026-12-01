package node

import (
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// forgetOutOfMemory drops a finished request's info only once both hold: the
// epoch it ran under has left the last memory.window stable epochs, and
// retention has passed. A τc whose entry left memory still counts as applied,
// and an evidence record is dropped only once a stable checkpoint covers it.
func TestForgetOutOfMemory(t *testing.T) {
	nodes, clientID, clientKey := proofCluster(t)
	r := nodes[1]
	cfg := *r.cfg
	cfg.Memory.Window = 2
	r.cfg = &cfg
	long := time.Now().Add(-2 * r.retention()) // past retention
	finished := func(e uint64, ended time.Time) *round {
		x := &round{done: make(chan struct{}), epoch: e, endedAt: ended}
		close(x.done)
		return x
	}
	r.requests.rounds = map[string]*round{
		"old":    finished(0, long),       // epoch out of memory, retention past: dropped
		"recent": finished(0, time.Now()), // epoch out of memory, retention not past: kept
		"inMem":  finished(4, long),       // epoch in memory: kept
		"live":   {done: make(chan struct{})},
	}
	r.requests.relays = map[string]*relayChain{"old": {done: closedChan(), epoch: 0, endedAt: long}, "inMem": {done: closedChan(), epoch: 4, endedAt: long}}

	r.recordClientTimestampAt(clientID, 7, 0)
	r.recordClientTimestampAt(clientID, 9, 4)
	r.clientApplied[clientID].seen[7] = appliedEntry{epoch: 0, at: long}
	r.clientApplied[clientID].seen[9] = appliedEntry{epoch: 4, at: long}

	es := nodes[0].currentES()
	for seq := int64(1); seq <= 2; seq++ {
		m := clientRequestFor(clientID, clientKey, "", "q", config.ModeVerification)
		m.Timestamp = 100 + seq
		r.recordAccept(nodes[0].signAcceptAt(config.ModeVerification, m, seq, 1, "Paris", nil, es.Epoch, nil), config.ModeVerification)
	}
	r.hist.mu.Lock()
	ph := r.hist.byP[0]
	ph.certified = 1 // seq 1 certified, seq 2 not
	for _, rec := range ph.recs {
		rec.firstSeen = long
	}
	r.hist.mu.Unlock()

	r.esMu.Lock()
	r.es.epoch = 5 // window 2: epochs 4 and 5 in memory
	r.esMu.Unlock()
	r.forgetOutOfMemory()

	for key, want := range map[string]bool{"old": false, "recent": true, "inMem": true, "live": true} {
		if _, ok := r.requests.rounds[key]; ok != want {
			t.Errorf("round %s kept = %v, want %v", key, ok, want)
		}
	}
	for key, want := range map[string]bool{"old": false, "inMem": true} {
		if _, ok := r.requests.relays[key]; ok != want {
			t.Errorf("relay chain %s kept = %v, want %v", key, ok, want)
		}
	}
	// τc 7 left memory but still counts as applied, as does the lower τc 3;
	// τc 9 is kept exactly, so τc 8 still runs.
	for ts, want := range map[int64]bool{3: true, 7: true, 8: false, 9: true} {
		if got := r.requestApplied(&pb.ClientRequest{ClientId: clientID, Timestamp: ts}); got != want {
			t.Errorf("requestApplied(τc=%d) = %v, want %v", ts, got, want)
		}
	}
	if _, ok := r.clientApplied[clientID].seen[7]; ok {
		t.Error("applied entry τc 7 still held after leaving memory")
	}
	if r.InstanceEvidenceForTest(0, 1) != nil {
		t.Error("certified record out of memory still held")
	}
	if r.InstanceEvidenceForTest(0, 2) == nil {
		t.Error("uncertified record dropped: it is still to be reported")
	}
}

func closedChan() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}
