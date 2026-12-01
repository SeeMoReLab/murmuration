package node

import (
	"bytes"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// What a node keeps of a finished request, and for how long (memory.window).
//
// A node keeps the last memory.window stable epochs in memory: the reputation
// series (one entry per certified epoch, reputation.go) and, for every
// request, all it held when the request had just finished — the proposer's
// round with its reply or failure, the relay chain with its verified reply,
// the applied (c, τc) entry, and the evidence record of its instance. Each
// is kept while the epoch its round ran under is one of the last
// memory.window stable epochs, and for at least retention ((N+1)·t_retry),
// so a relay chain still forwarding the request finds its reply even when
// epochs pass quickly. forgetOutOfMemory drops what is past both, on every
// stable epoch; a finished round or chain also re-checks when its retention
// ends. Nothing is dropped while no epoch becomes stable.

// stableE is this node's stable epoch e.
func (n *Node) stableE() uint64 {
	n.esMu.RLock()
	defer n.esMu.RUnlock()
	return n.es.epoch
}

// outOfMemory reports whether info kept under epoch e, finished at ended, may
// be dropped when the stable epoch is stable: e is no longer one of the last
// memory.window stable epochs, and retention has passed since ended.
func (n *Node) outOfMemory(e uint64, ended time.Time, stable uint64) bool {
	return !n.cfg.Memory.InMemory(e, stable) && time.Since(ended) >= n.retention()
}

// forgetOutOfMemory drops every finished request's info that is out of
// memory (outOfMemory): rounds, relay chains, applied (c, τc) entries, and
// evidence records a stable checkpoint already covers — never a record still
// to be reported. Run on every stable epoch (afterStable).
func (n *Node) forgetOutOfMemory() {
	stable := n.stableE()

	n.requests.mu.Lock()
	for key, r := range n.requests.rounds {
		if roundDone(r) && n.outOfMemory(r.epoch, r.endedAt, stable) {
			delete(n.requests.rounds, key)
		}
	}
	for key, c := range n.requests.relays {
		if chainDone(c) && n.outOfMemory(c.epoch, c.endedAt, stable) {
			delete(n.requests.relays, key)
		}
	}
	n.requests.mu.Unlock()

	n.clientTableMu.Lock()
	for _, set := range n.clientApplied {
		set.forget(func(x appliedEntry) bool { return n.outOfMemory(x.epoch, x.at, stable) })
	}
	n.clientTableMu.Unlock()

	n.hist.mu.Lock()
	for p, ph := range n.hist.byP {
		for s, rec := range ph.recs {
			if s <= ph.certified && n.outOfMemory(rec.epoch, rec.firstSeen, stable) {
				n.hist.dropLocked(p, ph, s)
			}
		}
	}
	n.hist.mu.Unlock()
}

// fullWindow is W = max(2·epoch_lag, 2): how many stable epochs a certified
// instance is kept whole before it is shrunk to what a reply needs.
func (n *Node) fullWindow() uint64 {
	return uint64(max(2*n.cfg.Consensus.EpochLag, 2))
}

// shrinkCertified shrinks every certified range whose epoch is W or more
// stable epochs old (fullWindow): each instance with an applied COMMIT keeps
// only what a replica REPLY needs (shrinkLocked), any other is dropped; its
// per-sequence history line is written first, and its kept disputed evidence
// is dropped. Run on every stable epoch (afterStable).
func (n *Node) shrinkCertified(stable uint64) {
	w := n.fullWindow()
	var done []instanceKey // instances shrunk or dropped
	h := n.hist
	h.mu.Lock()
	keep := h.certifiedAt[:0]
	for _, r := range h.certifiedAt {
		if r.epoch+w > stable {
			keep = append(keep, r)
			continue
		}
		ph := h.proposerLocked(r.p)
		for s := r.from + 1; s <= r.to; s++ {
			rec := ph.recs[s]
			if rec == nil {
				continue
			}
			key := instanceKey{r.p, s}
			n.historyEmitLocked(key, rec, true) // its line, before the evidence goes
			if rec.applied == nil {
				h.dropLocked(r.p, ph, s) // nothing to reply with
			} else {
				shrinkLocked(rec)
			}
			done = append(done, key)
		}
	}
	h.certifiedAt = keep
	h.mu.Unlock()
	if len(done) > 0 {
		n.forgetEvidence(done)
	}
}

// shrinkLocked cuts a certified record to what a replica REPLY needs: m, the
// applied COMMIT, its status and attempt, and on verification the committed
// answer (rec.answer, from the committed attempt's ACCEPT). n.hist.mu must be
// held.
func shrinkLocked(rec *instanceRecord) {
	c := rec.applied
	if protocol, err := protocolOf(c.MsgType, KindCommit); err == nil && protocol == config.ModeVerification && rec.answer == "" {
		for _, acc := range ofAttempt(rec.ev.Accepts, attemptOf(c.Attempt)) {
			if bytes.Equal(crypto.HashFields([]byte(acc.ProposedAnswer)), c.SolutionHash) {
				rec.answer = acc.ProposedAnswer
				break
			}
		}
	}
	rec.ev = &pb.InstanceEvidence{ProposerId: rec.ev.ProposerId, SeqNum: rec.ev.SeqNum, ClientRequest: rec.ev.ClientRequest,
		Status: rec.ev.Status, Attempt: rec.ev.Attempt, Commits: []*pb.CommitRequest{c}}
	rec.seen, rec.keys, rec.reported = nil, nil, nil
	rec.verified = verifiedInfo{}
	rec.ownAnswer = ""
}

// forgetEvidence drops the kept disputed evidence of keys (shrunk or dropped
// certified instances).
func (n *Node) forgetEvidence(keys []instanceKey) {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	for _, k := range keys {
		delete(n.ckpt.evidence.msgs, k)
		delete(n.ckpt.evidence.requests, k)
		delete(n.ckpt.evidence.sets, k)
	}
}
