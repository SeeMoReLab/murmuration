package node

import (
	"bytes"
	"crypto/ed25519"
	"sync"
	"sync/atomic"

	"murmuration/internal/crypto"
)

// Reuse of verified signatures (simulation.reuse_verified, default on).
//
// A replica checks some signatures twice: the candidate set C when the RANK
// or the selection ACCEPT arrives and again inside the COMMIT, the client
// request m on the first message and again in the COMMIT, and its own
// ACCEPTED or RANKED inside the COMMIT. The COMMIT check skips those by
// comparing digests with what this node itself verified:
//
//   - the digests cover the signed bytes and the signature (D(C) = setDigest
//     of HashFields(payload, σ); d_m = D(m); an own item's HashFields(payload, σ)),
//     so any changed field or signature misses and gets the full check;
//   - a mark is set only after the check it stands for passed;
//   - only the ed25519 call is skipped — round binding, ordering, quorum,
//     P_agg and the aggregation re-run always run;
//   - checkpoint evaluation (evaluateInstance) uses the marks, plus what an
//     earlier evaluation of the same interval checked (sigMemo), for the
//     ed25519 calls only: its outcome still depends on the reports alone,
//     since a skipped check is one that passed on the very same bytes.

// verifiedInfo is what this node verified itself for one instance (p, n).
// A zero digest is no mark.
type verifiedInfo struct {
	set [32]byte // D(C) whose every candidate signature passed here
	req [32]byte // d_m whose client request's signature passed here
	own [32]byte // HashFields(payload, σ) of this node's own ACCEPTED or RANKED

	prepared [32]byte // HashFields(payload, σ) of this node's own PREPARED (its candidate)

	msgs [][32]byte // msgKey of every proposer message stored here: its check passed (a COMMIT's every item included), or this node signed it
	memo *sigMemo   // checkpoint evaluation only: what an earlier evaluation of this interval checked
}

// sigMemo is what checkpoint evaluation of one interval (p, cp) checked and
// passed — msgKeys, set digests, d_m, items' HashFields(payload, σ) — so a
// later evaluation of the same interval (a CQ with more reports) skips those
// ed25519 calls. Shared by concurrent evaluations, hence the lock.
type sigMemo struct {
	mu   sync.Mutex
	keys map[[32]byte]struct{}
}

func newSigMemo() *sigMemo { return &sigMemo{keys: make(map[[32]byte]struct{})} }

// has reports whether k passed in an earlier check (nil memo: never).
func (m *sigMemo) has(k [32]byte) bool {
	if m == nil || k == [32]byte{} {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.keys[k]
	return ok
}

// add records that the check k stands for passed (nil memo: no-op).
func (m *sigMemo) add(k [32]byte) {
	if m == nil || k == [32]byte{} {
		return
	}
	m.mu.Lock()
	m.keys[k] = struct{}{}
	m.mu.Unlock()
}

// msgKey names one proposer message with its signature: HashFields(digest, σ),
// digest the hash of its signed payload (the one history dedupes on).
func msgKey(digest, sig []byte) [32]byte { return digest32(crypto.HashFields(digest, sig)) }

// msgKeyOf is msgKey(digest, sig), or no key when there is nothing to look
// it up in (known nil: the live path pays no extra hash).
func (known *verifiedInfo) msgKeyOf(digest, sig []byte) [32]byte {
	if known == nil {
		return [32]byte{}
	}
	return msgKey(digest, sig)
}

// knownMsg reports whether the proposer message with key k passed its check
// here (live, or in an earlier evaluation).
func (known *verifiedInfo) knownMsg(k [32]byte) bool {
	if known == nil || k == [32]byte{} {
		return false
	}
	for _, have := range known.msgs {
		if have == k {
			return true
		}
	}
	return known.memo.has(k)
}

// knownSetDigest reports whether every item of the set with digest d passed here.
func (known *verifiedInfo) knownSetDigest(d []byte) bool {
	return known != nil && (matches(known.set, d) || known.memo.has(digest32(d)))
}

// knownReq reports whether the client request with digest dm passed here.
func (known *verifiedInfo) knownReq(dm []byte) bool {
	return known != nil && (matches(known.req, dm) || known.memo.has(digest32(dm)))
}

// knownItem reports whether one signed item (payload, σ) passed in an earlier evaluation.
func (known *verifiedInfo) knownItem(payload, sig []byte) bool {
	return known != nil && known.memo != nil && known.memo.has(digest32(crypto.HashFields(payload, sig)))
}

// remember adds k to the evaluation memo, if any.
func (known *verifiedInfo) remember(k [32]byte) {
	if known != nil {
		known.memo.add(k)
	}
}

// rememberItem adds one signed item (payload, σ) to the evaluation memo, if any.
func (known *verifiedInfo) rememberItem(payload, sig []byte) {
	if known != nil && known.memo != nil {
		known.memo.add(digest32(crypto.HashFields(payload, sig)))
	}
}

// sigStats counts this node's signature checks: run, and skipped by reuse.
type sigStats struct {
	checks  atomic.Uint64
	skipped atomic.Uint64
}

// SigCheckStats returns how many signatures this node checked, and how many
// checks reuse of verified signatures skipped.
func (n *Node) SigCheckStats() (checks, skipped uint64) {
	return n.sigs.checks.Load(), n.sigs.skipped.Load()
}

// verify is crypto.Verify, counted.
func (n *Node) verify(pub ed25519.PublicKey, payload, sig []byte) bool {
	n.sigs.checks.Add(1)
	return crypto.Verify(pub, payload, sig)
}

// skipVerify counts a check skipped because its signature was already verified here.
func (n *Node) skipVerify() { n.sigs.skipped.Add(1) }

// digest32 is d as a mark; anything but a 32-byte digest is no mark.
func digest32(d []byte) (out [32]byte) {
	if len(d) == len(out) {
		copy(out[:], d)
	}
	return out
}

// matches reports whether d equals the mark (a zero mark matches nothing).
func matches(mark [32]byte, d []byte) bool {
	return mark != [32]byte{} && bytes.Equal(mark[:], d)
}

// markVerified sets one mark on key's record via set, if reuse is on and the record exists.
func (n *Node) markVerified(key instanceKey, set func(*verifiedInfo)) {
	if !n.reuseVerified {
		return
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(key); rec != nil {
		set(&rec.verified)
	}
}

// markVerifiedSet records that every candidate of the set with digest dc passed here.
func (n *Node) markVerifiedSet(key instanceKey, dc []byte) {
	n.markVerified(key, func(v *verifiedInfo) { v.set = digest32(dc) })
}

// markVerifiedReq records that the client request with digest dm passed here.
func (n *Node) markVerifiedReq(key instanceKey, dm []byte) {
	n.markVerified(key, func(v *verifiedInfo) { v.req = digest32(dm) })
}

// markOwnSigned records this node's own signed item (an ACCEPTED or RANKED) for key.
func (n *Node) markOwnSigned(key instanceKey, payload, sig []byte) {
	n.markVerified(key, func(v *verifiedInfo) { v.own = digest32(crypto.HashFields(payload, sig)) })
}

// markOwnPrepared records this node's own signed PREPARED for key.
func (n *Node) markOwnPrepared(key instanceKey, payload, sig []byte) {
	n.markVerified(key, func(v *verifiedInfo) { v.prepared = digest32(crypto.HashFields(payload, sig)) })
}

// isOwnPrepared reports whether payload/sig is exactly the PREPARED this node signed, per known.
func (known *verifiedInfo) isOwnPrepared(payload, sig []byte) bool {
	return known != nil && matches(known.prepared, crypto.HashFields(payload, sig))
}

// verifiedFor returns key's marks, or nil when reuse is off or there is no record.
func (n *Node) verifiedFor(key instanceKey) *verifiedInfo {
	if !n.reuseVerified {
		return nil
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	if rec == nil {
		return nil
	}
	v := rec.verified                                      // a copy: the record may change after the lock is released
	v.msgs = append([][32]byte(nil), rec.verified.msgs...) // the slice too
	return &v
}

// isOwnSigned reports whether payload/sig is this node's own item that known marks.
func (known *verifiedInfo) isOwnSigned(payload, sig []byte) bool {
	return known != nil && matches(known.own, crypto.HashFields(payload, sig))
}
