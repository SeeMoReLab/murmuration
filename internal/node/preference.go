package node

import (
	"sync"

	"murmuration/internal/pki"
)

// Proposer preference mapping (paper §4, §6). Each client is paired with one
// node — the cluster has as many clients as nodes — and associated with an
// ordered proposer list r1, r2, …, rn that the client and every node agree
// on. Every node stores the whole table, one list per client.
//
// The lists start at InitialPreferenceOrder and rotate as a circular queue:
// once a request commits, the proposer that answered it moves to the head of
// that client's list (RotateToHead) — on the proposer when it finishes the
// round, on every replica when it applies the COMMIT, and on the client when
// the reply's proof verifies — but only for a request whose τc is above every
// τc that rotated that list before, so a late COMMIT of an older request
// never turns the list back, and the client and every node end on the
// proposer of the client's latest committed request whatever order the
// COMMITs and replies arrived in. Only commits move a list: a relay chain whose
// proposer's t_retry expires moves only its own request on (runRelayChain).
// Broadcast forwarding follows the head of these lists
// (request_handler.go), and every node answers only the proposer heading its
// list (awaitDesignated, request_handler.go).

// InitialPreferenceOrder returns client i's proposer order: cyclic from its
// paired node, nodeIDs[i], nodeIDs[i+1], …, nodeIDs[i-1] (mod n). Across all
// clients this is a Latin square, so each node heads exactly one client's
// list. Shared by the nodes (newPreferenceTable) and cmd/client, so the two
// cannot derive different orders.
func InitialPreferenceOrder(nodeIDs []int32, clientIdx int) []int32 {
	n := len(nodeIDs)
	order := make([]int32, n) // client i's proposer list, head first
	for k := range order {
		order[k] = nodeIDs[(clientIdx+k)%n]
	}
	return order
}

// preferenceTable is this node's copy of every client's proposer order.
type preferenceTable struct {
	mu        sync.RWMutex       // guards order and rotatedAt
	order     map[string][]int32 // client id (pki.ClientID(i)) → ordered proposer list
	rotatedAt map[string]int64   // client id → the τc whose commit last rotated its list (0: none yet)
}

// newPreferenceTable seeds the initial order for client-0 … client-{n-1}, one
// client per node.
func newPreferenceTable(nodeIDs []int32) *preferenceTable {
	t := &preferenceTable{order: make(map[string][]int32, len(nodeIDs)), rotatedAt: make(map[string]int64, len(nodeIDs))}
	for i := range nodeIDs {
		t.order[pki.ClientID(i)] = InitialPreferenceOrder(nodeIDs, i)
	}
	return t
}

// PreferenceOrder returns a copy of clientID's proposer order, or nil for a
// client with no paired node.
func (n *Node) PreferenceOrder(clientID string) []int32 {
	n.prefs.mu.RLock()
	defer n.prefs.mu.RUnlock()
	order, ok := n.prefs.order[clientID]
	if !ok {
		return nil
	}
	return append([]int32(nil), order...)
}

// RotateToHead returns a copy of order rotated so head comes first, keeping
// the cyclic order: [r1 r2 r3 r4] with head r3 gives [r3 r4 r1 r2]. An order
// that does not contain head is returned unchanged (as a copy). Shared by the
// nodes (rotatePreference) and cmd/client, so the two rotate identically.
func RotateToHead(order []int32, head int32) []int32 {
	out := make([]int32, 0, len(order)) // the rotated list
	for k, id := range order {
		if id == head {
			out = append(out, order[k:]...)
			return append(out, order[:k]...)
		}
	}
	return append(out, order...)
}

// rotatePreference moves proposer to the head of clientID's list for the
// commit of that client's request τc — only if τc is above every τc that
// rotated the list before. A COMMIT of an older request arriving late (a
// retry, a fetch, resolveByRequest, a certified CQ's absorb) is still
// applied, but leaves the list where the newer commit put it. A client with
// no list is ignored. A rotation wakes every node waiting to answer a
// proposer (awaitDesignated).
func (n *Node) rotatePreference(clientID string, proposer int32, tc int64) {
	if n.prefs == nil {
		return
	}
	n.prefs.mu.Lock()
	order, ok := n.prefs.order[clientID]
	if !ok || tc <= n.prefs.rotatedAt[clientID] {
		n.prefs.mu.Unlock()
		return
	}
	n.prefs.rotatedAt[clientID] = tc
	n.prefs.order[clientID] = RotateToHead(order, proposer)
	n.prefs.mu.Unlock()
	n.preferenceChanged()
}

// preferenceChanged wakes every awaitDesignated waiting for a list to rotate.
func (n *Node) preferenceChanged() {
	n.requests.mu.Lock()
	n.requests.signalChangedLocked()
	n.requests.mu.Unlock()
}

// SetPreferenceHeadForTest rotates clientID's list on this node so head comes
// first, as a commit at head would, without touching rotatedAt. Production
// code must never use this.
func (n *Node) SetPreferenceHeadForTest(clientID string, head int32) {
	n.prefs.mu.Lock()
	if order, ok := n.prefs.order[clientID]; ok {
		n.prefs.order[clientID] = RotateToHead(order, head)
	}
	n.prefs.mu.Unlock()
	n.preferenceChanged()
}
