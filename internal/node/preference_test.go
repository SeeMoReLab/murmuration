package node

import (
	"testing"

	"murmuration/internal/pki"
)

// TestInitialPreferenceOrderIsLatinSquare pins the paper §4.4 initial
// mapping: client i's list starts at its paired node, every list is a
// permutation of the cluster, and each node heads exactly one list.
func TestInitialPreferenceOrderIsLatinSquare(t *testing.T) {
	for _, n := range []int{4, 13} {
		ids := make([]int32, n)
		for i := range ids {
			ids[i] = int32(i)
		}
		node := &Node{prefs: newPreferenceTable(ids)}

		heads := make(map[int32]int) // node id → how many lists it heads
		for i := 0; i < n; i++ {
			order := node.PreferenceOrder(pki.ClientID(i))
			if len(order) != n {
				t.Fatalf("n=%d client-%d: len(order) = %d, want %d", n, i, len(order), n)
			}
			if order[0] != ids[i] {
				t.Errorf("n=%d client-%d: head = %d, want paired node %d", n, i, order[0], ids[i])
			}
			seen := make(map[int32]bool, n)
			for k, id := range order {
				if seen[id] {
					t.Fatalf("n=%d client-%d: node %d appears twice in %v", n, i, id, order)
				}
				seen[id] = true
				if want := ids[(i+k)%n]; id != want {
					t.Errorf("n=%d client-%d: order[%d] = %d, want %d (cyclic)", n, i, k, id, want)
				}
			}
			heads[order[0]]++
		}
		for _, id := range ids {
			if heads[id] != 1 {
				t.Errorf("n=%d: node %d heads %d lists, want exactly 1", n, id, heads[id])
			}
		}
	}
}

// TestPreferenceOrderUnknownClientAndCopy: a client with no paired node has
// no list, and callers cannot mutate the table through the returned slice.
func TestPreferenceOrderUnknownClientAndCopy(t *testing.T) {
	node := &Node{prefs: newPreferenceTable([]int32{0, 1, 2, 3})}
	if got := node.PreferenceOrder(pki.ClientID(4)); got != nil {
		t.Errorf("client-4 on n=4: got %v, want nil", got)
	}
	order := node.PreferenceOrder(pki.ClientID(1))
	order[0] = 99
	if got := node.PreferenceOrder(pki.ClientID(1)); got[0] != 1 {
		t.Errorf("mutating the returned slice changed the table: head = %d, want 1", got[0])
	}
}

// TestRotateToHead pins the circular-queue update applied after a request
// commits: the answering proposer moves to the head, the cyclic order is
// kept, and an unknown head leaves the list unchanged.
func TestRotateToHead(t *testing.T) {
	order := []int32{1, 2, 3, 0} // client-1's initial list on n=4
	cases := []struct {
		head int32
		want []int32
	}{
		{1, []int32{1, 2, 3, 0}}, // already the head
		{3, []int32{3, 0, 1, 2}}, // middle
		{0, []int32{0, 1, 2, 3}}, // last
		{9, []int32{1, 2, 3, 0}}, // not in the list
	}
	for _, c := range cases {
		got := RotateToHead(order, c.head)
		if len(got) != len(c.want) {
			t.Fatalf("head %d: got %v, want %v", c.head, got, c.want)
		}
		for k := range got {
			if got[k] != c.want[k] {
				t.Errorf("head %d: got %v, want %v", c.head, got, c.want)
				break
			}
		}
	}
	if order[0] != 1 || order[3] != 0 {
		t.Errorf("RotateToHead modified its input: %v", order)
	}
}

// TestRotatePreferenceUpdatesOnlyThatClient: a node's rotation touches the
// named client's list and nobody else's.
func TestRotatePreferenceUpdatesOnlyThatClient(t *testing.T) {
	node := &Node{prefs: newPreferenceTable([]int32{0, 1, 2, 3})}
	node.rotatePreference(pki.ClientID(1), 3, 1)
	if got := node.PreferenceOrder(pki.ClientID(1)); got[0] != 3 || got[1] != 0 || got[2] != 1 || got[3] != 2 {
		t.Errorf("client-1 after rotating to 3: %v, want [3 0 1 2]", got)
	}
	if got := node.PreferenceOrder(pki.ClientID(2)); got[0] != 2 {
		t.Errorf("client-2 changed: %v", got)
	}
	node.rotatePreference(pki.ClientID(9), 0, 1) // unknown client: no-op, no panic
}

// TestRotatePreferenceIgnoresOlderCommit: a COMMIT of an older request
// arriving late (a retry, a fetch, a certified CQ's absorb) leaves the list
// where the newer commit put it, so every node ends on the proposer of the
// client's latest committed request whatever order the COMMITs arrive in.
func TestRotatePreferenceIgnoresOlderCommit(t *testing.T) {
	inOrder := &Node{prefs: newPreferenceTable([]int32{0, 1, 2, 3})}
	inOrder.rotatePreference(pki.ClientID(0), 2, 4) // τc 4 committed at 2
	inOrder.rotatePreference(pki.ClientID(0), 1, 5) // τc 5 committed at 1
	late := &Node{prefs: newPreferenceTable([]int32{0, 1, 2, 3})}
	late.rotatePreference(pki.ClientID(0), 1, 5)
	late.rotatePreference(pki.ClientID(0), 2, 4) // τc 4's COMMIT arrives late: no rotation back
	late.rotatePreference(pki.ClientID(0), 3, 5) // τc 5 again (a second instance of it): no rotation either
	for _, nd := range []*Node{inOrder, late} {
		if got := nd.PreferenceOrder(pki.ClientID(0)); got[0] != 1 {
			t.Errorf("client-0 head %d after commits of τc 4 (at 2) and 5 (at 1), want 1: %v", got[0], got)
		}
	}
}
