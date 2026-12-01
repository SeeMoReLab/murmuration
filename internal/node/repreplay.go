package node

import (
	"fmt"
	"sort"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// Replay of the reputation series from a run's certified epoch totals, under
// other reputation values (cmd/repsim). Measurement only: nothing in the
// protocol reads it.

// EpochTotals is one node's totals in one certified epoch, as the epoch
// record carries them (TOT_e, wireTotals): participation P, PR penalties
// X_P, and per family S_a, X_{S,a} — in units, before any value weighs them.
type EpochTotals struct {
	Node int32          `json:"node"`
	P    float64        `json:"p"`
	XP   float64        `json:"xp"`
	SQ   []FamilyTotals `json:"sq"`
}

// FamilyTotals is one family's S_a, X_{S,a} of a node in one epoch.
type FamilyTotals struct {
	Family string  `json:"family"`
	S      float64 `json:"s"`
	X      float64 `json:"x"`
}

// ReplayedScore is one node's PR and SQ per family after the replay.
type ReplayedScore struct {
	Node int32
	PR   float64
	SQ   map[string]float64
}

// ApplicationFamilies is the SQ families, in the order GS and TOT_e list them.
func ApplicationFamilies() []string {
	return append([]string(nil), applicationFamilies...)
}

// epochTotalsOf is a record's totals as EpochTotals.
func epochTotalsOf(wt []*pb.NodeTotals) []EpochTotals {
	out := make([]EpochTotals, 0, len(wt))
	for _, nt := range wt {
		t := EpochTotals{Node: nt.GetNodeId(), P: nt.GetP(), XP: nt.GetXp()}
		for _, ft := range nt.GetSq() {
			t.SQ = append(t.SQ, FamilyTotals{Family: ft.GetFamily(), S: ft.GetS(), X: ft.GetX()})
		}
		out = append(out, t)
	}
	return out
}

// ReplayReputation appends each epoch's totals, oldest first, to a fresh
// reputation series under cfg with a window of window epochs — what
// applyTotals does at each stable epoch — and returns every node's PR and SQ
// at the end, by ascending id. With a run's own reputation config and
// memory.window it gives that run's final GS bit for bit; a node missing from
// an epoch's totals is refused.
func ReplayReputation(cfg config.ReputationConfig, window int, epochs [][]EpochTotals) ([]ReplayedScore, error) {
	rt := newReputationTable(cfg, window)
	var ids []int32
	for e, tot := range epochs {
		if e == 0 {
			for _, t := range tot {
				ids = append(ids, t.Node)
			}
			sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		}
		if len(tot) != len(ids) {
			return nil, fmt.Errorf("epoch %d of the replay has totals for %d nodes, the first %d", e+1, len(tot), len(ids))
		}
		for _, t := range tot {
			rt.appendPR(t.Node, prEntry{p: t.P, x: t.XP})
			for _, f := range t.SQ {
				rt.appendSQ(f.Family, t.Node, sqEntry{s: f.S, x: f.X})
			}
		}
	}
	out := make([]ReplayedScore, 0, len(ids))
	for _, id := range ids {
		s := ReplayedScore{Node: id, PR: rt.prScore(id), SQ: map[string]float64{}}
		for _, f := range applicationFamilies {
			s.SQ[f] = rt.sqScore(f, id)
		}
		out = append(out, s)
	}
	return out, nil
}
