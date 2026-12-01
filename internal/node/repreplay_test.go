package node

import (
	"testing"

	"murmuration/internal/config"
)

// ReplayReputation appends each epoch's totals as applyTotals does, so it
// gives the same scores as a table fed the same entries, and each track takes
// its own values.
func TestReplayReputation(t *testing.T) {
	cfg := repCfg()
	cfg.ParticipationValue, cfg.SolutionValue, cfg.ProtocolPenaltyValue, cfg.SolutionPenaltyValue = 0.01, 0.02, 0.1, 0.3
	epochs := [][]EpochTotals{
		{{Node: 0, P: 15, SQ: []FamilyTotals{{Family: fam, S: 2}}}, {Node: 1, P: 12, XP: 1, SQ: []FamilyTotals{{Family: fam, X: 1}}}},
		{{Node: 0, P: 14, SQ: []FamilyTotals{{Family: fam, S: 1}}}, {Node: 1, P: 15, SQ: []FamilyTotals{{Family: fam, S: 1}}}},
	}
	rt := newReputationTable(cfg, config.DefaultMemoryWindow)
	for _, tot := range epochs {
		for _, x := range tot {
			rt.appendPR(x.Node, prEntry{p: x.P, x: x.XP})
			for _, f := range x.SQ {
				rt.appendSQ(f.Family, x.Node, sqEntry{s: f.S, x: f.X})
			}
		}
	}
	out, err := ReplayReputation(cfg, config.DefaultMemoryWindow, epochs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range out {
		if s.PR != rt.prScore(s.Node) || s.SQ[fam] != rt.sqScore(fam, s.Node) {
			t.Errorf("node %d: replay PR %v SQ %v, table PR %v SQ %v", s.Node, s.PR, s.SQ[fam], rt.prScore(s.Node), rt.sqScore(fam, s.Node))
		}
	}
	if _, err := ReplayReputation(cfg, config.DefaultMemoryWindow, [][]EpochTotals{epochs[0], epochs[1][:1]}); err == nil {
		t.Error("an epoch missing a node's totals was replayed")
	}
}
