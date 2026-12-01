package node

import (
	"fmt"
	"maps"
	"math"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// rateKeys is the number of request keys the rate tests draw over.
const rateKeys = 20000

func rateKey(i int) string { return fmt.Sprintf("client-%d/%d", i%4, i+1) }

func TestByzantineDrawIsDeterministicPerSeed(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Rate: 30, Seed: 7}
	other := &ByzantineConfig{RateDriven: true, Rate: 30, Seed: 8}
	differ, nodesDiffer := 0, 0
	for i := 0; i < 1000; i++ {
		got := b.misbehaves(2, rateKey(i))
		if again := b.misbehaves(2, rateKey(i)); again != got {
			t.Fatalf("key %s: two draws disagree", rateKey(i))
		}
		if other.misbehaves(2, rateKey(i)) != got {
			differ++
		}
		if b.misbehaves(3, rateKey(i)) != got {
			nodesDiffer++
		}
	}
	if differ == 0 {
		t.Fatal("a different seed gave the same decision on every key")
	}
	if nodesDiffer == 0 {
		t.Fatal("two nodes drew identically on every key")
	}
}

func TestByzantineRateAccuracy(t *testing.T) {
	for _, rate := range []float64{0, 10, 37.5, 100} {
		b := &ByzantineConfig{RateDriven: true, Rate: rate, Seed: 1}
		hits := 0
		for i := 0; i < rateKeys; i++ {
			if b.misbehaves(1, rateKey(i)) {
				hits++
			}
		}
		got := 100 * float64(hits) / rateKeys
		if math.Abs(got-rate) > 1.5 {
			t.Errorf("rate %g%%: misbehaved in %.2f%% of requests", rate, got)
		}
		if (rate == 0 && hits != 0) || (rate == 100 && hits != rateKeys) {
			t.Errorf("rate %g%%: %d/%d hits", rate, hits, rateKeys)
		}
	}
}

// The request's type and the node's role fix what a misbehaving round does.
func TestByzantineRateAttackByRole(t *testing.T) {
	for _, tc := range []struct {
		protocol config.ConsensusMode
		proposer bool
		want     ByzantineAttack
	}{
		{config.ModeVerification, true, AttackWrongAnswer},
		{config.ModeVerification, false, ""},
		{config.ModeSelection, true, AttackWrongSelection},
		{config.ModeSelection, false, AttackWrongCandidate},
		{config.ModeRanking, true, AttackWrongAggregation},
		{config.ModeRanking, false, AttackWrongCandidate},
	} {
		if got := rateAttack(tc.protocol, tc.proposer); got != tc.want {
			t.Errorf("%s proposer=%v: %q, want %q", tc.protocol, tc.proposer, got, tc.want)
		}
	}
}

func TestByzantineColludesOnlyWithAccomplices(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Collude: true, Accomplices: map[int32]bool{2: true}}
	if !b.colludesWith(2) || b.colludesWith(1) {
		t.Fatal("a colluder must back exactly its accomplices")
	}
	b.Collude = false
	if b.colludesWith(2) {
		t.Fatal("collusion off, yet it backs an accomplice")
	}
	var none *ByzantineConfig
	if none.colludesWith(2) || none.misbehaves(1, "client-0/1") {
		t.Fatal("a nil config misbehaves")
	}
	if (&ByzantineConfig{Behavior: ByzantineAlwaysReject, Rate: 100}).misbehaves(1, "client-0/1") {
		t.Fatal("a mode-only config draws rate-driven attacks")
	}
}

func TestByzantineProtocolAttackByRole(t *testing.T) {
	for _, tc := range []struct {
		protocol config.ConsensusMode
		proposer bool
		want     ByzantineAttack
	}{
		{config.ModeVerification, true, AttackEquivocate},
		{config.ModeSelection, true, AttackEquivocate},
		{config.ModeRanking, true, AttackEquivocate},
		{config.ModeVerification, false, AttackBadSignature},
		{config.ModeSelection, false, AttackBadSignature},
		{config.ModeRanking, false, AttackBadSignature},
	} {
		b := &ByzantineConfig{RateDriven: true, Attacks: AttacksProtocol}
		if got := b.attackFor(tc.protocol, tc.proposer); got != tc.want {
			t.Errorf("%s proposer=%v: %q, want %q", tc.protocol, tc.proposer, got, tc.want)
		}
		b.Attacks = "" // unset: the solution family
		if got, want := b.attackFor(tc.protocol, tc.proposer), rateAttack(tc.protocol, tc.proposer); got != want {
			t.Errorf("default family, %s proposer=%v: %q, want %q", tc.protocol, tc.proposer, got, want)
		}
	}
}

// TestByzShadeWeights: the misstated P_agg keeps L's rankers and order and
// always differs from the certified weights.
func TestByzShadeWeights(t *testing.T) {
	for _, certified := range [][]float64{{2, 2, 2}, {0.2, 0.2, 4}} {
		pAgg := []*pb.NodeWeight{{NodeId: 0, Weight: certified[0]}, {NodeId: 1, Weight: certified[1]}, {NodeId: 3, Weight: certified[2]}}
		got := byzShadeWeights(pAgg, 3, 0.2, 4)
		differs := false
		for i, w := range got {
			if w.NodeId != pAgg[i].NodeId {
				t.Fatalf("entry %d is node %d, want %d", i, w.NodeId, pAgg[i].NodeId)
			}
			differs = differs || w.Weight != pAgg[i].Weight
		}
		if !differs {
			t.Errorf("certified %v: shaded P_agg %v equals it", certified, got)
		}
	}
}

// TestRankingAttackSplit: a misbehaving ranking proposer's protocol attack
// is wrong ranking weights in about half its rounds, equivocation in the rest,
// and the same for one request every time.
func TestRankingAttackSplit(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Seed: 7, Attacks: AttacksProtocol}
	weights := 0 // requests drawing wrong ranking weights
	for i := 0; i < rateKeys; i++ {
		got := b.rankingAttack(3, rateKey(i))
		if got != b.rankingAttack(3, rateKey(i)) {
			t.Fatalf("%s: two draws differ", rateKey(i))
		}
		switch got {
		case AttackWrongWeights:
			weights++
		case AttackEquivocate:
		default:
			t.Fatalf("%s: %q", rateKey(i), got)
		}
	}
	if share := float64(weights) / rateKeys; math.Abs(share-0.5) > 0.02 {
		t.Errorf("wrong weights in %.3f of rounds, want about 0.5", share)
	}
}

// TestSwapSentences: the equivocal candidate differs from the answer, by
// swapped sentences, else swapped words.
func TestSwapSentences(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"First one. Second one! Third?", "Second one! First one. Third?"},
		{"alpha beta gamma", "beta alpha gamma"},
		{"same same", "same same ."},
		{"one", "one ."},
		{"", " ."},
	} {
		if got := swapSentences(tc.in); got != tc.want {
			t.Errorf("swapSentences(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestByzantineProposerOnly: with ProposerOnly a node keeps its proposer
// attacks and has none as a validator or peer, in both families.
func TestByzantineProposerOnly(t *testing.T) {
	for _, family := range []string{AttacksSolution, AttacksProtocol} {
		b := &ByzantineConfig{RateDriven: true, Attacks: family, ProposerOnly: true}
		for _, protocol := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
			full := &ByzantineConfig{RateDriven: true, Attacks: family}
			if got, want := b.attackFor(protocol, true), full.attackFor(protocol, true); got != want || got == "" {
				t.Errorf("%s %s proposer: %q, want %q", family, protocol, got, want)
			}
			if got := b.attackFor(protocol, false); got != "" {
				t.Errorf("%s %s validator: %q, want none", family, protocol, got)
			}
		}
	}
}

// TestByzantineProtocols: a node limited to some request types has no attack
// in the others, in any role.
func TestByzantineProtocols(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Protocols: map[config.ConsensusMode]bool{
		config.ModeVerification: true, config.ModeSelection: true}}
	for _, proposer := range []bool{true, false} {
		for _, protocol := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection} {
			if got, want := b.attackFor(protocol, proposer), rateAttack(protocol, proposer); got != want {
				t.Errorf("%s proposer=%v: %q, want %q", protocol, proposer, got, want)
			}
		}
		if got := b.attackFor(config.ModeRanking, proposer); got != "" {
			t.Errorf("ranking proposer=%v: %q, want none", proposer, got)
		}
	}
}

// TestByzantineTypeRates: a type with its own rate draws at it, any other
// at the node's rate.
func TestByzantineTypeRates(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Rate: 0, Seed: 1,
		TypeRates: map[config.ConsensusMode]float64{config.ModeVerification: 30, config.ModeSelection: 100}}
	hits := 0 // verification requests it misbehaves in, of 10000
	for i := 0; i < 10000; i++ {
		if b.misbehavesIn(3, rateKey(i), config.ModeVerification) {
			hits++
		}
		if !b.misbehavesIn(3, rateKey(i), config.ModeSelection) {
			t.Fatal("selection at 100% was honest")
		}
		if b.misbehavesIn(3, rateKey(i), config.ModeRanking) {
			t.Fatal("ranking at the node's 0% misbehaved")
		}
	}
	if hits < 2800 || hits > 3200 {
		t.Errorf("verification at 30%%: %d of 10000", hits)
	}
	var none *ByzantineConfig
	if none.misbehavesIn(3, rateKey(0), config.ModeVerification) {
		t.Error("nil config misbehaved")
	}
}

// TestProposerAttackAllSplit: under protocol_all a misbehaving proposer draws
// each of its protocol's attacks in about its weight's share, nothing else,
// and the same for one request every time.
func TestProposerAttackAllSplit(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Seed: 7, Attacks: AttacksProtocolAll}
	for protocol, attacks := range proposerProtocolAttacks {
		count := map[ByzantineAttack]int{} // requests drawing each attack
		for i := 0; i < rateKeys; i++ {
			got := b.proposerAttack(3, rateKey(i), protocol)
			if got != b.proposerAttack(3, rateKey(i), protocol) {
				t.Fatalf("%s %s: two draws differ", protocol, rateKey(i))
			}
			count[got]++
		}
		total := 0 // sum of the weights
		for _, a := range attacks {
			total += a.weight
		}
		for _, a := range attacks {
			want := float64(a.weight) / float64(total) // this attack's share
			if share := float64(count[a.attack]) / rateKeys; math.Abs(share-want) > 0.02 {
				t.Errorf("%s: %s in %.3f of rounds, want about %.3f", protocol, a.attack, share, want)
			}
			delete(count, a.attack)
		}
		if len(count) != 0 {
			t.Errorf("%s: drew attacks outside its list: %v", protocol, count)
		}
	}
}

// TestProtocolAllAttackByRole: protocol_all keeps the protocol family's roles
// — a proposer attack, an invalid signature in every other role.
func TestProtocolAllAttackByRole(t *testing.T) {
	all := &ByzantineConfig{RateDriven: true, Attacks: AttacksProtocolAll}
	old := &ByzantineConfig{RateDriven: true, Attacks: AttacksProtocol}
	for _, protocol := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		for _, proposer := range []bool{true, false} {
			if got, want := all.attackFor(protocol, proposer), old.attackFor(protocol, proposer); got != want {
				t.Errorf("%s proposer=%v: %q, want %q", protocol, proposer, got, want)
			}
		}
	}
}

// TestByzWithholdCandidates: the best-ranked peer candidates are dropped down
// to the quorum, never the proposer's own, and C stays in node_id order.
func TestByzWithholdCandidates(t *testing.T) {
	c := []*pb.Prepared{{NodeId: 0}, {NodeId: 1}, {NodeId: 2}, {NodeId: 3}}
	ids := func(cs []*pb.Prepared) []int32 {
		var out []int32
		for _, x := range cs {
			out = append(out, x.NodeId)
		}
		return out
	}
	for _, tc := range []struct {
		order  []int
		quorum int
		want   []int32
	}{
		{[]int{1, 0, 3, 2}, 3, []int32{0, 2, 3}},
		{[]int{3, 1, 0, 2}, 3, []int32{0, 2, 3}}, // self ranked first is kept, the next best goes
		{[]int{2, 0, 1, 3}, 2, []int32{1, 3}},
		{[]int{1, 0, 3, 2}, 4, []int32{0, 1, 2, 3}}, // nothing beyond the quorum
	} {
		if got := ids(byzWithholdCandidates(c, tc.order, tc.quorum, 3)); fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("order %v quorum %d: kept %v, want %v", tc.order, tc.quorum, got, tc.want)
		}
	}
}

// TestByzWithholdRankings: the peer rankings dropped are the ones whose
// absence makes the proposer's candidate win; with no such subset, one peer
// ranking still goes; the proposer's own ranking always stays.
func TestByzWithholdRankings(t *testing.T) {
	c := []*pb.Prepared{{NodeId: 0}, {NodeId: 1}, {NodeId: 2}, {NodeId: 3}}
	w := map[int32]float64{0: 1, 1: 1, 2: 1, 3: 1}
	ids := func(rs []*pb.Ranked) []int32 {
		var out []int32
		for _, r := range rs {
			out = append(out, r.NodeId)
		}
		return out
	}
	flips := []*pb.Ranked{
		{NodeId: 0, Order: []int32{0, 3, 1, 2}},
		{NodeId: 1, Order: []int32{0, 1, 2, 3}},
		{NodeId: 2, Order: []int32{3, 0, 1, 2}},
		{NodeId: 3, Order: []int32{3, 0, 1, 2}},
	}
	if win, _ := aggregateRankings(flips, c, w); win != 0 {
		t.Fatalf("honest winner %d, want 0", win)
	}
	kept := byzWithholdRankings(flips, c, w, 3, 3)
	if fmt.Sprint(ids(kept)) != "[0 2 3]" {
		t.Fatalf("kept %v, want [0 2 3]", ids(kept))
	}
	if win, _ := aggregateRankings(kept, c, w); win != 3 {
		t.Errorf("winner after withholding %d, want 3", win)
	}

	unanimous := []*pb.Ranked{
		{NodeId: 0, Order: []int32{0, 1, 2, 3}},
		{NodeId: 1, Order: []int32{0, 1, 2, 3}},
		{NodeId: 2, Order: []int32{0, 1, 2, 3}},
		{NodeId: 3, Order: []int32{0, 1, 2, 3}},
	}
	if got := ids(byzWithholdRankings(unanimous, c, w, 3, 3)); fmt.Sprint(got) != "[0 1 3]" {
		t.Errorf("no winner change possible: kept %v, want [0 1 3]", got)
	}
	if got := ids(byzWithholdRankings(unanimous[:3], c, w, 3, 3)); len(got) != 3 {
		t.Errorf("at the quorum: kept %v, want all 3", got)
	}
}

// TestPlanAttacksExactCounts: a mix gives exactly round(rate% × requests) attacks
// per type, split by weight, only on the node's own requests, the same every time.
func TestPlanAttacksExactCounts(t *testing.T) {
	newCfg := func() *ByzantineConfig {
		return &ByzantineConfig{RateDriven: true, Rate: 10.4, Seed: 67, Attacks: AttacksProtocolAll, ProposerOnly: true,
			TypeRates: map[config.ConsensusMode]float64{config.ModeVerification: 8.8, config.ModeSelection: 11.1, config.ModeRanking: 12.9},
			Mix: map[config.ConsensusMode]map[ByzantineAttack]float64{
				config.ModeVerification: {AttackEquivocate: 6, AttackInDark: 5},
				config.ModeSelection:    {AttackEquivocate: 3, AttackInDark: 2, AttackWithhold: 2},
				config.ModeRanking:      {AttackEquivocate: 3, AttackWrongWeights: 2, AttackInDark: 3},
			}}
	}
	sizes := map[config.ConsensusMode]int{config.ModeVerification: 125, config.ModeSelection: 63, config.ModeRanking: 62}
	var reqs []PlannedRequest // node 3's requests, 250 in all
	protocol := map[string]config.ConsensusMode{}
	tau := 0
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		for i := 0; i < sizes[m]; i++ {
			tau++
			k := fmt.Sprintf("client-3/%d", tau)
			reqs = append(reqs, PlannedRequest{Key: k, Protocol: m})
			protocol[k] = m
		}
	}
	b := newCfg()
	b.PlanAttacks(3, reqs)
	got := map[config.ConsensusMode]map[ByzantineAttack]int{}
	for k, a := range b.Schedule {
		m, ok := protocol[k]
		if !ok {
			t.Fatalf("scheduled %s, not one of the node's requests", k)
		}
		if got[m] == nil {
			got[m] = map[ByzantineAttack]int{}
		}
		got[m][a]++
	}
	for m, want := range newCfg().Mix {
		for a, w := range want {
			if got[m][a] != int(w) {
				t.Errorf("%s %s: %d attacks, want %d", m, a, got[m][a], int(w))
			}
		}
	}
	if len(b.Schedule) != 26 {
		t.Errorf("%d attacks, want 26", len(b.Schedule))
	}
	again := newCfg()
	again.PlanAttacks(3, reqs)
	if !maps.Equal(b.Schedule, again.Schedule) {
		t.Error("two plans over the same requests differ")
	}
}

// TestSplitByWeight: floors of the shares, then the largest remainders.
func TestSplitByWeight(t *testing.T) {
	attacks := []ByzantineAttack{AttackEquivocate, AttackInDark, AttackWithhold}
	got := splitByWeight(7, attacks, map[ByzantineAttack]float64{AttackEquivocate: 2, AttackInDark: 1, AttackWithhold: 1})
	if got[AttackEquivocate] != 3 || got[AttackInDark] != 2 || got[AttackWithhold] != 2 {
		t.Errorf("7 by 2:1:1 = %v, want 3/2/2 (3.5, 1.75, 1.75: the two .75 remainders first)", got)
	}
	if got := splitByWeight(5, attacks, map[ByzantineAttack]float64{AttackEquivocate: 1}); got[AttackEquivocate] != 5 || got[AttackInDark] != 0 {
		t.Errorf("an attack without weight got some: %v", got)
	}
}

// An equivocating proposer's conflicting message goes to one victim: node 1
// by default, the configured one otherwise, and the next id when the victim
// would be the proposer itself.
func TestEquivocationVictim(t *testing.T) {
	cfg := simConfig() // n = 4: ids 0–3
	for _, tc := range []struct {
		self   int32
		victim *int32
		want   int32
	}{
		{3, nil, 1},
		{1, nil, 2},
		{3, ptr32(2), 2},
		{2, ptr32(2), 3},
		{3, ptr32(3), 0},
	} {
		n := New(tc.self, cfg, nil, nil, &ByzantineConfig{Behavior: ByzantineProposerEquivocate, Victim: tc.victim}, nil, nil)
		if got := n.equivocationVictim(); got != tc.want {
			t.Errorf("node %d, victim %v: got %d, want %d", tc.self, tc.victim, got, tc.want)
		}
	}
}

func ptr32(v int32) *int32 { return &v }

// A wrong selection announces the worst-ranked candidate whose text differs
// from the winner's, or the worst-ranked one when every candidate is the same.
func TestByzOtherCandidate(t *testing.T) {
	for _, tc := range []struct {
		order   []int
		answers []string
		want    int
	}{
		{[]int{0, 1, 2}, []string{"a", "bb", "ccc"}, 2},
		{[]int{0, 1, 2}, []string{"a", "bb", "a"}, 1},
		{[]int{2, 0, 1}, []string{"x", "x", "x"}, 1},
	} {
		if got := byzOtherCandidate(tc.order, tc.answers); got != tc.want {
			t.Errorf("order %v answers %v: got %d, want %d", tc.order, tc.answers, got, tc.want)
		}
	}
}

// With FirstReqs set, a request whose τc is past it is never attacked, and
// is not an eligible round.
func TestByzantineFirstRequests(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Rate: 100, ProposerOnly: true, FirstReqs: 5}
	n := New(3, simConfig(), nil, nil, b, nil, nil)
	for _, ts := range []int64{1, 5, 6, 100} {
		m := &pb.ClientRequest{ClientId: "client-3", Timestamp: ts, Type: string(config.ModeVerification)}
		got := n.byzAttack(m, config.ModeVerification, true, 1)
		if want := ts <= 5; (got != "") != want {
			t.Errorf("τc %d: attack %q, want attacked %v", ts, got, want)
		}
		if r := n.TakeByzantineRound(RequestKey(m)); r.Eligible != (ts <= 5) {
			t.Errorf("τc %d: eligible %v", ts, r.Eligible)
		}
	}
}

// TestSoloLie: a solo agent's draw is the consensus draw at the type's rate,
// only for the types listed and τc within first_requests.
func TestSoloLie(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Rate: 30, Seed: 7, FirstReqs: 100,
		Protocols: map[config.ConsensusMode]bool{config.ModeVerification: true, config.ModeSelection: true},
		TypeRates: map[config.ConsensusMode]float64{config.ModeSelection: 60}}
	lies := 0
	for i := 0; i < 400; i++ {
		m := &pb.ClientRequest{ClientId: fmt.Sprintf("client-%d", i%4), Timestamp: int64(i/4 + 1), Type: string(config.ModeVerification)}
		if i%2 == 1 {
			m.Type = string(config.ModeSelection)
		}
		eligible, lie := b.SoloLie(2, m)
		if !eligible {
			t.Fatalf("request %s not eligible", RequestKey(m))
		}
		if lie != b.misbehavesIn(2, RequestKey(m), config.ConsensusMode(m.Type)) {
			t.Fatalf("request %s: solo draw differs from the consensus draw", RequestKey(m))
		}
		if lie {
			lies++
		}
	}
	if lies == 0 || lies == 400 {
		t.Fatalf("lies = %d of 400", lies)
	}
	for _, m := range []*pb.ClientRequest{
		{ClientId: "client-0", Timestamp: 5, Type: string(config.ModeRanking)},        // type not listed
		{ClientId: "client-0", Timestamp: 101, Type: string(config.ModeVerification)}, // past first_requests
	} {
		if eligible, lie := b.SoloLie(2, m); eligible || lie {
			t.Fatalf("request %s %s: eligible %v lie %v", RequestKey(m), m.Type, eligible, lie)
		}
	}
	var honest *ByzantineConfig
	if eligible, lie := honest.SoloLie(2, &pb.ClientRequest{Timestamp: 1}); eligible || lie {
		t.Fatal("an honest agent drew a lie")
	}
}

// TestPlanAttacksPerGroup: a type's attacks are drawn within each group (benchmark) in proportion to its
// requests, and each attack spreads over the groups — exp1's ranking, 31 + 31 requests, 8 attacks: 4 + 4.
func TestPlanAttacksPerGroup(t *testing.T) {
	b := &ByzantineConfig{RateDriven: true, Rate: 10.4, Seed: 67, Attacks: AttacksProtocolAll, ProposerOnly: true,
		TypeRates: map[config.ConsensusMode]float64{config.ModeSelection: 11.1, config.ModeRanking: 12.9},
		Mix: map[config.ConsensusMode]map[ByzantineAttack]float64{
			config.ModeSelection: {AttackEquivocate: 3, AttackInDark: 2, AttackWithhold: 2},
			config.ModeRanking:   {AttackEquivocate: 3, AttackWrongWeights: 5},
		}}
	group := map[string]string{}
	var reqs []PlannedRequest
	add := func(m config.ConsensusMode, g string, n int) {
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("client-3/%d", len(reqs)+1)
			reqs = append(reqs, PlannedRequest{Key: k, Protocol: m, Group: g})
			group[k] = g
		}
	}
	add(config.ModeRanking, "mtbench", 31)
	add(config.ModeRanking, "soda", 31)
	for _, g := range []string{"bigobench", "coffe", "mercury"} {
		add(config.ModeSelection, g, 16)
	}
	add(config.ModeSelection, "effibench", 15)
	b.PlanAttacks(3, reqs)
	per := map[string]int{}                       // group → attacks
	kinds := map[string]map[ByzantineAttack]int{} // group → attack → count
	for k, a := range b.Schedule {
		g := group[k]
		per[g]++
		if kinds[g] == nil {
			kinds[g] = map[ByzantineAttack]int{}
		}
		kinds[g][a]++
	}
	if per["mtbench"] != 4 || per["soda"] != 4 {
		t.Fatalf("ranking attacks per group %v, want 4 + 4", per)
	}
	for _, g := range []string{"mtbench", "soda"} {
		if kinds[g][AttackEquivocate] == 0 || kinds[g][AttackWrongWeights] == 0 {
			t.Errorf("%s gets %v: each ranking attack should reach both groups", g, kinds[g])
		}
	}
	sel := per["bigobench"] + per["coffe"] + per["mercury"] + per["effibench"]
	if sel != 7 {
		t.Fatalf("selection attacks %d, want 7", sel)
	}
	for _, g := range []string{"bigobench", "coffe", "mercury", "effibench"} {
		if per[g] < 1 || per[g] > 2 {
			t.Errorf("selection group %s: %d attacks, want 1–2 (7 over 16/16/16/15)", g, per[g])
		}
	}
	// One group (no Group set) is the plain draw: the same schedule as before the groups.
	one := make([]PlannedRequest, len(reqs))
	for i, r := range reqs {
		one[i] = PlannedRequest{Key: r.Key, Protocol: r.Protocol}
	}
	b.PlanAttacks(3, one)
	if len(b.Schedule) != 15 {
		t.Fatalf("one group: %d attacks, want 15", len(b.Schedule))
	}
}
