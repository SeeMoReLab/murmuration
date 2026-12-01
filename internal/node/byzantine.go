package node

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"regexp"
	"slices"
	"strings"

	"murmuration/internal/config"
	"murmuration/internal/llm"
	"murmuration/internal/pb"
)

// ByzantineBehavior enumerates the ways a faulty node can misbehave.
type ByzantineBehavior string

const (
	// ByzantineAlwaysReject — verifier always sends accept=false.
	ByzantineAlwaysReject ByzantineBehavior = "always_reject"

	// ByzantineWrongAnswer — when this node is the proposer it proposes a
	// clearly wrong answer; when it is a verifier it behaves honestly.
	ByzantineWrongAnswer ByzantineBehavior = "wrong_answer"

	// ByzantineSilent — verifier never responds (simulates timeout/crash).
	ByzantineSilent ByzantineBehavior = "silent"

	// ByzantineCrashSilent — the node stays up and receives every message, but does
	// nothing at all: it answers no RPC (each is held until its caller gives
	// up, as silent's), so it proposes nothing, relays nothing, applies no
	// COMMIT and takes no part in checkpointing (its checkpoint loop idles).
	// Unlike a crashed node (-crash), a call to it is not refused at once.
	ByzantineCrashSilent ByzantineBehavior = "crash_silent"

	// ByzantineEquivocate — verifier sends inconsistent accept/reject. With a
	// single proposer tallying acks this reduces to always_reject; it is kept
	// distinct because the paper names equivocation as its own attack (§1).
	ByzantineEquivocate ByzantineBehavior = "equivocate"

	// ByzantineInDark — in-dark attack (paper §4, attack 4.b). When this
	// node is the proposer it deliberately withholds the task from the f
	// highest-numbered peers, leaving them unaware of the request. As a
	// validator it behaves honestly.
	ByzantineInDark ByzantineBehavior = "in_dark"

	// ByzantineAggregation — aggregation attack (4.c). When this node is the
	// proposer it announces a result that does not match an honest
	// aggregation of the collected solutions/rankings. No effect on
	// VerificationProtocol, which has no aggregation step.
	ByzantineAggregation ByzantineBehavior = "aggregation"

	// ByzantineAuthentication — authentication attack (4.d). This node signs
	// the ACCEPTED messages it emits as a validator (and, on RankingProtocol,
	// its RANKED) with an invalid signature; honest proposers drop them in
	// validatePeerAccepted (validRanking for RANKED).
	ByzantineAuthentication ByzantineBehavior = "authentication"

	// ByzantineProposerEquivocate — proposer equivocation (§1, §5). When this
	// node is the VerificationProtocol/SelectionProtocol proposer it signs two
	// different ACCEPTs for one (p, n) — its honest answer for even-numbered
	// peers, a corrupted one for odd-numbered peers. No single peer can tell;
	// the conflict surfaces when the peers' evidence is compared (proofs.go),
	// which yields one PR penalty.
	ByzantineProposerEquivocate ByzantineBehavior = "proposer_equivocate"
)

// ByzantineAttack names what a rate-driven Byzantine node did in a round
// (ByzantineConfig.Rate), for telemetry. The node does not choose among them:
// the request's type and its own role fix which one a misbehaving round is.
type ByzantineAttack string

const (
	// AttackWrongAnswer — VerificationProtocol proposer: proposes a corrupted
	// answer instead of its own.
	AttackWrongAnswer ByzantineAttack = "wrong_answer"

	// AttackWrongSelection — SelectionProtocol proposer: announces the
	// worst-ranked candidate instead of the winner.
	AttackWrongSelection ByzantineAttack = "wrong_selection"

	// AttackWrongAggregation — RankingProtocol proposer: announces and commits
	// a candidate other than the aggregation's winner.
	AttackWrongAggregation ByzantineAttack = "wrong_aggregation"

	// AttackWrongCandidate — Selection/Ranking peer: sends a corrupted
	// candidate in its PREPARED instead of its own answer.
	AttackWrongCandidate ByzantineAttack = "wrong_candidate"

	// AttackColludeAccept — Verification/Selection validator with Collude:
	// sends ACCEPTED for an accomplice proposer's answer or pick that its own
	// judgment refuses. Not drawn: a colluder always backs an accomplice.
	AttackColludeAccept ByzantineAttack = "collude_accept"

	// AttackEquivocate — any proposer (protocol attacks): signs a second,
	// conflicting message for the same (p, n) for odd-numbered peers — an
	// ACCEPT over another answer (verification/selection), as
	// ByzantineProposerEquivocate does, or a RANK over C with its own
	// candidate's sentences swapped (ranking, byzEquivocalRank).
	AttackEquivocate ByzantineAttack = "equivocate"

	// AttackInDark — any proposer (protocol_all attacks): withholds the task from
	// the f highest-numbered peers, as ByzantineInDark does (targetPeers).
	AttackInDark ByzantineAttack = "in_dark"

	// AttackWithhold — Selection/Ranking proposer (protocol_all attacks): drops
	// collected entries down to the 2f+1 the quorum needs — on selection the
	// best-ranked peer candidates (byzWithholdCandidates), on ranking the peer
	// rankings whose absence changes the winner, toward its own candidate
	// (byzWithholdRankings). Every entry left is genuine, so nothing catches it.
	AttackWithhold ByzantineAttack = "withhold"

	// AttackWrongWeights — Ranking proposer (protocol attacks): misstates
	// P_agg, the rankers' weights, and aggregates with them (byzShadeWeights).
	// Half its misbehaving ranking rounds; the other half equivocate.
	AttackWrongWeights ByzantineAttack = "wrong_weights"

	// AttackBadSignature — validator or peer (protocol attacks): emits its
	// ACCEPTED, PREPARED or RANKED with a signature that does not verify, as
	// ByzantineAuthentication does.
	AttackBadSignature ByzantineAttack = "bad_signature"
)

// Attack families a rate-driven node draws from (ByzantineConfig.Attacks).
const (
	AttacksSolution = "solution" // wrong answer / selection / aggregation / candidate (the default)
	AttacksProtocol = "protocol" // equivocation, wrong ranking weights, invalid signatures

	// AttacksProtocolAll is the protocol family plus in-dark and withholding:
	// a proposer draws from its protocol's proposerProtocolAttacks.
	AttacksProtocolAll = "protocol_all"
)

// rateAttack is the attack a misbehaving round carries out, given the round's
// protocol and the node's role there; "" where the role has none (a
// verification validator only judges, so it can only collude).
func rateAttack(protocol config.ConsensusMode, proposer bool) ByzantineAttack {
	switch {
	case proposer && protocol == config.ModeVerification:
		return AttackWrongAnswer
	case proposer && protocol == config.ModeSelection:
		return AttackWrongSelection
	case proposer && protocol == config.ModeRanking:
		return AttackWrongAggregation
	case !proposer && (protocol == config.ModeSelection || protocol == config.ModeRanking):
		return AttackWrongCandidate
	}
	return ""
}

// protocolAttack is rateAttack for the protocol families: equivocation as a
// proposer (a conflicting ACCEPT on verification/selection, a conflicting
// RANK on ranking — or, in half the ranking rounds, wrong ranking weights:
// rankingAttack; with protocol_all, any of its protocol's proposer attacks:
// proposerAttack), and an invalid signature on its ACCEPTED, PREPARED or
// RANKED in any other role.
func protocolAttack(protocol config.ConsensusMode, proposer bool) ByzantineAttack {
	switch {
	case proposer:
		return AttackEquivocate
	case !proposer:
		return AttackBadSignature
	}
	return ""
}

// attackFor is the attack a misbehaving round of protocol carries out in this
// role, from the configured family; "" in every non-proposer role when
// ProposerOnly, and in a protocol Protocols leaves out.
func (b *ByzantineConfig) attackFor(protocol config.ConsensusMode, proposer bool) ByzantineAttack {
	if b.ProposerOnly && !proposer || b.Protocols != nil && !b.Protocols[protocol] {
		return ""
	}
	if b.Attacks == AttacksProtocol || b.Attacks == AttacksProtocolAll {
		return protocolAttack(protocol, proposer)
	}
	return rateAttack(protocol, proposer)
}

// ByzantineConfig is set on a node to make it misbehave.
//
// Behavior is the all-or-nothing mode: it fires on every round the node has
// the role for. Rate is the tunable alternative (cmd/bench -byzantine-config):
// the node misbehaves in Rate% of its eligible rounds, and the request's type
// and its role decide how (rateAttack). With Collude it also sends ACCEPTED
// for whatever an accomplice proposer (another Byzantine node) proposes.
type ByzantineConfig struct {
	Behavior ByzantineBehavior // which of the attack modes above is active ("" for none)

	RateDriven   bool                             // Rate below applies (a config may set only Behavior)
	Rate         float64                          // % of eligible rounds the node misbehaves in (0–100)
	Seed         uint64                           // seeds the per-round draws, so a run is reproducible
	Collude      bool                             // back accomplice proposers in the accept round
	Accomplices  map[int32]bool                   // the other Byzantine nodes, whose proposals a colluder accepts
	Attacks      string                           // the family a misbehaving round draws from: AttacksSolution ("" too), AttacksProtocol or AttacksProtocolAll
	ProposerOnly bool                             // misbehave only as the proposer: honest as a validator or peer
	Protocols    map[config.ConsensusMode]bool    // the request types it misbehaves in; nil: every type
	TypeRates    map[config.ConsensusMode]float64 // per request type, the % that replaces Rate for that type

	Victim    *int32 // the one peer an equivocating proposer's conflicting message goes to; nil: DefaultEquivocationVictim
	FirstReqs int64  // > 0: rate-driven attacks only on requests with τc ≤ this (a proposer's first requests); later ones are honest, not eligible

	Mix          map[config.ConsensusMode]map[ByzantineAttack]float64 // per type, each proposer attack's weight in an exact schedule (PlanAttacks); nil: drawn per request
	Schedule     map[string]ByzantineAttack                           // (c, τc) → its proposer attack, set by PlanAttacks; nil: drawn per request
	ScheduleNote string                                               // the schedule's counts, for the bench header
}

// String renders the config for logging: "honest" when nil (the common case —
// most nodes never have byzantine behavior set), else "byzantine(<mode>)", or
// "byzantine(rate=10%, colluding)" for a rate-driven node.
func (b *ByzantineConfig) String() string {
	if b == nil {
		return "honest"
	}
	var parts []string // the rendered pieces, the mode first
	if b.Behavior != "" {
		parts = append(parts, string(b.Behavior))
	}
	if b.RateDriven {
		parts = append(parts, "rate="+b.RateSpec())
	}
	return fmt.Sprintf("byzantine(%s)", strings.Join(parts, " "))
}

// RateSpec renders Rate and Collude compactly, e.g. "10%" or "10%, colluding".
func (b *ByzantineConfig) RateSpec() string {
	s := fmt.Sprintf("%g%%", b.Rate)
	switch b.Attacks {
	case AttacksProtocol:
		s += " protocol attacks"
	case AttacksProtocolAll:
		s += " all protocol attacks"
	}
	if b.ProposerOnly {
		s += ", proposer only"
	}
	if b.Protocols != nil {
		s += ", " + strings.Join(b.ProtocolList(), "/") + " only"
	}
	if b.Collude {
		s += ", colluding"
	}
	return s
}

// ProtocolList is Protocols' types in protocol order (verification,
// selection, ranking); nil when every type is attacked.
func (b *ByzantineConfig) ProtocolList() []string {
	if b.Protocols == nil {
		return nil
	}
	var out []string // the attacked types, in protocol order
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		if b.Protocols[m] {
			out = append(out, string(m))
		}
	}
	return out
}

// misbehaves draws whether node nodeID misbehaves in the request named by key
// (RequestKey): true in Rate% of requests. It is a pure function of (Seed,
// key, nodeID) — no RNG state — so the same (node, request) always gets the
// same answer, whatever the concurrency, and every decision site of one round
// agrees.
func (b *ByzantineConfig) misbehaves(nodeID int32, key string) bool {
	return b != nil && b.RateDriven && b.draw(nodeID, key) < b.Rate/100
}

// misbehavesIn is misbehaves for a request of protocol, at that type's rate
// in TypeRates if it has one, else at Rate.
func (b *ByzantineConfig) misbehavesIn(nodeID int32, key string, protocol config.ConsensusMode) bool {
	if b == nil || !b.RateDriven {
		return false
	}
	rate := b.Rate // the % this type misbehaves in
	if r, ok := b.TypeRates[protocol]; ok {
		rate = r
	}
	return b.draw(nodeID, key) < rate/100
}

// SoloLie is the draw for node nodeID answering request m alone, with no
// consensus (cmd/bench -solo-node): eligible when m's type is among Protocols
// and its τc within FirstReqs, lie when it then answers wrongly — the same
// pure draw (Seed, (c, τc), node id, the type's rate) as a consensus round's.
func (b *ByzantineConfig) SoloLie(nodeID int32, m *pb.ClientRequest) (eligible, lie bool) {
	protocol := config.ConsensusMode(m.GetType())
	if b == nil || !b.RateDriven || b.Protocols != nil && !b.Protocols[protocol] ||
		b.FirstReqs > 0 && m.GetTimestamp() > b.FirstReqs {
		return false, false
	}
	return true, b.misbehavesIn(nodeID, RequestKey(m), protocol)
}

// colludesWith reports whether this node backs proposer p's proposals.
func (b *ByzantineConfig) colludesWith(p int32) bool {
	return b != nil && b.Collude && b.Accomplices[p]
}

// draw returns a uniform value in [0,1) from (Seed, key, nodeID).
func (b *ByzantineConfig) draw(nodeID int32, key string) float64 {
	h := fnv.New64a()
	var buf [8]byte // little-endian encoding of the integer fields
	binary.LittleEndian.PutUint64(buf[:], b.Seed)
	h.Write(buf[:])
	h.Write([]byte(key))
	binary.LittleEndian.PutUint64(buf[:], uint64(uint32(nodeID)))
	h.Write(buf[:])
	return float64(mix64(h.Sum64())>>11) / (1 << 53)
}

// mix64 is the splitmix64 finalizer. FNV-1a alone leaves the high bits poorly
// mixed for short keys that differ only slightly (sequential τc), and the
// draw reads the high bits.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// DefaultEquivocationVictim is the peer an equivocating proposer sends its
// conflicting ACCEPT or RANK to when its config names none.
const DefaultEquivocationVictim int32 = 1

// equivocationVictim is the one peer this proposer's conflicting ACCEPT or
// RANK goes to: its config's victim (default node 1), or, when that is this
// node itself, the next node id after it.
func (n *Node) equivocationVictim() int32 {
	v := DefaultEquivocationVictim
	if b := n.getByzantine(); b != nil && b.Victim != nil {
		v = *b.Victim
	}
	if v != n.id {
		return v
	}
	ids := n.cfg.NodeIDs() // sorted
	for i, id := range ids {
		if id == n.id {
			return ids[(i+1)%len(ids)]
		}
	}
	return v
}

// equivocates reports whether this proposer signs two conflicting messages
// for req's attempt: the proposer_equivocate mode, or a rate-driven equivocate.
func (n *Node) equivocates(req *pb.ClientRequest, attempt int32) bool {
	if byz := n.proposerByzantine(attempt); byz != nil && byz.Behavior == ByzantineProposerEquivocate {
		return true
	}
	return n.byzAttack(req, config.ConsensusMode(req.Type), true, attempt) == AttackEquivocate
}

// wrongAnswer is this node's LLM's plausible wrong answer to m
// (llm.WrongAnswerPrompt): what a Byzantine node sends where an attack needs
// an answer of its own beside the honest one. One more LLM call.
func (n *Node) wrongAnswer(ctx context.Context, m *pb.ClientRequest) (string, error) {
	return n.llmClient.Generate(ctx, llm.WrongAnswerPrompt(m.Prompt))
}

// rankingAttack is a misbehaving ranking proposer's protocol attack in the
// request named by key: wrong ranking weights in half its rounds, equivocation
// in the other half. A second pure draw, so every decision site of a round agrees.
func (b *ByzantineConfig) rankingAttack(nodeID int32, key string) ByzantineAttack {
	if b.draw(nodeID, key+"/ranking") < 0.5 {
		return AttackWrongWeights
	}
	return AttackEquivocate
}

// RankingAttackForTest is rankingAttack, for tests choosing a request that
// draws a given ranking attack. Production code must never use this.
func (b *ByzantineConfig) RankingAttackForTest(nodeID int32, key string) ByzantineAttack {
	return b.rankingAttack(nodeID, key)
}

// weightedAttack is one proposer attack and its weight in the draw.
type weightedAttack struct {
	attack ByzantineAttack
	weight int
}

// proposerProtocolAttacks are the protocol attacks a misbehaving proposer
// draws from under protocol_all, per protocol, in proportion to their
// weights: equivocation twice as often as each of the others.
var proposerProtocolAttacks = map[config.ConsensusMode][]weightedAttack{
	config.ModeVerification: {{AttackEquivocate, 2}, {AttackInDark, 1}},
	config.ModeSelection:    {{AttackEquivocate, 2}, {AttackInDark, 1}, {AttackWithhold, 1}},
	config.ModeRanking:      {{AttackEquivocate, 2}, {AttackWrongWeights, 1}, {AttackInDark, 1}, {AttackWithhold, 1}}, // wrong weights is the aggregation attack
}

// proposerAttack is a misbehaving proposer's protocol attack in the request
// named by key: one of its protocol's proposerProtocolAttacks, by weight.
// A second pure draw, so every decision site of a round agrees.
func (b *ByzantineConfig) proposerAttack(nodeID int32, key string, protocol config.ConsensusMode) ByzantineAttack {
	attacks := proposerProtocolAttacks[protocol] // this protocol's proposer attacks
	total := 0                                   // sum of their weights
	for _, a := range attacks {
		total += a.weight
	}
	if total == 0 {
		return AttackEquivocate
	}
	x := int(b.draw(nodeID, key+"/proposer") * float64(total)) // the weight unit drawn
	for _, a := range attacks {
		if x < a.weight {
			return a.attack
		}
		x -= a.weight
	}
	return attacks[len(attacks)-1].attack
}

// ProposerAttacks lists the protocol attacks a proposer of protocol can carry
// out under protocol_all, in proposerProtocolAttacks order.
func ProposerAttacks(protocol config.ConsensusMode) []ByzantineAttack {
	var out []ByzantineAttack // the attacks, weights dropped
	for _, a := range proposerProtocolAttacks[protocol] {
		out = append(out, a.attack)
	}
	return out
}

// MixAttacks is the proposer attacks a mix (PlanAttacks) may give protocol's
// requests in an attack family: protocol_all, its proposerProtocolAttacks;
// solution, its one solution attack (rateAttack: a wrong answer, a wrong
// selection, a wrong aggregation); none for the protocol family.
func MixAttacks(family string, protocol config.ConsensusMode) []ByzantineAttack {
	switch family {
	case AttacksProtocolAll:
		return ProposerAttacks(protocol)
	case "", AttacksSolution:
		if a := rateAttack(protocol, true); a != "" {
			return []ByzantineAttack{a}
		}
	}
	return nil
}

// PlannedRequest is one request a node will propose, for PlanAttacks.
type PlannedRequest struct {
	Key      string               // (c, τc), RequestKey
	Protocol config.ConsensusMode // its request type
	Group    string               // its benchmark (dataset): PlanAttacks draws within each group in proportion; "" for all: one group
}

// PlanAttacks fixes which of reqs — the requests node nodeID proposes — it
// attacks, and how, from Mix: per type, round(rate% × its requests) of them,
// split over the type's groups (each request's Group, its benchmark) in
// proportion to their sizes (largest remainder, ties to the earlier group
// name), the lowest seed draws within each group. The chosen requests are
// taken in turn across the groups (each group's in the order of a second
// draw) and given the type's attacks by weight (largest remainder, ties in
// ProposerAttacks order), so each attack too spreads over the groups. With
// every Group empty (one group) it is the plain draw over the type. The rate
// stays a rate; only the per-request coin flip goes. The attacks are the
// family's (MixAttacks): protocol_all's, or the solution attack of each type.
func (b *ByzantineConfig) PlanAttacks(nodeID int32, reqs []PlannedRequest) {
	byType := map[config.ConsensusMode]map[string][]string{} // type → group → request keys
	for _, r := range reqs {
		if byType[r.Protocol] == nil {
			byType[r.Protocol] = map[string][]string{}
		}
		byType[r.Protocol][r.Group] = append(byType[r.Protocol][r.Group], r.Key)
	}
	b.Schedule = map[string]ByzantineAttack{}
	var note []string // per type, "<type> k of n (attack c, …)"
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		groups, mix := byType[m], b.Mix[m]
		n := 0 // the type's requests
		for _, keys := range groups {
			n += len(keys)
		}
		if n == 0 || len(mix) == 0 || b.Protocols != nil && !b.Protocols[m] {
			continue
		}
		rate := b.Rate // this type's %
		if r, ok := b.TypeRates[m]; ok {
			rate = r
		}
		k := min(int(math.Round(rate/100*float64(n))), n) // requests it attacks
		byDraw := func(suffix string) func(x, y string) int {
			return func(x, y string) int {
				if c := cmpFloat(b.draw(nodeID, x+suffix), b.draw(nodeID, y+suffix)); c != 0 {
					return c
				}
				return strings.Compare(x, y)
			}
		}
		names := make([]string, 0, len(groups)) // group names, sorted
		for name := range groups {
			names = append(names, name)
		}
		slices.Sort(names)
		take := groupShares(k, names, groups)
		type pick struct {
			key string
			pos float64 // its place when the groups are taken in turn
			g   int
		}
		var picks []pick
		for g, name := range names {
			keys := slices.Clone(groups[name])
			slices.SortFunc(keys, byDraw("")) // lowest draws attack, as with a rate
			chosen := keys[:take[name]]
			slices.SortFunc(chosen, byDraw("/proposer")) // the order its attacks are given in
			for i, key := range chosen {
				picks = append(picks, pick{key, (float64(i) + 0.5) / float64(len(chosen)), g})
			}
		}
		slices.SortFunc(picks, func(x, y pick) int {
			if c := cmpFloat(x.pos, y.pos); c != 0 {
				return c
			}
			return x.g - y.g
		})
		counts := splitByWeight(k, MixAttacks(b.Attacks, m), mix)
		parts := []string{}
		i := 0 // next pick
		for _, a := range MixAttacks(b.Attacks, m) {
			for c := 0; c < counts[a]; c++ {
				b.Schedule[picks[i].key] = a
				i++
			}
			if counts[a] > 0 {
				parts = append(parts, fmt.Sprintf("%s %d", a, counts[a]))
			}
		}
		note = append(note, fmt.Sprintf("%s %d of %d (%s)", m, k, n, strings.Join(parts, ", ")))
	}
	b.ScheduleNote = strings.Join(note, "; ")
}

// groupShares splits k over the groups (names in order) in proportion to their
// sizes: floors of the exact shares, then one more each to the largest
// remainders, ties to the earlier name; never more than a group has.
func groupShares(k int, names []string, groups map[string][]string) map[string]int {
	n := 0
	for _, name := range names {
		n += len(groups[name])
	}
	out := map[string]int{}
	rem := make([]float64, len(names))
	left := k
	for i, name := range names {
		share := float64(k) * float64(len(groups[name])) / float64(n)
		out[name] = int(math.Floor(share))
		rem[i] = share - math.Floor(share)
		left -= out[name]
	}
	for ; left > 0; left-- {
		best := -1
		for i, name := range names {
			if out[name] < len(groups[name]) && (best < 0 || rem[i] > rem[best]) {
				best = i
			}
		}
		out[names[best]]++
		rem[best] = -1
	}
	return out
}

// splitByWeight splits k among attacks (in that order) by their weights in
// mix: floors of the exact shares, then one more each to the largest
// remainders, ties to the earlier attack.
func splitByWeight(k int, attacks []ByzantineAttack, mix map[ByzantineAttack]float64) map[ByzantineAttack]int {
	total := 0.0 // sum of the weights
	for _, a := range attacks {
		total += mix[a]
	}
	counts := map[ByzantineAttack]int{}
	if total <= 0 {
		return counts
	}
	rem := make([]float64, len(attacks)) // each attack's fractional share
	left := k                            // not yet given out
	for i, a := range attacks {
		share := float64(k) * mix[a] / total
		counts[a] = int(math.Floor(share))
		rem[i] = share - math.Floor(share)
		left -= counts[a]
	}
	for ; left > 0; left-- {
		best := -1 // the attack with the largest remainder still to get one
		for i := range attacks {
			if mix[attacks[i]] > 0 && (best < 0 || rem[i] > rem[best]) {
				best = i
			}
		}
		counts[attacks[best]]++
		rem[best] = -1
	}
	return counts
}

// cmpFloat orders two floats ascending.
func cmpFloat(x, y float64) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

// ProposerAttackForTest is proposerAttack, for tests choosing a request that
// draws a given proposer attack. Production code must never use this.
func (b *ByzantineConfig) ProposerAttackForTest(nodeID int32, key string, protocol config.ConsensusMode) ByzantineAttack {
	return b.proposerAttack(nodeID, key, protocol)
}

// byzWithholdCandidates drops peer candidates from C (node_id order) down to
// quorum, best-ranked first by order (Rank over C), never self's own: the
// solutions most likely to beat a lower-quality one are the ones left out
// (AttackWithhold). C as is when it holds no more than quorum.
func byzWithholdCandidates(candidates []*pb.Prepared, order []int, quorum int, self int32) []*pb.Prepared {
	extra := len(candidates) - quorum // how many it can drop and still meet the quorum
	if extra <= 0 {
		return candidates
	}
	drop := make(map[int]bool, extra) // indices into candidates left out
	for _, i := range order {
		if len(drop) == extra {
			break
		}
		if candidates[i].NodeId != self {
			drop[i] = true
		}
	}
	out := make([]*pb.Prepared, 0, len(candidates)-len(drop)) // C without the dropped, still in node_id order
	for i, c := range candidates {
		if !drop[i] {
			out = append(out, c)
		}
	}
	return out
}

// byzWithholdRankings drops peer rankings from L (node_id order) down to no
// fewer than quorum, choosing what to drop so the aggregation's winner
// changes (AttackWithhold): the first subset, fewest dropped first, that
// makes self's candidate win, else the first that makes any other candidate
// win, else the last peer ranking dropped. self's own ranking always stays.
// L as is when it holds no more than quorum.
func byzWithholdRankings(rankings []*pb.Ranked, candidates []*pb.Prepared, weights map[int32]float64, quorum int, self int32) []*pb.Ranked {
	var peers []int // indices of the peer rankings, the droppable ones
	for i, r := range rankings {
		if r.NodeId != self {
			peers = append(peers, i)
		}
	}
	extra := len(rankings) - quorum // how many it can drop and still meet the quorum
	if extra <= 0 || len(peers) == 0 {
		return rankings
	}
	without := func(drop map[int]bool) []*pb.Ranked { // L without the dropped, still in node_id order
		out := make([]*pb.Ranked, 0, len(rankings)-len(drop))
		for i, r := range rankings {
			if !drop[i] {
				out = append(out, r)
			}
		}
		return out
	}
	honest, err := aggregateRankings(rankings, candidates, weights) // the winner over the whole L
	if err != nil {
		return rankings
	}
	var changed []*pb.Ranked // the first subset whose winner is not the honest one
	for k := 1; k <= extra && k <= len(peers); k++ {
		for _, combo := range combinations(len(peers), k) {
			drop := make(map[int]bool, k) // the peer rankings this subset leaves out
			for _, j := range combo {
				drop[peers[j]] = true
			}
			sub := without(drop)
			w, err := aggregateRankings(sub, candidates, weights)
			if err != nil || w == honest {
				continue
			}
			if w == self {
				return sub
			}
			if changed == nil {
				changed = sub
			}
		}
	}
	if changed != nil {
		return changed
	}
	return without(map[int]bool{peers[len(peers)-1]: true})
}

// combinations returns every k-subset of {0, …, n−1} as ascending indices, in
// lexicographic order.
func combinations(n, k int) [][]int {
	var out [][]int // every subset found
	cur := []int{}  // the subset being built
	var rec func(int)
	rec = func(start int) {
		if len(cur) == k {
			out = append(out, slices.Clone(cur))
			return
		}
		for i := start; i < n; i++ {
			cur = append(cur, i)
			rec(i + 1)
			cur = cur[:len(cur)-1]
		}
	}
	rec(0)
	return out
}

// swapSentences returns answer with its first two sentences swapped — or,
// with fewer than two, its first two words — a different answer with no LLM
// call (a ranking proposer's equivocal candidate). Answer plus " ." if
// neither changes it.
func swapSentences(answer string) string {
	sentences := sentenceRE.FindAllString(answer, -1) // each sentence with its end punctuation
	parts := make([]string, 0, len(sentences))        // the trimmed sentences, or the words
	for _, s := range sentences {
		if s = strings.TrimSpace(s); s != "" {
			parts = append(parts, s)
		}
	}
	if len(parts) < 2 {
		parts = strings.Fields(answer)
	}
	if len(parts) >= 2 {
		parts[0], parts[1] = parts[1], parts[0]
		if out := strings.Join(parts, " "); out != answer {
			return out
		}
	}
	return answer + " ."
}

// sentenceRE matches one sentence: text up to and including its run of end
// punctuation, or the trailing text that has none.
var sentenceRE = regexp.MustCompile(`[^.!?]+(?:[.!?]+|$)`)

// byzShadeWeights returns a copy of pAgg with the weights misstated
// (AttackWrongWeights): self's raised to ceil, every other ranker's lowered
// to floor, so self's ranking dominates the aggregation. If that changes
// nothing (the certified weights are already those), self's — or the first
// ranker's — weight is raised by 1, so the lie is always there to catch.
func byzShadeWeights(pAgg []*pb.NodeWeight, self int32, floor, ceil float64) []*pb.NodeWeight {
	out := make([]*pb.NodeWeight, len(pAgg)) // the misstated P_agg, same rankers in the same order
	changed := false                         // whether any weight differs from the certified one
	bump := 0                                // the entry raised by 1 if nothing changed: self's, else the first
	for i, w := range pAgg {
		weight := floor
		if w.GetNodeId() == self {
			weight, bump = ceil, i
		}
		changed = changed || weight != w.GetWeight()
		out[i] = &pb.NodeWeight{NodeId: w.GetNodeId(), Weight: weight}
	}
	if !changed && len(out) > 0 {
		out[bump].Weight++
	}
	return out
}

// corruptSig flips one byte of sig, modelling the authentication attack (4.d).
// An empty signature is returned as-is, already invalid to any verifier.
func corruptSig(sig []byte) []byte {
	if len(sig) == 0 {
		return sig
	}
	bad := make([]byte, len(sig)) // mutable copy so the caller's original signature bytes are untouched
	copy(bad, sig)
	bad[0] ^= 0xFF // flip every bit of the first byte — guarantees the signature no longer verifies
	return bad
}

// ByzantineRound is what a rate-driven Byzantine node did in one round, for
// the bench's telemetry: whether the round was eligible (its role there has
// an attack: any proposer, a selection/ranking peer) and the attacks it
// carried out — none in an honest round; a selection peer may both send a
// wrong candidate and collude.
type ByzantineRound struct {
	Eligible bool
	Attacks  []ByzantineAttack
	Lie      string // the wrong answer it proposed (wrong_answer), "" otherwise
}

// SetByzantineConfig installs b as the node's whole byzantine config (nil:
// honest). It replaces whatever SetByzantineMode set.
func (n *Node) SetByzantineConfig(b *ByzantineConfig) {
	n.byzMu.Lock()
	defer n.byzMu.Unlock()
	n.byzantine = b
}

// byzAttack returns the rate-driven attack this node carries out for request
// m, in attempt a of a round of protocol where it is the proposer or a
// validator — "" in an honest round, where its role has none, with no Rate
// configured, or on any attempt after the first (a Byzantine node misbehaves
// on attempt 1 only). It records the decision for TakeByzantineRound.
func (n *Node) byzAttack(m *pb.ClientRequest, protocol config.ConsensusMode, proposer bool, attempt int32) ByzantineAttack {
	b := n.getByzantine()
	if b == nil || !b.RateDriven || attemptOf(attempt) > 1 {
		return ""
	}
	attack := b.attackFor(protocol, proposer) // what a misbehaving round is, in this role
	if attack == "" || b.FirstReqs > 0 && m.GetTimestamp() > b.FirstReqs {
		return ""
	}
	key := RequestKey(m)   // (c, τc): what the draw and the telemetry are keyed on
	if b.Schedule != nil { // an exact schedule (PlanAttacks): its attack, or honest
		attack = ""
		if proposer {
			attack = b.Schedule[key]
		}
		n.noteByzantine(key, attack)
		if attack != "" {
			nodeLog.Printf("[node %d] BYZANTINE (schedule): %s for req %s", n.id, attack, key)
		}
		return attack
	}
	if !b.misbehavesIn(n.id, key, protocol) {
		n.noteByzantine(key, "")
		return ""
	}
	switch {
	case proposer && b.Attacks == AttacksProtocolAll:
		attack = b.proposerAttack(n.id, key, protocol) // which of its protocol's proposer attacks
	case attack == AttackEquivocate && protocol == config.ModeRanking:
		attack = b.rankingAttack(n.id, key) // a ranking proposer has two protocol attacks
	}
	n.noteByzantine(key, attack)
	nodeLog.Printf("[node %d] BYZANTINE (rate): %s for req %s", n.id, attack, key)
	return attack
}

// crashSilent reports whether this node runs the crash_silent mode (ByzantineCrashSilent).
func (n *Node) crashSilent() bool {
	byz := n.getByzantine()
	return byz != nil && byz.Behavior == ByzantineCrashSilent
}

// byzBadSignature corrupts *sig, this validator's or peer's signature on its
// response to request m in attempt a of protocol, when it draws the
// rate-driven invalid-signature attack (AttackBadSignature).
func (n *Node) byzBadSignature(m *pb.ClientRequest, protocol config.ConsensusMode, attempt int32, sig *[]byte) {
	if n.byzAttack(m, protocol, false, attempt) != AttackBadSignature {
		return
	}
	nodeLog.Printf("[node %d] BYZANTINE (rate): invalid %s signature for req %s", n.id, protocol, RequestKey(m))
	*sig = corruptSig(*sig)
}

// byzColludes reports whether this validator sends ACCEPTED for proposer p's
// proposal in attempt a although its own judgment refuses it (Collude, p an
// accomplice, attempt 1 only), and records it.
func (n *Node) byzColludes(m *pb.ClientRequest, p int32, attempt int32) bool {
	if attemptOf(attempt) > 1 || !n.getByzantine().colludesWith(p) {
		return false
	}
	key := RequestKey(m) // (c, τc)
	n.noteByzantine(key, AttackColludeAccept)
	nodeLog.Printf("[node %d] BYZANTINE (collude): accepting accomplice %d's proposal for req %s", n.id, p, key)
	return true
}

// noteByzantine adds attack ("" for none) to this node's record for key.
func (n *Node) noteByzantine(key string, attack ByzantineAttack) {
	n.byzRounds.update(key, func(r ByzantineRound) ByzantineRound {
		if attack != AttackColludeAccept {
			r.Eligible = true // collusion isn't drawn, so it doesn't make a round eligible
		}
		if attack != "" && !slices.Contains(r.Attacks, attack) {
			r.Attacks = append(r.Attacks, attack)
		}
		return r
	})
}

// noteLie keeps the wrong answer this node proposed in the request named by
// key, for the bench's telemetry.
func (n *Node) noteLie(key, lie string) {
	n.byzRounds.update(key, func(r ByzantineRound) ByzantineRound {
		r.Lie = lie
		return r
	})
}

// TakeByzantineRound returns and clears what this node did as a rate-driven
// Byzantine node in the request named by key (RequestKey); the zero value if
// it reached no decision site.
func (n *Node) TakeByzantineRound(key string) ByzantineRound {
	r, _ := n.byzRounds.take(key)
	return r
}

// TakeAllByzantineRounds returns and clears every rate-driven decision this
// node recorded, by RequestKey.
func (n *Node) TakeAllByzantineRounds() map[string]ByzantineRound { return n.byzRounds.takeAll() }
