package main

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"murmuration/internal/config"
	"murmuration/internal/node"
)

// ─── rate-driven byzantine config (-byzantine-config) ────────────────────────
//
// A YAML file that makes chosen nodes misbehave in a share of their rounds
// (every field, annotated; not one consistent file):
//
//	seed: 42
//	allow_exceed_f: false          # more than f listed nodes is a load error unless true
//	collude: false                 # listed nodes ACCEPT each other's proposals
//	attacks: solution              # solution (default) | protocol | protocol_all
//	proposer_only: false           # misbehave only in rounds it proposes
//	protocols: [verification, selection, ranking]   # request types it misbehaves in (default all)
//	rates: {verification: 20, selection: 40}         # per-type % in place of the node's
//	first_requests: 0              # > 0: attack only requests with τc ≤ this
//	victim: 1                      # the peer an equivocating proposer's second message goes to
//	mix: {verification: {wrong_answer: 1}}           # exact counts per type, split by weight (planAttacks)
//	nodes: {2: 10}                 # node id → % of its eligible rounds
//
// The request's type and the node's role pick the attack (node.rateAttack,
// node.protocolAttack). mix needs attacks protocol_all or solution,
// proposer_only and -testset. Examples: paper_experiments/configs/byz_*.yaml.

// byzantineFile is the -byzantine-config YAML.
type byzantineFile struct {
	Seed         uint64             `yaml:"seed"`           // seeds every node's per-round draws
	AllowExceedF bool               `yaml:"allow_exceed_f"` // permit more than f Byzantine nodes
	Collude      bool               `yaml:"collude"`        // listed nodes back each other's proposals
	Attacks      string             `yaml:"attacks"`        // solution (default) | protocol | protocol_all
	ProposerOnly bool               `yaml:"proposer_only"`  // misbehave only as the proposer
	Protocols    []string           `yaml:"protocols"`      // request types it misbehaves in; empty: every type
	Rates        map[string]float64 `yaml:"rates"`          // request type → % of its eligible rounds of that type, replacing the node's
	Nodes        map[int32]float64  `yaml:"nodes"`          // node id → % of eligible rounds it misbehaves in
	Victim       *int32             `yaml:"victim"`         // the peer an equivocating proposer's conflicting message goes to; absent: node 1
	FirstReqs    int64              `yaml:"first_requests"` // > 0: attack only requests with τc ≤ this; later ones are honest

	Mix map[string]map[string]float64 `yaml:"mix"` // request type → proposer attack → weight: exact counts per rate (planAttacks)
}

// loadByzantineConfig reads and validates a -byzantine-config file against
// the cluster cfg and the legacy -byzantine spec, returning one
// node.ByzantineConfig per listed node.
func loadByzantineConfig(path string, cfg *config.Config, legacy []byzantineSpec) (map[int32]*node.ByzantineConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseByzantineConfig(raw, cfg, legacy)
}

// parseByzantineConfig is loadByzantineConfig over the file's bytes.
func parseByzantineConfig(raw []byte, cfg *config.Config, legacy []byzantineSpec) (map[int32]*node.ByzantineConfig, error) {
	var f byzantineFile
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true) // a misspelled key is an error, not a silently honest node
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("byzantine config: %w", err)
	}
	if len(f.Nodes) == 0 {
		return nil, fmt.Errorf("byzantine config: no nodes listed")
	}
	if len(f.Nodes) > cfg.Consensus.MaxFaults && !f.AllowExceedF {
		return nil, fmt.Errorf("byzantine config: %d Byzantine nodes > f=%d (set allow_exceed_f: true to run past the fault bound)",
			len(f.Nodes), cfg.Consensus.MaxFaults)
	}
	switch f.Attacks {
	case "", node.AttacksSolution, node.AttacksProtocol, node.AttacksProtocolAll:
	default:
		return nil, fmt.Errorf("byzantine config: attacks %q is not solution, protocol or protocol_all", f.Attacks)
	}
	var protocols map[config.ConsensusMode]bool // nil: every type
	for _, p := range f.Protocols {
		m, err := config.ParseMode(p)
		if err != nil {
			return nil, fmt.Errorf("byzantine config: protocols: %w", err)
		}
		if protocols == nil {
			protocols = map[config.ConsensusMode]bool{}
		}
		protocols[m] = true
	}
	var typeRates map[config.ConsensusMode]float64 // nil: every type at the node's rate
	for p, r := range f.Rates {
		m, err := config.ParseMode(p)
		if err != nil {
			return nil, fmt.Errorf("byzantine config: rates: %w", err)
		}
		if r < 0 || r > 100 {
			return nil, fmt.Errorf("byzantine config: rates: %s %g is outside [0, 100]", m, r)
		}
		if protocols != nil && !protocols[m] {
			return nil, fmt.Errorf("byzantine config: rates: %s is not in protocols", m)
		}
		if typeRates == nil {
			typeRates = map[config.ConsensusMode]float64{}
		}
		typeRates[m] = r
	}
	mix, err := parseMix(f, protocols)
	if err != nil {
		return nil, err
	}
	if f.Collude && len(f.Nodes) < 2 {
		return nil, fmt.Errorf("byzantine config: collude needs at least 2 Byzantine nodes, have %d", len(f.Nodes))
	}
	known := map[int32]bool{} // the cluster's node ids
	for _, id := range cfg.NodeIDs() {
		known[id] = true
	}
	if f.FirstReqs < 0 {
		return nil, fmt.Errorf("byzantine config: first_requests %d is negative", f.FirstReqs)
	}
	if f.Victim != nil && !known[*f.Victim] {
		return nil, fmt.Errorf("byzantine config: victim %d is not in the cluster config", *f.Victim)
	}
	inLegacy := map[int32]bool{} // nodes the -byzantine flag already sets
	for _, b := range legacy {
		inLegacy[b.nodeID] = true
	}

	out := make(map[int32]*node.ByzantineConfig, len(f.Nodes))
	for id, rate := range f.Nodes {
		switch {
		case !known[id]:
			return nil, fmt.Errorf("byzantine config: node %d is not in the cluster config", id)
		case inLegacy[id]:
			return nil, fmt.Errorf("byzantine config: node %d is also set by -byzantine; use one or the other", id)
		case rate < 0 || rate > 100:
			return nil, fmt.Errorf("byzantine config: node %d rate %g is outside [0, 100]", id, rate)
		}
		// The node's ByzantineConfig is seeded and rate-driven; collusion is per the file.
		b := &node.ByzantineConfig{RateDriven: true, Rate: rate, Seed: f.Seed, Collude: f.Collude, Attacks: f.Attacks,
			ProposerOnly: f.ProposerOnly, Protocols: protocols, TypeRates: typeRates, Mix: mix, Victim: f.Victim, FirstReqs: f.FirstReqs}

		if f.Collude {
			b.Accomplices = map[int32]bool{}
			for other := range f.Nodes {
				if other != id {
					b.Accomplices[other] = true
				}
			}
		}
		out[id] = b
	}
	return out, nil
}

// parseMix checks the file's mix: protocol_all or solution, proposer_only, every type it
// names attacked (in protocols) and only with its family's proposer attacks (node.MixAttacks), at
// positive weights, and a mix for every type attacked.
func parseMix(f byzantineFile, protocols map[config.ConsensusMode]bool) (map[config.ConsensusMode]map[node.ByzantineAttack]float64, error) {
	if len(f.Mix) == 0 {
		return nil, nil
	}
	if f.Attacks == node.AttacksProtocol || !f.ProposerOnly {
		return nil, fmt.Errorf("byzantine config: mix needs attacks: protocol_all or solution, and proposer_only: true")
	}
	mix := map[config.ConsensusMode]map[node.ByzantineAttack]float64{}
	for p, weights := range f.Mix {
		m, err := config.ParseMode(p)
		if err != nil {
			return nil, fmt.Errorf("byzantine config: mix: %w", err)
		}
		if protocols != nil && !protocols[m] {
			return nil, fmt.Errorf("byzantine config: mix: %s is not in protocols", m)
		}
		mix[m] = map[node.ByzantineAttack]float64{}
		for a, w := range weights {
			attack := node.ByzantineAttack(a)
			if !slices.Contains(node.MixAttacks(f.Attacks, m), attack) {
				return nil, fmt.Errorf("byzantine config: mix: %s has no proposer attack %q (have %v)", m, a, node.MixAttacks(f.Attacks, m))
			}
			if w <= 0 {
				return nil, fmt.Errorf("byzantine config: mix: %s %s weight %g is not positive", m, a, w)
			}
			mix[m][attack] = w
		}
	}
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		if (protocols == nil || protocols[m]) && mix[m] == nil {
			return nil, fmt.Errorf("byzantine config: mix: no entry for %s (leave it out of protocols to keep it honest)", m)
		}
	}
	return mix, nil
}

// planAttacks fixes each mixed node's schedule over the jobs it is the
// designated proposer of (node.PlanAttacks, drawn within each benchmark — the
// job's dataset — in proportion); a no-op without mix.
func planAttacks(byzRates map[int32]*node.ByzantineConfig, jobs []job) {
	for id, b := range byzRates {
		if b.Mix == nil {
			continue
		}
		var reqs []node.PlannedRequest // the requests it proposes, within first_requests
		for _, j := range jobs {
			if int32(j.proposer) == id && (b.FirstReqs == 0 || j.timestamp <= b.FirstReqs) {
				group := "" // its benchmark: attacks are drawn within each in proportion
				if j.ds != nil {
					group = j.ds.Name()
				}
				reqs = append(reqs, node.PlannedRequest{Key: fmt.Sprintf("%s/%d", j.client, j.timestamp), Protocol: j.reqType,
					Group: group})
			}
		}
		b.PlanAttacks(id, reqs)
	}
}

// sortedByzIDs returns rates' node ids in ascending order.
func sortedByzIDs(rates map[int32]*node.ByzantineConfig) []int32 {
	ids := make([]int32, 0, len(rates))
	for id := range rates {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// printByzantineLines is the header's byzantine section: the legacy spec,
// then each rate-driven node's rate.
func printByzantineLines(byzSpec string, rates map[int32]*node.ByzantineConfig) {
	if byzSpec != "" {
		fmt.Printf("  byzantine    = %s\n", byzSpec)
	}
	for i, id := range sortedByzIDs(rates) {
		b := rates[id]
		if i == 0 {
			fmt.Printf("  byz rates    = seed %d\n", b.Seed)
		}
		colluding := ""
		if b.Collude {
			colluding = ", colludes with the others"
		}
		family := node.AttacksSolution // the attack family it draws from
		if b.Attacks != "" {
			family = b.Attacks
		}
		roles := "eligible rounds" // the rounds its rate applies to
		if b.ProposerOnly {
			roles = "rounds it proposes"
		}
		if types := b.ProtocolList(); types != nil {
			roles += " (" + strings.Join(types, ", ") + " only)"
		}
		fmt.Printf("    node %-7d misbehaves in %s of %s with %s attacks%s\n", id, rateLabel(b), roles, family, colluding)
		if b.ScheduleNote != "" {
			fmt.Printf("      exact schedule: %s\n", b.ScheduleNote)
		}
	}
}

// rateLabel renders b's rate: "10%", or with per-type rates
// "verification 20%, selection 40%", plus "10% otherwise" when a type the
// node attacks has none of its own.
func rateLabel(b *node.ByzantineConfig) string {
	if b.TypeRates == nil {
		return fmt.Sprintf("%g%%", b.Rate)
	}
	var parts []string // "<type> <rate>%" per type with its own rate
	rest := false      // a type it attacks at the node's rate
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		if r, ok := b.TypeRates[m]; ok {
			parts = append(parts, fmt.Sprintf("%s %g%%", m, r))
		} else if b.Protocols == nil || b.Protocols[m] {
			rest = true
		}
	}
	if rest {
		parts = append(parts, fmt.Sprintf("%g%% otherwise", b.Rate))
	}
	return strings.Join(parts, ", ")
}

// byzDecisions takes, from every rate-driven node, what it did in the request
// named by key: decisions maps node id → its rate-drawn attack, or "honest",
// for each node the round was eligible for; colluded lists the nodes that
// sent ACCEPTED for an accomplice's proposal they would otherwise refuse;
// lies maps node id → the wrong answer it proposed.
func byzDecisions(cl *cluster, rates map[int32]*node.ByzantineConfig, key string) (decisions map[string]string, colluded []int32, lies map[string]string) {
	for _, id := range sortedByzIDs(rates) {
		r := cl.tel.byz(id, key)
		if r.Lie != "" { // its wrong answer
			if lies == nil {
				lies = map[string]string{}
			}
			lies[strconv.Itoa(int(id))] = r.Lie
		}
		act := "honest" // its rate-drawn attack, if any
		for _, a := range r.Attacks {
			if a == node.AttackColludeAccept {
				colluded = append(colluded, id)
			} else {
				act = string(a)
			}
		}
		if r.Eligible {
			if decisions == nil {
				decisions = map[string]string{}
			}
			decisions[strconv.Itoa(int(id))] = act
		}
	}
	return decisions, colluded, lies
}

// byzTally counts, per rate-driven node, its eligible rounds, the attacks it
// carried out and the rounds it colluded in, for the run summary.
type byzTally map[int32]map[string]int // node id → "eligible" | "misbehaved" | attack → count

// add counts the decisions and collusions from one round into the tally.
func (t byzTally) add(decisions map[string]string, colluded []int32) {
	at := func(id int32) map[string]int {
		if t[id] == nil {
			t[id] = map[string]int{}
		}
		return t[id]
	}
	// Count each node's eligible rounds, the attacks it carried out, and the rounds it colluded in.
	for k, act := range decisions {
		id, _ := strconv.Atoi(k)
		c := at(int32(id))
		c["eligible"]++
		if act != "honest" {
			c["misbehaved"]++
			c[act]++
		}
	}
	for _, id := range colluded {
		at(id)[string(node.AttackColludeAccept)]++
	}
}

// print writes the summary lines: realized misbehavior rate and what it did.
func (t byzTally) print(rates map[int32]*node.ByzantineConfig) {
	if len(rates) == 0 {
		return
	}
	fmt.Println("  byzantine (rate-driven):")
	for _, id := range sortedByzIDs(rates) {
		c := t[id]
		line := ""
		for _, a := range []node.ByzantineAttack{node.AttackWrongAnswer, node.AttackWrongSelection,
			node.AttackWrongAggregation, node.AttackWrongCandidate, node.AttackColludeAccept,
			node.AttackEquivocate, node.AttackInDark, node.AttackWithhold, node.AttackWrongWeights, node.AttackBadSignature} {
			if c[string(a)] > 0 {
				line += fmt.Sprintf("  %s %d", a, c[string(a)])
			}
		}
		fmt.Printf("    node %d  eligible %d  misbehaved %d (%.1f%%, configured %s)%s\n",
			id, c["eligible"], c["misbehaved"], 100*safeRatio(c["misbehaved"], c["eligible"]), rateLabel(rates[id]), line)
	}
}
