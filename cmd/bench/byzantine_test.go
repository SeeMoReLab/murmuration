package main

import (
	"os"
	"strings"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/testset"
)

// byzTestConfig is a 4-node f=1 cluster, enough for the loader's checks.
func byzTestConfig() *config.Config {
	cfg := &config.Config{}
	cfg.Consensus.MaxFaults = 1
	for id := int32(0); id < 4; id++ {
		cfg.Nodes = append(cfg.Nodes, config.NodeConfig{ID: id})
	}
	return cfg
}

func TestParseByzantineConfigValid(t *testing.T) {
	got, err := parseByzantineConfig([]byte("seed: 9\nnodes: {2: 12.5}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	b := got[2]
	if b == nil || !b.RateDriven || b.Rate != 12.5 || b.Seed != 9 || b.Collude {
		t.Fatalf("node 2 config = %+v", b)
	}
}

func TestParseByzantineConfigCollude(t *testing.T) {
	got, err := parseByzantineConfig([]byte(`
allow_exceed_f: true
collude: true
nodes: {1: 10, 2: 20, 3: 30}
`), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	b := got[2]
	if !b.Collude || !b.Accomplices[1] || !b.Accomplices[3] || b.Accomplices[2] || len(b.Accomplices) != 2 {
		t.Fatalf("node 2 accomplices = %v, want {1, 3}", b.Accomplices)
	}
}

func TestParseByzantineConfigRejects(t *testing.T) {
	cases := map[string]struct {
		yaml   string
		legacy []byzantineSpec
		want   string
	}{
		"rate over 100":      {yaml: `nodes: {2: 120}`, want: "outside [0, 100]"},
		"negative rate":      {yaml: `nodes: {2: -1}`, want: "outside [0, 100]"},
		"unknown node":       {yaml: `nodes: {9: 10}`, want: "not in the cluster"},
		"unknown key":        {yaml: "seeds: 1\nnodes: {2: 10}", want: "seeds"},
		"no nodes":           {yaml: `seed: 1`, want: "no nodes"},
		"above f":            {yaml: `nodes: {2: 10, 3: 10}`, want: "> f=1"},
		"collude alone":      {yaml: "collude: true\nnodes: {2: 10}", want: "at least 2"},
		"also in -byzantine": {yaml: `nodes: {2: 10}`, legacy: []byzantineSpec{{nodeID: 2, behavior: "silent"}}, want: "also set by -byzantine"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseByzantineConfig([]byte(tc.yaml), byzTestConfig(), tc.legacy)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

func TestParseByzantineConfigAllowExceedF(t *testing.T) {
	got, err := parseByzantineConfig([]byte("allow_exceed_f: true\nnodes: {2: 10, 3: 10}\n"), byzTestConfig(), nil)
	if err != nil || len(got) != 2 {
		t.Fatalf("got %d nodes, err %v; want 2 nodes", len(got), err)
	}
}

func TestParseByzantineConfigAttacks(t *testing.T) {
	got, err := parseByzantineConfig([]byte("attacks: protocol\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got[3].Attacks != node.AttacksProtocol {
		t.Fatalf("node 3 attacks = %q, want protocol", got[3].Attacks)
	}
	if _, err := parseByzantineConfig([]byte("attacks: sneaky\nnodes: {3: 10}\n"), byzTestConfig(), nil); err == nil {
		t.Fatal("an unknown attack family was accepted")
	}
}

func TestParseByzantineConfigProposerOnly(t *testing.T) {
	got, err := parseByzantineConfig([]byte("proposer_only: true\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !got[3].ProposerOnly {
		t.Fatal("node 3 proposer_only not set")
	}
	got, err = parseByzantineConfig([]byte("nodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got[3].ProposerOnly {
		t.Fatal("proposer_only set by default")
	}
}

func TestParseByzantineConfigProtocols(t *testing.T) {
	got, err := parseByzantineConfig([]byte("protocols: [verification, Selection]\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if p := got[3].Protocols; len(p) != 2 || !p[config.ModeVerification] || !p[config.ModeSelection] {
		t.Fatalf("node 3 protocols = %v, want verification and selection", p)
	}
	got, err = parseByzantineConfig([]byte("nodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got[3].Protocols != nil {
		t.Fatalf("protocols = %v by default, want every type (nil)", got[3].Protocols)
	}
	if _, err := parseByzantineConfig([]byte("protocols: [voting]\nnodes: {3: 10}\n"), byzTestConfig(), nil); err == nil {
		t.Fatal("an unknown protocol was accepted")
	}
}

func TestParseByzantineConfigTypeRates(t *testing.T) {
	got, err := parseByzantineConfig([]byte("protocols: [verification, selection]\nrates: {verification: 20, selection: 40}\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if r := got[3].TypeRates; len(r) != 2 || r[config.ModeVerification] != 20 || r[config.ModeSelection] != 40 {
		t.Fatalf("node 3 rates = %v", r)
	}
	if l := rateLabel(got[3]); l != "verification 20%, selection 40%" {
		t.Fatalf("label %q", l)
	}
	for _, bad := range []string{
		"rates: {voting: 1}\nnodes: {3: 10}\n",
		"rates: {verification: 101}\nnodes: {3: 10}\n",
		"protocols: [verification]\nrates: {selection: 1}\nnodes: {3: 10}\n",
	} {
		if _, err := parseByzantineConfig([]byte(bad), byzTestConfig(), nil); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// TestParseByzantineConfigMix: a mix loads only with protocol_all and
// proposer_only, a known proposer attack per type, a positive weight, and an
// entry for every type attacked.
func TestParseByzantineConfigMix(t *testing.T) {
	const ok = `
attacks: protocol_all
proposer_only: true
protocols: [verification, selection]
mix:
  verification: {equivocate: 2, in_dark: 1}
  selection: {withhold: 1}
nodes: {3: 10}
`
	got, err := parseByzantineConfig([]byte(ok), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if w := got[3].Mix[config.ModeVerification][node.AttackEquivocate]; w != 2 {
		t.Fatalf("verification equivocate weight %g, want 2", w)
	}
	solution := "attacks: solution\nproposer_only: true\nprotocols: [verification, selection]\n" +
		"mix:\n  verification: {wrong_answer: 1}\n  selection: {wrong_selection: 1}\nnodes: {3: 10}\n"
	if got, err := parseByzantineConfig([]byte(solution), byzTestConfig(), nil); err != nil {
		t.Fatalf("solution mix: %v", err)
	} else if w := got[3].Mix[config.ModeSelection][node.AttackWrongSelection]; w != 1 {
		t.Fatalf("selection wrong_selection weight %g, want 1", w)
	}
	for name, bad := range map[string]string{
		"solution, protocol attack": strings.Replace(solution, "wrong_answer", "equivocate", 1),
		"not protocol_all":          strings.Replace(ok, "protocol_all", "protocol", 1),
		"not proposer_only":         strings.Replace(ok, "proposer_only: true", "proposer_only: false", 1),
		"wrong attack":              strings.Replace(ok, "in_dark: 1", "withhold: 1", 1),
		"zero weight":               strings.Replace(ok, "in_dark: 1", "in_dark: 0", 1),
		"missing type":              strings.Replace(ok, "  selection: {withhold: 1}\n", "", 1),
		"type not attacked":         strings.Replace(ok, "[verification, selection]", "[verification]", 1),
	} {
		if _, err := parseByzantineConfig([]byte(bad), byzTestConfig(), nil); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
}

// TestExperimentMixPlan: the 6.3 mix file over exp1 gives node 3 exactly
// 6+5, 3+2+2 and 3+2+3 attacks (skipped when the test set isn't on disk).
func TestExperimentMixPlan(t *testing.T) {
	const set = "../../paper_experiments/datasets/llm/benchmark_mix/exp1_default.jsonl"
	if _, err := os.Stat(set); err != nil {
		t.Skip("no exp1 test set here")
	}
	cfg, err := config.Load("../../paper_experiments/configs/llm.n4.yaml")
	if err != nil {
		t.Fatal(err)
	}
	byz, err := loadByzantineConfig("../../paper_experiments/configs/byz_node3_protocol.yaml", cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := testset.ReadJSONL(set)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := testSetJobs(tasks, cfg)
	if err != nil {
		t.Fatal(err)
	}
	planAttacks(byz, jobs)
	want := "verification 11 of 125 (equivocate 6, in_dark 5); selection 7 of 63 (equivocate 3, in_dark 2, withhold 2); " +
		"ranking 8 of 62 (equivocate 3, wrong_weights 5)"
	if got := byz[3].ScheduleNote; got != want {
		t.Fatalf("plan %q, want %q", got, want)
	}
}

// TestExperimentSolutionMixPlan: the exact-count 6.2 file over exp1 gives node 3
// exactly 15 wrong answers and 10 wrong selections (skipped when the test set isn't on disk).
func TestExperimentSolutionMixPlan(t *testing.T) {
	const set = "../../paper_experiments/datasets/llm/benchmark_mix/exp1_default.jsonl"
	if _, err := os.Stat(set); err != nil {
		t.Skip("no exp1 test set here")
	}
	cfg, err := config.Load("../../paper_experiments/configs/llm.n4.yaml")
	if err != nil {
		t.Fatal(err)
	}
	byz, err := loadByzantineConfig("../../paper_experiments/configs/byz_node3_solution_exact.yaml", cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := testset.ReadJSONL(set)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := testSetJobs(tasks, cfg)
	if err != nil {
		t.Fatal(err)
	}
	planAttacks(byz, jobs)
	want := "verification 15 of 125 (wrong_answer 15); selection 10 of 63 (wrong_selection 10)"
	if got := byz[3].ScheduleNote; got != want {
		t.Fatalf("plan %q, want %q", got, want)
	}
}

func TestParseByzantineConfigVictim(t *testing.T) {
	got, err := parseByzantineConfig([]byte("victim: 1\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if v := got[3].Victim; v == nil || *v != 1 {
		t.Fatalf("node 3 victim = %v, want 1", v)
	}
	got, err = parseByzantineConfig([]byte("nodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got[3].Victim != nil {
		t.Fatal("victim set by default")
	}
	if _, err := parseByzantineConfig([]byte("victim: 9\nnodes: {3: 10}\n"), byzTestConfig(), nil); err == nil {
		t.Fatal("victim outside the cluster accepted")
	}
}

func TestParseByzantineConfigFirstRequests(t *testing.T) {
	got, err := parseByzantineConfig([]byte("first_requests: 190\nnodes: {3: 10}\n"), byzTestConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got[3].FirstReqs != 190 {
		t.Fatalf("node 3 first_requests = %d, want 190", got[3].FirstReqs)
	}
	if _, err := parseByzantineConfig([]byte("first_requests: -1\nnodes: {3: 10}\n"), byzTestConfig(), nil); err == nil {
		t.Fatal("negative first_requests accepted")
	}
}
