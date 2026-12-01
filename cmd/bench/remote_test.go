package main

import (
	"path/filepath"
	"reflect"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/pb"
)

// A dump survives its file, and fileTel hands each value out once, as the
// live nodes do.
func TestNodeDumpRoundTrip(t *testing.T) {
	key := "client-1/7"
	d := &nodeDump{
		Node:   2,
		Stable: 3,
		Rounds: map[string]*node.RoundTelemetry{key: {ProposerID: 2, Answer: "a", Success: true,
			Phases: []node.PhaseTiming{{Name: node.PhasePrepare, WallMs: 9, Critical: 1}}}},
		Gen:              map[string]node.LLMTiming{node.LLMTimingKey(key, 2): {Ms: 5}},
		Judge:            map[string]node.LLMTiming{node.LLMTimingKey(key, 2): {Ms: 6}},
		Byz:              map[string]node.ByzantineRound{key: {Eligible: true, Attacks: []node.ByzantineAttack{node.AttackWrongAnswer}}},
		Msgs:             map[string]node.MsgStats{key: {Msgs: 3, Bytes: 300}},
		Epochs:           []node.EpochTelemetry{{Node: 2, Epoch: 1, StableMs: 10}},
		SigChecks:        11,
		SigSkipped:       4,
		ReplyProofChecks: 2,
	}
	path := filepath.Join(t.TempDir(), "node2.telemetry.json")
	if err := writeDump(path, d); err != nil {
		t.Fatal(err)
	}
	got, err := readDump(path)
	if err != nil {
		t.Fatal(err)
	}
	other := &nodeDump{Node: 0, Msgs: map[string]node.MsgStats{key: {Msgs: 1, Bytes: 100}},
		Rounds: map[string]*node.RoundTelemetry{key: {ProposerID: 0, Answer: "old"}}}
	tel := fileTel{dumps: map[int32]*nodeDump{2: got, 0: other}, clientReply: 5}

	if ids := tel.ids(); !reflect.DeepEqual(ids, []int32{0, 2}) {
		t.Fatalf("ids = %v", ids)
	}
	if r := tel.round(key, 2, true); r == nil || r.Answer != "a" || len(r.Phases) != 1 || r.Phases[0].Critical != 1 {
		t.Fatalf("round = %+v", r)
	}
	if r := tel.round(key, 2, true); r != nil {
		t.Fatalf("round taken twice: %+v", r)
	}
	if r := tel.roundNow(0, key); r == nil || r.Answer != "old" {
		t.Fatalf("other proposer's round = %+v", r)
	}
	if g := tel.gen(2, key, 2); g.Ms != 5 {
		t.Fatalf("gen = %+v", g)
	}
	if g := tel.gen(2, key, 2); g.Ms != 0 {
		t.Fatalf("gen taken twice: %+v", g)
	}
	if j := tel.judge(2, key, 2); j.Ms != 6 {
		t.Fatalf("judge = %+v", j)
	}
	if b := tel.byz(2, key); !b.Eligible || len(b.Attacks) != 1 {
		t.Fatalf("byz = %+v", b)
	}
	if s := tel.msgStats()[key]; s.Msgs != 4 || s.Bytes != 400 {
		t.Fatalf("msg stats summed = %+v", s)
	}
	if e := tel.epochs(); len(e) != 1 || e[0].StableMs != 10 {
		t.Fatalf("epochs = %+v", e)
	}
	if c, s, r := tel.sigChecks(); c != 11 || s != 4 || r != 7 {
		t.Fatalf("sig checks = %d %d %d", c, s, r)
	}
}

// The merge finds a single-suite job by the τc its client signs it with:
// its count of that client's jobs so far.
func TestJobIndexByKey(t *testing.T) {
	jobs := []job{{client: "client-0"}, {client: "client-1"}, {client: "client-0"}, {client: "client-2", timestamp: 9}}
	got := jobIndexByKey(jobs)
	want := map[string]int{"client-0/1": 0, "client-1/1": 1, "client-0/2": 2, "client-2/9": 3}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestParseClientIndexes(t *testing.T) {
	cfg := mockTestConfig()
	for spec, want := range map[string][]int{"0": {0}, "0,3": {0, 3}, "1+2": {1, 2}, "2,2": {2}} {
		got, err := parseClientIndexes(spec, cfg)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q = %v, %v; want %v", spec, got, err, want)
		}
	}
	for _, spec := range []string{"", "4", "x", "-1"} {
		if _, err := parseClientIndexes(spec, cfg); err == nil {
			t.Errorf("%q accepted", spec)
		}
	}
}

func TestEpochTarget(t *testing.T) {
	cfg := &config.Config{}
	cfg.Consensus.CheckpointInterval = 10
	want, partial := epochTarget(cfg, map[int]int{0: 25, 1: 10, 2: 3})
	if want != 3 || partial != 2 {
		t.Fatalf("want %d partial %d", want, partial)
	}
}

// A dump's epoch state comes back as written.
func TestNodeDumpEpochState(t *testing.T) {
	d := &nodeDump{}
	es := &pb.EpochState{Epoch: 4, Gs: []*pb.NodeCheckpoint{{NodeId: 1, Cp: 10, Pr: 1.5}}}
	raw, err := protojson.Marshal(es)
	if err != nil {
		t.Fatal(err)
	}
	d.ES = raw
	got := d.epochState()
	if got.GetEpoch() != 4 || len(got.GetGs()) != 1 || got.GetGs()[0].GetPr() != 1.5 {
		t.Fatalf("epoch state = %v", got)
	}
}
