package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	"murmuration/internal/node"
	"murmuration/internal/pb"
)

// nodeTel is where the bench reads node telemetry from: the in-process nodes
// (liveTel), the files distributed nodes wrote at the end of a run (fileTel,
// -role merge), or nothing (noTel, -role client).
type nodeTel interface {
	round(key string, proposer int32, committed bool) *node.RoundTelemetry // proposer's round of the request (live: waits for it to finish — for the committed attempt when committed)
	roundNow(id int32, key string) *node.RoundTelemetry                    // node id's round of the request, if it led one
	gen(id int32, key string, proposer int32) node.LLMTiming
	judge(id int32, key string, proposer int32) node.LLMTiming
	byz(id int32, key string) node.ByzantineRound
	ids() []int32                       // the nodes with telemetry, ascending
	msgStats() map[string]node.MsgStats // every node's message counts, summed per request (once, at the end)
	epochs() []node.EpochTelemetry      // every node's view of every stable epoch (once, at the end)
	sigChecks() (checks, skipped, reply uint64)
	esMismatches() map[string]int64 // es_mismatch refusals per protocol, summed over the nodes
}

// ─── liveTel: the in-process cluster ─────────────────────────────────────────

type liveTel struct{ c *cluster }

func (t liveTel) nodeOf(id int32) *node.Node {
	if id < 0 || int(id) >= len(t.c.nodes) {
		return nil
	}
	return t.c.nodes[id]
}

func (t liveTel) round(key string, p int32, committed bool) *node.RoundTelemetry {
	nd := t.nodeOf(p)
	switch {
	case nd == nil:
		return nil
	case committed:
		return nd.TakeCommittedRound(key)
	}
	return nd.TakeRound(key)
}

func (t liveTel) roundNow(id int32, key string) *node.RoundTelemetry {
	if nd := t.nodeOf(id); nd != nil {
		return nd.TakeRoundNow(key)
	}
	return nil
}

func (t liveTel) gen(id int32, key string, p int32) node.LLMTiming {
	if nd := t.nodeOf(id); nd != nil {
		return nd.TakeGenTiming(key, p)
	}
	return node.LLMTiming{}
}

func (t liveTel) judge(id int32, key string, p int32) node.LLMTiming {
	if nd := t.nodeOf(id); nd != nil {
		return nd.TakeJudgeTiming(key, p)
	}
	return node.LLMTiming{}
}

func (t liveTel) byz(id int32, key string) node.ByzantineRound {
	if nd := t.nodeOf(id); nd != nil {
		return nd.TakeByzantineRound(key)
	}
	return node.ByzantineRound{}
}

func (t liveTel) ids() []int32 {
	var out []int32
	for _, nd := range t.c.nodes {
		if nd != nil {
			out = append(out, nd.ID())
		}
	}
	return out
}

func (t liveTel) msgStats() map[string]node.MsgStats {
	stats := map[string]node.MsgStats{} // request key → every node's messages for it
	for _, nd := range t.c.nodes {
		if nd == nil {
			continue
		}
		for k, s := range nd.TakeAllMsgStats() {
			stats[k] = stats[k].Add(s)
		}
	}
	return stats
}

func (t liveTel) epochs() []node.EpochTelemetry {
	var out []node.EpochTelemetry
	for _, nd := range t.c.nodes {
		if nd != nil {
			out = append(out, nd.TakeEpochs()...)
		}
	}
	return out
}

func (t liveTel) sigChecks() (checks, skipped, reply uint64) {
	for _, nd := range t.c.nodes {
		if nd != nil {
			ch, sk := nd.SigCheckStats()
			checks, skipped = checks+ch, skipped+sk
		}
	}
	return checks, skipped, node.ReplyProofChecks() // the clients' and relays' reply-proof checks, process-wide
}

func (t liveTel) esMismatches() map[string]int64 {
	out := map[string]int64{}
	for _, nd := range t.c.nodes {
		if nd != nil {
			for k, v := range nd.EpochMismatches() {
				out[k] += v
			}
		}
	}
	return out
}

// ─── noTel: a client driver, which holds no node ─────────────────────────────

type noTel struct{}

func (noTel) round(string, int32, bool) *node.RoundTelemetry { return nil }
func (noTel) roundNow(int32, string) *node.RoundTelemetry    { return nil }
func (noTel) gen(int32, string, int32) node.LLMTiming        { return node.LLMTiming{} }
func (noTel) judge(int32, string, int32) node.LLMTiming      { return node.LLMTiming{} }
func (noTel) byz(int32, string) node.ByzantineRound          { return node.ByzantineRound{} }
func (noTel) ids() []int32                                   { return nil }
func (noTel) msgStats() map[string]node.MsgStats             { return nil }
func (noTel) epochs() []node.EpochTelemetry                  { return nil }
func (noTel) sigChecks() (checks, skipped, reply uint64)     { return 0, 0, 0 }
func (noTel) esMismatches() map[string]int64                 { return nil }

// ─── nodeDump: one distributed node's telemetry file ─────────────────────────

// nodeDump is everything a distributed node (-role node) recorded, written
// once at the end of the run to node<id>.telemetry.json.
type nodeDump struct {
	Node             int32                           `json:"node"`
	Stable           uint64                          `json:"stable_epoch"`
	Rounds           map[string]*node.RoundTelemetry `json:"rounds"` // request key → the round it led
	Gen              map[string]node.LLMTiming       `json:"gen"`    // node.LLMTimingKey → its answer generation
	Judge            map[string]node.LLMTiming       `json:"judge"`  // node.LLMTimingKey → its ranking call
	Byz              map[string]node.ByzantineRound  `json:"byz"`    // request key → its rate-driven decision
	Msgs             map[string]node.MsgStats        `json:"msgs"`   // request key → the messages it sent
	Epochs           []node.EpochTelemetry           `json:"epochs"` // its view of each stable epoch
	SigChecks        uint64                          `json:"sig_checks"`
	SigSkipped       uint64                          `json:"sig_skipped"`
	ReplyProofChecks uint64                          `json:"reply_proof_checks"`         // its relays' reply-proof checks
	EpochMismatches  map[string]int64                `json:"epoch_mismatches,omitempty"` // es_mismatch refusals per protocol
	ES               json.RawMessage                 `json:"es,omitempty"`               // its stable epoch state (protojson)
	Penalties        []string                        `json:"penalties,omitempty"`
	MaxRSSBytes      int64                           `json:"max_rss_bytes,omitempty"` // its process's peak RSS (measurement only)
	GC               *gcStat                         `json:"gc,omitempty"`            // its process's GC cost and settings (measurement only)
}

// takeDump takes all of nd's telemetry.
func takeDump(nd *node.Node) (*nodeDump, error) {
	d := &nodeDump{
		Node:             nd.ID(),
		Stable:           nd.StableEpochForTest(),
		Rounds:           nd.TakeAllRounds(),
		Gen:              nd.TakeAllGenTimings(),
		Judge:            nd.TakeAllJudgeTimings(),
		Byz:              nd.TakeAllByzantineRounds(),
		Msgs:             nd.TakeAllMsgStats(),
		Epochs:           nd.TakeEpochs(),
		EpochMismatches:  nd.EpochMismatches(),
		ReplyProofChecks: node.ReplyProofChecks(),
		Penalties:        nd.CertifiedPenaltiesForTest(),
	}
	d.SigChecks, d.SigSkipped = nd.SigCheckStats()
	es, err := protojson.Marshal(nd.EpochStateForTest())
	if err != nil {
		return nil, fmt.Errorf("encode epoch state: %w", err)
	}
	d.ES = es
	return d, nil
}

// dumpPath is node id's telemetry file in dir.
func dumpPath(dir string, id int32) string {
	return filepath.Join(dir, fmt.Sprintf("node%d.telemetry.json", id))
}

// writeDump writes d to path, through a temp file so a reader never sees half of it.
func writeDump(path string, d *nodeDump) error {
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// readDump reads one node's telemetry file, plain or gzipped (.gz).
func readDump(path string) (*nodeDump, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(path, ".gz") {
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if data, err = io.ReadAll(zr); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	var d nodeDump
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &d, nil
}

// epochState decodes the dump's epoch state (nil if it has none).
func (d *nodeDump) epochState() *pb.EpochState {
	if len(d.ES) == 0 {
		return nil
	}
	var es pb.EpochState
	if err := protojson.Unmarshal(d.ES, &es); err != nil {
		return nil
	}
	return &es
}

// ─── fileTel: the dumps of a distributed run ─────────────────────────────────

// fileTel reads the dumps of a distributed run. Like the live nodes, each
// value is handed out once.
type fileTel struct {
	dumps       map[int32]*nodeDump
	clientReply uint64 // the client drivers' reply-proof checks
}

func (t fileTel) round(key string, p int32, _ bool) *node.RoundTelemetry { return t.roundNow(p, key) }

func (t fileTel) roundNow(id int32, key string) *node.RoundTelemetry {
	d := t.dumps[id]
	if d == nil {
		return nil
	}
	rt := d.Rounds[key]
	delete(d.Rounds, key)
	return rt
}

func (t fileTel) gen(id int32, key string, p int32) node.LLMTiming {
	return takeTiming(t.dumps[id], func(d *nodeDump) map[string]node.LLMTiming { return d.Gen }, key, p)
}

func (t fileTel) judge(id int32, key string, p int32) node.LLMTiming {
	return takeTiming(t.dumps[id], func(d *nodeDump) map[string]node.LLMTiming { return d.Judge }, key, p)
}

func takeTiming(d *nodeDump, which func(*nodeDump) map[string]node.LLMTiming, key string, p int32) node.LLMTiming {
	if d == nil {
		return node.LLMTiming{}
	}
	m, k := which(d), node.LLMTimingKey(key, p)
	v := m[k]
	delete(m, k)
	return v
}

func (t fileTel) byz(id int32, key string) node.ByzantineRound {
	d := t.dumps[id]
	if d == nil {
		return node.ByzantineRound{}
	}
	r := d.Byz[key]
	delete(d.Byz, key)
	return r
}

func (t fileTel) ids() []int32 {
	out := make([]int32, 0, len(t.dumps))
	for id := range t.dumps {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (t fileTel) msgStats() map[string]node.MsgStats {
	stats := map[string]node.MsgStats{}
	for _, id := range t.ids() {
		d := t.dumps[id]
		for k, s := range d.Msgs {
			stats[k] = stats[k].Add(s)
		}
		d.Msgs = nil
	}
	return stats
}

func (t fileTel) epochs() []node.EpochTelemetry {
	var out []node.EpochTelemetry
	for _, id := range t.ids() {
		out = append(out, t.dumps[id].Epochs...)
		t.dumps[id].Epochs = nil
	}
	return out
}

func (t fileTel) sigChecks() (checks, skipped, reply uint64) {
	reply = t.clientReply
	for _, d := range t.dumps {
		checks, skipped, reply = checks+d.SigChecks, skipped+d.SigSkipped, reply+d.ReplyProofChecks
	}
	return checks, skipped, reply
}

func (t fileTel) esMismatches() map[string]int64 {
	out := map[string]int64{}
	for _, d := range t.dumps {
		for k, v := range d.EpochMismatches {
			out[k] += v
		}
	}
	return out
}
