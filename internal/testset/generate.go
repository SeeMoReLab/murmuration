package testset

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"os"
	"sort"

	"murmuration/internal/bench"
	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/pki"
)

// Task is one line of the test set: a rendered prompt, who submits it, and
// the gold to score the agreed answer against afterwards.
type Task struct {
	TaskID    int      `json:"task_id"`        // 1-based position in the test set
	ClientID  string   `json:"client_id"`      // the client that signs and submits it
	Timestamp int64    `json:"timestamp"`      // τc: ClientID's sequence number, 1, 2, … down the file
	NodeID    int32    `json:"node_id"`        // head of ClientID's preference list — its designated proposer
	Category  string   `json:"category"`       // application category, as named in the test config
	Type      string   `json:"type"`           // request type: verification | selection | ranking
	Dataset   string   `json:"dataset"`        // bench suite the sample came from
	SampleID  string   `json:"sample_id"`      // the suite's own sample id (tied to file position)
	Prompt    string   `json:"prompt"`         // exactly what the suite's loader renders
	Gold      []string `json:"gold,omitempty"` // accepted answers; empty for reference-free suites
}

// Generate builds the test set: total_tasks split across categories, each
// category's count across its datasets, and — independently — the total across
// clients. nodeIDs is the cluster's node order (config.NodeIDs); client-i is
// paired with the node its initial preference list heads.
//
// Each dataset's samples are drawn without replacement (see draw) as a prefix
// of a permutation seeded by (seed, suite), so raising one dataset's share
// keeps the samples it already had and changing another's never reshuffles it. Tasks are
// then shuffled together, and client labels shuffled over them, so every
// client's tasks interleave in the file and each client gets a random mix of
// categories (exact per-client totals, proportional mix only in expectation).
func Generate(s *Spec, nodeIDs []int32) ([]Task, error) {
	if s.Base != "" {
		return repeatBase(s, nodeIDs)
	}
	nodeOf, err := clientNodes(s.Clients, nodeIDs)
	if err != nil {
		return nil, err
	}

	catPct := make(map[string]float64, len(s.Categories))
	for name, c := range s.Categories {
		catPct[name] = c.Percent
	}
	var tasks []Task
	for _, catN := range sortedCounts(apportion(s.TotalTasks, catPct)) {
		c := s.Categories[catN.key]
		reqType, _ := config.ParseMode(c.Type) // checked by Validate
		dsPct := make(map[string]float64, len(c.Datasets))
		for suite, d := range c.Datasets {
			dsPct[suite] = d.Percent
		}
		for _, dsN := range sortedCounts(apportion(catN.n, dsPct)) {
			if dsN.n == 0 {
				continue
			}
			samples, err := draw(dsN.key, c.Datasets[dsN.key], dsN.n, s.Seed, s.AllowRepeats)
			if err != nil {
				return nil, fmt.Errorf("category %s: %w", catN.key, err)
			}
			for _, smp := range samples {
				tasks = append(tasks, Task{
					Category: catN.key,
					Type:     string(reqType),
					Dataset:  dsN.key,
					SampleID: smp.ID,
					Prompt:   smp.Prompt,
					Gold:     smp.Gold,
				})
			}
		}
	}

	var clients []string // one label per task, in client order before shuffling
	for _, cl := range sortedCounts(apportion(s.TotalTasks, s.Clients)) {
		for range cl.n {
			clients = append(clients, cl.key)
		}
	}

	rng := rand.New(rand.NewPCG(uint64(s.Seed), 0))
	rng.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
	rng.Shuffle(len(clients), func(i, j int) { clients[i], clients[j] = clients[j], clients[i] })

	seq := make(map[string]int64, len(s.Clients)) // client → its last τc
	for i := range tasks {
		tasks[i].TaskID = i + 1
		tasks[i].ClientID = clients[i]
		seq[clients[i]]++
		tasks[i].Timestamp = seq[clients[i]]
		tasks[i].NodeID = nodeOf[clients[i]]
	}
	return tasks, nil
}

// repeatBase builds the test set from base: its tasks in file order, repeated
// until total_tasks (a whole number of copies). Each copy keeps every task's
// client, category, type, dataset, sample, prompt and gold; task_id runs
// 1..total_tasks and each client's τc 1, 2, … down the file. No draw is made,
// so the result depends on base alone. s.Categories is filled from base (type
// and share of each category), which the mock settings are checked against.
func repeatBase(s *Spec, nodeIDs []int32) ([]Task, error) {
	base, err := ReadJSONL(s.Base)
	if err != nil {
		return nil, fmt.Errorf("base: %w", err)
	}
	if len(base) == 0 || s.TotalTasks%len(base) != 0 {
		return nil, fmt.Errorf("base %s: total_tasks %d is not a whole number of its %d tasks", s.Base, s.TotalTasks, len(base))
	}
	split := map[string]float64{}
	cats := map[string]CategorySpec{}
	for _, t := range base {
		split[t.ClientID] = 0
		c, ok := cats[t.Category]
		if ok && c.Type != t.Type {
			return nil, fmt.Errorf("base %s: category %s has types %s and %s", s.Base, t.Category, c.Type, t.Type)
		}
		c.Type = t.Type
		c.Percent += 100 / float64(len(base))
		cats[t.Category] = c
	}
	nodeOf, err := clientNodes(split, nodeIDs)
	if err != nil {
		return nil, fmt.Errorf("base %s: %w", s.Base, err)
	}
	for _, t := range base {
		if t.NodeID != nodeOf[t.ClientID] {
			return nil, fmt.Errorf("base %s: task %d: %s's designated node is %d in this cluster, not %d",
				s.Base, t.TaskID, t.ClientID, nodeOf[t.ClientID], t.NodeID)
		}
	}
	s.Categories = cats

	tasks := make([]Task, 0, s.TotalTasks)
	seq := map[string]int64{} // client → its last τc
	for range s.TotalTasks / len(base) {
		for _, t := range base {
			t.TaskID = len(tasks) + 1
			seq[t.ClientID]++
			t.Timestamp = seq[t.ClientID]
			tasks = append(tasks, t)
		}
	}
	return tasks, nil
}

// clientNodes maps every client in the split to its designated node, and
// refuses a client the cluster has no node for: client-i exists only for
// i < N (one client per node, see "PKI" in CLAUDE.md).
func clientNodes(split map[string]float64, nodeIDs []int32) (map[string]int32, error) {
	known := make(map[string]int32, len(nodeIDs))
	for i := range nodeIDs {
		known[pki.ClientID(i)] = node.InitialPreferenceOrder(nodeIDs, i)[0]
	}
	out := make(map[string]int32, len(split))
	for _, c := range sortedKeys(split) {
		id, ok := known[c]
		if !ok {
			return nil, fmt.Errorf("client %q is not in the cluster (have client-0 … client-%d)", c, len(nodeIDs)-1)
		}
		out[c] = id
	}
	return out, nil
}

// draw loads a suite's file and returns n samples chosen without
// replacement from those passing the split/subset filters. A prompt that
// repeats in the file (gsm8k's socratic subset restates every main question;
// a few upstream questions are simply duplicated) is kept once, so no test set
// holds the same task twice — unless repeats is set and the pool has fewer
// than n prompts: then the permutation starts over, every prompt drawn once
// before any is drawn again.
func draw(suite string, d DatasetSpec, n int, seed int64, repeats bool) ([]bench.Sample, error) {
	ds, _ := bench.Get(suite) // checked by Validate
	all, err := ds.Load(d.Path, 0)
	if err != nil {
		return nil, fmt.Errorf("dataset %s: %w", suite, err)
	}
	splits, subsets := setOf(d.Splits), setOf(d.Subsets)
	seen := make(map[string]bool, len(all))
	pool := all[:0]
	for _, smp := range all {
		if (splits != nil && !splits[smp.Split]) || (subsets != nil && !subsets[smp.Subset]) || seen[smp.Prompt] {
			continue
		}
		seen[smp.Prompt] = true
		pool = append(pool, smp)
	}
	if len(pool) < n && (!repeats || len(pool) == 0) {
		return nil, fmt.Errorf("dataset %s needs %d samples, %s has %d%s", suite, n, d.Path, len(pool), filterNote(d))
	}
	h := fnv.New64a()
	h.Write([]byte(suite))
	perm := rand.New(rand.NewPCG(uint64(seed), h.Sum64())).Perm(len(pool))
	out := make([]bench.Sample, n)
	for i := range out {
		out[i] = pool[perm[i%len(pool)]]
	}
	return out, nil
}

// setOf is nil for an empty filter (meaning: any value).
func setOf(vals []string) map[string]bool {
	if len(vals) == 0 {
		return nil
	}
	m := make(map[string]bool, len(vals))
	for _, v := range vals {
		m[v] = true
	}
	return m
}

func filterNote(d DatasetSpec) string {
	if len(d.Splits) == 0 && len(d.Subsets) == 0 {
		return " distinct prompts"
	}
	return fmt.Sprintf(" distinct prompts in splits %v / subsets %v", d.Splits, d.Subsets)
}

// apportion splits total into integer counts proportional to pct by the
// largest-remainder method: each key gets the floor of its exact share, and
// the units left over go to the largest fractional parts (ties to the smaller
// key). The counts sum to exactly total, each is within one of its exact
// share, and a 0% key always gets 0.
func apportion(total int, pct map[string]float64) map[string]int {
	sum := 0.0
	for _, p := range pct {
		sum += p
	}
	type share struct {
		key  string
		frac float64
	}
	out := make(map[string]int, len(pct))
	var rem []share
	left := total
	for _, k := range sortedKeys(pct) {
		exact := float64(total) * pct[k] / sum
		n := int(math.Floor(exact))
		out[k] = n
		left -= n
		if pct[k] > 0 {
			rem = append(rem, share{k, exact - float64(n)})
		}
	}
	sort.SliceStable(rem, func(i, j int) bool { return rem[i].frac > rem[j].frac })
	for i := 0; i < left; i++ {
		out[rem[i].key]++
	}
	return out
}

type count struct {
	key string
	n   int
}

// sortedCounts lists an apportionment in key order, so generation never
// depends on map iteration order.
func sortedCounts(m map[string]int) []count {
	out := make([]count, 0, len(m))
	for _, k := range sortedKeys(m) {
		out = append(out, count{k, m[k]})
	}
	return out
}

// ReadJSONL reads a test set written by WriteJSONL. Every task must carry the
// fields a run needs (id, client, timestamp, dataset, type, prompt); a missing
// one is an error naming its line, not a task that fails later inside
// consensus. Each client's timestamps must strictly increase down the file:
// nodes refuse a REQUEST whose τc is not above the client's last applied one.
func ReadJSONL(path string) ([]Task, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var tasks []Task
	lastTS := map[string]int64{} // client → its timestamp on the latest line
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	for line := 1; sc.Scan(); line++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var t Task
		if err := json.Unmarshal(sc.Bytes(), &t); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		if t.TaskID <= 0 || t.ClientID == "" || t.Timestamp <= 0 || t.Dataset == "" || t.Type == "" || t.Prompt == "" {
			return nil, fmt.Errorf("%s line %d: task needs task_id, client_id, timestamp, dataset, type and prompt", path, line)
		}
		if prev := lastTS[t.ClientID]; t.Timestamp <= prev {
			return nil, fmt.Errorf("%s line %d: %s timestamp %d is not above its previous %d", path, line, t.ClientID, t.Timestamp, prev)
		}
		lastTS[t.ClientID] = t.Timestamp
		tasks = append(tasks, t)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return tasks, nil
}

// WriteJSONL writes one task per line. HTML escaping is off so code prompts
// keep their < and > as written.
func WriteJSONL(path string, tasks []Task) error {
	return writeJSONL(path, tasks)
}

func writeJSONL[T any](path string, rows []T) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for i := range rows {
		if err := enc.Encode(&rows[i]); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
