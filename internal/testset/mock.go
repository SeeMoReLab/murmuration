package testset

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"

	"murmuration/internal/config"
)

// MockRow scripts one round of a test set: what every node answers, which
// answer wins, and how every node selects or ranks. Row i belongs to task i
// of the test set it was generated with (same order, same task_id).
//
// Answers are filler text of a drawn size, not real answers: "correct" means
// CorrectAnswer, never the task's gold.
type MockRow struct {
	TaskID        int               `json:"task_id"`              // the test-set task this row scripts
	ClientID      string            `json:"client_id"`            // the client that submits it
	Type          string            `json:"type"`                 // request type: verification | selection | ranking
	Winner        *int32            `json:"winner,omitempty"`     // node whose answer is selected; nil for verification
	CorrectAnswer string            `json:"correct_answer"`       // the answer the round should agree on
	Answers       map[int32]string  `json:"answers"`              // node id → the answer it gives
	Selections    map[int32]int32   `json:"selections,omitempty"` // selection: node id → the node whose answer it selects
	Rankings      map[int32][]int32 `json:"rankings,omitempty"`   // ranking: node id → its ranking of node ids, best first
}

// distinctTries bounds the redraws for an answer that collides with another
// node's in the same task (only plausible at a few bytes).
const distinctTries = 100

// GenerateMock scripts every task of a test set (the output of Generate for
// the same spec), in order:
//
//   - verification: one answer, the same on every node; no winner.
//   - selection: a distinct answer per node; one node's is correct and every
//     node selects it.
//   - ranking: a distinct answer per node; one node's is correct and every
//     node ranks it first. Below it each node's ranking is a Plackett–Luce
//     draw weighted by ranking_winners, with adjacent pairs then swapped per
//     node with probability ranking_noise. With the winner first in every
//     ranking it wins the sum-of-positions aggregation under any positive
//     reputation weights.
//
// Winners are split exactly by the configured percentages (apportion) and
// shuffled over that type's tasks. Answer sizes are drawn uniformly from the
// category's range, or from its answer_sizes list (measured LLM answers) when
// it has one. Everything comes from its own seeded stream, so the same
// spec gives a byte-identical file, and the tasks are never touched.
func GenerateMock(s *Spec, tasks []Task, nodeIDs []int32) ([]MockRow, error) {
	if len(nodeIDs) == 0 {
		return nil, fmt.Errorf("mock: cluster has no nodes")
	}
	if err := s.validateMock(); err != nil {
		return nil, err
	}
	if err := checkNodes("mock.selection_winners", s.Mock.SelectionWinners, nodeIDs); err != nil {
		return nil, err
	}
	if err := checkNodes("mock.ranking_winners", s.Mock.RankingWinners, nodeIDs); err != nil {
		return nil, err
	}

	h := fnv.New64a()
	h.Write([]byte("mock"))
	rng := rand.New(rand.NewPCG(uint64(s.Seed), h.Sum64()))

	// Winners are drawn per distinct prompt (a repeat plays its first task's
	// script, below), so the queues are as long as the distinct prompts and
	// the winner shares exact over them.
	count := map[string]int{}
	seen := map[string]bool{}
	for _, t := range tasks {
		if k := t.Type + "\x00" + t.Prompt; !seen[k] {
			seen[k] = true
			count[t.Type]++
		}
	}
	winners := map[string][]int32{
		string(config.ModeSelection): winnerQueue(rng, count[string(config.ModeSelection)], s.Mock.SelectionWinners),
		string(config.ModeRanking):   winnerQueue(rng, count[string(config.ModeRanking)], s.Mock.RankingWinners),
	}

	rows := make([]MockRow, len(tasks))
	first := map[string]*MockRow{} // type + prompt → the row of its first task
	for i, t := range tasks {
		// A repeated prompt (allow_repeats) gets its first task's script: a
		// node's mock LLM answers by prompt, so one prompt can play only one
		// script. The repeat draws no winner, so winner shares are exact over
		// distinct prompts, not over repeats.
		if prev := first[t.Type+"\x00"+t.Prompt]; prev != nil {
			row := *prev
			row.TaskID, row.ClientID = t.TaskID, t.ClientID
			rows[i] = row
			continue
		}
		size := s.answerSize(t.Category)
		row := MockRow{TaskID: t.TaskID, ClientID: t.ClientID, Type: t.Type, Answers: make(map[int32]string, len(nodeIDs))}

		mode, err := config.ParseMode(t.Type)
		if err != nil {
			return nil, fmt.Errorf("task %d: %w", t.TaskID, err)
		}
		if mode == config.ModeVerification {
			ans := filler(rng, size.draw(rng))
			for _, id := range nodeIDs {
				row.Answers[id] = ans
			}
			row.CorrectAnswer = ans
			rows[i] = row
			first[t.Type+"\x00"+t.Prompt] = &rows[i]
			continue
		}

		used := make(map[string]bool, len(nodeIDs))
		for _, id := range nodeIDs {
			ans, ok := "", false
			for range distinctTries {
				if ans = filler(rng, size.draw(rng)); !used[ans] {
					ok = true
					break
				}
			}
			if !ok {
				return nil, fmt.Errorf("task %d: can't draw %d distinct answers of %s for category %s",
					t.TaskID, len(nodeIDs), size, t.Category)
			}
			used[ans] = true
			row.Answers[id] = ans
		}
		w := winners[t.Type][0]
		winners[t.Type] = winners[t.Type][1:]
		row.Winner = &w
		row.CorrectAnswer = row.Answers[w]

		switch mode {
		case config.ModeSelection:
			row.Selections = make(map[int32]int32, len(nodeIDs))
			for _, id := range nodeIDs {
				row.Selections[id] = w
			}
		case config.ModeRanking:
			base := append([]int32{w}, plackettLuce(rng, without(nodeIDs, w), s.Mock.RankingWinners)...)
			row.Rankings = make(map[int32][]int32, len(nodeIDs))
			for _, id := range nodeIDs {
				row.Rankings[id] = noisyTail(rng, base, s.Mock.RankingNoise)
			}
		}
		rows[i] = row
		first[t.Type+"\x00"+t.Prompt] = &rows[i]
	}
	return rows, nil
}

// checkNodes refuses a winner split naming a node the cluster doesn't have.
func checkNodes(name string, split map[int32]float64, nodeIDs []int32) error {
	known := make(map[int32]bool, len(nodeIDs))
	for _, id := range nodeIDs {
		known[id] = true
	}
	for _, k := range sortedKeys(nodeSplit(split)) {
		id, _ := strconv.Atoi(k)
		if !known[int32(id)] {
			return fmt.Errorf("%s: node %d is not in the cluster (have %v)", name, id, nodeIDs)
		}
	}
	return nil
}

// winnerQueue is the winner of each of n tasks, in task order: exactly
// apportion(n, split) per node, shuffled.
func winnerQueue(rng *rand.Rand, n int, split map[int32]float64) []int32 {
	if n == 0 {
		return nil
	}
	var q []int32
	for _, c := range sortedCounts(apportion(n, nodeSplit(split))) {
		id, _ := strconv.Atoi(c.key)
		for range c.n {
			q = append(q, int32(id))
		}
	}
	rng.Shuffle(len(q), func(i, j int) { q[i], q[j] = q[j], q[i] })
	return q
}

// plackettLuce orders ids by repeated weighted draws without replacement:
// each next place goes to a remaining id with probability proportional to its
// weight. Ids with no weight follow, in random order.
func plackettLuce(rng *rand.Rand, ids []int32, weight map[int32]float64) []int32 {
	var pos, zero []int32
	for _, id := range ids {
		if weight[id] > 0 {
			pos = append(pos, id)
		} else {
			zero = append(zero, id)
		}
	}
	out := make([]int32, 0, len(ids))
	for len(pos) > 0 {
		total := 0.0
		for _, id := range pos {
			total += weight[id]
		}
		x, pick := rng.Float64()*total, len(pos)-1
		for i, id := range pos {
			if x -= weight[id]; x < 0 {
				pick = i
				break
			}
		}
		out = append(out, pos[pick])
		pos = append(pos[:pick], pos[pick+1:]...)
	}
	rng.Shuffle(len(zero), func(i, j int) { zero[i], zero[j] = zero[j], zero[i] })
	return append(out, zero...)
}

// noisyTail copies base and, left to right below the winner, swaps each
// adjacent pair with probability noise. base[0] never moves.
func noisyTail(rng *rand.Rand, base []int32, noise float64) []int32 {
	out := append([]int32(nil), base...)
	for i := 1; i+1 < len(out); i++ {
		if rng.Float64() < noise {
			out[i], out[i+1] = out[i+1], out[i]
		}
	}
	return out
}

func without(ids []int32, drop int32) []int32 {
	out := make([]int32, 0, len(ids))
	for _, id := range ids {
		if id != drop {
			out = append(out, id)
		}
	}
	return out
}

func drawSize(rng *rand.Rand, r SizeRange) int {
	return r.Min + rng.IntN(r.Max-r.Min+1)
}

// draw is one answer size: a listed size picked uniformly, or one from the range.
func (a answerSize) draw(rng *rand.Rand) int {
	if a.list != nil {
		return a.list[rng.IntN(len(a.list))]
	}
	return drawSize(rng, a.r)
}

// filler is exactly n bytes of random lowercase words.
func filler(rng *rand.Rand, n int) string {
	var b strings.Builder
	b.Grow(n + 9)
	for b.Len() < n {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		for range 2 + rng.IntN(7) {
			b.WriteByte(byte('a' + rng.IntN(26)))
		}
	}
	return b.String()[:n]
}

// WriteMockJSONL writes one row per line, like WriteJSONL.
func WriteMockJSONL(path string, rows []MockRow) error {
	return writeJSONL(path, rows)
}

// ScanMockJSONL reads a mock-answer file written by WriteMockJSONL, checking
// each row's own shape, and hands each row to fn instead of keeping them all —
// for a reader that keeps only part of each row (cmd/bench -mock). An error from fn stops the scan and is returned
// as is.
func ScanMockJSONL(path string, fn func(*MockRow) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	for line := 1; sc.Scan(); line++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var r MockRow
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return fmt.Errorf("%s line %d: %w", path, line, err)
		}
		if r.TaskID <= 0 || r.Type == "" || len(r.Answers) == 0 {
			return fmt.Errorf("%s line %d: mock row needs task_id, type and answers", path, line)
		}
		if err := fn(&r); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}
