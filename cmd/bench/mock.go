package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/llm"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/testset"
	"murmuration/internal/validator"
)

// mockScript is a cmd/testgen mock-answer file (-mock) matched to a test
// set's jobs: what every node answers, selects and ranks, per prompt. Nodes
// only ever see the client-signed prompt, so its digest (promptKey) is the key.
//
// Each node follows its row as written, wrong rows included, and the protocol
// handles the rest:
//
//   - verification: node r answers answers[r]; a validator accepts iff the
//     proposer's answer is correct_answer, else refuses (WRONG_ANSWER).
//   - selection: node r's candidate is answers[r]; proposer p picks
//     answers[selections[p]] from C; a validator accepts iff that pick is
//     correct_answer, else refuses (WRONG_SELECTION).
//   - ranking: node r's candidate is answers[r] and its RANKED is
//     rankings[r]; the proposer aggregates as usual.
//
// So a proposer scripted with a wrong answer or selection is refused by every
// honest validator, and f+1 refusals penalize it at the certifying epoch. A
// validator's own scripted answer or selection never changes its vote.
//
// Of each row only what this process reads is kept (mockEntry): digests of
// the texts other nodes give, and the own part of the nodes it runs.
type mockScript struct {
	path     string
	nodes    []int32                  // the nodes whose own part of each row is kept (scriptedNodes), in that order
	byPrompt map[promptKey]*mockEntry // prompt → its script, as kept here
}

// answerKey is an answer's digest. The script only ever asks whether a
// candidate's text equals a scripted one, so it keeps digests of the texts
// other nodes give, never the texts.
type answerKey [16]byte

func answerKeyOf(answer string) answerKey {
	sum := sha256.Sum256([]byte(answer))
	return answerKey(sum[:16])
}

// mockEntry is one prompt's row, cut down to what is read here: the type and
// correct_answer for the validator, every node's answer for the ranker's
// author lookup (ranking rows, and only when a node runs here), and one
// mockOwn per node of mockScript.nodes.
type mockEntry struct {
	typ     config.ConsensusMode
	correct answerKey      // correct_answer
	authors []answerAuthor // ranking: answers[k] → k, for every node k
	own     []mockOwn      // own[i] is mockScript.nodes[i]'s
}

type answerAuthor struct {
	key answerKey
	id  int32
}

// mockOwn is one node's own part of a row.
type mockOwn struct {
	answer  string    // answers[r]: what it generates
	pick    answerKey // answers[selections[r]]: its pick as selection proposer
	ranking []int32   // rankings[r]: its RANKED, by node id
}

// own is node id's part of e, nil when id isn't run here.
func (s *mockScript) own(e *mockEntry, id int32) *mockOwn {
	for i, x := range s.nodes {
		if x == id {
			return &e.own[i]
		}
	}
	return nil
}

// scriptedNodes is whose own part of each row this process keeps: every node
// in-process, its one node with -role node, none for a client driver, the
// wait or the merge (they read only correct_answer).
func scriptedNodes(cfg *config.Config) []int32 {
	switch *roleF {
	case roleLocal:
		return cfg.NodeIDs()
	case roleNode:
		return []int32{int32(*nodeIDF)}
	}
	return nil
}

// loadMockScript reads path row by row, checking it against the test set and
// the cluster before anything runs: a row for every job with the same client
// and type, every cluster node scripted, selections naming cluster nodes,
// rankings that are permutations of them, and one script per prompt. Of each
// row it keeps the prompt's mockEntry, for the nodes in keep, and attaches
// to its job (job.mock) the row cut to correct_answer, all the scoring reads.
func loadMockScript(path string, jobs []job, cfg *config.Config, keep []int32) (*mockScript, error) {
	byTask := make(map[int]*job, len(jobs))
	for i := range jobs {
		byTask[jobs[i].taskID] = &jobs[i]
	}
	type first struct {
		task   int
		script [32]byte
	}
	firsts := make(map[promptKey]first, len(jobs)) // prompt → its first row's script (scriptDigest)
	seen := make(map[int]bool, len(jobs))          // task ids read
	ids := cfg.NodeIDs()
	s := &mockScript{path: path, nodes: keep, byPrompt: make(map[promptKey]*mockEntry, len(jobs))}
	var rowErr error // a row refused: returned as is, unlike a read error
	err := testset.ScanMockJSONL(path, func(r *testset.MockRow) error {
		rowErr = func() error {
			if seen[r.TaskID] {
				return fmt.Errorf("%s: two rows for task %d", path, r.TaskID)
			}
			seen[r.TaskID] = true
			j := byTask[r.TaskID]
			if j == nil {
				return nil // not one of this run's tasks (-n)
			}
			if r.ClientID != j.client || r.Type != string(j.reqType) {
				return fmt.Errorf("%s: task %d is %s/%s in the mock file but %s/%s in the test set (generated together?)",
					path, j.taskID, r.ClientID, r.Type, j.client, j.reqType)
			}
			if err := checkMockRow(r, ids); err != nil {
				return fmt.Errorf("%s: task %d: %w", path, j.taskID, err)
			}
			d, err := scriptDigest(r)
			if err != nil {
				return fmt.Errorf("%s: task %d: %w", path, j.taskID, err)
			}
			k := keyOf(j.sample.Prompt)
			if f, ok := firsts[k]; !ok {
				firsts[k] = first{task: r.TaskID, script: d}
				s.byPrompt[k] = newMockEntry(r, j.reqType, ids, keep)
			} else if f.script != d {
				return fmt.Errorf("%s: tasks %d and %d share a prompt but script it differently", path, f.task, r.TaskID)
			}
			j.mock = &testset.MockRow{TaskID: r.TaskID, ClientID: r.ClientID, Type: r.Type, Winner: r.Winner, CorrectAnswer: r.CorrectAnswer}
			return nil
		}()
		return rowErr
	})
	if rowErr != nil {
		return nil, rowErr
	}
	if err != nil {
		return nil, fmt.Errorf("read mock file: %w", err)
	}
	for i := range jobs {
		if jobs[i].mock == nil {
			return nil, fmt.Errorf("%s: no row for task %d", path, jobs[i].taskID)
		}
	}
	return s, nil
}

// newMockEntry cuts row r (checked) down to its mockEntry for the nodes in keep.
func newMockEntry(r *testset.MockRow, typ config.ConsensusMode, ids, keep []int32) *mockEntry {
	e := &mockEntry{typ: typ, correct: answerKeyOf(r.CorrectAnswer), own: make([]mockOwn, len(keep))}
	for i, id := range keep {
		a := r.Answers[id]
		if a == r.CorrectAnswer {
			a = r.CorrectAnswer // one copy of a text several nodes give (every node, on verification)
		}
		e.own[i] = mockOwn{answer: a, ranking: r.Rankings[id]}
		if typ == config.ModeSelection {
			e.own[i].pick = answerKeyOf(r.Answers[r.Selections[id]])
		}
	}
	if typ == config.ModeRanking && len(keep) > 0 {
		e.authors = make([]answerAuthor, len(ids))
		for i, id := range ids {
			e.authors[i] = answerAuthor{key: answerKeyOf(r.Answers[id]), id: id}
		}
	}
	return e
}

// checkMockRow checks one row against the cluster's node ids.
func checkMockRow(r *testset.MockRow, ids []int32) error {
	known := make(map[int32]bool, len(ids))
	for _, id := range ids {
		known[id] = true
	}
	if len(r.Answers) != len(ids) {
		return fmt.Errorf("answers for %d nodes, the cluster has %d", len(r.Answers), len(ids))
	}
	for _, id := range ids {
		if _, ok := r.Answers[id]; !ok {
			return fmt.Errorf("no answer for node %d", id)
		}
	}
	switch config.ConsensusMode(r.Type) {
	case config.ModeVerification:
	case config.ModeSelection:
		for _, id := range ids {
			sel, ok := r.Selections[id]
			if !ok {
				return fmt.Errorf("no selection for node %d", id)
			}
			if !known[sel] {
				return fmt.Errorf("node %d selects node %d, not in the cluster", id, sel)
			}
		}
	case config.ModeRanking:
		// A candidate's author is found by its text, so the texts must differ.
		seen := make(map[string]int32, len(ids))
		for _, id := range ids {
			if other, dup := seen[r.Answers[id]]; dup {
				return fmt.Errorf("nodes %d and %d give the same answer (a ranking needs distinct ones)", other, id)
			}
			seen[r.Answers[id]] = id
		}
		for _, id := range ids {
			order, ok := r.Rankings[id]
			if !ok {
				return fmt.Errorf("no ranking for node %d", id)
			}
			placed := make(map[int32]bool, len(order))
			for _, x := range order {
				if !known[x] || placed[x] {
					return fmt.Errorf("node %d's ranking %v is not a permutation of the cluster's nodes %v", id, order, ids)
				}
				placed[x] = true
			}
			if len(order) != len(ids) {
				return fmt.Errorf("node %d's ranking %v is not a permutation of the cluster's nodes %v", id, order, ids)
			}
		}
	default:
		return fmt.Errorf("unknown type %q", r.Type)
	}
	return nil
}

// scriptDigest names what a row scripts: two rows script a round identically
// iff their digests are equal (encoding/json writes map keys sorted).
func scriptDigest(r *testset.MockRow) ([32]byte, error) {
	b, err := json.Marshal(struct {
		Type          string
		CorrectAnswer string
		Answers       map[int32]string
		Selections    map[int32]int32
		Rankings      map[int32][]int32
	}{r.Type, r.CorrectAnswer, r.Answers, r.Selections, r.Rankings})
	return sha256.Sum256(b), err
}

// mockValidator is every node's validator in a -mock run: one pure function,
// the same on every node, that judges against correct_answer. It is what each
// validator ranks with, what evaluateInstance re-checks a selection refusal
// with, and what the client checks a selection REPLY with. A prompt with no
// row is ranked by fallback.
type mockValidator struct {
	script   *mockScript
	fallback validator.Validator
}

func (mockValidator) Name() string { return "mock-script" }

// Rank puts every candidate equal to correct_answer first, then the rest in
// index order — reversed for verification, whose Accept ranks [proposer's,
// own]: reversing puts the proposer's answer last unless it is correct, so a
// validator accepts exactly a correct proposer answer, whatever its own.
func (v mockValidator) Rank(prompt string, candidates []string) []int {
	e := v.script.byPrompt[keyOf(prompt)]
	if e == nil {
		return v.fallback.Rank(prompt, candidates)
	}
	var correct, rest []int
	for i, c := range candidates {
		if answerKeyOf(c) == e.correct {
			correct = append(correct, i)
		} else {
			rest = append(rest, i)
		}
	}
	if e.typ == config.ModeVerification {
		for i, k := 0, len(rest)-1; i < k; i, k = i+1, k-1 {
			rest[i], rest[k] = rest[k], rest[i]
		}
	}
	return append(correct, rest...)
}

// SameAnswer is a verification validator's accept check in a -mock run: the
// proposer's answer matches iff it is the row's correct_answer, as Rank
// accepted it before; a prompt with no row matches by validator.Same's rule.
func (v mockValidator) SameAnswer(prompt, own, proposed string) bool {
	e := v.script.byPrompt[keyOf(prompt)]
	if e == nil {
		return validator.Same(v.fallback, prompt, own, proposed)
	}
	return answerKeyOf(proposed) == e.correct
}

// mockPicker is one node's pick as a SelectionProtocol proposer
// (node.SetSelectionPicker): the answer of the node its row says it selects,
// if that candidate is in C; otherwise, and for every other prompt, the
// shared mockValidator's order.
type mockPicker struct {
	id int32
	v  mockValidator
}

func (mockPicker) Name() string { return "mock-script-pick" }

func (p mockPicker) Rank(prompt string, candidates []string) []int {
	order := p.v.Rank(prompt, candidates)
	e := p.v.script.byPrompt[keyOf(prompt)]
	if e == nil || e.typ != config.ModeSelection {
		return order
	}
	o := p.v.script.own(e, p.id)
	if o == nil {
		return order
	}
	picked := make([]bool, len(candidates)) // candidate i is the scripted pick
	for i, c := range candidates {
		picked[i] = answerKeyOf(c) == o.pick
	}
	sort.SliceStable(order, func(a, b int) bool { return picked[order[a]] && !picked[order[b]] })
	return order
}

// mockLLM is one node's LLM in a -mock run: its scripted answer for each
// prompt, and fallback for a prompt the script doesn't have.
type mockLLM struct {
	id       int32
	script   *mockScript
	fallback llm.Client
}

func (c mockLLM) Generate(ctx context.Context, prompt string) (string, error) {
	if task, ok := llm.VerifyTask(prompt); ok { // a verification validator's input: its scripted answer to the task
		prompt = task
	}
	if e := c.script.byPrompt[keyOf(prompt)]; e != nil {
		if o := c.script.own(e, c.id); o != nil {
			return o.answer, nil
		}
	}
	return c.fallback.Generate(ctx, prompt)
}

// mockRanker is one node's RANKED in a -mock run: each candidate's author is
// found by its text, and the candidates follow the row's ranking for this
// node. A candidate no node's scripted answer matches (a corrupted one) goes
// last, in index order. For a prompt with no ranking row it errors, so the
// node falls back to its validator.
type mockRanker struct {
	id     int32
	script *mockScript
}

func (k mockRanker) Rank(_ context.Context, prompt string, candidates []string) ([]int, error) {
	e := k.script.byPrompt[keyOf(prompt)]
	if e == nil || e.typ != config.ModeRanking {
		return nil, fmt.Errorf("no ranking scripted for this prompt")
	}
	o := k.script.own(e, k.id)
	if o == nil {
		return nil, fmt.Errorf("no ranking scripted for node %d", k.id)
	}
	place := make(map[int32]int, len(o.ranking)) // node id → its place in this node's ranking
	for i, id := range o.ranking {
		place[id] = i
	}
	ranks := make([]int, len(candidates)) // candidate i's place; unknown text: after every scripted one
	for i, c := range candidates {
		ranks[i] = len(place)
		key := answerKeyOf(c)
		for _, a := range e.authors {
			if a.key == key {
				ranks[i] = place[a.id]
				break
			}
		}
	}
	order := make([]int, len(candidates))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return ranks[order[a]] < ranks[order[b]] })
	return order, nil
}

// mockSetup builds each node's LLM, validator and Ranker for a -mock run, all
// sharing the one validator v.
func mockSetup(s *mockScript, v mockValidator) func(config.NodeConfig) (llm.Client, validator.Validator, node.Ranker) {
	return func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker) {
		if !slices.Contains(s.nodes, nodeCfg.ID) {
			log.Fatalf("bench: the mock script keeps no answers for node %d (scriptedNodes)", nodeCfg.ID)
		}
		var c llm.Client = mockLLM{id: nodeCfg.ID, script: s, fallback: llm.MockForNode(nodeCfg, config.ModeVerification)}
		if nodeCfg.LLM.LatencyMs > 0 {
			c = llm.WithLatency(c, time.Duration(nodeCfg.LLM.LatencyMs)*time.Millisecond)
		}
		return c, v, mockRanker{id: nodeCfg.ID, script: s}
	}
}

// mockScores is a -mock round's score: whether the committed answer is the
// row's correct_answer (the answers are filler, so gold means nothing).
func mockScores(answer string, r *testset.MockRow) map[string]float64 {
	if answer == r.CorrectAnswer {
		return map[string]float64{"mock_match": 1}
	}
	return map[string]float64{"mock_match": 0}
}

// printMockReputation waits for the run's checkpoints to settle, then prints
// the reputation table and every certified penalty — where a scripted wrong
// answer or selection shows. It waits until the stable epoch reaches one
// epoch per full checkpoint interval of each proposer, or stops advancing for
// longer than an instance can take to settle plus an epoch timeout.
// perProposer is how many rounds (instances) each proposer ran — runJobs'
// estimate, which counts a failover's designated and answering proposers.
func printMockReputation(c *cluster, cfg *config.Config, w epochWait) {
	behind := map[int32]uint64{} // live nodes not at the observer's epoch
	for _, x := range c.nodes {
		if x != nil && !c.crashed[x.ID()] && x.StableEpochForTest() != w.last {
			behind[x.ID()] = x.StableEpochForTest()
		}
	}
	lists := [][]string{w.observer.CertifiedPenaltiesForTest()} // the observer's first, then every other live node's
	for _, x := range c.nodes {
		if x != nil && x != w.observer && !c.crashed[x.ID()] {
			lists = append(lists, x.CertifiedPenaltiesForTest())
		}
	}
	printReputationTable(cfg, w.last, w.want, w.partial, behind, w.observer.EpochStateForTest(), penaltyUnion(lists...))
}

// penaltyUnion is every distinct penalty of lists, in first-seen order: a node
// that adopted an epoch from the record's totals derived none for it, but any
// node that evaluated the epoch's CQ holds the same entries.
func penaltyUnion(lists ...[]string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, l := range lists {
		for _, p := range l {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

// printReputationTable prints where the epochs stand (last of want, partial
// intervals, nodes behind), the reputation table of es and the certified penalties.
func printReputationTable(cfg *config.Config, last, want uint64, partial int, behind map[int32]uint64, es *pb.EpochState, pens []string) {
	interval := cfg.Consensus.CheckpointInterval
	fmt.Println()
	fmt.Println("─── mock: reputation after the run ───────────────────")
	fmt.Printf("  stable epoch      : %d of %d expected (one per full interval of %d instances per proposer)\n", last, want, interval)
	if partial > 0 {
		fmt.Printf("  note              : %d proposer(s) end with a partial interval, which is never certified\n", partial)
	}
	ids := make([]int32, 0, len(behind))
	for id := range behind {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		fmt.Printf("  note              : node %d is at epoch %d\n", id, behind[id])
	}
	if len(es.GetGs()) == 0 {
		return
	}
	fmt.Printf("  %-6s %-6s", "node", "PR")
	for _, f := range es.GetGs()[0].GetSq() {
		fmt.Printf(" %-14s", "SQ "+f.Family)
	}
	fmt.Println()
	for _, g := range es.GetGs() {
		fmt.Printf("  %-6d %-6.3f", g.NodeId, g.Pr)
		for _, f := range g.Sq {
			fmt.Printf(" %-14.3f", f.Sq)
		}
		fmt.Println()
	}
	fmt.Printf("  certified penalties: %d\n", len(pens))
	for _, p := range pens {
		fmt.Printf("    %s\n", strings.TrimSpace(p))
	}
}
