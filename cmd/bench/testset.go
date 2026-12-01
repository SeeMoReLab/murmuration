package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"strings"

	"murmuration/internal/bench"
	"murmuration/internal/config"
	"murmuration/internal/judge"
	"murmuration/internal/llm"
	"murmuration/internal/node"
	"murmuration/internal/pki"
	"murmuration/internal/testset"
	"murmuration/internal/validator"
)

// job is one round the harness submits: which sample, under which request
// type, signed by which client, to which proposer. A single-suite run builds
// one per sample (same dataset and type throughout); a test-set run builds one
// per task, each with its own dataset, type and client.
type job struct {
	ds        bench.Dataset
	sample    bench.Sample
	reqType   config.ConsensusMode
	proposer  int              // the initial designated proposer: the head of client's list at the start of the run (the client sends to its head as it then sees it)
	client    string           // the client the request goes through (cluster.clientFor)
	taskID    int              // test-set runs only (0 otherwise)
	timestamp int64            // τc the request is signed with: from the test set, else 0 (the client takes its next)
	category  string           // test-set runs only
	mock      *testset.MockRow // -mock runs only: the scripted round (nil otherwise)
	index     int              // its position in the run's whole job list: burst pacing's order, the same on every client driver
}

// testSetJobs turns a test set (cmd/testgen) into jobs, checking it against
// this cluster before anything runs: every dataset registered, every type
// valid, every client registered in the PKI, and every task's node the head
// of its client's preference list here — a test set generated against a
// different cluster config would otherwise have its proposers refused
// (NOT_DESIGNATED) round after round.
func testSetJobs(tasks []testset.Task, cfg *config.Config) ([]job, error) {
	head := make(map[string]int32, len(cfg.Nodes)) // client → its designated proposer
	for i := range cfg.Nodes {
		if i < cfg.PKI.TotalClients {
			head[pki.ClientID(i)] = node.InitialPreferenceOrder(cfg.NodeIDs(), i)[0]
		}
	}
	jobs := make([]job, 0, len(tasks))
	for _, t := range tasks {
		ds, ok := bench.Get(t.Dataset)
		if !ok {
			return nil, fmt.Errorf("task %d: unknown dataset %q", t.TaskID, t.Dataset)
		}
		reqType, err := config.ParseMode(t.Type)
		if err != nil {
			return nil, fmt.Errorf("task %d: %w", t.TaskID, err)
		}
		want, ok := head[t.ClientID]
		if !ok {
			return nil, fmt.Errorf("task %d: client %q is not in this cluster's PKI", t.TaskID, t.ClientID)
		}
		if want != t.NodeID {
			return nil, fmt.Errorf("task %d: %s's designated proposer here is node %d, the test set says node %d (generated against a different cluster config?)",
				t.TaskID, t.ClientID, want, t.NodeID)
		}
		jobs = append(jobs, job{
			index:     len(jobs),
			ds:        ds,
			sample:    bench.Sample{ID: t.SampleID, Prompt: t.Prompt, Gold: t.Gold},
			reqType:   reqType,
			proposer:  int(t.NodeID),
			client:    t.ClientID,
			taskID:    t.TaskID,
			timestamp: t.Timestamp,
			category:  t.Category,
		})
	}
	return jobs, nil
}

// promptKey names a prompt in the per-prompt tables (router, judges, mock
// script): a SHA-256 prefix, so a node keeps no prompt text — the prompt
// arrives in each client-signed request and is hashed on lookup.
type promptKey [16]byte

func keyOf(prompt string) promptKey {
	sum := sha256.Sum256([]byte(prompt))
	return promptKey(sum[:16])
}

// promptRouter is the validator every node gets in a test-set run: it ranks
// with the validator of the dataset the prompt came from. A node is built
// with one validator, but a test set mixes datasets — a code task needs Code,
// a math task Math, an MC task Choice.
//
// It stays a pure function of (prompt, candidates), as validator.Rank must:
// the table is built once from the test set and every node holds the same one,
// and nodes only ever rank under the client-signed prompt (validators refuse a
// round whose prompt differs from the client's REQUEST), so honest nodes pick
// the same validator for the same task. A prompt not in the table — none in a
// well-formed run — falls back to the default ranker.
type promptRouter struct {
	byPrompt map[promptKey]validator.Validator
	dataset  map[promptKey]string // the dataset each prompt came from: SameAnswer's rule
	fallback validator.Validator
}

// SameAnswer is a verification validator's accept check in a test-set run:
// validator.SameAnswer under the dataset the
// prompt came from — gsm8k / math by number, logiqa by option letter, any
// other by one answer's words in order within the other's.
func (r promptRouter) SameAnswer(prompt, own, proposed string) bool {
	return validator.SameAnswer(own, proposed, r.dataset[keyOf(prompt)])
}

func (promptRouter) Name() string { return "testset-router" }

func (r promptRouter) Rank(prompt string, candidates []string) []int {
	if v, ok := r.byPrompt[keyOf(prompt)]; ok {
		return v.Rank(prompt, candidates)
	}
	return r.fallback.Rank(prompt, candidates)
}

// newPromptRouter maps every job's prompt to its dataset's validator, and
// refuses a prompt two datasets would rank differently.
func newPromptRouter(jobs []job) (promptRouter, error) {
	r := promptRouter{byPrompt: make(map[promptKey]validator.Validator, len(jobs)), dataset: make(map[promptKey]string, len(jobs)), fallback: validator.Scored{}}
	owner := make(map[promptKey]string, len(jobs))
	for _, j := range jobs {
		v := j.ds.Validator()
		k := keyOf(j.sample.Prompt)
		if prev, ok := r.byPrompt[k]; ok && prev.Name() != v.Name() {
			return r, fmt.Errorf("one prompt is in both %s (validator %s) and %s (validator %s)",
				owner[k], prev.Name(), j.ds.Name(), v.Name())
		}
		r.byPrompt[k] = v
		r.dataset[k] = j.ds.Name()
		owner[k] = j.ds.Name()
	}
	return r, nil
}

// judgeRouter is one node's Ranker in a test-set run: a prompt from a judged
// (Regime-C) dataset is ranked by that dataset's LLM judge over this node's
// own LLM, as a single-suite run would; any other prompt by the pure
// validator, which is what the node does with no Ranker installed. Only
// RankingProtocol rounds consult a Ranker at all.
type judgeRouter struct {
	byPrompt map[promptKey]bench.Judge
	pure     validator.Validator
}

// rankingAnswerPrefix is what a ranking task's prompt carries before the task
// itself in datasets/final_LLM_run_datasets (ANSWER_INSTRUCTION and THINK_HINT,
// for the answer step). The judge sees the task without it.
const rankingAnswerPrefix = "Do not make your answer unnecessarily long: answer the task fully, without padding, " +
	"repetition, or detail it does not ask for. " +
	"Think briefly. Pick one approach and check it once; do not re-verify repeatedly.\n\n"

func (r judgeRouter) Rank(ctx context.Context, prompt string, candidates []string) ([]int, error) {
	if j, ok := r.byPrompt[keyOf(prompt)]; ok {
		return j.Rank(ctx, strings.TrimPrefix(prompt, rankingAnswerPrefix), candidates)
	}
	return r.pure.Rank(prompt, candidates), nil
}

// newJudgeRouter builds node id's judge over nodeLLM for the run's judged
// tasks: a fixed ranking prompt, candidates shuffled and lettered
// (judge.LetterJudge). nil when the run has no judged task, so no Ranker is
// installed.
func newJudgeRouter(jobs []job, nodeLLM llm.Client, pure validator.Validator, id int32) node.Ranker {
	jd := judge.NewLetterJudge(nodeLLM, id)
	byPrompt := map[promptKey]bench.Judge{}
	for _, j := range jobs {
		if _, ok := j.ds.(bench.JudgedDataset); ok {
			byPrompt[keyOf(j.sample.Prompt)] = jd
		}
	}
	if len(byPrompt) == 0 {
		return nil
	}
	return judgeRouter{byPrompt: byPrompt, pure: pure}
}

// typeRoutedLLM answers each prompt with the mock for that prompt's request
// type. Only mock clients need it: llm.MockForNode makes a verification mock
// answer identically on every node and a selection/ranking mock answer
// per-node, and a test set mixes types. A real provider ignores the type.
type typeRoutedLLM struct {
	byPrompt map[promptKey]config.ConsensusMode
	clients  map[config.ConsensusMode]llm.Client
	fallback llm.Client
}

func (c typeRoutedLLM) Generate(ctx context.Context, prompt string) (string, error) {
	if cl, ok := c.clients[c.byPrompt[keyOf(prompt)]]; ok {
		return cl.Generate(ctx, prompt)
	}
	return c.fallback.Generate(ctx, prompt)
}

// testSetLLM builds one node's LLM client for a test-set run: the configured
// provider, or — for a mock node — a typeRoutedLLM over the mocks for each
// request type in the run. Judges reuse it, so for a mock node a judge prompt
// (in no task) gets the fallback mock. A provider that can't be built (an API
// key not set, an unknown provider) stops the run: a mock in its place would
// pass for a real-LLM run.
func testSetLLM(nodeCfg config.NodeConfig, jobs []job) llm.Client {
	types := map[config.ConsensusMode]bool{}
	byPrompt := make(map[promptKey]config.ConsensusMode, len(jobs))
	for _, j := range jobs {
		types[j.reqType] = true
		byPrompt[keyOf(j.sample.Prompt)] = j.reqType
	}
	if !llm.IsMock(nodeCfg) {
		c, err := llm.ForNode(nodeCfg, config.ModeVerification) // type only matters to the mock
		if err != nil {
			log.Fatalf("node %d: %v (use -mock-llm to run it on the mock LLM)", nodeCfg.ID, err)
		}
		return c
	}
	r := typeRoutedLLM{byPrompt: byPrompt, clients: map[config.ConsensusMode]llm.Client{}}
	for t := range types {
		r.clients[t] = llm.MockForNode(nodeCfg, t)
	}
	r.fallback = llm.MockForNode(nodeCfg, config.ModeVerification)
	return r
}

// unscored: a task with no correctness to measure — a judged one, or a test-set task carrying no gold (the
// test sets give the code tasks no tests), which a scorer would count as wrong. Not gold-known, not scored.
func unscored(j job) bool {
	if _, judged := j.ds.(bench.JudgedDataset); judged {
		return true
	}
	return j.taskID != 0 && len(j.sample.Gold) == 0
}
