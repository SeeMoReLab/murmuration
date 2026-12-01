package main

// Solo baseline (-solo-node <id>): one agent, no consensus. Every client's
// request goes straight to that node's LLM and its answer is the result — no
// PREPARE, ACCEPT, COMMIT, checkpoint or epoch. Signed as in a real deployment:
// the client signs its REQUEST, the agent checks it (node.CheckClientRequest)
// and signs its reply (node.BuildSoloReplyPayload, REPLY/solo), and the client
// checks that (node.CheckSoloReply) before taking the answer. The node is
// Byzantine at a rate (-byzantine-config, solution attacks only): in a
// misbehaving request it answers with its LLM's plausible wrong answer
// (llm.WrongAnswerPrompt, as a wrong_answer proposer does), and the client
// takes it. Every request type is one generation of the task. Same jobs,
// pacing, -mock playback, scoring and JSONL as a consensus run.

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"log"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"murmuration/internal/bench"
	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/llm"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/runlog"
)

// soloAgent is the one node answering every request.
type soloAgent struct {
	id  int32
	llm llm.Client
	byz *node.ByzantineConfig // nil: honest
	key ed25519.PrivateKey    // its node key: signs each reply
	reg *pki.Registry         // the PKI: checks each client's signature
}

// answer is the agent's handling of m: it checks the client's signature (the
// nodes' own rule), answers — its LLM's answer, or its wrong answer in a
// misbehaving request — and signs the reply, a lie included. llmDur is the LLM call alone.
func (a *soloAgent) answer(ctx context.Context, m *pb.ClientRequest) (ans string, sig []byte, eligible, lie bool, llmDur time.Duration, err error) {
	if err = node.CheckClientRequest(a.reg, m); err != nil {
		return "", nil, false, false, 0, fmt.Errorf("agent refused the request: %w", err)
	}
	eligible, lie = a.byz.SoloLie(a.id, m)
	input := m.Prompt // the task, or the instruction to answer it wrongly
	if lie {
		input = llm.WrongAnswerPrompt(m.Prompt)
	}
	start := time.Now()
	ans, err = a.llm.Generate(ctx, input)
	llmDur = time.Since(start)
	if err != nil {
		return "", nil, eligible, lie, llmDur, err
	}
	return ans, crypto.Sign(a.key, node.BuildSoloReplyPayload(a.id, m, ans)), eligible, lie, llmDur, nil
}

// soloArgs is what a solo run needs from main.
type soloArgs struct {
	cfg      *config.Config
	jobs     []job
	setup    nodeSetup // builds the agent's LLM, as for a cluster node
	id       int32
	byzRates map[int32]*node.ByzantineConfig
	pace     pacing
	batch    int
	quiet    bool
	out      string
	source   []string // header lines naming the tasks: the test set (and mock file) or the suite
}

// checkSolo refuses a solo run whose Byzantine config doesn't apply to one agent.
func checkSolo(cfg *config.Config, id int32, byzRates map[int32]*node.ByzantineConfig) error {
	if _, err := cfg.NodeByID(id); err != nil {
		return fmt.Errorf("-solo-node %d is not in the cluster config", id)
	}
	for nid, b := range byzRates {
		switch {
		case nid != id:
			return fmt.Errorf("-solo-node %d: the byzantine config lists node %d, which takes no part in a solo run", id, nid)
		case b.Attacks != "" && b.Attacks != node.AttacksSolution:
			return fmt.Errorf("-solo-node: attacks %q need peers; a solo agent only answers wrongly (attacks: solution)", b.Attacks)
		case b.Collude:
			return fmt.Errorf("-solo-node: collude needs peers")
		case b.Mix != nil:
			return fmt.Errorf("-solo-node: mix plans proposer attacks over a cluster; give the solo agent a rate")
		}
	}
	return nil
}

// soloSent is one request's outcome.
type soloSent struct {
	req      *pb.ClientRequest
	answer   string
	err      error
	eligible bool // the Byzantine draw applied to it
	lie      bool // the agent answered wrongly on purpose
	refused  bool // the agent's reply failed the client's signature check
	llm      time.Duration
	total    time.Duration
	sentAt   time.Duration
	stopped  bool // cancelled in flight at -stop-after
	unsent   bool // its turn came after -stop-after
}

// runSolo runs every job against the solo agent and prints the summary.
func runSolo(a soloArgs) {
	ncp, _ := a.cfg.NodeByID(a.id)
	nc := *ncp
	llmClient, _, _ := a.setup.build(nc)
	// The PKI, in memory as in a consensus run: every node and client key.
	reg, nodeKeys, clientKeys, err := pki.NewInMemory(a.cfg.NodeIDs(), a.cfg.PKI.TotalClients)
	if err != nil {
		log.Fatalf("bench: PKI: %v", err)
	}
	for _, j := range a.jobs {
		if clientKeys[j.client] == nil {
			log.Fatalf("bench: client %q is not in the PKI (pki.total_clients %d)", j.client, a.cfg.PKI.TotalClients)
		}
	}
	agent := &soloAgent{id: a.id, llm: llmClient, byz: a.byzRates[a.id], key: nodeKeys[a.id], reg: reg}

	model := nc.LLM.Provider + "/" + nc.LLM.Model
	if len(nc.LLM.Params) > 0 {
		model += fmt.Sprintf(", params %v", nc.LLM.Params)
	}
	if llm.IsMock(nc) {
		model = "mock LLM"
	}
	fmt.Printf("solo (no consensus)\n")
	fmt.Printf("  agent        = node %d (%s)\n", a.id, model)
	for _, l := range a.source {
		fmt.Println("  " + l)
	}
	fmt.Printf("  jobs         = %d\n", len(a.jobs))
	printByzantineLines("", a.byzRates)
	fmt.Printf("  pacing       = %s, batch=%s\n", a.pace, batchLabel(a.batch))
	fmt.Printf("  signatures   = client signs each REQUEST, agent checks it and signs its reply (REPLY/solo), client checks the reply\n")
	fmt.Printf("  timeout      = none (each request waits for its answer; -stop-after still ends the run)\n\n")

	var writer *runlog.Writer
	if a.out != "" {
		w, err := runlog.NewWriter(a.out)
		if err != nil {
			log.Fatalf("open -out %s: %v", a.out, err)
		}
		writer = w
		defer func() {
			if err := writer.Close(); err != nil {
				log.Printf("close -out: %v", err)
			}
		}()
		fmt.Printf("  out          = %s (per-request JSONL)\n\n", a.out)
	}

	// τc: a test-set job's own, else each client's next in job order.
	reqs := make([]*pb.ClientRequest, len(a.jobs))
	next := map[string]int64{} // client → last τc handed out
	for i, j := range a.jobs {
		ts := j.timestamp
		if ts == 0 {
			next[j.client]++
			ts = next[j.client]
		}
		reqs[i] = &pb.ClientRequest{MsgType: "REQUEST", Prompt: j.sample.Prompt, Type: string(j.reqType), Timestamp: ts, ClientId: j.client}
	}

	var running chan struct{} // -batch cap; nil: none
	if a.batch > 0 {
		running = make(chan struct{}, a.batch)
	}
	done := make([]chan soloSent, len(a.jobs))
	for i := range done {
		done[i] = make(chan soloSent, 1)
	}
	byClient := map[string][]int{} // client → its job indices, in τc order
	for i, j := range a.jobs {
		byClient[j.client] = append(byClient[j.client], i)
	}
	start := runStart()
	var gate *burstGate // windowed bursts; nil: by the clock only
	if a.pace.burst > 0 && a.pace.window > 0 {
		indexes := make([]int, len(a.jobs))
		for i, j := range a.jobs {
			indexes[i] = j.index
		}
		gate = newBurstGate(a.pace, indexes, start)
	}
	var deadline time.Time // -stop-after; zero: none
	if stopAfter > 0 {
		deadline = start.Add(stopAfter)
		if gate != nil {
			time.AfterFunc(time.Until(deadline), gate.releaseAll)
		}
	}
	past := func(t time.Time) bool { return !deadline.IsZero() && !t.Before(deadline) }
	for _, idx := range byClient {
		go func(idx []int) {
			for k, i := range idx {
				j := a.jobs[i]
				if gate != nil {
					gate.wait(j.index / a.pace.burst)
				} else if at := start.Add(a.pace.offset(j.index, k)); past(at) {
					done[i] <- soloSent{unsent: true}
					continue
				} else if d := time.Until(at); d > 0 {
					time.Sleep(d)
				}
				if past(time.Now()) {
					done[i] <- soloSent{unsent: true}
					continue
				}
				if running != nil {
					running <- struct{}{}
				}
				// Signed at send time, as a consensus run's client does (client.NewRequestAt).
				reqs[i].Signature = crypto.Sign(clientKeys[j.client], node.BuildClientRequestPayload(reqs[i]))
				sentAt := time.Since(start)
				if gate != nil {
					gate.sent()
				}
				go func(i int) {
					if running != nil {
						defer func() { <-running }()
					}
					m := reqs[i]
					ctx, cancel := context.Background(), context.CancelFunc(func() {}) // no timeout: the call runs until the LLM answers
					if !deadline.IsZero() {
						ctx, cancel = context.WithDeadline(context.Background(), deadline) // only -stop-after, when given
					}
					t0 := time.Now()
					ans, sig, eligible, lie, llmDur, err := agent.answer(ctx, m)
					refused := false
					if err == nil { // the client takes the answer only with the agent's valid signature over its own request
						if verr := node.CheckSoloReply(reg, a.id, m, ans, sig); verr != nil {
							err, refused = fmt.Errorf("client refused the reply: %w", verr), true
						}
					}
					total := time.Since(t0) // the agent's check, the LLM, its signature and the client's check
					cancel()
					if gate != nil {
						gate.replied()
					}
					done[i] <- soloSent{req: m, answer: ans, err: err, eligible: eligible, lie: lie, refused: refused, llm: llmDur, total: total,
						sentAt: sentAt, stopped: err != nil && past(time.Now())}
				}(i)
			}
		}(idx)
	}

	sum := newSoloSummary()
	byzMap := buildByzMap(nil, a.byzRates, nil)
	idKey := strconv.Itoa(int(a.id))
	for i, j := range a.jobs {
		r := <-done[i]
		if r.unsent {
			sum.unsent++
			continue
		}
		judged := unscored(j)
		rec := runlog.Round{
			Suite: j.ds.Name(), SampleID: j.sample.ID, N: 1, F: 0, Mode: string(j.reqType),
			ProposerID: int(a.id), Byzantine: byzMap, Success: r.err == nil, Answer: r.answer,
			TaskID: j.taskID, ClientID: j.client, Timestamp: r.req.Timestamp, Category: j.category,
			Stopped: r.stopped, ClientRefused: r.refused, SentAtMs: r.sentAt.Milliseconds(),
			TotalMs: r.total.Milliseconds(), TotalUs: r.total.Microseconds(),
			MaxInferMs: r.llm.Milliseconds(), LLMGenMs: r.llm.Milliseconds(), LLMGenUs: r.llm.Microseconds(),
		}
		rec.DesignatedID = &rec.ProposerID
		rec.ProtocolPartMs, rec.ProtocolPartUs = rec.TotalMs-rec.LLMGenMs, rec.TotalUs-rec.LLMGenUs
		rec.ComputeMs, rec.ComputeUs = rec.ProtocolPartMs, rec.ProtocolPartUs // request check, signing, reply check
		if r.err != nil {
			rec.DirectError = r.err.Error()
		}
		if r.eligible {
			rec.ByzDecisions = map[string]string{idKey: "honest"}
			if r.lie {
				rec.ByzDecisions[idKey] = string(node.AttackWrongAnswer)
				rec.ByzLies = map[string]string{idKey: r.answer}
			}
		}
		var scores map[string]float64 // nil: not scored (failed, or judged)
		gold := ""
		if r.err == nil {
			switch {
			case j.mock != nil:
				scores, gold = mockScores(r.answer, j.mock), j.mock.CorrectAnswer
				rec.GoldKnown, rec.GoldOK = true, r.answer == j.mock.CorrectAnswer
			case !judged:
				scores, gold = j.ds.Score(r.answer, j.sample), strings.Join(j.sample.Gold, " | ")
				rec.GoldKnown, rec.GoldOK = true, bench.IsCorrect(scores)
			}
			rec.Metric, rec.Score = bench.PrimaryScore(scores)
		} else {
			rec.GoldKnown = j.mock != nil || !judged // a failed request is a wrong one
		}
		nr := runlog.Node{NodeID: a.id, Answer: r.answer, Byzantine: agent.byz != nil, InferenceMs: rec.LLMGenMs,
			OwnKnown: rec.GoldKnown && r.err == nil, OwnCorrect: rec.GoldOK}
		rec.Nodes = []runlog.Node{nr}
		sum.add(j, r, rec, scores)

		if !a.quiet {
			row := fmt.Sprintf("[%d/%d]", i+1, len(a.jobs))
			if j.taskID != 0 {
				row += fmt.Sprintf(" task %d %s", j.taskID, j.ds.Name())
			}
			if r.lie {
				row += " BYZANTINE wrong answer"
			}
			switch {
			case r.stopped:
				fmt.Printf("%s STOPPED at the run's time limit (%s)\n", row, stopAfter)
			case r.err != nil:
				fmt.Printf("%s FAIL: %s\n", row, truncate(r.err.Error(), 80))
			default:
				fmt.Printf("%s %s  ans=%q  gold=%q\n", row, fmtScores(scores), truncate(r.answer, 50), truncate(gold, 40))
			}
		}
		if writer != nil {
			if err := writer.Write(rec); err != nil {
				log.Printf("write record: %v", err)
			}
		}
	}
	sum.print(time.Since(start), a.id, agent.byz != nil)
}

// soloCount is answered and correct counts of one group of requests.
type soloCount struct{ sent, answered, known, correct int }

func (c soloCount) String() string {
	s := fmt.Sprintf("answered %d / %d (%.1f%%)", c.answered, c.sent, 100*safeRatio(c.answered, c.sent))
	if c.known > 0 {
		s += fmt.Sprintf("  correct %d / %d (%.1f%%)", c.correct, c.known, 100*safeRatio(c.correct, c.known))
	}
	return s
}

// soloSummary accumulates a solo run's figures.
type soloSummary struct {
	all                    soloCount
	byType, byCat, byDS    map[string]*soloCount
	honest, lying          soloCount // eligible requests: answered honestly / wrongly on purpose
	eligible, lies, cutOff int
	refused                int // replies the client refused (agent signature invalid)
	unsent                 int
	lat                    map[string][]int64    // latency cases → ms
	done                   []int64               // answered requests' completions (send + latency), ms
	split                  map[string]*soloSplit // "all" and each type → the time split
	metricSum              map[string]map[string]float64
	dsAnswered             map[string]int
}

func newSoloSummary() *soloSummary {
	return &soloSummary{byType: map[string]*soloCount{}, byCat: map[string]*soloCount{}, byDS: map[string]*soloCount{},
		lat: map[string][]int64{}, split: map[string]*soloSplit{}, metricSum: map[string]map[string]float64{}, dsAnswered: map[string]int{}}
}

func (s *soloSummary) add(j job, r soloSent, rec runlog.Round, scores map[string]float64) {
	groups := []*soloCount{&s.all, soloGroup(s.byType, string(j.reqType)), soloGroup(s.byCat, j.category), soloGroup(s.byDS, j.ds.Name())}
	if r.eligible {
		s.eligible++
		if r.lie {
			s.lies++
			groups = append(groups, &s.lying)
		} else {
			groups = append(groups, &s.honest)
		}
	}
	for _, g := range groups {
		g.sent++
		if r.err == nil {
			g.answered++
		}
		if rec.GoldKnown {
			g.known++
			if rec.GoldOK {
				g.correct++
			}
		}
	}
	if r.stopped {
		s.cutOff++
	}
	if r.refused {
		s.refused++
	}
	cases := []string{"all", "failed", "clean"}
	if r.err == nil {
		cases[1] = "committed"
		s.done = append(s.done, rec.SentAtMs+rec.TotalMs)
	}
	if r.lie {
		cases[2] = "attacked"
	}
	for _, c := range cases {
		s.lat[c] = append(s.lat[c], rec.TotalMs)
	}
	for _, k := range []string{"all", string(j.reqType)} {
		if s.split[k] == nil {
			s.split[k] = &soloSplit{}
		}
		sp := s.split[k]
		sp.total, sp.llm, sp.compute = append(sp.total, rec.TotalUs), append(sp.llm, rec.LLMGenUs), append(sp.compute, rec.ComputeUs)
	}
	if scores != nil {
		s.dsAnswered[j.ds.Name()]++
		if s.metricSum[j.ds.Name()] == nil {
			s.metricSum[j.ds.Name()] = map[string]float64{}
		}
		for k, v := range scores {
			s.metricSum[j.ds.Name()][k] += v
		}
	}
}

// soloSplit is end-to-end client latency and its two parts, per request, in µs.
type soloSplit struct{ total, llm, compute []int64 }

// usStats is mean / p50 / p95 of µs values as ms (nearest rank), with decimals digits.
func usStats(us []int64, decimals int) string {
	s := append([]int64(nil), us...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum int64
	for _, v := range s {
		sum += v
	}
	rank := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(s)))) - 1
		if i < 0 {
			i = 0
		}
		return float64(s[i]) / 1000
	}
	f := "%." + strconv.Itoa(decimals) + "f"
	return fmt.Sprintf(f+" / "+f+" / "+f+" ms", float64(sum)/float64(len(s))/1000, rank(0.5), rank(0.95))
}

// printSplit prints end-to-end client latency = LLM generation + compute, overall and per type.
func (s *soloSummary) printSplit() {
	if s.split["all"] == nil {
		return
	}
	fmt.Println("  time split        : end-to-end client latency = LLM generation + compute (mean / p50 / p95; each part's own percentiles)")
	for _, k := range []string{"all", "verification", "selection", "ranking"} {
		if sp := s.split[k]; sp != nil {
			fmt.Printf("    %-15s : total %s = LLM gen %s + compute %s  [%d]\n",
				k, usStats(sp.total, 1), usStats(sp.llm, 1), usStats(sp.compute, 3), len(sp.total))
		}
	}
	fmt.Println("                      compute = the agent's check of the client's signature, its reply signature, the client's check of it")
}

func soloGroup(m map[string]*soloCount, k string) *soloCount {
	if m[k] == nil {
		m[k] = &soloCount{}
	}
	return m[k]
}

func (s *soloSummary) print(elapsed time.Duration, id int32, byz bool) {
	fmt.Println()
	fmt.Println("─── solo summary ─────────────────────────────────────")
	fmt.Printf("  all               : %s  [a failed request counts as wrong]\n", s.all)
	printLatencyCases(s.lat, byz) // "committed" = answered
	s.printSplit()
	if s.refused > 0 {
		fmt.Printf("  client_refused    : %d — the agent's reply failed the client's signature check\n", s.refused)
	}
	printStops(stopAfter, s.cutOff, s.unsent)
	sent := s.all.sent
	fmt.Printf("  wall_time         : %.1fs  (%.2f requests/s)\n", elapsed.Seconds(), float64(sent)/elapsed.Seconds())
	printSteady(s.done, len(s.lat["all"]))
	if byz {
		fmt.Printf("  byzantine node %d  : wrong on purpose in %d of %d eligible requests (%.1f%%)\n",
			id, s.lies, s.eligible, 100*safeRatio(s.lies, s.eligible))
		fmt.Printf("    honest          : %s\n", s.honest)
		fmt.Printf("    lying           : %s  [a lie that happens to match the gold counts as correct]\n", s.lying)
	}
	for _, g := range []struct {
		name string
		m    map[string]*soloCount
	}{{"by type", s.byType}, {"by category", s.byCat}, {"by dataset", s.byDS}} {
		if len(g.m) < 2 && g.name != "by dataset" || len(g.m) == 1 && g.m[""] != nil {
			continue
		}
		fmt.Printf("  %s:\n", g.name)
		keys := make(map[string]float64, len(g.m))
		for k := range g.m {
			keys[k] = 0
		}
		for _, k := range sortedKeys(keys) {
			fmt.Printf("    %-22s : %s\n", k, *g.m[k])
			if g.name == "by dataset" {
				printMetrics("      ", s.metricSum[k], s.dsAnswered[k])
			}
		}
	}
}
