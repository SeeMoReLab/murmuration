package main

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/testset"
	"murmuration/internal/validator"
)

// mockTask is task id (1-based) for client-c (proposer node c), with its τc.
func mockTask(id, c int, ts int64, typ string) testset.Task {
	return testset.Task{
		TaskID: id, ClientID: fmt.Sprintf("client-%d", c), Timestamp: ts, NodeID: int32(c),
		Category: "c", Type: typ, Dataset: "gsm8k", SampleID: fmt.Sprint(id),
		Prompt: fmt.Sprintf("mock prompt %d", id),
	}
}

// mockRow scripts task t: node i answers "t<id>-a<i>", correct is node
// correct's answer, every node selects/ranks as given.
func mockRow(t testset.Task, correct int32, sel map[int32]int32, rank []int32) testset.MockRow {
	r := testset.MockRow{TaskID: t.TaskID, ClientID: t.ClientID, Type: t.Type, Answers: map[int32]string{}}
	for i := int32(0); i < 4; i++ {
		r.Answers[i] = fmt.Sprintf("t%d-a%d", t.TaskID, i)
	}
	if t.Type == string(config.ModeVerification) {
		for i := range r.Answers {
			r.Answers[i] = fmt.Sprintf("t%d-ans", t.TaskID)
		}
	}
	r.CorrectAnswer = r.Answers[correct]
	if sel != nil {
		r.Selections = sel
	}
	if rank != nil {
		r.Rankings = map[int32][]int32{}
		for i := int32(0); i < 4; i++ {
			r.Rankings[i] = rank
		}
	}
	return r
}

func allSelect(w int32) map[int32]int32 { return map[int32]int32{0: w, 1: w, 2: w, 3: w} }

func mockTestConfig() *config.Config {
	cfg := byzTestConfig()
	cfg.PKI.TotalClients = 4
	return cfg
}

// writeMock writes rows and loads them against tasks, as -mock does.
func writeMock(t *testing.T, cfg *config.Config, tasks []testset.Task, rows []testset.MockRow) ([]job, *mockScript, error) {
	t.Helper()
	jobs, err := testSetJobs(tasks, cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mock.jsonl")
	if err := testset.WriteMockJSONL(path, rows); err != nil {
		t.Fatal(err)
	}
	s, err := loadMockScript(path, jobs, cfg, cfg.NodeIDs())
	return jobs, s, err
}

func TestLoadMockScriptRefusesBadRows(t *testing.T) {
	cfg := mockTestConfig()
	v := mockTask(1, 0, 1, "verification")
	s := mockTask(2, 1, 1, "selection")
	r := mockTask(3, 2, 1, "ranking")
	good := func() []testset.MockRow {
		return []testset.MockRow{mockRow(v, 0, nil, nil), mockRow(s, 0, allSelect(0), nil), mockRow(r, 0, nil, []int32{0, 1, 2, 3})}
	}
	if _, _, err := writeMock(t, cfg, []testset.Task{v, s, r}, good()); err != nil {
		t.Fatalf("good file refused: %v", err)
	}
	cases := map[string]func([]testset.MockRow) []testset.MockRow{
		"no row for task":       func(x []testset.MockRow) []testset.MockRow { return x[:2] },
		"in the mock file but":  func(x []testset.MockRow) []testset.MockRow { x[0].ClientID = "client-3"; return x },
		"no answer for node 3":  func(x []testset.MockRow) []testset.MockRow { delete(x[0].Answers, 3); x[0].Answers[9] = "x"; return x },
		"no selection for node": func(x []testset.MockRow) []testset.MockRow { delete(x[1].Selections, 2); return x },
		"not in the cluster":    func(x []testset.MockRow) []testset.MockRow { x[1].Selections[2] = 7; return x },
		"not a permutation":     func(x []testset.MockRow) []testset.MockRow { x[2].Rankings[1] = []int32{0, 0, 2, 3}; return x },
		"same answer":           func(x []testset.MockRow) []testset.MockRow { x[2].Answers[1] = x[2].Answers[0]; return x },
	}
	for want, mutate := range cases {
		_, _, err := writeMock(t, cfg, []testset.Task{v, s, r}, mutate(good()))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v", want, err)
		}
	}
}

func TestMockValidatorPickerRanker(t *testing.T) {
	cfg := mockTestConfig()
	v := mockTask(1, 0, 1, "verification")
	s := mockTask(2, 1, 1, "selection")
	r := mockTask(3, 2, 1, "ranking")
	sel := allSelect(2)
	sel[1] = 3 // node 1 picks node 3's answer; node 2's is correct
	rows := []testset.MockRow{mockRow(v, 0, nil, nil), mockRow(s, 2, sel, nil), mockRow(r, 0, nil, []int32{2, 0, 3, 1})}
	_, script, err := writeMock(t, cfg, []testset.Task{v, s, r}, rows)
	if err != nil {
		t.Fatal(err)
	}
	mv := mockValidator{script: script, fallback: validator.Scored{}}

	// Verification Accept ranks [proposer's, own]: accept iff the proposer's is correct.
	ok, bad := rows[0].CorrectAnswer, "wrong"
	for _, c := range []struct {
		proposed, own string
		accept        bool
	}{{ok, ok, true}, {ok, bad, true}, {bad, ok, false}, {bad, "also wrong", false}} {
		if got := mv.Rank(v.Prompt, []string{c.proposed, c.own})[0] == 0; got != c.accept {
			t.Errorf("verification proposed=%q own=%q: accept=%v, want %v", c.proposed, c.own, got, c.accept)
		}
	}

	// Selection: the shared validator picks the correct answer; node 1's picker its scripted one.
	cands := []string{rows[1].Answers[0], rows[1].Answers[1], rows[1].Answers[2], rows[1].Answers[3]}
	if got := mv.Rank(s.Prompt, cands)[0]; got != 2 {
		t.Errorf("validator picks %d, want 2", got)
	}
	if got := (mockPicker{id: 1, v: mv}).Rank(s.Prompt, cands)[0]; got != 3 {
		t.Errorf("node 1 picks %d, want 3", got)
	}
	if got := (mockPicker{id: 0, v: mv}).Rank(s.Prompt, cands)[0]; got != 2 {
		t.Errorf("node 0 picks %d, want 2", got)
	}

	// Ranking: candidates follow the scripted node order; an unknown text goes last.
	rc := []string{rows[2].Answers[0], "byz-corrupted", rows[2].Answers[1], rows[2].Answers[2], rows[2].Answers[3]}
	got, err := (mockRanker{id: 0, script: script}).Rank(context.Background(), r.Prompt, rc)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int{3, 0, 4, 2, 1}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("ranking = %v, want %v", got, want)
	}
	if _, err := (mockRanker{id: 0, script: script}).Rank(context.Background(), s.Prompt, cands); err == nil {
		t.Error("ranker answered a selection prompt")
	}
}

// TestMockScriptPerNode loads one file for every node, for each node alone
// (-role node) and for none (a client driver): each node answers, picks and
// ranks as with every node kept, and the validator is the same in all three.
func TestMockScriptPerNode(t *testing.T) {
	cfg := mockTestConfig()
	v := mockTask(1, 0, 1, "verification")
	s := mockTask(2, 1, 1, "selection")
	r := mockTask(3, 2, 1, "ranking")
	sel := map[int32]int32{0: 2, 1: 3, 2: 2, 3: 0}
	rows := []testset.MockRow{mockRow(v, 0, nil, nil), mockRow(s, 2, sel, nil), mockRow(r, 0, nil, []int32{2, 0, 3, 1})}
	rows[0].Answers[1] = "wrong answer" // node 1 scripted with a wrong verification answer
	rows[2].Rankings[1] = []int32{3, 1, 0, 2}
	tasks := []testset.Task{v, s, r}
	_, all, err := writeMock(t, cfg, tasks, rows)
	if err != nil {
		t.Fatal(err)
	}
	load := func(keep []int32) *mockScript {
		jobs, err := testSetJobs(tasks, cfg)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "mock.jsonl")
		if err := testset.WriteMockJSONL(path, rows); err != nil {
			t.Fatal(err)
		}
		sc, err := loadMockScript(path, jobs, cfg, keep)
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range jobs {
			if j.mock == nil || j.mock.CorrectAnswer != rows[j.taskID-1].CorrectAnswer || j.mock.Answers != nil {
				t.Errorf("task %d: job row %+v, want the row cut to correct_answer", j.taskID, j.mock)
			}
		}
		return sc
	}
	sets := map[string][]string{ // candidate sets, a corrupted text included
		v.Prompt: {rows[0].Answers[0], "wrong answer", "byz-corrupted"},
		s.Prompt: {rows[1].Answers[0], rows[1].Answers[1], "byz-corrupted", rows[1].Answers[2], rows[1].Answers[3]},
		r.Prompt: {rows[2].Answers[0], "byz-corrupted", rows[2].Answers[1], rows[2].Answers[2], rows[2].Answers[3]},
	}
	none := mockValidator{script: load(nil), fallback: validator.Scored{}}
	fullV := mockValidator{script: all, fallback: validator.Scored{}}
	for _, id := range cfg.NodeIDs() {
		one := mockValidator{script: load([]int32{id}), fallback: validator.Scored{}}
		for prompt, cands := range sets {
			want, _ := mockLLM{id: id, script: all}.Generate(context.Background(), prompt)
			if got, _ := (mockLLM{id: id, script: one.script}).Generate(context.Background(), prompt); got != want {
				t.Errorf("node %d %q: answers %q, want %q", id, prompt, got, want)
			}
			for name, pair := range map[string][2]validator.Validator{
				"validator": {one, fullV},
				"client":    {none, fullV},
				"picker":    {mockPicker{id: id, v: one}, mockPicker{id: id, v: fullV}},
			} {
				if got, want := pair[0].Rank(prompt, cands), pair[1].Rank(prompt, cands); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("node %d %q %s: %v, want %v", id, prompt, name, got, want)
				}
			}
			got, gerr := mockRanker{id: id, script: one.script}.Rank(context.Background(), prompt, cands)
			want2, werr := mockRanker{id: id, script: all}.Rank(context.Background(), prompt, cands)
			if fmt.Sprint(got) != fmt.Sprint(want2) || (gerr == nil) != (werr == nil) {
				t.Errorf("node %d %q ranker: %v (%v), want %v (%v)", id, prompt, got, gerr, want2, werr)
			}
		}
	}
}

// TestLoadMockScriptRepeatedPrompt: tasks sharing a prompt must script it the
// same way, and a task has one row.
func TestLoadMockScriptRepeatedPrompt(t *testing.T) {
	cfg := mockTestConfig()
	a := mockTask(1, 0, 1, "selection")
	b := mockTask(2, 1, 1, "selection")
	b.Prompt = a.Prompt
	rowA := mockRow(a, 0, allSelect(0), nil)
	same := rowA
	same.TaskID, same.ClientID = b.TaskID, b.ClientID
	if _, _, err := writeMock(t, cfg, []testset.Task{a, b}, []testset.MockRow{rowA, same}); err != nil {
		t.Errorf("same script refused: %v", err)
	}
	other := mockRow(b, 1, allSelect(1), nil)
	other.Answers = rowA.Answers
	other.CorrectAnswer = rowA.Answers[1]
	if _, _, err := writeMock(t, cfg, []testset.Task{a, b}, []testset.MockRow{rowA, other}); err == nil || !strings.Contains(err.Error(), "share a prompt") {
		t.Errorf("different scripts for one prompt: err = %v", err)
	}
	if _, _, err := writeMock(t, cfg, []testset.Task{a}, []testset.MockRow{rowA, rowA}); err == nil || !strings.Contains(err.Error(), "two rows for task") {
		t.Errorf("two rows for one task: err = %v", err)
	}
}

// TestMockRunPenalizesScriptedWrongProposers runs a scripted test set on a
// live in-process cluster, every request through its client (timer t = 6 s,
// then a broadcast): correct rows commit with correct_answer at their
// designated proposer; node 1's wrong verification answers and node 2's wrong
// selections are refused on every attempt, fail over and commit
// correct_answer at the next proposer, and — once their intervals certify —
// are penalized in that family.
func TestMockRunPenalizesScriptedWrongProposers(t *testing.T) {
	cfg, err := config.Load("../../cluster_config/config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for i := range cfg.Nodes { // no API calls
		cfg.Nodes[i].LLM.MockLLM = true
	}
	cfg.Consensus.SetNodeTimeoutForTest(2) // refused rounds fail at this timeout
	cfg.Consensus.CheckpointInterval = 2
	freePorts(t, cfg) // other packages' tests may run clusters on the config's ports at the same time (go test ./...)

	var tasks []testset.Task
	var rows []testset.MockRow
	add := func(c int, typ string, row func(testset.Task) testset.MockRow) {
		for ts := int64(1); ts <= 2; ts++ {
			tk := mockTask(len(tasks)+1, c, ts, typ)
			tasks = append(tasks, tk)
			rows = append(rows, row(tk))
		}
	}
	// node 0: correct verification
	add(0, "verification", func(tk testset.Task) testset.MockRow { return mockRow(tk, 0, nil, nil) })
	// node 1: proposes a wrong verification answer
	add(1, "verification", func(tk testset.Task) testset.MockRow {
		r := mockRow(tk, 0, nil, nil)
		r.Answers[1] = "wrong answer"
		return r
	})
	// node 2: selects node 3's candidate; node 0's is correct
	add(2, "selection", func(tk testset.Task) testset.MockRow {
		sel := allSelect(0)
		sel[2] = 3
		return mockRow(tk, 0, sel, nil)
	})
	// node 3: ranking, every node ranks node 1 first
	add(3, "ranking", func(tk testset.Task) testset.MockRow { return mockRow(tk, 1, nil, []int32{1, 0, 2, 3}) })

	jobs, script, err := writeMock(t, cfg, tasks, rows)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := startTestSetCluster(cfg, jobs, nil, script)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.stop()
	if err := cl.startClients(cfg, 6*time.Second, true, true); err != nil {
		t.Fatal(err)
	}

	for _, j := range jobs {
		req := buildJobRequest(cl, j)
		ctx, cancel := context.WithTimeout(context.Background(),
			6*time.Second+time.Duration(len(cfg.Nodes)+1)*cfg.Consensus.MaxRetryTimeout())
		res, err := cl.clientFor(j.client).SendTo(ctx, req, int32(j.proposer))
		cancel()
		if err != nil {
			t.Fatalf("task %d: %v", j.taskID, err)
		}
		liar := j.proposer == 1 || j.proposer == 2 // scripted to propose a wrong answer / selection
		if liar == (res.Proposer == int32(j.proposer)) {
			t.Errorf("task %d (designated %d): answered by %d, want %s", j.taskID, j.proposer, res.Proposer,
				map[bool]string{true: "the next proposer after failover", false: "the designated proposer"}[liar])
		}
		if res.Resp.Answer != j.mock.CorrectAnswer {
			t.Errorf("task %d: answer %q, want %q", j.taskID, res.Resp.Answer, j.mock.CorrectAnswer)
		}
		if _, err := node.CheckReplyProof(res.Resp, req, res.Proposer, cl.reg.Nodes, cfg.Consensus.Quorum, cl.validator); err != nil {
			t.Errorf("task %d: client refuses the reply: %v", j.taskID, err)
		}
	}

	// One epoch per proposer's interval of 2. Failover gives nodes 2 and 3
	// two more instances each (node 1's and node 2's requests), so wait for
	// the intervals holding the wrong ones: node 1's (1, 2] and node 2's
	// (2, 4] — its first two instances are node 1's failed-over requests.
	nd := cl.nodes[0]
	deadline := time.Now().Add(60 * time.Second)
	for (nd.CertifiedCPForTest(1) < 2 || nd.CertifiedCPForTest(2) < 4) && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if cp1, cp2 := nd.CertifiedCPForTest(1), nd.CertifiedCPForTest(2); cp1 < 2 || cp2 < 4 {
		t.Fatalf("certified cp of node 1 = %d (want 2), of node 2 = %d (want 4)", cp1, cp2)
	}
	pens := strings.Join(nd.CertifiedPenaltiesForTest(), "\n")
	for _, want := range []string{"SQ node 1 (1/", "SQ node 2 (2/"} {
		if !strings.Contains(pens, want) {
			t.Errorf("no %q penalty; certified:\n%s", want, pens)
		}
	}
	for _, bad := range []string{"node 0 (", "node 3 ("} {
		if strings.Contains(pens, bad) {
			t.Errorf("unexpected penalty for %q; certified:\n%s", bad, pens)
		}
	}
	sq := map[int32]map[string]float64{}
	for _, g := range nd.EpochStateForTest().Gs {
		sq[g.NodeId] = map[string]float64{}
		for _, f := range g.Sq {
			sq[g.NodeId][f.Family] = f.Sq
		}
	}
	if sq[1]["verification"] >= 1 || sq[2]["selection"] >= 1 {
		t.Errorf("penalized SQ not below neutral: node 1 verification %.3f, node 2 selection %.3f",
			sq[1]["verification"], sq[2]["selection"])
	}
}

// freePorts moves every node onto a free loopback port.
func freePorts(t *testing.T, cfg *config.Config) {
	t.Helper()
	for i := range cfg.Nodes {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Nodes[i].Address = lis.Addr().String()
		lis.Close()
	}
}

// buildJobRequest signs j's REQUEST as runJobs does.
func buildJobRequest(cl *cluster, j job) *pb.ClientRequest {
	req := &pb.ClientRequest{
		Prompt: j.sample.Prompt, ClientId: j.client, Timestamp: j.timestamp,
		Type: string(j.reqType), MsgType: node.KindRequest,
	}
	req.Signature = crypto.Sign(cl.clientKeys[j.client], node.BuildClientRequestPayload(req))
	return req
}
