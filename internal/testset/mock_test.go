package testset

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var mockNodes = []int32{0, 1, 2, 3}

// mockSpec is fixtureSpec (10 tasks: 4 verification, 3 selection, 3 ranking)
// with the mock on.
func mockSpec() *Spec {
	s := fixtureSpec()
	s.MockFlag = true
	s.Mock = MockSpec{
		SelectionWinners: map[int32]float64{0: 40, 2: 30, 1: 20, 3: 10},
		RankingWinners:   map[int32]float64{0: 40, 2: 30, 1: 20, 3: 10},
		RankingNoise:     0.3,
		AnswerBytes:      map[string]SizeRange{"deterministic": {Min: 5, Max: 40}},
	}
	return s
}

func generateMock(t *testing.T, s *Spec) ([]Task, []MockRow) {
	t.Helper()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	tasks, err := Generate(s, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := GenerateMock(s, tasks, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	return tasks, rows
}

func TestGenerateMockScriptsEveryRound(t *testing.T) {
	s := mockSpec()
	tasks, rows := generateMock(t, s)
	if len(rows) != len(tasks) {
		t.Fatalf("%d rows for %d tasks", len(rows), len(tasks))
	}
	for i, r := range rows {
		task := tasks[i]
		if r.TaskID != task.TaskID || r.ClientID != task.ClientID || r.Type != task.Type {
			t.Fatalf("row %d is (%d, %s, %s), task is (%d, %s, %s)", i, r.TaskID, r.ClientID, r.Type, task.TaskID, task.ClientID, task.Type)
		}
		if len(r.Answers) != len(mockNodes) {
			t.Fatalf("task %d: %d answers, want one per node", r.TaskID, len(r.Answers))
		}
		size := s.answerBytes(task.Category)
		for id, a := range r.Answers {
			if len(a) < size.Min || len(a) > size.Max {
				t.Errorf("task %d node %d: answer of %d bytes, want %d–%d", r.TaskID, id, len(a), size.Min, size.Max)
			}
		}

		switch r.Type {
		case "verification":
			if r.Winner != nil || r.Selections != nil || r.Rankings != nil {
				t.Errorf("task %d: verification row has a winner, selections or rankings", r.TaskID)
			}
			for id, a := range r.Answers {
				if a != r.CorrectAnswer {
					t.Errorf("task %d: node %d answers differently from the correct answer", r.TaskID, id)
				}
			}
		case "selection", "ranking":
			if r.Winner == nil {
				t.Fatalf("task %d: %s row has no winner", r.TaskID, r.Type)
			}
			if r.CorrectAnswer != r.Answers[*r.Winner] {
				t.Errorf("task %d: correct answer isn't the winner's", r.TaskID)
			}
			seen := map[string]bool{}
			for _, a := range r.Answers {
				if seen[a] {
					t.Errorf("task %d: two nodes give the same answer", r.TaskID)
				}
				seen[a] = true
			}
		}
		switch r.Type {
		case "selection":
			for _, id := range mockNodes {
				if r.Selections[id] != *r.Winner {
					t.Errorf("task %d: node %d selects %d, want the winner %d", r.TaskID, id, r.Selections[id], *r.Winner)
				}
			}
		case "ranking":
			for _, id := range mockNodes {
				order := r.Rankings[id]
				sorted := slices.Clone(order)
				slices.Sort(sorted)
				if !slices.Equal(sorted, mockNodes) {
					t.Errorf("task %d: node %d ranking %v is not a permutation of %v", r.TaskID, id, order, mockNodes)
				}
				if order[0] != *r.Winner {
					t.Errorf("task %d: node %d ranks %d first, want the winner %d", r.TaskID, id, order[0], *r.Winner)
				}
			}
		}
	}
}

func TestGenerateMockWinnersAreExact(t *testing.T) {
	s := mockSpec()
	tasks, rows := generateMock(t, s)
	count := map[string]int{}
	for _, task := range tasks {
		count[task.Type]++
	}
	for typ, split := range map[string]map[int32]float64{"selection": s.Mock.SelectionWinners, "ranking": s.Mock.RankingWinners} {
		got := map[string]int{}
		for _, r := range rows {
			if r.Type == typ {
				got[strconv.Itoa(int(*r.Winner))]++
			}
		}
		want := apportion(count[typ], nodeSplit(split))
		for k, n := range want {
			if got[k] != n {
				t.Errorf("%s: node %s wins %d, want %d (of %d)", typ, k, got[k], n, count[typ])
			}
		}
	}
}

func TestGenerateMockNoNoiseRanksIdentically(t *testing.T) {
	s := mockSpec()
	s.Mock.RankingNoise = 0
	_, rows := generateMock(t, s)
	for _, r := range rows {
		for _, id := range mockNodes {
			if r.Rankings != nil && !slices.Equal(r.Rankings[id], r.Rankings[mockNodes[0]]) {
				t.Errorf("task %d: with no noise node %d ranks %v, node %d %v", r.TaskID, id, r.Rankings[id], mockNodes[0], r.Rankings[mockNodes[0]])
			}
		}
	}
}

// The mock is a separate stream: turning it on leaves the test set as it was,
// and the same spec writes byte-identical mock files.
func TestGenerateMockIsDeterministicAndLeavesTasksAlone(t *testing.T) {
	plain := fixtureSpec()
	before, err := Generate(plain, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	tasks, rows := generateMock(t, mockSpec())
	if !reflect.DeepEqual(before, tasks) {
		t.Fatal("mock_flag changed the test set")
	}

	dir := t.TempDir()
	a, b := filepath.Join(dir, "a.jsonl"), filepath.Join(dir, "b.jsonl")
	if err := WriteMockJSONL(a, rows); err != nil {
		t.Fatal(err)
	}
	_, again := generateMock(t, mockSpec())
	if err := WriteMockJSONL(b, again); err != nil {
		t.Fatal(err)
	}
	ab, _ := os.ReadFile(a)
	bb, _ := os.ReadFile(b)
	if !bytes.Equal(ab, bb) {
		t.Fatal("same spec wrote two different mock files")
	}
}

func TestGenerateMockRefusesUnknownNode(t *testing.T) {
	s := mockSpec()
	s.Mock.SelectionWinners = map[int32]float64{0: 50, 7: 50}
	tasks, err := Generate(s, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := GenerateMock(s, tasks, mockNodes); err == nil || !strings.Contains(err.Error(), "node 7") {
		t.Fatalf("want an unknown-node error, got %v", err)
	}
}

func TestValidateRejectsBadMock(t *testing.T) {
	cases := map[string]func(s *Spec){
		"selection sum":     func(s *Spec) { s.Mock.SelectionWinners[0] = 10 },
		"no ranking split":  func(s *Spec) { s.Mock.RankingWinners = nil },
		"noise above 1":     func(s *Spec) { s.Mock.RankingNoise = 1.5 },
		"negative noise":    func(s *Spec) { s.Mock.RankingNoise = -0.1 },
		"unknown category":  func(s *Spec) { s.Mock.AnswerBytes["nosuch"] = SizeRange{Min: 1, Max: 2} },
		"min above max":     func(s *Spec) { s.Mock.AnswerBytes["deterministic"] = SizeRange{Min: 9, Max: 3} },
		"zero-byte answers": func(s *Spec) { s.Mock.AnswerBytes["deterministic"] = SizeRange{Min: 0, Max: 3} },
		"negative node pct": func(s *Spec) { s.Mock.RankingWinners = map[int32]float64{0: 110, 1: -10} },
		"sizes unknown cat": func(s *Spec) { s.Mock.AnswerSizes = map[string][]int{"nosuch": {5}} },
		"sizes and bytes":   func(s *Spec) { s.Mock.AnswerSizes = map[string][]int{"deterministic": {5}} },
		"empty sizes":       func(s *Spec) { s.Mock.AnswerSizes = map[string][]int{"efficiency": {}} },
		"zero-byte size":    func(s *Spec) { s.Mock.AnswerSizes = map[string][]int{"efficiency": {4, 0}} },
	}
	for name, mutate := range cases {
		s := mockSpec()
		mutate(s)
		if err := s.Validate(); err == nil {
			t.Errorf("%s: Validate accepted it", name)
		}
	}
	// Without mock_flag the mock block is not read at all.
	s := mockSpec()
	s.Mock.RankingNoise = 7
	s.MockFlag = false
	if err := s.Validate(); err != nil {
		t.Errorf("mock_flag off, but Validate checked the mock block: %v", err)
	}
}

func TestFillerHasExactSize(t *testing.T) {
	s := mockSpec()
	s.Mock.AnswerBytes = map[string]SizeRange{"deterministic": {Min: 1, Max: 1}, "efficiency": {Min: 1, Max: 1}, "open_ended": {Min: 3, Max: 3}}
	_, rows := generateMock(t, s)
	for _, r := range rows {
		for id, a := range r.Answers {
			want := map[string]int{"verification": 1, "selection": 1, "ranking": 3}[r.Type]
			if len(a) != want || strings.HasPrefix(a, " ") {
				t.Errorf("task %d node %d: %q, want %d bytes not starting with a space", r.TaskID, id, a, want)
			}
		}
	}
}

// A category with answer_sizes draws every answer's size from its list; the
// others keep drawing from their range.
func TestAnswerSizesDrawFromList(t *testing.T) {
	s := mockSpec()
	s.Mock.AnswerSizes = map[string][]int{"efficiency": {7, 300}, "open_ended": {2, 3, 1000}}
	_, rows := generateMock(t, s)
	allowed := map[string][]int{"selection": {7, 300}, "ranking": {2, 3, 1000}}
	seen := map[int]bool{}
	for _, r := range rows {
		if r.Type == "verification" {
			if n := len(r.CorrectAnswer); n < 5 || n > 40 {
				t.Errorf("task %d: %d bytes, outside deterministic's range 5–40", r.TaskID, n)
			}
			continue
		}
		for id, a := range r.Answers {
			if !slices.Contains(allowed[r.Type], len(a)) {
				t.Errorf("task %d node %d: %d bytes, not in %v", r.TaskID, id, len(a), allowed[r.Type])
			}
			seen[len(a)] = true
		}
	}
	if !seen[300] || !seen[1000] {
		t.Errorf("sizes drawn %v: expected the long listed sizes to appear", seen)
	}
}

// 75 ranking tasks at 40/30/20/10 → 30/22.5/15/7.5; the leftover unit goes to
// the smaller key on the tie, node 2.
func TestWinnerQueueSplitsExactly(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	q := winnerQueue(rng, 75, map[int32]float64{0: 40, 2: 30, 1: 20, 3: 10})
	got := map[int32]int{}
	for _, id := range q {
		got[id]++
	}
	if want := map[int32]int{0: 30, 2: 23, 1: 15, 3: 7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("winners %v, want %v", got, want)
	}
}

func TestPlackettLuceFavorsHeavierNodes(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	weight := map[int32]float64{2: 30, 1: 20, 3: 10, 4: 0}
	first := map[int32]int{}
	for range 6000 {
		order := plackettLuce(rng, []int32{1, 2, 3, 4}, weight)
		if order[len(order)-1] != 4 {
			t.Fatalf("zero-weight node not last: %v", order)
		}
		first[order[0]]++
	}
	// Expected 1/2, 1/3, 1/6 of 6000.
	if !(first[2] > first[1] && first[1] > first[3]) || first[2] < 2700 || first[3] > 1200 {
		t.Fatalf("first places %v, want about 3000/2000/1000 for nodes 2/1/3", first)
	}
}

// A prompt repeated in the test set (allow_repeats) is scripted once: every
// task of it gets the first one's answers, selections and rankings, since a
// node's mock LLM answers by prompt alone (cmd/bench refuses two scripts for
// one prompt).
func TestGenerateMockRepeatsShareTheirScript(t *testing.T) {
	s := mockSpec()
	tasks, err := Generate(s, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	// Repeat every task's prompt as a later task of the same type.
	n := len(tasks)
	for i := 0; i < n; i++ {
		r := tasks[i]
		r.TaskID = n + i + 1
		tasks = append(tasks, r)
	}
	rows, err := GenerateMock(s, tasks, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		a, b := rows[i], rows[n+i]
		if b.TaskID != tasks[n+i].TaskID || b.ClientID != tasks[n+i].ClientID {
			t.Fatalf("repeat of task %d: row is task %d / %s, want %d / %s", a.TaskID, b.TaskID, b.ClientID, tasks[n+i].TaskID, tasks[n+i].ClientID)
		}
		if a.CorrectAnswer != b.CorrectAnswer || !reflect.DeepEqual(a.Answers, b.Answers) ||
			!reflect.DeepEqual(a.Selections, b.Selections) || !reflect.DeepEqual(a.Rankings, b.Rankings) {
			t.Fatalf("task %d and its repeat %d are scripted differently", a.TaskID, b.TaskID)
		}
	}
}

// A base test set repeated: tasks in file order, renumbered, τc per client
// down the file, categories taken from base; the mock scripts each distinct
// prompt once, winners exact over them, and every repeat plays its script.
func TestRepeatBase(t *testing.T) {
	gen := fixtureSpec()
	if err := gen.Validate(); err != nil {
		t.Fatal(err)
	}
	base, err := Generate(gen, mockNodes)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "base.jsonl")
	if err := WriteJSONL(path, base); err != nil {
		t.Fatal(err)
	}

	s := mockSpec()
	s.Clients, s.Categories, s.AllowRepeats = nil, nil, false
	s.Base, s.TotalTasks = path, 3*len(base)
	tasks, rows := generateMock(t, s)
	if len(tasks) != 3*len(base) {
		t.Fatalf("got %d tasks, want %d", len(tasks), 3*len(base))
	}
	seq := map[string]int64{}
	for i, task := range tasks {
		b := base[i%len(base)]
		seq[b.ClientID]++
		if task.TaskID != i+1 || task.Timestamp != seq[b.ClientID] || task.ClientID != b.ClientID ||
			task.Prompt != b.Prompt || task.Type != b.Type || task.NodeID != b.NodeID {
			t.Fatalf("task %d: %+v, from base %+v", i+1, task, b)
		}
	}
	if s.Categories["deterministic"].Type != "verification" {
		t.Fatalf("categories not taken from base: %+v", s.Categories)
	}
	wins := map[int32]int{}
	for i, r := range rows {
		first := rows[i%len(base)]
		if !reflect.DeepEqual(r.Answers, first.Answers) || r.TaskID != i+1 {
			t.Fatalf("row %d doesn't play its first task's script", i+1)
		}
		if r.Type == "selection" && i < len(base) {
			wins[*r.Winner]++
		}
	}
	if want := map[int32]int{0: 1, 1: 1, 2: 1}; !reflect.DeepEqual(wins, want) { // 40/30/20/10 of 3 distinct selection prompts
		t.Fatalf("selection winners over distinct prompts %v, want %v", wins, want)
	}

	s.TotalTasks = len(base) + 1
	if _, err := Generate(s, mockNodes); err == nil {
		t.Fatal("total_tasks not a multiple of the base accepted")
	}
	bad := mockSpec()
	bad.Base = path
	if err := bad.Validate(); err == nil {
		t.Fatal("base with clients and categories accepted")
	}
}
