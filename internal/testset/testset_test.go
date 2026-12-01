package testset

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestApportionSumsExactly(t *testing.T) {
	cases := []struct {
		total int
		pct   map[string]float64
		want  map[string]int
	}{
		{100, map[string]float64{"a": 50, "b": 50}, map[string]int{"a": 50, "b": 50}},
		// thirds: 3.333… each, one leftover unit to the smallest key on the tie
		{10, map[string]float64{"a": 33.33, "b": 33.33, "c": 33.34}, map[string]int{"a": 3, "b": 3, "c": 4}},
		{10, map[string]float64{"c": 100.0 / 3, "b": 100.0 / 3, "a": 100.0 / 3}, map[string]int{"a": 4, "b": 3, "c": 3}},
		// a 0% key never gets a leftover unit
		{7, map[string]float64{"a": 0, "b": 50, "c": 50}, map[string]int{"a": 0, "b": 4, "c": 3}},
		{0, map[string]float64{"a": 60, "b": 40}, map[string]int{"a": 0, "b": 0}},
	}
	for _, c := range cases {
		got := apportion(c.total, c.pct)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("apportion(%d, %v) = %v, want %v", c.total, c.pct, got, c.want)
		}
	}
	// Invariant over many totals: exact sum, each within one unit of its share.
	pct := map[string]float64{"a": 12.5, "b": 37.5, "c": 21.7, "d": 28.3}
	for total := 0; total < 500; total++ {
		sum := 0
		for k, n := range apportion(total, pct) {
			sum += n
			if exact := float64(total) * pct[k] / 100; float64(n) < exact-1 || float64(n) > exact+1 {
				t.Fatalf("total %d: %s got %d, exact share %v", total, k, n, exact)
			}
		}
		if sum != total {
			t.Fatalf("total %d: counts sum to %d", total, sum)
		}
	}
}

func fixture(name string) string {
	return filepath.Join("..", "bench", "testdata", name)
}

// fixtureSpec draws from the suite fixtures: gsm8k (4), math, effibench (3), mtbench (3).
func fixtureSpec() *Spec {
	return &Spec{
		TotalTasks: 10,
		Seed:       7,
		Clients:    map[string]float64{"client-0": 50, "client-1": 30, "client-2": 20},
		Categories: map[string]CategorySpec{
			"deterministic": {Percent: 40, Type: "verification", Datasets: map[string]DatasetSpec{
				"gsm8k": {Percent: 50, Path: fixture("gsm8k_mini.jsonl")},
				"math":  {Percent: 50, Path: fixture("math_mini.jsonl")},
			}},
			"efficiency": {Percent: 30, Type: "selection", Datasets: map[string]DatasetSpec{
				"effibench": {Percent: 100, Path: fixture("effibench_mini.jsonl")},
			}},
			"open_ended": {Percent: 30, Type: "ranking", Datasets: map[string]DatasetSpec{
				"mtbench": {Percent: 100, Path: fixture("mtbench_mini.jsonl")},
			}},
		},
	}
}

func TestGenerateHonorsEverySplit(t *testing.T) {
	s := fixtureSpec()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	tasks, err := Generate(s, []int32{0, 1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 10 {
		t.Fatalf("got %d tasks, want 10", len(tasks))
	}
	byCat, byDS, byClient := map[string]int{}, map[string]int{}, map[string]int{}
	seen := map[string]bool{}
	lastTS := map[string]int64{}
	for i, task := range tasks {
		byCat[task.Category]++
		byDS[task.Dataset]++
		byClient[task.ClientID]++
		if task.TaskID != i+1 {
			t.Errorf("task at %d has id %d, want %d", i, task.TaskID, i+1)
		}
		if want := lastTS[task.ClientID] + 1; task.Timestamp != want {
			t.Errorf("task %d: %s timestamp %d, want %d (1, 2, … per client down the file)", task.TaskID, task.ClientID, task.Timestamp, want)
		}
		lastTS[task.ClientID] = task.Timestamp
		if want := int32(task.ClientID[len(task.ClientID)-1] - '0'); task.NodeID != want {
			t.Errorf("%s: node %d, want %d (client-i heads at cfg.Nodes[i])", task.ClientID, task.NodeID, want)
		}
		if seen[task.SampleID] {
			t.Errorf("sample %s drawn twice", task.SampleID)
		}
		seen[task.SampleID] = true
		if task.Prompt == "" {
			t.Errorf("task %d: empty prompt", task.TaskID)
		}
		wantType := map[string]string{"deterministic": "verification", "efficiency": "selection", "open_ended": "ranking"}[task.Category]
		if task.Type != wantType {
			t.Errorf("task %d: type %s, want %s", task.TaskID, task.Type, wantType)
		}
	}
	for k, want := range map[string]int{"deterministic": 4, "efficiency": 3, "open_ended": 3} {
		if byCat[k] != want {
			t.Errorf("category %s: %d tasks, want %d", k, byCat[k], want)
		}
	}
	for k, want := range map[string]int{"gsm8k": 2, "math": 2, "effibench": 3, "mtbench": 3} {
		if byDS[k] != want {
			t.Errorf("dataset %s: %d tasks, want %d", k, byDS[k], want)
		}
	}
	for k, want := range map[string]int{"client-0": 5, "client-1": 3, "client-2": 2} {
		if byClient[k] != want {
			t.Errorf("%s: %d tasks, want %d", k, byClient[k], want)
		}
	}
}

func TestReadJSONLRoundTripsAndChecksTimestamps(t *testing.T) {
	tasks, err := Generate(fixtureSpec(), []int32{0, 1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "ts.jsonl")
	if err := WriteJSONL(p, tasks); err != nil {
		t.Fatal(err)
	}
	got, err := ReadJSONL(p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, tasks) {
		t.Fatal("ReadJSONL did not give back what WriteJSONL wrote")
	}

	bad := map[string]func([]Task){
		"missing task_id":   func(ts []Task) { ts[3].TaskID = 0 },
		"missing timestamp": func(ts []Task) { ts[3].Timestamp = 0 },
		"timestamp repeats": func(ts []Task) {
			for i := 1; i < len(ts); i++ {
				if ts[i].ClientID == ts[0].ClientID {
					ts[i].Timestamp = ts[0].Timestamp
					return
				}
			}
		},
	}
	for name, mutate := range bad {
		ts := append([]Task(nil), tasks...)
		mutate(ts)
		if err := WriteJSONL(p, ts); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadJSONL(p); err == nil {
			t.Errorf("%s: ReadJSONL accepted it", name)
		}
	}
}

func TestGenerateIsDeterministic(t *testing.T) {
	a, err := Generate(fixtureSpec(), []int32{0, 1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Generate(fixtureSpec(), []int32{0, 1, 2, 3})
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same spec gave two different test sets")
	}
	s := fixtureSpec()
	s.Seed = 8
	c, _ := Generate(s, []int32{0, 1, 2, 3})
	if reflect.DeepEqual(a, c) {
		t.Fatal("a different seed gave the same test set")
	}
}

func TestGenerateRefusesTooFewSamples(t *testing.T) {
	s := fixtureSpec()
	s.TotalTasks = 40 // effibench's 30% = 12 > its 3 fixture samples
	if _, err := Generate(s, []int32{0, 1, 2, 3}); err == nil || !strings.Contains(err.Error(), "needs") {
		t.Fatalf("want a too-few-samples error, got %v", err)
	}
}

func TestGenerateRefusesUnknownClient(t *testing.T) {
	s := fixtureSpec()
	s.Clients = map[string]float64{"client-0": 50, "client-4": 50}
	if _, err := Generate(s, []int32{0, 1, 2, 3}); err == nil || !strings.Contains(err.Error(), "client-4") {
		t.Fatalf("want an unknown-client error, got %v", err)
	}
}

func TestValidateRejects(t *testing.T) {
	cases := map[string]func(s *Spec){
		"zero total":       func(s *Spec) { s.TotalTasks = 0 },
		"clients sum":      func(s *Spec) { s.Clients["client-0"] = 40 },
		"negative percent": func(s *Spec) { s.Clients = map[string]float64{"client-0": 110, "client-1": -10} },
		"categories sum":   func(s *Spec) { c := s.Categories["open_ended"]; c.Percent = 20; s.Categories["open_ended"] = c },
		"datasets sum":     func(s *Spec) { s.Categories["deterministic"].Datasets["math"] = DatasetSpec{Percent: 40, Path: "x"} },
		"unknown dataset":  func(s *Spec) { s.Categories["efficiency"].Datasets["nosuch"] = DatasetSpec{Path: "x"} },
		"missing path":     func(s *Spec) { s.Categories["efficiency"].Datasets["effibench"] = DatasetSpec{Percent: 100} },
		"bad type":         func(s *Spec) { c := s.Categories["efficiency"]; c.Type = "fast"; s.Categories["efficiency"] = c },
		"dataset in two": func(s *Spec) {
			s.Categories["open_ended"].Datasets["mtbench"] = DatasetSpec{Percent: 50, Path: "x"}
			s.Categories["open_ended"].Datasets["gsm8k"] = DatasetSpec{Percent: 50, Path: "x"}
		},
		"no categories": func(s *Spec) { s.Categories = nil },
	}
	for name, mutate := range cases {
		s := fixtureSpec()
		mutate(s)
		if err := s.Validate(); err == nil {
			t.Errorf("%s: Validate accepted it", name)
		}
	}
}

func TestLoadSpecRejectsUnknownKeys(t *testing.T) {
	p := filepath.Join(t.TempDir(), "t.yaml")
	os.WriteFile(p, []byte("total_tasks: 10\nclients: {client-0: 100}\ncategories:\n  a:\n    percentage: 100\n"), 0o644)
	if _, err := LoadSpec(p); err == nil || !strings.Contains(err.Error(), "percentage") {
		t.Fatalf("want an unknown-key error, got %v", err)
	}
}

func TestDrawFiltersAndDedupes(t *testing.T) {
	p := filepath.Join(t.TempDir(), "gsm8k.jsonl")
	lines := []string{
		`{"_split":"test","_subset":"main","question":"q1","answer":"#### 1"}`,
		`{"_split":"test","_subset":"socratic","question":"q1","answer":"#### 1"}`, // same prompt as line 1
		`{"_split":"test","_subset":"main","question":"q2","answer":"#### 2"}`,
		`{"_split":"train","_subset":"main","question":"q3","answer":"#### 3"}`,
	}
	os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644)

	got, err := draw("gsm8k", DatasetSpec{Path: p}, 3, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	prompts := map[string]bool{}
	for _, s := range got {
		if prompts[s.Prompt] {
			t.Fatalf("prompt drawn twice: %q", s.Prompt)
		}
		prompts[s.Prompt] = true
	}
	if _, err := draw("gsm8k", DatasetSpec{Path: p}, 4, 1, false); err == nil {
		t.Fatal("4 draws from 3 distinct prompts succeeded")
	}

	got, err = draw("gsm8k", DatasetSpec{Path: p, Splits: []string{"test"}}, 2, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range got {
		if s.Split != "test" {
			t.Errorf("split filter let %q through", s.Split)
		}
	}
	if _, err := draw("gsm8k", DatasetSpec{Path: p, Splits: []string{"train"}, Subsets: []string{"socratic"}}, 1, 1, false); err == nil {
		t.Fatal("train/socratic matches nothing, but draw succeeded")
	}
}

// With allow_repeats, a dataset short of prompts starts its permutation over:
// every distinct prompt is drawn once before any is drawn again, and the
// first draws are the ones a draw without repeats gives.
func TestDrawRepeatsCycleThePool(t *testing.T) {
	p := filepath.Join(t.TempDir(), "gsm8k.jsonl")
	lines := []string{
		`{"_split":"test","_subset":"main","question":"q1","answer":"#### 1"}`,
		`{"_split":"test","_subset":"main","question":"q2","answer":"#### 2"}`,
		`{"_split":"test","_subset":"main","question":"q3","answer":"#### 3"}`,
	}
	os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644)

	unique, err := draw("gsm8k", DatasetSpec{Path: p}, 3, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	got, err := draw("gsm8k", DatasetSpec{Path: p}, 7, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range got {
		if want := unique[i%3].Prompt; s.Prompt != want {
			t.Fatalf("draw %d = %q, want %q (the pool's permutation, cycled)", i, s.Prompt, want)
		}
	}
	if _, err := draw("gsm8k", DatasetSpec{Path: p, Splits: []string{"train"}}, 1, 1, true); err == nil {
		t.Fatal("an empty pool with repeats succeeded")
	}
}
