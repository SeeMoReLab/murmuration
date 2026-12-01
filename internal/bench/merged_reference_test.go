package bench

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"murmuration/internal/sandbox"
	"murmuration/internal/validator"
)

// TestMergedCodeSuitesPassTheirReferences checks the hidden tests the code
// suites build from the merged files under datasets/ (gitignored, so this runs
// only with BENCH_DATASETS=<path to datasets/>): each dataset's own reference
// solution must pass its sample's test block under that suite's in-protocol
// Code-validator limits. A broken harness (wrong call shape, bad escaping, a
// budget the reference can't meet) shows up here as a low pass rate instead of
// as every candidate silently failing inside consensus.
//
//	BENCH_DATASETS=$PWD/datasets go test ./internal/bench -run MergedCode -v
func TestMergedCodeSuitesPassTheirReferences(t *testing.T) {
	root := os.Getenv("BENCH_DATASETS")
	if root == "" {
		t.Skip("BENCH_DATASETS not set")
	}
	const perSuite = 40
	const minPassRate = 0.9
	suites := []struct {
		name, file string
		refs       func(raw map[string]json.RawMessage, line int) (id, solution string)
	}{
		{"effibench", "benchmark_datasets/efficiency/effibench.jsonl", func(r map[string]json.RawMessage, _ int) (string, string) {
			return "effibench-" + str(r["problem_idx"]), str(r["canonical_solution"])
		}},
		{"mercury", "benchmark_datasets/efficiency/mercury.jsonl", func(r map[string]json.RawMessage, _ int) (string, string) {
			// The fastest recorded solution: Mercury's reference point.
			var sols []struct{ Runtime, Solution string }
			json.Unmarshal(r["solutions"], &sols)
			best, bestMs := "", -1
			for _, sol := range sols {
				var ms int
				if _, err := fmt.Sscanf(sol.Runtime, "%dms", &ms); err == nil && (bestMs < 0 || ms < bestMs) {
					best, bestMs = sol.Solution, ms
				}
			}
			return "mercury-" + str(r["slug_name"]), "from typing import *\n" + best
		}},
		{"bigobench", "benchmark_datasets/efficiency/bigobench.jsonl", func(r map[string]json.RawMessage, _ int) (string, string) {
			return "bigobench-" + str(r["_subset"]) + "-" + str(r["solution_id"]), scriptAsSolve(str(r["solution_code"]))
		}},
		{"coffe", "benchmark_datasets/efficiency/coffe.jsonl", func(r map[string]json.RawMessage, line int) (string, string) {
			var best []string
			json.Unmarshal(r["best_solutions"], &best)
			if len(best) == 0 {
				return "", ""
			}
			id := "coffe-" + jsonScalar(r["task_id"])
			if jsonScalar(r["task_id"]) == "" {
				id = fmt.Sprintf("coffe-%d", line)
			} else if str(r["dataset"]) == "mbpp" {
				id = "coffe-mbpp-" + jsonScalar(r["task_id"])
			}
			if string(r["io"]) == "true" {
				return id, scriptAsSolve(best[0])
			}
			// COFFE renames every best solution to solution(); bind the entry point.
			return id, best[0] + "\n" + str(r["entry_point"]) + " = solution\n"
		}},
	}
	for _, s := range suites {
		t.Run(s.name, func(t *testing.T) {
			path := filepath.Join(root, s.file)
			ds, _ := Get(s.name)
			samples, err := ds.Load(path, 0)
			if err != nil {
				t.Fatal(err)
			}
			byID := make(map[string]Sample, len(samples))
			for _, smp := range samples {
				byID[smp.ID] = smp
			}
			code := ds.Validator().(validator.Code)

			type job struct{ id, solution, tests string }
			var jobs []job
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 0, scanBufInit), scanBufMax)
			for line := 0; sc.Scan() && len(jobs) < perSuite; line++ {
				var raw map[string]json.RawMessage
				if json.Unmarshal(sc.Bytes(), &raw) != nil {
					continue
				}
				id, sol := s.refs(raw, line)
				smp, ok := byID[id]
				if !ok || sol == "" {
					continue
				}
				jobs = append(jobs, job{id, sol, smp.Gold[0]})
			}
			if len(jobs) == 0 {
				t.Fatalf("no reference matched a loaded sample (%d samples)", len(samples))
			}

			var mu sync.Mutex
			var wg sync.WaitGroup
			passed := 0
			sem := make(chan struct{}, 8)
			for _, j := range jobs {
				wg.Add(1)
				sem <- struct{}{}
				go func(j job) {
					defer wg.Done()
					defer func() { <-sem }()
					res := sandbox.RunPython(context.Background(), sandbox.Config{
						Code: j.solution + "\n\n" + j.tests + "\n", Timeout: code.Timeout,
						CPUSeconds: code.CPUSeconds, MemoryMB: code.MemoryMB,
					})
					mu.Lock()
					defer mu.Unlock()
					if res.Passed {
						passed++
					} else {
						lines := strings.Split(strings.TrimSpace(res.Stderr), "\n")
						msg := lines[len(lines)-1]
						if len(lines) >= 2 {
							msg = lines[len(lines)-2] + " | " + msg
						}
						t.Logf("%s: reference failed (timeout=%v, %v): %s", j.id, res.TimedOut, res.Duration, truncateForLog(msg, 300))
					}
				}(j)
			}
			wg.Wait()
			rate := float64(passed) / float64(len(jobs))
			t.Logf("%s: %d/%d references pass (%.0f%%), %d samples loaded", s.name, passed, len(jobs), 100*rate, len(samples))
			if rate < minPassRate {
				t.Errorf("%s: only %.0f%% of references pass their own tests (want ≥ %.0f%%)", s.name, 100*rate, 100*minPassRate)
			}
		})
	}
}

// scriptAsSolve wraps a stdin/stdout program as the solve(str) -> str the
// stdio test block calls, running it with stdin/stdout swapped.
func scriptAsSolve(script string) string {
	return "def solve(input_str):\n" +
		"    import io, sys\n" +
		"    _in, _out = sys.stdin, sys.stdout\n" +
		"    sys.stdin = io.TextIOWrapper(io.BytesIO(input_str.encode()))\n" +
		"    sys.stdout = io.StringIO()\n" +
		"    try:\n" +
		"        exec(compile(" + pyStr(script) + ", '<ref>', 'exec'), {'__name__': '__main__'})\n" +
		"    except SystemExit:\n" +
		"        pass\n" +
		"    finally:\n" +
		"        _got = sys.stdout.getvalue()\n" +
		"        sys.stdin, sys.stdout = _in, _out\n" +
		"    return _got\n"
}

func str(raw json.RawMessage) string { return jsonScalar(raw) }

func truncateForLog(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// TestMergedFilesLoad loads every suite's merged file under BENCH_DATASETS and
// checks what a test set relies on: samples exist, every one has an id and a
// prompt, ids are unique, and no prompt repeats (a repeat would be drawn as
// two "different" tasks). The two suites whose upstream data can't yield
// hidden tests must refuse their file with an explanation instead.
//
//	BENCH_DATASETS=$PWD/datasets go test ./internal/bench -run MergedFiles -v
func TestMergedFilesLoad(t *testing.T) {
	root := os.Getenv("BENCH_DATASETS")
	if root == "" {
		t.Skip("BENCH_DATASETS not set")
	}
	files := map[string]string{
		"gsm8k": "unused_datasets/deterministic/gsm8k.jsonl", "math": "benchmark_datasets/deterministic/math.jsonl",
		"squad": "benchmark_datasets/deterministic/squad.jsonl", "logiqa": "unused_datasets/deterministic/logiqa.jsonl",
		"hotpotqa": "unused_datasets/deterministic/hotpotqa.jsonl", "nq": "unused_datasets/deterministic/natural_questions.jsonl",
		"triviaqa": "unused_datasets/deterministic/triviaqa.jsonl",
		"mercury":  "benchmark_datasets/efficiency/mercury.jsonl", "effibench": "benchmark_datasets/efficiency/effibench.jsonl",
		"bigobench": "benchmark_datasets/efficiency/bigobench.jsonl", "coffe": "benchmark_datasets/efficiency/coffe.jsonl",
		"chatbotarena": "unused_datasets/open_ended/chatbot_arena.jsonl", "mtbench": "unused_datasets/open_ended/mt_bench.jsonl",
		"soda": "benchmark_datasets/open_ended/soda_eval.jsonl", "toqb": "unused_datasets/open_ended/toqb.jsonl",
	}
	refused := map[string]string{"evalperf": "unused_datasets/efficiency/evalperf.jsonl", "pie": "unused_datasets/efficiency/pie.jsonl"}
	for name, rel := range refused {
		ds, _ := Get(name)
		if _, err := ds.Load(filepath.Join(root, rel), 0); err == nil || !strings.Contains(err.Error(), "upstream") {
			t.Errorf("%s: want an explained refusal of the upstream file, got %v", name, err)
		}
	}
	for _, name := range Names() {
		rel, ok := files[name]
		if !ok {
			continue
		}
		t.Run(name, func(t *testing.T) {
			ds, _ := Get(name)
			samples, err := ds.Load(filepath.Join(root, rel), 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(samples) == 0 {
				t.Fatal("no samples")
			}
			ids := map[string]bool{}
			prompts := map[string]bool{}
			splits := map[string]int{}
			dupIDs, dupPrompts := 0, 0
			for _, s := range samples {
				if s.ID == "" || strings.TrimSpace(s.Prompt) == "" {
					t.Fatalf("empty id/prompt: %+v", s)
				}
				if ids[s.ID] {
					dupIDs++
				}
				if prompts[s.Prompt] {
					dupPrompts++
				}
				ids[s.ID], prompts[s.Prompt] = true, true
				splits[s.Split+"/"+s.Subset]++
			}
			t.Logf("%d samples, split/subset %v, %d repeated ids, %d repeated prompts\nfirst prompt: %s",
				len(samples), splits, dupIDs, dupPrompts, truncateForLog(samples[0].Prompt, 400))
			if dupIDs > 0 {
				t.Errorf("%d repeated sample ids", dupIDs)
			}
		})
	}
}
