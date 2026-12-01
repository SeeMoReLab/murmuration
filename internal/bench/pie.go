package bench

import (
	"fmt"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// pieDS is PIE (Performance Improvement Edits) — given a correct-but-slow
// reference solution, rewrite it to be faster. The slow snippet is shown in
// the prompt; hidden tests use stress inputs the slow version would not pass
// under the budget. Pass/fail under tight time = the model's rewrite was
// genuinely faster.
//
// JSONL format:
//
//	{"task_id":  "...",
//	 "prompt":   "function spec",
//	 "entry_point": "fn",
//	 "slow_solution": "def fn(...): # quadratic baseline",
//	 "test":     "def check(c): ... ; check({entry_point})",
//	 "budget_ms": 500}
//
// Load also reads the merged upstream file, datasets/unused_datasets/efficiency/pie.jsonl
// (refused — see Load); the format above is the legacy one, which the
// internal/bench/testdata fixtures use.
type pieDS struct{}

func init() { Register(pieDS{}) }

func (pieDS) Name() string { return "pie" }

// Load reads legacy-format PIE JSONL (task_id, prompt, entry_point,
// slow_solution, test, budget_ms). Upstream PIE records
// (datasets/unused_datasets/efficiency/pie.jsonl) are refused with an explanation: each is a
// (slow, fast) pair of accepted CodeNet programs — input/target — with no
// problem statement and no test inputs (CodeNet's test cases are not under
// datasets/), so there is nothing to build hidden tests from.
func (pieDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		TaskID       string `json:"task_id"`
		Prompt       string `json:"prompt"`
		EntryPoint   string `json:"entry_point"`
		SlowSolution string `json:"slow_solution"`
		Test         string `json:"test"`
		BudgetMs     int    `json:"budget_ms"`
		Input        string `json:"input"`
		Target       string `json:"target"`
	}
	return loadJSONL("pie", path, limit, func(i int, rec record) (Sample, error) {
		if rec.SlowSolution == "" && rec.Input != "" && rec.Target != "" {
			return Sample{}, fmt.Errorf("upstream PIE record (a slow/fast program pair with no problem statement or test inputs): " +
				"no hidden tests can be built from it; use PIE in the legacy format (task_id, prompt, entry_point, slow_solution, test)")
		}
		if rec.SlowSolution == "" {
			return Sample{}, fmt.Errorf("missing slow_solution")
		}
		testBody := strings.ReplaceAll(rec.Test, "{entry_point}", rec.EntryPoint)
		id := rec.TaskID
		if id == "" {
			id = fmt.Sprintf("pie-%d", i)
		}
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 500
		}

		visible := rec.Prompt + "\nReference solution (correct but too slow for the hidden stress tests):\n" + strings.TrimSpace(rec.SlowSolution) + "\n"
		instr := fmt.Sprintf(
			"Rewrite the reference solution above to be FAST enough to pass all hidden tests under %d ms. The signature must stay the same; respond with ONLY the new function definition.",
			budget,
		)
		return Sample{
			ID:     id,
			Prompt: buildCodePrompt(instr, visible, testBody),
			Gold:   []string{testBody, fmt.Sprintf("%d", budget)},
		}, nil
	})
}

func (pieDS) Validator() validator.Validator {
	return validator.Code{Timeout: 700 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (pieDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) < 1 {
		return map[string]float64{"pass": 0}
	}
	budgetMs := 500
	if len(s.Gold) >= 2 {
		fmt.Sscanf(s.Gold[1], "%d", &budgetMs)
	}
	out, dur := codePassScore(pred, s.Gold[0], time.Duration(budgetMs)*time.Millisecond)
	out["runtime_ms"] = float64(dur.Milliseconds())
	return out
}
