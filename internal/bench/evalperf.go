package bench

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// evalPerfDS is EvalPerf — the efficiency-aware variant of HumanEval+/MBPP+.
// A candidate is only "correct enough" if it passes the hidden tests within
// the budgeted time. Stress inputs are large enough that an unoptimised
// solution times out; the BFT pass/fail signal then ranks fast solutions
// ahead of slow but otherwise correct ones.
//
// JSONL format:
//
//	{"task_id": "...",
//	 "prompt": "Python function spec...",
//	 "entry_point": "fn",
//	 "test": "def check(c): assert c(...)\ncheck({entry_point})",
//	 "budget_ms": 500}
//
// Load also reads the merged upstream file, datasets/unused_datasets/efficiency/evalperf.jsonl
// (refused — see Load); the format above is the legacy one, which the
// internal/bench/testdata fixtures use.
type evalPerfDS struct{}

func init() { Register(evalPerfDS{}) }

func (evalPerfDS) Name() string { return "evalperf" }

// Load reads legacy-format EvalPerf JSONL (task_id, prompt, entry_point, test,
// budget_ms). Upstream EvalPerf records (datasets/unused_datasets/efficiency/evalperf.jsonl)
// are refused with an explanation: they carry no tests — only a stress input
// (pe_input, median ~1MB, up to ~34MB) and reference solutions — and neither
// can go in the prompt, since the whole prompt, test block included, is sent
// to every LLM, and a reference solution is the answer itself.
func (evalPerfDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		TaskID     string          `json:"task_id"`
		Prompt     string          `json:"prompt"`
		EntryPoint string          `json:"entry_point"`
		Test       string          `json:"test"`
		BudgetMs   int             `json:"budget_ms"`
		PeInput    json.RawMessage `json:"pe_input"`
	}
	return loadJSONL("evalperf", path, limit, func(i int, rec record) (Sample, error) {
		if rec.Test == "" && len(rec.PeInput) > 0 {
			return Sample{}, fmt.Errorf("upstream EvalPerf record (pe_input + reference, no tests): " +
				"its stress input is too large to embed in a prompt and a reference solution would give the answer away; " +
				"use EvalPerf in the legacy format (task_id, prompt, entry_point, test)")
		}
		testBody := strings.ReplaceAll(rec.Test, "{entry_point}", rec.EntryPoint)

		id := rec.TaskID
		if id == "" {
			id = fmt.Sprintf("evalperf-%d", i)
		}
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 500
		}
		return Sample{
			ID: id,
			Prompt: buildCodePrompt(
				fmt.Sprintf("Complete the following Python function. Your solution must finish all hidden tests in under %d milliseconds — choose an efficient algorithm. Respond with ONLY the function definition.", budget),
				rec.Prompt,
				testBody,
			),
			Gold: []string{testBody, fmt.Sprintf("%d", budget)},
		}, nil
	})
}

func (evalPerfDS) Validator() validator.Validator {
	return validator.Code{Timeout: 700 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (evalPerfDS) Score(pred string, s Sample) map[string]float64 {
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
