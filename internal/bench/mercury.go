package bench

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// mercuryDS is Mercury — efficiency benchmark that reports a percentile-style
// runtime score per problem. In-protocol we still use deterministic pass/fail
// under a tight budget (BFT-safe); the offline Score also captures the actual
// runtime so the harness can compute the per-problem percentile.
//
// JSONL format:
//
//	{"task_id": "...",
//	 "prompt": "Python function spec",
//	 "entry_point": "fn",
//	 "test": "def check(c): ... check({entry_point})",
//	 "budget_ms": 500}
//
// Load also reads the merged upstream file, datasets/benchmark_datasets/efficiency/mercury.jsonl;
// the format above is the legacy one, which the internal/bench/testdata fixtures use.
type mercuryDS struct{}

func init() { Register(mercuryDS{}) }

func (mercuryDS) Name() string { return "mercury" }

// Load reads Mercury JSONL in either schema. Legacy records carry a ready
// test; upstream (merged) records carry test_cases (a JSON list of
// {input, expected}) plus the convert_offline / evaluate_offline functions
// Mercury's own harness runs, which the test block reuses:
//
//	inputs, expected = convert_offline((case["input"], case["expected"]))
//	assert evaluate_offline(inputs, Solution().<entry_point>(*inputs), expected)
//
// Upstream records are skipped when they can't be tested here: the train
// split has no test cases ("None"), and some harnesses import lctk (a
// LeetCode-structures package the sandbox doesn't have). The tests start with
// leetCodePrelude.
func (mercuryDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		// legacy
		TaskID   string `json:"task_id"`
		Test     string `json:"test"`
		BudgetMs int    `json:"budget_ms"`
		// both
		Prompt     string `json:"prompt"`
		EntryPoint string `json:"entry_point"`
		// upstream
		SlugName        string   `json:"slug_name"`
		PrettyContent   []string `json:"pretty_content"`
		TestCases       *string  `json:"test_cases"`
		ConvertOffline  string   `json:"convert_offline"`
		EvaluateOffline string   `json:"evaluate_offline"`
	}
	return loadJSONL("mercury", path, limit, func(i int, rec record) (Sample, error) {
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 500
		}
		if rec.TestCases == nil {
			return mercuryLegacySample(i, rec.TaskID, rec.Prompt, rec.EntryPoint, rec.Test, budget), nil
		}

		if *rec.TestCases == "" || *rec.TestCases == "None" ||
			strings.Contains(rec.ConvertOffline, "lctk") || strings.Contains(rec.EvaluateOffline, "lctk") {
			return Sample{}, errSkipSample
		}
		var cases []json.RawMessage
		if err := json.Unmarshal([]byte(*rec.TestCases), &cases); err != nil {
			return Sample{}, fmt.Errorf("test_cases: %w", err)
		}
		kept := make([]string, len(cases))
		for j, c := range cases {
			kept[j] = string(c)
		}
		kept = fitTests(kept, maxTestBlockBytes)
		if len(kept) == 0 || rec.EntryPoint == "" {
			return Sample{}, errSkipSample
		}
		tests := leetCodePrelude + "\n" + strings.TrimSpace(rec.ConvertOffline) + "\n\n" +
			strings.TrimSpace(rec.EvaluateOffline) + "\n\n" +
			"import json as _json\n" +
			"for _case in _json.loads(" + pyStr("["+strings.Join(kept, ", ")+"]") + "):\n" +
			"    _inputs, _expected = convert_offline((_case[\"input\"], _case[\"expected\"]))\n" +
			"    _outputs = getattr(Solution(), " + pyStr(rec.EntryPoint) + ")(*_inputs)\n" +
			"    assert evaluate_offline(_inputs, _outputs, _expected)\n"

		desc := ""
		if len(rec.PrettyContent) > 0 {
			desc = strings.TrimSpace(rec.PrettyContent[0])
		}
		visible := fmt.Sprintf("Problem (%s):\n%s\n\nStarter code:\n%s\n", rec.SlugName, desc, strings.TrimRight(rec.Prompt, "\n"))
		return Sample{
			ID: "mercury-" + rec.SlugName,
			Prompt: buildCodePrompt(
				fmt.Sprintf("Complete the Solution class in Python. Aim for fast, efficient code — the hidden tests time out at %d ms. Respond with ONLY the complete `class Solution` and any imports it needs.", budget),
				visible,
				tests,
			),
			Gold: []string{tests, fmt.Sprintf("%d", budget)},
		}, nil
	})
}

// mercuryLegacySample converts a legacy-format Mercury record:
//
//	{"task_id": "...",
//	 "prompt": "Python function spec",
//	 "entry_point": "fn",
//	 "test": "def check(c): ... check({entry_point})",
//	 "budget_ms": 500}
func mercuryLegacySample(i int, taskID, prompt, entryPoint, test string, budget int) Sample {
	testBody := strings.ReplaceAll(test, "{entry_point}", entryPoint)
	id := taskID
	if id == "" {
		id = fmt.Sprintf("mercury-%d", i)
	}
	return Sample{
		ID: id,
		Prompt: buildCodePrompt(
			fmt.Sprintf("Complete the Python function. Aim for fast, efficient code — the hidden tests time out at %d ms. Respond with ONLY the function definition.", budget),
			prompt,
			testBody,
		),
		Gold: []string{testBody, fmt.Sprintf("%d", budget)},
	}
}

func (mercuryDS) Validator() validator.Validator {
	return validator.Code{Timeout: 700 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (mercuryDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) < 1 {
		return map[string]float64{"pass": 0}
	}
	budgetMs := 500
	if len(s.Gold) >= 2 {
		fmt.Sscanf(s.Gold[1], "%d", &budgetMs)
	}
	out, dur := codePassScore(pred, s.Gold[0], time.Duration(budgetMs)*time.Millisecond)
	// Mercury's percentile-runtime metric needs a population of solutions to
	// percentile-rank against — out of scope for the single-prediction harness.
	// We report normalised runtime: 1.0 = used the whole budget, 0 = instant.
	out["runtime_ratio"] = float64(dur.Milliseconds()) / float64(budgetMs)
	return out
}
