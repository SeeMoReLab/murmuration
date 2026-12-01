package bench

import (
	"fmt"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// effiBenchDS is EffiBench — LeetCode-style problems graded primarily on
// execution time. The schema is similar to EvalPerf's but framed around a
// problem description rather than a function signature.
//
// JSONL format:
//
//	{"id": "leetcode-1",
//	 "title":       "Two Sum",
//	 "description": "Given an array...",
//	 "signature":   "def two_sum(nums, target):",
//	 "test":        "assert two_sum([2,7,11,15], 9) == [0, 1]\n...",
//	 "budget_ms":   400}
//
// Load also reads the merged upstream file,
// datasets/benchmark_datasets/efficiency/effibench.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type effiBenchDS struct{}

func init() { Register(effiBenchDS{}) }

func (effiBenchDS) Name() string { return "effibench" }

// Load reads EffiBench JSONL in either schema. Legacy records carry
// description/signature/test; upstream (merged) records carry task_name,
// markdown_description, canonical_solution and test_case — asserts against a
// `solution` object, so the test block instantiates Solution() first.
//
// Upstream records are skipped when their tests can't run against a bare
// candidate: an empty test_case, one whose expected values are object reprs
// ("<__main__.ListNode object at 0x…>", unrestorable), one that needs the
// ListNode/TreeNode helper classes, one with non-assert setup lines, or one
// whose asserts never call the solution. The starter signature is the
// canonical solution's class header and first def. The tests start with
// leetCodePrelude.
func (effiBenchDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		// legacy
		ID          string `json:"id"`
		Title       string `json:"title"`
		Description string `json:"description"`
		Signature   string `json:"signature"`
		Test        string `json:"test"`
		BudgetMs    int    `json:"budget_ms"`
		// upstream
		ProblemIdx          *int   `json:"problem_idx"`
		TaskName            string `json:"task_name"`
		MarkdownDescription string `json:"markdown_description"`
		CanonicalSolution   string `json:"canonical_solution"`
		TestCase            string `json:"test_case"`
	}
	return loadJSONL("effibench", path, limit, func(i int, rec record) (Sample, error) {
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 400
		}
		if rec.ProblemIdx == nil && rec.TaskName == "" {
			return effiBenchLegacySample(i, rec.ID, rec.Title, rec.Description, rec.Signature, rec.Test, budget)
		}

		if rec.TestCase == "" || strings.Contains(rec.TestCase, "<__main__.") ||
			strings.Contains(rec.CanonicalSolution, "ListNode") || strings.Contains(rec.CanonicalSolution, "TreeNode") {
			return Sample{}, errSkipSample
		}
		var asserts []string
		for _, line := range strings.Split(rec.TestCase, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			// Some in-place problems lost their call upstream ("assert nums == […]").
			if !strings.HasPrefix(line, "assert ") || !strings.Contains(line, "solution.") {
				return Sample{}, errSkipSample
			}
			asserts = append(asserts, line+"\n")
		}
		asserts = fitTests(asserts, maxTestBlockBytes)
		starter := solutionStarter(rec.CanonicalSolution)
		if len(asserts) == 0 || starter == "" {
			return Sample{}, errSkipSample
		}
		tests := leetCodePrelude + "solution = Solution()\n" + strings.Join(asserts, "")

		desc := strings.TrimSpace(rec.MarkdownDescription)
		if desc == "" {
			desc = strings.TrimSpace(rec.Description)
		}
		id := fmt.Sprintf("effibench-%d", i)
		if rec.ProblemIdx != nil {
			id = fmt.Sprintf("effibench-%d", *rec.ProblemIdx)
		}
		visible := fmt.Sprintf("Problem (%s):\n%s\n\nStarter code:\n%s\n", strings.TrimSpace(rec.TaskName), desc, starter)
		return Sample{
			ID: id,
			Prompt: buildCodePrompt(
				fmt.Sprintf("Solve the following LeetCode problem in Python. Your solution must pass all hidden tests in under %d milliseconds — pick an efficient algorithm. Respond with ONLY the complete `class Solution` and any imports it needs (e.g. `from typing import List`).", budget),
				visible,
				tests,
			),
			Gold: []string{tests, fmt.Sprintf("%d", budget)},
		}, nil
	})
}

// effiBenchLegacySample converts a legacy-format EffiBench record:
//
//	{"id": "leetcode-1",
//	 "title":       "Two Sum",
//	 "description": "Given an array...",
//	 "signature":   "def two_sum(nums, target):",
//	 "test":        "assert two_sum([2,7,11,15], 9) == [0, 1]\n...",
//	 "budget_ms":   400}
func effiBenchLegacySample(i int, id, title, description, signature, test string, budget int) (Sample, error) {
	if description == "" || test == "" {
		return Sample{}, fmt.Errorf("missing description/test")
	}
	if id == "" {
		id = fmt.Sprintf("effibench-%d", i)
	}
	visible := fmt.Sprintf("Problem (%s): %s\n\n", strings.TrimSpace(title), strings.TrimSpace(description))
	if signature != "" {
		visible += "Function signature:\n" + strings.TrimSpace(signature) + "\n"
	}
	return Sample{
		ID: id,
		Prompt: buildCodePrompt(
			fmt.Sprintf("Solve the following LeetCode-style problem in Python. Your solution must pass all hidden tests in under %d milliseconds — pick an efficient algorithm. Respond with ONLY the function definition.", budget),
			visible,
			test,
		),
		Gold: []string{test, fmt.Sprintf("%d", budget)},
	}, nil
}

// solutionStarter cuts a LeetCode starter out of a full solution: from
// "class Solution" through the first method's def line, so the model sees the
// exact method name and signature the tests call. "" if there is none.
func solutionStarter(solution string) string {
	start := strings.Index(solution, "class Solution")
	if start < 0 {
		return ""
	}
	rest := solution[start:]
	def := strings.Index(rest, "def ")
	if def < 0 {
		return ""
	}
	end := strings.Index(rest[def:], "\n")
	if end < 0 {
		return rest
	}
	return rest[:def+end]
}

func (effiBenchDS) Validator() validator.Validator {
	return validator.Code{Timeout: 600 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (effiBenchDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) < 1 {
		return map[string]float64{"pass": 0}
	}
	budgetMs := 400
	if len(s.Gold) >= 2 {
		fmt.Sscanf(s.Gold[1], "%d", &budgetMs)
	}
	out, dur := codePassScore(pred, s.Gold[0], time.Duration(budgetMs)*time.Millisecond)
	out["runtime_ms"] = float64(dur.Milliseconds())
	return out
}
