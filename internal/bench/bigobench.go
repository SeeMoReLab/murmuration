package bench

import (
	"fmt"
	"html"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// bigoBenchDS is BigOBench — code generation with a target complexity class.
// The prompt explicitly names the required complexity ("solve in O(n log n)");
// the hidden tests use input sizes that drop unoptimised solutions on the
// floor. Same Code-validator pass/fail signal under a tight time budget.
//
// JSONL format:
//
//	{"task_id":           "...",
//	 "prompt":            "Python function spec",
//	 "entry_point":       "fn",
//	 "complexity_target": "O(n log n)",
//	 "test":              "def check(c): assert ... ; check({entry_point})",
//	 "budget_ms":         800}
//
// Load also reads the merged upstream file,
// datasets/benchmark_datasets/efficiency/bigobench.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type bigoBenchDS struct{}

func init() { Register(bigoBenchDS{}) }

func (bigoBenchDS) Name() string { return "bigobench" }

// Load reads BigO(Bench) JSONL in either schema. Legacy records carry a
// function spec and a ready test. Upstream (merged) records are
// competitive-programming problems — description, a stdin/stdout test set
// (public, private, generated), and the complexity one human solution was
// measured at, which becomes the target: time complexity in the "time"
// subset, space in the "space" subset. They are asked for as solve(str) -> str
// (stdioInstruction) and tested on input/output pairs (stdioTestBlock).
//
// Only the official public and private tests are used: some generated_tests
// outputs are wrong upstream (a correct solution fails them), and tests stored
// HTML-escaped ("&gt;") are dropped. The statement is HTML-unescaped. Problems
// that accept any of several answers (acceptsAnyAnswer) are skipped — exact
// matching can't judge them. Several solutions of one problem often share a
// measured complexity, giving identical prompts; only the first is kept.
func (bigoBenchDS) Load(path string, limit int) ([]Sample, error) {
	type ioTest struct {
		Input  string `json:"input"`
		Output string `json:"output"`
	}
	type record struct {
		// legacy
		TaskID           string `json:"task_id"`
		Prompt           string `json:"prompt"`
		EntryPoint       string `json:"entry_point"`
		ComplexityTarget string `json:"complexity_target"`
		Test             string `json:"test"`
		BudgetMs         int    `json:"budget_ms"`
		// upstream
		ProblemName string `json:"problem_name"`
		SolutionID  string `json:"solution_id"`
		Description string `json:"description"`
		Subset      string `json:"_subset"`
		TimeTarget  string `json:"time_complexity_inferred"`
		SpaceTarget string `json:"space_complexity_inferred"`
		Tests       *struct {
			Public  []ioTest `json:"public_tests"`
			Private []ioTest `json:"private_tests"`
		} `json:"tests"`
	}
	seen := map[string]bool{}
	return loadJSONL("bigobench", path, limit, func(i int, rec record) (Sample, error) {
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 800
		}
		if rec.Tests == nil {
			return bigoBenchLegacySample(i, rec.TaskID, rec.Prompt, rec.EntryPoint, rec.ComplexityTarget, rec.Test, budget), nil
		}

		target, kind := rec.TimeTarget, "time"
		if rec.Subset == "space" || target == "" {
			target, kind = rec.SpaceTarget, "space"
		}
		statement := html.UnescapeString(strings.TrimSpace(rec.Description))
		if statement == "" || target == "" || acceptsAnyAnswer(statement) {
			return Sample{}, errSkipSample
		}
		var pairs [][2]string
		for _, set := range [][]ioTest{rec.Tests.Public, rec.Tests.Private} {
			for _, t := range set {
				if !hasHTMLEntity(t.Input) && !hasHTMLEntity(t.Output) {
					pairs = append(pairs, [2]string{t.Input, t.Output})
				}
			}
		}
		tests, ok := stdioTestBlock(pairs)
		if !ok {
			return Sample{}, errSkipSample
		}
		instr := fmt.Sprintf(
			"Solve the following competitive-programming problem in Python. Your solution MUST run in %s %s complexity — slower algorithms will time out on the hidden stress tests (budget: %d ms). %s Respond with ONLY the code.",
			target, kind, budget, stdioInstruction,
		)
		prompt := buildCodePrompt(instr, fmt.Sprintf("Problem (%s):\n%s\n", rec.ProblemName, statement), tests)
		if seen[prompt] {
			return Sample{}, errSkipSample
		}
		seen[prompt] = true
		return Sample{
			ID:     fmt.Sprintf("bigobench-%s-%s", kind, rec.SolutionID),
			Prompt: prompt,
			Gold:   []string{tests, fmt.Sprintf("%d", budget), target},
		}, nil
	})
}

// bigoBenchLegacySample converts a legacy-format BigOBench record:
//
//	{"task_id":           "...",
//	 "prompt":            "Python function spec",
//	 "entry_point":       "fn",
//	 "complexity_target": "O(n log n)",
//	 "test":              "def check(c): assert ... ; check({entry_point})",
//	 "budget_ms":         800}
func bigoBenchLegacySample(i int, taskID, prompt, entryPoint, complexityTarget, test string, budget int) Sample {
	testBody := strings.ReplaceAll(test, "{entry_point}", entryPoint)
	id := taskID
	if id == "" {
		id = fmt.Sprintf("bigobench-%d", i)
	}
	instr := fmt.Sprintf(
		"Complete the Python function. Your solution MUST run in %s time complexity — slower algorithms will time out on the hidden stress tests (budget: %d ms). Respond with ONLY the function definition.",
		complexityTarget, budget,
	)
	return Sample{
		ID:     id,
		Prompt: buildCodePrompt(instr, prompt, testBody),
		Gold:   []string{testBody, fmt.Sprintf("%d", budget), complexityTarget},
	}
}

func (bigoBenchDS) Validator() validator.Validator {
	return validator.Code{Timeout: time.Second, CPUSeconds: 2, MemoryMB: 256}
}

func (bigoBenchDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) < 1 {
		return map[string]float64{"pass": 0}
	}
	budgetMs := 800
	if len(s.Gold) >= 2 {
		fmt.Sscanf(s.Gold[1], "%d", &budgetMs)
	}
	out, dur := codePassScore(pred, s.Gold[0], time.Duration(budgetMs)*time.Millisecond)
	out["runtime_ms"] = float64(dur.Milliseconds())
	return out
}
