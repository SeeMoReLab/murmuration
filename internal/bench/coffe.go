package bench

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"murmuration/internal/validator"
)

// coffeDS is COFFE — efficient@k by CPU instruction count rather than wall
// time. True instruction counting (via perf_event or sys.setprofile counts)
// is not portable, so we proxy with a deterministic byte-length signal in
// offline Score; the in-protocol BFT signal is the same pass/fail under
// tight budget.
//
// JSONL format identical to Mercury (prompt + entry_point + test + budget_ms).
//
// Load also reads the merged upstream file, datasets/benchmark_datasets/efficiency/coffe.jsonl;
// the format above is the legacy one, which the internal/bench/testdata fixtures use.
type coffeDS struct{}

func init() { Register(coffeDS{}) }

func (coffeDS) Name() string { return "coffe" }

// Load reads COFFE JSONL in either schema. Legacy records carry a ready test.
// Upstream (merged) records come from four sources, told apart by "dataset":
//
//   - openai_humaneval (function level): the HumanEval check(candidate),
//     called on entry_point;
//   - mbpp (function level): its test_list asserts;
//   - codeparrot/apps, deepmind/code_contests (file level, io=true):
//     stdin/stdout problems, asked for as solve(str) -> str and tested on
//     correctness_testcases (stdioTestBlock).
//
// COFFE's stressful_testcases are not run in-protocol. They are built to make
// even its best solutions slow (several exceed the 700ms validator timeout),
// and validator.Code is consistent across nodes only while no candidate
// finishes near its timeout (see its type doc) — a stress test there would
// make honest nodes rank differently.
func (coffeDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		// legacy
		BudgetMs int `json:"budget_ms"`
		// both
		TaskID     json.RawMessage `json:"task_id"`
		Prompt     string          `json:"prompt"`
		EntryPoint string          `json:"entry_point"`
		Test       string          `json:"test"`
		// upstream
		Dataset     string   `json:"dataset"`
		FinalPrompt string   `json:"final_prompt"`
		TestList    []string `json:"test_list"`
		TestImports []string `json:"test_imports"`
		IO          bool     `json:"io"`
		Correctness []struct {
			Input  json.RawMessage `json:"input"`
			Output json.RawMessage `json:"output"`
		} `json:"correctness_testcases"`
	}
	return loadJSONL("coffe", path, limit, func(i int, rec record) (Sample, error) {
		budget := rec.BudgetMs
		if budget <= 0 {
			budget = 500
		}
		taskID := jsonScalar(rec.TaskID)
		if rec.Dataset == "" {
			return coffeLegacySample(i, taskID, rec.Prompt, rec.EntryPoint, rec.Test, budget), nil
		}

		var tests, visible, instr string
		switch {
		case rec.IO:
			var pairs [][2]string
			for _, c := range rec.Correctness {
				in, out := stringOrList(c.Input), stringOrList(c.Output)
				if len(in) == 1 && len(out) == 1 {
					pairs = append(pairs, [2]string{in[0], out[0]})
				}
			}
			block, ok := stdioTestBlock(pairs)
			if !ok {
				return Sample{}, errSkipSample
			}
			tests = block
			visible = coffeTaskText(rec.FinalPrompt)
			instr = fmt.Sprintf("Solve the following programming problem in Python, minimising the number of operations executed; hidden tests time out at %d ms. %s Respond with ONLY the code.", budget, stdioInstruction)
		case rec.EntryPoint == "":
			return Sample{}, errSkipSample
		case rec.Dataset == "openai_humaneval" && rec.Test != "":
			tests = strings.TrimSpace(rec.Test) + "\n\ncheck(" + rec.EntryPoint + ")\n"
			visible = rec.Prompt
			instr = fmt.Sprintf("Complete the following Python function, minimising the number of operations executed; hidden tests time out at %d ms. Respond with ONLY the function definition (and any imports it needs).", budget)
		case len(rec.TestList) > 0:
			lines := make([]string, len(rec.TestList))
			for j, t := range rec.TestList {
				lines[j] = strings.TrimSpace(t) + "\n"
			}
			tests = strings.Join(rec.TestImports, "\n") + "\n" + strings.Join(fitTests(lines, maxTestBlockBytes), "")
			visible = coffeTaskText(rec.FinalPrompt)
			instr = fmt.Sprintf("Write a Python solution that minimises the number of operations executed; hidden tests time out at %d ms. Respond with ONLY the function definition (and any imports it needs).", budget)
		default:
			return Sample{}, errSkipSample
		}
		if len(tests) > 2*maxTestBlockBytes {
			return Sample{}, errSkipSample
		}

		id := "coffe-" + taskID
		if taskID == "" {
			id = fmt.Sprintf("coffe-%d", i)
		} else if rec.Dataset == "mbpp" {
			id = "coffe-mbpp-" + taskID
		}
		return Sample{
			ID:     id,
			Prompt: buildCodePrompt(instr, visible, tests),
			Gold:   []string{tests, fmt.Sprintf("%d", budget)},
		}, nil
	})
}

// coffeLegacySample converts a legacy-format COFFE record (Mercury's shape):
//
//	{"task_id": "...", "prompt": "...", "entry_point": "fn",
//	 "test": "def check(c): ... check({entry_point})", "budget_ms": 500}
func coffeLegacySample(i int, taskID, prompt, entryPoint, test string, budget int) Sample {
	testBody := strings.ReplaceAll(test, "{entry_point}", entryPoint)
	id := taskID
	if id == "" {
		id = fmt.Sprintf("coffe-%d", i)
	}
	return Sample{
		ID: id,
		Prompt: buildCodePrompt(
			fmt.Sprintf("Write a Python solution that minimises the number of operations executed. Hidden tests time out at %d ms. Respond with ONLY the function definition.", budget),
			prompt,
			testBody,
		),
		Gold: []string{testBody, fmt.Sprintf("%d", budget)},
	}
}

// coffeTaskText strips COFFE's chat framing from final_prompt ("You are an
// expert Python programmer, and here is your task:" … "```python"), leaving
// the problem statement.
func coffeTaskText(finalPrompt string) string {
	t := strings.TrimSpace(finalPrompt)
	t = strings.TrimPrefix(t, "You are an expert Python programmer, and here is your task:")
	t = strings.TrimSuffix(strings.TrimSpace(t), "```python")
	return strings.TrimSpace(t) + "\n"
}

func (coffeDS) Validator() validator.Validator {
	return validator.Code{Timeout: 700 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (coffeDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) < 1 {
		return map[string]float64{"pass": 0}
	}
	budgetMs := 500
	if len(s.Gold) >= 2 {
		fmt.Sscanf(s.Gold[1], "%d", &budgetMs)
	}
	out, _ := codePassScore(pred, s.Gold[0], time.Duration(budgetMs)*time.Millisecond)
	// Deterministic proxy for instruction count: byte length of the prediction.
	// Real COFFE wires up perf_event_open or sys.setprofile counters — both
	// non-portable and (worse) non-deterministic across nodes, so they belong
	// in offline analysis only.
	out["len_chars"] = float64(len(pred))
	return out
}
