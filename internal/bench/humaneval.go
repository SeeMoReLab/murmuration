package bench

import (
	"context"
	"fmt"
	"strings"
	"time"

	"murmuration/internal/sandbox"
	"murmuration/internal/validator"
)

// humanEvalDS is the OpenAI HumanEval code-completion benchmark (Regime B —
// the in-protocol signal is pass/fail of hidden unit tests, executed by every
// node in its sandbox).
//
// JSONL format:
//
//	{"task_id": "HumanEval/0",
//	 "prompt": "def has_close_elements(...):\n    \"\"\"docstring with examples\"\"\"\n",
//	 "entry_point": "has_close_elements",
//	 "test": "def check(candidate):\n    assert candidate(...)\n\ncheck({entry_point})"
//	}
//
// The dataset assembles the wire prompt with the visible coding spec plus a
// test block delimited by validator.CodeTestMarkers; the Code validator
// re-extracts the block, splices each candidate in, and runs the sandbox.
type humanEvalDS struct{}

func init() { Register(humanEvalDS{}) }

func (humanEvalDS) Name() string { return "humaneval" }

func (humanEvalDS) Load(path string, limit int) ([]Sample, error) {
	begin, end := validator.CodeTestMarkers()

	type record struct {
		TaskID     string `json:"task_id"`
		Prompt     string `json:"prompt"`
		EntryPoint string `json:"entry_point"`
		Test       string `json:"test"`
	}
	return loadJSONL("humaneval", path, limit, func(i int, rec record) (Sample, error) {
		if rec.EntryPoint == "" || rec.Test == "" || rec.Prompt == "" {
			return Sample{}, fmt.Errorf("missing prompt/test/entry_point")
		}

		testBody := strings.ReplaceAll(rec.Test, "{entry_point}", rec.EntryPoint)

		var b strings.Builder
		b.WriteString("Complete the following Python function. ")
		b.WriteString("Respond with ONLY the full function definition — no explanation, ")
		b.WriteString("no surrounding markdown, and do not echo the tests.\n\n")
		b.WriteString(rec.Prompt)
		b.WriteString("\n")
		b.WriteString(begin)
		b.WriteString("\n")
		b.WriteString(strings.TrimSpace(testBody))
		b.WriteString("\n")
		b.WriteString(end)
		b.WriteString("\n")

		id := rec.TaskID
		if id == "" {
			id = fmt.Sprintf("humaneval-%d", i)
		}
		return Sample{
			ID:     id,
			Prompt: b.String(),
			Gold:   []string{testBody},
		}, nil
	})
}

func (humanEvalDS) Validator() validator.Validator { return validator.Code{} }

// Score re-runs the test block against the agreed prediction (offline grading).
// Returns pass=1 if exit code 0, else 0.
func (humanEvalDS) Score(pred string, s Sample) map[string]float64 {
	if len(s.Gold) == 0 {
		return map[string]float64{"pass": 0}
	}
	tests := s.Gold[0]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := sandbox.RunPython(ctx, sandbox.Config{
		Code:       pred + "\n\n" + tests + "\n",
		Timeout:    3 * time.Second,
		CPUSeconds: 3,
		MemoryMB:   256,
	})
	if res.Passed {
		return map[string]float64{"pass": 1}
	}
	return map[string]float64{"pass": 0}
}
