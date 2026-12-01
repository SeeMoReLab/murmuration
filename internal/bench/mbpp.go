package bench

import (
	"context"
	"fmt"
	"strings"
	"time"

	"murmuration/internal/sandbox"
	"murmuration/internal/validator"
)

// mbppDS is the MBPP (Mostly Basic Python Problems) benchmark — natural-language
// problem statement + a list of assertion tests. Same Regime-B in-protocol
// signal as HumanEval (pass/fail), different input shape.
//
// JSONL format:
//
//	{"task_id": 11,
//	 "text":      "Write a function to ...",
//	 "test_list": ["assert similar_elements((3,4),(4,5)) == (4,)", ...],
//	 "code":      "def similar_elements(a, b): ..."}
//
// We use the assertion list verbatim as the hidden test block; "code" is the
// reference solution and is unused in-protocol.
type mbppDS struct{}

func init() { Register(mbppDS{}) }

func (mbppDS) Name() string { return "mbpp" }

func (mbppDS) Load(path string, limit int) ([]Sample, error) {
	begin, end := validator.CodeTestMarkers()

	type record struct {
		TaskID   int      `json:"task_id"`
		Text     string   `json:"text"`
		TestList []string `json:"test_list"`
		Code     string   `json:"code"`
	}
	return loadJSONL("mbpp", path, limit, func(i int, rec record) (Sample, error) {
		if rec.Text == "" || len(rec.TestList) == 0 {
			return Sample{}, fmt.Errorf("missing text/test_list")
		}

		testBody := strings.Join(rec.TestList, "\n")

		var b strings.Builder
		b.WriteString("Solve the following problem in Python. ")
		b.WriteString("Respond with ONLY the function definition(s) needed — no explanation, ")
		b.WriteString("no surrounding markdown, and do not echo the tests.\n\n")
		b.WriteString("Problem: ")
		b.WriteString(strings.TrimSpace(rec.Text))
		b.WriteString("\n\nExample usage (a few cases your function must satisfy):\n")
		for _, t := range rec.TestList {
			fmt.Fprintf(&b, "    %s\n", strings.TrimSpace(t))
		}
		b.WriteString("\n")
		b.WriteString(begin)
		b.WriteString("\n")
		b.WriteString(testBody)
		b.WriteString("\n")
		b.WriteString(end)
		b.WriteString("\n")

		id := fmt.Sprintf("mbpp-%d", rec.TaskID)
		if rec.TaskID == 0 {
			id = fmt.Sprintf("mbpp-%d", i)
		}
		return Sample{
			ID:     id,
			Prompt: b.String(),
			Gold:   []string{testBody},
		}, nil
	})
}

func (mbppDS) Validator() validator.Validator { return validator.Code{} }

func (mbppDS) Score(pred string, s Sample) map[string]float64 {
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
