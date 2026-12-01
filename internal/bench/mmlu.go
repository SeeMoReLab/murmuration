package bench

import (
	"fmt"

	"murmuration/internal/choice"
	"murmuration/internal/validator"
)

// mmluDS is the MMLU multi-task knowledge benchmark (57 subjects, 4-way MC).
// JSONL records use the HuggingFace cais/mmlu schema:
//
//	{"question": "...", "subject": "...", "choices": [a, b, c, d], "answer": 0..3}
type mmluDS struct{}

func init() { Register(mmluDS{}) }

func (mmluDS) Name() string { return "mmlu" }

func (mmluDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Question string   `json:"question"`
		Subject  string   `json:"subject"`
		Choices  []string `json:"choices"`
		Answer   int      `json:"answer"`
	}
	return loadJSONL("mmlu", path, limit, func(i int, rec record) (Sample, error) {
		if rec.Answer < 0 || rec.Answer >= len(rec.Choices) {
			return Sample{}, fmt.Errorf("answer %d out of range (%d choices)", rec.Answer, len(rec.Choices))
		}
		intro := "Answer the following multiple-choice question."
		if rec.Subject != "" {
			intro = fmt.Sprintf("Answer the following multiple-choice question on %s.", rec.Subject)
		}
		return Sample{
			ID:     fmt.Sprintf("mmlu-%d", i),
			Prompt: buildMCPrompt(intro, rec.Question, rec.Choices),
			Gold:   []string{choice.Letter(rec.Answer)},
		}, nil
	})
}

func (mmluDS) Validator() validator.Validator                 { return validator.Choice{} }
func (mmluDS) Score(pred string, s Sample) map[string]float64 { return mcScore(pred, s, 4) }
