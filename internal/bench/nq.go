package bench

import (
	"fmt"

	"murmuration/internal/validator"
)

// nqDS is the Natural Questions (open / closed-book) dataset. Format is the
// widely-used NQ-open JSONL: one object per line with "question" and "answer"
// (a list of accepted short answers).
//
//	{"question": "...", "answer": ["...", "..."]}
type nqDS struct{}

func init() { Register(nqDS{}) }

func (nqDS) Name() string { return "nq" }

func (nqDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Question string   `json:"question"`
		Answer   []string `json:"answer"`
	}
	return loadJSONL("nq", path, limit, func(i int, rec record) (Sample, error) {
		return Sample{
			ID:     fmt.Sprintf("nq-%d", i),
			Prompt: buildClosedBookPrompt(rec.Question),
			Gold:   rec.Answer,
		}, nil
	})
}

func (nqDS) Validator() validator.Validator                 { return validator.Scored{} }
func (nqDS) Score(pred string, s Sample) map[string]float64 { return emF1(pred, s.Gold) }
