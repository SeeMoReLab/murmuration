package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/validator"
)

// boolqDS is the BoolQ yes/no reading-comprehension benchmark. We render it as
// a 2-way A=Yes / B=No multiple-choice question so validator.Choice (deterministic
// majority over letters) can be reused without a new boolean extractor.
//
// JSONL format (HuggingFace google/boolq):
//
//	{"question": "...", "passage": "...", "answer": true|false}
type boolqDS struct{}

func init() { Register(boolqDS{}) }

func (boolqDS) Name() string { return "boolq" }

func (boolqDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Question string `json:"question"`
		Passage  string `json:"passage"`
		Answer   bool   `json:"answer"`
	}
	return loadJSONL("boolq", path, limit, func(i int, rec record) (Sample, error) {

		intro := "Read the passage and answer the yes/no question."
		question := fmt.Sprintf("Passage: %s\nQuestion: %s",
			strings.TrimSpace(rec.Passage), strings.TrimSpace(rec.Question))
		gold := "B"
		if rec.Answer {
			gold = "A"
		}
		return Sample{
			ID:     fmt.Sprintf("boolq-%d", i),
			Prompt: buildMCPrompt(intro, question, []string{"Yes", "No"}),
			Gold:   []string{gold},
		}, nil
	})
}

func (boolqDS) Validator() validator.Validator                 { return validator.Choice{} }
func (boolqDS) Score(pred string, s Sample) map[string]float64 { return mcScore(pred, s, 2) }
