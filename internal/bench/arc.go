package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/choice"
	"murmuration/internal/validator"
)

// arcDS is the AI2 ARC-Challenge grade-school science benchmark. The official
// JSONL schema is:
//
//	{"id": "...",
//	 "question": {"stem": "...",
//	              "choices": [{"text": "...", "label": "A"}, ...]},
//	 "answerKey": "A"}
//
// Some ARC variants label choices "1".."4" instead of "A".."D"; we accept both
// and renormalise the answerKey to a letter.
type arcDS struct{}

func init() { Register(arcDS{}) }

func (arcDS) Name() string { return "arc" }

func (arcDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID       string `json:"id"`
		Question struct {
			Stem    string `json:"stem"`
			Choices []struct {
				Text  string `json:"text"`
				Label string `json:"label"`
			} `json:"choices"`
		} `json:"question"`
		AnswerKey string `json:"answerKey"`
	}
	return loadJSONL("arc", path, limit, func(i int, rec record) (Sample, error) {

		texts := make([]string, len(rec.Question.Choices))
		goldIdx := -1
		for j, c := range rec.Question.Choices {
			texts[j] = c.Text
			if strings.EqualFold(strings.TrimSpace(c.Label), strings.TrimSpace(rec.AnswerKey)) {
				goldIdx = j
			}
		}
		if goldIdx < 0 {
			return Sample{}, fmt.Errorf("answerKey %q not in choices", rec.AnswerKey)
		}

		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("arc-%d", i)
		}
		return Sample{
			ID:     id,
			Prompt: buildMCPrompt("Answer the following science question.", rec.Question.Stem, texts),
			Gold:   []string{choice.Letter(goldIdx)},
		}, nil
	})
}

func (arcDS) Validator() validator.Validator                 { return validator.Choice{} }
func (arcDS) Score(pred string, s Sample) map[string]float64 { return mcScore(pred, s, 8) }
