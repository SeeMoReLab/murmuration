package bench

import (
	"fmt"

	"murmuration/internal/squad"
	"murmuration/internal/validator"
)

// squadDS adapts the existing internal/squad helpers to the Dataset interface.
// In-protocol signal: span-in-passage + agreement (validator.SQuAD). Offline
// metric: SQuAD EM / token-F1.
//
// Load reads both the official SQuAD JSON and the merged upstream JSONL,
// datasets/benchmark_datasets/deterministic/squad.jsonl.
type squadDS struct{}

func init() { Register(squadDS{}) }

func (squadDS) Name() string { return "squad" }

// Load reads either the official SQuAD JSON ({"version", "data": [...]}) or
// the merged JSONL (one question per line: id, context, question,
// answers.text).
func (squadDS) Load(path string, limit int) ([]Sample, error) {
	_, key, err := firstJSONKey(path)
	if err != nil {
		return nil, fmt.Errorf("squad: %w", err)
	}
	if key == "data" || key == "version" {
		raw, err := squad.LoadJSON(path)
		if err != nil {
			return nil, err
		}
		if limit > 0 && limit < len(raw) {
			raw = raw[:limit]
		}
		out := make([]Sample, len(raw))
		for i, s := range raw {
			out[i] = Sample{
				ID:     s.ID,
				Prompt: squad.BuildPrompt(s.Passage, s.Question),
				Gold:   s.GoldAnswers,
			}
		}
		return out, nil
	}

	type record struct {
		ID       string `json:"id"`
		Context  string `json:"context"`
		Question string `json:"question"`
		Answers  struct {
			Text []string `json:"text"`
		} `json:"answers"`
	}
	return loadJSONL("squad", path, limit, func(i int, rec record) (Sample, error) {
		if rec.Context == "" || rec.Question == "" {
			return Sample{}, fmt.Errorf("missing context/question")
		}
		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("squad-%d", i)
		}
		return Sample{
			ID:     id,
			Prompt: squad.BuildPrompt(rec.Context, rec.Question),
			Gold:   uniqueStrings(rec.Answers.Text),
		}, nil
	})
}

func (squadDS) Validator() validator.Validator { return validator.SQuAD{} }

func (squadDS) Score(pred string, s Sample) map[string]float64 {
	return map[string]float64{
		"em": squad.EM(pred, s.Gold),
		"f1": squad.F1(pred, s.Gold),
	}
}
