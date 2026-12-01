package bench

import (
	"encoding/json"
	"fmt"
	"os"

	"murmuration/internal/validator"
)

// triviaqaDS is the TriviaQA closed-book dataset. The prompt is the bare
// question; gold is the canonical value plus all aliases (trivia answers have
// many acceptable surface forms, so EM/F1 take the max over the alias set).
// In-protocol signal: agreement clustering (validator.Scored).
//
// File format is the official TriviaQA JSON:
//
//	{"Data": [{"QuestionId": ..., "Question": ...,
//	           "Answer": {"Value": ..., "Aliases": [...]}}]}
//
// Load also reads the merged upstream file,
// datasets/unused_datasets/deterministic/triviaqa.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type triviaqaDS struct{}

func init() { Register(triviaqaDS{}) }

func (triviaqaDS) Name() string { return "triviaqa" }

// Load reads either the official TriviaQA JSON ({"Data": [...], ...}) or the
// merged JSONL (question_id, question, answer{value, aliases} per line). The
// merged file holds ~70k questions twice (two upstream configs share them),
// so a repeated question_id is skipped and only the first copy is kept.
func (triviaqaDS) Load(path string, limit int) ([]Sample, error) {
	_, key, err := firstJSONKey(path)
	if err != nil {
		return nil, fmt.Errorf("triviaqa: %w", err)
	}
	switch key {
	case "Data", "Domain", "Split", "Version", "VerifiedEval":
		return loadTriviaQAJSON(path, limit)
	}

	type record struct {
		QuestionID string `json:"question_id"`
		Question   string `json:"question"`
		Answer     struct {
			Value   string   `json:"value"`
			Aliases []string `json:"aliases"`
		} `json:"answer"`
	}
	seen := map[string]bool{}
	return loadJSONL("triviaqa", path, limit, func(i int, rec record) (Sample, error) {
		gold := uniqueStrings(append([]string{rec.Answer.Value}, rec.Answer.Aliases...))
		if rec.Question == "" || len(gold) == 0 {
			return Sample{}, fmt.Errorf("missing question/answer")
		}
		id := rec.QuestionID
		if id == "" {
			id = fmt.Sprintf("triviaqa-%d", i)
		}
		if seen[id] {
			return Sample{}, errSkipSample
		}
		seen[id] = true
		return Sample{
			ID:     id,
			Prompt: buildClosedBookPrompt(rec.Question),
			Gold:   gold,
		}, nil
	})
}

// loadTriviaQAJSON reads the official TriviaQA JSON:
//
//	{"Data": [{"QuestionId": ..., "Question": ...,
//	           "Answer": {"Value": ..., "Aliases": [...]}}]}
func loadTriviaQAJSON(path string, limit int) ([]Sample, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read triviaqa: %w", err)
	}
	var doc struct {
		Data []struct {
			QuestionId string `json:"QuestionId"`
			Question   string `json:"Question"`
			Answer     struct {
				Value   string   `json:"Value"`
				Aliases []string `json:"Aliases"`
			} `json:"Answer"`
		} `json:"Data"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse triviaqa: %w", err)
	}
	var out []Sample
	for i, d := range doc.Data {
		gold := append([]string{d.Answer.Value}, d.Answer.Aliases...)
		id := d.QuestionId
		if id == "" {
			id = fmt.Sprintf("triviaqa-%d", i)
		}
		out = append(out, Sample{
			ID:     id,
			Prompt: buildClosedBookPrompt(d.Question),
			Gold:   gold,
		})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (triviaqaDS) Validator() validator.Validator                 { return validator.Scored{} }
func (triviaqaDS) Score(pred string, s Sample) map[string]float64 { return emF1(pred, s.Gold) }
