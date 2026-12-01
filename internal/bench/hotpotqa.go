package bench

import (
	"encoding/json"
	"fmt"
	"os"

	"murmuration/internal/validator"
)

// hotpotqaDS is the HotpotQA dataset run in closed-book mode: the provided
// context / supporting_facts are dropped and only the bare question is asked,
// so the multi-hop fact must come from the model's parametric knowledge.
// Format is the official HotpotQA JSON array:
//
//	[{"_id": ..., "question": ..., "answer": ..., "context": [...], ...}]
//
// Load also reads the merged upstream file,
// datasets/unused_datasets/deterministic/hotpotqa.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type hotpotqaDS struct{}

func init() { Register(hotpotqaDS{}) }

func (hotpotqaDS) Name() string { return "hotpotqa" }

// Load reads either the official HotpotQA JSON array or the merged JSONL (id,
// question, answer per line). The merged file holds every question twice —
// once per subset (distractor, fullwiki), identical once the context is
// dropped — so a repeated id is skipped and only the first copy is kept.
func (hotpotqaDS) Load(path string, limit int) ([]Sample, error) {
	delim, _, err := firstJSONKey(path)
	if err != nil {
		return nil, fmt.Errorf("hotpotqa: %w", err)
	}
	if delim == '[' {
		return loadHotpotQAArray(path, limit)
	}

	type record struct {
		ID       string `json:"id"`
		Question string `json:"question"`
		Answer   string `json:"answer"`
	}
	seen := map[string]bool{}
	return loadJSONL("hotpotqa", path, limit, func(i int, rec record) (Sample, error) {
		if rec.Question == "" || rec.Answer == "" {
			return Sample{}, fmt.Errorf("missing question/answer")
		}
		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("hotpotqa-%d", i)
		}
		if seen[id] {
			return Sample{}, errSkipSample
		}
		seen[id] = true
		return Sample{
			ID:     id,
			Prompt: buildClosedBookPrompt(rec.Question),
			Gold:   []string{rec.Answer},
		}, nil
	})
}

// loadHotpotQAArray reads the official HotpotQA JSON array:
//
//	[{"_id": ..., "question": ..., "answer": ..., "context": [...], ...}]
func loadHotpotQAArray(path string, limit int) ([]Sample, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read hotpotqa: %w", err)
	}
	var docs []struct {
		ID       string `json:"_id"`
		Question string `json:"question"`
		Answer   string `json:"answer"`
	}
	if err := json.Unmarshal(data, &docs); err != nil {
		return nil, fmt.Errorf("parse hotpotqa: %w", err)
	}
	var out []Sample
	for i, d := range docs {
		id := d.ID
		if id == "" {
			id = fmt.Sprintf("hotpotqa-%d", i)
		}
		out = append(out, Sample{
			ID:     id,
			Prompt: buildClosedBookPrompt(d.Question),
			Gold:   []string{d.Answer},
		})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (hotpotqaDS) Validator() validator.Validator                 { return validator.Scored{} }
func (hotpotqaDS) Score(pred string, s Sample) map[string]float64 { return emF1(pred, s.Gold) }
