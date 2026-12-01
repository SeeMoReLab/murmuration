package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// synthSimpliEvalDS is the SynthSimpliEval text-simplification benchmark
// (Regime C — reference-free LLM-as-jury judging).
//
// JSONL format:
//
//	{"id": "...", "complex": "the original sentence/paragraph"}
type synthSimpliEvalDS struct{}

func init() { Register(synthSimpliEvalDS{}) }

func (synthSimpliEvalDS) Name() string { return "synthsimplieval" }

func (synthSimpliEvalDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID      string `json:"id"`
		Complex string `json:"complex"`
	}
	return loadJSONL("synthsimplieval", path, limit, func(i int, rec record) (Sample, error) {
		if strings.TrimSpace(rec.Complex) == "" {
			return Sample{}, fmt.Errorf("empty complex text")
		}
		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("synthsimplieval-%d", i)
		}
		prompt := "Rewrite the following text in simpler, easier-to-read language while keeping the meaning unchanged. " +
			"Use shorter sentences and common vocabulary.\n\nOriginal:\n" +
			strings.TrimSpace(rec.Complex) + "\n\nSimplified:"
		return Sample{ID: id, Prompt: prompt}, nil
	})
}

func (synthSimpliEvalDS) Validator() validator.Validator { return validator.Scored{} }

func (synthSimpliEvalDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "simplicity (shorter sentences, common words), preservation of the original meaning, and fluency")
}

func (synthSimpliEvalDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{"len_chars": float64(len(pred))}
}
