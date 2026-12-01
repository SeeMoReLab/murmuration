package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// alpacaEvalDS is the AlpacaEval single-turn instruction-following benchmark
// (Regime C — reference-free, ranked by an LLM-as-jury inside ranking
// consensus, validators re-aggregate Borda offline-equivalent).
//
// JSONL format (HuggingFace tatsu-lab/alpaca_eval):
//
//	{"instruction": "...", "output": "...", "generator": "..."}
//
// We only consume "instruction"; the reference output is irrelevant here
// (the original benchmark uses it as a baseline for pairwise judging — out of
// scope for our in-consensus setup).
type alpacaEvalDS struct{}

func init() { Register(alpacaEvalDS{}) }

func (alpacaEvalDS) Name() string { return "alpacaeval" }

func (alpacaEvalDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Instruction string `json:"instruction"`
		Dataset     string `json:"dataset"`
	}
	return loadJSONL("alpacaeval", path, limit, func(i int, rec record) (Sample, error) {
		if strings.TrimSpace(rec.Instruction) == "" {
			return Sample{}, fmt.Errorf("empty instruction")
		}
		id := fmt.Sprintf("alpacaeval-%d", i)
		if rec.Dataset != "" {
			id = fmt.Sprintf("alpacaeval-%s-%d", rec.Dataset, i)
		}
		return Sample{
			ID:     id,
			Prompt: rec.Instruction,
			Gold:   nil,
		}, nil
	})
}

func (alpacaEvalDS) Validator() validator.Validator { return validator.Scored{} }

func (alpacaEvalDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "how well the response follows the user's instruction, factual accuracy, and clarity")
}

func (alpacaEvalDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{
		"len_chars": float64(len(pred)),
	}
}
