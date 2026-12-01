package bench

import (
	"fmt"

	"murmuration/internal/numeric"
	"murmuration/internal/validator"
)

// gsm8kDS is the GSM8K grade-school math dataset (Regime A). Each node produces
// a reasoning chain; honest nodes diverge on wording but should agree on the
// final number. In-protocol signal: numeric self-consistency (validator.Numeric).
// Offline metric: exact match of the extracted number against the gold.
//
// File format is GSM8K's JSONL: one object per line with "question" and
// "answer", where the answer ends in a "#### <number>" tail.
type gsm8kDS struct{}

func init() { Register(gsm8kDS{}) }

func (gsm8kDS) Name() string { return "gsm8k" }

func (gsm8kDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Question string `json:"question"`
		Answer   string `json:"answer"`
	}
	return loadJSONL("gsm8k", path, limit, func(i int, rec record) (Sample, error) {
		gold, ok := numeric.Final(rec.Answer)
		if !ok {
			return Sample{}, fmt.Errorf("no numeric gold in %q", rec.Answer)
		}
		return Sample{
			ID:     fmt.Sprintf("gsm8k-%d", i),
			Prompt: buildGSM8KPrompt(rec.Question),
			Gold:   []string{gold},
		}, nil
	})
}

func buildGSM8KPrompt(question string) string {
	return "Solve the math problem step by step. " +
		"After your reasoning, write the final answer as a plain number on the last line.\n\n" +
		question
}

func (gsm8kDS) Validator() validator.Validator { return validator.Numeric{} }

func (gsm8kDS) Score(pred string, s Sample) map[string]float64 {
	em := 0.0
	if len(s.Gold) > 0 && numeric.Equal(pred, s.Gold[0]) {
		em = 1.0
	}
	return map[string]float64{"em": em}
}
