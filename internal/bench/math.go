package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/mathx"
	"murmuration/internal/validator"
)

// mathDS is the MATH competition-math dataset (Regime A). Each node produces a
// LaTeX solution ending in \boxed{...}; honest nodes diverge on working but
// should converge on an equivalent answer. In-protocol signal: self-consistency
// on the normalised math answer (validator.Math). Offline metric: answer EM
// with LaTeX/numeric equivalence.
//
// File format is JSONL with "problem" and either "answer" (pre-extracted) or
// "solution" (the gold \boxed answer is extracted from it):
//
//	{"problem": "...", "solution": "... \\boxed{42}"}
//	{"problem": "...", "answer": "42"}
type mathDS struct{}

func init() { Register(mathDS{}) }

func (mathDS) Name() string { return "math" }

func (mathDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Problem  string `json:"problem"`
		Solution string `json:"solution"`
		Answer   string `json:"answer"`
	}
	return loadJSONL("math", path, limit, func(i int, rec record) (Sample, error) {
		gold := rec.Answer
		if gold == "" {
			g, ok := mathx.Answer(rec.Solution)
			if !ok {
				return Sample{}, fmt.Errorf("no \\boxed answer in solution")
			}
			gold = g
		}
		return Sample{
			ID:     fmt.Sprintf("math-%d", i),
			Prompt: buildMathPrompt(rec.Problem),
			Gold:   []string{gold},
		}, nil
	})
}

func buildMathPrompt(problem string) string {
	return "Solve the math problem. Show your work, then give the final answer " +
		"in a LaTeX \\boxed{} on the last line.\n\n" + strings.TrimSpace(problem)
}

func (mathDS) Validator() validator.Validator { return validator.Math{} }

func (mathDS) Score(pred string, s Sample) map[string]float64 {
	em := 0.0
	if len(s.Gold) > 0 && mathx.Equal(pred, s.Gold[0]) {
		em = 1.0
	}
	return map[string]float64{"em": em}
}
