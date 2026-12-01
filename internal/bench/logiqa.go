package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/choice"
	"murmuration/internal/validator"
)

// logiqaDS is the LogiQA logical-reasoning multiple-choice dataset (Regime A).
// Each node picks an option letter; the in-protocol signal is a majority vote
// over those letters (validator.Choice). Offline metric: accuracy of the chosen
// letter against the gold option.
//
// File format is JSONL with a 4-way (or n-way) option list and a zero-based
// correct index:
//
//	{"context": "...", "query": "...", "options": ["...", ...], "correct_option": 0}
//
// Load also reads the merged upstream file,
// datasets/unused_datasets/deterministic/logiqa.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type logiqaDS struct{}

func init() { Register(logiqaDS{}) }

func (logiqaDS) Name() string { return "logiqa" }

// Load reads LogiQA JSONL in either naming: the legacy one (query,
// correct_option) or the merged file's (question, answer). The gold index is
// required — a missing one used to decode as 0, silently making every gold A.
func (logiqaDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Context       string   `json:"context"`
		Query         string   `json:"query"`
		Question      string   `json:"question"`
		Options       []string `json:"options"`
		CorrectOption *int     `json:"correct_option"`
		Answer        *int     `json:"answer"`
	}
	return loadJSONL("logiqa", path, limit, func(i int, rec record) (Sample, error) {
		question := rec.Query
		if question == "" {
			question = rec.Question
		}
		correct := rec.CorrectOption
		if correct == nil {
			correct = rec.Answer
		}
		if question == "" || correct == nil {
			return Sample{}, fmt.Errorf("missing question or gold option (query/question, correct_option/answer)")
		}
		if *correct < 0 || *correct >= len(rec.Options) {
			return Sample{}, fmt.Errorf("gold option %d out of range (%d options)", *correct, len(rec.Options))
		}
		return Sample{
			ID:     fmt.Sprintf("logiqa-%d", i),
			Prompt: buildLogiQAPrompt(rec.Context, question, rec.Options),
			Gold:   []string{choice.Letter(*correct)},
		}, nil
	})
}

func buildLogiQAPrompt(context, query string, options []string) string {
	var b strings.Builder
	b.WriteString("Read the context and answer the multiple-choice question. ")
	b.WriteString("Respond with the single letter of the correct option only.\n\n")
	b.WriteString("Context: ")
	b.WriteString(strings.TrimSpace(context))
	b.WriteString("\nQuestion: ")
	b.WriteString(strings.TrimSpace(query))
	b.WriteString("\n")
	for i, opt := range options {
		fmt.Fprintf(&b, "%s) %s\n", choice.Letter(i), strings.TrimSpace(opt))
	}
	b.WriteString("Answer:")
	return b.String()
}

func (logiqaDS) Validator() validator.Validator { return validator.Choice{} }

func (logiqaDS) Score(pred string, s Sample) map[string]float64 {
	acc := 0.0
	if len(s.Gold) > 0 {
		if got, ok := choice.Extract(pred, 0); ok && got == s.Gold[0] {
			acc = 1.0
		}
	}
	return map[string]float64{"acc": acc}
}
