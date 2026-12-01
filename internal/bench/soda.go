package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// sodaDS is the SODA social-dialogue benchmark — given a few turns of context,
// the model generates the next turn. Reference-free, judged in-protocol by a
// listwise LLM jury.
//
// JSONL format:
//
//	{"id": "...",
//	 "speakers": ["Alice", "Bob"],
//	 "context":  ["Alice: …", "Bob: …", "Alice: …"],
//	 "next":     "Bob"}
//
// Load also reads the merged upstream file,
// datasets/benchmark_datasets/open_ended/soda_eval.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type sodaDS struct{}

func init() { Register(sodaDS{}) }

func (sodaDS) Name() string { return "soda" }

// Load reads SODA JSONL in either schema. Legacy records carry the context as
// a list of "Speaker: line" turns and the next speaker. Merged records are
// SODA-Eval rows — dialog_history (newline-separated turns) plus one rated
// candidate response — so the context is the history, the next speaker is the
// response's "Speaker:" prefix, and the response itself is not shown. SODA-Eval
// rates several responses per context; identical prompts are kept once.
func (sodaDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID            string   `json:"id"`
		Context       []string `json:"context"`
		Next          string   `json:"next"`
		DialogID      *int     `json:"dialog_id"`
		DialogHistory string   `json:"dialog_history"`
		Response      string   `json:"response"`
	}
	seen := map[string]bool{}
	return loadJSONL("soda", path, limit, func(i int, rec record) (Sample, error) {
		context, next := rec.Context, rec.Next
		merged := len(context) == 0 && rec.DialogHistory != ""
		if merged {
			for _, line := range strings.Split(rec.DialogHistory, "\n") {
				if strings.TrimSpace(line) != "" {
					context = append(context, line)
				}
			}
			if speaker, _, ok := strings.Cut(rec.Response, ":"); ok && !strings.Contains(speaker, "\n") && len(speaker) <= 40 {
				next = speaker
			}
		}
		if len(context) == 0 {
			return Sample{}, fmt.Errorf("no context turns")
		}
		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("soda-%d", i)
			if rec.DialogID != nil {
				id = fmt.Sprintf("soda-%d-%d", *rec.DialogID, len(context))
			}
		}

		var b strings.Builder
		b.WriteString("Continue the following dialogue with a single natural turn. ")
		b.WriteString("Stay in character and respond contextually.\n\n")
		for _, line := range context {
			b.WriteString(strings.TrimSpace(line))
			b.WriteString("\n")
		}
		nextSpeaker := strings.TrimSpace(next)
		if nextSpeaker == "" {
			b.WriteString("\nNext turn:")
		} else {
			fmt.Fprintf(&b, "%s:", nextSpeaker)
		}
		prompt := b.String()
		if merged {
			if seen[prompt] {
				return Sample{}, errSkipSample
			}
			seen[prompt] = true
		}
		return Sample{ID: id, Prompt: prompt}, nil
	})
}

func (sodaDS) Validator() validator.Validator { return validator.Scored{} }

func (sodaDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "coherence with the dialogue context, naturalness as a human turn, and avoidance of repetition")
}

func (sodaDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{"len_chars": float64(len(pred))}
}
