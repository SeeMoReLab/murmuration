package bench

import (
	"fmt"
	"strings"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// userSumBenchDS is the UserSumBench user-activity-timeline summarisation
// benchmark (Regime C — reference-free, judged by an in-protocol LLM jury).
//
// JSONL format:
//
//	{"id": "...",
//	 "activities": ["09:00 …", "10:15 …", …],
//	 "intent":     "(optional) the user's stated goal"}
type userSumBenchDS struct{}

func init() { Register(userSumBenchDS{}) }

func (userSumBenchDS) Name() string { return "usersumbench" }

func (userSumBenchDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID         string   `json:"id"`
		Activities []string `json:"activities"`
		Intent     string   `json:"intent"`
	}
	return loadJSONL("usersumbench", path, limit, func(i int, rec record) (Sample, error) {
		if len(rec.Activities) == 0 {
			return Sample{}, fmt.Errorf("no activities")
		}
		id := rec.ID
		if id == "" {
			id = fmt.Sprintf("usersumbench-%d", i)
		}

		var b strings.Builder
		b.WriteString("Summarise the following user activity timeline in 1-3 sentences. ")
		b.WriteString("Capture what the user did and why; do not invent details.\n\n")
		b.WriteString("Activity timeline:\n")
		for _, a := range rec.Activities {
			b.WriteString("- ")
			b.WriteString(strings.TrimSpace(a))
			b.WriteString("\n")
		}
		if rec.Intent != "" {
			b.WriteString("\nStated intent: ")
			b.WriteString(strings.TrimSpace(rec.Intent))
			b.WriteString("\n")
		}
		b.WriteString("\nSummary:")
		return Sample{ID: id, Prompt: b.String()}, nil
	})
}

func (userSumBenchDS) Validator() validator.Validator { return validator.Scored{} }

func (userSumBenchDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "faithfulness to the timeline (no hallucinated activities), coverage of the user's intent, and conciseness")
}

func (userSumBenchDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{"len_chars": float64(len(pred))}
}
