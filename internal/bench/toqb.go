package bench

import (
	"encoding/json"
	"fmt"
	"strings"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// toqbDS is the Task-oriented Queries Benchmark (ToQB): summarise the original
// intent of speakers inside a task-oriented dialogue. Reference-free; judged
// in-protocol.
//
// JSONL format:
//
//	{"id": "...",
//	 "dialogue": ["Caller: …", "Agent: …", …],
//	 "domain":   "(optional, e.g. 'hotel-booking')"}
//
// Load also reads the merged upstream file, datasets/unused_datasets/open_ended/toqb.jsonl; the
// format above is the legacy one, which the internal/bench/testdata fixtures use.
type toqbDS struct{}

func init() { Register(toqbDS{}) }

func (toqbDS) Name() string { return "toqb" }

// Load reads ToQB JSONL in either schema. Legacy records carry a dialogue
// (list of turns). Merged records carry a single task-oriented user query
// ("I would like to order …") with a numeric id that restarts in each subset
// (food, taxi_s, taxi_m, taxi_sm), so the sample id includes the subset.
func (toqbDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID       json.RawMessage `json:"id"`
		Dialogue []string        `json:"dialogue"`
		Domain   string          `json:"domain"`
		Query    string          `json:"query"`
		Subset   string          `json:"_subset"`
	}
	return loadJSONL("toqb", path, limit, func(i int, rec record) (Sample, error) {
		if len(rec.Dialogue) == 0 && strings.TrimSpace(rec.Query) == "" {
			if rec.Subset != "" {
				return Sample{}, errSkipSample // a merged record with an empty query
			}
			return Sample{}, fmt.Errorf("empty dialogue")
		}
		id := jsonScalar(rec.ID)
		var b strings.Builder
		if len(rec.Dialogue) == 0 {
			if id == "" {
				id = fmt.Sprintf("%d", i)
			}
			id = fmt.Sprintf("toqb-%s-%s", rec.Subset, id)
			b.WriteString("Summarise the intent of the following task-oriented user query. ")
			b.WriteString("State what the user wants to accomplish and the key details (items, quantities, places, constraints); keep it concise (1-2 sentences).\n\n")
			if rec.Domain != "" {
				fmt.Fprintf(&b, "Domain: %s\n\n", strings.TrimSpace(rec.Domain))
			}
			b.WriteString("Query:\n")
			b.WriteString(strings.TrimSpace(rec.Query))
			b.WriteString("\n\nIntent summary:")
			return Sample{ID: id, Prompt: b.String()}, nil
		}

		if id == "" {
			id = fmt.Sprintf("toqb-%d", i)
		}
		b.WriteString("Summarise the original intent of the speakers in the following task-oriented dialogue. ")
		b.WriteString("State what each speaker wanted to accomplish; keep it concise (1-2 sentences).\n\n")
		if rec.Domain != "" {
			fmt.Fprintf(&b, "Domain: %s\n\n", strings.TrimSpace(rec.Domain))
		}
		b.WriteString("Dialogue:\n")
		for _, line := range rec.Dialogue {
			b.WriteString(strings.TrimSpace(line))
			b.WriteString("\n")
		}
		b.WriteString("\nIntent summary:")
		return Sample{ID: id, Prompt: b.String()}, nil
	})
}

func (toqbDS) Validator() validator.Validator { return validator.Scored{} }

func (toqbDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "faithfulness to the dialogue, coverage of each speaker's task-oriented intent, and conciseness")
}

func (toqbDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{"len_chars": float64(len(pred))}
}
