package bench

import (
	"fmt"

	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

// mtbenchDS is the MT-Bench instruction-following dataset — the first Regime-C
// suite. There is no gold answer; quality is judged by an LLM-as-jury inside
// consensus (see Judge / JudgedDataset). Each node runs its own listwise judge
// over the candidate set; rankings are signed and committed in RankingProtocol
// Phase 2, and validators re-aggregate (pure Borda) in Phase 3.
//
// File format is the official MT-Bench JSONL: one object per line with
// "question_id", "category", and "turns" (a list of strings, one per turn).
// We use turn 1 only — the standard single-turn evaluation slice.
//
// Recommended: run cmd/bench with `-type ranking`. Under -type
// selection/verification the suite still runs, but the LLM-judge ranker is
// not used; consensus falls back to the dataset's Validator() (agreement
// clustering).
//
// Load also reads the merged upstream file, datasets/unused_datasets/open_ended/mt_bench.jsonl;
// the format above is the legacy one, which the internal/bench/testdata fixtures use.
type mtbenchDS struct{}

func init() { Register(mtbenchDS{}) }

func (mtbenchDS) Name() string { return "mtbench" }

// Load reads MT-Bench in either form. The legacy question file has one
// question per line with its "turns". The merged file holds MT-Bench's
// pairwise judgments instead — thousands of (model_a, model_b, judge) rows
// over the same 80 questions — so a question is taken from the first user
// message of conversation_a, and every later row of an already-seen
// question_id is skipped.
func (mtbenchDS) Load(path string, limit int) ([]Sample, error) {
	type message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	type record struct {
		QuestionID    int       `json:"question_id"`
		Category      string    `json:"category"`
		Turns         []string  `json:"turns"`
		ConversationA []message `json:"conversation_a"`
	}
	seen := map[int]bool{}
	return loadJSONL("mtbench", path, limit, func(i int, rec record) (Sample, error) {
		first := ""
		if len(rec.Turns) > 0 {
			first = rec.Turns[0]
		} else {
			for _, m := range rec.ConversationA {
				if m.Role == "user" {
					first = m.Content
					break
				}
			}
		}
		if first == "" {
			return Sample{}, fmt.Errorf("no turns")
		}
		id := fmt.Sprintf("mtbench-%d", rec.QuestionID)
		if rec.QuestionID == 0 {
			id = fmt.Sprintf("mtbench-%d", i)
		} else if len(rec.Turns) == 0 {
			if seen[rec.QuestionID] {
				return Sample{}, errSkipSample
			}
			seen[rec.QuestionID] = true
		}
		return Sample{
			ID:     id,
			Prompt: first,
			Gold:   nil, // reference-free
		}, nil
	})
}

// Validator is the fallback ranker used outside ranking mode (or if the
// LLM judge errors). Agreement clustering is the best gold-free signal we
// have when nothing else applies.
func (mtbenchDS) Validator() validator.Validator { return validator.Scored{} }

// NewJudge builds a per-node LLM judge. Each node passes its OWN llm.Client,
// so heterogeneous models produce heterogeneous judgements — the BFT-jury
// premise that makes the Borda aggregation meaningful.
func (mtbenchDS) NewJudge(c llm.Client) Judge {
	return NewListwiseJudge(c, "overall helpfulness, factual accuracy, clarity, and how well the response addresses the question")
}

// Score reports diagnostic features of the consensus winner. MT-Bench is
// reference-free, so there is no exact-match metric; for now we report the
// response length so the harness's per-suite summary is informative. Real
// MT-Bench quality numbers require an external judge pass on the agreed
// answers (out of scope for the in-consensus story).
func (mtbenchDS) Score(pred string, _ Sample) map[string]float64 {
	return map[string]float64{
		"len_chars": float64(len(pred)),
	}
}
