package bench

import (
	"encoding/json"
	"fmt"
	"strings"

	"murmuration/internal/validator"
)

// chatbotArenaDS is Chatbot Arena adapted to the cluster: a pairwise
// human-preference benchmark. Each sample is a prompt plus two model responses
// (A and B) and the answer a human preferred. We render it as a 2-way A/B
// multiple-choice question — "which response is better?" — so every node votes
// a preference, consensus decides the cluster's collective pick, and the
// offline metric is whether that pick agrees with the human winner.
//
// This is the one Regime-C suite with a GOLD signal: the other judged suites
// (mtbench, alpacaeval, soda, …) are reference-free, but Chatbot Arena's human
// vote is ground truth, so it directly measures how well the BFT jury tracks
// human preference. It reuses the deterministic Choice validator (no LLM-jury
// ranking), which keeps it on the existing verification/selection path unchanged.
//
// JSONL format (LMSYS-style clean battles, normalized):
//
//	{"prompt": "...", "response_a": "...", "response_b": "...", "winner": "A"|"B"}
//
// `winner` accepts the LMSYS spellings too: "model_a"/"model_b" map to A/B.
// Tie rows ("tie", "tie (bothbad)") are skipped — there is no binary gold.
//
// Load also reads the merged upstream file,
// datasets/unused_datasets/open_ended/chatbot_arena.jsonl; the format above is the legacy one,
// which the internal/bench/testdata fixtures use.
type chatbotArenaDS struct{}

func init() { Register(chatbotArenaDS{}) }

func (chatbotArenaDS) Name() string { return "chatbotarena" }

// Load reads Chatbot Arena JSONL in either schema. Legacy records carry one
// prompt, one response per model and a "winner" string. Upstream (merged)
// records carry the conversation as per-turn lists (prompt, response_a,
// response_b) and the vote as winner_model_a / winner_model_b / winner_tie
// flags; a multi-turn conversation is rendered turn by turn, in the question
// and in each option. Ties are skipped either way.
func (chatbotArenaDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		ID           json.RawMessage `json:"id"`
		Prompt       json.RawMessage `json:"prompt"`
		ResponseA    json.RawMessage `json:"response_a"`
		ResponseB    json.RawMessage `json:"response_b"`
		Winner       string          `json:"winner"`
		WinnerModelA *int            `json:"winner_model_a"`
		WinnerModelB *int            `json:"winner_model_b"`
	}
	return loadJSONL("chatbotarena", path, limit, func(i int, rec record) (Sample, error) {
		turns := stringOrList(rec.Prompt)
		if len(turns) == 0 || strings.TrimSpace(strings.Join(turns, "")) == "" {
			return Sample{}, fmt.Errorf("empty prompt")
		}

		var gold string
		var ok bool
		switch {
		case rec.WinnerModelA != nil || rec.WinnerModelB != nil:
			if rec.WinnerModelA != nil && *rec.WinnerModelA == 1 {
				gold, ok = "A", true
			} else if rec.WinnerModelB != nil && *rec.WinnerModelB == 1 {
				gold, ok = "B", true
			}
		default:
			gold, ok = normalizeWinner(rec.Winner)
		}
		if !ok {
			// Tie / unlabelled: no binary gold, so this row cannot be scored.
			return Sample{}, errSkipSample
		}

		intro := "Below is a user prompt and two candidate responses. Decide which response is better."
		question := fmt.Sprintf("User prompt:\n%s", strings.TrimSpace(turns[0]))
		if len(turns) > 1 {
			intro = "Below is a multi-turn conversation's user turns and two candidate assistants' replies to them. Decide which assistant is better."
			question = "User turns:\n" + numberTurns(turns)
		}
		options := []string{numberTurns(stringOrList(rec.ResponseA)), numberTurns(stringOrList(rec.ResponseB))}
		id := jsonScalar(rec.ID)
		if id == "" {
			id = fmt.Sprintf("chatbotarena-%d", i)
		} else if rec.WinnerModelA != nil || rec.WinnerModelB != nil {
			id = "chatbotarena-" + id // upstream ids are bare numbers
		}
		return Sample{
			ID:     id,
			Prompt: buildMCPrompt(intro, question, options),
			Gold:   []string{gold},
		}, nil
	})
}

// numberTurns renders a conversation's turns as "[Turn 1] …" lines; a single
// turn is returned as is, so a one-turn record reads exactly like a legacy one.
func numberTurns(turns []string) string {
	if len(turns) == 1 {
		return turns[0]
	}
	var b strings.Builder
	for k, t := range turns {
		fmt.Fprintf(&b, "[Turn %d] %s\n", k+1, strings.TrimSpace(t))
	}
	return strings.TrimRight(b.String(), "\n")
}

// normalizeWinner maps the various LMSYS winner spellings to an "A"/"B" gold
// letter. Returns ok=false for ties or anything unrecognized.
func normalizeWinner(w string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(w)) {
	case "a", "model_a", "response_a":
		return "A", true
	case "b", "model_b", "response_b":
		return "B", true
	default:
		return "", false
	}
}

func (chatbotArenaDS) Validator() validator.Validator { return validator.Choice{} }

func (chatbotArenaDS) Score(pred string, s Sample) map[string]float64 {
	return mcScore(pred, s, 2)
}
