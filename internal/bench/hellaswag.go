package bench

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"murmuration/internal/choice"
	"murmuration/internal/validator"
)

// hellaswagDS is the HellaSwag commonsense-ending benchmark (4-way MC: pick
// the most plausible continuation of a short context).
//
// JSONL format (HuggingFace Rowan/hellaswag):
//
//	{"ind": ..., "activity_label": "...", "ctx": "...",
//	 "endings": [e0, e1, e2, e3], "label": "0".."3"}
//
// Some validation splits ship label as an integer rather than a string; we
// accept both.
type hellaswagDS struct{}

func init() { Register(hellaswagDS{}) }

func (hellaswagDS) Name() string { return "hellaswag" }

func (hellaswagDS) Load(path string, limit int) ([]Sample, error) {
	type record struct {
		Ind     int             `json:"ind"`
		Ctx     string          `json:"ctx"`
		CtxA    string          `json:"ctx_a"`
		CtxB    string          `json:"ctx_b"`
		Endings []string        `json:"endings"`
		Label   json.RawMessage `json:"label"`
	}
	return loadJSONL("hellaswag", path, limit, func(i int, rec record) (Sample, error) {

		ctx := rec.Ctx
		if ctx == "" {
			ctx = strings.TrimSpace(rec.CtxA + " " + rec.CtxB)
		}

		labelStr := strings.Trim(string(rec.Label), `" `)
		labelIdx, err := strconv.Atoi(labelStr)
		if err != nil || labelIdx < 0 || labelIdx >= len(rec.Endings) {
			return Sample{}, fmt.Errorf("bad label %q for %d endings", labelStr, len(rec.Endings))
		}

		prompt := buildMCPrompt(
			"Choose the most plausible continuation of the following passage.",
			ctx,
			rec.Endings,
		)
		return Sample{
			ID:     fmt.Sprintf("hellaswag-%d", rec.Ind),
			Prompt: prompt,
			Gold:   []string{choice.Letter(labelIdx)},
		}, nil
	})
}

func (hellaswagDS) Validator() validator.Validator                 { return validator.Choice{} }
func (hellaswagDS) Score(pred string, s Sample) map[string]float64 { return mcScore(pred, s, 4) }
