package bench

import "sort"

// This file defines how a suite's raw Score() map collapses into a single
// "is this answer correct?" verdict — the binary signal every research figure
// is built from (answer-correctness, single-model baselines, and the
// consensus-as-classifier confusion matrix). Keeping the policy in one place
// means the harness and the offline analyzer agree on what "correct" means.

// ratioMetrics are the Score() keys whose value is a fraction in [0,1] and so
// render as a percentage. Everything else (latency_ms, runtime_ms, len_chars,
// runtime_ratio, …) is a raw magnitude and must NOT be multiplied by 100.
var ratioMetrics = map[string]bool{
	"em":   true,
	"f1":   true,
	"pass": true,
	"acc":  true,
}

// IsRatioMetric reports whether key is a [0,1] fraction (rendered as a %).
func IsRatioMetric(key string) bool { return ratioMetrics[key] }

// primaryOrder is the precedence used to pick the headline metric out of a
// Score() map when several are present. pass@1 (code) and exact-match (QA/MC)
// are stricter than token-F1, so they win when available.
var primaryOrder = []string{"pass", "em", "acc", "f1"}

// PrimaryScore picks the headline metric from a Score() map and returns its
// name and value. If none of the known keys are present it falls back to the
// lexicographically-first key, so every suite yields a usable signal.
func PrimaryScore(scores map[string]float64) (name string, value float64) {
	for _, k := range primaryOrder {
		if v, ok := scores[k]; ok {
			return k, v
		}
	}
	keys := make([]string, 0, len(scores))
	for k := range scores {
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return "", 0
	}
	sort.Strings(keys)
	return keys[0], scores[keys[0]]
}

// IsCorrect collapses a Score() map into a binary verdict. Ratio metrics count
// as correct at ≥ 0.5 (covers token-F1 partial credit as well as the 0/1
// metrics em/pass/acc); a non-ratio primary metric has no natural threshold, so
// "correct" is undefined and reported as false.
func IsCorrect(scores map[string]float64) bool {
	name, v := PrimaryScore(scores)
	if name == "" || !ratioMetrics[name] {
		return false
	}
	return v >= 0.5
}
