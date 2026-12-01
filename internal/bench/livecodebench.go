package bench

import (
	"fmt"
	"time"

	"murmuration/internal/validator"
)

// livecodebenchDS is LiveCodeBench (livecodebench/code_generation_lite): contest problems from LeetCode
// (functional, a class stub) and AtCoder / Codeforces (stdin/stdout), easy / medium / hard. It runs only from a
// test set (datasets/final_LLM_run_datasets, -testset), which names it per task: the merged file
// (datasets/unused_datasets/efficiency/livecodebench.jsonl) keeps no hidden tests — upstream stores many as Python pickles,
// which are not decoded — so there is nothing to score, and Load refuses it. Selection ranks it with the Code
// ranker, as Mercury: with no test markers in the prompt, its pure fallback (shorter answer first).
type livecodebenchDS struct{}

func init() { Register(livecodebenchDS{}) }

func (livecodebenchDS) Name() string { return "livecodebench" }

func (livecodebenchDS) Load(path string, limit int) ([]Sample, error) {
	return nil, fmt.Errorf("livecodebench: no hidden tests in %s (upstream's are Python pickles, not decoded); "+
		"run it from a test set (-testset), which ranks without tests", path)
}

func (livecodebenchDS) Validator() validator.Validator {
	return validator.Code{Timeout: 700 * time.Millisecond, CPUSeconds: 2, MemoryMB: 256}
}

func (livecodebenchDS) Score(pred string, s Sample) map[string]float64 {
	return map[string]float64{"pass": 0}
}
