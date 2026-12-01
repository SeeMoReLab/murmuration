// Package bench is the dataset registry for running benchmarks through the
// consensus cluster, spanning Regime A (pure-check), B (execution), and C
// (judge-aggregation).
//
// The split that matters is between a Dataset's two halves:
//
//   - Validator() runs INSIDE consensus, sees no gold, and MUST be pure —
//     honest nodes have to reach the same ranking or BFT safety breaks.
//   - Score() runs AFTER, has the gold, and can be anything (EM, F1, pass@1).
//
// Loaders share loadJSONL; the code suites share their prompt builder and
// pass@1 scorer in codecommon.go, and every suite's metric helpers live in metrics.go.
package bench

import (
	"fmt"
	"sort"

	"murmuration/internal/validator"
)

// Sample is one benchmark item, already rendered into the prompt that gets
// submitted to the cluster. Gold holds the accepted answers for offline
// scoring (may be empty for reference-free metrics). Split and Subset are the
// merged files' "_split" / "_subset" tags (scripts/merge_datasets.py), empty
// for files that carry none; they select samples, never change the prompt.
type Sample struct {
	ID     string
	Prompt string
	Gold   []string
	Split  string
	Subset string
}

// Dataset is one benchmark: how to load it, how to rank candidates in-protocol,
// and how to score the agreed answer offline.
type Dataset interface {
	// Name is the suite identifier used on the command line and registry.
	Name() string

	// Load reads up to limit samples (limit <= 0 means all) from path.
	Load(path string, limit int) ([]Sample, error)

	// Validator returns the pure in-protocol ranker this benchmark needs.
	Validator() validator.Validator

	// Score grades one prediction against gold as named metrics
	// (e.g. {"em": 1, "f1": 0.5}); the runner averages each key.
	Score(pred string, s Sample) map[string]float64
}

// registry holds all registered datasets, keyed by Name().
var registry = map[string]Dataset{}

// Register adds a dataset to the global registry. Datasets call this from an
// init() so importing the package makes them available to cmd/bench.
func Register(d Dataset) {
	if _, dup := registry[d.Name()]; dup {
		panic(fmt.Sprintf("bench: duplicate dataset %q", d.Name()))
	}
	registry[d.Name()] = d
}

// Get returns the registered dataset for name.
func Get(name string) (Dataset, bool) {
	d, ok := registry[name]
	return d, ok
}

// Names returns the registered suite names in sorted order.
func Names() []string {
	out := make([]string, 0, len(registry))
	for k := range registry {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
