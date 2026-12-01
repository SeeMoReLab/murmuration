// Package testset builds a test set: the fixed list of tasks (prompts drawn
// from registered benchmark suites) a run submits, each assigned to a client —
// and so to the node that client's preference list heads, its designated
// proposer (paper §6).
//
// What goes in is described by a test config as three
// independent percentage splits:
//
//   - clients:    how the total divides among clients (and so nodes);
//   - categories: how the total divides among application categories;
//   - datasets:   within each category, how ITS tasks divide among datasets.
//
// Every split is apportioned exactly (apportion), so the counts always add up
// to total_tasks, and generation is a pure function of the config and the
// dataset files: the same config gives a byte-identical test set.
package testset

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"murmuration/internal/bench"
	"murmuration/internal/config"
)

// percentTolerance is how far a split's percentages may sum from 100 — room
// for thirds written as 33.33/33.33/33.34, not for a missing entry.
const percentTolerance = 0.01

// Spec is a parsed test config.
type Spec struct {
	TotalTasks    int                     `yaml:"total_tasks"`    // number of tasks in the test set
	Seed          int64                   `yaml:"seed"`           // seeds sample selection and task order
	ClusterConfig string                  `yaml:"cluster_config"` // cluster config whose nodes the clients pair with
	Output        string                  `yaml:"output"`         // where the JSONL test set is written
	Clients       map[string]float64      `yaml:"clients"`        // client id → percent of all tasks
	Categories    map[string]CategorySpec `yaml:"categories"`     // category name → its share and datasets
	AllowRepeats  bool                    `yaml:"allow_repeats"`  // a dataset with too few distinct prompts starts its permutation over (each repeat is still its own task)
	Base          string                  `yaml:"base"`           // an existing test set repeated in file order up to total_tasks, in place of clients and categories (see repeatBase)

	MockFlag   bool     `yaml:"mock_flag"`   // also write a mock-answer file (GenerateMock)
	MockOutput string   `yaml:"mock_output"` // where it goes; empty = MockOutputPath(Output)
	Mock       MockSpec `yaml:"mock"`        // how the mock answers are scripted; read only with mock_flag
}

// CategorySpec is one application category.
type CategorySpec struct {
	Percent  float64                `yaml:"percent"`  // percent of all tasks
	Type     string                 `yaml:"type"`     // request type its tasks are submitted under
	Datasets map[string]DatasetSpec `yaml:"datasets"` // suite name (bench registry) → its share
}

// DatasetSpec is one dataset within a category.
type DatasetSpec struct {
	Percent float64  `yaml:"percent"` // percent of the CATEGORY's tasks, not of all tasks
	Path    string   `yaml:"path"`    // the dataset file the suite's loader reads
	Splits  []string `yaml:"splits"`  // draw only samples tagged with one of these _split values; empty = any
	Subsets []string `yaml:"subsets"` // likewise for _subset (e.g. logiqa's en/zh); empty = any
}

// MockSpec scripts the mock answers: who wins, how much the rankers disagree,
// and how long the answers are.
type MockSpec struct {
	SelectionWinners map[int32]float64    `yaml:"selection_winners"` // node id → percent of selection tasks its answer wins
	RankingWinners   map[int32]float64    `yaml:"ranking_winners"`   // node id → percent of ranking tasks its answer wins
	RankingNoise     float64              `yaml:"ranking_noise"`     // chance each node swaps each adjacent pair below the winner
	AnswerBytes      map[string]SizeRange `yaml:"answer_bytes"`      // category → answer size; default DefaultAnswerBytes[type]
	AnswerSizes      map[string][]int     `yaml:"answer_sizes"`      // category → measured answer sizes to draw from, in place of answer_bytes
}

// SizeRange is an inclusive range of answer sizes in bytes.
type SizeRange struct {
	Min int `yaml:"min"`
	Max int `yaml:"max"`
}

// DefaultAnswerBytes is the answer size per request type when a category sets
// none: the smallest and largest answer (size_bytes) measured over every
// dataset of that type in early profiling runs (4 Gemini models × 3 questions
// per dataset).
var DefaultAnswerBytes = map[config.ConsensusMode]SizeRange{
	config.ModeVerification: {Min: 1, Max: 11602},  // gsm8k math squad logiqa natural_questions triviaqa hotpotqa
	config.ModeSelection:    {Min: 47, Max: 14163}, // bigobench coffe effibench evalperf mercury pie
	config.ModeRanking:      {Min: 26, Max: 6259},  // chatbot_arena mt_bench mt_bench_101 soda_eval toqb
}

// MockOutputPath is the mock-answer file's default path: the test set's,
// with ".mock" before its extension.
func MockOutputPath(output string) string {
	ext := filepath.Ext(output)
	return strings.TrimSuffix(output, ext) + ".mock" + ext
}

// answerSize is how a category's mock answer sizes are drawn: from its
// answer_sizes list when it has one, else uniformly from its range.
type answerSize struct {
	r    SizeRange
	list []int
}

func (s *Spec) answerSize(category string) answerSize {
	if l := s.Mock.AnswerSizes[category]; len(l) > 0 {
		return answerSize{list: l}
	}
	return answerSize{r: s.answerBytes(category)}
}

func (a answerSize) String() string {
	if a.list != nil {
		return fmt.Sprintf("%d listed sizes", len(a.list))
	}
	return fmt.Sprintf("%d–%d bytes", a.r.Min, a.r.Max)
}

// answerBytes is the size range of a category's mock answers.
func (s *Spec) answerBytes(category string) SizeRange {
	if r, ok := s.Mock.AnswerBytes[category]; ok {
		return r
	}
	t, _ := config.ParseMode(s.Categories[category].Type) // checked by Validate
	return DefaultAnswerBytes[t]
}

// LoadSpec reads and validates a test config. Unknown keys are an error: a
// misspelled "percentage" silently read as 0 would skew the whole test set.
func LoadSpec(path string) (*Spec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read test config: %w", err)
	}
	var s Spec
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("parse test config %s: %w", path, err)
	}
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("test config %s: %w", path, err)
	}
	return &s, nil
}

// Validate checks everything that doesn't need the cluster config or the
// dataset files: totals, every split summing to 100, known suites and types.
// Client ids are checked against the cluster in Generate.
func (s *Spec) Validate() error {
	if s.TotalTasks <= 0 {
		return fmt.Errorf("total_tasks must be > 0, got %d", s.TotalTasks)
	}
	if s.Base != "" {
		// The base test set fixes clients, categories and tasks; the mock
		// settings are checked once its categories are known (GenerateMock).
		if len(s.Clients) > 0 || len(s.Categories) > 0 || s.AllowRepeats {
			return fmt.Errorf("base %s: clients, categories and allow_repeats come from the base test set", s.Base)
		}
		return nil
	}
	if err := checkSplit("clients", s.Clients); err != nil {
		return err
	}
	catPct := make(map[string]float64, len(s.Categories))
	for name, c := range s.Categories {
		catPct[name] = c.Percent
	}
	if err := checkSplit("categories", catPct); err != nil {
		return err
	}

	owner := map[string]string{} // suite → the category that lists it
	for _, cat := range sortedKeys(s.Categories) {
		c := s.Categories[cat]
		if _, err := config.ParseMode(c.Type); err != nil {
			return fmt.Errorf("category %s: %w", cat, err)
		}
		dsPct := make(map[string]float64, len(c.Datasets))
		for suite, d := range c.Datasets {
			dsPct[suite] = d.Percent
			if _, ok := bench.Get(suite); !ok {
				return fmt.Errorf("category %s: unknown dataset %q (have: %v)", cat, suite, bench.Names())
			}
			if d.Path == "" {
				return fmt.Errorf("category %s: dataset %s has no path", cat, suite)
			}
			// A suite in two categories could draw the same sample twice, and its
			// validator/scoring belong to one kind of task anyway.
			if prev, dup := owner[suite]; dup {
				return fmt.Errorf("dataset %s is listed in both %s and %s", suite, prev, cat)
			}
			owner[suite] = cat
		}
		if err := checkSplit("category "+cat+" datasets", dsPct); err != nil {
			return err
		}
	}
	if s.MockFlag {
		return s.validateMock()
	}
	return nil
}

// validateMock checks the mock settings that don't need the cluster: a winner
// split for every type that has to pick a winner, noise a probability, and a
// sane size for every category. Node ids are checked against the cluster in
// GenerateMock.
func (s *Spec) validateMock() error {
	types := map[config.ConsensusMode]bool{}
	for _, c := range s.Categories {
		t, _ := config.ParseMode(c.Type)
		types[t] = true
	}
	if types[config.ModeSelection] {
		if err := checkSplit("mock.selection_winners", nodeSplit(s.Mock.SelectionWinners)); err != nil {
			return err
		}
	}
	if types[config.ModeRanking] {
		if err := checkSplit("mock.ranking_winners", nodeSplit(s.Mock.RankingWinners)); err != nil {
			return err
		}
	}
	if n := s.Mock.RankingNoise; n < 0 || n > 1 || math.IsNaN(n) {
		return fmt.Errorf("mock.ranking_noise must be in [0, 1], got %v", n)
	}
	for _, cat := range sortedKeys(s.Mock.AnswerBytes) {
		if _, ok := s.Categories[cat]; !ok {
			return fmt.Errorf("mock.answer_bytes: %q is not a category", cat)
		}
	}
	for _, cat := range sortedKeys(s.Mock.AnswerSizes) {
		if _, ok := s.Categories[cat]; !ok {
			return fmt.Errorf("mock.answer_sizes: %q is not a category", cat)
		}
		if _, ok := s.Mock.AnswerBytes[cat]; ok {
			return fmt.Errorf("mock: category %s has both answer_bytes and answer_sizes", cat)
		}
		if len(s.Mock.AnswerSizes[cat]) == 0 {
			return fmt.Errorf("mock.answer_sizes %s: empty list", cat)
		}
		for _, n := range s.Mock.AnswerSizes[cat] {
			if n < 1 {
				return fmt.Errorf("mock.answer_sizes %s: want sizes ≥ 1, got %d", cat, n)
			}
		}
	}
	for _, cat := range sortedKeys(s.Categories) {
		if len(s.Mock.AnswerSizes[cat]) > 0 {
			continue
		}
		if r := s.answerBytes(cat); r.Min < 1 || r.Max < r.Min {
			return fmt.Errorf("mock.answer_bytes %s: want 1 ≤ min ≤ max, got min %d max %d", cat, r.Min, r.Max)
		}
	}
	return nil
}

// nodeSplit keys a per-node split by the node id's decimal string, so it can
// go through checkSplit and apportion.
func nodeSplit(pct map[int32]float64) map[string]float64 {
	out := make(map[string]float64, len(pct))
	for id, p := range pct {
		out[strconv.Itoa(int(id))] = p
	}
	return out
}

// checkSplit requires a non-empty split of non-negative percentages that sum
// to 100 (within percentTolerance).
func checkSplit(what string, pct map[string]float64) error {
	if len(pct) == 0 {
		return fmt.Errorf("%s: empty", what)
	}
	sum := 0.0
	for k, p := range pct {
		if p < 0 || math.IsNaN(p) || math.IsInf(p, 0) {
			return fmt.Errorf("%s: %s has percent %v (want ≥ 0)", what, k, p)
		}
		sum += p
	}
	if math.Abs(sum-100) > percentTolerance {
		return fmt.Errorf("%s: percentages sum to %v, want 100", what, sum)
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
