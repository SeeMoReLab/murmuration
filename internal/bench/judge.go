package bench

import (
	"murmuration/internal/judge"
	"murmuration/internal/llm"
)

// Judge is re-exported so the many JudgedDataset implementations below keep a
// single import. The implementation lives in internal/judge, because cmd/node
// needs it too.
type Judge = judge.Judge

// JudgedDataset is the optional Dataset extension Regime-C suites implement.
// cmd/bench type-asserts for this and, when present, installs one Judge per
// node — each wrapping that node's own llm.Client, so heterogeneous models give
// heterogeneous judgements, which is the BFT-jury setup.
type JudgedDataset interface {
	Dataset
	NewJudge(c llm.Client) Judge
}

// NewListwiseJudge is a thin alias so suite files read unchanged.
func NewListwiseJudge(c llm.Client, criterion string) Judge {
	return judge.NewListwiseJudge(c, criterion)
}
