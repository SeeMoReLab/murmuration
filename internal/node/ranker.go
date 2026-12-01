package node

import (
	"context"
	"time"

	"murmuration/internal/pb"
	"murmuration/internal/validator"
)

// Ranker produces an ordering of candidate answers from a single node's
// perspective. Unlike validator.Rank (which MUST be pure), a Ranker may call
// out to an LLM or other side effects — it is the Regime-C "LLM as jury"
// primitive.
//
// BFT safety is preserved because each node's ranking is signed and committed
// in Phase 2 of RankingProtocol; validators in Phase 3 only re-run the
// (pure, reputation-weighted) aggregation over the committed rankings, they
// never re-judge. A byzantine juror is bounded by f and outvoted by the
// aggregate.
//
// A Ranker that errors or returns a malformed ordering causes the node to
// fall back to its pure validator.Rank for this round, so a transient LLM
// failure doesn't drop the node off the protocol.
type Ranker interface {
	// Rank returns the indices of candidates sorted best-to-worst, from this
	// node's own (possibly non-deterministic) judgment.
	Rank(ctx context.Context, prompt string, candidates []string) ([]int, error)
}

// SetRanker installs an optional per-node Ranker (Regime C). Pass nil to
// clear and revert to the pure validator. Safe to call at any time.
func (n *Node) SetRanker(r Ranker) {
	n.rankerMu.Lock()
	defer n.rankerMu.Unlock()
	n.ranker = r
}

// getRanker returns the currently installed Ranker, or nil if none.
func (n *Node) getRanker() Ranker {
	n.rankerMu.RLock()
	defer n.rankerMu.RUnlock()
	return n.ranker
}

// SetSelectionPicker installs an optional ranking this node picks its
// SelectionProtocol winner with as proposer, in place of the pure validator.
// Pass nil to clear. It changes this node's own pick and nothing else: every
// validator re-ranks C with its pure validator, and evidence re-checks
// (evaluateInstance) and the client do the same, so a picker that disagrees
// with the validator acts exactly like the wrong_selection attack — honest
// validators refuse, and f+1 refusals penalize this node. Safe to call at any
// time.
func (n *Node) SetSelectionPicker(v validator.Validator) {
	n.pickerMu.Lock()
	defer n.pickerMu.Unlock()
	n.picker = v
}

// selectionPicker returns the installed picker, or the pure validator if none.
func (n *Node) selectionPicker() validator.Validator {
	n.pickerMu.RLock()
	defer n.pickerMu.RUnlock()
	if n.picker != nil {
		return n.picker
	}
	return n.validator
}

// rankCandidates produces this node's ranking of a candidate set for
// RankingProtocol, using the node's optional Ranker if installed and the pure
// validator otherwise. The returned order is in candidate node_id form.
//
// A Ranker's time is recorded separately from answer generation: an LLM judge
// is a second inference per node per round, and counting it as protocol time
// (or not at all) would understate what RankingProtocol actually costs.
func (n *Node) rankCandidates(ctx context.Context, m *pb.ClientRequest, proposer int32, candidates []*pb.Prepared) []int32 {
	prompt := m.Prompt                         // the task, as the client signed it
	answers := make([]string, len(candidates)) // plain answer strings, in candidate-list order, for Rank
	for i, c := range candidates {
		answers[i] = c.Answer
	}

	var idxOrder []int  // best-to-worst candidate indices, from the Ranker if it succeeds, else the pure validator
	start := time.Now() // start of this node's ranking call, for judge_ms telemetry
	r := n.getRanker()  // the installed LLM judge, if any
	if r != nil {
		o, err := r.Rank(ctx, prompt, answers) // the judge's proposed ordering, if it doesn't error
		if err != nil {
			nodeLog.Printf("[node %d] ranker error (%v) — falling back to validator", n.id, err)
		} else if !validRanking(o, len(candidates)) {
			nodeLog.Printf("[node %d] ranker returned malformed order %v — falling back to validator", n.id, o)
		} else {
			idxOrder = o
		}
	}
	if r != nil {
		d := time.Since(start)
		n.judgeTimes.put(llmKey(RequestKey(m), proposer), LLMTiming{Ms: d.Milliseconds(), Us: d.Microseconds()})
	}
	if idxOrder == nil {
		idxOrder = n.validator.Rank(prompt, answers)
	}

	out := make([]int32, len(idxOrder)) // idxOrder translated from candidate-slice indices to candidate node_ids
	for i, idx := range idxOrder {
		out[i] = candidates[idx].NodeId
	}
	return out
}

// validRanking reports whether o is a permutation of [0, n).
func validRanking(o []int, n int) bool {
	if len(o) != n {
		return false
	}
	seen := make([]bool, n) // seen[i] tracks whether index i has already appeared in o
	for _, i := range o {
		if i < 0 || i >= n || seen[i] {
			return false
		}
		seen[i] = true
	}
	return true
}
