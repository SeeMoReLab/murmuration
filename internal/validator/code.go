package validator

import (
	"context"
	"log"
	"regexp"
	"sort"
	"time"

	"murmuration/internal/sandbox"
)

// Code ranks code-execution benchmarks by running each candidate against a test
// block extracted from the prompt: passing candidates first, then shorter, then
// lexicographic.
//
// THIS IS THE ONE RANKER WHOSE PURITY IS CONDITIONAL. Honest nodes agree only
// while all of the following hold:
//
//  1. The test block is byte-identical across nodes. Guaranteed: the proposer
//     signs the prompt and every validator reads the same bytes.
//  2. The interpreters agree — same python3 major version and standard library.
//     A heterogeneous cluster can diverge here, and so can RLIMIT_AS, which the
//     sandbox skips on macOS but applies on Linux, so a memory-hungry candidate
//     passes on one and fails on the other.
//  3. No candidate finishes near the timeout. A timeout is a *failure* as far as
//     the ranking is concerned, and wall-clock time is not reproducible, so a
//     candidate that straddles the limit is ranked differently on a loaded node
//     than on an idle one — which is a BFT safety break, not a slow round.
//
// Point 3 is safe in practice only because the timeout is generous relative to
// benchmark tests (milliseconds against seconds), so crossing it means genuine
// non-termination, which *is* reproducible. Rank logs whenever a candidate
// times out, because that is the signal the assumption was violated.
//
// Prefer a pure ranker whenever the benchmark admits one; reach for this only
// when execution is the point.
type Code struct {
	Timeout    time.Duration // per-candidate sandbox timeout; 0 means the 3s default
	CPUSeconds int           // per-candidate CPU limit; 0 means the 3s default
	MemoryMB   int           // per-candidate memory limit; 0 means the 256MB default
}

const (
	codeTestsBegin = "### CODE_TESTS_BEGIN ###" // marks the start of the embedded test block in a prompt
	codeTestsEnd   = "### CODE_TESTS_END ###"   // marks the end of the embedded test block in a prompt
)

// codeTestBlockRe extracts everything between the test markers.
var codeTestBlockRe = regexp.MustCompile(
	`(?s)` + regexp.QuoteMeta(codeTestsBegin) + `(.*?)` + regexp.QuoteMeta(codeTestsEnd),
)

// Name identifies this ranker as "code" for logging.
func (Code) Name() string { return "code" }

// Rank executes each candidate against the prompt's embedded test block and
// ranks passing candidates first (see type doc above for the purity caveats).
func (c Code) Rank(prompt string, candidates []string) []int {
	n := len(candidates)
	idx := make([]int, n) // identity permutation, reordered in place below
	for i := range idx {
		idx[i] = i
	}

	tests := extractTestBlock(prompt) // the test code embedded in the prompt, or "" if none
	if tests == "" {
		// No tests → fall back to a pure tiebreak, so Rank stays well-defined
		// for a misconfigured prompt or a non-code dataset pointed here.
		sort.SliceStable(idx, func(i, j int) bool {
			a, b := idx[i], idx[j]
			if la, lb := len(candidates[a]), len(candidates[b]); la != lb {
				return la < lb
			}
			return candidates[a] < candidates[b]
		})
		return idx
	}

	timeout := c.Timeout // effective per-candidate wall-clock timeout, defaulted below
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	cpuSecs := c.CPUSeconds // effective per-candidate CPU-time limit, defaulted below
	if cpuSecs <= 0 {
		cpuSecs = 3
	}
	memMB := c.MemoryMB // effective per-candidate memory limit, defaulted below
	if memMB <= 0 {
		memMB = 256
	}

	// Each candidate gets its own independent budget. A single shared context
	// across all candidates made the outcome order-dependent: an early slow
	// candidate ate the shared deadline, so a later candidate could be marked
	// failed purely because of what ran before it, and nodes that scheduled the
	// work differently disagreed.
	passed := make([]bool, n) // passed[i] = whether candidates[i] passed the embedded tests
	for i, cand := range candidates {
		ctx, cancel := context.WithTimeout(context.Background(), timeout+time.Second) // one fresh deadline per candidate
		res := sandbox.RunPython(ctx, sandbox.Config{
			Code:       cand + "\n\n" + tests + "\n",
			Timeout:    timeout,
			CPUSeconds: cpuSecs,
			MemoryMB:   memMB,
		})
		cancel()
		passed[i] = res.Passed
		if res.TimedOut {
			log.Printf("validator[code]: candidate %d hit the %v timeout — this ranking "+
				"may not reproduce on another node", i, timeout)
		}
	}

	sort.SliceStable(idx, func(i, j int) bool {
		a, b := idx[i], idx[j]
		if passed[a] != passed[b] {
			return passed[a]
		}
		if la, lb := len(candidates[a]), len(candidates[b]); la != lb {
			return la < lb
		}
		return candidates[a] < candidates[b]
	})
	return idx
}

// extractTestBlock returns the contents between the test markers, or "".
func extractTestBlock(prompt string) string {
	m := codeTestBlockRe.FindStringSubmatch(prompt) // [full match, captured group] if found
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

// CodeTestMarkers returns the delimiters datasets use to embed test code in a
// prompt, so this validator can find it again.
func CodeTestMarkers() (begin, end string) { return codeTestsBegin, codeTestsEnd }
