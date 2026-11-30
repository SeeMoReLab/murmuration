// Package choice provides pure, deterministic extraction of a multiple-choice
// option letter (A, B, C, …) from free-form model output. Shared by the
// validator (in-protocol ranking) and the benchmark scorer (offline grading),
// so it is a leaf package (stdlib only) to avoid an import cycle.
package choice

import (
	"regexp"
	"strings"
)

var (
	// "the answer is (B)", "answer: c", "Answer - D"
	answerRe = regexp.MustCompile(`(?i)answer\s*(?:is|:|-|=)?\s*\(?([a-z])\)?`)
	// a parenthesised letter anywhere, e.g. "(C)"
	parenRe = regexp.MustCompile(`\(([A-Za-z])\)`)
	// a letter at the start of a line with a delimiter, e.g. "B) ...", "D."
	leadRe = regexp.MustCompile(`(?m)^\s*([A-Za-z])[).:\-]`)
	// a bare standalone letter token, e.g. just "B"
	loneRe = regexp.MustCompile(`(?i)(?:^|[\s*])([a-h])(?:$|[\s.*])`)
)

// Extract returns the chosen option letter (uppercase) from s, restricted to
// the first n options (A..). n <= 0 defaults to 8. Markers like "answer is X"
// win over a parenthesised letter, which wins over a line-leading letter, which
// wins over a bare letter. ok is false when no valid letter is found.
func Extract(s string, n int) (string, bool) {
	if n <= 0 {
		n = 8
	}
	maxLetter := byte('A' + n - 1)

	valid := func(letter byte) (string, bool) {
		up := letter
		if up >= 'a' && up <= 'z' {
			up -= 'a' - 'A'
		}
		if up >= 'A' && up <= maxLetter {
			return string(up), true
		}
		return "", false
	}

	// Prefer the LAST explicit "answer ..." marker (models often restate it).
	if m := answerRe.FindAllStringSubmatch(s, -1); len(m) > 0 {
		if up, ok := valid(m[len(m)-1][1][0]); ok {
			return up, true
		}
	}
	if m := parenRe.FindAllStringSubmatch(s, -1); len(m) > 0 {
		if up, ok := valid(m[len(m)-1][1][0]); ok {
			return up, true
		}
	}
	if m := leadRe.FindStringSubmatch(s); m != nil {
		if up, ok := valid(m[1][0]); ok {
			return up, true
		}
	}
	if m := loneRe.FindStringSubmatch(strings.TrimSpace(s)); m != nil {
		if up, ok := valid(m[1][0]); ok {
			return up, true
		}
	}
	return "", false
}

// Letter returns the option letter for a zero-based index (0 → "A"). Indices
// outside A–Z return "" rather than a stray rune: dataset loaders feed this
// straight from file data, and a silent non-letter would flow into gold answers
// and quietly never match anything.
func Letter(index int) string {
	if index < 0 || index > 25 {
		return ""
	}
	return string(rune('A' + index))
}

// optionLineRe matches a labelled option line like "A) ...", "B. ...", "C: ...".
var optionLineRe = regexp.MustCompile(`(?m)^\s*([A-H])[).:]`)

// CountOptions returns how many option labels (A, B, …) appear as line markers
// in prompt — i.e. the highest contiguous letter seen. Returns 0 when none are
// found, letting callers fall back to a default range.
func CountOptions(prompt string) int {
	max := 0
	for _, m := range optionLineRe.FindAllStringSubmatch(prompt, -1) {
		if idx := int(m[1][0]-'A') + 1; idx > max {
			max = idx
		}
	}
	return max
}
