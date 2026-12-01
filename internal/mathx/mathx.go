// Package mathx provides pure, deterministic extraction and comparison of the
// final answer to a MATH-style problem. Answers are LaTeX expressions, usually
// wrapped in \boxed{...}; comparison normalises common LaTeX forms and treats
// numerically-equal answers (e.g. \frac{1}{2} and 0.5) as equal.
//
// Leaf package (stdlib + internal/numeric only) so both the validator
// (in-protocol ranking) and the benchmark scorer (offline grading) can share
// one canonicalisation without an import cycle.
package mathx

import (
	"regexp"
	"strconv"
	"strings"

	"murmuration/internal/numeric"
)

var (
	fracRe = regexp.MustCompile(`\\frac\{([^{}]*)\}\{([^{}]*)\}`)
	textRe = regexp.MustCompile(`\\text\{[^{}]*\}`)
	// thousands separator only: a comma followed by exactly three digits at a
	// boundary. Leaves tuple commas like (3,4) intact.
	commaNum = regexp.MustCompile(`(\d),(\d{3})\b`)
)

// Answer extracts the final answer from s: the content of the last \boxed{...}
// if present, otherwise the last plain number (GSM8K-style fallback). The
// result is normalised; ok is false when nothing answer-like is found.
func Answer(s string) (string, bool) {
	if boxed, ok := lastBoxed(s); ok {
		return Normalize(boxed), true
	}
	if n, ok := numeric.Final(s); ok {
		return n, true
	}
	return "", false
}

// lastBoxed returns the brace-balanced content of the last \boxed{...} in s.
func lastBoxed(s string) (string, bool) {
	const key = `\boxed{`
	idx := strings.LastIndex(s, key)
	if idx < 0 {
		return "", false
	}
	depth := 1
	var b strings.Builder
	for i := idx + len(key); i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return b.String(), true
			}
		}
		b.WriteByte(s[i])
	}
	return "", false // unbalanced
}

// Normalize canonicalises a single LaTeX answer expression deterministically:
// drops \left/\right and spacing macros, unifies \dfrac/\tfrac → \frac,
// rewrites \frac{a}{b} → a/b, strips units/markup, and removes whitespace.
func Normalize(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, `\left`, "")
	s = strings.ReplaceAll(s, `\right`, "")
	s = strings.ReplaceAll(s, `\dfrac`, `\frac`)
	s = strings.ReplaceAll(s, `\tfrac`, `\frac`)
	s = textRe.ReplaceAllString(s, "")
	for fracRe.MatchString(s) { // repeat for nested fractions
		s = fracRe.ReplaceAllString(s, "$1/$2")
	}
	for _, tok := range []string{`\!`, `\,`, `\;`, `\ `, `\$`, "~", "$", `\%`, "%", `\circ`, `^\circ`} {
		s = strings.ReplaceAll(s, tok, "")
	}
	for commaNum.MatchString(s) { // repeat for 1,000,000-style groups
		s = commaNum.ReplaceAllString(s, "$1$2")
	}
	s = strings.ReplaceAll(s, " ", "")
	s = strings.TrimSuffix(s, ".")
	s = strings.TrimPrefix(s, "+")
	return s
}

// Key returns a canonical clustering key that merges numerically-equal answers
// ("num:0.5" for both 1/2 and 0.5) and falls back to the normalised string
// ("str:x+1") otherwise. ok is false when s has no extractable answer.
func Key(s string) (string, bool) {
	a, ok := Answer(s)
	if !ok {
		return "", false
	}
	if f, ok := asFloat(a); ok {
		return "num:" + strconv.FormatFloat(f, 'g', -1, 64), true
	}
	return "str:" + a, true
}

// Equal reports whether a and b are the same MATH answer.
func Equal(a, b string) bool {
	ka, oka := Key(a)
	kb, okb := Key(b)
	return oka && okb && ka == kb
}

// asFloat parses a plain number or an integer/decimal a/b fraction.
func asFloat(s string) (float64, bool) {
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f, true
	}
	if i := strings.IndexByte(s, '/'); i > 0 {
		num, e1 := strconv.ParseFloat(s[:i], 64)
		den, e2 := strconv.ParseFloat(s[i+1:], 64)
		if e1 == nil && e2 == nil && den != 0 {
			return num / den, true
		}
	}
	return 0, false
}
