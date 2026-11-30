// Package numeric provides pure, deterministic extraction and comparison of
// the final numeric answer in a piece of text. It is a leaf package (stdlib
// only) so both the validator (in-protocol ranking) and the benchmark scorer
// (offline grading) can share one canonicalisation without an import cycle.
//
// Used for math benchmarks (GSM8K, MATH): the in-protocol BFT signal is
// self-consistency on the extracted number, and the offline metric is exact
// match of that number against the gold.
package numeric

import (
	"regexp"
	"strconv"
	"strings"
)

// numberRe matches an optionally-signed integer or decimal, allowing thousands
// separators (1,234) and a leading currency/space. The last match in a string
// is taken as the final answer (standard GSM8K-style extraction).
var numberRe = regexp.MustCompile(`-?\d[\d,]*\.?\d*`)

// Final returns the canonical form of the last number in s, or ok=false when
// s contains no number. Canonical form strips commas and trailing zeros so
// "1,234.0", "1234", and "1234.00" all canonicalise to "1234".
func Final(s string) (string, bool) {
	// A gold answer may be the GSM8K "#### 42" tail — take the part after it.
	if i := strings.LastIndex(s, "####"); i >= 0 {
		s = s[i+4:]
	}
	matches := numberRe.FindAllString(s, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		if c, ok := canonical(matches[i]); ok {
			return c, true
		}
	}
	return "", false
}

// canonical normalises a single numeric token. Returns ok=false for tokens
// that are punctuation-only (e.g. a bare "-" or ".").
func canonical(tok string) (string, bool) {
	tok = strings.ReplaceAll(tok, ",", "")
	tok = strings.TrimSuffix(tok, ".")
	f, err := strconv.ParseFloat(tok, 64)
	if err != nil {
		return "", false
	}
	// %g drops insignificant trailing zeros; integers print without a point.
	return strconv.FormatFloat(f, 'g', -1, 64), true
}

// Equal reports whether a and b contain the same final number.
func Equal(a, b string) bool {
	ca, oka := Final(a)
	cb, okb := Final(b)
	return oka && okb && ca == cb
}
