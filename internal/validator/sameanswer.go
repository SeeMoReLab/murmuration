package validator

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

// SameAnswer and its helpers: whether two answers are the same answer whatever their format
// or length, by dataset. Not used by default — a verification validator
// accepts on Same's cleaned exact match — but kept as a hook: a Matcher can
// call SameAnswer to accept by this rule instead.

// The dataset groups.
var (
	numericSets = map[string]bool{"gsm8k": true, "math": true}
	choiceSets  = map[string]bool{"logiqa": true}
)

// SameAnswer reports whether a and b are the same answer for dataset:
//   - gsm8k / math: the same number (lenient: 15.00 = 15, \frac{1}{2} = 1/2), else the same lenient text;
//   - logiqa: the same option letter;
//   - else: one answer's words in order within the other's ("four" / "four teams"), never a number
//     inside another ("4" / "12–4"), and never when only one of them is negated
//     ("Rivera" / "the passage does not mention Rivera").
func SameAnswer(a, b, dataset string) bool {
	if numericSets[dataset] {
		return MatchNumber(a, b)
	}
	if choiceSets[dataset] {
		return MatchChoice(a, b)
	}
	return MatchText(a, b)
}

// MatchNumber is same_answer on gsm8k / math.
func MatchNumber(a, b string) bool {
	x, y := lenient(CleanAnswer(a)), lenient(CleanAnswer(b))
	nx, okx := number(x)
	ny, oky := number(y)
	if okx && oky {
		return math.Abs(nx-ny) <= 1e-6*math.Max(1, math.Abs(ny))
	}
	return x != "" && x == y
}

// MatchChoice is same_answer on logiqa: the same option letter, else the text rule.
func MatchChoice(a, b string) bool {
	if la, lb := optionLetter(a), optionLetter(b); la != "" && lb != "" {
		return la == lb
	}
	return MatchText(a, b)
}

// MatchText is same_answer on every other dataset.
func MatchText(a, b string) bool {
	if negation.MatchString(CleanAnswer(a)) != negation.MatchString(CleanAnswer(b)) {
		return false
	}
	x, y := answerWords(a), answerWords(b)
	if len(x) == 0 || len(y) == 0 {
		return false
	}
	short, long := x, y
	if len(short) > len(long) {
		short, long = long, short
	}
	for i := 0; i+len(short) <= len(long); i++ {
		if equalWords(long[i:i+len(short)], short) {
			return true
		}
	}
	return false
}

func equalWords(a, b []string) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var (
	negation   = regexp.MustCompile(`(?i)\b(?:not|no|never|none|cannot|unknown|unspecified)\b|n't\b`)
	texWrap    = regexp.MustCompile(`\\(?:boxed|text|mathrm|textbf)\{([^{}]*)\}`)
	texFrac    = regexp.MustCompile(`\\[dt]?frac\{([^{}]*)\}\{([^{}]*)\}`)
	texSpacing = regexp.MustCompile(`\\(?:left|right|,|!|;)`)
	leadingVar = regexp.MustCompile(`^\s*[a-zA-Z]\s*(?:=|\\in)\s*`)
	numberRe   = regexp.MustCompile(`^(-?\d+(?:\.\d+)?)(?:/(\d+(?:\.\d+)?))?$`)
	wordRe     = regexp.MustCompile(`\d+(?:[./–-]\d+)*|[\p{L}\p{N}]+`)
	optionRe   = regexp.MustCompile(`^\s*\(?([A-Ea-e])`)
)

// dropThousandsCommas removes a comma with a digit before it and three digits
// after it: 1,000 → 1000.
func dropThousandsCommas(s string) string {
	r := []rune(s)
	var b strings.Builder
	for i, c := range r {
		if c == ',' && i > 0 && i+3 < len(r) && unicode.IsDigit(r[i-1]) &&
			unicode.IsDigit(r[i+1]) && unicode.IsDigit(r[i+2]) && unicode.IsDigit(r[i+3]) {
			continue
		}
		b.WriteRune(c)
	}
	return b.String()
}

// normalize folds case, trailing period, spaces, 1,000 → 1000.
func normalize(text string) string {
	t := strings.TrimSpace(strings.TrimRight(strings.ToLower(strings.TrimSpace(text)), "."))
	return strings.Join(strings.Fields(dropThousandsCommas(t)), " ")
}

// lenient is normalize plus LaTeX ($, \boxed, \text,
// \frac{a}{b} → a/b), a leading "x =" / "x \in" dropped, & read as "and",
// punctuation (but . / - in numbers) and a / an / the removed — except an
// answer that is only the letter A, which stays "a" ("the" or "an" alone
// still drop).
func lenient(text string) string {
	t := strings.TrimSpace(text)
	t = texWrap.ReplaceAllString(t, "$1")
	t = texFrac.ReplaceAllString(t, "$1/$2")
	t = strings.ReplaceAll(texSpacing.ReplaceAllString(t, ""), "$", "")
	t = leadingVar.ReplaceAllString(t, "")
	t = strings.ReplaceAll(normalize(t), "&", " and ")
	r := []rune(t)
	out := make([]rune, len(r))
	for i, c := range r {
		keep := unicode.IsLetter(c) || unicode.IsDigit(c) || c == '_' || unicode.IsSpace(c) || c == '-' || c == '–'
		if c == '.' || c == '/' { // kept only between two digits
			keep = i > 0 && unicode.IsDigit(r[i-1]) && i+1 < len(r) && unicode.IsDigit(r[i+1])
		}
		if keep {
			out[i] = c
		} else {
			out[i] = ' '
		}
	}
	all := strings.Fields(string(out))
	var words []string
	for _, w := range all {
		if w != "a" && w != "an" && w != "the" {
			words = append(words, w)
		}
	}
	if len(words) == 0 && len(all) == 1 && all[0] == "a" { // the whole answer is the option letter A: keep it
		words = all
	}
	return strings.Join(words, " ")
}

// number is the value of text if it is one number (a fraction a/b included).
func number(text string) (float64, bool) {
	m := numberRe.FindStringSubmatch(strings.ReplaceAll(text, " ", ""))
	if m == nil {
		return 0, false
	}
	v, _ := strconv.ParseFloat(m[1], 64)
	if m[2] != "" {
		if d, _ := strconv.ParseFloat(m[2], 64); d != 0 {
			return v / d, true
		}
	}
	return v, true
}

// answerWords is the answer's words: lowercased, 1,000 → 1000, punctuation dropped
// but a number kept whole ("12–4", "3.5"), a / an / the dropped (unless the
// only word) and a plural s cut ("receivers" → "receiver").
func answerWords(text string) []string {
	words := wordRe.FindAllString(dropThousandsCommas(strings.ToLower(CleanAnswer(text))), -1)
	if len(words) > 1 {
		kept := words[:0:0]
		for _, w := range words {
			if w != "a" && w != "an" && w != "the" {
				kept = append(kept, w)
			}
		}
		words = kept
	}
	for i, w := range words {
		r := []rune(w)
		if isAlpha(r) && len(r) > 3 && strings.HasSuffix(w, "s") && !strings.HasSuffix(w, "ss") {
			words[i] = string(r[:len(r)-1])
		}
	}
	return words
}

func isAlpha(r []rune) bool {
	for _, c := range r {
		if !unicode.IsLetter(c) {
			return false
		}
	}
	return len(r) > 0
}

// optionLetter is the option letter an answer starts with ("C", "(C)", "C) …"),
// "" if none: the letter must be followed by ")", ".", ":", a space or the end.
func optionLetter(text string) string {
	t := CleanAnswer(text)
	m := optionRe.FindStringSubmatchIndex(t)
	if m == nil {
		return ""
	}
	rest := []rune(t[m[1]:])
	if len(rest) > 0 && !strings.ContainsRune(").:", rest[0]) && !unicode.IsSpace(rest[0]) {
		return ""
	}
	return strings.ToUpper(t[m[2]:m[3]])
}
