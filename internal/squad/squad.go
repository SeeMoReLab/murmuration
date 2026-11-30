// Package squad provides SQuAD-specific helpers used by the validator,
// the dataset loader, and the benchmark runner: prompt format, text
// normalisation, span-in-passage checking, and EM / token-F1 scoring
// against gold answers.
//
// Every function in this file is a pure, deterministic function of its
// inputs. The validator package relies on this so honest nodes always
// produce the same Rank for the same (prompt, candidates) pair — which
// is the BFT safety requirement called out in CLAUDE.md.
package squad

import (
	"strings"
	"unicode"
)

// Prompt envelope tags. A SQuAD prompt looks like:
//
//	<system instructions>
//	<passage>…</passage>
//	<question>…</question>
//
// The system instructions tell the LLM to return a span. Honest validators
// don't trust the LLM — they parse the passage out and check the candidate
// answer is actually a substring of it.
const (
	passageOpen   = "<passage>"
	passageClose  = "</passage>"
	questionOpen  = "<question>"
	questionClose = "</question>"
)

// BuildPrompt formats a passage / question pair into the canonical envelope.
// LLMs see the whole prompt and are instructed to respond with a span.
func BuildPrompt(passage, question string) string {
	var b strings.Builder
	b.WriteString("Extract the answer to the question from the passage. ")
	b.WriteString("Respond with the shortest exact span of the passage that answers the question. ")
	b.WriteString("Do not add explanation or quotation marks.\n\n")
	b.WriteString(passageOpen)
	b.WriteString(passage)
	b.WriteString(passageClose)
	b.WriteString("\n")
	b.WriteString(questionOpen)
	b.WriteString(question)
	b.WriteString(questionClose)
	return b.String()
}

// ParsePrompt extracts the passage and question from an envelope produced
// by BuildPrompt. Returns ok=false when either tag is missing so callers
// fall through to non-SQuAD behaviour.
func ParsePrompt(prompt string) (passage, question string, ok bool) {
	p, ok1 := extract(prompt, passageOpen, passageClose)
	q, ok2 := extract(prompt, questionOpen, questionClose)
	if !ok1 || !ok2 {
		return "", "", false
	}
	return p, q, true
}

func extract(s, open, close string) (string, bool) {
	i := strings.Index(s, open)
	if i < 0 {
		return "", false
	}
	start := i + len(open)
	j := strings.Index(s[start:], close)
	if j < 0 {
		return "", false
	}
	return s[start : start+j], true
}

// Normalize applies the canonical SQuAD evaluator normalisation:
// lowercase, strip punctuation (mapped to space), drop articles
// (a / an / the), collapse whitespace. Matches the reference
// normalize_answer used by the SQuAD v1.1 evaluator.
func Normalize(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		} else {
			b.WriteRune(' ')
		}
	}
	tokens := strings.Fields(b.String())
	out := tokens[:0]
	for _, t := range tokens {
		if t == "a" || t == "an" || t == "the" {
			continue
		}
		out = append(out, t)
	}
	return strings.Join(out, " ")
}

// Tokens returns the tokens of Normalize(s); empty when s normalises to "".
func Tokens(s string) []string {
	n := Normalize(s)
	if n == "" {
		return nil
	}
	return strings.Split(n, " ")
}

// EM returns 1.0 when pred matches any gold answer exactly after Normalize,
// 0.0 otherwise — the SQuAD evaluator's exact_match metric.
func EM(pred string, golds []string) float64 {
	np := Normalize(pred)
	for _, g := range golds {
		if np == Normalize(g) {
			return 1.0
		}
	}
	return 0.0
}

// F1 returns the maximum token-F1 of pred against any gold answer — the
// SQuAD evaluator's f1_score metric. Token-F1 is the harmonic mean of
// precision and recall over the multiset of normalised tokens.
func F1(pred string, golds []string) float64 {
	pTokens := Tokens(pred)
	var best float64
	for _, g := range golds {
		score := tokenF1(pTokens, Tokens(g))
		if score > best {
			best = score
		}
	}
	return best
}

func tokenF1(pred, gold []string) float64 {
	if len(pred) == 0 && len(gold) == 0 {
		return 1.0
	}
	if len(pred) == 0 || len(gold) == 0 {
		return 0.0
	}
	goldCounts := make(map[string]int, len(gold))
	for _, t := range gold {
		goldCounts[t]++
	}
	common := 0
	for _, t := range pred {
		if goldCounts[t] > 0 {
			common++
			goldCounts[t]--
		}
	}
	if common == 0 {
		return 0.0
	}
	precision := float64(common) / float64(len(pred))
	recall := float64(common) / float64(len(gold))
	return 2 * precision * recall / (precision + recall)
}

// SpanInPassage reports whether the SQuAD-normalised form of answer is a
// substring of the SQuAD-normalised form of passage. Used by the SQuAD
// validator as a hard filter — any candidate not in the passage loses to
// any candidate that is. This is what catches byzantine fabrications
// without needing the gold answer.
func SpanInPassage(answer, passage string) bool {
	a := Normalize(answer)
	if a == "" {
		return false
	}
	return strings.Contains(Normalize(passage), a)
}
