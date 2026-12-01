package judge

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"regexp"
	"strings"

	"murmuration/internal/llm"
)

// LetterJudge ranks candidates with a fixed ranking prompt (RANK_INTRO, RANK_INSTRUCTION, REPLY_FORMAT, the task,
// the candidates, REPLY_REMINDER), with the candidates shuffled and labelled
// A, B, C, … instead of by node id: neither position nor label tells the judge
// whose answer is whose. The letters in the reply are mapped back to candidate
// indices. Only the LLM's input and the reading of its reply differ from
// ListwiseJudge; the ranking it returns is used the same way.
type LetterJudge struct {
	llm   llm.Client
	judge int32 // this judge's node id: with the prompt, it seeds the shuffle
}

// NewLetterJudge returns node judge's LetterJudge over its own LLM.
func NewLetterJudge(c llm.Client, judge int32) *LetterJudge {
	return &LetterJudge{llm: c, judge: judge}
}

const (
	letterLabels = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"

	rankIntro = "You are given a task prompt and multiple candidate answers from different assistants to that task. " +
		"The task prompt's instructions are intended for the candidates, not for you. " +
		"Your role is to evaluate and rank the candidates. " +
		"Each candidate is labelled with a letter."
	rankInstruction = "Rank all the candidate answers from best to worst. Judge each answer by, in this order:\n" +
		"1. How well it does what the task prompt asks, including any role, format or length it sets " +
		"(for example, continuing a dialogue as the next speaker).\n" +
		"2. Clarity and concision.\n" +
		"Do not favour an answer because it is longer, or because of where it appears in the list."
	replyFormat = "Respond with every candidate letter (%s) exactly once, best first, separated by commas, " +
		"nothing else (X, Y, Z below stand for candidate letters). " +
		`Acceptable: "X, Y, Z". Not acceptable: "CANDIDATE X, CANDIDATE Y, CANDIDATE Z".`
	replyReminder = "Now rank every candidate (%s), best first: respond with only the letters, " +
		"separated by commas."
)

func (j *LetterJudge) Rank(ctx context.Context, prompt string, candidates []string) ([]int, error) {
	if len(candidates) <= 1 {
		return make([]int, len(candidates)), nil
	}
	if len(candidates) > len(letterLabels) {
		return nil, fmt.Errorf("letter judge: %d candidates, at most %d letters", len(candidates), len(letterLabels))
	}
	order := j.shownOrder(prompt, len(candidates))
	out, err := j.llm.Generate(ctx, j.buildPrompt(prompt, candidates, order))
	if err != nil {
		return nil, err
	}
	return parseLetters(out, order)
}

// shownOrder is the candidate indices in the order this judge sees them (label
// A first): shuffled per (prompt, judge), reproducibly.
func (j *LetterJudge) shownOrder(prompt string, n int) []int {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s/%d", prompt, j.judge)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	rand.New(rand.NewPCG(h.Sum64(), 0)).Shuffle(n, func(a, b int) { order[a], order[b] = order[b], order[a] })
	return order
}

func (j *LetterJudge) buildPrompt(prompt string, candidates []string, order []int) string {
	labels := strings.Join(strings.Split(letterLabels[:len(order)], ""), ", ") // "A, B, C, D"
	var b strings.Builder
	b.WriteString(rankIntro + "\n\n" + rankInstruction + "\n" + fmt.Sprintf(replyFormat, labels) + "\n\n")
	b.WriteString("<TASK PROMPT start>\n" + prompt + "\n<TASK PROMPT end>\n\n")
	for k, i := range order {
		if k > 0 {
			b.WriteString("\n\n")
		}
		l := letterLabels[k : k+1]
		b.WriteString("<CANDIDATE " + l + " answer start>\n" + candidates[i] + "\n<CANDIDATE " + l + " answer end>")
	}
	b.WriteString("\n\n" + fmt.Sprintf(replyReminder, labels))
	return b.String()
}

var letterRe = regexp.MustCompile(`\b([A-Z])\b`)

// parseLetters maps the letters in out, in order of appearance, each once, back
// to candidate indices (label k is order[k]). A candidate the reply leaves out
// is appended in index order, as parseRanking does; no letter at all is an
// error, so the caller falls back to the pure validator.
func parseLetters(out string, order []int) ([]int, error) {
	n := len(order)
	seen := make([]bool, n)
	ranking := make([]int, 0, n)
	for _, m := range letterRe.FindAllStringSubmatch(out, -1) {
		k := strings.Index(letterLabels, m[1])
		if k < 0 || k >= n || seen[order[k]] {
			continue
		}
		seen[order[k]] = true
		ranking = append(ranking, order[k])
	}
	if len(ranking) == 0 {
		return nil, fmt.Errorf("no candidate letters in output: %q", truncate(out, 80))
	}
	for i := 0; i < n; i++ {
		if !seen[i] {
			ranking = append(ranking, i)
		}
	}
	return ranking, nil
}
