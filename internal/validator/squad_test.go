package validator

import (
	"testing"

	"murmuration/internal/squad"
)

func TestSQuADRank_InPassageBeatsNotInPassage(t *testing.T) {
	passage := "Architects of the Eiffel Tower include Maurice Koechlin and Émile Nouguier."
	prompt := squad.BuildPrompt(passage, "Who designed the Eiffel Tower?")

	candidates := []string{
		"Maurice Koechlin and Émile Nouguier", // honest, in passage
		"Gustave Eiffel himself, alone",       // fabricated, NOT in passage
	}
	order := SQuAD{}.Rank(prompt, candidates)
	if order[0] != 0 {
		t.Errorf("expected in-passage candidate at rank 0, got order %v", order)
	}
}

func TestSQuADRank_ByzantineForgeryLoses(t *testing.T) {
	passage := "Photosynthesis converts light energy into chemical energy stored in glucose."
	prompt := squad.BuildPrompt(passage, "What does photosynthesis produce?")

	candidates := []string{
		"glucose",
		"glucose",
		"glucose",
		"byz-deadbeef", // byzantine fabricated answer
	}
	order := SQuAD{}.Rank(prompt, candidates)
	// The byzantine candidate must NOT win — it's not in the passage.
	if order[0] == 3 {
		t.Errorf("byzantine fabrication ranked first: order=%v", order)
	}
	// And it should sort last among 4, since the other three are in-passage
	// AND agree with each other.
	if order[3] != 3 {
		t.Errorf("byzantine fabrication should rank last, got order=%v", order)
	}
}

func TestSQuADRank_FallsBackWhenNoPassage(t *testing.T) {
	// No <passage> envelope → degrade to Scored-like agreement+length+lex.
	prompt := "What is 2+2?"
	candidates := []string{"4", "4", "byz-deadbeef"}
	order := SQuAD{}.Rank(prompt, candidates)
	// The byzantine answer is longer than "4" so length-desc would surface it
	// — but two "4"s agree with each other under jaccard, so agreement wins.
	if order[0] == 2 {
		t.Errorf("byzantine should not win the agreement vote: order=%v", order)
	}
}

func TestSQuADRank_BothInPassageUsesSecondaryScore(t *testing.T) {
	passage := "Alice met Bob at the cafe. Bob ordered coffee while Alice had tea."
	prompt := squad.BuildPrompt(passage, "What did Bob order?")

	candidates := []string{
		"coffee",
		"coffee",
		"tea", // also in passage, but disagrees with the cluster of two
	}
	order := SQuAD{}.Rank(prompt, candidates)
	if order[0] == 2 {
		t.Errorf("lone in-passage candidate should not beat agreeing cluster: order=%v", order)
	}
}
