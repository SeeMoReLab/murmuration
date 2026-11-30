package squad

import (
	"encoding/json"
	"fmt"
	"os"
)

// Sample is one SQuAD question with its passage and gold answer set.
// A question can have multiple gold answers (SQuAD provides several
// crowd-worker answers per dev-set question); EM / F1 take the max
// over them.
type Sample struct {
	ID          string
	Title       string
	Passage     string
	Question    string
	GoldAnswers []string
}

// LoadJSON reads a SQuAD v1.1 / v2.0 JSON file and returns every sample
// in document order. The file format is:
//
//	{ "data": [
//	    { "title": "...", "paragraphs": [
//	      { "context": "...", "qas": [
//	        { "id": "...", "question": "...",
//	          "answers": [{ "text": "..." }, ...] } ] } ] } ] }
//
// Unanswerable v2.0 questions (empty answers) are returned with an empty
// GoldAnswers slice — the benchmark runner can decide how to score them.
func LoadJSON(path string) ([]Sample, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read squad file: %w", err)
	}
	var doc struct {
		Data []struct {
			Title      string `json:"title"`
			Paragraphs []struct {
				Context string `json:"context"`
				QAS     []struct {
					ID       string `json:"id"`
					Question string `json:"question"`
					Answers  []struct {
						Text string `json:"text"`
					} `json:"answers"`
				} `json:"qas"`
			} `json:"paragraphs"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse squad json: %w", err)
	}
	var out []Sample
	for _, d := range doc.Data {
		for _, p := range d.Paragraphs {
			for _, qa := range p.QAS {
				golds := make([]string, 0, len(qa.Answers))
				for _, a := range qa.Answers {
					golds = append(golds, a.Text)
				}
				out = append(out, Sample{
					ID:          qa.ID,
					Title:       d.Title,
					Passage:     p.Context,
					Question:    qa.Question,
					GoldAnswers: golds,
				})
			}
		}
	}
	return out, nil
}
