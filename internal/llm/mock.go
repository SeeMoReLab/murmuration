package llm

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"

	"murmuration/internal/squad"
)

// MockClient implements Client without calling any external API.
// It produces deterministic answers based on the prompt hash, making
// tests reproducible without API keys.
type MockClient struct {
	// tag, when non-empty, is mixed into the answer hash so two mocks with
	// different tags disagree on the same prompt.
	tag string
}

func NewMock() *MockClient {
	return &MockClient{}
}

// NewMockTagged returns a mock whose answers also depend on tag. Two mocks
// built with different tags produce different answers for the same prompt —
// used to model non-deterministic-solution questions (SelectionProtocol and
// RankingProtocol), where honest nodes legitimately disagree. A plain
// NewMock() (empty tag) keeps the prompt-only behaviour VerificationProtocol
// needs.
func NewMockTagged(tag string) *MockClient {
	return &MockClient{tag: tag}
}

func (m *MockClient) Generate(_ context.Context, prompt string) (string, error) {
	if _, ok := WrongAnswerTask(prompt); ok { // asked to lie: an answer no honest mock gives
		h := sha256.Sum256([]byte(m.tag + "\x00" + prompt))
		return fmt.Sprintf("mock-wrong-%x", h[:4]), nil
	}
	if task, ok := TwoAnswersTask(prompt); ok { // asked for two answers: its own, then one no honest mock gives
		own, err := m.Generate(context.Background(), task)
		if err != nil {
			return "", err
		}
		h := sha256.Sum256([]byte(m.tag + "\x00" + prompt))
		return fmt.Sprintf("%s\nmock-wrong-%x", own, h[:4]), nil
	}
	if task, ok := VerifyTask(prompt); ok { // a verification validator's input: answer the task itself
		prompt = task
	}
	if passage, question, ok := squad.ParsePrompt(prompt); ok {
		return m.squadSpan(passage, question), nil
	}
	seed := prompt
	if m.tag != "" {
		seed = m.tag + "\x00" + prompt
	}
	h := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("mock-answer-%x", h[:4]), nil
}

// squadSpan returns a deterministic span drawn from the passage. The
// span start is keyed on (tag, question), so:
//
//   - Untagged mocks (VerificationProtocol) return the same span on every
//     node → VerificationProtocol consensus reaches agreement.
//   - Tagged mocks (SelectionProtocol / RankingProtocol) return different
//     spans per tag, modelling honest disagreement on extractive QA, while every span
//     is still in the passage so the SQuAD validator's substring check
//     passes for honest nodes.
func (m *MockClient) squadSpan(passage, question string) string {
	words := strings.Fields(passage)
	if len(words) == 0 {
		return ""
	}
	seed := m.tag + "\x00" + question
	h := sha256.Sum256([]byte(seed))
	start := int(binary.BigEndian.Uint32(h[:4])) % len(words)
	if start < 0 {
		start += len(words)
	}
	end := start + 4
	if end > len(words) {
		end = len(words)
	}
	return strings.Join(words[start:end], " ")
}
