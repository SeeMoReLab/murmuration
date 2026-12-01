package llm

import (
	"strings"

	"murmuration/internal/validator"
)

// The verification validator's LLM input (VERIFY_TEMPLATE): the task and the
// proposer's answer, which the validator's model reproduces if it is correct
// and corrects otherwise. What the validator does with the reply is the
// protocol's (internal/node), not this file's.

const (
	verifyHead = "You are given an original prompt and another assistant's response to that prompt.\n\n" +
		"Evaluate whether the assistant's response is correct.\n\n" +
		"- If the response is correct or substantially correct, reproduce it exactly as provided, without any modifications.\n" +
		"- If the response contains significant errors, provide a corrected answer.\n" +
		"- Output only the final answer, without explanations, evaluations, or additional commentary.\n\n" +
		"<original_prompt>\n"
	verifyMid  = "\n</original_prompt>\n\n<assistant_response>\n"
	verifyTail = "\n</assistant_response>"
)

// VerificationPrompt is VERIFY_TEMPLATE filled in with the task and the
// proposer's answer, cleaned (CleanAnswer).
func VerificationPrompt(task, answer string) string {
	return verifyHead + task + verifyMid + CleanAnswer(answer) + verifyTail
}

// VerifyTask is the task inside a VerificationPrompt, ok false for any other
// prompt. The mock LLMs answer the task itself, so an honest mock validator
// still agrees with an honest mock proposer.
func VerifyTask(prompt string) (task string, ok bool) {
	if !strings.HasPrefix(prompt, verifyHead) || !strings.HasSuffix(prompt, verifyTail) {
		return "", false
	}
	body := prompt[len(verifyHead) : len(prompt)-len(verifyTail)]
	i := strings.LastIndex(body, verifyMid)
	if i < 0 {
		return "", false
	}
	return body[:i], true
}

// CleanAnswer is validator.CleanAnswer: the
// answer without an echoed "Answer:" label or the quotes around it.
func CleanAnswer(text string) string { return validator.CleanAnswer(text) }
