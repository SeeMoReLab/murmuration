package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const geminiBaseURL = "https://generativelanguage.googleapis.com/v1beta/models"

type geminiClient struct {
	apiKey  string
	model   string
	baseURL string         // geminiBaseURL unless llm.base_url overrides it
	config  map[string]any // generationConfig
}

// NewGemini is a Gemini client whose generationConfig is built from params
// (geminiConfig); no params sends temperature 0.7 and maxOutputTokens 1024.
func NewGemini(apiKey, model, baseURL string, params map[string]any) Client {
	if len(params) == 0 {
		params = map[string]any{"temperature": 0.7, "max_tokens": 1024}
	}
	return &geminiClient{apiKey: apiKey, model: model, baseURL: baseOr(baseURL, geminiBaseURL), config: geminiConfig(params)}
}

// geminiConfig turns a node's params into
// Gemini's generationConfig: temperature, top_p, top_k, max_tokens, seed and
// stop under their Gemini names, thinking_level / thinking_budget into
// thinkingConfig; any other key (e.g. a camelCase Gemini field) as is.
func geminiConfig(params map[string]any) map[string]any {
	names := map[string]string{"top_p": "topP", "top_k": "topK", "max_tokens": "maxOutputTokens", "stop": "stopSequences"}
	thinking := map[string]string{"thinking_level": "thinkingLevel", "thinking_budget": "thinkingBudget"}
	out, think := map[string]any{}, map[string]any{}
	for k, v := range params {
		if t, ok := thinking[k]; ok {
			think[t] = v
		} else if n, ok := names[k]; ok {
			out[n] = v
		} else {
			out[k] = v
		}
	}
	if len(think) > 0 {
		out["thinkingConfig"] = think
	}
	return out
}

// ── Gemini REST types ─────────────────────────────────────────────────────────

type geminiRequest struct {
	Contents         []geminiContent `json:"contents"`
	GenerationConfig map[string]any  `json:"generationConfig,omitempty"`
}

type geminiContent struct {
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text    string `json:"text"`
	Thought bool   `json:"thought,omitempty"` // a thought summary, not the answer
}

type geminiResponse struct {
	Candidates []struct {
		Content geminiContent `json:"content"`
	} `json:"candidates"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// ── Implementation ────────────────────────────────────────────────────────────

func (g *geminiClient) Generate(ctx context.Context, prompt string) (string, error) {
	url := fmt.Sprintf("%s/%s:generateContent", g.baseURL, g.model)

	body, err := json.Marshal(geminiRequest{
		Contents:         []geminiContent{{Parts: []geminiPart{{Text: prompt}}}},
		GenerationConfig: g.config,
	})
	if err != nil {
		return "", fmt.Errorf("gemini encode: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", g.apiKey) // in a header, never in a URL an error could print

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", redactKey(fmt.Errorf("gemini http: %w", err), g.apiKey)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("gemini: call cancelled while reading the response: %w", ctx.Err())
		}
		return "", redactKey(fmt.Errorf("gemini read (HTTP %d): %w", resp.StatusCode, err), g.apiKey)
	}
	var gr geminiResponse
	if err := json.Unmarshal(raw, &gr); err != nil {
		return "", fmt.Errorf("gemini decode (HTTP %d): %w", resp.StatusCode, err)
	}
	if gr.Error != nil {
		return "", fmt.Errorf("gemini api error: %s", gr.Error.Message)
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("gemini: HTTP %d: %s", resp.StatusCode, string(raw))
	}
	if len(gr.Candidates) == 0 {
		return "", fmt.Errorf("gemini: empty response")
	}
	// The answer is every text part but thought summaries, in order.
	var answer strings.Builder
	for _, part := range gr.Candidates[0].Content.Parts {
		if !part.Thought {
			answer.WriteString(part.Text)
		}
	}
	if answer.Len() == 0 {
		return "", fmt.Errorf("gemini: empty response")
	}
	// Same normalization as the OpenAI-compatible client. Without it Gemini's
	// trailing newline makes an otherwise identical answer differ in length,
	// and the ranker's length tiebreak then turns agreement into a reject —
	// so VerificationProtocol consensus would depend on which provider led the round.
	return stripThinkingTags(answer.String()), nil
}

// redactKey replaces any occurrence of the API key in an error message with "REDACTED".
func redactKey(err error, key string) error {
	if key == "" {
		return err
	}
	return fmt.Errorf("%s", strings.ReplaceAll(err.Error(), key, "REDACTED"))
}
