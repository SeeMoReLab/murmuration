// openai_compat.go covers every provider with the OpenAI-compatible chat
// completions API: Groq, OpenRouter, Ollama, OpenAI and vLLM servers.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type openAICompatClient struct {
	apiKey  string
	model   string
	baseURL string         // e.g. https://api.groq.com/openai/v1
	params  map[string]any // request fields besides model and messages (temperature, top_k, max_tokens, …)
}

// NewOpenAICompat is a client that sends params, or, with none, temperature
// 0.7 and max_tokens 1024 (the fixed values every node used to send).
func NewOpenAICompat(apiKey, model, baseURL string, params map[string]any) Client {
	if len(params) == 0 {
		params = map[string]any{"temperature": 0.7, "max_tokens": 1024}
	}
	return NewOpenAICompatRaw(apiKey, model, baseURL, params)
}

// NewOpenAICompatRaw is a client that sends params and nothing else: a field
// params leaves out takes the server's default. An empty apiKey sends no
// Authorization header.
func NewOpenAICompatRaw(apiKey, model, baseURL string, params map[string]any) Client {
	return &openAICompatClient{apiKey: apiKey, model: model, baseURL: baseURL, params: params}
}

// merged is base with over's fields on top.
func merged(base, over map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// httpClient keeps more idle connections per host than http.DefaultClient (2),
// so concurrent calls to one server reuse connections instead of opening one
// per call (a round trip each to a server in another region).
var httpClient = &http.Client{Transport: func() http.RoundTripper {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 1024
	return t
}()}

// ── OpenAI-compatible REST types ──────────────────────────────────────────────

type oaiMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type oaiResponse struct {
	Choices []struct {
		Message oaiMessage `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// ── Implementation ────────────────────────────────────────────────────────────

// Rate-limit retries: a call refused with HTTP 429 for a limit that frees up by itself (tokens or requests
// per minute, concurrent calls) is sent again, at most rateLimitMaxRetries times and while its ctx lasts,
// waiting the longer of what the server asks for and an exponential backoff, with jitter. Anything else
// fails at once, as before.
var (
	rateLimitBackoff    = 500 * time.Millisecond // first wait
	rateLimitBackoffMax = 8 * time.Second        // longest backoff
	rateLimitMaxRetries = 3                      // retries per call; the last refusal is returned after them
	rateLimitRetries    atomic.Int64             // retries sent, process-wide
)

// RateLimitRetries is how many calls were sent again after a rate-limit refusal (process-wide).
func RateLimitRetries() int64 { return rateLimitRetries.Load() }

// errRateLimited is a 429 refusal worth retrying; wait is the server's hint (0: none).
type errRateLimited struct {
	err  error
	wait time.Duration
}

func (e *errRateLimited) Error() string { return e.err.Error() }

func (c *openAICompatClient) Generate(ctx context.Context, prompt string) (string, error) {
	body, err := json.Marshal(merged(c.params, map[string]any{
		"model":    c.model,
		"messages": []oaiMessage{{Role: "user", Content: prompt}},
	}))
	if err != nil {
		return "", fmt.Errorf("openai-compat encode: %w", err)
	}
	backoff := rateLimitBackoff
	for retry := 0; ; retry++ {
		out, err := c.send(ctx, body)
		var rl *errRateLimited
		if !errors.As(err, &rl) || retry == rateLimitMaxRetries {
			return out, err
		}
		wait := max(rl.wait, backoff)
		wait += time.Duration(rand.Int64N(int64(wait)/2 + 1)) // jitter, so refused calls don't return together
		backoff = min(2*backoff, rateLimitBackoffMax)
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return "", rl.err // the refusal, as before; the round's deadline ended the retries
		case <-t.C:
		}
		rateLimitRetries.Add(1)
		log.Printf("[llm %s] rate limited, sent again after %v: %.120s", c.model, wait.Round(time.Millisecond), rl.err)
	}
}

// send is one call: the answer, or the error (an *errRateLimited for a refusal worth retrying).
func (c *openAICompatClient) send(ctx context.Context, body []byte) (string, error) {
	url := c.baseURL + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("openai-compat http: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("openai-compat: call cancelled while reading the response: %w", ctx.Err())
		}
		return "", fmt.Errorf("openai-compat read (HTTP %d): %w", resp.StatusCode, err)
	}
	var or oaiResponse
	if err := json.Unmarshal(raw, &or); err != nil {
		return "", fmt.Errorf("openai-compat decode (HTTP %d): %w", resp.StatusCode, err)
	}
	if or.Error != nil {
		err := fmt.Errorf("api error: %s", or.Error.Message)
		if retryableRateLimit(resp.StatusCode, or.Error.Message) {
			return "", &errRateLimited{err: err, wait: serverWait(resp.Header, or.Error.Message)}
		}
		return "", err
	}
	if resp.StatusCode >= 300 {
		err := fmt.Errorf("openai-compat: HTTP %d: %s", resp.StatusCode, string(raw))
		if retryableRateLimit(resp.StatusCode, string(raw)) {
			return "", &errRateLimited{err: err, wait: serverWait(resp.Header, string(raw))}
		}
		return "", err
	}
	if len(or.Choices) == 0 {
		return "", fmt.Errorf("openai-compat: empty response body=%s", string(raw))
	}
	return stripThinkingTags(or.Choices[0].Message.Content), nil
}

// retryableRateLimit: a 429 for a limit that frees up by itself. Not an exhausted balance, quota or spend
// limit (OpenAI's "reached its configured enforced spend limit"), and not a request larger than the limit
// itself: waiting fixes none of them.
func retryableRateLimit(status int, msg string) bool {
	if status != http.StatusTooManyRequests {
		return false
	}
	m := strings.ToLower(msg)
	for _, never := range []string{"insufficient", "quota", "spend limit", "billing", "request too large"} {
		if strings.Contains(m, never) {
			return false
		}
	}
	return true
}

// tryAgainIn matches a server's "try again in 4ms" / "try again in 1.5s".
var tryAgainIn = regexp.MustCompile(`(?i)try again in ([0-9.]+)\s*(ms|s)\b`)

// serverWait is how long the server asks the caller to wait: retry-after-ms, Retry-After (seconds), or
// "try again in …" in the message; 0 when it doesn't say.
func serverWait(h http.Header, msg string) time.Duration {
	if v, err := strconv.ParseFloat(h.Get("retry-after-ms"), 64); err == nil && v > 0 {
		return time.Duration(v * float64(time.Millisecond))
	}
	if v, err := strconv.ParseFloat(h.Get("Retry-After"), 64); err == nil && v > 0 {
		return time.Duration(v * float64(time.Second))
	}
	if m := tryAgainIn.FindStringSubmatch(msg); m != nil {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			if m[2] == "ms" {
				return time.Duration(v * float64(time.Millisecond))
			}
			return time.Duration(v * float64(time.Second))
		}
	}
	return 0
}

// stripThinkingTags removes the <think>…</think> blocks reasoning models emit
// before the answer, then trims. Both providers route through it so the same
// text yields the same bytes regardless of who generated it — the ranker's
// length tiebreak makes trailing whitespace a vote-changing difference.
func stripThinkingTags(s string) string {
	for {
		start := strings.Index(s, "<think>")
		if start == -1 {
			break
		}
		end := strings.Index(s, "</think>")
		if end == -1 {
			s = s[:start]
			break
		}
		s = s[:start] + s[end+len("</think>"):]
	}
	return strings.TrimSpace(s)
}
