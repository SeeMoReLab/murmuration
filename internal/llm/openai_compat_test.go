package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"murmuration/internal/config"

	"gopkg.in/yaml.v3"
)

// fakeServer answers every chat-completions call with answer, and keeps the
// last request's body and Authorization header.
func fakeServer(t *testing.T, status int, answer string) (*httptest.Server, *map[string]any, *string) {
	var body map[string]any
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("path %s", r.URL.Path)
		}
		auth = r.Header.Get("Authorization")
		body = nil
		json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(status)
		if status >= 300 {
			w.Write([]byte(`{"object":"error","message":"bad request"}`))
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": answer}}}})
	}))
	t.Cleanup(srv.Close)
	return srv, &body, &auth
}

// A vllm node sends its YAML params as is (nested ones too), and nothing else
// but model and messages; no api_key_env sends no key.
func TestVLLMSendsParams(t *testing.T) {
	srv, body, auth := fakeServer(t, 200, "<think>x</think> def f(): pass ")
	var cfg config.LLMConfig
	if err := yaml.Unmarshal([]byte(`
provider: vllm
model: qwen3-30b-a3b
base_url: `+srv.URL+`/v1
params:
  temperature: 0.7
  top_p: 0.8
  top_k: 20
  max_tokens: 8192
  chat_template_kwargs: {enable_thinking: false}
`), &cfg); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Generate(context.Background(), "write f")
	if err != nil {
		t.Fatal(err)
	}
	if got != "def f(): pass" {
		t.Fatalf("answer %q", got)
	}
	if *auth != "" {
		t.Fatalf("no key configured, sent Authorization %q", *auth)
	}
	want := `{"chat_template_kwargs":{"enable_thinking":false},"max_tokens":8192,"messages":[{"content":"write f","role":"user"}],"model":"qwen3-30b-a3b","temperature":0.7,"top_k":20,"top_p":0.8}`
	if b, _ := json.Marshal(*body); string(b) != want {
		t.Fatalf("body\n got %s\nwant %s", b, want)
	}
}

// A vllm node with api_key_env sends that key; one without base_url, or whose
// key variable is empty, is a startup error.
func TestVLLMKeyAndBaseURL(t *testing.T) {
	srv, _, auth := fakeServer(t, 200, "ok")
	t.Setenv("TEST_VLLM_KEY", "secret")
	c, err := New(config.LLMConfig{Provider: "vllm", Model: "m", BaseURL: srv.URL + "/v1", APIKeyEnv: "TEST_VLLM_KEY"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Generate(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	if *auth != "Bearer secret" {
		t.Fatalf("Authorization %q", *auth)
	}
	if _, err := New(config.LLMConfig{Provider: "vllm", Model: "m"}); err == nil {
		t.Fatal("vllm without base_url accepted")
	}
	if _, err := New(config.LLMConfig{Provider: "vllm", Model: "m", BaseURL: srv.URL, APIKeyEnv: "TEST_VLLM_UNSET"}); err == nil {
		t.Fatal("vllm with an unset key variable accepted")
	}
}

// A node sends exactly its params; with none, groq / openrouter / ollama send
// temperature 0.7 and max_tokens 1024, openai / deepseek / qwen nothing.
func TestProviderDefaults(t *testing.T) {
	srv, body, _ := fakeServer(t, 200, "ok")
	t.Setenv("TEST_KEY", "k")
	for _, tc := range []struct {
		provider string
		params   map[string]any
		want     map[string]any // fields besides model and messages
	}{
		{"groq", nil, map[string]any{"temperature": 0.7, "max_tokens": 1024.0}},
		{"groq", map[string]any{"temperature": 0.3}, map[string]any{"temperature": 0.3}},
		{"openai", map[string]any{"reasoning_effort": "low"}, map[string]any{"reasoning_effort": "low"}},
		{"openai", nil, map[string]any{}},
		{"deepseek", map[string]any{"max_tokens": 4096.0}, map[string]any{"max_tokens": 4096.0}},
		{"qwen", nil, map[string]any{}},
	} {
		c, err := New(config.LLMConfig{Provider: tc.provider, Model: "m", BaseURL: srv.URL + "/v1", APIKeyEnv: "TEST_KEY", Params: tc.params})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Generate(context.Background(), "p"); err != nil {
			t.Fatal(err)
		}
		delete(*body, "model")
		delete(*body, "messages")
		g, _ := json.Marshal(*body)
		w, _ := json.Marshal(tc.want)
		if string(g) != string(w) {
			t.Fatalf("%s %v: sent %s, want %s", tc.provider, tc.params, g, w)
		}
	}
}

// An HTTP error whose body isn't {"error": …} (vLLM's top-level message) is
// still an error, with the status.
func TestHTTPErrorStatus(t *testing.T) {
	srv, _, _ := fakeServer(t, 400, "")
	c := NewOpenAICompatRaw("", "m", srv.URL+"/v1", nil)
	_, err := c.Generate(context.Background(), "p")
	if err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Fatalf("err %v", err)
	}
}

// Nodes of one model with different params get different cache names; no
// params keeps the old name.
func TestCacheModelID(t *testing.T) {
	a := config.LLMConfig{Provider: "vllm", Model: "m", Params: map[string]any{"temperature": 0.7, "top_k": 20}}
	b := config.LLMConfig{Provider: "vllm", Model: "m", Params: map[string]any{"temperature": 1.0, "top_k": 20}}
	if cacheModelID(a) == cacheModelID(b) {
		t.Fatal("different params, one cache name")
	}
	if got := cacheModelID(config.LLMConfig{Provider: "Groq", Model: "m"}); got != "groq/m" {
		t.Fatalf("no params: %q", got)
	}
}

// A gemini node's params become its generationConfig, under Gemini's names
// (thinking_level in thinkingConfig); the key goes in a header, never the URL;
// the answer is every text part but thought summaries.
func TestGeminiParams(t *testing.T) {
	var body map[string]any
	var key, query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models/gemini-3-flash:generateContent" {
			t.Errorf("path %s", r.URL.Path)
		}
		key, query = r.Header.Get("x-goog-api-key"), r.URL.RawQuery
		body = nil
		json.NewDecoder(r.Body).Decode(&body)
		w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"plan","thought":true},{"text":"def f():"},{"text":" pass\n"}]}}]}`))
	}))
	defer srv.Close()
	t.Setenv("TEST_GEMINI_KEY", "gk")
	for _, tc := range []struct {
		params map[string]any
		want   string // generationConfig
	}{
		{nil, `{"maxOutputTokens":1024,"temperature":0.7}`},
		{map[string]any{"temperature": 1.0, "top_p": 0.9, "top_k": 40, "max_tokens": 8192, "thinking_level": "low"},
			`{"maxOutputTokens":8192,"temperature":1,"thinkingConfig":{"thinkingLevel":"low"},"topK":40,"topP":0.9}`},
	} {
		c, err := New(config.LLMConfig{Provider: "gemini", Model: "gemini-3-flash", BaseURL: srv.URL + "/models", APIKeyEnv: "TEST_GEMINI_KEY", Params: tc.params})
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Generate(context.Background(), "p")
		if err != nil {
			t.Fatal(err)
		}
		if got != "def f(): pass" {
			t.Fatalf("answer %q", got)
		}
		if key != "gk" || query != "" {
			t.Fatalf("key header %q, query %q", key, query)
		}
		if g, _ := json.Marshal(body["generationConfig"]); string(g) != tc.want {
			t.Fatalf("generationConfig %s, want %s", g, tc.want)
		}
	}
}

// openai_compat reaches any OpenAI-compatible endpoint: base_url required.
func TestOpenAICompatProvider(t *testing.T) {
	srv, body, _ := fakeServer(t, 200, "ok")
	if _, err := New(config.LLMConfig{Provider: "openai_compat", Model: "m"}); err == nil {
		t.Fatal("openai_compat without base_url accepted")
	}
	c, err := New(config.LLMConfig{Provider: "openai_compat", Model: "m", BaseURL: srv.URL + "/v1", Params: map[string]any{"seed": 7}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Generate(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	if (*body)["seed"] != 7.0 {
		t.Fatalf("body %v", *body)
	}
}

// limitServer refuses the first `refuse` calls with status and message, then answers "ok"; it counts calls.
func limitServer(t *testing.T, refuse int, status int, msg string, header map[string]string) (*httptest.Server, *int) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls <= refuse {
			for k, v := range header {
				w.Header().Set(k, v)
			}
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg}})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": "ok"}}}})
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

// fastBackoff shortens the rate-limit backoff for a test.
func fastBackoff(t *testing.T) {
	b, m := rateLimitBackoff, rateLimitBackoffMax
	rateLimitBackoff, rateLimitBackoffMax = time.Millisecond, 4*time.Millisecond
	t.Cleanup(func() { rateLimitBackoff, rateLimitBackoffMax = b, m })
}

// A 429 for a limit that frees up by itself (OpenAI tokens per minute, DeepSeek concurrency) is sent
// again until it succeeds.
func TestRateLimitRetried(t *testing.T) {
	fastBackoff(t)
	for _, msg := range []string{
		"Rate limit reached for gpt-6-luna in organization org-x on tokens per min (TPM): Limit 2000000, Used 2000000, Requested 117. Please try again in 4ms.",
		"Too many requests. Your current concurrency is 879, which exceeds your concurrency limit of 879 based on your remaining balance. Please top up your balance to restore your concurrency.",
	} {
		srv, calls := limitServer(t, 3, http.StatusTooManyRequests, msg, nil)
		before := RateLimitRetries()
		out, err := NewOpenAICompatRaw("k", "m", srv.URL+"/v1", nil).Generate(context.Background(), "p")
		if err != nil || out != "ok" || *calls != 4 || RateLimitRetries()-before != 3 {
			t.Fatalf("%.40s: out %q err %v calls %d retries %d", msg, out, err, *calls, RateLimitRetries()-before)
		}
	}
}

// At most rateLimitMaxRetries retries: a call refused once more after them returns the refusal.
func TestRateLimitRetryCap(t *testing.T) {
	fastBackoff(t)
	srv, calls := limitServer(t, rateLimitMaxRetries+1, http.StatusTooManyRequests, "Rate limit reached. Please try again in 1ms.", nil)
	_, err := NewOpenAICompatRaw("k", "m", srv.URL+"/v1", nil).Generate(context.Background(), "p")
	if err == nil || !strings.Contains(err.Error(), "Rate limit reached") || *calls != rateLimitMaxRetries+1 {
		t.Fatalf("err %v calls %d", err, *calls)
	}
}

// What waiting can't fix fails at once: an exhausted balance or quota, a request over the limit itself,
// and any other error status.
func TestRateLimitNotRetried(t *testing.T) {
	fastBackoff(t)
	for _, c := range []struct {
		status int
		msg    string
	}{
		{http.StatusTooManyRequests, "You exceeded your current quota, please check your plan and billing details."},
		{http.StatusTooManyRequests, "Request too large for gpt-6-luna in organization org-x on tokens per min (TPM): Limit 2000000, Requested 2100000."},
		{http.StatusTooManyRequests, "Your organization has reached its configured enforced spend limit. Update your limit at https://platform.openai.com/settings/organization/limits."},
		{http.StatusPaymentRequired, "Insufficient Balance"},
		{http.StatusTooManyRequests, "Insufficient Balance"},
		{http.StatusInternalServerError, "server error"},
	} {
		srv, calls := limitServer(t, 1, c.status, c.msg, nil)
		if _, err := NewOpenAICompatRaw("k", "m", srv.URL+"/v1", nil).Generate(context.Background(), "p"); err == nil || *calls != 1 {
			t.Fatalf("%d %.40s: err %v calls %d", c.status, c.msg, err, *calls)
		}
	}
}

// Retries end with the call's ctx; the refusal is returned as before.
func TestRateLimitStopsAtDeadline(t *testing.T) {
	fastBackoff(t)
	srv, calls := limitServer(t, 1<<30, http.StatusTooManyRequests, "Rate limit reached. Please try again in 1ms.", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	_, err := NewOpenAICompatRaw("k", "m", srv.URL+"/v1", nil).Generate(ctx, "p")
	if err == nil || !strings.Contains(err.Error(), "Rate limit reached") || *calls < 2 {
		t.Fatalf("err %v calls %d", err, *calls)
	}
}

// The server's wait: retry-after-ms, Retry-After seconds, or "try again in …" in the message.
func TestServerWait(t *testing.T) {
	h := http.Header{}
	if w := serverWait(h, "Please try again in 4ms."); w != 4*time.Millisecond {
		t.Fatal(w)
	}
	if w := serverWait(h, "Please try again in 1.5s."); w != 1500*time.Millisecond {
		t.Fatal(w)
	}
	if w := serverWait(h, "Too many requests."); w != 0 {
		t.Fatal(w)
	}
	h.Set("Retry-After", "2")
	if w := serverWait(h, "try again in 4ms"); w != 2*time.Second {
		t.Fatal(w)
	}
	h.Set("retry-after-ms", "250")
	if w := serverWait(h, ""); w != 250*time.Millisecond {
		t.Fatal(w)
	}
}
