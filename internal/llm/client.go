// Package llm provides a provider-agnostic LLM client interface.
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"murmuration/internal/config"
)

// Client is the interface every LLM provider implements. Only Generate is
// used by consensus — verification goes through the deterministic
// validator.Validator in internal/validator.
type Client interface {
	// Generate returns an answer for the given prompt.
	Generate(ctx context.Context, prompt string) (string, error)
}

// ForNode builds the client for one node, which is what every caller actually
// wants: it applies the mode-dependent mock rule in MockFor rather than leaving
// each harness to remember it. Errors only on a genuinely unusable provider
// (unknown name, missing API key) so a misconfigured deployment still fails
// loudly instead of quietly answering with a mock.
func ForNode(nodeCfg config.NodeConfig, mode config.ConsensusMode) (Client, error) {
	if IsMock(nodeCfg) {
		return MockForNode(nodeCfg, mode), nil
	}
	return New(nodeCfg.LLM)
}

// IsMock reports whether a node answers with the mock LLM: its llm.mock_llm
// flag is on, or its provider is "mock".
func IsMock(nodeCfg config.NodeConfig) bool {
	return nodeCfg.LLM.MockLLM || strings.EqualFold(nodeCfg.LLM.Provider, "mock")
}

// MockForNode returns the mock a node should use, and is the single definition
// of that rule. Callers substituting a mock for an unavailable provider must go
// through here too, so tagging and simulated latency apply uniformly.
//
// VerificationProtocol models a deterministic question, so every honest node
// must answer identically and the mock is keyed on the prompt alone.
// SelectionProtocol and RankingProtocol model questions where honest nodes
// legitimately differ, so each node's mock is keyed on its id as well. That
// second case is not a nicety: with every node returning the same string,
// candidate-diversity attacks (aggregation in particular) become silently
// unobservable, because announcing the "wrong" winner announces the same
// answer.
func MockForNode(nodeCfg config.NodeConfig, mode config.ConsensusMode) Client {
	var c Client
	if mode == config.ModeVerification {
		c = NewMock()
	} else {
		c = NewMockTagged(fmt.Sprintf("node-%d", nodeCfg.ID))
	}
	// Applied outside any cache, so a simulated-slow node stays slow on a hit.
	if nodeCfg.LLM.LatencyMs > 0 {
		c = WithLatency(c, time.Duration(nodeCfg.LLM.LatencyMs)*time.Millisecond)
	}
	return c
}

// New builds the correct Client from an LLMConfig. Prefer ForNode, which also
// handles the mock rule. When LLM_CACHE_DIR is set the client is wrapped in an
// on-disk (model, prompt) → response cache, so benchmark re-runs and
// consensus-logic iteration replay cached generations instead of re-billing.
func New(cfg config.LLMConfig) (Client, error) {
	c, err := newBase(cfg)
	if err != nil {
		return nil, err
	}
	if dir := os.Getenv("LLM_CACHE_DIR"); dir != "" {
		c = NewCache(c, dir, cacheModelID(cfg))
	}
	// Outside the cache, so a simulated-slow node stays slow on a cache hit.
	if cfg.LatencyMs > 0 {
		c = WithLatency(c, time.Duration(cfg.LatencyMs)*time.Millisecond)
	}
	return c, nil
}

// cacheModelID names a node's generations in the cache: provider/model, plus
// its params when it has any (encoding/json sorts map keys, so one set of
// params always gives one name), so nodes of one model with different
// sampling keep apart and a config without params keeps its old entries.
func cacheModelID(cfg config.LLMConfig) string {
	id := strings.ToLower(cfg.Provider) + "/" + cfg.Model
	if len(cfg.Params) > 0 {
		if p, err := json.Marshal(cfg.Params); err == nil {
			id += "?" + string(p)
		}
	}
	return id
}

// WithLatency returns c delayed by d on every call, for experiments that need
// reproducible per-node speed differences.
func WithLatency(c Client, d time.Duration) Client { return &slowClient{inner: c, delay: d} }

type slowClient struct {
	inner Client
	delay time.Duration
}

// Generate sleeps before delegating, but abandons the sleep if the caller gives
// up first — a proposer that closed its collection window cancels the context,
// and a simulated-slow node must react to that exactly as a real one does.
func (s *slowClient) Generate(ctx context.Context, prompt string) (string, error) {
	t := time.NewTimer(s.delay)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return s.inner.Generate(ctx, prompt)
}

// newBase builds the underlying provider client without caching.
func newBase(cfg config.LLMConfig) (Client, error) {
	switch strings.ToLower(cfg.Provider) {
	case "mock":
		return NewMock(), nil
	case "ollama":
		// Local OpenAI-compatible server; no API key required.
		return NewOpenAICompat("ollama", cfg.Model, baseOr(cfg.BaseURL, "http://localhost:11434/v1"), cfg.Params), nil
	case "vllm", "openai_compat":
		// A self-hosted vLLM server, or any other OpenAI-compatible endpoint,
		// anywhere the node can reach: base_url required, the key only with
		// api_key_env (a vLLM server started with --api-key). Sends params
		// alone (no default temperature or max_tokens).
		if cfg.BaseURL == "" {
			return nil, fmt.Errorf("%s provider needs llm.base_url (e.g. http://<host>:8000/v1)", cfg.Provider)
		}
		apiKey := ""
		if cfg.APIKeyEnv != "" {
			key, err := cfg.APIKey()
			if err != nil {
				return nil, err
			}
			apiKey = key
		}
		return NewOpenAICompatRaw(apiKey, cfg.Model, cfg.BaseURL, cfg.Params), nil
	}

	// Remaining providers require an API key.
	apiKey, err := cfg.APIKey()
	if err != nil {
		return nil, err
	}
	switch strings.ToLower(cfg.Provider) {
	case "gemini":
		return NewGemini(apiKey, cfg.Model, cfg.BaseURL, cfg.Params), nil
	case "groq":
		return NewOpenAICompat(apiKey, cfg.Model, baseOr(cfg.BaseURL, "https://api.groq.com/openai/v1"), cfg.Params), nil
	case "openrouter":
		return NewOpenAICompat(apiKey, cfg.Model, baseOr(cfg.BaseURL, "https://openrouter.ai/api/v1"), cfg.Params), nil
	case "openai":
		// Params alone: its reasoning models refuse temperature (except at
		// reasoning_effort none) and max_tokens (max_completion_tokens instead).
		return NewOpenAICompatRaw(apiKey, cfg.Model, baseOr(cfg.BaseURL, "https://api.openai.com/v1"), cfg.Params), nil
	case "deepseek":
		return NewOpenAICompatRaw(apiKey, cfg.Model, baseOr(cfg.BaseURL, "https://api.deepseek.com"), cfg.Params), nil
	case "qwen":
		// Alibaba Cloud Model Studio (DashScope), international endpoint; in
		// mainland China base_url https://dashscope.aliyuncs.com/compatible-mode/v1.
		return NewOpenAICompatRaw(apiKey, cfg.Model, baseOr(cfg.BaseURL, "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"), cfg.Params), nil
	default:
		return nil, fmt.Errorf("unknown LLM provider %q", cfg.Provider)
	}
}

// baseOr returns override when non-empty, else def.
func baseOr(override, def string) string {
	if override != "" {
		return override
	}
	return def
}
