package llm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
)

// cacheClient wraps a Client with an on-disk (modelID, prompt) → response
// cache. It decouples the expensive LLM-generation layer from the cheap
// consensus layer: re-running a benchmark — or iterating on validator /
// aggregation logic — replays cached generations instead of re-billing the
// provider, and makes runs reproducible.
//
// The key is sha256(modelID + 0x00 + prompt), so distinct models keep distinct
// entries. Caching freezes one response per pair, so give each node a distinct
// model when SelectionProtocol / RankingProtocol need candidate diversity — identical
// models share entries and stop disagreeing. Failures are never cached.
type cacheClient struct {
	inner   Client
	dir     string
	modelID string
}

// NewCache wraps inner so successful generations are persisted under dir.
// modelID namespaces the cache (e.g. "groq/llama-3.1-8b-instant").
func NewCache(inner Client, dir, modelID string) Client {
	_ = os.MkdirAll(dir, 0o755)
	return &cacheClient{inner: inner, dir: dir, modelID: modelID}
}

func (c *cacheClient) path(prompt string) string {
	h := sha256.Sum256([]byte(c.modelID + "\x00" + prompt))
	return filepath.Join(c.dir, hex.EncodeToString(h[:])+".txt")
}

func (c *cacheClient) Generate(ctx context.Context, prompt string) (string, error) {
	p := c.path(prompt)
	if data, err := os.ReadFile(p); err == nil {
		return string(data), nil
	}
	out, err := c.inner.Generate(ctx, prompt)
	if err != nil {
		return "", err // never cache failures
	}
	// Atomic write via a *unique* temp name: two concurrent rounds can ask the
	// same (model, prompt) — with -batch they routinely do — and a shared
	// "<key>.tmp" would have them truncating each other's file before the
	// rename, leaving a valid-looking but interleaved cache entry.
	tmp, terr := os.CreateTemp(c.dir, "tmp-*")
	if terr != nil {
		return out, nil // caching is best-effort
	}
	_, werr := tmp.WriteString(out)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		os.Remove(tmp.Name())
		return out, nil
	}
	if rerr := os.Rename(tmp.Name(), p); rerr != nil {
		os.Remove(tmp.Name())
	}
	return out, nil
}
