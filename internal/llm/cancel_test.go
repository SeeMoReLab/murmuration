package llm

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A server that answers 200 at once and then keeps the connection alive with
// whitespace (DeepSeek does, for a slow non-streaming call): a call cancelled
// meanwhile reports the cancellation, not an empty-body decode error.
func TestCancelledCallReportsCancellation(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("\n"))
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	_, err := NewOpenAICompatRaw("", "m", srv.URL, nil).Generate(ctx, "task")
	if err == nil || !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "cancelled while reading") {
		t.Fatalf("err = %v, want the cancellation", err)
	}
}
