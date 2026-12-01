package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"murmuration/internal/pb"
)

// gatedLLM answers a call only once its gate is open (or fails it with err), counting calls.
type gatedLLM struct {
	mu    sync.Mutex
	gate  chan struct{}
	err   error
	calls atomic.Int32
}

func (l *gatedLLM) Generate(ctx context.Context, prompt string) (string, error) {
	l.calls.Add(1)
	l.mu.Lock()
	gate, err := l.gate, l.err
	l.mu.Unlock()
	select {
	case <-gate:
		if err != nil {
			return "", err
		}
		return "42", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (l *gatedLLM) set(gate chan struct{}, err error) {
	l.mu.Lock()
	l.gate, l.err = gate, err
	l.mu.Unlock()
}

func ownGenRequest() *pb.ClientRequest {
	return &pb.ClientRequest{MsgType: "REQUEST", ClientId: "client-0", Timestamp: 1, Prompt: "1+41?", Type: "verification"}
}

// An own-answer call the round's deadline cuts keeps running, and the next attempt takes it over: no second LLM
// call. Once proposed, a later attempt asks the LLM again.
func TestProposerAnswerOutlivesRound(t *testing.T) {
	llm := &gatedLLM{}
	gate := make(chan struct{})
	llm.set(gate, nil)
	n := New(0, simConfig(), llm, nil, nil, nil, nil)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel1()
	if _, _, err := n.proposerAnswer(ctx1, ownGenRequest(), 1); err == nil {
		t.Fatal("attempt 1: answer before its round's deadline")
	}
	close(gate)                        // the call, still running, answers now
	time.Sleep(250 * time.Millisecond) // finished, unproposed: this idle time is not carried generation

	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	ans, carried, err := n.proposerAnswer(ctx2, ownGenRequest(), 2)
	if err != nil || ans != "42" {
		t.Fatalf("attempt 2: %q, %v", ans, err)
	}
	if carried < 30*time.Millisecond || carried > 200*time.Millisecond {
		t.Fatalf("attempt 2 carried %v, want the call's own time (≥ 30 ms attempt 1 waited, not the idle time after)", carried)
	}
	if c := llm.calls.Load(); c != 1 {
		t.Fatalf("attempt 2 asked the LLM again: %d calls", c)
	}

	// attempt 2 proposed it: attempt 3 asks afresh
	if ans, carried, err := n.proposerAnswer(ctx2, ownGenRequest(), 3); err != nil || ans != "42" || carried != 0 {
		t.Fatalf("attempt 3: %q, carried %v, %v", ans, carried, err)
	}
	if c := llm.calls.Load(); c != 2 {
		t.Fatalf("attempt 3 took over a proposed answer: %d calls", c)
	}
}

// A call that failed is not handed on: the next attempt asks again.
func TestProposerAnswerFailedCallNotReused(t *testing.T) {
	llm := &gatedLLM{}
	gate := make(chan struct{})
	llm.set(gate, errors.New("rate limited"))
	n := New(0, simConfig(), llm, nil, nil, nil, nil)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel1()
	if _, _, err := n.proposerAnswer(ctx1, ownGenRequest(), 1); err == nil {
		t.Fatal("attempt 1 succeeded")
	}
	close(gate) // the detached call now fails
	time.Sleep(20 * time.Millisecond)

	open := make(chan struct{})
	close(open)
	llm.set(open, nil)
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if ans, _, err := n.proposerAnswer(ctx2, ownGenRequest(), 2); err != nil || ans != "42" {
		t.Fatalf("attempt 2: %q, %v", ans, err)
	}
	if c := llm.calls.Load(); c != 2 {
		t.Fatalf("attempt 2 did not ask again after a failed call: %d calls", c)
	}
}
