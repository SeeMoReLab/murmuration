package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"murmuration/internal/pb"
)

func candRequest(typ string) *pb.ClientRequest {
	return &pb.ClientRequest{MsgType: "REQUEST", ClientId: "client-0", Timestamp: 1, Prompt: "write a sort", Type: typ}
}

// A candidate the attempt's deadline cuts keeps running and serves the next attempt — another proposer's here —
// with no second LLM call; once used, a later attempt asks the LLM again. Selection and ranking alike.
func TestCandidateOutlivesAttempt(t *testing.T) {
	for _, typ := range []string{"selection", "ranking"} {
		t.Run(typ, func(t *testing.T) {
			llm := &gatedLLM{}
			gate := make(chan struct{})
			llm.set(gate, nil)
			n := New(0, simConfig(), llm, nil, nil, nil, nil)
			m := candRequest(typ)

			c1 := n.claimCandidate(m, 1) // attempt 1, proposer 1
			ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel1()
			if _, err := c1.wait(ctx1); err == nil {
				t.Fatal("attempt 1: answer before its deadline")
			}
			c1.release()
			close(gate) // the call, still running, answers now

			c2 := n.claimCandidate(m, 2) // the next attempt, at proposer 2
			if !c2.carried {
				t.Fatal("attempt 2 did not take over attempt 1's call")
			}
			ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
			defer cancel2()
			if ans, err := c2.wait(ctx2); err != nil || ans != "42" {
				t.Fatalf("attempt 2: %q, %v", ans, err)
			}
			c2.use(2)
			if c := llm.calls.Load(); c != 1 {
				t.Fatalf("attempt 2 asked the LLM again: %d calls", c)
			}
			if n.CarriedCandidates() != 1 {
				t.Fatalf("carried = %d, want 1", n.CarriedCandidates())
			}

			c3 := n.claimCandidate(m, 2) // attempt 2 used it: attempt 3 asks afresh
			if c3.carried {
				t.Fatal("attempt 3 took over an answer attempt 2 used")
			}
			if ans, err := c3.wait(ctx2); err != nil || ans != "42" {
				t.Fatalf("attempt 3: %q, %v", ans, err)
			}
			c3.use(2)
			if c := llm.calls.Load(); c != 2 {
				t.Fatalf("attempt 3: %d calls, want 2", c)
			}
		})
	}
}

// An attempt that ends a moment after the next one asks hands its call over: the next attempt waits for it.
func TestCandidateHandover(t *testing.T) {
	llm := &gatedLLM{}
	gate := make(chan struct{})
	llm.set(gate, nil)
	n := New(0, simConfig(), llm, nil, nil, nil, nil)
	m := candRequest("selection")

	a := n.claimCandidate(m, 0) // attempt 1, still holding the call
	time.AfterFunc(50*time.Millisecond, a.release)
	b := n.claimCandidate(m, 0) // attempt 2 arrives first
	if !b.carried || b.g != a.g {
		t.Fatal("attempt 2 did not take over the call attempt 1 let go")
	}
	close(gate)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := b.wait(ctx); err != nil {
		t.Fatal(err)
	}
	b.use(0)
	if c := llm.calls.Load(); c != 1 {
		t.Fatalf("%d calls, want 1", c)
	}
}

// One answer never serves two attempts at once: while an attempt holds the call past the handover wait, another
// gets its own.
func TestCandidateHeldByOneAttempt(t *testing.T) {
	llm := &gatedLLM{}
	gate := make(chan struct{})
	llm.set(gate, nil)
	n := New(0, simConfig(), llm, nil, nil, nil, nil)
	m := candRequest("selection")

	a := n.claimCandidate(m, 1)
	b := n.claimCandidate(m, 2) // a concurrent attempt at another proposer
	if b.carried || b.g == a.g {
		t.Fatal("two attempts share one call")
	}
	close(gate)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := a.wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.wait(ctx); err != nil {
		t.Fatal(err)
	}
	a.use(1)
	b.use(2)
	if c := llm.calls.Load(); c != 2 {
		t.Fatalf("%d calls, want 2", c)
	}
}

// A failed call is not handed on, and a used one never again — even after a release.
func TestCandidateFailedCallNotReused(t *testing.T) {
	llm := &gatedLLM{}
	gate := make(chan struct{})
	llm.set(gate, errors.New("rate limited"))
	n := New(0, simConfig(), llm, nil, nil, nil, nil)
	m := candRequest("ranking")

	c1 := n.claimCandidate(m, 1)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel1()
	if _, err := c1.wait(ctx1); err == nil {
		t.Fatal("attempt 1 succeeded")
	}
	c1.release()
	close(gate) // the detached call now fails
	time.Sleep(20 * time.Millisecond)

	open := make(chan struct{})
	close(open)
	llm.set(open, nil)
	c2 := n.claimCandidate(m, 1)
	if c2.carried {
		t.Fatal("attempt 2 took over a failed call")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if ans, err := c2.wait(ctx2); err != nil || ans != "42" {
		t.Fatalf("attempt 2: %q, %v", ans, err)
	}
	c2.use(1)
	c2.release() // no-op after use
	if c3 := n.claimCandidate(m, 1); c3.carried {
		t.Fatal("a used answer was handed on after a release")
	}
}

// Verification candidates and Byzantine nodes keep the old, round-bound call.
func TestCandidatePoolScope(t *testing.T) {
	n := New(0, simConfig(), &gatedLLM{}, nil, nil, nil, nil)
	if n.claimCandidate(candRequest("verification"), 1) != nil {
		t.Fatal("verification pooled")
	}
	b := New(0, simConfig(), &gatedLLM{}, nil, &ByzantineConfig{Behavior: ByzantineSilent}, nil, nil)
	if b.claimCandidate(candRequest("selection"), 1) != nil {
		t.Fatal("a Byzantine node pooled")
	}
}
