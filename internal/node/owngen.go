package node

import (
	"context"
	"fmt"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// A verification proposer's own answer generation outlives the attempt that started it. When the attempt's
// round timeout ends before the LLM has answered, the call keeps running, and the request's next attempt at
// this node — usually the very next visit of a relay chain, which forwards to the designated proposer first —
// takes it over instead of asking the LLM again from scratch. Only an answer never proposed is handed on: once an
// attempt has put it in an ACCEPT, the next attempt generates afresh, as before (after REJECTs, a fresh answer is
// what a retry is for). A node with a Byzantine configuration keeps the old path: its answers depend on the
// attempt.

// ownGeneration is one in-flight or finished own-answer call for a request.
type ownGeneration struct {
	done    chan struct{} // closed once answer and err are set
	started time.Time     // when the LLM call started
	ended   time.Time     // when it returned (set before done is closed)
	answer  string
	err     error
}

// ownLap is one lap of the relay chains round the N proposers: after a failed attempt here, the next visit of this
// node's relay chain to itself comes about this long later.
func (n *Node) ownLap() time.Duration {
	return time.Duration(len(n.cfg.Nodes)) * n.cfg.Consensus.RetryTimeout(config.ModeVerification)
}

// ownGenLimit is how long an own-answer call may run once detached from its round: one lap, so it can still be
// ready, or be taken over running, at the next own attempt.
func (n *Node) ownGenLimit() time.Duration {
	return n.ownLap()
}

// ownGenKeep is how long a finished call waits for the next attempt to take it: one lap and one relay visit.
func (n *Node) ownGenKeep() time.Duration {
	return n.ownLap() + n.cfg.Consensus.RetryTimeout(config.ModeVerification)
}

// proposerAnswer is generateProposerAnswer for a verification proposer, its call not cancelled with the round:
// it waits for the request's call already running (or finished, unproposed) from an earlier attempt, else starts
// one under the node's own context, and returns its answer, or ctx's error while the call keeps running for the
// next attempt. carried is how much of a taken-over call ran before this attempt started waiting for it — the
// part run so far, or the whole call if it had finished (0 for a call this attempt started): the call's full time
// is in genTimes, as for any call.
func (n *Node) proposerAnswer(ctx context.Context, req *pb.ClientRequest, attempt int32) (answer string, carried time.Duration, err error) {
	if n.getByzantine() != nil || n.proposerByzantine(attempt) != nil {
		answer, err = n.generateProposerAnswer(ctx, req, attempt)
		return answer, 0, err
	}
	waitFrom := time.Now() // when this attempt starts waiting for its answer
	key := RequestKey(req)
	var g *ownGeneration
	if v, ok := n.ownGens.Load(key); ok {
		g = v.(*ownGeneration)
		select {
		case <-g.done:
			if g.err != nil { // a failed call is not handed on: ask again
				n.ownGens.CompareAndDelete(key, g)
				g = nil
			}
		default:
		}
	}
	if g != nil {
		select {
		case <-g.done: // finished before this attempt: its whole call was carried
			carried = g.ended.Sub(g.started)
			nodeLog.Printf("[node %d] req %s attempt %d: taking over the own answer ready from an earlier attempt (call %v, ready %v ago)", n.id, key, attempt, carried.Round(time.Millisecond), waitFrom.Sub(g.ended).Round(time.Millisecond))
		default: // still running: the part run so far was carried
			carried = waitFrom.Sub(g.started)
			nodeLog.Printf("[node %d] req %s attempt %d: taking over the own answer still running from an earlier attempt (running %v)", n.id, key, attempt, carried.Round(time.Millisecond))
		}
	} else {
		g = &ownGeneration{done: make(chan struct{}), started: waitFrom}
		n.ownGens.Store(key, g)
		gctx, cancel := n.ownContext(n.ownGenLimit())
		go func() {
			defer cancel()
			g.answer, g.err = n.generateProposerAnswer(gctx, req, attempt)
			g.ended = time.Now()
			close(g.done)
			time.AfterFunc(n.ownGenKeep(), func() { n.ownGens.CompareAndDelete(key, g) }) // no next attempt came
		}()
	}
	select {
	case <-g.done:
		n.ownGens.CompareAndDelete(key, g) // proposed now (or failed): a later attempt generates afresh
		if g.err != nil {
			return "", carried, g.err
		}
		return g.answer, carried, nil
	case <-ctx.Done():
		return "", carried, fmt.Errorf("llm generate: own answer not ready when the round ended (%w); it keeps running for the next attempt here", ctx.Err())
	}
}
