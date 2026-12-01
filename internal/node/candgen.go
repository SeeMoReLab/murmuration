package node

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// A selection or ranking candidate — a peer's answer to a PREPARE, or the proposer's own — outlives the attempt
// that asked for it. When the attempt ends before this node's LLM has answered, the call keeps running, and the
// request's next attempt — at the same proposer or another, this node a peer or the proposer — takes it over
// instead of asking the LLM again from scratch. An answer is used in one attempt only: once it is in a PREPARED
// this node sent, or in the proposer's own C, it is consumed, and a later attempt generates afresh. Only an answer
// no attempt used is handed on, and to one attempt at a time. A node with a Byzantine configuration keeps the old
// path (its answers depend on the attempt). Verification has its own (owngen.go, the proposer's answer only).

// candGeneration is one in-flight or finished candidate call for a request.
type candGeneration struct {
	done     chan struct{} // closed once answer and err are set
	started  time.Time     // when the LLM call started
	finished time.Time     // when it ended, once done
	answer   string
	err      error
	claimed  bool          // an attempt holds it (candPool.mu)
	consumed bool          // an attempt used it (candPool.mu)
	freed    chan struct{} // closed when the attempt holding it uses or releases it (candPool.mu)
}

// candHandoverWait is how long an attempt that finds the request's call held waits for the holder to let it go
// before it asks its LLM on its own: an attempt's end reaches this node a few ms after the next attempt may.
const candHandoverWait = time.Second

// candPool holds each request's candidate call while no attempt has used it.
type candPool struct {
	mu      sync.Mutex
	gens    map[string]*candGeneration // d_m → its call
	carried atomic.Int64               // attempts that took over a call an earlier attempt started
}

// candClaim is one attempt's hold on a candidate call: it uses the answer (use) or gives the call back (release).
type candClaim struct {
	n       *Node
	key     string // d_m
	m       *pb.ClientRequest
	g       *candGeneration
	waitAt  time.Time // when this attempt started waiting
	carried bool      // the call was started by an earlier attempt
	once    sync.Once
}

// candLap is one lap of the relay chains round the N proposers for mode: a request's attempts come at most this
// far apart.
func (n *Node) candLap(mode config.ConsensusMode) time.Duration {
	return time.Duration(len(n.cfg.Nodes)) * n.cfg.Consensus.RetryTimeout(mode)
}

// claimCandidate claims this node's honest candidate call for m for one attempt: one an earlier attempt started
// and never used (still running or ready), else a new call under the node's own context, bounded by one lap.
// proposer is the attempt's proposer (the call's telemetry). nil: no pooling — a Byzantine node, or verification.
func (n *Node) claimCandidate(m *pb.ClientRequest, proposer int32) *candClaim {
	mode := config.ConsensusMode(m.GetType())
	if n.getByzantine() != nil || (mode != config.ModeSelection && mode != config.ModeRanking) {
		return nil
	}
	key := string(ClientRequestDigest(m))
	c := &candClaim{n: n, key: key, m: m, waitAt: time.Now()}
	p := &n.cands
	handover := c.waitAt.Add(candHandoverWait) // until when a held call is waited for
	p.mu.Lock()
	for {
		g := p.gens[key]
		if g == nil || !g.claimed || !time.Now().Before(handover) {
			break
		}
		freed := g.freed // held by an attempt that may be ending: wait for it to let go
		p.mu.Unlock()
		select {
		case <-freed:
		case <-time.After(time.Until(handover)):
		}
		p.mu.Lock()
	}
	defer p.mu.Unlock()
	if p.gens == nil {
		p.gens = make(map[string]*candGeneration)
	}
	if g := p.gens[key]; g != nil && !g.claimed {
		select {
		case <-g.done:
			if g.err != nil { // a failed call is not handed on: ask again
				delete(p.gens, key)
				g = nil
			}
		default:
		}
		if g != nil {
			g.claimed, g.freed = true, make(chan struct{})
			c.g, c.carried = g, true
			p.carried.Add(1)
			nodeLog.Printf("[node %d] req %s: taking over the candidate an earlier attempt never used (started %v ago)",
				n.id, RequestKey(m), c.waitAt.Sub(g.started).Round(time.Millisecond))
			return c
		}
	}
	g := &candGeneration{done: make(chan struct{}), started: c.waitAt, claimed: true, freed: make(chan struct{})}
	if p.gens[key] == nil { // pooled; else another attempt holds the request's call: this one is unshared
		p.gens[key] = g
	}
	c.g = g
	lap := n.candLap(mode)
	gctx, cancel := n.ownContext(lap)
	go func() {
		defer cancel()
		ans, err := n.timedGenerateInput(gctx, m, proposer, m.Prompt)
		p.mu.Lock()
		g.answer, g.err, g.finished = ans, err, time.Now()
		p.mu.Unlock()
		close(g.done)
		if err == nil {
			nodeLog.Printf("[node %d] generated candidate for req %s: %q", n.id, RequestKey(m), truncate(ans, 80))
		}
		keep := lap + n.cfg.Consensus.RetryTimeout(mode) // no next attempt came: dropped
		time.AfterFunc(keep, func() {
			p.mu.Lock()
			if p.gens[key] == g && !g.claimed {
				delete(p.gens, key)
			}
			p.mu.Unlock()
		})
	}()
	return c
}

// wait returns the claimed call's answer, or ctx's error while the call keeps running.
func (c *candClaim) wait(ctx context.Context) (string, error) {
	select {
	case <-c.g.done:
		if c.g.err != nil {
			c.drop()
			return "", fmt.Errorf("llm generate: %w", c.g.err)
		}
		return c.g.answer, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// use marks the answer used by this attempt (a PREPARED sent, or the proposer's own candidate in C): no later
// attempt gets it. proposer's generation telemetry is this attempt's wait for it.
func (c *candClaim) use(proposer int32) {
	c.once.Do(func() {
		if c.carried {
			wait := time.Since(c.waitAt)
			if !c.g.finished.IsZero() && c.g.finished.Before(c.waitAt) {
				wait = 0 // ready before this attempt asked
			}
			c.n.genTimes.put(llmKey(RequestKey(c.m), proposer), LLMTiming{Ms: wait.Milliseconds(), Us: wait.Microseconds()})
		}
		p := &c.n.cands
		p.mu.Lock()
		c.g.consumed = true
		close(c.g.freed)
		if p.gens[c.key] == c.g {
			delete(p.gens, c.key)
		}
		p.mu.Unlock()
	})
}

// release gives the call back unused: the next attempt may take it over. A no-op after use.
func (c *candClaim) release() {
	c.once.Do(func() {
		p := &c.n.cands
		p.mu.Lock()
		defer p.mu.Unlock()
		c.g.claimed = false
		close(c.g.freed)
		if p.gens[c.key] != c.g {
			return // unshared, or dropped
		}
		select {
		case <-c.g.done:
			if c.g.err != nil || time.Since(c.g.finished) > c.n.candLap(config.ConsensusMode(c.m.GetType()))+c.n.cfg.Consensus.RetryTimeout(config.ConsensusMode(c.m.GetType())) {
				delete(p.gens, c.key)
				return
			}
		default:
			nodeLog.Printf("[node %d] req %s: attempt ended before this node's candidate — the call keeps running for the next attempt",
				c.n.id, RequestKey(c.m))
		}
	})
}

// drop removes a failed call from the pool.
func (c *candClaim) drop() {
	p := &c.n.cands
	p.mu.Lock()
	if p.gens[c.key] == c.g {
		delete(p.gens, c.key)
	}
	p.mu.Unlock()
}

// startOwnCandidate starts this selection/ranking proposer's own candidate for attempt in the background: its
// pooled call when honest (claim non-nil: the caller uses it if the answer goes into C, and releases it on
// return), else generateProposerAnswer under genCtx.
func (n *Node) startOwnCandidate(genCtx context.Context, req *pb.ClientRequest, attempt int32) (*background[string], *candClaim) {
	claim := n.claimCandidate(req, n.id)
	if claim == nil {
		return runInBackground(func() (string, error) { return n.generateProposerAnswer(genCtx, req, attempt) }), nil
	}
	return runInBackground(func() (string, error) { return claim.wait(genCtx) }), claim
}

// CarriedCandidates is how many attempts at this node took over a candidate call an earlier attempt never used.
func (n *Node) CarriedCandidates() int64 { return n.cands.carried.Load() }
