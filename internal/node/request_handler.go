package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
)

// The client REQUEST's handlers: Submit (the request sent to a proposer) and
// Broadcast (the same request sent to every node), with failure handling
// (paper §6) around them. The client sends its signed REQUEST to its
// designated proposer (the head of its preference list) and starts a timer t;
// if no verified reply arrives in time it broadcasts the same request to
// every node, once. From there the nodes drive it: each node forwards the
// request to the proposer heading its list for the client and starts its own
// timer t_retry (config.RetryTimeout, the paper's t_longer); when t_retry
// expires without a verified reply it moves the list on to the next proposer
// and forwards to it, and so on round the list, lap after lap, until a
// verified reply comes back (runRelayChain): the nodes keep trying until the
// request reaches consensus.
//
// A proposer never announces that a round failed — validators that do not
// accept send nothing, so neither does it — so a relay moves on only when
// t_retry expires, and only a reply whose proof verifies ends its chain early.
// Every honest relay that got the broadcast follows its list's head on the
// same schedule, and a commit rotates every list to the same proposer, so
// they all reach the same proposer, which coalesces their copies into one
// attempt.
//
// A proposer runs a request as one instance (p, n), in attempts a = 1, 2, …
// (submit): every copy that arrives while an attempt runs joins it, and a
// finished attempt's outcome is kept and handed to later copies. Only a visit
// of this node's own relay chain to itself — once per lap — starts the next
// attempt of a request whose last attempt failed, under the same n: the first
// copy to arrive during that visit, the relays' or its own, starts it. Never a
// second n for one request, and never two attempts in one visit.
//
// Every node answers only the proposer the client's list designates, from its
// own state: the head of its list — or, while its own relay chain gives that
// head t_retry, after waiting it out, the next one (awaitDesignated). So
// neither the client nor a Byzantine node picks the proposer.
//
// Once a round commits, every node rotates that client's list so the
// proposer that answered comes first (RotateToHead, preference.go), the
// same circular-queue update the client applies to its own copy.

// round is this node's latest attempt, as proposer, of one signed request —
// running, or finished and retained for later copies of the request.
type round struct {
	done    chan struct{}      // closed once resp/err are set
	resp    *pb.ClientResponse // the attempt's reply, shared by every copy
	err     error              // the attempt's error, shared likewise
	seq     int64              // n of the request's instance (p, n); 0 while nothing was sent
	attempt int32              // a, this attempt of (p, n)
	visit   int                // the visit of this node's own relay chain to itself that started or joined it; 0 if none
	next    *round             // the attempt this node started on its own when this one ended on f+1 REJECTs; set before done closes
	proof   []*pb.Reject       // a self-started attempt: the f+1 REJECTs of the previous one, attached to its first message
	invalid bool               // its REPLY claimed success but its COMMIT failed the outcome check (a ranking aggregation lie): it committed nothing; set before done closes
	selfRun int                // how many attempts of this request this node has started on its own so far, this one included
	epoch   uint64             // the stable epoch the attempt started under (the ES propose binds it to): memory.window keeps it while that epoch is in memory
	endedAt time.Time          // when the attempt finished; set before done closes
}

// relayChain is this node's forwarding of one broadcast request round the
// client's proposer list, shared by every copy of that broadcast.
type relayChain struct {
	target  int32              // the proposer the current visit gives t_retry: the first of this node's current list not in failed when the visit began (under requestState.mu)
	failed  map[int32]bool     // proposers whose t_retry expired for this request, this lap: the chain moves past them for this request only, never moving the client's list (under requestState.mu)
	visit   int                // targets forwarded to so far (under requestState.mu)
	pinned  bool               // a verified reply named an instance: the chain waits for its COMMIT and moves on no more (under requestState.mu)
	done    chan struct{}      // closed once resp is set
	resp    *pb.ClientResponse // the verified reply, or the failure after the whole list
	epoch   uint64             // the stable epoch when the chain ended: memory.window keeps it while that epoch is in memory; set before done closes
	endedAt time.Time          // when the chain ended; set before done closes
}

// requestState is this node's per-request bookkeeping, keyed by (c, τc): the
// rounds it leads as proposer and the relay chains it runs.
type requestState struct {
	mu       sync.Mutex
	rounds   map[string]*round       // RequestKey (c, τc) → the round this node led for it
	relays   map[string]*relayChain  // RequestKey (c, τc) → the chain forwarding it
	changed  chan struct{}           // closed and replaced whenever a chain advances, waking awaitDesignated
	rejected map[string][]*pb.Reject // RequestKey (c, τc) → the f+1 REJECTs its current attempt here just ended on (consumed by runRound)
	invalid  map[string]bool         // RequestKey (c, τc) → its current attempt here sent a COMMIT that failed the outcome check (consumed by runRound)
}

// noteRejectedEnd records that the attempt this node is running for key ended
// on the f+1 REJECTs rejects (recordReject), so runRound may start the next
// one at once, with them as its proof.
func (n *Node) noteRejectedEnd(key string, rejects []*pb.Reject) {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	if n.requests.rejected == nil {
		n.requests.rejected = make(map[string][]*pb.Reject)
	}
	n.requests.rejected[key] = rejects
}

// noteInvalidCommit records that the attempt this node is running for key
// sent a COMMIT that fails the outcome check every replica runs (a ranking
// aggregation lie): its REPLY claims success, but nothing committed, so the
// next visit of this node's relay chain to itself starts the next attempt.
func (n *Node) noteInvalidCommit(key string) {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	if n.requests.invalid == nil {
		n.requests.invalid = make(map[string]bool)
	}
	n.requests.invalid[key] = true
}

// invalidCommit reports whether the attempt running for key sent such a COMMIT.
func (n *Node) invalidCommit(key string) bool {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	return n.requests.invalid[key]
}

// signalChangedLocked wakes every awaitDesignated waiting on the current
// changed channel. Caller holds requests.mu.
func (f *requestState) signalChangedLocked() {
	if f.changed != nil {
		close(f.changed)
	}
	f.changed = make(chan struct{})
}

// retention is the least time a finished round or chain stays, answering
// later copies of its request: one t_retry per proposer on a list, plus one,
// so no relay chain that could still be forwarding the request outlives it
// (the longest type's t_retry: memory.go asks with no request in hand).
// It stays longer while the epoch it ran under is in memory (memory.window,
// memory.go). After that a committed request is refused as a duplicate
// (requestApplied).
func (n *Node) retention() time.Duration {
	return time.Duration(len(n.cfg.Nodes)+1) * n.cfg.Consensus.MaxRetryTimeout()
}

// Submit handles the REQUEST phase: client (or a relay) → proposer. The first
// copy of a request starts its round; every other copy — concurrent, or
// arriving after the round ended — gets that same round's outcome. A request
// is (c, τc) (RequestKey, paper §3.1), so a second request the client signs
// under the same τc is a copy too, and gets the first one's outcome. Only a
// new visit of this node's own relay chain to itself starts a new attempt
// (submit).
//
// The round runs under this node's own context, not under any caller's: a
// client whose timer t fired, or a relay that gives up (or cancels on
// purpose), leaves the round running for the copies still waiting on it. It
// is bounded by RoundTimeout, the vote grace and a second short of t_retry
// (the instance deadline): a relay's t_retry starts when it sends its copy,
// before the round starts here, and the reply and the COMMIT still have to
// travel. So an honest round has ended, and its reply arrived, before any
// honest relay moves on to the next proposer — it cannot commit alongside
// the next one's.
func (n *Node) Submit(ctx context.Context, req *pb.ClientRequest) (*pb.ClientResponse, error) {
	return n.submit(ctx, req)
}

// submit runs req as proposer. A copy starts the request's first attempt if it
// has none here, joins a running attempt, or gets the last attempt's stored
// outcome — except while this node's own relay chain is visiting itself: the
// first copy of a new visit starts attempt a+1 of a request whose attempt a
// failed, under the same n, so a request is one instance (p, n) however many
// laps it takes.
func (n *Node) submit(ctx context.Context, req *pb.ClientRequest) (*pb.ClientResponse, error) {
	// Only a request its client really signed, for a protocol that exists,
	// gets a round — and with it state kept for retention — so nobody can make
	// this node hold garbage requests. propose relies on both checks.
	if err := n.verifyClientSignature(req); err != nil {
		nodeLog.Printf("[node %d] REJECTED req %s: %v", n.id, RequestKey(req), err)
		n.logRequestReject(req, err)
		return &pb.ClientResponse{Success: false, Error: err.Error()}, nil
	}
	mode, err := config.ParseMode(req.Type) // the protocol this request runs
	if err != nil {
		n.logRequestReject(req, err)
		return &pb.ClientResponse{Success: false, Error: err.Error()}, nil
	}
	key := RequestKey(req)
	applied := n.requestApplied(req) // committed here already: no new attempt

	// Committed here and no round of it held (never this node's, or evicted):
	// answer with this node's own REPLY from the COMMIT it holds, not
	// "duplicate", so a retransmission still gets its result.
	if applied {
		n.requests.mu.Lock()
		_, held := n.requests.rounds[key]
		n.requests.mu.Unlock()
		if !held {
			resp, err := n.replicaReply(ctx, req)
			if err != nil {
				reason := fmt.Errorf("request %s already committed; no REPLY from its COMMIT: %w", key, err)
				n.logRequestReject(req, reason)
				return &pb.ClientResponse{Success: false, Error: reason.Error()}, nil
			}
			return resp, nil
		}
	}

	n.requests.mu.Lock()
	if n.requests.rounds == nil {
		n.requests.rounds = make(map[string]*round)
	}
	visit := n.ownVisitLocked(key) // this node's own relay chain's current visit to itself, 0 if none
	r, ok := n.requests.rounds[key]
	switch {
	case !ok:
		r = &round{done: make(chan struct{}), attempt: 1, visit: visit}
		n.requests.rounds[key] = r
		go n.runRound(key, r, req, mode)
	case !roundDone(r):
		nodeLog.Printf("[node %d] req %s: attempt %d is running here — joining it", n.id, key, r.attempt)
		if visit > 0 && r.visit == 0 {
			r.visit = visit // this visit's attempt is the running one: no second attempt in the same visit
		}
	case visit > 0 && visit != r.visit && (!r.resp.GetSuccess() || r.invalid) && !applied:
		next := &round{done: make(chan struct{}), seq: r.seq, attempt: r.attempt + 1, visit: visit} // the next attempt, same n
		if r.invalid {
			next.proof = n.commitRejectProof(r.seq, r.attempt) // the REJECTs of its COMMIT, if f+1 are in: replicas move on at once
		}
		nodeLog.Printf("[node %d] req %s: attempt %d failed and this node's relay chain is here again (visit %d) — starting attempt %d (seq %d)",
			n.id, key, r.attempt, visit, next.attempt, next.seq)
		r = next
		n.requests.rounds[key] = r
		go n.runRound(key, r, req, mode)
	default:
		nodeLog.Printf("[node %d] req %s already has a round here (attempt %d) — sharing its outcome", n.id, key, r.attempt)
	}
	n.requests.mu.Unlock()

	for {
		select {
		case <-r.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if r.next == nil {
			return r.resp, r.err
		}
		r = r.next // this node retried on its own: follow the next attempt
	}
}

// ownVisitLocked returns the visit of this node's own relay chain for key, if
// that chain is running and currently giving this node its t_retry; 0
// otherwise. requests.mu must be held.
func (n *Node) ownVisitLocked(key string) int {
	c := n.requests.relays[key]
	if c == nil || chainDone(c) || c.visit == 0 || c.target != n.id {
		return 0
	}
	return c.visit
}

// roundDone reports whether r has finished.
func roundDone(r *round) bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// ownContext is a context this node owns: done after d, or once the node is
// closed, whichever is first — so no round or relay chain outlives its node.
func (n *Node) ownContext(d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	go func() {
		select {
		case <-n.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// runRound runs r's attempt of req under protocol mode, retries on its own
// if f+1 nodes REJECTed it before any broadcast reached this node, then keeps
// it for retention, and while its epoch is in memory (memory.go).
func (n *Node) runRound(key string, r *round, req *pb.ClientRequest, mode config.ConsensusMode) {
	ctx, cancel := n.ownContext(n.cfg.Consensus.RoundTimeout(mode)) // the request type's node timeout bounds the whole round
	defer cancel()
	r.epoch = n.stableE() // propose binds the attempt to this epoch's ES
	n.noteAttemptStart(key, r.attempt)
	r.resp, r.seq = n.propose(ctx, req, mode, r.seq, r.attempt, r.proof)
	if r.resp != nil {
		r.resp.ProposerId = n.id
	}
	if !r.resp.GetSuccess() {
		n.noteAttemptError(key, r.attempt, r.resp.GetError())
	}

	// Retry on its own: an attempt that f+1 nodes REJECTed starts the next
	// one at once, under the same n — without waiting for the client's timer
	// and broadcast — with those REJECTs as its proof that the previous one
	// could not reach 2f+1 (prev_rejects). It goes on as long as no broadcast
	// has reached this node; once one has (a relay chain for the request runs
	// here), the attempt in progress is the last such retry, and from then on
	// new attempts follow the relay chain's visits (submit) — and for at most
	// consensus.max_self_retries attempts, after which it waits for the
	// broadcast.
	n.requests.mu.Lock()
	rejects := n.requests.rejected[key] // the f+1 REJECTs this attempt ended on, if it did
	delete(n.requests.rejected, key)
	r.invalid = n.requests.invalid[key]
	delete(n.requests.invalid, key)
	_, broadcast := n.requests.relays[key]
	if len(rejects) > 0 && !broadcast && r.selfRun < n.cfg.Consensus.SelfRetryLimit() &&
		!r.resp.GetSuccess() && r.seq != 0 && !n.requestApplied(req) && n.requests.rounds[key] == r {
		next := &round{done: make(chan struct{}), seq: r.seq, attempt: r.attempt + 1, proof: rejects, selfRun: r.selfRun + 1} // the next attempt, same n
		nodeLog.Printf("[node %d] req %s: attempt %d rejected by f+1 — retrying at once as attempt %d (seq %d)",
			n.id, key, r.attempt, next.attempt, next.seq)
		r.next = next
		n.requests.rounds[key] = next
		go n.runRound(key, next, req, mode)
	}
	n.requests.mu.Unlock()
	r.endedAt = time.Now()
	close(r.done)

	// Past retention, drop it if its epoch has left memory too; otherwise
	// forgetOutOfMemory drops it at a later stable epoch.
	time.AfterFunc(n.retention(), func() {
		stable := n.stableE()
		n.requests.mu.Lock()
		defer n.requests.mu.Unlock()
		if n.requests.rounds[key] == r && n.outOfMemory(r.epoch, r.endedAt, stable) {
			delete(n.requests.rounds, key)
		}
	})
}

// Broadcast handles a client's broadcast after its designated proposer did
// not answer in time (paper §6): start forwarding the request down the
// client's proposer list, or — for a copy of a request already being
// forwarded — wait on that chain. A repeated broadcast, the client's or a
// Byzantine node's replay of m, therefore never advances anything.
func (n *Node) Broadcast(ctx context.Context, req *pb.ClientRequest) (*pb.ClientResponse, error) {
	fail := func(format string, args ...any) (*pb.ClientResponse, error) {
		reason := fmt.Errorf(format, args...) // why this broadcast is not relayed
		n.logRequestReject(req, reason)
		return &pb.ClientResponse{Success: false, Error: reason.Error()}, nil
	}
	// Only requests the client really signed are relayed.
	if err := n.verifyClientSignature(req); err != nil {
		nodeLog.Printf("[node %d] BROADCAST rejected for req %s: %v", n.id, RequestKey(req), err)
		return fail("%v", err)
	}
	if _, err := config.ParseMode(req.Type); err != nil {
		return fail("%v", err)
	}
	order := n.PreferenceOrder(req.ClientId) // this node's current proposer list for the client
	if len(order) == 0 {
		return fail("no preference list for client %q", req.ClientId)
	}
	key := RequestKey(req)

	n.requests.mu.Lock()
	if n.requests.relays == nil {
		n.requests.relays = make(map[string]*relayChain)
	}
	c, ok := n.requests.relays[key]
	if ok {
		nodeLog.Printf("[node %d] BROADCAST for req %s already being relayed — joining", n.id, key)
	} else {
		c = &relayChain{done: make(chan struct{})}
		n.requests.relays[key] = c
		nodeLog.Printf("[node %d] BROADCAST for req %s: relaying from the head of %v", n.id, key, order)
		go n.runRelayChain(key, c, req)
	}
	n.requests.mu.Unlock()

	select {
	case <-c.done:
		return c.resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// runRelayChain forwards req to the proposer heading this node's list for
// req's client, giving it t_retry; when t_retry expires without a verified
// reply, it moves this request on to the next proposer of the list it hasn't
// failed at (the list itself moves only on commits) and forwards there — lap
// after lap, until the request reaches consensus — and answers the client
// with this node's own REPLY, built from the COMMIT it holds (replicaReply),
// never with a proposer's REPLY passed on. It keeps the result for retention,
// and while its epoch is in memory (memory.go).
//
// Each visit reads the list as it is then, so every honest relay ends up on
// the same proposer even when the lists differed when the broadcast arrived
// (one node already rotated by a COMMIT the others still wait for): a commit
// rotates every list to the proposer that answered. A relay moves the list
// on whenever the proposer it waited on is still the client's current one
// here, so a proposer that commits the client's other requests but not this
// one is moved past too, and two chains of one client never move it twice.
// A visit to this node itself may start the request's next attempt here
// (submit).
//
// Each visit, and each COMMIT applied here while it runs:
//
//   - a COMMIT for req is applied here: the chain ends with this node's REPLY
//     built from it — or, if it can't be built, or req is applied here with
//     no instance of it held any more, with a failure: no proposer will run
//     req again, and the client broadcast to every node, so any node that
//     can answer does;
//   - this node took part in an instance of req but holds no COMMIT: it asks
//     the proposer, then its peers, for it once (pullCommits);
//   - otherwise it forwards req to the visit's proposer. A verified reply
//     proves that proposer's instance committed, so the chain stops moving
//     on: it waits for that instance's COMMIT, asking for it every
//     commitFetchEvery (awaitCommit), with no deadline. Anything else waits out
//     t_retry, then moves the list on.
func (n *Node) runRelayChain(key string, c *relayChain, req *pb.ClientRequest) {
	defer func() {
		stable := n.stableE()
		n.requests.mu.Lock()
		c.epoch, c.endedAt = stable, time.Now()
		close(c.done)
		n.requests.signalChangedLocked() // a waiter for a proposer this chain never reached can stop
		n.requests.mu.Unlock()
		// Past retention, drop it if its epoch has left memory too; otherwise
		// forgetOutOfMemory drops it at a later stable epoch.
		time.AfterFunc(n.retention(), func() {
			stable := n.stableE()
			n.requests.mu.Lock()
			defer n.requests.mu.Unlock()
			if n.requests.relays[key] == c && n.outOfMemory(c.epoch, c.endedAt, stable) {
				delete(n.requests.relays, key)
			}
		})
	}()
	chainCtx, endChain := context.WithCancel(context.Background()) // ends the COMMIT pulls with the chain
	defer endChain()

	tRetry := n.cfg.Consensus.RetryTimeout(config.ConsensusMode(req.Type)) // t_retry of the request's type
	pinned := false                                                        // a verified reply named an instance: wait for its COMMIT, move on no more
	for visit := 1; ; visit++ {
		order := n.PreferenceOrder(req.ClientId) // this node's list for the client now: its head is the client's current proposer
		if len(order) == 0 {
			c.resp = &pb.ClientResponse{Success: false, Error: fmt.Sprintf("no preference list for client %q", req.ClientId)}
			return
		}
		n.requests.mu.Lock()
		target := c.targetLocked(order)   // the proposer this visit gives t_retry: the first of the list that hasn't failed req
		c.visit, c.target = visit, target // target is now designated for req, as far as this node is concerned
		n.requests.signalChangedLocked()
		n.requests.mu.Unlock()

		if resp, end := n.answerFromCommit(req); end {
			c.resp = resp
			return
		}
		n.pullCommits(chainCtx, req, tRetry)

		timer := time.NewTimer(tRetry) // t_retry for this proposer
		fwdCtx, cancelFwd := n.ownContext(tRetry)
		replies := make(chan relayed, 1) // the forward's outcome
		go func() {
			resp, err := n.forward(fwdCtx, target, req)
			if err == nil {
				err = n.checkRelayedReply(resp, req)
			}
			replies <- relayed{resp, err}
		}()
		for moveOn := false; !moveOn; {
			committed := n.commitSignal() // closed by the next COMMIT applied here
			if resp, end := n.answerFromCommit(req); end {
				timer.Stop()
				cancelFwd()
				c.resp = resp
				return
			}
			expired := timer.C // t_retry; never once a verified reply pinned the chain
			if pinned {
				expired = nil
			}
			select {
			case <-committed:
			case r := <-replies:
				replies = nil
				if r.err != nil {
					nodeLog.Printf("[node %d] relay of req %s: no verified reply from proposer %d (%v) — next proposer when t_retry expires",
						n.id, key, target, r.err)
					continue
				}
				inst := instanceKey{r.resp.ProposerId, r.resp.SeqNum} // the instance the verified reply names
				nodeLog.Printf("[node %d] relay of req %s: verified reply from proposer %d (visit %d) for proposer %d seq %d — waiting for its COMMIT",
					n.id, key, target, visit, inst.proposer, inst.seq)
				pinned = true
				n.requests.mu.Lock()
				c.pinned = true
				n.requests.mu.Unlock()
				timer.Stop()
				go n.awaitCommit(chainCtx, inst, req)
			case <-expired:
				moveOn = true
			case <-n.stop:
				timer.Stop()
				cancelFwd()
				c.resp = &pb.ClientResponse{Success: false, Error: "relay node shut down"}
				return
			}
		}
		cancelFwd()
		n.requests.mu.Lock()
		if c.failed == nil {
			c.failed = make(map[int32]bool)
		}
		c.failed[target] = true // this request moves past target; the client's list stays as it is
		n.requests.signalChangedLocked()
		n.requests.mu.Unlock()
		nodeLog.Printf("[node %d] relay of req %s: t_retry for proposer %d expired — moving this request on", n.id, key, target)
	}
}

// targetLocked is the proposer c's next visit gives t_retry: the first of
// order whose t_retry has not expired for c's request this lap. Once every
// proposer has failed it, a new lap starts from the head. requestState.mu
// must be held.
func (c *relayChain) targetLocked(order []int32) int32 {
	for _, p := range order {
		if !c.failed[p] {
			return p
		}
	}
	c.failed = nil // every proposer failed the request: a new lap
	return order[0]
}

// designatedIn is the proposer a request is designated to, as far as this
// node can tell: the first of the client's list (order) not in failed, the
// proposers whose t_retry expired for the request this lap (empty with no
// relay chain: the head); the head once every proposer has failed it.
func designatedIn(order []int32, failed map[int32]bool) int32 {
	for _, p := range order {
		if !failed[p] {
			return p
		}
	}
	return order[0]
}

// relayed is one forward's outcome: the reply, and why it doesn't count (nil
// if it is a verified reply to the request).
type relayed struct {
	resp *pb.ClientResponse
	err  error
}

// commitFetchEvery is how often a relay holding a verified reply asks for the
// COMMIT of the instance it names (awaitCommit).
const commitFetchEvery = time.Second

// answerFromCommit is a relay's answer to req from what this node holds: its
// own REPLY built from the COMMIT applied here (replicaReply), or a failure if
// that can't be built, or if req is applied here with no instance of it held
// any more. end is false while neither holds — no COMMIT for req here, or
// this node's own instance of it is still before its COMMIT.
func (n *Node) answerFromCommit(req *pb.ClientRequest) (resp *pb.ClientResponse, end bool) {
	ctx, cancel := n.ownContext(n.cfg.Consensus.RetryTimeout(config.ConsensusMode(req.Type)))
	defer cancel()
	resp, err := n.replicaReply(ctx, req)
	switch {
	case err == nil:
		nodeLog.Printf("[node %d] relay of req %s: answering with its own REPLY from the COMMIT of proposer %d seq %d",
			n.id, RequestKey(req), resp.ProposerId, resp.SeqNum)
		return resp, true
	case !errors.Is(err, errNoCommit):
		nodeLog.Printf("[node %d] relay of req %s: %v — ending the chain", n.id, RequestKey(req), err)
		return &pb.ClientResponse{Success: false, Error: err.Error()}, true
	case n.requestApplied(req) && len(n.instancesOf(req)) == 0:
		err = fmt.Errorf("request %s already committed; its COMMIT is no longer held here", RequestKey(req))
		nodeLog.Printf("[node %d] relay of req %s: %v — ending the chain", n.id, RequestKey(req), err)
		return &pb.ClientResponse{Success: false, Error: err.Error()}, true
	}
	return nil, false
}

// pullCommits asks, once, for the COMMIT of every instance of req this node
// took part in but holds no COMMIT for — another proposer's: its own COMMIT is
// its own to send — the proposer first, then every other peer (fetchCommit).
// It runs in the background, for at most d.
func (n *Node) pullCommits(ctx context.Context, req *pb.ClientRequest, d time.Duration) {
	for _, inst := range n.instancesOf(req) {
		if inst.proposer == n.id || n.commitApplied(inst) {
			continue
		}
		go func(inst instanceKey) {
			fctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			n.fetchCommit(fctx, inst, req)
		}(inst)
	}
}

// awaitCommit asks for the COMMIT of instance inst — the proposer first, then
// every other peer (fetchCommit) — every commitFetchEvery, starting once the
// proposer has had time to send it (t_g after its REPLY, and a second), until
// this node holds it, ctx ends or the node closes. A COMMIT it gets is
// applied, which wakes the relay chain (commitSignal). Its own instance's
// COMMIT this node sends itself, so for that it only waits.
func (n *Node) awaitCommit(ctx context.Context, inst instanceKey, req *pb.ClientRequest) {
	wait := time.Duration(n.cfg.Consensus.VoteGraceMs)*time.Millisecond + time.Second // before the first ask
	for !n.commitApplied(inst) {
		select {
		case <-ctx.Done():
			return
		case <-n.stop:
			return
		case <-time.After(wait):
		}
		wait = commitFetchEvery
		if inst.proposer != n.id && !n.commitApplied(inst) {
			fctx, cancel := context.WithTimeout(ctx, requestFetchTimeout)
			n.fetchCommit(fctx, inst, req)
			cancel()
		}
	}
}

// errNoCommit means this node holds no COMMIT for the request.
var errNoCommit = errors.New("no COMMIT for the request held here")

// replicaReply builds and signs this node's own REPLY to m from the COMMIT
// applied here for it — ⟨REPLY, p, n, a, c, τc, s, E, r⟩σr, with the COMMIT's
// evidence (Q'_a, C, L, P_agg) attached (paper §6: a deliberate addition — the
// paper's REPLY comes from the proposer only). s is the candidate in C whose
// digest is d_s, or, on verification, the committed attempt's ACCEPT's answer
// — fetched first if missing (completeInstance). The reply is checked with
// CheckReplyProof before it is returned. errNoCommit if no COMMIT is held.
func (n *Node) replicaReply(ctx context.Context, m *pb.ClientRequest) (*pb.ClientResponse, error) {
	key, commit := n.appliedCommitFor(m)
	if commit == nil {
		return nil, errNoCommit
	}
	protocol, err := protocolOf(commit.MsgType, KindCommit)
	if err != nil {
		return nil, err
	}
	answer, ok := n.committedAnswer(key, commit, protocol)
	if !ok {
		n.completeInstance(ctx, key, attemptOf(commit.Attempt), protocol)
		if answer, ok = n.committedAnswer(key, commit, protocol); !ok {
			return nil, fmt.Errorf("request %s: committed at proposer %d seq %d, but its answer is not held here",
				RequestKey(m), key.proposer, key.seq)
		}
	}
	c := proto.Clone(commit).(*pb.CommitRequest) // the reply's evidence, apart from the stored COMMIT
	replier := n.id
	resp := &pb.ClientResponse{
		Success:    true,
		MsgType:    KindReply,
		Answer:     answer,
		SeqNum:     c.SeqNum,
		Attempt:    c.Attempt,
		ProposerId: c.ProposerId,
		ClientId:   m.ClientId,
		Timestamp:  m.Timestamp,
		Candidates: c.Candidates,
		Rankings:   c.Rankings,
		PAgg:       c.PAgg,
		ReplierId:  &replier,
	}
	if protocol != config.ModeRanking {
		resp.Accepted = c.Accepted // Q'_a
	}
	resp.ReplierSig = crypto.Sign(n.privKey, replySignedPayload(resp, c.ProposerId, protocol))
	if _, err := CheckReplyProof(resp, m, c.ProposerId, n.reg.Nodes, n.cfg.Consensus.Quorum, n.validator); err != nil {
		return nil, fmt.Errorf("own REPLY from the COMMIT of proposer %d seq %d does not verify: %w", key.proposer, key.seq, err)
	}
	return resp, nil
}

// committedAnswer is the answer commit certifies, whose digest is its d_s: the
// candidate in C (selection, ranking), or the answer of the committed
// attempt's ACCEPT in key's record (verification).
func (n *Node) committedAnswer(key instanceKey, commit *pb.CommitRequest, protocol config.ConsensusMode) (string, bool) {
	if protocol != config.ModeVerification {
		for _, cand := range commit.Candidates {
			if bytes.Equal(crypto.HashFields([]byte(cand.Answer)), commit.SolutionHash) {
				return cand.Answer, true
			}
		}
		return "", false
	}
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	rec := n.hist.recordLocked(key)
	if rec == nil {
		return "", false
	}
	if rec.answer != "" && bytes.Equal(crypto.HashFields([]byte(rec.answer)), commit.SolutionHash) { // kept without its ACCEPT
		return rec.answer, true
	}
	for _, acc := range ofAttempt(rec.ev.Accepts, attemptOf(commit.Attempt)) {
		if bytes.Equal(crypto.HashFields([]byte(acc.ProposedAnswer)), commit.SolutionHash) {
			return acc.ProposedAnswer, true
		}
	}
	return "", false
}

// awaitDesignated reports whether proposer p may run m, as far as this node
// can tell from its own state (paper §6: only the designated proposer runs a
// request, and every node follows the client's list itself): yes if p is the
// first of this node's list for m's client whose t_retry has not expired for m
// on this node's relay chain (designatedIn — with no chain, the list's head) —
// commits keep that list current — and otherwise no, except that it waits if
// p comes right after that proposer while this node's chain for m is giving it
// its t_retry: this node got the broadcast a little after the proposer's other
// relays did, and its chain moves m on to p when its timer expires — then yes,
// or no if the chain ends first (a verified reply) or turns elsewhere. Only m
// moves on: a relay timeout never moves the client's list (only a commit does),
// so the client's other requests stay with their proposer.
//
// A wait never outlasts the current t_retry, and ends early with ctx (the
// proposer giving up on this node).
func (n *Node) awaitDesignated(ctx context.Context, m *pb.ClientRequest, p int32) bool {
	key := RequestKey(m)
	for {
		n.requests.mu.Lock()
		if n.requests.changed == nil {
			n.requests.changed = make(chan struct{})
		}
		changed := n.requests.changed // closed on a chain's next step, a chain's end, or a list's rotation
		running, target := false, int32(0)
		var failed map[int32]bool // the proposers m moved past on this node's chain, this lap
		if c := n.requests.relays[key]; c != nil {
			failed = make(map[int32]bool, len(c.failed))
			for q := range c.failed {
				failed[q] = true
			}
			if !chainDone(c) && c.visit > 0 && !c.pinned {
				running, target = true, c.target
			}
		}
		n.requests.mu.Unlock()

		order := n.PreferenceOrder(m.ClientId) // read after changed: a rotation from here on wakes the wait
		if len(order) == 0 {
			return false
		}
		d := designatedIn(order, failed) // the proposer m is designated to here
		if d == p {
			return true
		}
		if !running || target != d || len(order) < 2 {
			return false
		}
		failed[d] = true // the proposer m moves on to when d's t_retry expires
		if designatedIn(order, failed) != p {
			return false
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return false
		}
	}
}

// chainDone reports whether c has ended.
func chainDone(c *relayChain) bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// broadcastSeen reports whether this node holds a client broadcast for m — a
// relay chain for it, running or retained. Only such a node can bring m back
// to a proposer, so only then may it accept an attempt with no REJECT proof
// (awaitAttempt, history.go).
func (n *Node) broadcastSeen(m *pb.ClientRequest) bool {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	_, ok := n.requests.relays[RequestKey(m)]
	return ok
}

// BroadcastSeenForTest reports whether this node holds a client broadcast for
// m (broadcastSeen). Production code must never use this.
func (n *Node) BroadcastSeenForTest(m *pb.ClientRequest) bool { return n.broadcastSeen(m) }

// RoundsHeldForTest reports how many rounds this node holds as proposer,
// running or retained. Production code must never use this.
func (n *Node) RoundsHeldForTest() int {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	return len(n.requests.rounds)
}

// ForgetRoundsForTest drops every round this node holds as proposer, as if
// retention had evicted them. Production code must never use this.
func (n *Node) ForgetRoundsForTest() {
	n.requests.mu.Lock()
	defer n.requests.mu.Unlock()
	n.requests.rounds = nil
}

// forward sends req to target as its proposer — this node's own Submit if
// target is itself.
func (n *Node) forward(ctx context.Context, target int32, req *pb.ClientRequest) (*pb.ClientResponse, error) {
	if target == n.id {
		return n.Submit(ctx, req)
	}
	peer, ok := n.peers[target]
	if !ok {
		return nil, fmt.Errorf("node %d not connected", target)
	}
	return peer.Submit(ctx, req)
}

// checkRelayedReply accepts a proposer's reply to req only if it is a success
// for this very request — the REPLY signs (c, τc), checked by CheckReplyProof
// against req — whose proof verifies, a selection's re-ranked with this
// node's own validator. Anything else — a failure (not a protocol message: a
// proposer never announces one), a reply to another request, a forged proof
// — counts as no reply at all.
func (n *Node) checkRelayedReply(resp *pb.ClientResponse, req *pb.ClientRequest) error {
	if resp == nil || !resp.Success {
		if resp != nil && resp.Error != "" {
			return fmt.Errorf("round did not succeed: %s", resp.Error)
		}
		return fmt.Errorf("round did not succeed")
	}
	_, err := CheckReplyProof(resp, req, resp.ProposerId, n.reg.Nodes, n.cfg.Consensus.Quorum, n.validator)
	return err
}
