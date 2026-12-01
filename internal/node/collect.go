package node

import (
	"context"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// collectFromPeers runs one RPC against every peer the node is willing to talk
// to and gathers the successful responses. It is the shared engine behind
// SelectionProtocol's candidate collection and RankingProtocol's candidate
// and ranking phases, which differ only in which RPC they call — and, since
// the paper gives each phase its own grace period (t_gp for candidate
// collection, t_gr for ranking collection), which grace duration they pass.
//
// It queries ALL peers rather than the first 2f to answer: a fast Byzantine
// peer would otherwise win the race and keep slower honest peers out of the
// set entirely.
//
// The grace starts once a QUORUM is in: floor+1 responses (2f+1), the
// proposer's own counted once it finished without error, and never while
// the phase still has to wait for the own (see ownOptional). So a slow own
// answer or ranking never uses up the peers' grace before a quorum exists.
// The phase then ends when the grace expires, or as soon as every response
// is in — every peer and the own — whichever comes first. With grace ≤ 0 it
// ends the moment the quorum is in.
//
// `call` both makes the RPC and validates its response (signature, round
// binding), returning an error for either failure. Validation has to happen
// here, per response: only a valid response may count toward the quorum, or
// a fast Byzantine peer sending a bad signature would start the grace early.
//
// `own` is the proposer's own contribution to the phase — its answer or its
// ranking — computed in parallel with the collection (nil: none to wait for,
// counted as in). `ownOptional` (0: off) is the number of valid peer
// responses with which the phase no longer has to wait for `own`: the peers
// then make the quorum alone, and the own gets the grace like any late peer —
// in by the time the grace expires, or left out (ownIfIn). With fewer peer
// responses, or ownOptional 0, the phase waits for it. The candidate and rank
// phases pass the quorum: 2f+1 peer candidates or rankings.
//
// A phase whose peers have all reported with fewer than `floor` valid ones
// ends at once: it can't reach its floor, whatever the own does.
//
// Returns the valid responses in arrival order, the number of peers
// contacted, and how the wait went (for PhaseTiming). Enforcing the floor is
// the caller's job — it owns the failure message.
func collectFromPeers[T, U any](
	ctx context.Context,
	n *Node,
	phase string, //name of the phase for logging
	m *pb.ClientRequest, //the client request of the round (who is targeted can depend on it: a rate-driven in-dark round)
	protocol config.ConsensusMode, //the round's protocol
	attempt int32, //the attempt of the instance this phase belongs to (who is targeted can depend on it)
	floor int, //valid peer responses required (2f); floor+1 responses, own included, are the quorum that starts the grace
	grace time.Duration, //this phase's grace period (paper t_gp / t_gr — see config.ConsensusConfig)
	own *background[U], //the proposer's own contribution, running in parallel; nil if there is none
	ownOptional int, //valid peer responses with which `own` is no longer waited for; 0 = always wait for it
	call func(context.Context, pb.PBFTNodeClient) (*T, error), //calls one peer and validates its response; error = RPC failed or response invalid
) ([]*T, int, collectTiming) {

	targets := n.targetPeers(m, protocol, attempt)                    // peers to query this round (all, unless in_dark withheld some)
	callCtx, cancel := context.WithTimeout(ctx, n.roundLeft(ctx, "")) // ends with the round (its node timeout), or when this function returns
	defer cancel()

	type result struct {
		node int32     // the peer
		resp *T        // nil on error or invalid response
		at   time.Time // when it arrived
	}
	results := make(chan result, len(targets)) // one slot per peer
	for id, peerClient := range targets {
		go func(id int32, pc pb.PBFTNodeClient) {
			resp, err := call(callCtx, pc) // this peer's response to the caller-supplied RPC
			if err != nil {
				if callCtx.Err() == nil {
					nodeLog.Printf("[node %d] %s: peer response dropped: %v", n.id, phase, err)
				}
				resp = nil
			}
			results <- result{node: id, resp: resp, at: time.Now()}
		}(id, peerClient)
	}
	ct := collectTiming{armedBy: -1}               // how this wait goes, for PhaseTiming
	finish := func(endedBy string) collectTiming { // stamps how and when the wait ended
		ct.endedBy, ct.end = endedBy, time.Now()
		return ct
	}

	quorum := floor + 1          // responses, own included, that start the grace
	var graceCh <-chan time.Time // armed once the quorum is in; fires after `grace` more time
	armed := false               // whether the grace has been armed
	var ownCh <-chan struct{}    // closed when `own` finishes; nilled once received from
	ownDone, ownOK := true, true // `own` finished / finished without error
	if own != nil {
		ownCh, ownDone, ownOK = own.done, false, false
	}
	var collected []*T         // valid responses gathered so far, in arrival order
	completed := 0             // peers that have reported in, success or failure
	ownNeeded := func() bool { // whether the phase still has to wait for `own`
		return !ownDone && (ownOptional <= 0 || len(collected) < ownOptional)
	}
	quorumIn := func() bool { // whether the quorum that starts the grace is in
		in := len(collected)
		if ownOK {
			in++
		}
		return !ownNeeded() && in >= quorum
	}
	logEnd := func(endedBy string) {
		nodeLog.Printf("[node %d] %s: ended by %s, %d/%d peer responses, own done: %v",
			n.id, phase, endedBy, len(collected), len(targets), ownDone)
	}

	// after checks, past each event, whether the phase is over; by is the
	// peer whose response was the event (n.id: the own finishing; -1: none).
	after := func(by int32, at time.Time) (string, bool) {
		if completed == len(targets) && ownDone {
			if by == n.id {
				return EndedOwn, true
			}
			return EndedAll, true
		}
		if completed == len(targets) && len(collected) < floor {
			return EndedAll, true // below the floor for good
		}
		if armed || !quorumIn() {
			return "", false
		}
		if grace <= 0 { // no grace: the quorum ends the phase
			if by == n.id {
				return EndedOwn, true
			}
			return EndedQuorum, true
		}
		graceCh, armed = time.After(grace), true
		ct.armedBy, ct.armedAt = by, at
		return "", false
	}

	if endedBy, done := after(-1, time.Now()); done {
		logEnd(endedBy)
		return collected, len(targets), finish(endedBy)
	}
	for {
		select {
		case res := <-results:
			completed++
			ct.arrivals = append(ct.arrivals, arrival{node: res.node, at: res.at, valid: res.resp != nil})
			if res.resp != nil {
				collected = append(collected, res.resp)
			}
			if endedBy, done := after(res.node, res.at); done {
				logEnd(endedBy)
				return collected, len(targets), finish(endedBy)
			}
		case <-ownCh:
			ownCh, ownDone, ownOK = nil, true, own.err == nil
			if endedBy, done := after(n.id, time.Now()); done {
				logEnd(endedBy)
				return collected, len(targets), finish(endedBy)
			}
		case <-graceCh:
			graceCh = nil
			logEnd(EndedGrace)
			return collected, len(targets), finish(EndedGrace)
		case <-callCtx.Done():
			logEnd(EndedTimeout)
			return collected, len(targets), finish(EndedTimeout)
		}
	}
}

// background is work running in its own goroutine — the proposer's own answer
// or ranking, computed while collectFromPeers gathers the peers'. done is
// closed once v and err are set; read them through wait.
type background[T any] struct {
	done   chan struct{} // closed when f has returned
	v      T             // f's result, valid once done is closed
	err    error         // f's error, valid once done is closed
	doneAt time.Time     // when f returned, valid once done is closed
}

// runInBackground starts f and returns immediately.
func runInBackground[T any](f func() (T, error)) *background[T] {
	b := &background[T]{done: make(chan struct{})}
	go func() {
		defer close(b.done)
		b.v, b.err = f()
		b.doneAt = time.Now()
	}()
	return b
}

// ownIfIn returns the proposer's own contribution to a phase that collected
// `peers` valid peer responses: it waits for it only while the phase has fewer
// than `quorum` without it, and otherwise takes it only if it is already done
// without error. ok is false when it is left out; doneAt is then zero.
func ownIfIn[T any](b *background[T], peers, quorum int) (v T, err error, doneAt time.Time, ok bool) {
	if peers < quorum {
		v, err = b.wait() // needed for the quorum
		return v, err, b.doneAt, true
	}
	select {
	case <-b.done:
		if b.err == nil {
			return b.v, nil, b.doneAt, true
		}
	default:
	}
	return v, nil, time.Time{}, false
}

// wait blocks until the work is finished and returns its result.
func (b *background[T]) wait() (T, error) {
	<-b.done
	return b.v, b.err
}
