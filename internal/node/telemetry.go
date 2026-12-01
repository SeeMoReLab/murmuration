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

// In-process round telemetry. The benchmark harness runs the whole cluster in
// one process and holds every *Node directly, so it reads per-round metrics
// through these accessors rather than over the wire — keeping the gRPC protocol
// and the distributed cmd/node path untouched.
//
// Keyed by the request's (c, τc) (RequestKey), so concurrent rounds (-batch)
// still attribute to the right sample. Entries evict FIFO past telemetryCap, so a distributed node
// where nothing consumes them cannot grow without bound.

// telemetryCap bounds each per-request telemetry map. It must exceed the
// largest in-flight batch the harness submits to a single node.
const telemetryCap = 16384

// telemetryLimit is the bound in force: telemetryCap, or what
// SetTelemetryCap set (0: unbounded).
var telemetryLimit atomic.Int64

func init() { telemetryLimit.Store(telemetryCap) }

// SetTelemetryCap sets the per-request telemetry bound of every node in this
// process (0: unbounded). A distributed bench node (cmd/bench -role node)
// keeps everything until it writes its telemetry at the end of the run.
func SetTelemetryCap(n int) { telemetryLimit.Store(int64(max(n, 0))) }

// NodeOutcome is one node's contribution to a single consensus round, as seen
// by the proposer. Answer is that node's own candidate (empty on
// VerificationProtocol, which has no candidate-collection phase). InferenceMs
// is filled in by the harness from the node's own GenMs (the proposer does not
// see peer timing).
type NodeOutcome struct {
	NodeID      int32  `json:"node_id"`      // the node this outcome describes
	Answer      string `json:"answer"`       // that node's candidate answer (empty on VerificationProtocol)
	Accept      bool   `json:"accept"`       // whether this node's vote was an accept counted toward quorum
	InferenceMs int64  `json:"inference_ms"` // that node's own generation time, filled in by the harness
}

// RoundTelemetry is the proposer's record of one round it ran, keyed by the
// request's RequestKey (c, τc). The bench harness consumes it with TakeRound
// after the Submit returns.
type RoundTelemetry struct {
	ClientID   string `json:"client_id"`   // c of the client request this round answered
	Timestamp  int64  `json:"timestamp"`   // τc of that request; (c, τc) names it
	Key        string `json:"-"`           // RequestKey(m), the telemetry map key
	Mode       string `json:"mode"`        // which consensus protocol ran
	ProposerID int32  `json:"proposer_id"` // this node's id (the round's proposer)
	Answer     string `json:"answer"`      // the proposed answer, whether or not the round committed
	Success    bool   `json:"success"`     // whether quorum was reached
	ProtocolMs int64  `json:"protocol_ms"` // ACCEPT→quorum accept round only
	Rejects    int    `json:"rejects"`     // valid signed REJECTs the accept round collected (verification/selection)
	// PrevAttempts / PrevRejects: the failed attempts of the same (p, n) this
	// node ran before this one (a self-retry on f+1 REJECTs, a relay visit),
	// stored and not yet taken when this one was, and the REJECTs they collected.
	PrevAttempts int `json:"prev_attempts,omitempty"`
	PrevRejects  int `json:"prev_rejects,omitempty"`
	// Attempt is a of (p, n) for this record; StartedUnixUs when this node
	// started it (its own clock); Error why it failed (empty on success).
	// Earlier holds the failed attempts of the same request this node ran
	// before this one, oldest first, each as it was stored (its Nodes and
	// Earlier dropped) — the per-attempt timing PrevAttempts only counts.
	Attempt       int32             `json:"attempt,omitempty"`
	StartedUnixUs int64             `json:"started_unix_us,omitempty"`
	Error         string            `json:"error,omitempty"`
	Earlier       []*RoundTelemetry `json:"earlier,omitempty"`
	Nodes         []NodeOutcome     `json:"nodes"` // per-node contribution to this round, as the proposer observed it

	// Phase wall-clock, as the proposer measures it. The phases are sequential,
	// so total ≈ ProposeGen + Phase1 + Phase2 + Protocol, and each is reported separately
	// because they cost very different things:
	//
	//	ProposeGenMs — the proposer's own answer, generated before the accept
	//	           round opens: VerificationProtocol only. Selection/Ranking
	//	           generate it in parallel with Phase 1, inside Phase1Ms.
	//	Phase1Ms — candidate collection: one generation per node (Selection, Ranking)
	//	Phase2Ms — ranking collection: one judge call per node when an LLM judge
	//	           is installed, otherwise a pure function (RankingProtocol only);
	//	           the proposer's own ranking runs in parallel, inside it
	//	ProtocolMs — the vote round. Pure BFT cost on Selection/Ranking, but on
	//	             VerificationProtocol it also contains one validator
	//	             inference, because its validator generates inside Verify.
	//	             Do not compare VerificationProtocol's ProtocolMs against
	//	             the others.
	//
	// Without Phase2Ms an LLM judge is free in the numbers and invisible in the
	// figures, while doubling the real inference bill of a RankingProtocol round.
	ProposeGenMs int64 `json:"propose_gen_ms,omitempty"` // ms spent on the proposer's own answer generation
	Phase1Ms     int64 `json:"phase1_ms,omitempty"`      // ms spent collecting candidates
	Phase2Ms     int64 `json:"phase2_ms,omitempty"`      // ms spent collecting rankings

	// Weights is RankingProtocol's ranker-weight table used for this round's
	// aggregation (nil for VerificationProtocol/SelectionProtocol, and for
	// RankingProtocol with reputation disabled — see
	// consensusState.rankerWeights). Purely informational: no mode weights the
	// accept/commit quorum.
	Weights map[int32]float64 `json:"weights,omitempty"` // node id → ranker weight used for aggregation this round

	// ExcludedCandidates lists the nodes that contributed no candidate to the
	// set this round voted on. Empty on VerificationProtocol, which has no
	// candidate-collection phase.
	//
	// This is measurement of a known gap, not a bug report. Nothing requires a
	// validator's own candidate to be present in the set it votes on — only
	// RankingProtocol's own *ranking* is protected that way — so a proposer
	// can drop any node's answer and blame the candidate-collection grace
	// window, and honest validators still accept because the aggregation
	// over what remains is genuinely correct. Censorship and slowness are
	// indistinguishable to a validator, so the protocol tolerates both and we
	// count them instead: a node appearing here is a node whose model did not
	// influence the answer.
	ExcludedCandidates []int32 `json:"excluded_candidates,omitempty"`

	// ExcludedRankers is the same for RankingProtocol's ranking phase. The
	// round commits with any ≥ quorum rankings and has no accept round to
	// object, so an entry is a slow or silent ranker or a proposer
	// withholding its ranking — indistinguishable here, and the withholding
	// leaves no other trace (CLAUDE.md "Ranking transparency").
	ExcludedRankers []int32 `json:"excluded_rankers,omitempty"`

	// Rankings is RankingProtocol's L as aggregated: each ranker's order of C (candidate node ids, best first)
	// and its weight from P_agg, in node_id order. Measurement only: with it the aggregation can be re-run offline,
	// e.g. without a ranking that came in during the grace (scripts/grace_candidates.py).
	Rankings []RankingTiming `json:"rankings,omitempty"`

	// Phases is the round's critical path, phase by phase, as the proposer
	// timed it: what ended each wait and whose work it waited on, so the
	// harness can split each phase into LLM, network, wait and compute.
	Phases []PhaseTiming `json:"phases,omitempty"`
}

// Phase names, in round order: verification propose → accept; selection
// prepare → select → accept; ranking prepare → rank → aggregate.
const (
	PhasePropose   = "propose"   // the proposer's own answer, before its ACCEPT (verification)
	PhasePrepare   = "prepare"   // candidate collection, the proposer's own answer in parallel
	PhaseSelect    = "select"    // the proposer's pick and its signed ACCEPT (selection)
	PhaseAccept    = "accept"    // the ACCEPT → 2f+1 ACCEPTED round
	PhaseRank      = "rank"      // ranking collection, the proposer's own ranking in parallel
	PhaseAggregate = "aggregate" // aggregation, REPLY and COMMIT built (ranking)
)

// What ended a phase's wait (PhaseTiming.EndedBy).
const (
	EndedAll     = "all"     // the last peer reported
	EndedGrace   = "grace"   // the grace timer, armed by Critical's response (the proposer: its own made the quorum)
	EndedOwn     = "own"     // the proposer's own LLM work, last to finish
	EndedQuorum  = "quorum"  // Critical's ACCEPTED made 2f+1; candidate and rank phases with no grace (≤ 0): Critical's response made the quorum
	EndedTimeout = "timeout" // the phase's timeout or the round's context
	EndedLocal   = "local"   // no wait: the proposer's own work only
)

// RankingTiming is one ranking of a round's L: its ranker, its order of C and its weight.
type RankingTiming struct {
	NodeID int32   `json:"node_id"`
	Order  []int32 `json:"order"`
	Weight float64 `json:"weight"`
}

// ResponseTiming is one peer's response in a phase, as the proposer saw it.
type ResponseTiming struct {
	NodeID    int32 `json:"node_id"`              // the peer
	ArrivedMs int64 `json:"arrived_ms"`           // ms since the phase started
	ArrivedUs int64 `json:"arrived_us,omitempty"` // the same in µs
	Valid     bool  `json:"valid"`                // counted (verified, and an ACCEPTED in the accept round)
}

// PhaseTiming is one phase of a round on the proposer's critical path.
type PhaseTiming struct {
	Name     string `json:"name"`              // Phase* constant
	WallMs   int64  `json:"wall_ms"`           // phase wall time
	WallUs   int64  `json:"wall_us,omitempty"` // the same in µs
	EndedBy  string `json:"ended_by"`          // Ended* constant
	Critical int32  `json:"critical"`          // node whose LLM work the phase ended on; -1: none
	WaitMs   int64  `json:"wait_ms,omitempty"` // grace or timeout wait inside WallMs
	WaitUs   int64  `json:"wait_us,omitempty"` // the same in µs
	// The part of the phase's LLM call that ran before the phase began: a verification proposer's own answer,
	// started by an earlier attempt and taken over (owngen.go). 0 for a call the phase started itself.
	CarriedMs int64            `json:"carried_ms,omitempty"`
	CarriedUs int64            `json:"carried_us,omitempty"`
	Responses []ResponseTiming `json:"responses,omitempty"`
	// The proposer's own answer or ranking in a collection phase: in the set (OwnIn), and when it finished, since
	// the phase started (0 for one already finished then: taken over from an earlier attempt).
	OwnIn        bool  `json:"own_in,omitempty"`
	OwnArrivedMs int64 `json:"own_arrived_ms,omitempty"`
	OwnArrivedUs int64 `json:"own_arrived_us,omitempty"`
}

// arrival is one peer reporting in during a collection.
type arrival struct {
	node  int32     // the peer
	at    time.Time // when its response (or error) arrived
	valid bool      // whether it counted
}

// collectTiming is how one collectFromPeers wait went.
type collectTiming struct {
	arrivals []arrival // every peer that reported, in arrival order
	armedBy  int32     // whose response made the quorum that armed the grace (the proposer's id: its own); -1: never armed
	armedAt  time.Time // when it did
	endedBy  string    // EndedAll | EndedGrace | EndedOwn | EndedTimeout
	end      time.Time // when the wait ended
}

// responses lists arrivals as offsets from start.
func responsesSince(start time.Time, arr []arrival) []ResponseTiming {
	out := make([]ResponseTiming, len(arr))
	for i, a := range arr {
		out[i] = ResponseTiming{NodeID: a.node, ArrivedMs: a.at.Sub(start).Milliseconds(), ArrivedUs: a.at.Sub(start).Microseconds(), Valid: a.valid}
	}
	return out
}

// phaseFromCollect is the PhaseTiming of a collection phase that began at
// start; ownDone is when the proposer's own work finished (zero: not awaited).
// A caller whose own work failed clears OwnIn (ownFailed).
func (n *Node) phaseFromCollect(name string, start time.Time, ct collectTiming, ownDone time.Time) PhaseTiming {
	end, endedBy := ct.end, ct.endedBy
	if endedBy != EndedTimeout && ownDone.After(end) {
		end, endedBy = ownDone, EndedOwn
	}
	pt := PhaseTiming{Name: name, WallMs: end.Sub(start).Milliseconds(), WallUs: end.Sub(start).Microseconds(), EndedBy: endedBy, Critical: -1,
		Responses: responsesSince(start, ct.arrivals)}
	if !ownDone.IsZero() { // the own work is in the set
		d := max(ownDone.Sub(start), 0)
		pt.OwnIn, pt.OwnArrivedMs, pt.OwnArrivedUs = true, d.Milliseconds(), d.Microseconds()
	}
	switch endedBy {
	case EndedAll:
		if len(ct.arrivals) > 0 {
			pt.Critical = ct.arrivals[len(ct.arrivals)-1].node
		}
	case EndedGrace:
		pt.Critical, pt.WaitMs, pt.WaitUs = ct.armedBy, end.Sub(ct.armedAt).Milliseconds(), end.Sub(ct.armedAt).Microseconds()
	case EndedOwn:
		pt.Critical = n.id
	case EndedQuorum: // the peer whose response made the quorum, the last to arrive
		if len(ct.arrivals) > 0 {
			pt.Critical = ct.arrivals[len(ct.arrivals)-1].node
		}
	case EndedTimeout:
		pt.WaitMs = end.Sub(lastArrival(start, ct.arrivals)).Milliseconds()
		pt.WaitUs = end.Sub(lastArrival(start, ct.arrivals)).Microseconds()
	}
	return pt
}

// ownFailed marks the proposer's own work as not in the set: it finished with an error.
func (pt *PhaseTiming) ownFailed() {
	pt.OwnIn, pt.OwnArrivedMs, pt.OwnArrivedUs = false, 0, 0
}

// lastArrival is the latest arrival time, or start if none.
func lastArrival(start time.Time, arr []arrival) time.Time {
	last := start
	for _, a := range arr {
		if a.at.After(last) {
			last = a.at
		}
	}
	return last
}

// localPhase is a phase with no wait on peers: the proposer's own work,
// critical being whose LLM work it is (-1: none).
func localPhase(name string, start time.Time, critical int32) PhaseTiming {
	d := time.Since(start)
	return PhaseTiming{Name: name, WallMs: d.Milliseconds(), WallUs: d.Microseconds(), EndedBy: EndedLocal, Critical: critical}
}

// phaseWallMs is the wall time of the named phase, 0 if absent.
func phaseWallMs(phases []PhaseTiming, name string) int64 {
	for _, p := range phases {
		if p.Name == name {
			return p.WallMs
		}
	}
	return 0
}

// storeFailedRound records a round that failed before reaching its last
// phase, with the phases it got through.
func (n *Node) storeFailedRound(m *pb.ClientRequest, answer string, phases []PhaseTiming) {
	n.storeRound(&RoundTelemetry{
		ClientID:     m.GetClientId(),
		Timestamp:    m.GetTimestamp(),
		Key:          RequestKey(m),
		Mode:         m.GetType(),
		ProposerID:   n.id,
		Answer:       answer,
		ProposeGenMs: phaseWallMs(phases, PhasePropose),
		Phase1Ms:     phaseWallMs(phases, PhasePrepare),
		Phase2Ms:     phaseWallMs(phases, PhaseRank),
		Phases:       phases,
	})
}

// boundedTel is a mutex-guarded map with FIFO eviction, keyed by RequestKey.
type boundedTel[V any] struct {
	mu    sync.Mutex   // guards vals and order below
	vals  map[string]V // request key → stored value
	order []string     // request keys in insertion order, for FIFO eviction past telemetryCap
}

// put stores v under key, evicting the oldest entry once telemetryCap is exceeded.
func (b *boundedTel[V]) put(key string, v V) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.putLocked(key, v)
}

// putLocked is put with b.mu held.
func (b *boundedTel[V]) putLocked(key string, v V) {
	if b.vals == nil {
		b.vals = make(map[string]V)
	}
	if _, exists := b.vals[key]; !exists {
		b.order = append(b.order, key)
		for limit := int(telemetryLimit.Load()); limit > 0 && len(b.order) > limit; {
			delete(b.vals, b.order[0])
			b.order = b.order[1:]
		}
	}
	b.vals[key] = v
}

// update replaces the value for key with fn(current) — fn gets the zero value
// if key is absent — evicting the oldest entry like put.
func (b *boundedTel[V]) update(key string, fn func(V) V) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.putLocked(key, fn(b.vals[key]))
}

// peek returns the value for key without removing it.
func (b *boundedTel[V]) peek(key string) (V, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.vals[key]
	return v, ok
}

// take returns and removes the value for key (the harness reads each round's
// telemetry exactly once, so removal keeps the maps small on the hot path).
func (b *boundedTel[V]) take(key string) (V, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.vals[key] // the stored value, if any, and whether it was present
	if ok {
		delete(b.vals, key)
		for i, k := range b.order {
			if k == key {
				b.order = append(b.order[:i], b.order[i+1:]...)
				break
			}
		}
	}
	return v, ok
}

// takeAll returns and clears every stored value, by key.
func (b *boundedTel[V]) takeAll() map[string]V {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.vals
	b.vals, b.order = nil, nil
	return out
}

// LLMTiming is one node's LLM call for one round: Ms its wall time.
type LLMTiming struct {
	Ms int64 `json:"ms"`           // wall time of the call
	Us int64 `json:"us,omitempty"` // the same in µs
}

// llmKey keys a node's LLM timing by request and proposer, so a node's call
// as validator and its later call as proposer (failover) are kept apart.
func llmKey(key string, proposer int32) string { return fmt.Sprintf("%s/p%d", key, proposer) }

// LLMTimingKey is the key TakeAllGenTimings and TakeAllJudgeTimings return a
// timing under: the request's key and its round's proposer.
func LLMTimingKey(key string, proposer int32) string { return llmKey(key, proposer) }

// TakeAllGenTimings returns and clears every answer-generation timing of this
// node, by LLMTimingKey. For a distributed bench node, once at the end of a run.
func (n *Node) TakeAllGenTimings() map[string]LLMTiming { return n.genTimes.takeAll() }

// TakeAllJudgeTimings is TakeAllGenTimings for the LLM-judge ranking.
func (n *Node) TakeAllJudgeTimings() map[string]LLMTiming { return n.judgeTimes.takeAll() }

// TakeAllRounds returns and clears every round record this node holds as
// proposer, by RequestKey.
func (n *Node) TakeAllRounds() map[string]*RoundTelemetry { return n.rounds.takeAll() }

// timedGenerateInput generates this node's answer to m in proposer's round,
// sending input to the LLM (the task, or e.g. a verification validator's
// VERIFY_TEMPLATE), and records the wall time. Every answer-generation path
// (proposer, Accept, Prepare) routes through here.
func (n *Node) timedGenerateInput(ctx context.Context, m *pb.ClientRequest, proposer int32, input string) (string, error) {
	start := time.Now()                          // start of this call
	ans, err := n.llmClient.Generate(ctx, input) // the generated answer
	d := time.Since(start)
	n.genTimes.put(llmKey(RequestKey(m), proposer), LLMTiming{Ms: d.Milliseconds(), Us: d.Microseconds()})
	return ans, err
}

// TakeGenTiming returns and clears this node's answer-generation timing in
// proposer's round of the request named by key (RequestKey); zero if it did
// not generate (silent, withheld, or cut off by grace).
func (n *Node) TakeGenTiming(key string, proposer int32) LLMTiming {
	t, _ := n.genTimes.take(llmKey(key, proposer))
	return t
}

// TakeJudgeTiming is TakeGenTiming for the LLM-judge ranking (RankingProtocol
// Phase 2); zero when no judge ran.
func (n *Node) TakeJudgeTiming(key string, proposer int32) LLMTiming {
	t, _ := n.judgeTimes.take(llmKey(key, proposer))
	return t
}

// attemptStart is the attempt a request is running at this node as proposer,
// and when it started (runRound).
type attemptStart struct {
	attempt int32     // a of (p, n)
	at      time.Time // when this node started it
}

// noteAttemptStart records that this node starts attempt a of the request
// named by key, for the telemetry storeRound stamps.
func (n *Node) noteAttemptStart(key string, a int32) {
	n.attemptAt.put(key, attemptStart{attempt: attemptOf(a), at: time.Now()})
}

// noteAttemptError keeps why attempt a of the request named by key failed in
// its stored record, if that record is still there.
func (n *Node) noteAttemptError(key string, a int32, reason string) {
	n.rounds.mu.Lock()
	defer n.rounds.mu.Unlock()
	if rt := n.rounds.vals[key]; rt != nil && !rt.Success && rt.Attempt == attemptOf(a) && rt.Error == "" {
		rt.Error = reason
	}
}

// storeRound records the telemetry for a round this node just led, stamped
// with its attempt and start. A failed earlier attempt of the request still
// stored (not yet taken) is replaced: counted into rt (PrevAttempts,
// PrevRejects) and kept in rt.Earlier.
func (n *Node) storeRound(rt *RoundTelemetry) {
	if s, ok := n.attemptAt.peek(rt.Key); ok {
		rt.Attempt, rt.StartedUnixUs = s.attempt, s.at.UnixMicro()
	}
	n.rounds.update(rt.Key, func(prev *RoundTelemetry) *RoundTelemetry {
		if prev == nil {
			return rt
		}
		if !prev.Success {
			rt.PrevAttempts = prev.PrevAttempts + 1
			rt.PrevRejects = prev.PrevRejects + prev.Rejects
		}
		// An earlier attempt: a failed one, or a ranking round whose COMMIT
		// was refused (stored as reaching its quorum, then retried).
		if !prev.Success || prev.Attempt > 0 && prev.Attempt < rt.Attempt {
			was := *prev // the earlier attempt, without its per-node answers or its own history
			was.Nodes, was.Earlier = nil, nil
			rt.Earlier = append(append([]*RoundTelemetry(nil), prev.Earlier...), &was)
		}
		return rt
	})
}

// takeRoundSlack is how long past the vote grace TakeRound waits for a
// round's record: a
// successful VerificationProtocol/SelectionProtocol round replies at the
// quorum and stores its record only after the vote grace t_g and its COMMIT
// (finalizeVoteRound), so a harness reading right after Submit returns may
// be a grace period early.
const takeRoundSlack = 2 * time.Second

// TakeRound returns and clears the telemetry for a round this node led, or
// nil if it did not lead that request. It waits up to the vote grace plus a
// slack for a round still finishing after its reply (see takeRoundSlack);
// the latencies inside the record are measured by the node, so the wait
// doesn't skew them.
func (n *Node) TakeRound(key string) *RoundTelemetry {
	deadline := time.Now().Add(time.Duration(n.cfg.Consensus.VoteGraceMs)*time.Millisecond + takeRoundSlack)
	for {
		if rt, ok := n.rounds.take(key); ok {
			return rt
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TakeCommittedRound is TakeRound for a request whose reply verified: a
// failed attempt's record is left in place while the committed attempt's is
// still to come (it is stored only after the vote grace, and takes the failed
// one's count with it); past the wait, whatever is stored is taken.
func (n *Node) TakeCommittedRound(key string) *RoundTelemetry {
	deadline := time.Now().Add(time.Duration(n.cfg.Consensus.VoteGraceMs)*time.Millisecond + takeRoundSlack)
	for {
		if rt, ok := n.rounds.peek(key); ok && (rt.Success || time.Now().After(deadline)) {
			if rt, ok := n.rounds.take(key); ok {
				return rt
			}
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TakeRoundNow is TakeRound without the wait: the record for a round this
// node led, if it is already stored, else nil. For the rounds a request ran
// at proposers other than the one that answered it (a failed direct attempt,
// a relay target that failed): a failed round stores its record before its
// reply goes out, and waiting on a node that never led the request would cost
// TakeRound's full wait.
func (n *Node) TakeRoundNow(key string) *RoundTelemetry {
	rt, _ := n.rounds.take(key)
	return rt
}

// buildRoundTelemetry assembles the proposer's view of a completed
// VerificationProtocol/SelectionProtocol round. Per-node answers come from
// the candidate set (SelectionProtocol); VerificationProtocol has none, so
// only the proposer and the validators whose ACCEPTED arrived are listed. RankingProtocol uses
// buildRankingRoundTelemetry instead — it never builds a *consensusState.
func (n *Node) buildRoundTelemetry(state *consensusState, success bool, protoDur time.Duration) *RoundTelemetry {
	// Snapshot the ACCEPTED under the state lock: a straggler can arrive (and
	// recordAck append to state.accepted) after quorum has already fired. The
	// other state fields read below are set before the ACCEPT fan-out and are
	// immutable for the rest of the round.
	state.mu.Lock()
	acceptedMsgs := make([]*pb.Accepted, len(state.accepted)) // stable snapshot of the ACCEPTED collected
	copy(acceptedMsgs, state.accepted)
	arrivals := append([]arrival(nil), state.arrivals...) // answers to the ACCEPT so far
	quorumBy := state.quorumBy                            // whose ACCEPTED made 2f+1
	rejects := len(state.rejects)                         // valid REJECTs so far
	state.mu.Unlock()

	// The accept round on the critical path: it ends at the quorum, or times out.
	accept := PhaseTiming{Name: PhaseAccept, WallMs: protoDur.Milliseconds(), WallUs: protoDur.Microseconds(), EndedBy: EndedTimeout, Critical: -1,
		Responses: responsesSince(state.protoStart, arrivals)}
	if success {
		accept.EndedBy, accept.Critical = EndedQuorum, quorumBy
	} else {
		end := state.protoStart.Add(protoDur) // when the round gave up
		last := state.protoStart              // the last answer before that
		for _, a := range arrivals {
			if a.at.After(last) && !a.at.After(end) {
				last = a.at
			}
		}
		accept.WaitMs = end.Sub(last).Milliseconds()
		accept.WaitUs = end.Sub(last).Microseconds()
	}

	accepted := map[int32]bool{n.id: true} // node id → whether it accepted (proposer always counts as accepting itself)
	for _, a := range acceptedMsgs {
		accepted[a.NodeId] = true
	}

	var nodes []NodeOutcome // per-node contribution to this round, built up below
	if len(state.candidates) > 0 {
		for _, c := range state.candidates {
			nodes = append(nodes, NodeOutcome{
				NodeID: c.NodeId,
				Answer: c.Answer,
				Accept: accepted[c.NodeId],
			})
		}
	} else {
		// VerificationProtocol: no candidate set. Record the proposer plus any
		// peer that sent an ACCEPTED (the proposer does not learn
		// non-accepting peers' answers).
		nodes = append(nodes, NodeOutcome{NodeID: n.id, Answer: state.answer, Accept: true})
		for _, a := range acceptedMsgs {
			if a.NodeId != n.id {
				nodes = append(nodes, NodeOutcome{NodeID: a.NodeId, Accept: true})
			}
		}
	}

	// Answer is the proposed answer (== state.answer), not resp.Answer, so a
	// round that fails to reach quorum still records what was rejected — the
	// consensus-as-classifier metric needs to know whether a rejected answer
	// was actually correct (a false negative).
	rt := &RoundTelemetry{
		ClientID:     state.clientReq.GetClientId(),
		Timestamp:    state.clientReq.GetTimestamp(),
		Key:          state.label,
		Mode:         string(state.mode),
		ProposerID:   n.id,
		Answer:       state.answer,
		Success:      success,
		ProtocolMs:   protoDur.Milliseconds(),
		Rejects:      rejects,
		ProposeGenMs: state.proposeGenMs,
		Phase1Ms:     state.phase1Ms,
		Nodes:        nodes,
		Phases:       append(append([]PhaseTiming(nil), state.phases...), accept),
	}
	if len(state.candidates) > 0 {
		present := make(map[int32]bool, len(state.candidates)) // node ids whose candidate made the finalized set
		for _, c := range state.candidates {
			present[c.NodeId] = true
		}
		rt.ExcludedCandidates = n.clusterNodesAbsentFrom(present)
	}
	return rt
}

// buildRankingRoundTelemetry assembles the proposer's view of a completed
// RankingProtocol round (finalizeRankingRound). Separate from
// buildRoundTelemetry because RankingProtocol never builds a
// *consensusState — it has no Accept/Accepted vote round to track state for.
func (n *Node) buildRankingRoundTelemetry(
	m *pb.ClientRequest, answer string, success bool,
	candidates []*pb.Prepared, rankings []*pb.Ranked, weights map[int32]float64,
	phases []PhaseTiming,
) *RoundTelemetry {
	var nodes []NodeOutcome                              // per-candidate contribution to this round
	rankedNodeIDs := make(map[int32]bool, len(rankings)) // node ids whose ranking made the finalized set
	for _, r := range rankings {
		rankedNodeIDs[r.NodeId] = true
	}
	for _, c := range candidates {
		nodes = append(nodes, NodeOutcome{
			NodeID: c.NodeId,
			Answer: c.Answer,
			Accept: rankedNodeIDs[c.NodeId],
		})
	}

	rt := &RoundTelemetry{
		ClientID:   m.GetClientId(),
		Timestamp:  m.GetTimestamp(),
		Key:        RequestKey(m),
		Mode:       string(config.ModeRanking),
		ProposerID: n.id,
		Answer:     answer,
		Success:    success,
		Phase1Ms:   phaseWallMs(phases, PhasePrepare),
		Phase2Ms:   phaseWallMs(phases, PhaseRank),
		Nodes:      nodes,
		Weights:    weights,
		Phases:     phases,
	}
	if len(candidates) > 0 {
		present := make(map[int32]bool, len(candidates))
		for _, c := range candidates {
			present[c.NodeId] = true
		}
		rt.ExcludedCandidates = n.clusterNodesAbsentFrom(present)
	}
	if len(rankings) > 0 {
		rt.ExcludedRankers = n.clusterNodesAbsentFrom(rankedNodeIDs)
	}
	for _, r := range rankings {
		w, ok := weights[r.NodeId]
		if !ok {
			w = 1 // aggregateRankings' default
		}
		rt.Rankings = append(rt.Rankings, RankingTiming{NodeID: r.NodeId, Order: append([]int32(nil), r.Order...), Weight: w})
	}
	return rt
}

// clusterNodesAbsentFrom returns the configured nodes missing from present, in
// ascending id order.
func (n *Node) clusterNodesAbsentFrom(present map[int32]bool) []int32 {
	var out []int32 // configured node ids not found in present, in ascending order
	for _, id := range n.clusterNodeIDs() {
		if !present[id] {
			out = append(out, id)
		}
	}
	return out
}
