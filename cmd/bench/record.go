package main

import (
	"sort"
	"strconv"

	"murmuration/internal/bench"
	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/runlog"
	"murmuration/internal/testset"
)

// buildRecord assembles a runlog.Round from the proposer's in-process telemetry
// plus offline gold-scoring. The per-node OwnCorrect is computed here (the
// harness holds the gold), turning every node's own candidate into a free
// single-model data point.
func buildRecord(
	ds bench.Dataset,
	s bench.Sample,
	key string, // node.RequestKey of the request, (c, τc): what its telemetry is stored under
	resp *pb.ClientResponse,
	cl *cluster,
	proposerID int,
	cfg *config.Config,
	byzMap map[string]string,
	judged bool,
	totalMs int64,
	totalUs int64, // totalMs in µs
	reqType config.ConsensusMode,
	mock *testset.MockRow, // the scripted round on a -mock run, else nil: then answers are scored against its correct_answer, not gold
) runlog.Round {
	// The proposer's record first: it waits out the vote grace, by which time
	// every validator that made Q'_a has stored its own generation time.
	tel := cl.tel.round(key, int32(proposerID), resp.Success) // the committed attempt's, when the reply verified

	// Per-node LLM times are keyed by the request's (c, τc) and this
	// round's proposer, so concurrent rounds (-batch > 1) and a node's calls
	// in other proposers' rounds (failover) stay apart. Take them once here;
	// TakeGenTiming clears the entry.
	gen := genByNode(cl.tel, key, int32(proposerID))
	judge := judgeByNode(cl.tel, key, int32(proposerID))
	infer, judgeMs := timingMs(gen), timingMs(judge)

	rec := runlog.Round{
		Suite:      ds.Name(),
		SampleID:   s.ID,
		N:          cfg.Consensus.TotalNodes,
		F:          cfg.Consensus.MaxFaults,
		Mode:       string(reqType), // the type stamped on every request this run submits
		ProposerID: proposerID,
		Byzantine:  byzMap,
		Success:    resp.Success,
		SeqNum:     resp.GetSeqNum(),
		TotalMs:    totalMs,
		TotalUs:    totalUs,
		MaxInferMs: maxOf(infer),
		MaxJudgeMs: maxOf(judgeMs),
		GoldKnown:  !judged,
	}

	// On success the answer is the verified reply's — the committed one. A
	// failed round's comes from the proposer's telemetry, which records it
	// even when the round failed to commit.
	answer := resp.Answer
	if !resp.Success && tel != nil && tel.Answer != "" {
		answer = tel.Answer
	}
	rec.Answer = answer
	rec.ProtocolMs = telProtocolMs(tel)
	rec.AttemptLog = attemptTimings(tel, true)
	if tel != nil {
		rec.Rejects = tel.Rejects
		rec.PrevAttempts, rec.PrevRejects = tel.PrevAttempts, tel.PrevRejects
		rec.ExcludedCandidates = tel.ExcludedCandidates
		rec.ExcludedRankers = tel.ExcludedRankers
		for _, r := range tel.Rankings {
			rec.Rankings = append(rec.Rankings, runlog.Ranking{NodeID: r.NodeID, Order: r.Order, Weight: r.Weight})
		}
		rec.ProposeGenMs = tel.ProposeGenMs
		rec.Phase1Ms = tel.Phase1Ms
		rec.Phase2Ms = tel.Phase2Ms
		splitTime(&rec, tel, gen, judge, cfg)
	}

	if mock != nil {
		rec.GoldKnown = true
		rec.Metric, rec.Score = bench.PrimaryScore(mockScores(answer, mock))
		rec.GoldOK = answer == mock.CorrectAnswer
	} else if !judged {
		scores := ds.Score(answer, s)
		rec.Metric, rec.Score = bench.PrimaryScore(scores)
		rec.GoldOK = bench.IsCorrect(scores)
	}

	if tel != nil {
		for _, no := range tel.Nodes {
			nr := runlog.Node{
				NodeID:      no.NodeID,
				Answer:      no.Answer,
				Accept:      no.Accept,
				Byzantine:   byzMap[strconv.Itoa(int(no.NodeID))] != "",
				InferenceMs: infer[no.NodeID],
				JudgeMs:     judgeMs[no.NodeID],
				Weight:      tel.Weights[no.NodeID],
			}
			// Score this node's own answer in isolation → single-model baseline.
			if mock != nil && no.Answer != "" {
				nr.OwnKnown = true
				nr.OwnCorrect = no.Answer == mock.CorrectAnswer
			} else if !judged && no.Answer != "" {
				nr.OwnKnown = true
				nr.OwnCorrect = bench.IsCorrect(ds.Score(no.Answer, s))
			}
			rec.Nodes = append(rec.Nodes, nr)
		}
	}
	return rec
}

func telProtocolMs(tel *node.RoundTelemetry) int64 {
	if tel == nil {
		return 0
	}
	return tel.ProtocolMs
}

// maxOf returns the slowest entry — the phase's critical path, since the calls
// across nodes overlap. Wall time beyond the sum of these is the defensible
// proxy for what consensus itself costs.
func maxOf(ms map[int32]int64) int64 {
	var max int64
	for _, v := range ms {
		if v > max {
			max = v
		}
	}
	return max
}

// genByNode maps node id → its answer generation in proposer's round of this request.
func genByNode(t nodeTel, key string, proposer int32) map[int32]node.LLMTiming {
	ids := t.ids()
	out := make(map[int32]node.LLMTiming, len(ids))
	for _, id := range ids {
		out[id] = t.gen(id, key, proposer)
	}
	return out
}

// judgeByNode maps node id → its LLM-judge ranking in proposer's round, zero where none ran.
func judgeByNode(t nodeTel, key string, proposer int32) map[int32]node.LLMTiming {
	ids := t.ids()
	out := make(map[int32]node.LLMTiming, len(ids))
	for _, id := range ids {
		out[id] = t.judge(id, key, proposer)
	}
	return out
}

// timingMs maps node id → the wall ms of its LLM call.
func timingMs(t map[int32]node.LLMTiming) map[int32]int64 {
	out := make(map[int32]int64, len(t))
	for id, v := range t {
		out[id] = v.Ms
	}
	return out
}

// splitTime fills rec's time split from the proposer's phases: each phase's
// LLM time is its critical node's, waits are the proposer's own, and compute
// is what remains of the phase (network time included: with the simulated
// link delay gone, NetMs is never set).
func splitTime(rec *runlog.Round, tel *node.RoundTelemetry, gen, judge map[int32]node.LLMTiming, cfg *config.Config) {
	var phasesMs, phasesUs int64 // Σ phase wall
	for _, pt := range tel.Phases {
		ph := runlog.Phase{Name: pt.Name, EndedBy: pt.EndedBy, Critical: pt.Critical, WallMs: pt.WallMs, WaitMs: pt.WaitMs,
			WallUs: pt.WallUs, WaitUs: pt.WaitUs}
		if c := pt.Critical; c >= 0 {
			switch {
			case pt.Name == node.PhasePropose || pt.Name == node.PhasePrepare ||
				pt.Name == node.PhaseAccept && rec.Mode == string(config.ModeVerification):
				ph.LLMGenMs, ph.LLMGenUs = gen[c].Ms, gen[c].Us // the critical node's own answer
				if pt.Name == node.PhasePropose {
					rec.OwnGenMs, rec.OwnGenUs = gen[c].Ms, gen[c].Us // its full call, however many attempts it spanned
				}
				if pt.CarriedMs > 0 || pt.CarriedUs > 0 { // a call taken over from an earlier attempt: only its in-phase part
					ph.CarriedMs, ph.CarriedUs = pt.CarriedMs, pt.CarriedUs
					ph.LLMGenMs = min(max(0, gen[c].Ms-pt.CarriedMs), pt.WallMs-pt.WaitMs)
					ph.LLMGenUs = min(max(0, gen[c].Us-pt.CarriedUs), pt.WallUs-pt.WaitUs)
					rec.OwnGenCarriedMs += pt.CarriedMs
					rec.OwnGenCarriedUs += pt.CarriedUs
				}
			case pt.Name == node.PhaseRank:
				ph.LLMJudgeMs, ph.LLMJudgeUs = judge[c].Ms, judge[c].Us // its ranking call: the judge (0 without one)
			}
		}
		// a peer's own measure of its call can exceed the phase as the proposer timed it by a fraction of a ms:
		// the phase holds no more LLM time than it lasted, so every identity still adds up
		ph.LLMGenMs = min(ph.LLMGenMs, max(0, ph.WallMs-ph.WaitMs))
		ph.LLMGenUs = min(ph.LLMGenUs, max(0, ph.WallUs-ph.WaitUs))
		ph.LLMJudgeMs = min(ph.LLMJudgeMs, max(0, ph.WallMs-ph.WaitMs-ph.LLMGenMs))
		ph.LLMJudgeUs = min(ph.LLMJudgeUs, max(0, ph.WallUs-ph.WaitUs-ph.LLMGenUs))
		ph.ComputeMs = max(0, ph.WallMs-ph.LLMGenMs-ph.LLMJudgeMs-ph.NetMs-ph.WaitMs)
		ph.ComputeUs = max(0, ph.WallUs-ph.LLMGenUs-ph.LLMJudgeUs-ph.WaitUs)
		for _, r := range pt.Responses {
			ph.Responses = append(ph.Responses, runlog.PhaseResponse{NodeID: r.NodeID, ArrivedMs: r.ArrivedMs, ArrivedUs: r.ArrivedUs, Valid: r.Valid})
		}
		ph.OwnIn, ph.OwnArrivedMs, ph.OwnArrivedUs = pt.OwnIn, pt.OwnArrivedMs, pt.OwnArrivedUs
		rec.Phases = append(rec.Phases, ph)
		rec.LLMGenMs += ph.LLMGenMs
		rec.LLMJudgeMs += ph.LLMJudgeMs
		rec.NetMs += ph.NetMs
		rec.WaitMs += ph.WaitMs
		rec.ComputeMs += ph.ComputeMs
		phasesMs += ph.WallMs
		rec.LLMGenUs += ph.LLMGenUs
		rec.LLMJudgeUs += ph.LLMJudgeUs
		rec.WaitUs += ph.WaitUs
		rec.ComputeUs += ph.ComputeUs
		phasesUs += ph.WallUs
	}
	rec.OtherMs = max(0, rec.TotalMs-phasesMs)
	rec.ProtocolPartMs = max(0, rec.TotalMs-rec.LLMGenMs-rec.LLMJudgeMs)
	if rec.TotalUs > 0 {
		rec.OtherUs = max(0, rec.TotalUs-phasesUs)
		rec.ProtocolPartUs = max(0, rec.TotalUs-rec.LLMGenUs-rec.LLMJudgeUs)
	}
}

// attemptTimings lists the attempts tel records — its earlier attempts, then
// its own — each with its phases' timing; answered marks tel itself as the
// round whose reply the record describes. StartMs is filled in by
// finishAttemptLog.
func attemptTimings(tel *node.RoundTelemetry, answered bool) []runlog.AttemptTiming {
	if tel == nil {
		return nil
	}
	out := make([]runlog.AttemptTiming, 0, len(tel.Earlier)+1)
	for _, e := range tel.Earlier {
		out = append(out, attemptTiming(e, false))
	}
	return append(out, attemptTiming(tel, answered))
}

// attemptTiming is one attempt's record, as attemptTimings lists it.
func attemptTiming(t *node.RoundTelemetry, answered bool) runlog.AttemptTiming {
	at := runlog.AttemptTiming{ProposerID: t.ProposerID, Attempt: max(t.Attempt, 1), Answered: answered, Success: t.Success,
		StartedUnixUs: t.StartedUnixUs, Rejects: t.Rejects, Error: t.Error}
	if !t.Success {
		at.Answer = t.Answer
	}
	for _, pt := range t.Phases {
		ph := runlog.Phase{Name: pt.Name, EndedBy: pt.EndedBy, Critical: pt.Critical, WallMs: pt.WallMs, WaitMs: pt.WaitMs,
			WallUs: pt.WallUs, WaitUs: pt.WaitUs}
		for _, r := range pt.Responses {
			ph.Responses = append(ph.Responses, runlog.PhaseResponse{NodeID: r.NodeID, ArrivedMs: r.ArrivedMs, ArrivedUs: r.ArrivedUs, Valid: r.Valid})
		}
		ph.OwnIn, ph.OwnArrivedMs, ph.OwnArrivedUs = pt.OwnIn, pt.OwnArrivedMs, pt.OwnArrivedUs
		at.Phases = append(at.Phases, ph)
		at.WallMs += pt.WallMs
		at.WallUs += pt.WallUs
	}
	return at
}

// finishAttemptLog adds the other proposers' attempts to rec's attempt log,
// puts it in start order and places each attempt on the client's timeline:
// StartMs from when the client sent the request (runStartMs + rec.SentAtMs,
// unix ms).
func finishAttemptLog(rec *runlog.Round, others []*node.RoundTelemetry, runStartMs int64) {
	for _, t := range others {
		rec.AttemptLog = append(rec.AttemptLog, attemptTimings(t, false)...)
	}
	sort.SliceStable(rec.AttemptLog, func(i, j int) bool {
		return rec.AttemptLog[i].StartedUnixUs < rec.AttemptLog[j].StartedUnixUs
	})
	sentUs := (runStartMs + rec.SentAtMs) * 1000 // when the client sent the request, unix µs
	for i := range rec.AttemptLog {
		if a := &rec.AttemptLog[i]; a.StartedUnixUs > 0 {
			a.StartMs = (a.StartedUnixUs - sentUs) / 1000
		}
	}
	splitOutside(rec, sentUs)
}

// splitOutside splits rec's outside-phase time by its attempt log, on the
// client's timeline [0, total] (µs from the send): the time some attempt
// other than the answered one ran, outside the answered one (failed
// attempts); the time before the answered attempt started with none running
// (between attempts); and the rest of OtherUs.
func splitOutside(rec *runlog.Round, sentUs int64) {
	total := rec.TotalUs // the client's wait, µs
	if total == 0 {
		total = rec.TotalMs * 1000
	}
	type span struct{ from, to int64 } // an interval on the client's timeline, µs
	clip := func(x span) span { return span{max(x.from, 0), min(x.to, total)} }
	var answered *span // the answered attempt's interval, if logged
	var others []span  // every other attempt's
	for _, a := range rec.AttemptLog {
		if a.StartedUnixUs == 0 {
			continue
		}
		x := clip(span{a.StartedUnixUs - sentUs, a.StartedUnixUs - sentUs + a.WallUs})
		if a.Answered {
			answered = &x
		} else if x.to > x.from {
			others = append(others, x)
		}
	}
	if answered == nil && len(others) == 0 {
		return
	}
	// The union of the other attempts, minus the answered one.
	sort.Slice(others, func(i, j int) bool { return others[i].from < others[j].from })
	var union []span
	for _, x := range others {
		if n := len(union); n > 0 && x.from <= union[n-1].to {
			union[n-1].to = max(union[n-1].to, x.to)
		} else {
			union = append(union, x)
		}
	}
	start := total // when the answered attempt started; the whole wait without one
	if answered != nil {
		start = answered.from
	}
	var failed, failedBefore int64 // µs some other attempt ran: in all, and before the answered one started
	for _, u := range union {
		d := u.to - u.from
		if answered != nil { // outside the answered attempt only
			d -= max(0, min(u.to, answered.to)-max(u.from, answered.from))
		}
		failed += d
		failedBefore += max(0, min(u.to, start)-u.from)
	}
	other := rec.OtherUs
	if other == 0 && rec.TotalUs == 0 {
		other = rec.OtherMs * 1000
	}
	between := max(0, start-failedBefore)
	if len(others) == 0 && !rec.FailedOver {
		between = 0 // one attempt, sent straight to it: the wait before it is transport (rest)
	}
	rest := max(0, other-failed-between)
	rec.FailedAttemptsUs, rec.BetweenAttemptsUs, rec.OutsideRestUs = failed, between, rest
	rec.FailedAttemptsMs, rec.BetweenAttemptsMs, rec.OutsideRestMs = failed/1000, between/1000, rest/1000
}
