package main

import (
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/runlog"
)

// A verification proposer's own answer taken over from an earlier attempt: the propose phase counts only the
// call's part inside it, the request records the call's full time and the carried part, and the split still adds
// up (the carried part lies in the outside-phase time).
func TestSplitTimeCarriedOwnAnswer(t *testing.T) {
	rec := &runlog.Round{Mode: string(config.ModeVerification), TotalMs: 60000, TotalUs: 60000000}
	tel := &node.RoundTelemetry{ProposerID: 1, Phases: []node.PhaseTiming{
		{Name: node.PhasePropose, WallMs: 15000, WallUs: 15000000, EndedBy: node.EndedLocal, Critical: 1,
			CarriedMs: 40000, CarriedUs: 40000000},
		{Name: node.PhaseAccept, WallMs: 2000, WallUs: 2000000, EndedBy: node.EndedQuorum, Critical: 2},
	}}
	gen := map[int32]node.LLMTiming{1: {Ms: 55000, Us: 55000000}, 2: {Ms: 1500, Us: 1500000}}
	splitTime(rec, tel, gen, map[int32]node.LLMTiming{}, nil)

	if p := rec.Phases[0]; p.LLMGenMs != 15000 || p.CarriedMs != 40000 || p.ComputeMs != 0 {
		t.Fatalf("propose phase: LLM %d ms, carried %d ms, compute %d ms; want 15000, 40000, 0", p.LLMGenMs, p.CarriedMs, p.ComputeMs)
	}
	if rec.OwnGenMs != 55000 || rec.OwnGenCarriedMs != 40000 {
		t.Fatalf("own generation %d ms, carried %d ms; want 55000, 40000", rec.OwnGenMs, rec.OwnGenCarriedMs)
	}
	if got := rec.LLMGenMs + rec.LLMJudgeMs + rec.WaitMs + rec.ComputeMs + rec.OtherMs; got != rec.TotalMs {
		t.Fatalf("split adds up to %d ms, total %d", got, rec.TotalMs)
	}
	if got := rec.LLMGenUs + rec.LLMJudgeUs + rec.WaitUs + rec.ComputeUs + rec.OtherUs; got != rec.TotalUs {
		t.Fatalf("µs split adds up to %d, total %d", got, rec.TotalUs)
	}
	if rec.OtherMs < rec.OwnGenCarriedMs {
		t.Fatalf("outside phases %d ms holds less than the carried %d ms", rec.OtherMs, rec.OwnGenCarriedMs)
	}
}

// A call the propose phase started itself: unchanged — full call as the phase's LLM time, nothing carried.
func TestSplitTimeOwnAnswerNotCarried(t *testing.T) {
	rec := &runlog.Round{Mode: string(config.ModeVerification), TotalMs: 5000, TotalUs: 5000000}
	tel := &node.RoundTelemetry{ProposerID: 0, Phases: []node.PhaseTiming{
		{Name: node.PhasePropose, WallMs: 3000, WallUs: 3000000, EndedBy: node.EndedLocal, Critical: 0},
		{Name: node.PhaseAccept, WallMs: 1500, WallUs: 1500000, EndedBy: node.EndedQuorum, Critical: 3},
	}}
	gen := map[int32]node.LLMTiming{0: {Ms: 2990, Us: 2990000}, 3: {Ms: 1400, Us: 1400000}}
	splitTime(rec, tel, gen, map[int32]node.LLMTiming{}, nil)
	if p := rec.Phases[0]; p.LLMGenMs != 2990 || p.CarriedMs != 0 || rec.OwnGenMs != 2990 || rec.OwnGenCarriedMs != 0 {
		t.Fatalf("propose LLM %d, carried %d, own gen %d, own carried %d", p.LLMGenMs, p.CarriedMs, rec.OwnGenMs, rec.OwnGenCarriedMs)
	}
}
