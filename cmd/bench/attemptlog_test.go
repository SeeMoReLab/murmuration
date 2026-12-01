package main

import (
	"testing"

	"murmuration/internal/runlog"
)

// TestSplitOutside: a failed-over request — a failed attempt of 25 s, a
// wait, then the answering attempt — splits its outside-phase time into the
// failed attempt, the wait between and the rest; a single direct attempt
// has no time between attempts.
func TestSplitOutside(t *testing.T) {
	const sent = int64(1_000_000_000) // the send, unix µs
	rec := runlog.Round{TotalUs: 40_000_000, OtherUs: 38_000_000, FailedOver: true, AttemptLog: []runlog.AttemptTiming{
		{ProposerID: 1, Attempt: 1, StartedUnixUs: sent + 1_000, WallUs: 25_000_000},
		{ProposerID: 2, Attempt: 1, Answered: true, Success: true, StartedUnixUs: sent + 37_000_000, WallUs: 2_000_000},
	}}
	splitOutside(&rec, sent)
	if rec.FailedAttemptsUs != 25_000_000 || rec.BetweenAttemptsUs != 12_000_000 || rec.OutsideRestUs != 1_000_000 {
		t.Fatalf("failed %d, between %d, rest %d; want 25000000, 12000000, 1000000",
			rec.FailedAttemptsUs, rec.BetweenAttemptsUs, rec.OutsideRestUs)
	}

	direct := runlog.Round{TotalUs: 3_000, OtherUs: 1_000, AttemptLog: []runlog.AttemptTiming{
		{ProposerID: 0, Attempt: 1, Answered: true, Success: true, StartedUnixUs: sent + 500, WallUs: 2_000},
	}}
	splitOutside(&direct, sent)
	if direct.FailedAttemptsUs != 0 || direct.BetweenAttemptsUs != 0 || direct.OutsideRestUs != 1_000 {
		t.Fatalf("direct: failed %d, between %d, rest %d; want 0, 0, 1000",
			direct.FailedAttemptsUs, direct.BetweenAttemptsUs, direct.OutsideRestUs)
	}
}
