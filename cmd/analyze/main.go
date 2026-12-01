// analyze reads the per-round JSONL produced by `cmd/bench -out` and emits the
// research tables: answer correctness, the single-model (no-consensus)
// baseline, the consensus-as-classifier precision/recall/F1, and latency /
// throughput — grouped by any axis so one sweep feeds every figure.
//
// Usage:
//
//	go run ./cmd/analyze -in run.jsonl
//	go run ./cmd/analyze -in run.jsonl -group byzantine
//	go run ./cmd/analyze -in 'runs/*.jsonl' -group n   # several runs (cmd/bench -out files)
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"murmuration/internal/runlog"
)

func main() {
	in := flag.String("in", "", "input JSONL file(s); glob allowed (required)")
	group := flag.String("group", "none", "group by: "+strings.Join(groupAxes, " | "))
	flag.Parse()

	if !validGroup(*group) {
		fmt.Fprintf(os.Stderr, "analyze: unknown -group %q (want %s)\n",
			*group, strings.Join(groupAxes, " | "))
		os.Exit(2)
	}
	if *in == "" {
		fmt.Fprintln(os.Stderr, "analyze: -in is required")
		flag.Usage()
		os.Exit(2)
	}

	paths, err := filepath.Glob(*in)
	if err != nil || len(paths) == 0 {
		log.Fatalf("no input files match %q", *in)
	}

	var recs []runlog.Round
	runsOf := map[string]map[int]bool{} // group → the input files (runs) its records come from
	for fi, p := range paths {
		rs, err := runlog.Read(p)
		if err != nil {
			log.Fatalf("read %s: %v", p, err)
		}
		for _, r := range rs {
			k := groupKey(r, *group)
			if runsOf[k] == nil {
				runsOf[k] = map[int]bool{}
			}
			runsOf[k][fi] = true
		}
		recs = append(recs, rs...)
	}
	if len(recs) == 0 {
		log.Fatal("no records found")
	}

	groups := groupBy(recs, *group)
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	fmt.Printf("analyze: %d rounds across %d file(s), grouped by %q\n\n", len(recs), len(paths), *group)
	for _, k := range keys {
		printGroup(k, groups[k], len(runsOf[k]))
	}
}

func groupBy(recs []runlog.Round, by string) map[string][]runlog.Round {
	out := map[string][]runlog.Round{}
	for _, r := range recs {
		k := groupKey(r, by)
		out[k] = append(out[k], r)
	}
	return out
}

// groupAxes are the accepted -group values. A typo used to fall through to
// "all", which silently produced one undifferentiated group that looked like a
// real result.
var groupAxes = []string{"none", "n", "f", "mode", "suite", "byzantine", "proposer", "designated"}

func validGroup(by string) bool {
	for _, a := range groupAxes {
		if by == a {
			return true
		}
	}
	return false
}

func groupKey(r runlog.Round, by string) string {
	switch by {
	case "n":
		return "n=" + strconv.Itoa(r.N)
	case "f":
		return "f=" + strconv.Itoa(r.F)
	case "mode":
		return r.Mode
	case "suite":
		return r.Suite
	case "proposer": // the proposer whose reply the client took (after a failover, not the designated one)
		return "proposer=" + strconv.Itoa(r.ProposerID)
	case "designated": // the head of the client's list when it sent the request
		return "designated=" + strconv.Itoa(designatedOf(r))
	case "byzantine":
		return byzKey(r.Byzantine)
	default:
		return "all"
	}
}

func byzKey(m map[string]string) string {
	if len(m) == 0 {
		return "honest"
	}
	parts := make([]string, 0, len(m))
	for id, beh := range m {
		parts = append(parts, id+":"+beh)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// printGroup computes and prints every figure's numbers for one slice; runs is
// how many input files its records come from.
func printGroup(key string, recs []runlog.Round, runs int) {
	total := len(recs)
	var success int
	for _, r := range recs {
		if r.Success {
			success++
		}
	}

	// Confusion matrix for the consensus-as-classifier metric, over rounds
	// whose answer is gradable against gold.
	var tp, fp, fn, tn int
	// Answer correctness: mean headline metric over successful, gold-known rounds.
	var answerScoreSum float64
	var answerScoreN int
	// Single-model baseline, honest nodes only (see record.Nodes.Byzantine),
	// tracked over two different denominators on purpose.
	//
	// answer_correct can only be measured where consensus committed, so a
	// baseline over ALL rounds is not comparable to it: consensus declines
	// exactly the rounds where models disagree, and disagreement correlates with
	// being wrong, so the declined rounds are the hard ones. Comparing
	// easy-subset consensus against all-rounds baseline flatters consensus by
	// construction — it was reporting 100% vs 50% on a case where the honest
	// same-subset answer is 100% vs 100%.
	//
	// So committed* is the apples-to-apples comparison and all* is the context.
	nodeCorrectCommitted := map[int32]int{}
	nodeKnownCommitted := map[int32]int{}
	nodeCorrectAll := map[int32]int{}
	nodeKnownAll := map[int32]int{}
	byzExcluded := map[int32]bool{}
	// Latency aggregates, split by phase. Generation and judging are separate
	// inferences in separate phases, so they are summed separately: an LLM judge
	// is a second call per node per round, and a single "inference" number would
	// hide it entirely.
	var totMs, protoMs, genMs, p1Ms, p2Ms, inferMs, judgeMs int64
	// Candidate exclusion: rounds where at least one node's answer never reached
	// the set, and how often each node was the one shut out.
	var excludedRounds, candidateRounds int
	excludedBy := map[int32]int{}
	rankerExcluded := 0

	for _, r := range recs {
		totMs += r.TotalMs
		protoMs += r.ProtocolMs
		genMs += r.ProposeGenMs
		p1Ms += r.Phase1Ms
		p2Ms += r.Phase2Ms
		inferMs += r.MaxInferMs
		judgeMs += r.MaxJudgeMs

		// Only rounds with a candidate phase can exclude anyone;
		// VerificationProtocol has no such phase, so it must not count as
		// "nobody excluded". runlog.Read already normalizes r.Mode to the
		// current names, so old JSONL ("fast") compares correctly here too.
		if r.Mode != "verification" {
			candidateRounds++
			if len(r.ExcludedCandidates) > 0 {
				excludedRounds++
				for _, id := range r.ExcludedCandidates {
					excludedBy[id]++
				}
			}
		}

		if len(r.ExcludedRankers) > 0 {
			rankerExcluded++
		}

		if r.GoldKnown {
			switch {
			case r.Success && r.GoldOK:
				tp++
			case r.Success && !r.GoldOK:
				fp++
			case !r.Success && r.GoldOK:
				fn++
			default:
				tn++
			}
			if r.Success {
				answerScoreSum += r.Score
				answerScoreN++
			}
			for _, nd := range r.Nodes {
				if nd.Byzantine {
					byzExcluded[nd.NodeID] = true
					continue
				}
				if !nd.OwnKnown {
					continue
				}
				nodeKnownAll[nd.NodeID]++
				if nd.OwnCorrect {
					nodeCorrectAll[nd.NodeID]++
				}
				if r.Success {
					nodeKnownCommitted[nd.NodeID]++
					if nd.OwnCorrect {
						nodeCorrectCommitted[nd.NodeID]++
					}
				}
			}
		}
	}

	precision := ratio(tp, tp+fp)
	recall := ratio(tp, tp+fn)
	f1 := harmonic(precision, recall)

	fmt.Printf("── %s ──  (%d rounds)\n", key, total)
	fmt.Printf("  consensus_success     : %s\n", pct(success, total))
	if tp+fp+fn+tn > 0 {
		fmt.Printf("  answer_correct (mean) : %.1f%%  [over %d committed, gold-known]\n",
			100*safeDiv(answerScoreSum, float64(answerScoreN)), answerScoreN)
		// Same-subset comparison: both numbers over the rounds consensus committed.
		meanC, bestC := singleModel(nodeCorrectCommitted, nodeKnownCommitted)
		note := fmt.Sprintf("%d honest node(s)", len(nodeKnownAll))
		if len(byzExcluded) > 0 {
			note += fmt.Sprintf(", %d byzantine excluded", len(byzExcluded))
		}
		fmt.Printf("  single-model, same set: mean %.1f%%  best %.1f%%  [%s, committed rounds only]\n",
			100*meanC, 100*bestC, note)
		// Context only: the baseline answers every round, so its denominator is
		// larger. Never compare this line against answer_correct.
		meanA, bestA := singleModel(nodeCorrectAll, nodeKnownAll)
		fmt.Printf("  single-model, all     : mean %.1f%%  best %.1f%%  [all %d gold-known rounds]\n",
			100*meanA, 100*bestA, tp+fp+fn+tn)
		// Coverage is the other half of the trade-off: answering 50%% of questions
		// at 100%% is not the same product as answering all of them at 75%%.
		fmt.Printf("  consensus coverage    : %s of gold-known rounds committed an answer\n",
			pct(tp+fp, tp+fp+fn+tn))
		fmt.Printf("  consensus-classifier  : P=%.3f  R=%.3f  F1=%.3f\n", precision, recall, f1)
		fmt.Printf("    confusion            : TP=%d FP=%d FN=%d TN=%d\n", tp, fp, fn, tn)
	}
	if rankerExcluded > 0 {
		// RankingProtocol commits with any ≥ quorum rankings, so a missing one
		// is a slow or silent ranker — or a proposer withholding it, which
		// nothing else detects (CLAUDE.md "Ranking transparency"). Like
		// candidate exclusion, the two are indistinguishable.
		fmt.Printf("  ranking exclusion     : %s of rounds lost ≥1 node's ranking\n",
			pct(rankerExcluded, total))
	}
	if candidateRounds > 0 {
		fmt.Printf("  candidate_exclusion   : %s of rounds lost ≥1 node's answer%s\n",
			pct(excludedRounds, candidateRounds), excludedByStr(excludedBy, candidateRounds))
	}
	div := float64(total)
	meanTot := safeDiv(float64(totMs), div)
	meanProto := safeDiv(float64(protoMs), div)
	meanGen := safeDiv(float64(genMs), div)
	meanP1, meanP2 := safeDiv(float64(p1Ms), div), safeDiv(float64(p2Ms), div)
	meanInfer, meanJudge := safeDiv(float64(inferMs), div), safeDiv(float64(judgeMs), div)

	// Phases are sequential, so they decompose the wall clock. Printing them
	// separately is what keeps the overhead figure honest: protocol_ms alone
	// times the vote round, and attributing the rest to "inference" would credit
	// the BFT layer for phase orchestration it actually costs.
	// The phase fields describe the round that answered (or, unanswered, the
	// designated proposer's); a failed-over request's direct attempt and the
	// t_retry its relays waited out land in "other".
	otherLabel := "other"
	for _, r := range recs {
		if r.FailedOver {
			otherLabel = "other (incl. failover: direct attempt + t_retry waits)"
			break
		}
	}
	fmt.Printf("  latency (mean)        : total %.0fms  =  propose %.0fms + phase1 %.0fms + phase2 %.0fms + protocol %.0fms + %.0fms %s\n",
		meanTot, meanGen, meanP1, meanP2, meanProto, meanTot-meanGen-meanP1-meanP2-meanProto, otherLabel)
	if meanJudge > 0 {
		fmt.Printf("  llm calls (critical)  : generate %.0fms + judge %.0fms = %.0fms  (judge is %.0f%% of inference)\n",
			meanInfer, meanJudge, meanInfer+meanJudge,
			100*safeDiv(meanJudge, meanInfer+meanJudge))
	} else {
		fmt.Printf("  llm calls (critical)  : generate %.0fms  (no judge)\n", meanInfer)
	}
	// A verification proposer's own answer taken over from an earlier attempt (its call outlived that attempt's
	// round): how many requests, and how long those generations took in all and before the answering attempt.
	var carriedN int
	var ownSum, carriedSum int64
	for _, r := range recs {
		if r.OwnGenCarriedMs > 0 {
			carriedN++
			ownSum += r.OwnGenMs
			carriedSum += r.OwnGenCarriedMs
		}
	}
	if carriedN > 0 {
		fmt.Printf("  own answer carried    : %d requests took over an earlier attempt's generation — own generation mean %.0fms, of it before the answering attempt %.0fms (in other)\n",
			carriedN, float64(ownSum)/float64(carriedN), float64(carriedSum)/float64(carriedN))
	}
	bft := meanTot - meanInfer - meanJudge
	if rps, spanMs, ok := runThroughput(recs, runs); ok {
		fmt.Printf("  throughput            : %.2f rounds/s over %.1fs, first send → last reply   (protocol %.1f%% of latency; non-inference %.1f%%)\n",
			rps, spanMs/1000, 100*safeDiv(meanProto, meanTot), 100*safeDiv(bft, meanTot))
	} else {
		why := "no send times in these records"
		if runs > 1 {
			why = fmt.Sprintf("%d runs, each timed from its own start; analyze one run's file", runs)
		}
		fmt.Printf("  throughput            : n/a (%s)   (protocol %.1f%% of latency; non-inference %.1f%%)\n",
			why, 100*safeDiv(meanProto, meanTot), 100*safeDiv(bft, meanTot))
	}
	printTimeSplit(recs)
	printLatencyCases(recs)
	printFailover(recs)
	printByzantineAttacks(recs)
	fmt.Println()
}

// printLatencyCases reports end-to-end latency (total_ms: what the client
// waited, failover included) over every request — failed, failed-over and
// attacked ones too, since what failures and Byzantine behavior cost is part
// of the result — and then per case, so each case's cost is visible next to
// the whole: committed vs failed, direct vs failed over (when any failed
// over), attacked vs clean (when rate-driven Byzantine nodes ran).
func printLatencyCases(recs []runlog.Round) {
	var all, committed, failed, direct, over, attacked, clean []int64
	byz := false // whether any record carries rate-driven Byzantine decisions
	for _, r := range recs {
		all = append(all, r.TotalMs)
		if r.Success {
			committed = append(committed, r.TotalMs)
		} else {
			failed = append(failed, r.TotalMs)
		}
		if r.FailedOver {
			over = append(over, r.TotalMs)
		} else {
			direct = append(direct, r.TotalMs)
		}
		hit := len(r.ByzColluded) > 0 // some node misbehaved this request
		for _, act := range r.ByzDecisions {
			byz = true
			if act != "honest" {
				hit = true
			}
		}
		if hit {
			attacked = append(attacked, r.TotalMs)
		} else {
			clean = append(clean, r.TotalMs)
		}
	}
	fmt.Println("  latency by case       : end-to-end total_ms, every request counted")
	row := func(name string, ms []int64) {
		if len(ms) > 0 {
			fmt.Printf("    %-20s: %s\n", name, latencyStats(ms))
		}
	}
	row("all", all)
	if len(failed) > 0 {
		row("committed", committed)
		row("failed", failed)
	}
	if len(over) > 0 {
		row("direct", direct)
		row("failed over", over)
	}
	if byz {
		row("attacked", attacked)
		row("clean", clean)
	}
}

// latencyStats is mean, p50, p95 and max of ms (nearest rank), with the count.
func latencyStats(ms []int64) string {
	s := append([]int64(nil), ms...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum int64
	for _, v := range s {
		sum += v
	}
	rank := func(p float64) int64 { // nearest-rank percentile
		i := int(math.Ceil(p*float64(len(s)))) - 1
		if i < 0 {
			i = 0
		}
		return s[i]
	}
	return fmt.Sprintf("mean %.0fms  p50 %dms  p95 %dms  max %dms  [%d]",
		float64(sum)/float64(len(s)), rank(0.50), rank(0.95), s[len(s)-1], len(s))
}

// designatedOf is the proposer the client's direct attempt went to.
// runlog.Read fills it on records written before failover (= ProposerID).
func designatedOf(r runlog.Round) int {
	if r.DesignatedID != nil {
		return *r.DesignatedID
	}
	return r.ProposerID
}

// printFailover reports the paper's §6 failure handling as the bench's clients
// ran it: how many requests' direct attempt at the designated proposer gave
// no verified reply (so the client broadcast them), how many of those the
// relays still got answered, what that cost end to end, and which proposer
// answered for which designated one. Prints nothing for a run without a
// failover. Latency per case is in printLatencyCases.
func printFailover(recs []runlog.Round) {
	var direct, directOK, over, overOK, refused int
	moved := map[[2]int]int{} // (designated, answering proposer) → requests that failed over and were answered
	for _, r := range recs {
		if r.ClientRefused {
			refused++
		}
		if !r.FailedOver {
			direct++
			if r.Success {
				directOK++
			}
			continue
		}
		over++
		if r.Success {
			overOK++
			moved[[2]int{designatedOf(r), r.ProposerID}]++
		}
	}
	if over == 0 {
		return
	}
	fmt.Printf("  failover (§6)         : %d / %d requests failed over (%.1f%%)\n", over, len(recs), 100*ratio(over, len(recs)))
	fmt.Printf("    direct              : %s committed\n", pct(directOK, direct))
	fmt.Printf("    failed over         : %s recovered\n", pct(overOK, over))
	if refused > 0 {
		fmt.Printf("    client_refused      : %d direct replies claimed success but failed the proof check\n", refused)
	}
	pairs := make([][2]int, 0, len(moved))
	for p := range moved {
		pairs = append(pairs, p)
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i][0] != pairs[j][0] {
			return pairs[i][0] < pairs[j][0]
		}
		return pairs[i][1] < pairs[j][1]
	})
	for _, p := range pairs {
		fmt.Printf("    designated %d → %d   : %d\n", p[0], p[1], moved[p])
	}
}

// printByzantineAttacks reports what the rate-driven Byzantine nodes (cmd/bench
// -byzantine-config) did — per node, its realized misbehavior rate, the attacks
// its role gave it, and the rounds it colluded in — and how rounds with at
// least one attack or collusion compare with clean ones. Prints nothing for a
// run without them.
//
// answer_correct is over each subset's own committed, gold-known rounds, so
// read it together with that subset's commit rate (see "Reading the
// correctness figure" in CLAUDE.md): attacks mostly make rounds fail, and a
// subset that commits less is a different subset.
func printByzantineAttacks(recs []runlog.Round) {
	type nodeCounts struct {
		eligible, misbehaved, colluded int
		attacks                        map[string]int
		outcomes                       map[string]map[string]int // proposer attack → AttackOutcome → count
	}
	nodes := map[int32]*nodeCounts{}
	at := func(id int32) *nodeCounts {
		if nodes[id] == nil {
			nodes[id] = &nodeCounts{attacks: map[string]int{}, outcomes: map[string]map[string]int{}}
		}
		return nodes[id]
	}
	type subset struct {
		rounds, committed, refused, scoreN int
		scoreSum                           float64
	}
	var attacked, clean subset // rounds with ≥1 attack or collusion, and the rest
	for _, r := range recs {
		hit := len(r.ByzColluded) > 0 // some node misbehaved this round
		for k, act := range r.ByzDecisions {
			id, _ := strconv.Atoi(k)
			c := at(int32(id))
			c.eligible++
			if act != "honest" {
				hit = true
				c.misbehaved++
				c.attacks[act]++
			}
			if act == "wrong_answer" || act == "wrong_selection" { // a proposer lie: was it refused?
				if c.outcomes[act] == nil {
					c.outcomes[act] = map[string]int{}
				}
				c.outcomes[act][r.AttackOutcome(k)]++
			}
		}
		for _, id := range r.ByzColluded {
			at(id).colluded++
		}
		s := &clean
		if hit {
			s = &attacked
		}
		s.rounds++
		if r.Success {
			s.committed++
			if r.GoldKnown {
				s.scoreN++
				s.scoreSum += r.Score
			}
		}
		if r.ClientRefused {
			s.refused++
		}
	}
	if len(nodes) == 0 {
		return
	}
	ids := make([]int32, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	fmt.Println("  byzantine attacks     :")
	for _, id := range ids {
		c := nodes[id]
		names := make([]string, 0, len(c.attacks)+1)
		for a, n := range c.attacks {
			names = append(names, fmt.Sprintf("%s %d", a, n))
		}
		sort.Strings(names)
		if c.colluded > 0 {
			names = append(names, fmt.Sprintf("colluded %d", c.colluded))
		}
		fmt.Printf("    node %-3d           : misbehaved %s of eligible rounds  %s\n",
			id, pct(c.misbehaved, c.eligible), strings.Join(names, ", "))
		for _, act := range []string{"wrong_answer", "wrong_selection"} {
			o := c.outcomes[act]
			if len(o) == 0 {
				continue
			}
			parts := []string{}
			for _, k := range []string{"rejected", "retried", "accepted, wrong", "accepted, correct", "accepted", "no-op", "failed over", "failed"} {
				if o[k] > 0 {
					parts = append(parts, fmt.Sprintf("%s %d", k, o[k]))
				}
			}
			fmt.Printf("      %-17s: %d — %s\n", act, c.attacks[act], strings.Join(parts, ", "))
		}
	}
	for _, row := range []struct {
		name string
		s    subset
	}{{"attacked rounds", attacked}, {"clean rounds", clean}} {
		line := fmt.Sprintf("    %-19s: committed %s", row.name, pct(row.s.committed, row.s.rounds))
		if row.s.refused > 0 {
			line += fmt.Sprintf(", %d refused by the client", row.s.refused)
		}
		if row.s.scoreN > 0 {
			line += fmt.Sprintf(", answer_correct %.1f%% [over %d committed, gold-known]",
				100*row.s.scoreSum/float64(row.s.scoreN), row.s.scoreN)
		}
		fmt.Println(line)
	}
}

// excludedByStr breaks the exclusion count down per node, so a systematically
// slow model shows up as a standing bias rather than as noise.
func excludedByStr(excludedBy map[int32]int, rounds int) string {
	if len(excludedBy) == 0 {
		return ""
	}
	ids := make([]int32, 0, len(excludedBy))
	for id := range excludedBy {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return excludedBy[ids[i]] > excludedBy[ids[j]] })
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, fmt.Sprintf("node %d %.0f%%", id, 100*ratio(excludedBy[id], rounds)))
	}
	return "  [" + strings.Join(parts, ", ") + "]"
}

// singleModel returns the mean and best per-node correctness rate — the
// "without consensus" baseline drawn from each node's own answer.
func singleModel(correct, known map[int32]int) (mean, best float64) {
	if len(known) == 0 {
		return 0, 0
	}
	var sum float64
	for id, k := range known {
		rate := safeDiv(float64(correct[id]), float64(k))
		sum += rate
		if rate > best {
			best = rate
		}
	}
	return sum / float64(len(known)), best
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func harmonic(p, r float64) float64 {
	if p+r == 0 {
		return 0
	}
	return 2 * p * r / (p + r)
}

func safeDiv(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}

// runThroughput is the group's rounds per second of run time, from its first
// send to its last reply (sent_at_ms + total_ms), so concurrent requests count
// as concurrent. It needs one run, since each run file times its sends from
// its own start, and send times: ok is false for several runs, or for JSONL
// from before sent_at_ms (every send time 0).
func runThroughput(recs []runlog.Round, runs int) (rps, spanMs float64, ok bool) {
	if runs != 1 || len(recs) == 0 {
		return 0, 0, false
	}
	first, last, timed := int64(math.MaxInt64), int64(0), false
	for _, r := range recs {
		timed = timed || r.SentAtMs > 0
		first = min(first, r.SentAtMs)
		last = max(last, r.SentAtMs+r.TotalMs)
	}
	if (!timed && len(recs) > 1) || last <= first {
		return 0, 0, false
	}
	span := float64(last - first)
	return float64(len(recs)) * 1000 / span, span, true
}

func pct(a, b int) string {
	if b == 0 {
		return "0/0"
	}
	return fmt.Sprintf("%d/%d  (%.1f%%)", a, b, 100*float64(a)/float64(b))
}

// phaseOrder lists the phase names in round order, for printing.
var phaseOrder = []string{"propose", "prepare", "select", "rank", "aggregate", "accept"}

// splitSums is the time split summed over some requests.
type splitSums struct {
	n                                            int
	total, gen, judge, net, wait, compute, other int64
	// The same in µs, over the requests that carry the µs split.
	nUs                                                 int
	totalUs, genUs, judgeUs, waitUs, computeUs, otherUs int64
}

// add sums one request's split.
func (s *splitSums) add(r runlog.Round) {
	s.n++
	s.total += r.TotalMs
	s.gen += r.LLMGenMs
	s.judge += r.LLMJudgeMs
	s.net += r.NetMs
	s.wait += r.WaitMs
	s.compute += r.ComputeMs
	s.other += r.OtherMs
	if r.TotalUs > 0 {
		s.nUs++
		s.totalUs += r.TotalUs
		s.genUs += r.LLMGenUs
		s.judgeUs += r.LLMJudgeUs
		s.waitUs += r.WaitUs
		s.computeUs += r.ComputeUs
		s.otherUs += r.OtherUs
	}
}

// share is "x% LLM / y% protocol" of the summed total.
func (s splitSums) share() string {
	llm := s.gen + s.judge
	return fmt.Sprintf("LLM %.1f%% / protocol %.1f%%  (mean total %.0fms, %d)",
		100*safeDiv(float64(llm), float64(s.total)), 100*safeDiv(float64(s.total-llm), float64(s.total)),
		safeDiv(float64(s.total), float64(s.n)), s.n)
}

// printTimeSplit reports where the client's time went — LLM generation, LLM
// judging, and the protocol (network, grace/timeout waits, compute, and the
// rest outside the phases) — along the critical path of each request's
// answering round, over every request that carries phases, then per case,
// per phase and per node.
// printOutsideSplit prints the outside-phase time split by the attempt log
// (failed attempts, waits between attempts, the rest), means over every
// request, and the failed attempts themselves: how many, why, how long.
func printOutsideSplit(recs []runlog.Round) {
	var n int                             // requests with an attempt log
	var failedUs, betweenUs, restUs int64 // Σ of the three, µs
	var attempts, hit int                 // failed attempts; requests with one
	var attemptUs int64                   // Σ their wall, µs
	kinds := map[string]int{}             // why they failed
	for _, r := range recs {
		if len(r.AttemptLog) == 0 {
			continue
		}
		n++
		failedUs += r.FailedAttemptsUs
		betweenUs += r.BetweenAttemptsUs
		restUs += r.OutsideRestUs
		any := false
		for _, a := range r.AttemptLog {
			if a.Answered {
				continue
			}
			any = true
			attempts++
			attemptUs += a.WallUs
			switch {
			case a.Success:
				kinds["refused"]++ // reached its quorum, its reply or COMMIT refused
			case strings.Contains(a.Error, "rejected by"):
				kinds["rejected"]++
			case strings.Contains(a.Error, "timeout") || strings.Contains(a.Error, "deadline"):
				kinds["timeout"]++
			case strings.Contains(a.Error, "below floor"):
				kinds["below floor"]++
			default:
				kinds["other"]++
			}
		}
		if any {
			hit++
		}
	}
	if n == 0 {
		return
	}
	u := float64(n) * 1000 // µs sum → mean ms
	fmt.Printf("    outside phases      : failed attempts %.0fms + between attempts %.0fms + rest %.0fms  (mean per request, %d requests with an attempt log)\n",
		float64(failedUs)/u, float64(betweenUs)/u, float64(restUs)/u, n)
	if attempts > 0 {
		var ks []string
		for k := range kinds {
			ks = append(ks, k)
		}
		sort.Slice(ks, func(i, j int) bool {
			return kinds[ks[i]] > kinds[ks[j]] || kinds[ks[i]] == kinds[ks[j]] && ks[i] < ks[j]
		})
		parts := make([]string, len(ks))
		for i, k := range ks {
			parts[i] = fmt.Sprintf("%s %d", k, kinds[k])
		}
		fmt.Printf("    failed attempts     : %d in %d requests (%s), mean %.0fms each; %.0fms lost per request with one (failed + between)\n",
			attempts, hit, strings.Join(parts, ", "), float64(attemptUs)/float64(attempts)/1000,
			float64(failedUs+betweenUs)/float64(hit)/1000)
	}
}

func printTimeSplit(recs []runlog.Round) {
	var all, committed, failed, direct, over, attacked, clean splitSums
	type phaseSums struct {
		n                                    int
		wall, gen, judge, net, wait, compute int64
		nUs                                  int // phases carrying the µs split
		waitUs, computeUs                    int64
		endedBy                              map[string]int
	}
	phases := map[string]*phaseSums{}
	type nodeSums struct {
		gen, judge   int64
		genN, judgeN int
		critical     int
		arrived      map[string]int64 // phase → Σ arrival ms
		arrivedN     map[string]int
	}
	nodes := map[int32]*nodeSums{}
	nodeOf := func(id int32) *nodeSums {
		if nodes[id] == nil {
			nodes[id] = &nodeSums{arrived: map[string]int64{}, arrivedN: map[string]int{}}
		}
		return nodes[id]
	}
	missing := 0    // requests with no phases (no telemetry, or JSONL from before)
	critPhases := 0 // phases with a critical node
	for _, r := range recs {
		if len(r.Phases) == 0 {
			missing++
			continue
		}
		all.add(r)
		if r.Success {
			committed.add(r)
		} else {
			failed.add(r)
		}
		if r.FailedOver {
			over.add(r)
		} else {
			direct.add(r)
		}
		hit := len(r.ByzColluded) > 0
		for _, act := range r.ByzDecisions {
			if act != "honest" {
				hit = true
			}
		}
		if len(r.ByzDecisions) > 0 || hit {
			if hit {
				attacked.add(r)
			} else {
				clean.add(r)
			}
		}
		for _, ph := range r.Phases {
			ps := phases[ph.Name]
			if ps == nil {
				ps = &phaseSums{endedBy: map[string]int{}}
				phases[ph.Name] = ps
			}
			ps.n++
			ps.wall += ph.WallMs
			ps.gen += ph.LLMGenMs
			ps.judge += ph.LLMJudgeMs
			ps.net += ph.NetMs
			ps.wait += ph.WaitMs
			ps.compute += ph.ComputeMs
			if ph.WallUs > 0 {
				ps.nUs++
				ps.waitUs += ph.WaitUs
				ps.computeUs += ph.ComputeUs
			}
			ps.endedBy[ph.EndedBy]++
			if ph.Critical >= 0 {
				nodeOf(ph.Critical).critical++
				critPhases++
			}
			for _, resp := range ph.Responses {
				ns := nodeOf(resp.NodeID)
				ns.arrived[ph.Name] += resp.ArrivedMs
				ns.arrivedN[ph.Name]++
			}
		}
		for _, nd := range r.Nodes {
			ns := nodeOf(nd.NodeID)
			if nd.InferenceMs > 0 {
				ns.gen += nd.InferenceMs
				ns.genN++
			}
			if nd.JudgeMs > 0 {
				ns.judge += nd.JudgeMs
				ns.judgeN++
			}
		}
	}
	if all.n == 0 {
		return
	}
	d := float64(all.n)
	mean := func(v int64) float64 { return safeDiv(float64(v), d) }
	of := func(v int64) float64 { return 100 * safeDiv(float64(v), float64(all.total)) }
	proto := all.total - all.gen - all.judge
	fmt.Printf("  time split (mean)     : total %.0fms = LLM gen %.0fms (%.1f%%) + LLM judge %.0fms (%.1f%%) + protocol %.0fms (%.1f%%)  [critical path, %d requests",
		mean(all.total), mean(all.gen), of(all.gen), mean(all.judge), of(all.judge), mean(proto), of(proto), all.n)
	if missing > 0 {
		fmt.Printf("; %d without phases not split", missing)
	}
	fmt.Println("]")
	fmt.Printf("    protocol            : network %.0fms + waits %.0fms + compute %.0fms + outside phases %.0fms\n",
		mean(all.net), mean(all.wait), mean(all.compute), mean(all.other))
	if all.nUs > 0 {
		u := float64(all.nUs) * 1000 // µs sum → mean ms
		protoUs := all.totalUs - all.genUs - all.judgeUs
		fmt.Printf("    protocol, exact     : %.3fms = waits %.3fms + compute %.3fms + outside phases %.3fms  (LLM gen %.3fms, judge %.3fms; %d requests)\n",
			float64(protoUs)/u, float64(all.waitUs)/u, float64(all.computeUs)/u, float64(all.otherUs)/u,
			float64(all.genUs)/u, float64(all.judgeUs)/u, all.nUs)
	}
	printOutsideSplit(recs)
	caseRow := func(name string, s splitSums) {
		if s.n > 0 {
			fmt.Printf("    %-20s: %s\n", name, s.share())
		}
	}
	if failed.n > 0 {
		caseRow("committed", committed)
		caseRow("failed", failed)
	}
	if over.n > 0 {
		caseRow("direct", direct)
		caseRow("failed over", over)
	}
	if attacked.n > 0 {
		caseRow("attacked", attacked)
		caseRow("clean", clean)
	}

	fmt.Println("  phases (mean ms)      :        n     wall      llm      net     wait  compute  compute (exact)  ended by")
	for _, name := range phaseOrder {
		ps := phases[name]
		if ps == nil {
			continue
		}
		pd := float64(ps.n)
		m := func(v int64) float64 { return safeDiv(float64(v), pd) }
		ends := make([]string, 0, len(ps.endedBy))
		for e, c := range ps.endedBy {
			ends = append(ends, fmt.Sprintf("%s %.0f%%", e, 100*safeDiv(float64(c), pd)))
		}
		sort.Strings(ends)
		exact := "               —"
		if ps.nUs > 0 {
			exact = fmt.Sprintf("%14.3fms", safeDiv(float64(ps.computeUs), float64(ps.nUs)*1000))
		}
		fmt.Printf("    %-20s: %6d %8.0f %8.0f %8.0f %8.0f %8.0f %s  %s\n",
			name, ps.n, m(ps.wall), m(ps.gen+ps.judge), m(ps.net), m(ps.wait), m(ps.compute), exact, strings.Join(ends, ", "))
	}

	ids := make([]int32, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	fmt.Println("  nodes (mean ms)       : gen, judge (each over the requests it ran in, any simulated delay included), share of phases it was critical in, response time per phase as the proposer saw it")
	for _, id := range ids {
		ns := nodes[id]
		var resp []string
		for _, name := range phaseOrder {
			if c := ns.arrivedN[name]; c > 0 {
				resp = append(resp, fmt.Sprintf("%s %.0f", name, safeDiv(float64(ns.arrived[name]), float64(c))))
			}
		}
		fmt.Printf("    node %-15d: gen %.0f  judge %.0f  critical %.1f%%  resp [%s]\n",
			id, safeDiv(float64(ns.gen), float64(ns.genN)), safeDiv(float64(ns.judge), float64(ns.judgeN)),
			100*safeDiv(float64(ns.critical), float64(critPhases)), strings.Join(resp, ", "))
	}
}
