package main

import (
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/runlog"
)

// End-of-run telemetry: wait for the checkpoint epochs to settle, merge every
// node's view of each epoch into <out>.epochs.jsonl, fold every node's
// per-request message counts into the run's JSONL, and print both summaries.

// epochWait is where the epochs stood once they settled.
type epochWait struct {
	last, want uint64     // the observer's stable epoch, and how many full intervals the run had
	partial    int        // proposers ending with a partial interval (never certified)
	observer   *node.Node // a live node whose stable epoch is watched
}

// waitEpochs waits until the observer has as many stable epochs as the run
// had full intervals (perProposer: instances per proposer), or none became
// stable for the longest instance deadline + an epoch timeout.
func waitEpochs(c *cluster, cfg *config.Config, perProposer map[int]int) epochWait {
	var w epochWait
	w.want, w.partial = epochTarget(cfg, perProposer)
	w.observer = c.nodes[0]
	for _, x := range c.nodes {
		if x != nil && !c.crashed[x.ID()] { // a crashed node stays at the epoch it went down at
			w.observer = x
			break
		}
	}
	quiet := cfg.Consensus.MaxInstanceDeadline() + cfg.Consensus.EpochTimeout(cfg.Consensus.EpochWait())
	last, since := w.observer.StableEpochForTest(), time.Now()
	for last < w.want && time.Since(since) < quiet {
		time.Sleep(250 * time.Millisecond)
		if e := w.observer.StableEpochForTest(); e != last {
			last, since = e, time.Now()
		}
	}
	w.last = last
	return w
}

// sidecar is path with ".jsonl" replaced by "."+name+".jsonl".
func sidecar(path, name string) string {
	return strings.TrimSuffix(path, ".jsonl") + "." + name + ".jsonl"
}

// reportTelemetry collects the epochs and the message counts from every node,
// writes the epochs file and merges the counts into out (both when out is
// set), and prints the summaries. out must be closed already.
func reportTelemetry(c *cluster, cfg *config.Config, out, suite string) {
	eps := mergeEpochs(c, cfg, suite)
	stats := c.tel.msgStats() // request key → every node's messages for it
	if out != "" {
		if err := writeEpochs(sidecar(out, "epochs"), eps); err != nil {
			log.Printf("write epochs: %v", err)
		}
		if err := mergeMsgStats(out, stats); err != nil {
			log.Printf("merge message counts into %s: %v", out, err)
		}
	}
	printMessageSummary(stats)
	printCheckpointSummary(eps, cfg, c.tel.esMismatches())
}

// mergeEpochs merges every node's view of each stable epoch into one record.
func mergeEpochs(c *cluster, cfg *config.Config, suite string) []runlog.Epoch {
	byE := map[uint64][]node.EpochTelemetry{}
	for _, t := range c.tel.epochs() {
		byE[t.Epoch] = append(byE[t.Epoch], t)
	}
	es := make([]uint64, 0, len(byE))
	for e := range byE {
		es = append(es, e)
	}
	sort.Slice(es, func(i, j int) bool { return es[i] < es[j] })
	var out []runlog.Epoch
	for _, e := range es {
		out = append(out, mergeEpoch(e, byE[e], cfg, suite))
	}
	return out
}

// mergeEpoch is one epoch's record from its nodes' views.
func mergeEpoch(e uint64, ts []node.EpochTelemetry, cfg *config.Config, suite string) runlog.Epoch {
	r := runlog.Epoch{Suite: suite, N: cfg.Consensus.TotalNodes, Epoch: e, Interval: int64(cfg.Consensus.CheckpointInterval),
		Nodes: len(ts), BytesByKind: map[string]int64{}}
	var leader *node.EpochTelemetry
	var firstReport, minQuorum, minPP int64
	var stable, prepared []int64
	var nextUs, buildUs, absorbUs, preUs, reportB []int64
	for i := range ts {
		t := &ts[i]
		if t.PrePrepareMs > 0 && t.Leader == t.Node {
			leader = t
		}
		r.View, r.Leader, r.Proposer, r.CP = t.View, t.Leader, t.Proposer, t.CP
		if t.Adopted {
			r.Adopted++
		}
		firstReport = minPos(firstReport, t.ReportBuiltMs)
		minQuorum = minPos(minQuorum, t.QuorumMs)
		minPP = minPos(minPP, t.PrePrepareMs)
		if t.StableMs > 0 {
			stable = append(stable, t.StableMs)
		}
		if t.PreparedMs > 0 {
			prepared = append(prepared, t.PreparedMs)
		}
		if t.NextEpochUs > 0 {
			nextUs = append(nextUs, t.NextEpochUs)
		}
		if t.BuildReportUs > 0 {
			buildUs = append(buildUs, t.BuildReportUs)
		}
		if t.AbsorbUs > 0 {
			absorbUs = append(absorbUs, t.AbsorbUs)
		}
		if t.PrecomputeUs > 0 {
			preUs = append(preUs, t.PrecomputeUs)
		}
		if t.ReportBytes > 0 {
			reportB = append(reportB, t.ReportBytes)
		}
		r.CQFetched += t.CQFetched
		r.Disputes = max(r.Disputes, t.Disputes)
		r.UnbackedRows += t.UnbackedRows
		r.Backfilled += t.Backfilled
		r.Swept += t.Swept
		if r.Totals == nil && len(t.Totals) > 0 { // in the record's digest: the same at every node
			for _, nt := range t.Totals {
				x := runlog.EpochTotals{Node: nt.Node, P: nt.P, XP: nt.XP}
				for _, f := range nt.SQ {
					x.SQ = append(x.SQ, runlog.FamilyTotals{Family: f.Family, S: f.S, X: f.X})
				}
				r.Totals = append(r.Totals, x)
			}
		}
		r.InlineEvidenceBytes = max(r.InlineEvidenceBytes, t.InlineEvidenceBytes)
		if t.ProofWaitUs > 0 {
			r.ProofItems, r.ProofWaitMs = t.ProofItems, t.ProofWaitUs/1000
		}
		if t.CQDigestChecked {
			r.CQDigestChecks++
			if t.CQDigestMatch {
				r.CQDigestMatch++
			}
			if t.TotalsPrecomputed {
				r.CQPrecomputed++
			}
		}
		r.RecordBytes = max(r.RecordBytes, t.RecordBytes)
		r.PrePrepareBytes = max(r.PrePrepareBytes, t.PrePrepareBytes)
		r.CertBytes = max(r.CertBytes, t.CertBytes)
		for _, v := range t.Msgs {
			r.Msgs += v
		}
		for k, v := range t.Bytes {
			r.Bytes += v
			r.BytesByKind[k] += v
		}
	}
	quorum, pp := minQuorum, minPP // the leader's own, when it is among the views
	if leader != nil {
		if leader.QuorumMs > 0 {
			quorum = leader.QuorumMs
		}
		pp = leader.PrePrepareMs
	}
	stableMed, preparedMed := median(stable), median(prepared)
	span := func(from, to int64) int64 {
		if from == 0 || to == 0 || to < from {
			return 0
		}
		return to - from
	}
	r.ReportMs = span(firstReport, quorum)
	r.LeaderWaitMs = span(quorum, pp)
	r.PrepareMs = span(pp, preparedMed)
	r.AgreementMs = span(pp, stableMed)
	r.TotalMs = span(firstReport, stableMed)
	if len(stable) > 0 {
		sort.Slice(stable, func(i, j int) bool { return stable[i] < stable[j] })
		r.StableSpreadMs = stable[len(stable)-1] - stable[0]
	}
	r.BuildReportMsMean = meanMs(buildUs)
	r.NextEpochMsMean = meanMs(nextUs)
	r.NextEpochMsMax = maxMs(nextUs)
	r.AbsorbMsMean = meanMs(absorbUs)
	r.PrecomputeMsMean = meanMs(preUs)
	if len(reportB) > 0 {
		var sum int64
		for _, b := range reportB {
			sum += b
			r.ReportBytesMax = max(r.ReportBytesMax, b)
		}
		r.ReportBytesMean = sum / int64(len(reportB))
	}
	return r
}

func minPos(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a == 0 || b < a {
		return b
	}
	return a
}

func median(v []int64) int64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]int64(nil), v...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[len(s)/2]
}

func meanMs(us []int64) float64 {
	if len(us) == 0 {
		return 0
	}
	var sum int64
	for _, u := range us {
		sum += u
	}
	return float64(sum) / float64(len(us)) / 1000
}

func maxMs(us []int64) float64 {
	var m int64
	for _, u := range us {
		m = max(m, u)
	}
	return float64(m) / 1000
}

// writeEpochs writes one JSON line per epoch.
func writeEpochs(path string, eps []runlog.Epoch) error {
	w, err := runlog.NewWriter(path)
	if err != nil {
		return err
	}
	for _, e := range eps {
		if err := w.WriteEpoch(e); err != nil {
			w.Close()
			return err
		}
	}
	return w.Close()
}

// mergeMsgStats folds each request's message counts into its record of the
// JSONL at path, rewriting the file.
func mergeMsgStats(path string, stats map[string]node.MsgStats) error {
	recs, err := runlog.Read(path)
	if err != nil {
		return err
	}
	w, err := runlog.NewWriter(path)
	if err != nil {
		return err
	}
	for _, r := range recs {
		s := stats[r.ClientID+"/"+strconv.FormatInt(r.Timestamp, 10)]
		r.ProtoMsgs, r.ProtoBytes, r.ProtoBytesByKind = s.Msgs, s.Bytes, s.ByKind
		r.RelayBytes, r.FetchBytes, r.ClientBytes = s.RelayBytes, s.FetchBytes, s.ClientBytes
		if err := w.Write(r); err != nil {
			w.Close()
			return err
		}
	}
	return w.Close()
}

// printMessageSummary prints what the requests' messages cost.
func printMessageSummary(stats map[string]node.MsgStats) {
	if len(stats) == 0 {
		return
	}
	var per []int64
	var total node.MsgStats
	for _, s := range stats {
		per = append(per, s.Bytes)
		total = total.Add(s)
	}
	sort.Slice(per, func(i, j int) bool { return per[i] < per[j] })
	p95 := per[min(len(per)-1, len(per)*95/100)]
	fmt.Println()
	fmt.Println("─── messages (encoded bytes, sender side) ─────────────")
	fmt.Printf("  protocol §4       : %d requests, mean %.1f KB/request (p95 %.1f KB), %.1f msgs/request, %.1f MB total\n",
		len(stats), float64(total.Bytes)/float64(len(stats))/1e3, float64(p95)/1e3, float64(total.Msgs)/float64(len(stats)), float64(total.Bytes)/1e6)
	kinds := make([]string, 0, len(total.ByKind))
	for k := range total.ByKind {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	var parts []string
	for _, k := range kinds {
		parts = append(parts, fmt.Sprintf("%s %.1f MB", k, float64(total.ByKind[k])/1e6))
	}
	fmt.Printf("  by kind           : %s\n", strings.Join(parts, ", "))
	fmt.Printf("  relay / fetch / client : %.1f / %.1f / %.1f MB\n",
		float64(total.RelayBytes)/1e6, float64(total.FetchBytes)/1e6, float64(total.ClientBytes)/1e6)
}

// printCheckpointSummary prints what checkpointing cost.
func printCheckpointSummary(eps []runlog.Epoch, cfg *config.Config, mism map[string]int64) {
	fmt.Println()
	fmt.Println("─── checkpoints (per stable epoch) ────────────────────")
	var mt int64
	for _, v := range mism {
		mt += v
	}
	fmt.Printf("  epoch mismatches  : %d refusals (epoch_lag %d) — verification %d, selection %d, ranking %d\n",
		mt, cfg.Consensus.EpochLag, mism["verification"], mism["selection"], mism["ranking"])
	if len(eps) == 0 {
		fmt.Printf("  no epoch became stable (checkpoint_interval %d)\n", cfg.Consensus.CheckpointInterval)
		return
	}
	var tot, rep, agree, next, pre, recB, repB, bytes []int64
	for _, e := range eps {
		tot = append(tot, e.TotalMs)
		rep = append(rep, e.ReportMs)
		agree = append(agree, e.AgreementMs)
		next = append(next, int64(e.NextEpochMsMean))
		pre = append(pre, int64(e.PrecomputeMsMean))
		recB = append(recB, e.RecordBytes)
		repB = append(repB, e.ReportBytesMean)
		bytes = append(bytes, e.Bytes)
	}
	var sum int64
	for _, b := range bytes {
		sum += b
	}
	fmt.Printf("  epochs            : %d (interval %d sequences each)\n", len(eps), cfg.Consensus.CheckpointInterval)
	fmt.Printf("  time (ms)         : total mean %.0f p95 %d — reports %.0f, agreement %.0f; GS_e compute %.0f per node on the epoch's path, %.0f in the background\n",
		meanI(tot), pctI(tot, 95), meanI(rep), meanI(agree), meanI(next), meanI(pre))
	fmt.Printf("  sizes             : report %.1f KB, epoch record %.1f KB (mean); %.1f MB of §5 messages in all\n",
		meanI(repB)/1e3, meanI(recB)/1e3, float64(sum)/1e6)
	var checks, match, ready, fetched int
	for _, e := range eps {
		checks, match, ready, fetched = checks+e.CQDigestChecks, match+e.CQDigestMatch, ready+e.CQPrecomputed, fetched+e.CQFetched
	}
	if checks > 0 {
		fmt.Printf("  leader's CQ       : %d replica checks — D(CQ) matched %d (%.1f%%), totals ready before E-PRE-PREPARE %d; %d reports fetched to fill records in\n",
			checks, match, 100*float64(match)/float64(checks), ready, fetched)
	}
	if cfg.Consensus.DigestReports() {
		var disputes, items, unbacked, backfilled, swept int
		var inline int64
		for _, e := range eps {
			disputes, items, unbacked, inline = disputes+e.Disputes, items+e.ProofItems, unbacked+e.UnbackedRows, inline+e.InlineEvidenceBytes
			backfilled, swept = backfilled+e.Backfilled, swept+e.Swept
		}
		format := cfg.Consensus.ReportFormat()
		fmt.Printf("  %-7s reports   : %d disputed instances, %d evidence items asked, %d unbacked rows, %.1f KB inline evidence\n",
			format, disputes, items, unbacked, float64(inline)/1e3)
		if format == config.ReportAttempt {
			fmt.Printf("  attempt backfill  : %d sets pulled as reports arrived, %d more swept once stable\n", backfilled, swept)
		}
	}
}

func meanI(v []int64) float64 {
	if len(v) == 0 {
		return 0
	}
	var s int64
	for _, x := range v {
		s += x
	}
	return float64(s) / float64(len(v))
}

func pctI(v []int64, p int) int64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]int64(nil), v...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[min(len(s)-1, len(s)*p/100)]
}

// historyDir is where launchCluster opens each node's per-sequence history
// (n<id>_history.jsonl, internal/node/seqhistory.go); empty means none.
var historyDir string

// openHistory opens nd's per-sequence history in historyDir, if set.
func openHistory(nd *node.Node) error {
	if historyDir == "" {
		return nil
	}
	if err := os.MkdirAll(historyDir, 0o755); err != nil {
		return fmt.Errorf("create history dir: %w", err)
	}
	return nd.OpenSequenceHistory(historyDir)
}

// ranAt is the proposers that ran a round of one request, for waitEpochs'
// count of each proposer's instances (one sequence number each): the designated
// proposer if its direct attempt answered or it answered after the broadcast
// (a crashed one answers neither), and the answering proposer if another.
func ranAt(directAnswered bool, designated, answered int, verified bool) []int {
	var out []int
	if directAnswered || (verified && answered == designated) {
		out = append(out, designated)
	}
	if verified && answered != designated {
		out = append(out, answered)
	}
	return out
}
