package main

import (
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/node"
)

// An epoch's merged record takes the first report, the leader's quorum and
// E-PRE-PREPARE, and the median stable, and sums the nodes' §5 bytes.
func TestMergeEpochSpans(t *testing.T) {
	cfg := &config.Config{}
	cfg.Consensus.TotalNodes, cfg.Consensus.CheckpointInterval = 4, 10
	view := func(id int32, report, quorum, pp, prepared, stable int64) node.EpochTelemetry {
		return node.EpochTelemetry{Node: id, Epoch: 3, Leader: 0, Proposer: 2, CP: 30,
			ReportBuiltMs: report, QuorumMs: quorum, PrePrepareMs: pp, PreparedMs: prepared, StableMs: stable,
			NextEpochUs: 2000, ReportBytes: 1000 * int64(id+1),
			Bytes: map[string]int64{"CHECKPOINT": 100, "E-PREPARE": 10}, Msgs: map[string]int64{"CHECKPOINT": 2, "E-PREPARE": 2}}
	}
	ts := []node.EpochTelemetry{
		view(0, 1000, 1200, 1500, 1600, 1700), // the leader
		view(1, 1050, 1210, 1510, 1610, 1720),
		view(2, 1100, 1220, 1520, 1620, 1740),
		view(3, 1150, 1230, 1530, 1630, 1800),
	}
	e := mergeEpoch(3, ts, cfg, "testset")
	if e.ReportMs != 200 || e.LeaderWaitMs != 300 || e.TotalMs != 740 || e.AgreementMs != 240 || e.StableSpreadMs != 100 {
		t.Errorf("spans: report %d leader wait %d agreement %d total %d spread %d", e.ReportMs, e.LeaderWaitMs, e.AgreementMs, e.TotalMs, e.StableSpreadMs)
	}
	if e.Bytes != 440 || e.BytesByKind["CHECKPOINT"] != 400 || e.Msgs != 16 {
		t.Errorf("bytes %d by kind %v msgs %d", e.Bytes, e.BytesByKind, e.Msgs)
	}
	if e.ReportBytesMean != 2500 || e.ReportBytesMax != 4000 || e.NextEpochMsMean != 2 || e.Nodes != 4 || e.Interval != 10 {
		t.Errorf("record: %+v", e)
	}
}
