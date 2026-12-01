package node

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"murmuration/internal/pb"
)

// A round's messages land on its request, by kind, request and reply each
// counted once; a failed call counts only its request; client traffic is
// counted where it is served.
func TestMessagesCountedPerRequest(t *testing.T) {
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	m := &pb.ClientRequest{ClientId: "client-0", Timestamp: 1, Type: "selection", Prompt: "q"}

	prep := &pb.PrepareRequest{ProposerId: 0, SeqNum: 1, ClientRequest: m}
	cand := &pb.Prepared{NodeId: 1, Answer: "an answer"}
	n.countSent("Prepare", prep, cand, true)
	acc := &pb.AcceptRequest{ProposerId: 0, SeqNum: 1, ClientRequest: m, ProposedAnswer: "an answer"}
	n.countSent("Accept", acc, &pb.AcceptResponse{Reject: &pb.Reject{NodeId: 1}}, true)
	n.countSent("Accept", acc, nil, false) // failed: the request went out, no reply came
	n.countServed("Submit", m, &pb.ClientResponse{Answer: "an answer"})

	s := n.TakeAllMsgStats()[RequestKey(m)]
	if s.Msgs != 5 {
		t.Fatalf("msgs = %d, want 5 (PREPARE, PREPARED, ACCEPT, REJECT, ACCEPT)", s.Msgs)
	}
	want := map[string]int64{"PREPARE": msgSize(prep), "PREPARED": msgSize(cand), "ACCEPT": 2 * msgSize(acc), "REJECT": msgSize(&pb.AcceptResponse{Reject: &pb.Reject{NodeId: 1}})}
	var sum int64
	for k, v := range want {
		if s.ByKind[k] != v {
			t.Errorf("%s bytes = %d, want %d", k, s.ByKind[k], v)
		}
		sum += v
	}
	if s.Bytes != sum {
		t.Errorf("bytes = %d, want %d", s.Bytes, sum)
	}
	if s.ClientBytes == 0 {
		t.Error("the served REQUEST and REPLY were not counted")
	}
	if len(n.TakeAllMsgStats()) != 0 {
		t.Error("TakeAllMsgStats did not clear")
	}
}

// An epoch's telemetry: its report and quorum, seen by (p, cp) before the
// epoch is known, fold into it at stable, with the §5 bytes of each kind.
func TestEpochTelemetryFoldsItsInterval(t *testing.T) {
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	rec := &pb.EpochRecord{Epoch: 1, ProposerId: 2, Cp: 10}
	pp := &pb.PrePrepare{Epoch: 1, View: 0, LeaderId: 0, Record: rec}

	n.countSent("SubmitCheckpoint", &pb.CheckpointReport{ProposerId: 2, Cp: 10, ReporterId: 0}, &pb.CheckpointAck{}, true)
	n.telReportBuilt(2, 10, 500, time.Millisecond)
	n.telQuorum(2, 10)
	n.telPrePrepare(pp)
	n.countSent("EpochPrePrepare", pp, &pb.EpochAck{}, true)
	n.countSent("EpochPrepare", &pb.EpochVote{Epoch: 1}, &pb.EpochAck{}, true)
	n.countSent("EpochCommit", &pb.EpochVote{Epoch: 1}, nil, false)
	n.telPrepared(1)
	n.telNextEpoch(1, 3*time.Millisecond)
	if got := n.TakeEpochs(); len(got) != 0 {
		t.Fatalf("an epoch not yet stable was taken: %+v", got)
	}
	n.telStable(1, 0, 2, 10, nil)
	n.telCertBytes(1, &pb.EpochCertificate{Record: rec, Commits: []*pb.EpochVote{{Epoch: 1}}})

	got := n.TakeEpochs()
	if len(got) != 1 {
		t.Fatalf("epochs = %d, want 1", len(got))
	}
	e := got[0]
	if e.Proposer != 2 || e.CP != 10 || e.ReportBytes != 500 || e.BuildReportUs != 1000 || e.NextEpochUs != 3000 {
		t.Errorf("fields: %+v", e)
	}
	if e.ReportBuiltMs == 0 || e.QuorumMs == 0 || e.PrePrepareMs == 0 || e.PreparedMs == 0 || e.StableMs < e.PrePrepareMs {
		t.Errorf("times: built %d quorum %d pp %d prepared %d stable %d", e.ReportBuiltMs, e.QuorumMs, e.PrePrepareMs, e.PreparedMs, e.StableMs)
	}
	for _, k := range []string{"CHECKPOINT", "E-PRE-PREPARE", "E-PREPARE", "E-COMMIT"} {
		if e.Bytes[k] == 0 {
			t.Errorf("no %s bytes: %v", k, e.Bytes)
		}
	}
	if e.Msgs["E-COMMIT"] != 1 || e.Msgs["E-PREPARE"] != 2 {
		t.Errorf("msgs %v, want E-PREPARE 2 (vote + ack), E-COMMIT 1 (failed send)", e.Msgs)
	}
	if e.CertBytes == 0 || e.PrePrepareBytes == 0 {
		t.Errorf("sizes: cert %d pre-prepare %d", e.CertBytes, e.PrePrepareBytes)
	}
	if len(n.etel.byOp) != 0 {
		t.Error("the interval's entry was not folded into its epoch")
	}
}

// A sequence's history line: written once, only for a sequence with a
// failure, its prompt left out, no bytes fields; a sequence that committed
// cleanly is not written.
func TestSequenceHistoryLine(t *testing.T) {
	dir := t.TempDir()
	n := New(0, simConfig(), nil, nil, nil, nil, nil)
	if err := n.OpenSequenceHistory(dir); err != nil {
		t.Fatal(err)
	}
	m := &pb.ClientRequest{ClientId: "client-1", Timestamp: 7, Type: "verification", Prompt: "secret prompt", Signature: []byte("sig")}
	key := instanceKey{1, 3}
	n.hist.mu.Lock()
	n.hist.proposerLocked(1).recs[3] = &instanceRecord{ev: &pb.InstanceEvidence{ProposerId: 1, SeqNum: 3, ClientRequest: m,
		Accepts: []*pb.AcceptRequest{{ProposerId: 1, SeqNum: 3, ClientRequest: m, ProposedAnswer: "42", ProposerSig: []byte("psig")}},
		Status:  pb.Status_STATUS_WRONG_ANSWER}}
	n.historyTrack(key)
	clean := &pb.ClientRequest{ClientId: "client-1", Timestamp: 8, Type: "verification", Prompt: "q"} // committed cleanly: not written
	n.hist.proposerLocked(1).recs[4] = &instanceRecord{ev: &pb.InstanceEvidence{ProposerId: 1, SeqNum: 4, ClientRequest: clean,
		Status: pb.Status_STATUS_COMMITTED}}
	n.historyTrack(instanceKey{1, 4})
	n.hist.mu.Unlock()
	n.countSent("Commit", &pb.CommitRequest{ProposerId: 1, SeqNum: 3}, &pb.CommitResponse{Applied: true}, true)

	n.CloseSequenceHistory()
	f, err := os.Open(filepath.Join(dir, HistoryName(0)))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) != 1 {
		t.Fatalf("lines = %d, want 1", len(lines))
	}
	var l historyLine
	if err := json.Unmarshal([]byte(lines[0]), &l); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, lines[0])
	}
	if l.Proposer != 1 || l.Seq != 3 || l.Client != "client-1" || l.Timestamp != 7 || l.Status != "STATUS_WRONG_ANSWER" {
		t.Errorf("line: %+v", l)
	}
	if l.Messages.ByKind["COMMIT"] == 0 {
		t.Errorf("the sequence's COMMIT bytes are missing: %+v", l.Messages)
	}
	for _, gone := range []string{"secret prompt", "signature", "proposer_sig"} {
		if strings.Contains(lines[0], gone) {
			t.Errorf("line holds %q: %s", gone, lines[0])
		}
	}
	if !strings.Contains(lines[0], `"42"`) {
		t.Errorf("the proposed answer is missing: %s", lines[0])
	}
}
