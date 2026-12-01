package node

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// TestRenderMsgDropsSignaturesAndDigestsKeepsES pins what the message log
// shows: every bytes field (signatures, hashes, digests) is gone at every
// depth, and the rest — the ES's GS rows, and zero ids, included — is kept.
func TestRenderMsgDropsSignaturesAndDigestsKeepsES(t *testing.T) {
	es := &pb.EpochState{Epoch: 3, Gs: []*pb.NodeCheckpoint{
		{NodeId: 0, Cp: 10, Pr: 1.5, Sq: []*pb.FamilySQ{{Family: "verification", Sq: 0.7}}},
	}}
	commit := &pb.CommitRequest{
		MsgType:       "COMMIT/selection",
		ProposerId:    0,
		RequestDigest: []byte("d_m"),
		SolutionHash:  []byte("d_s"),
		ProposerSig:   []byte("sig"),
		Accepted: []*pb.Accepted{{
			NodeId: 1, Epoch: es.Epoch, CandidateSetHash: []byte("D(C)"), Signature: []byte("sig"),
		}},
		Candidates: []*pb.Prepared{{NodeId: 3, Answer: "line one\nline two", Signature: []byte("sig"), Epoch: es.Epoch}},
		Rankings:   []*pb.Ranked{{NodeId: 2, Order: []int32{3}, Signature: []byte("sig"), Es: es}}, // a RANKED carries the full ES
	}
	// A nested client request (here on an ACCEPT/verification, the one
	// message besides PREPARE that carries m) loses its signature too.
	accept := &pb.AcceptRequest{
		MsgType:       "ACCEPT/verification",
		ProposerSig:   []byte("sig"),
		ClientRequest: &pb.ClientRequest{ClientId: "client-1", Timestamp: 7, Prompt: "q", Signature: []byte("csig")},
	}

	out := renderMsg(commit) + renderMsg(accept)
	for _, gone := range []string{"signature", "proposer_sig", "request_digest", "solution_hash", "candidate_set_hash"} {
		if strings.Contains(out, gone) {
			t.Errorf("rendered message still has %s: %s", gone, out)
		}
	}
	for _, kept := range []string{`"msg_type":"COMMIT/selection"`, `"proposer_id":0`, `"epoch":3`, `"node_id":0,"cp":10,"pr":1.5`, `"family":"verification"`, `"client_id":"client-1"`, `"timestamp":7`, `"answer":"line one\nline two"`} {
		if !strings.Contains(out, kept) {
			t.Errorf("rendered message lost %s: %s", kept, out)
		}
	}
	if strings.Contains(out, "\n") {
		t.Errorf("rendered message spans lines: %q", out)
	}
	if len(commit.ProposerSig) == 0 || len(commit.Accepted[0].Signature) == 0 {
		t.Error("rendering changed the message")
	}
}

// TestMessageLogTimestamps pins the logical clock: concurrent writers get
// timestamps 1..N, each once, in file order, every line
// "<ts>, <direction>, <message>".
func TestMessageLogTimestamps(t *testing.T) {
	n := New(2, &config.Config{}, nil, nil, nil, nil, nil)
	dir := t.TempDir()
	if err := n.OpenMessageLog(dir); err != nil {
		t.Fatal(err)
	}

	const writers, each = 8, 50
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				n.logLine(dirLocal, "event")
			}
		}()
	}
	wg.Wait()
	n.CloseMessageLog()
	n.logLine(dirLocal, "after close") // dropped

	f, err := os.Open(filepath.Join(dir, "n2_log.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	want := 1 // the next timestamp expected
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.SplitN(sc.Text(), ", ", 3)
		if len(parts) != 3 || parts[1] != dirLocal || parts[2] != "event" {
			t.Fatalf("malformed line %q", sc.Text())
		}
		if ts, _ := strconv.Atoi(parts[0]); ts != want {
			t.Fatalf("line %d has timestamp %s", want, parts[0])
		}
		want++
	}
	if want-1 != writers*each {
		t.Fatalf("%d lines, want %d", want-1, writers*each)
	}
}
