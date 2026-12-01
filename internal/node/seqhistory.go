package node

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/pb"
)

// Per-sequence history (n<id>_history.jsonl), for experiments only: one JSON
// line per sequence (p, n) this node holds a record of **that had a failure
// here** (historyFailed: unresolved, a final status other than COMMITTED, or
// more than one attempt), written once, when the sequence is resolved here
// (recordComplete: a final status and RESOLVED); a clean commit is not
// written. The line is the node's evidence record with its non-hash fields
// only — every bytes field (signature, hash, digest) dropped, as the message
// log does — and the client's prompt left out (the test set has it, by
// client and τc). No timestamps: timing lives in the bench JSONL. A
// background goroutine renders and writes; the protocol only appends to a
// queue, so it never waits on the file.

// HistoryName is the per-sequence history file of node id.
func HistoryName(id int32) string { return fmt.Sprintf("n%d_history.jsonl", id) }

// seqHistory is a node's history writer.
type seqHistory struct {
	on      atomic.Bool // open, read without the lock on the message path (instStats)
	mu      sync.Mutex
	open    bool
	pending map[instanceKey]bool // records created here not yet written
	queue   []historyItem        // handed off, not yet written
	wake    chan struct{}        // signalled on hand-off (buffered 1)
	done    chan struct{}        // closed by close; the writer drains and exits
	exited  chan struct{}        // closed when the writer has flushed and closed the file
}

// historyItem is one sequence's line, before rendering.
type historyItem struct {
	ev       *pb.InstanceEvidence // a clone of the record's evidence
	resolved bool
	stats    MsgStats
}

// historyLine is one sequence as written.
type historyLine struct {
	Node      int32           `json:"node"`
	Proposer  int32           `json:"proposer_id"`
	Seq       int64           `json:"seq_num"`
	Client    string          `json:"client_id,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"` // τc
	Type      string          `json:"type,omitempty"`
	Resolved  bool            `json:"resolved"` // false: still unresolved when the node closed
	Status    string          `json:"status"`   // this node's final status for the latest attempt
	Evidence  json.RawMessage `json:"evidence"` // the record: attempts, statuses, every proposer message held (non-hash fields)
	Messages  MsgStats        `json:"messages"` // what this node sent for the sequence (msgstats.go)
}

// OpenSequenceHistory starts writing this node's per-sequence history to
// dir/n<id>_history.jsonl (truncated). Without it nothing is tracked.
func (n *Node) OpenSequenceHistory(dir string) error {
	f, err := os.Create(filepath.Join(dir, HistoryName(n.id)))
	if err != nil {
		return fmt.Errorf("node %d: open history: %w", n.id, err)
	}
	h := &n.shist
	h.mu.Lock()
	h.open, h.pending = true, map[instanceKey]bool{}
	h.on.Store(true)
	h.wake, h.done, h.exited = make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
	h.mu.Unlock()
	go n.historyWriter(f)
	return nil
}

// historyTrack notes a new record of key, to be written once it resolves.
// Called with hist.mu held; takes only shist.mu (never the reverse order).
func (n *Node) historyTrack(key instanceKey) {
	h := &n.shist
	h.mu.Lock()
	if h.open {
		h.pending[key] = true
	}
	h.mu.Unlock()
}

// historyEmitLocked hands off rec's sequence if it is still pending — and
// only if it had a failure here (historyFailed); a sequence that committed
// cleanly is dropped unwritten. hist.mu must be held (rec is cloned under it).
func (n *Node) historyEmitLocked(key instanceKey, rec *instanceRecord, resolved bool) {
	h := &n.shist
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.open || !h.pending[key] {
		return
	}
	delete(h.pending, key)
	stats, _ := n.instStats.take(instLabel(key.proposer, key.seq))
	if !historyFailed(rec.ev, resolved) {
		return
	}
	h.queue = append(h.queue, historyItem{ev: proto.Clone(rec.ev).(*pb.InstanceEvidence), resolved: resolved, stats: stats})
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// historyFailed reports whether a sequence had a failure at this node: it
// never resolved, its final status is anything but COMMITTED, or it took more
// than one attempt (an earlier one failed).
func historyFailed(ev *pb.InstanceEvidence, resolved bool) bool {
	return !resolved || ev.GetStatus() != pb.Status_STATUS_COMMITTED || len(ev.GetPrevious()) > 0 || ev.GetAttempt() > 1
}

// writeResolvedHistory hands off every pending sequence now resolved here.
// Run each checkpoint tick.
func (n *Node) writeResolvedHistory() {
	h := &n.shist
	h.mu.Lock()
	if !h.open || len(h.pending) == 0 {
		h.mu.Unlock()
		return
	}
	keys := make([]instanceKey, 0, len(h.pending))
	for k := range h.pending {
		keys = append(keys, k)
	}
	h.mu.Unlock()
	for _, k := range keys {
		if !n.recordComplete(k) {
			continue
		}
		n.hist.mu.Lock()
		if rec := n.hist.recordLocked(k); rec != nil {
			n.historyEmitLocked(k, rec, true)
		}
		n.hist.mu.Unlock()
	}
}

// CloseSequenceHistory writes every sequence still pending (resolved: false
// unless it resolved meanwhile), flushes and closes the file. Call it after
// the server drains, like CloseMessageLog.
func (n *Node) CloseSequenceHistory() {
	h := &n.shist
	h.mu.Lock()
	if !h.open {
		h.mu.Unlock()
		return
	}
	keys := make([]instanceKey, 0, len(h.pending))
	for k := range h.pending {
		keys = append(keys, k)
	}
	h.mu.Unlock()
	for _, k := range keys {
		done := n.recordComplete(k)
		n.hist.mu.Lock()
		if rec := n.hist.recordLocked(k); rec != nil {
			n.historyEmitLocked(k, rec, done)
		}
		n.hist.mu.Unlock()
	}
	h.mu.Lock()
	h.open = false
	h.on.Store(false)
	close(h.done)
	h.mu.Unlock()
	<-h.exited
}

// historyWriter renders and writes handed-off sequences, flushing every
// second, until CloseSequenceHistory; then it drains the queue and exits.
func (n *Node) historyWriter(f *os.File) {
	h := &n.shist
	w := bufio.NewWriterSize(f, 1<<20)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	drain := func() {
		h.mu.Lock()
		items := h.queue
		h.queue = nil
		h.mu.Unlock()
		for _, it := range items {
			w.Write(n.renderHistory(it))
			w.WriteByte('\n')
		}
	}
	for {
		select {
		case <-h.wake:
			drain()
		case <-tick.C:
			drain()
			w.Flush()
		case <-h.done:
			drain()
			w.Flush()
			f.Close()
			close(h.exited)
			return
		}
	}
}

// renderHistory is it's line: the evidence with every prompt blanked and
// every bytes field dropped (renderMsg).
func (n *Node) renderHistory(it historyItem) []byte {
	ev := it.ev
	line := historyLine{Node: n.id, Proposer: ev.GetProposerId(), Seq: ev.GetSeqNum(), Resolved: it.resolved,
		Status: ev.GetStatus().String(), Messages: it.stats}
	if m := ev.GetClientRequest(); m != nil {
		line.Client, line.Timestamp, line.Type = m.GetClientId(), m.GetTimestamp(), m.GetType()
		m.Prompt = ""
	}
	for _, p := range ev.GetPrepares() {
		if m := p.GetClientRequest(); m != nil {
			m.Prompt = ""
		}
	}
	for _, a := range ev.GetAccepts() {
		if m := a.GetClientRequest(); m != nil {
			m.Prompt = ""
		}
	}
	line.Evidence = json.RawMessage(renderMsg(ev))
	b, err := json.Marshal(line)
	if err != nil {
		return []byte(fmt.Sprintf(`{"node":%d,"proposer_id":%d,"seq_num":%d,"error":%q}`, n.id, line.Proposer, line.Seq, err.Error()))
	}
	return b
}
