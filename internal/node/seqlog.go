package node

import (
	"sync/atomic"

	"murmuration/internal/config"
	"murmuration/internal/pb"
)

// Sequence numbers. A checkpoint interval of a proposer is only reportable
// when every n in it has data at the reporter (history.go), so a proposer must
// never use an n that no replica ever hears of: n is assigned only just before
// the instance's first message goes out, never earlier, so a generation error
// consumes none.
//
// n lives in memory only, like the ES, the history and the epochs: every run
// starts at n=1. A node restarted in the middle of a run starts at n=1 again,
// and so signs a second first message for an n it already used — proposer
// equivocation in the replicas' eyes. Restart the whole cluster, never one node.

// assignSeq returns this proposer's next sequence number. Callers must pass it
// to beginInstance before sending anything for it.
func (n *Node) assignSeq() int64 {
	return atomic.AddInt64(&n.seqNum, 1)
}

// beginInstance records instance seq's first message (accept or prepare,
// whichever the protocol sends first) in this node's own history, before the
// message is sent.
func (n *Node) beginInstance(seq int64, accept *pb.AcceptRequest, prepare *pb.PrepareRequest, protocol config.ConsensusMode) {
	if accept != nil {
		n.recordAccept(accept, protocol)
	}
	if prepare != nil {
		n.recordPrepare(prepare, protocol)
	}
}

// endInstance closes this proposer's own instance seq: if it did not commit
// (a committed one was already finalized when its COMMIT was built), its own
// record gets PARTIAL ("round_failed").
func (n *Node) endInstance(seq int64, committed bool) {
	if !committed {
		n.setStatus(instanceKey{n.id, seq}, pb.Status_STATUS_PARTIAL, "round_failed")
	}
}

// SeqNumForTest returns the last sequence number assigned.
func (n *Node) SeqNumForTest() int64 {
	return atomic.LoadInt64(&n.seqNum)
}

// SkipSeqForTest consumes a sequence number without sending anything for it —
// a Byzantine proposer leaving a hole no replica can ever fill. Production
// code must never use this.
func (n *Node) SkipSeqForTest() int64 {
	return n.assignSeq()
}
