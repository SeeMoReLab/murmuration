package node

import (
	"sync"

	"murmuration/internal/pb"

	"google.golang.org/protobuf/proto"
)

// Sharing identical evidence across checkpoint reports (memory only). The
// reports of one interval repeat the same signed messages — every reporter
// holds the proposer's PREPARE / ACCEPT / RANK / COMMIT and the client's m of
// each instance, byte for byte — and decoding N reports gives N copies of
// each. evidenceIntern keeps the first copy of each message per instance and
// points every later report's slot at it when it is the same bytes. Each
// report keeps its own object, reporter, signature, statuses and slot list,
// so it encodes to exactly the bytes its reporter signed (verifyReport,
// reportDigest, D(CQ) and d_e are unchanged). A message that differs —
// equivocation, a COMMIT only one reporter holds — keeps its own copy.
//
// Shared messages are read-only: nothing may write into a message taken from
// a stored report.

// evidenceIntern is the shared messages of one interval (p, cp) of a
// proposer: n → kind + signature → the copy kept.
type evidenceIntern struct {
	mu   sync.Mutex
	msgs map[int64]map[string]proto.Message
}

func newEvidenceIntern() *evidenceIntern {
	return &evidenceIntern{msgs: make(map[int64]map[string]proto.Message)}
}

// report returns r with every signed message of its records replaced by the
// copy already kept for it, if one is the same bytes; first-seen messages
// are kept. r itself is not modified (it may be in use elsewhere): the
// report and its records are new objects, field for field r's.
func (x *evidenceIntern) report(r *pb.CheckpointReport) *pb.CheckpointReport {
	out := &pb.CheckpointReport{
		MsgType:    r.MsgType,
		ProposerId: r.ProposerId,
		Cp:         r.Cp,
		ReporterId: r.ReporterId,
		Signature:  r.Signature,
		Rows:       r.Rows, // optimistic reports: digests only, nothing to share
	}
	out.ProtoReflect().SetUnknown(r.ProtoReflect().GetUnknown())
	if r.Instances != nil {
		out.Instances = make([]*pb.InstanceEvidence, len(r.Instances))
	}
	if r.Evidence != nil {
		out.Evidence = make([]*pb.InstanceEvidence, len(r.Evidence))
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for i, ev := range r.Instances {
		out.Instances[i] = x.instance(ev)
	}
	for i, ev := range r.Evidence {
		out.Evidence[i] = x.instance(ev)
	}
	return out
}

// instance is report for one record. x.mu must be held.
func (x *evidenceIntern) instance(ev *pb.InstanceEvidence) *pb.InstanceEvidence {
	if ev == nil {
		return nil
	}
	byKey := x.msgs[ev.SeqNum]
	if byKey == nil {
		byKey = make(map[string]proto.Message)
		x.msgs[ev.SeqNum] = byKey
	}
	out := &pb.InstanceEvidence{
		ProposerId: ev.ProposerId,
		SeqNum:     ev.SeqNum,
		Prepares:   shareAll(byKey, KindPrepare, ev.Prepares, (*pb.PrepareRequest).GetProposerSig),
		Accepts:    shareAll(byKey, KindAccept, ev.Accepts, (*pb.AcceptRequest).GetProposerSig),
		Ranks:      shareAll(byKey, KindRank, ev.Ranks, (*pb.RankRequest).GetProposerSig),
		Commits:    shareAll(byKey, KindCommit, ev.Commits, (*pb.CommitRequest).GetProposerSig),
		Status:     ev.Status,
		Detail:     ev.Detail,
		Attempt:    ev.Attempt,
		Previous:   ev.Previous,
	}
	if ev.ClientRequest != nil {
		out.ClientRequest = shareOne(byKey, "REQUEST", ev.ClientRequest.GetSignature(), ev.ClientRequest)
	}
	out.ProtoReflect().SetUnknown(ev.ProtoReflect().GetUnknown())
	return out
}

// shareAll is shareOne over a list, keeping a nil list nil.
func shareAll[T proto.Message](byKey map[string]proto.Message, kind string, xs []T, sig func(T) []byte) []T {
	if xs == nil {
		return nil
	}
	out := make([]T, len(xs))
	for i, m := range xs {
		out[i] = shareOne(byKey, kind, sig(m), m)
	}
	return out
}

// shareOne returns the kept copy of m (same kind and signature, same bytes),
// or keeps m as that copy if none is kept yet. A different message under the
// same key keeps its own copy.
func shareOne[T proto.Message](byKey map[string]proto.Message, kind string, sig []byte, m T) T {
	k := kind + "\x00" + string(sig)
	if have, ok := byKey[k]; ok {
		if h, ok := have.(T); ok && proto.Equal(h, m) {
			return h
		}
		return m
	}
	byKey[k] = m
	return m
}

// internFor returns the shared messages of interval (p, cp), creating them.
func (n *Node) internFor(p int32, cp int64) *evidenceIntern {
	n.ckpt.mu.Lock()
	defer n.ckpt.mu.Unlock()
	byCP := n.ckpt.intern[p]
	if byCP == nil {
		byCP = make(map[int64]*evidenceIntern)
		n.ckpt.intern[p] = byCP
	}
	x := byCP[cp]
	if x == nil {
		x = newEvidenceIntern()
		byCP[cp] = x
	}
	return x
}
