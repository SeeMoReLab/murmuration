package node

import (
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"murmuration/internal/pb"
)

// Message accounting, for telemetry only: the encoded size (proto.Size) of
// every node-to-node message (gRPC framing excluded), re-sends and retries
// included. Two views:
//   - msgStats, per client request, for the bench JSONL: an exchange is
//     counted at the node that made the call — its request and the reply it
//     got — so summing every node counts each message once;
//   - instStats, per instance (p, n), for the per-sequence history: what this
//     node itself sent — its requests (client side) and its replies (server
//     side, countReplied).
// A §5 message is attributed to its epoch (epochtel.go).

// MsgStats is what one request's (or one instance's) messages cost at one node.
type MsgStats struct {
	Msgs        int64            `json:"msgs"`         // protocol messages of the request's instances: requests and replies
	Bytes       int64            `json:"bytes"`        // their encoded bytes
	ByKind      map[string]int64 `json:"by_kind"`      // bytes by kind: PREPARE, PREPARED, ACCEPT, ACCEPTED, REJECT, RANK, RANKED, COMMIT, COMMIT_ACK
	RelayBytes  int64            `json:"relay_bytes"`  // relays' forwarded REQUESTs and the REPLYs they got (§6)
	FetchBytes  int64            `json:"fetch_bytes"`  // GetInstance / GetProposerMessage / GetRequestCommit and their replies
	ClientBytes int64            `json:"client_bytes"` // the client's REQUEST and the REPLY, at the node that served the client
}

// add counts one message of kind, b bytes, as protocol traffic.
func (s MsgStats) add(kind string, b int64) MsgStats {
	if s.ByKind == nil {
		s.ByKind = map[string]int64{}
	}
	s.Msgs++
	s.Bytes += b
	s.ByKind[kind] += b
	return s
}

// Add sums o into s.
func (s MsgStats) Add(o MsgStats) MsgStats {
	s.Msgs += o.Msgs
	s.Bytes += o.Bytes
	s.RelayBytes += o.RelayBytes
	s.FetchBytes += o.FetchBytes
	s.ClientBytes += o.ClientBytes
	for k, v := range o.ByKind {
		if s.ByKind == nil {
			s.ByKind = map[string]int64{}
		}
		s.ByKind[k] += v
	}
	return s
}

// statMap is an unbounded, mutex-guarded map of MsgStats. Unbounded on
// purpose: the bench takes it whole at the end of a run (TakeAllMsgStats),
// late messages included — COMMIT retries, fetches — and a run's requests
// outnumber telemetryCap.
type statMap struct {
	mu sync.Mutex
	m  map[string]MsgStats
}

// update replaces key's stats with f(current).
func (s *statMap) update(key string, f func(MsgStats) MsgStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[string]MsgStats{}
	}
	s.m[key] = f(s.m[key])
}

// take returns and removes key's stats.
func (s *statMap) take(key string) (MsgStats, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[key]
	delete(s.m, key)
	return v, ok
}

// takeAll returns and clears every key's stats.
func (s *statMap) takeAll() map[string]MsgStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.m
	s.m = nil
	return out
}

// TakeAllMsgStats returns and clears the messages this node sent, per request
// (RequestKey), every attempt and proposer included. The bench calls it once,
// at the end of a run.
func (n *Node) TakeAllMsgStats() map[string]MsgStats {
	return n.msgStats.takeAll()
}

// msgSize is m's encoded size, 0 for a nil or non-proto value.
func msgSize(m any) int64 {
	if pm, ok := m.(proto.Message); ok && pm != nil {
		return int64(proto.Size(pm))
	}
	return 0
}

// instLabel keys instStats.
func instLabel(p int32, seq int64) string { return fmt.Sprintf("%d/%d", p, seq) }

// requestKeyOf is the RequestKey of the client request this node's record of
// (p, seq) holds, "" if none.
func (n *Node) requestKeyOf(p int32, seq int64) string {
	n.hist.mu.Lock()
	defer n.hist.mu.Unlock()
	if rec := n.hist.recordLocked(instanceKey{p, seq}); rec != nil && rec.ev.ClientRequest != nil {
		return RequestKey(rec.ev.ClientRequest)
	}
	return ""
}

// countSent counts one RPC this node made — req, and reply if the call
// succeeded — under the request, instance or epoch it belongs to.
func (n *Node) countSent(method string, req, reply any, ok bool) {
	reqB := msgSize(req)
	var repB int64 // the reply's bytes, 0 if the call failed
	if ok {
		repB = msgSize(reply)
	}
	// proto counts a §4 exchange: its request kind, and the reply's.
	proto := func(key string, p int32, seq int64, kind string, replyKind string) {
		if key != "" {
			n.msgStats.update(key, func(s MsgStats) MsgStats {
				s = s.add(kind, reqB)
				if ok {
					s = s.add(replyKind, repB)
				}
				return s
			})
		}
		if n.shist.on.Load() { // this node sent the request; the reply is its peer's (countReplied there)
			n.instStats.update(instLabel(p, seq), func(s MsgStats) MsgStats { return s.add(kind, reqB) })
		}
	}
	switch r := req.(type) {
	case *pb.PrepareRequest:
		proto(RequestKey(r.GetClientRequest()), r.GetProposerId(), r.GetSeqNum(), "PREPARE", "PREPARED")
	case *pb.AcceptRequest:
		key := ""
		if m := r.GetClientRequest(); m != nil {
			key = RequestKey(m)
		} else {
			key = n.requestKeyOf(r.GetProposerId(), r.GetSeqNum())
		}
		replyKind := "ACCEPTED"
		if ar, _ := reply.(*pb.AcceptResponse); ar != nil && ar.GetReject() != nil {
			replyKind = "REJECT"
		}
		proto(key, r.GetProposerId(), r.GetSeqNum(), "ACCEPT", replyKind)
	case *pb.RankRequest:
		proto(n.requestKeyOf(r.GetProposerId(), r.GetSeqNum()), r.GetProposerId(), r.GetSeqNum(), "RANK", "RANKED")
	case *pb.CommitRequest:
		replyKind := "COMMIT_ACK"
		if cr, _ := reply.(*pb.CommitResponse); cr != nil && cr.GetReject() != nil {
			replyKind = "REJECT"
		}
		proto(n.requestKeyOf(r.GetProposerId(), r.GetSeqNum()), r.GetProposerId(), r.GetSeqNum(), "COMMIT", replyKind)
	case *pb.ClientRequest: // a relay's forwarded REQUEST (Submit), or a COMMIT fetch by request (GetRequestCommit)
		f := func(s MsgStats) MsgStats {
			if method == "GetRequestCommit" {
				s.FetchBytes += reqB + repB
			} else {
				s.RelayBytes += reqB + repB
			}
			return s
		}
		n.msgStats.update(RequestKey(r), f)
	case *pb.GetInstanceRequest:
		n.countFetch(r.GetProposerId(), r.GetSeqNum(), reqB+repB)
	case *pb.ProposerMessageRequest:
		n.countFetch(r.GetProposerId(), r.GetSeqNum(), reqB+repB)
	default:
		n.countCheckpointMsg(method, req, reply, reqB, repB, ok)
	}
}

// countFetch counts a fetch of instance (p, seq) — b bytes, request and reply.
func (n *Node) countFetch(p int32, seq int64, b int64) {
	f := func(s MsgStats) MsgStats { s.FetchBytes += b; return s }
	if key := n.requestKeyOf(p, seq); key != "" {
		n.msgStats.update(key, f)
	}
	if n.shist.on.Load() {
		n.instStats.update(instLabel(p, seq), f)
	}
}

// countReplied counts, for the per-sequence history, a §4 reply this node
// sent (PREPARED, ACCEPTED or REJECT, RANKED, a COMMIT's ack or REJECT).
func (n *Node) countReplied(req, resp any) {
	if !n.shist.on.Load() {
		return
	}
	var (
		p    int32
		seq  int64
		kind string
	)
	switch r := req.(type) {
	case *pb.PrepareRequest:
		p, seq, kind = r.GetProposerId(), r.GetSeqNum(), "PREPARED"
	case *pb.AcceptRequest:
		p, seq, kind = r.GetProposerId(), r.GetSeqNum(), "ACCEPTED"
		if ar, _ := resp.(*pb.AcceptResponse); ar != nil && ar.GetReject() != nil {
			kind = "REJECT"
		}
	case *pb.RankRequest:
		p, seq, kind = r.GetProposerId(), r.GetSeqNum(), "RANKED"
	case *pb.CommitRequest:
		p, seq, kind = r.GetProposerId(), r.GetSeqNum(), "COMMIT_ACK"
		if cr, _ := resp.(*pb.CommitResponse); cr != nil && cr.GetReject() != nil {
			kind = "REJECT"
		}
	default:
		return
	}
	b := msgSize(resp)
	n.instStats.update(instLabel(p, seq), func(s MsgStats) MsgStats { return s.add(kind, b) })
}

// countServed counts the client traffic this node serves: a client's REQUEST
// (Submit / Broadcast) and the REPLY it answers with.
func (n *Node) countServed(method string, req, resp any) {
	m, ok := req.(*pb.ClientRequest)
	if !ok || (method != "Submit" && method != "Broadcast") {
		return
	}
	b := msgSize(req) + msgSize(resp)
	n.msgStats.update(RequestKey(m), func(s MsgStats) MsgStats { s.ClientBytes += b; return s })
}
