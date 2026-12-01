package node

// Message log: every message this node sends or receives, and every message
// it rejects, one line each in n<id>_log.txt:
//
//	<timestamp>, <direction>, <message>
//
// timestamp is a node-local logical clock: it starts at 1 and is bumped,
// under one mutex, for every line written, so the lines of one file are in
// the order the node saw the events. direction is
//
//	incoming — anything about a message this node received: the receipt, a
//	           reply to its own RPC, or the rejection of a received message
//	           (with the reason);
//	outgoing — a message it sends or tries to send (logged before the send,
//	           so a failed send is logged too), including a handler's error
//	           response;
//	local    — its own bookkeeping, e.g. the status it records for an instance.
//
// Messages are rendered as single-line JSON without their bytes fields: in
// this protocol every bytes field is a signature, hash or digest.
//
// Wire traffic is logged by two gRPC interceptors (ServerInterceptor on the
// node's server, clientInterceptor on every connection it dials), so every
// RPC is covered, Byzantine nodes included, without touching the handlers.
// Rejections are logged where they are decided (logReject).
//
// Without OpenMessageLog every call here is a no-op.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"murmuration/internal/pb"
)

// Message-log directions.
const (
	dirIncoming = "incoming"
	dirOutgoing = "outgoing"
	dirLocal    = "local"
)

// senderKey is the gRPC metadata key a node's outgoing RPCs carry its id
// under, so the receiver can name the sender in its log. Logging only — never
// trusted for anything else.
const senderKey = "llmbft-from"

// msgLog is one node's message log file and logical clock.
type msgLog struct {
	mu sync.Mutex // held for each line: bump ts, write, release
	ts uint64     // the last timestamp written; the first line gets 1
	f  *os.File   // n<id>_log.txt; nil = logging off
}

// MessageLogName is the file name of node id's message log.
func MessageLogName(id int32) string {
	return fmt.Sprintf("n%d_log.txt", id)
}

// OpenMessageLog starts this node's message log at dir/n<id>_log.txt,
// truncating any earlier one: the clock restarts at 1, so appending would
// repeat timestamps.
func (n *Node) OpenMessageLog(dir string) error {
	f, err := os.Create(filepath.Join(dir, MessageLogName(n.id)))
	if err != nil {
		return fmt.Errorf("node %d: open message log: %w", n.id, err)
	}
	n.mlog.mu.Lock()
	defer n.mlog.mu.Unlock()
	if n.mlog.f != nil {
		n.mlog.f.Close()
	}
	n.mlog.f, n.mlog.ts = f, 0
	return nil
}

// CloseMessageLog closes the message log; later lines are dropped.
func (n *Node) CloseMessageLog() {
	n.mlog.mu.Lock()
	defer n.mlog.mu.Unlock()
	if n.mlog.f != nil {
		n.mlog.f.Close()
		n.mlog.f = nil
	}
}

// logLine writes one line: under the lock, bump the timestamp and write it.
// Unbuffered, so the file is complete up to a crash. It takes no other lock,
// so it may be called with any lock held.
func (n *Node) logLine(dir, text string) {
	n.mlog.mu.Lock()
	defer n.mlog.mu.Unlock()
	if n.mlog.f == nil {
		return
	}
	n.mlog.ts++
	fmt.Fprintf(n.mlog.f, "%d, %s, %s\n", n.mlog.ts, dir, text)
}

// logging reports whether the message log is open, so callers can skip
// rendering a message nobody will read.
func (n *Node) logging() bool {
	n.mlog.mu.Lock()
	defer n.mlog.mu.Unlock()
	return n.mlog.f != nil
}

// logMsg logs label followed by m without its signatures and digests. m is
// rendered before the lock is taken.
func (n *Node) logMsg(dir, label string, m any) {
	if !n.logging() {
		return
	}
	n.logLine(dir, label+": "+renderMsg(m))
}

// logReject logs, as incoming, that this node rejected a kind message from
// sender for instance (p, seq), and why.
func (n *Node) logReject(kind, sender string, p int32, seq int64, reason error) {
	if reason == nil {
		return
	}
	n.logLine(dirIncoming, fmt.Sprintf("rejected %s from %s (proposer %d seq %d): %v", kind, sender, p, seq, reason))
}

// logRefusal logs a proposer's kind message for (p, seq) as rejected when its
// handler answers it with err. A context error is not a rejection — the
// proposer gave up waiting, or this node stayed silent — and is skipped.
func (n *Node) logRefusal(kind string, p int32, seq int64, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	n.logReject(kind, nodeLabel(p), p, seq, err)
}

// logRequestReject logs, as incoming, that this node rejected client
// request m, and why.
func (n *Node) logRequestReject(m *pb.ClientRequest, reason error) {
	n.logLine(dirIncoming, fmt.Sprintf("rejected %s %s: %v", KindRequest, RequestKey(m), reason))
}

// logEpochReject logs, as incoming, that this node rejected node from's §5.2
// kind message for (view, epoch), and why.
func (n *Node) logEpochReject(kind string, from int32, view, epoch uint64, reason error) {
	n.logLine(dirIncoming, fmt.Sprintf("rejected %s from %s (view %d epoch %d): %v", kind, nodeLabel(from), view, epoch, reason))
}

// rejectReply logs the rejection of a peer's reply to this node's own kind
// message for round ref and returns err, for the proposer's response
// validators.
func (n *Node) rejectReply(kind string, from int32, ref roundRef, err error) error {
	n.logReject(kind, nodeLabel(from), ref.proposerID, ref.seqNum, err)
	return err
}

// nodeLabel names node id in the log.
func nodeLabel(id int32) string {
	return fmt.Sprintf("node %d", id)
}

// renderMsg renders m as single-line JSON without its bytes fields — in this
// protocol every bytes field is a signature, hash or digest; the rest, ES/GS
// included, is kept. Fields are in proto order. Unlike protojson, zero
// numbers and false bools are shown (node 0, epoch 0 and success:false
// matter here); only empty strings, empty lists and unset messages are left
// out.
func renderMsg(m any) string {
	pm, ok := m.(proto.Message)
	if !ok {
		return fmt.Sprintf("%v", m)
	}
	var b strings.Builder
	writeMsg(&b, pm.ProtoReflect())
	return b.String()
}

// writeMsg appends m as a JSON object.
func writeMsg(b *strings.Builder, m protoreflect.Message) {
	b.WriteByte('{')
	first := true // no comma before the first field
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.Kind() == protoreflect.BytesKind {
			continue // a signature, hash or digest
		}
		if (fd.IsList() || fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.StringKind) && !m.Has(fd) {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		writeString(b, string(fd.Name()))
		b.WriteByte(':')
		v := m.Get(fd)
		switch {
		case fd.IsList():
			l := v.List()
			b.WriteByte('[')
			for j := 0; j < l.Len(); j++ {
				if j > 0 {
					b.WriteByte(',')
				}
				writeValue(b, fd, l.Get(j))
			}
			b.WriteByte(']')
		case fd.IsMap():
			b.WriteByte('{')
			firstKey := true // no comma before the first entry
			v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
				if !firstKey {
					b.WriteByte(',')
				}
				firstKey = false
				writeString(b, k.String())
				b.WriteByte(':')
				writeValue(b, fd.MapValue(), mv)
				return true
			})
			b.WriteByte('}')
		default:
			writeValue(b, fd, v)
		}
	}
	b.WriteByte('}')
}

// writeValue appends one singular value of field fd.
func writeValue(b *strings.Builder, fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		writeMsg(b, v.Message())
	case protoreflect.StringKind:
		writeString(b, v.String())
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			writeString(b, string(ev.Name()))
		} else {
			b.WriteString(strconv.Itoa(int(v.Enum())))
		}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		b.WriteString(strconv.FormatFloat(v.Float(), 'g', -1, 64))
	default: // bools and integers
		b.WriteString(v.String())
	}
}

// writeString appends s as a JSON string; newlines are escaped, so a message
// stays on one line.
func writeString(b *strings.Builder, s string) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.Encode(s) // a string always encodes
	b.Write(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
}

// ServerInterceptor logs every RPC this node serves: the request as incoming,
// then the reply (or the error it answers with) as outgoing.
func (n *Node) ServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		method := path.Base(info.FullMethod)
		from := "client"
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if v := md.Get(senderKey); len(v) > 0 {
				from = "node " + v[0]
			}
		}
		n.logMsg(dirIncoming, method+" from "+from, req)
		if n.crashSilent() { // received, and nothing more: held until the caller gives up
			n.stayQuiet(ctx)
			return nil, fmt.Errorf("byzantine: crash_silent")
		}
		resp, err := handler(ctx, req)
		if err == nil {
			if from == "client" {
				n.countServed(method, req, resp) // telemetry: the client's REQUEST and REPLY (msgstats.go)
			} else {
				n.countReplied(req, resp) // telemetry: this node's reply, for its per-sequence history
			}
		}
		if err != nil {
			n.logLine(dirOutgoing, fmt.Sprintf("%s error to %s: %v", method, from, err))
		} else {
			n.logMsg(dirOutgoing, method+" reply to "+from, resp)
		}
		return resp, err
	}
}

// clientInterceptor logs every RPC this node makes: the request as outgoing
// before it is sent, then the reply (or the error) as incoming. It also tags
// the call with this node's id (senderKey) for the receiver's log.
func (n *Node) clientInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	name := path.Base(method)
	to := n.targetLabel(cc.Target())
	n.logMsg(dirOutgoing, name+" to "+to, req)
	ctx = metadata.AppendToOutgoingContext(ctx, senderKey, strconv.Itoa(int(n.id)))
	err := invoker(ctx, method, req, reply, cc, opts...)
	n.countSent(name, req, reply, err == nil) // telemetry: this message's bytes (msgstats.go)
	if err != nil {
		n.logLine(dirIncoming, fmt.Sprintf("%s error from %s: %v", name, to, err))
	} else {
		n.logMsg(dirIncoming, name+" reply from "+to, reply)
	}
	return err
}

// targetLabel names the party at a dialed address: "node k" for a configured
// node, else the address itself (a client's callback server).
func (n *Node) targetLabel(addr string) string {
	for _, nc := range n.cfg.Nodes {
		if nc.Address == addr {
			return nodeLabel(nc.ID)
		}
	}
	return addr
}
