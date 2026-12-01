package node

import (
	"testing"

	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
)

// TestSoloSignatures: the solo baseline's agent takes only a client-signed
// REQUEST, and the client takes only the agent's signed reply to that very
// request and answer.
func TestSoloSignatures(t *testing.T) {
	reg, nodeKeys, clientKeys, err := pki.NewInMemory([]int32{0, 1, 2, 3}, 4)
	if err != nil {
		t.Fatal(err)
	}
	sign := func(m *pb.ClientRequest, client string) *pb.ClientRequest {
		m.Signature = crypto.Sign(clientKeys[client], BuildClientRequestPayload(m))
		return m
	}
	m := sign(&pb.ClientRequest{MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 7, ClientId: "client-1"}, "client-1")

	// The agent's check of the REQUEST.
	if err := CheckClientRequest(reg, m); err != nil {
		t.Fatalf("signed request refused: %v", err)
	}
	for name, bad := range map[string]*pb.ClientRequest{
		"unsigned":       {MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 7, ClientId: "client-1"},
		"other's key":    sign(&pb.ClientRequest{MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 7, ClientId: "client-1"}, "client-2"),
		"prompt changed": {MsgType: KindRequest, Prompt: "3+3?", Type: "verification", Timestamp: 7, ClientId: "client-1", Signature: m.Signature},
		"unknown client": sign(&pb.ClientRequest{MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 7, ClientId: "client-9"}, "client-1"),
		"τc 0":           sign(&pb.ClientRequest{MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 0, ClientId: "client-1"}, "client-1"),
	} {
		if CheckClientRequest(reg, bad) == nil {
			t.Errorf("%s: request accepted", name)
		}
	}

	// The client's check of the reply.
	sig := crypto.Sign(nodeKeys[2], BuildSoloReplyPayload(2, m, "4"))
	if err := CheckSoloReply(reg, 2, m, "4", sig); err != nil {
		t.Fatalf("signed reply refused: %v", err)
	}
	other := sign(&pb.ClientRequest{MsgType: KindRequest, Prompt: "2+2?", Type: "verification", Timestamp: 8, ClientId: "client-1"}, "client-1")
	for name, c := range map[string]func() error{
		"answer changed":   func() error { return CheckSoloReply(reg, 2, m, "5", sig) },
		"other agent":      func() error { return CheckSoloReply(reg, 3, m, "4", sig) },
		"another request":  func() error { return CheckSoloReply(reg, 2, other, "4", sig) },
		"unsigned":         func() error { return CheckSoloReply(reg, 2, m, "4", nil) },
		"agent not in PKI": func() error { return CheckSoloReply(reg, 9, m, "4", sig) },
		"signed by another node": func() error {
			return CheckSoloReply(reg, 2, m, "4", crypto.Sign(nodeKeys[3], BuildSoloReplyPayload(2, m, "4")))
		},
	} {
		if c() == nil {
			t.Errorf("%s: reply accepted", name)
		}
	}
}
