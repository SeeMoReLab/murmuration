package node

import (
	"bytes"
	"crypto/ed25519"
	"fmt"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
)

// This file carries the client's authorization all the way to the validators.
//
// The paper's Protocol 1 (§3) has the proposer multicast ⟨⟨ACCEPT, n, s(t),
// d_m⟩_σp, m⟩ — the proposal *and* the client's original signed request m. That
// second element is not packaging: it is what lets each replica confirm for
// itself that an authorized client asked for the work.
//
// Without it a validator only sees the task as the proposer reports it, so a
// Byzantine proposer can invent a task no client submitted and have the cluster
// compute, vote on, and sign a reply for it — with every signature verifying,
// because nothing ever tied the task back to a client.

// BuildClientRequestPayload encodes the payload a client signs over its
// REQUEST. The proposer (in Submit) and every validator (in
// verifyClientAuthorization) must agree on this byte-for-byte, so it lives in
// one place.
//
//	MakePayload(msg_type, prompt, type, Int64(timestamp), client_id)
//
// This is the paper's REQUEST m = ⟨REQUEST, t, type, τc, c⟩σc (§3.1), field
// for field and in its order. `timestamp` is τc: the client's strictly
// increasing sequence number, not wall-clock time — with client_id it names
// the request (RequestKey). `type` selects the protocol, required and
// validated in Submit; msg_type is the bare "REQUEST" (the protocol is
// `type`), checked in verifyClientSignature. There is no request id: nothing unsigned names a
// request.
func BuildClientRequestPayload(m *pb.ClientRequest) []byte {
	return crypto.MakePayload(
		[]byte(m.MsgType),
		[]byte(m.Prompt),
		[]byte(m.Type),
		crypto.Int64Bytes(m.Timestamp),
		[]byte(m.ClientId),
	)
}

// ClientRequestDigest is d_m = D(m): the digest of the client's signed
// REQUEST, signature included, that every proposer and replica message binds
// (paper §3: ⟨…, p, n, ES, d_m, …⟩). It is what ties a message to its request
// — the prompt, type, τc and client all at once — so a verifier holding the
// attached m checks one digest instead of comparing fields. nil for a nil m.
func ClientRequestDigest(m *pb.ClientRequest) []byte {
	if m == nil {
		return nil
	}
	return crypto.HashFields(BuildClientRequestPayload(m), m.Signature)
}

// RequestKey names one request by its (c, τc) — the paper's request identity
// (§3.1: "the pair (c, τc) uniquely identifies a request"). It keys every
// per-request map: the proposer's rounds and the relay chains (request_handler.go),
// the in-flight accept rounds, and the telemetry the bench reads. Both
// fields are signed by the client, so nobody but the client can make two
// requests share a key — and a client that signs two prompts under one τc
// gets one outcome, the first, as "process each request at most once" asks.
func RequestKey(m *pb.ClientRequest) string {
	return fmt.Sprintf("%s/%d", m.GetClientId(), m.GetTimestamp())
}

// checkRequestDigest requires dm to be D(m) of the attached client request:
// the one binding between a message and the request it serves.
func checkRequestDigest(dm []byte, m *pb.ClientRequest) error {
	if m == nil {
		return fmt.Errorf("no client request attached")
	}
	if !bytes.Equal(dm, ClientRequestDigest(m)) {
		return fmt.Errorf("request digest d_m does not match the attached client request")
	}
	return nil
}

// verifyClientAuthorization checks that a message carries the client's
// signed REQUEST m and that m is the request the message's signed d_m names.
//
// Binding by d_m is what makes the authorization non-transferable: a proposer
// holding one genuinely signed request cannot attach it to different work,
// because the work is m itself (its prompt is read from m, never from an
// unsigned field) and every proposer and replica message signs D(m).
//
// Authorization is always required: a message with no attached, signed
// client REQUEST is refused. Returns nil only when m is present, matches dm,
// and is validly signed by the client it names.
//
// The protocol the round runs is checked separately (checkRequestedProtocol),
// because a mismatch is recorded as a refusal rather than dropped.
func (n *Node) verifyClientAuthorization(m *pb.ClientRequest, dm []byte) error {
	if m == nil {
		return fmt.Errorf("no client request attached")
	}
	payload := BuildClientRequestPayload(m) // built once: for d_m and for the signature
	if !bytes.Equal(dm, crypto.HashFields(payload, m.Signature)) {
		return fmt.Errorf("request digest d_m does not match the attached client request")
	}
	return n.verifyClientSignaturePayload(m, payload)
}

// verifyClientAuthorizationSkip is verifyClientAuthorization that, when skip
// (dm already verified here), checks only that m is the request dm names.
func (n *Node) verifyClientAuthorizationSkip(m *pb.ClientRequest, dm []byte, skip bool) error {
	if !skip {
		return n.verifyClientAuthorization(m, dm)
	}
	if err := checkRequestDigest(dm, m); err != nil {
		return err
	}
	n.skipVerify()
	return nil
}

// verifyClientSignature checks m is signed by the key the PKI registers for
// m.ClientId. The request carries no key: the client only signs, and the key
// comes from the PKI — so a proposer that mints its own keypair cannot pass a
// task off as any client's, and an unregistered client_id is refused outright.
// Shared by the proposer (Submit) and every validator. It also requires
// msg_type to be "REQUEST" (the paper's KIND; the protocol is only in
// `type`), and τc ≥ 1, since (c, τc) is the request's identity.
func (n *Node) verifyClientSignature(m *pb.ClientRequest) error {
	return n.verifyClientSignaturePayload(m, BuildClientRequestPayload(m))
}

// verifyClientSignaturePayload is verifyClientSignature given payload = BuildClientRequestPayload(m).
func (n *Node) verifyClientSignaturePayload(m *pb.ClientRequest, payload []byte) error {
	return checkClientRequest(n.reg, m, payload, n.verify)
}

// CheckClientRequest is a node's check of a client's REQUEST, for a party with
// no Node: the solo baseline's agent (cmd/bench -solo-node). Same rules.
func CheckClientRequest(reg *pki.Registry, m *pb.ClientRequest) error {
	return checkClientRequest(reg, m, BuildClientRequestPayload(m), crypto.Verify)
}

// checkClientRequest holds the rules: signed, τc ≥ 1, msg_type REQUEST, and
// the signature verifying under the PKI's key for m.client_id (verify runs it).
func checkClientRequest(reg *pki.Registry, m *pb.ClientRequest, payload []byte, verify func(ed25519.PublicKey, []byte, []byte) bool) error {
	if len(m.Signature) == 0 {
		return fmt.Errorf("client request is unsigned")
	}
	if m.Timestamp <= 0 {
		// τc names the request (RequestKey); 0 would let repeated prompts of
		// one client collide on one d_m and one key.
		return fmt.Errorf("client request timestamp τc=%d: must be ≥ 1", m.Timestamp)
	}
	if m.MsgType != KindRequest {
		return fmt.Errorf("client request msg_type %q, want %q", m.MsgType, KindRequest)
	}
	pub, ok := reg.Client(m.ClientId)
	if !ok {
		return fmt.Errorf("unknown client %q (not in the PKI)", m.ClientId)
	}
	if !verify(pub, payload, m.Signature) {
		return fmt.Errorf("invalid client signature for %q", m.ClientId)
	}
	return nil
}

// checkRequestedProtocol reports whether the protocol a proposer runs
// (from its signed msg_type) is the one the client signed in m.type. The two
// are signed by different parties, so a mismatch is provable, and a validator
// refuses it: otherwise a proposer could, say, run a verification request as
// ranking — which has no accept round — and dodge the wrong-answer rule.
func checkRequestedProtocol(m *pb.ClientRequest, running config.ConsensusMode) error {
	if mode, err := config.ParseMode(m.Type); err != nil || mode != running { // parsed as Submit parses it
		return fmt.Errorf("proposer runs %q but the client asked for %q", running, m.Type)
	}
	return nil
}
