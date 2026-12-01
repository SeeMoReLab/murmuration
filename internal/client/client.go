// Package client is the paper's client (§3.1, §6) as an instance: its
// identity and signing key, its proposer preference list, its τc counter and
// its node connections, plus the failure handling that sends a request to
// the list's head and, failing that, broadcasts it to every node.
//
// cmd/client runs one instance; cmd/bench runs one per PKI client, in
// process, with many requests in flight on each. Every method is safe for
// concurrent use: the instance's mutable state (the list and τc) sits under
// one mutex that is never held across an RPC, so concurrent requests of one
// client don't serialize on each other, and different clients never contend.
package client

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/validator"
)

// Config is everything one client needs. Conns, PubKeys, Quorum and
// Validator are the cluster's; the rest is this client's own.
type Config struct {
	ID      string             // client-<i> (pki.ClientID): signs every request, nodes look its key up in the PKI
	Index   int                // i: seeds the preference list (node.InitialPreferenceOrder)
	Key     ed25519.PrivateKey // this client's signing key, from the PKI
	NodeIDs []int32            // every node, in config order (cfg.NodeIDs)

	Conns     map[int32]pb.PBFTNodeClient // node id → connection; reused by every request (safe for concurrent use)
	PubKeys   map[int32]ed25519.PublicKey // node id → public key, from the PKI, to verify every REPLY's proof
	Quorum    int                         // 2f+1, for CheckReplyProof
	Validator validator.Validator         // the cluster's ranking function: re-checks a selection REPLY's winner

	Timeout      func(config.ConsensusMode) time.Duration // t per request type: how long the direct attempt at the head may take (cfg.Consensus.ClientTimeout)
	RetryTimeout func(config.ConsensusMode) time.Duration // t_retry per request type: each node gives each proposer this long after a broadcast (cfg.Consensus.RetryTimeout); RequestWait uses it
	Failover     bool                                     // broadcast when the direct attempt yields no verified reply; false = direct attempt only

	SeqPath string               // where τc is persisted across runs (pki.ClientSeqPath); "" keeps it in memory
	Logf    func(string, ...any) // diagnostics (broadcast replies refused, rotations); nil is silent
}

// Client is one client. Build it with New.
type Client struct {
	cfg Config

	mu        sync.Mutex // guards pref, rotatedAt and seq; never held across an RPC
	pref      []int32    // the proposer preference list, head first; rotates as replies verify (paper §6)
	rotatedAt int64      // the τc whose verified reply last rotated pref (0: none yet)
	seq       int64      // the last τc reserved
}

// New builds a client: its preference list is the one every node seeds for it
// (node.InitialPreferenceOrder), and its τc resumes from SeqPath if that file
// exists — the nodes refuse a τc they have already applied, so a client that
// restarts its counter would have its requests refused as duplicates.
func New(cfg Config) (*Client, error) {
	if cfg.ID == "" || cfg.Key == nil {
		return nil, errors.New("client: ID and Key are required")
	}
	if cfg.Index < 0 || cfg.Index >= len(cfg.NodeIDs) {
		return nil, fmt.Errorf("client %s: index %d out of range: one client per node, and the cluster has %d nodes", cfg.ID, cfg.Index, len(cfg.NodeIDs))
	}
	c := &Client{cfg: cfg, pref: node.InitialPreferenceOrder(cfg.NodeIDs, cfg.Index)}
	if cfg.SeqPath != "" {
		data, err := os.ReadFile(cfg.SeqPath)
		switch {
		case err == nil:
			last, perr := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64) // the τc persisted by the previous run
			if perr != nil {
				c.logf("WARNING: corrupt client seq file %s: %v — starting from 0", cfg.SeqPath, perr)
			} else {
				c.seq = last
			}
		case !os.IsNotExist(err):
			return nil, fmt.Errorf("client %s: read seq file: %w", cfg.ID, err)
		}
	}
	return c, nil
}

// ID is this client's identity, client-<i>.
func (c *Client) ID() string { return c.cfg.ID }

// Fixed is a per-type timeout that is d for every type.
func Fixed(d time.Duration) func(config.ConsensusMode) time.Duration {
	return func(config.ConsensusMode) time.Duration { return d }
}

// RequestWait is a bound for one request of type mode's whole wait: t for
// the direct attempt, then two laps of the relays round the list, t_retry per
// proposer each. Callers that must end (the bench, the CLI) put it on the ctx
// they pass to Send; the relays themselves keep trying until the request commits.
func (c *Client) RequestWait(mode config.ConsensusMode) time.Duration {
	return c.RequestWaitLaps(mode, 2)
}

// RequestWaitLaps is RequestWait with laps relay laps in place of two.
func (c *Client) RequestWaitLaps(mode config.ConsensusMode, laps int) time.Duration {
	return c.cfg.Timeout(mode) + time.Duration(laps)*time.Duration(len(c.cfg.NodeIDs))*c.cfg.RetryTimeout(mode)
}

// Preference returns a copy of this client's proposer list, head first.
func (c *Client) Preference() []int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int32(nil), c.pref...)
}

// head is the proposer a new request goes to: the list's head as of the last
// verified reply.
func (c *Client) head() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pref[0]
}

// rotate moves proposerID to the head of the list, as a circular queue
// ([r1 r2 r3 r4] answered by r3 → [r3 r4 r1 r2]) — the update every node
// applies with the COMMIT (node.RotateToHead) — for the verified reply to
// this client's request tc, and only if tc is above every τc whose reply
// rotated the list before, as the nodes do (rotatePreference): with
// concurrent requests, the client and every node end on the proposer of its
// latest committed request whatever order the replies and COMMITs arrive in.
// Called only for a reply whose proof verified: proposer_id is bound into the
// REPLY signature, so nobody can reorder the list with a fake reply.
func (c *Client) rotate(proposerID int32, tc int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tc <= c.rotatedAt {
		return
	}
	c.rotatedAt = tc
	if c.pref[0] == proposerID {
		return
	}
	c.pref = node.RotateToHead(c.pref, proposerID)
	c.logf("%s: preference order is now %v", c.cfg.ID, c.pref)
}

// NewRequest builds and signs a request under this client's next τc, which is
// persisted (with SeqPath) before it returns, so a crash mid-request can only
// skip a τc, never reuse one. Gaps are fine: the nodes require τc strictly
// increasing per client, not contiguous.
func (c *Client) NewRequest(prompt string, typ config.ConsensusMode) *pb.ClientRequest {
	return c.newRequest(prompt, typ, 0)
}

// NewRequestAt builds and signs a request under a τc the caller chose (a
// cmd/testgen test set assigns each task its own), and moves this client's
// counter up to it, so a later NewRequest never reuses it.
func (c *Client) NewRequestAt(prompt string, typ config.ConsensusMode, ts int64) *pb.ClientRequest {
	return c.newRequest(prompt, typ, ts)
}

// newRequest reserves τc — ts, or the next one when ts is 0 — and signs the
// request with it. Reserve and persist run under one lock, so concurrent
// callers can't leave the file behind the high-water mark (a lower τc renamed
// last would, and a restart would hand out a used τc again).
func (c *Client) newRequest(prompt string, typ config.ConsensusMode, ts int64) *pb.ClientRequest {
	c.mu.Lock()
	if ts == 0 {
		ts = c.seq + 1
	}
	if ts > c.seq {
		c.seq = ts
		c.persistLocked()
	}
	c.mu.Unlock()

	req := &pb.ClientRequest{
		Prompt:    prompt,
		Timestamp: ts, // τc: the client's sequence number, never wall-clock time
		ClientId:  c.cfg.ID,
		Type:      string(typ),
		MsgType:   node.KindRequest,
	}
	// The one payload definition the proposer and every validator verify
	// against the PKI's key for this client (node.verifyClientSignature). No
	// key is sent.
	req.Signature = crypto.Sign(c.cfg.Key, node.BuildClientRequestPayload(req))
	return req
}

// persistLocked writes seq to SeqPath via a tmp file and a rename, so a crash
// mid-write never leaves a half-written file. Caller holds mu.
func (c *Client) persistLocked() {
	if c.cfg.SeqPath == "" {
		return
	}
	tmp := c.cfg.SeqPath + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(c.seq, 10)), 0o600); err != nil {
		c.logf("WARNING: persist client seq: %v", err)
		return
	}
	if err := os.Rename(tmp, c.cfg.SeqPath); err != nil {
		c.logf("WARNING: rename client seq file: %v", err)
	}
}

// Result is what one request came to.
type Result struct {
	Resp       *pb.ClientResponse // the verified reply; nil if none came
	Designated int32              // where the direct attempt went: the list's head when sent, or the caller's target
	Proposer   int32              // the proposer whose reply verified (its signed proposer_id); -1 if none
	FailedOver bool               // the direct attempt yielded no verified reply, so the request was broadcast

	// DirectErr is why the direct attempt didn't count — the timer t fired,
	// a transport error, a failure answer, or a reply whose proof the client
	// refused (then DirectRefused) — nil if it succeeded.
	DirectErr     error
	DirectRefused bool               // the direct attempt claimed success but its proof didn't verify
	DirectResp    *pb.ClientResponse // the direct attempt's answer, verified or not (nil on a transport error)

	DirectMs int64 // the direct attempt's wall time
	TotalMs  int64 // the whole request's wall time, failover included
	DirectUs int64 // DirectMs in µs
	TotalUs  int64 // TotalMs in µs
}

// Send runs the paper's §6 failure handling for req at the head of this
// client's list. See SendTo.
func (c *Client) Send(ctx context.Context, req *pb.ClientRequest) (*Result, error) {
	return c.SendTo(ctx, req, -1)
}

// SendTo runs the paper's §6 failure handling for req:
//
//  1. send it to target — the head of this client's list when target < 0,
//     read when the request is sent, so until a reply has verified, new
//     requests still go to the previous head — and wait up to t;
//  2. if no verified reply comes back (the timer fired, the node was
//     unreachable, or it answered with anything but a success whose proof
//     verifies), broadcast the SAME signed request to every node, once. Each
//     node forwards it round this client's list, giving each proposer
//     t_retry, lap after lap until the request reaches consensus
//     (node/request_handler.go), so the client only waits — until a verified
//     reply, every relay has answered, or ctx ends (bound it with ctx).
//
// A proposer never announces a failed round, so a failure answer counts as no
// answer. On a verified reply the list rotates to its proposer. The error is
// non-nil only when no verified reply came at all; the Result is always set.
func (c *Client) SendTo(ctx context.Context, req *pb.ClientRequest, target int32) (*Result, error) {
	start := time.Now()
	// No target given: start at the head of the preference list.
	if target < 0 {
		target = c.head()
	}
	res := &Result{Designated: target, Proposer: -1}
	done := func(resp *pb.ClientResponse) (*Result, error) {
		res.Resp, res.Proposer = resp, resp.ProposerId
		res.TotalMs, res.TotalUs = msUs(time.Since(start))
		c.rotate(resp.ProposerId, req.Timestamp)
		return res, nil
	}

	// Send req straight to the target with timer t (Submit RPC).
	resp, err := c.direct(ctx, target, req)
	res.DirectMs, res.DirectUs = msUs(time.Since(start))
	res.DirectResp = resp
	// The direct attempt got an answer: check it is a success whose proof verifies.
	if err == nil {
		// A claimed success whose proof fails is marked refused.
		if err = c.check(resp, req); err != nil && resp.Success {
			res.DirectRefused = true
		}
	}
	// The direct reply verified: done, no failover.
	if err == nil {
		return done(resp)
	}
	res.DirectErr = err
	// Failover turned off: give up after the direct attempt.
	if !c.cfg.Failover {
		res.TotalMs, res.TotalUs = msUs(time.Since(start))
		return res, fmt.Errorf("node %d: no verified reply for req %s: %w", target, node.RequestKey(req), err)
	}

	c.logf("%s: node %d: no verified reply (%v) after %v — broadcasting req %s",
		c.cfg.ID, target, err, time.Since(start).Round(time.Millisecond), node.RequestKey(req))
	res.FailedOver = true
	// A relay chain brought back a verified reply.
	if resp, ok := c.broadcast(ctx, req); ok {
		return done(resp)
	}
	res.TotalMs, res.TotalUs = msUs(time.Since(start))
	return res, fmt.Errorf("no proposer answered req %s (%v since sent)", node.RequestKey(req), time.Since(start).Round(time.Millisecond))
}

// direct sends req to one node's Submit under the timer t.
func (c *Client) direct(ctx context.Context, target int32, req *pb.ClientRequest) (*pb.ClientResponse, error) {
	conn := c.cfg.Conns[target]
	if conn == nil {
		return nil, fmt.Errorf("no connection to node %d", target)
	}
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout(config.ConsensusMode(req.Type))) // t of the request's type
	defer cancel()
	return conn.Submit(ctx, req)
}

// check accepts resp as the answer to req only if it is a success for this
// very request — the REPLY signs req's (c, τc), checked by
// node.CheckReplyProof — whose proof from its signed proposer verifies, so a
// Byzantine node can't answer with another request's genuine reply, or with
// a fabricated one.
func (c *Client) check(resp *pb.ClientResponse, req *pb.ClientRequest) error {
	if !resp.Success {
		return fmt.Errorf("no success: %s", resp.Error)
	}
	if _, err := node.CheckReplyProof(resp, req, resp.ProposerId, c.cfg.PubKeys, c.cfg.Quorum, c.cfg.Validator); err != nil {
		return fmt.Errorf("proof rejected: %w", err)
	}
	return nil
}

// broadcast sends req to every node's Broadcast at once and waits for the
// first reply that check accepts. ok is false if none did — every relay
// answered without one, or ctx ended. A success that fails the check is
// ignored, so one Byzantine relay can't win the race with a fabricated reply.
// Returning cancels the other calls; their relay chains run on the nodes' own
// contexts and are unaffected.
func (c *Client) broadcast(ctx context.Context, req *pb.ClientRequest) (*pb.ClientResponse, bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type reply struct {
		node int32              // the relay this reply came back from
		resp *pb.ClientResponse // its reply, when the RPC itself succeeded
		err  error              // transport error, otherwise
	}
	replies := make(chan reply, len(c.cfg.NodeIDs)) // buffered so late senders never block once we return
	sent := 0
	for _, id := range c.cfg.NodeIDs {
		conn := c.cfg.Conns[id]
		if conn == nil {
			continue
		}
		sent++
		go func(id int32, conn pb.PBFTNodeClient) {
			r, err := conn.Broadcast(ctx, req)
			replies <- reply{node: id, resp: r, err: err}
		}(id, conn)
	}
	for i := 0; i < sent; i++ {
		r := <-replies
		if r.err != nil {
			c.logf("%s:   broadcast to node %d: transport error (%v)", c.cfg.ID, r.node, r.err)
			continue
		}
		if err := c.check(r.resp, req); err != nil {
			c.logf("%s:   broadcast to node %d: %v", c.cfg.ID, r.node, err)
			continue
		}
		return r.resp, true
	}
	return nil, false
}

func (c *Client) logf(format string, args ...any) {
	if c.cfg.Logf != nil {
		c.cfg.Logf(format, args...)
	}
}

// msUs is d in whole ms and in µs.
func msUs(d time.Duration) (int64, int64) {
	return d.Milliseconds(), d.Microseconds()
}
