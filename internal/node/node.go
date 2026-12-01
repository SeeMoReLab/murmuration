// Package node implements the PBFT consensus gRPC server. Every round starts
// with a client REQUEST to a proposer and ends with a signed REPLY carrying the
// protocol's evidence as proof; the three protocols differ in how the answer is
// chosen.
//
//	VerificationProtocol (paper §4.1) — proposer proposes its own answer;
//	              validators generate their own and accept iff the proposer's
//	              still ranks first (node.go).
//	SelectionProtocol (paper §4.2) — proposer collects signed candidates from
//	              all peers, picks Rank[0], validators re-run Rank
//	              (selection_consensus.go).
//	RankingProtocol (paper §4.3) — adds a ranking phase: every node signs an
//	              ordering of the candidate set and the proposer aggregates by
//	              reputation-weighted sum-of-positions, which validators
//	              re-run (ranking_consensus.go).
//
// VerificationProtocol and SelectionProtocol end in runConsensus
// (consensus.go), which fans out the ACCEPT and counts signed ACCEPTED
// messages against a plain 2f+1 quorum — reputation weight is never part of
// that decision in any protocol, only of RankingProtocol's aggregation — then
// broadcasts the COMMIT that synchronizes reputation (commit.go).
// RankingProtocol commits from finalizeRankingRound instead.
package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"murmuration/internal/config"
	"murmuration/internal/crypto"
	"murmuration/internal/llm"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/validator"
)

// Node is both a gRPC server (for clients and peer proposers) and a gRPC client
// (to contact peer verifiers).
type Node struct {
	pb.UnimplementedPBFTNodeServer // satisfies the gRPC service interface without implementing every RPC by hand

	id        int32               // this node's cluster-wide identifier (0..TotalNodes-1)
	cfg       *config.Config      // full cluster configuration (consensus mode, quorum size, reputation params, ...)
	llmClient llm.Client          // this node's LLM provider, used to generate answers
	validator validator.Validator // the pure deterministic ranker this node uses when no LLM judge is installed

	sigs          sigStats // signature checks run and skipped (reuseverified.go)
	reuseVerified bool     // skip re-checking in a COMMIT what this node already verified (simulation.reuse_verified)

	byzMu     sync.RWMutex     // guards byzantine below (SetByzantineMode can run concurrently with a round in flight)
	byzantine *ByzantineConfig // non-nil when this node is simulating a fault; nil means honest

	// Optional non-pure ranker (Regime C: LLM-as-jury). When set,
	// RankingProtocol uses it in place of the pure validator.Rank for this
	// node's Phase 2 ranking. Each node's ranking is signed and committed,
	// so non-determinism here is safe: validators only re-aggregate (pure),
	// they never re-judge.
	rankerMu sync.RWMutex // guards ranker below
	ranker   Ranker       // installed via SetRanker; nil falls back to the pure validator

	// Optional override of this node's own pick as a SelectionProtocol
	// proposer (the scripted mock bench). Only the pick: validators' re-rank,
	// evidence re-checks and the client keep the shared pure validator.
	pickerMu sync.RWMutex        // guards picker below
	picker   validator.Validator // installed via SetSelectionPicker; nil picks with the validator

	// Per-node sequence counter; incremented atomically each time this node
	// acts as proposer.  Not globally ordered — each node has its own counter.
	seqNum int64 // monotonically increasing per-proposer sequence number, bumped with atomic.AddInt64; in memory only

	// Ed25519 identity.
	privKey ed25519.PrivateKey // this node's signing key — never leaves the process except via PrivateKeyForTest (tests only)
	pubKey  ed25519.PublicKey  // this node's public key, as registered in the PKI

	// The PKI (paper §2): every node's and client's public key, fixed at
	// startup. Peer and client signatures are verified only against these —
	// never against a key the other party supplies. Immutable after New.
	reg *pki.Registry

	// Replay protection lives in the evidence history (history.go): a
	// re-delivered proposer message or COMMIT is recognized by the digest of
	// its signed payload and answered at most once.

	peers map[int32]pb.PBFTNodeClient // peer node id → gRPC client stub (excludes self)

	mu      sync.RWMutex               // guards pending
	pending map[string]*consensusState // RequestKey (c, τc) → the accept round this node is currently leading, if any

	commitRejectsMu sync.Mutex                     // guards commitRejects
	commitRejects   map[int64]map[int32]*pb.Reject // this proposer's seq → peer → its valid REJECT/WRONG_AGGREGATION of its ranking COMMIT (the latest attempt's)

	// Client table: which timestamps (the paper's τc, the client's sequence
	// number) of each client_id were applied — each (c, τc) is processed at
	// most once (requestApplied) — and the highest one.
	clientTableMu sync.Mutex             // guards clientTable and clientApplied
	clientTable   map[string]int64       // client id → highest timestamp (τc) this node has applied for that client
	clientApplied map[string]*appliedSet // client id → exactly which τc this node has applied (validators' ALREADY_PROCESSED check)

	// Proposer preference mapping (paper §4.4, see preference.go): every
	// client's ordered proposer list, one client per node.
	prefs *preferenceTable

	// Per-request bookkeeping (see request_handler.go): the rounds this node
	// leads, so each request runs once, and the relay chains (paper §6).
	requests requestState

	// In-process telemetry (see telemetry.go), keyed by the request's (c, τc)
	// (RequestKey) so the bench harness can run rounds concurrently. Read by
	// the harness, which holds *Node directly; never sent over the wire.
	genTimes   boundedTel[LLMTiming]       // request key/proposer → this node's answer generation
	judgeTimes boundedTel[LLMTiming]       // request key/proposer → this node's LLM-judge ranking
	rounds     boundedTel[*RoundTelemetry] // request key → round this node led
	attemptAt  boundedTel[attemptStart]    // request key → the attempt this node is running or last ran as proposer, and its start
	byzRounds  boundedTel[ByzantineRound]  // request key → this node's rate-driven byzantine decision
	equivLies  sync.Map                    // equivLieKey → the wrong answer an equivocating proposer's second ACCEPT carries
	ownGens    sync.Map                    // RequestKey → *ownGeneration: a verification proposer's own answer call outliving its round (owngen.go)
	cands      candPool                    // d_m → a selection/ranking candidate call outliving its attempt (candgen.go)
	msgStats   statMap                     // request key → the messages this node sent for it (msgstats.go)
	instStats  statMap                     // "p/n" → the same per instance, while the per-sequence history is open
	etel       epochTel                    // checkpoint telemetry per epoch (epochtel.go)
	shist      seqHistory                  // per-sequence history writer (seqhistory.go)

	// Certified reputation history (paper §3, see reputation.go): one entry
	// per certified epoch, changed only when an epoch becomes stable. Its
	// scores are what GS_e carries.
	rep *reputationTable

	// Stable epoch state (paper §4, see epochstate.go). Seeded identically
	// across the cluster at genesis, advanced only when a checkpoint epoch
	// becomes stable (epoch.go). Every Accept/Prepare/Rank is gated on it
	// unconditionally; Commit is not (see validateCommit).
	esMu sync.RWMutex // guards es
	es   epochState   // this node's own stable ES = ⟨e, GS_e⟩

	esMismatches mismatchCount // es_mismatch refusals per protocol, telemetry only

	esWire atomic.Pointer[wireES] // the current GS_e as one shared wire ES, for filling in a ranking COMMIT's RANKEDs (ownWireES)

	// Checkpointing (paper §5.1, see checkpoint.go): what this node has
	// reported, and the reports it received for each proposer's next interval.
	ckpt checkpointState

	// Epoch agreement (paper §5.2, see epoch.go).
	epoch epochAgreement

	// stop ends the background checkpoint loop (Close).
	stop     chan struct{}
	stopOnce sync.Once

	// Evidence history (paper §5, see history.go): per instance (p, n), the
	// proposer-signed messages this node saw and its own signed final status.
	hist *history

	// Message log (see msglog.go): every message sent, received or rejected,
	// stamped with a node-local logical clock. Off until OpenMessageLog.
	mlog msgLog

	setsAbsorbed atomic.Int64 // attempt reports: kept sets absorbSet stored in the history (measurement only)

	// Test hooks (never set in production): drop this node's outgoing
	// COMMITs, answer every GetInstance and GetProposerMessage with nothing, or refuse every
	// checkpoint report.
	dropCommits       atomic.Bool
	refuseGetInstance atomic.Bool
	refuseCheckpoints atomic.Bool
}

// SetDropCommitsForTest makes this node, as proposer, keep its COMMITs to
// itself. Production code must never use this.
func (n *Node) SetDropCommitsForTest(drop bool) { n.dropCommits.Store(drop) }

// SetRefuseGetInstanceForTest makes this node answer every GetInstance and
// GetProposerMessage with an empty record. Production code must never use this.
func (n *Node) SetRefuseGetInstanceForTest(refuse bool) { n.refuseGetInstance.Store(refuse) }

// New creates a Node. v is the deterministic ranker every path uses;
// byzantine may be nil for an honest node. privKey is this node's private key
// and reg the cluster PKI; the key must be the one reg registers for id.
//
// A nil privKey and nil reg give an ephemeral key and an empty PKI — only for
// unit tests that never verify a peer or client signature.
func New(id int32, cfg *config.Config, llmClient llm.Client, v validator.Validator, byzantine *ByzantineConfig, privKey ed25519.PrivateKey, reg *pki.Registry) *Node {
	var pubKey ed25519.PublicKey // derived below, either from the supplied privKey or a freshly generated one
	if privKey == nil {
		var err error // error from key generation, if it fails
		pubKey, privKey, err = crypto.GenerateKey()
		if err != nil {
			panic(fmt.Sprintf("node %d: generate ephemeral key: %v", id, err))
		}
	} else {
		pubKey = privKey.Public().(ed25519.PublicKey)
	}
	if reg == nil {
		reg = &pki.Registry{}
	}
	if registered, ok := reg.Node(id); ok && !registered.Equal(pubKey) {
		// Every peer would reject this node's signatures; fail loudly instead.
		panic(fmt.Sprintf("node %d: private key does not match the PKI's public key for node %d", id, id))
	}

	ids := make([]int32, 0, len(cfg.Nodes)) // this cluster's node ids, for the genesis epoch state
	for _, nc := range cfg.Nodes {
		ids = append(ids, nc.ID)
	}

	return &Node{
		id:            id,
		cfg:           cfg,
		reuseVerified: cfg.ReuseVerifiedOn(),
		llmClient:     llmClient,
		validator:     v,
		byzantine:     byzantine,
		privKey:       privKey,
		pubKey:        pubKey,
		reg:           reg,
		peers:         make(map[int32]pb.PBFTNodeClient),
		pending:       make(map[string]*consensusState),
		clientTable:   make(map[string]int64),
		prefs:         newPreferenceTable(ids),
		rep:           newReputationTable(cfg.Reputation, cfg.Memory.Epochs()),
		es:            genesisEpochState(ids),
		hist:          newHistory(),
		ckpt:          newCheckpointState(),
		epoch:         newEpochAgreement(genesisEpochState(ids)),
		stop:          make(chan struct{}),
	}
}

// clusterNodeIDs returns every configured node id.
func (n *Node) clusterNodeIDs() []int32 {
	ids := make([]int32, 0, len(n.cfg.Nodes)) // accumulates one id per configured node
	for _, nc := range n.cfg.Nodes {
		ids = append(ids, nc.ID)
	}
	return ids
}

// ReputationWeights exposes R^e_{i,a} for one application family from this
// node's stable epoch state, for tests and the bench. family is required — pass applicationFamily(mode).
func (n *Node) ReputationWeights(family string) map[int32]float64 {
	return weightsFromES(n.currentES(), family)
}

// SetByzantineMode changes the node's byzantine behavior at runtime.
func (n *Node) SetByzantineMode(behavior string) {
	n.byzMu.Lock()
	defer n.byzMu.Unlock()
	if behavior == "" {
		n.byzantine = nil
	} else {
		n.byzantine = &ByzantineConfig{Behavior: ByzantineBehavior(behavior)}
	}
}

// getByzantine returns a snapshot of the current byzantine config (nil if honest).
func (n *Node) getByzantine() *ByzantineConfig {
	n.byzMu.RLock()
	defer n.byzMu.RUnlock()
	return n.byzantine
}

// proposerByzantine is getByzantine for this node's own proposer decisions in
// attempt a of an instance. A Byzantine mode (SetByzantineMode) misbehaves on
// every attempt — a real Byzantine proposer can — and only the benchmarks'
// rate-driven attacks are limited to attempt 1 (byzAttack). Honest nodes
// assume neither.
func (n *Node) proposerByzantine(attempt int32) *ByzantineConfig {
	return n.getByzantine()
}

// targetPeers returns the peers this node contacts when broadcasting a
// protocol message of attempt a. An honest node contacts every peer. A
// proposer running the in-dark attack (4.b) omits the f highest-numbered
// peers on attempt 1, deliberately leaving them unaware of the task. Every
// broadcast (Verify, Generate, RankCandidates) routes through here, so a
// withheld peer is skipped consistently across all phases of a round.
//
// m and protocol name the round, for a rate-driven in-dark attack (AttackInDark).
func (n *Node) targetPeers(m *pb.ClientRequest, protocol config.ConsensusMode, attempt int32) map[int32]pb.PBFTNodeClient {
	byz := n.proposerByzantine(attempt) // this node's byzantine config for this attempt, nil if honest
	if byz == nil || (byz.Behavior != ByzantineInDark && n.byzAttack(m, protocol, true, attempt) != AttackInDark) {
		return n.peers
	}
	withheld := n.inDarkWithheldSet() // the f highest-numbered peer ids to skip this round
	if len(withheld) == 0 {
		return n.peers
	}
	out := make(map[int32]pb.PBFTNodeClient, len(n.peers)) // peers minus the withheld set
	var skipped []int32                                    // ids omitted, for the log line below
	for id, c := range n.peers {
		if withheld[id] {
			skipped = append(skipped, id)
			continue
		}
		out[id] = c
	}
	nodeLog.Printf("[node %d] BYZANTINE: in-dark attack — withholding task from peers %v", n.id, skipped)
	return out
}

// inDarkWithheldSet returns the f highest-numbered peers — withholding from
// exactly f probes the tolerance boundary: consensus must still be reachable.
func (n *Node) inDarkWithheldSet() map[int32]bool {
	ids := make([]int32, 0, len(n.peers)) // every peer id, sorted descending below
	for id := range n.peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] > ids[j] })
	f := n.cfg.Consensus.MaxFaults // number of peers to withhold from
	if f > len(ids) {
		f = len(ids)
	}
	withheld := make(map[int32]bool, f) // the f highest-numbered peer ids
	for i := 0; i < f; i++ {
		withheld[ids[i]] = true
	}
	return withheld
}

// PublicKey returns this node's Ed25519 public key.
func (n *Node) PublicKey() ed25519.PublicKey {
	return n.pubKey
}

// ID returns this node's ID.
func (n *Node) ID() int32 {
	return n.id
}

// PrivateKeyForTest exposes the node's Ed25519 private key. It exists solely
// for the byzantine-proposer simulation in the consensus tests, where we need
// to forge a reply signature the way an actual byzantine proposer would.
// Production code must never use this.
func (n *Node) PrivateKeyForTest() ed25519.PrivateKey {
	return n.privKey
}

// EpochStateForTest returns this node's current wire epoch state, so tests
// that hand-build a proposer message can stamp it the way a real proposer
// does (every peer drops a message whose ES doesn't match its own).
// Production code must never use this.
func (n *Node) EpochStateForTest() *pb.EpochState {
	return n.currentES()
}

// ── gRPC handlers ─────────────────────────────────────────────────────────────

// SetByzantine implements the admin RPC.
func (n *Node) SetByzantine(ctx context.Context, req *pb.SetByzantineRequest) (*pb.SetByzantineResponse, error) {
	n.SetByzantineMode(req.Behavior)
	nodeLog.Printf("[node %d] byzantine mode set to %q", n.id, req.Behavior)
	return &pb.SetByzantineResponse{Ok: true}, nil
}

// propose runs attempt `attempt` of one round as proposer for req under
// protocol mode. seqNum is the instance's n for a later attempt, 0 for a
// first one (n is then assigned just before the first message goes out).
// proof is a self-started attempt's f+1 REJECTs of the previous one, attached
// to its first message (nil otherwise).
// Reached only through the request handler (request_handler.go), which runs
// one attempt of a request at a time and has already verified req's client
// signature and parsed its type into mode. Returns the reply and the n used
// (still 0 if nothing was sent).
func (n *Node) propose(ctx context.Context, req *pb.ClientRequest, mode config.ConsensusMode, seqNum int64, attempt int32, proof []*pb.Reject) (*pb.ClientResponse, int64) {
	label := RequestKey(req) // (c, τc), for the log lines below
	nodeLog.Printf("[node %d] PROPOSER for req %s (attempt %d) prompt=%q", n.id, label, attempt, req.Prompt)

	// ── Freshness: process each (c, τc) at most once (paper §3.1) ────────────
	// Exact per τc, like the validators' check (requestApplied): a client's
	// concurrent requests may commit out of order, and request 4 must still
	// run after request 5 committed.
	if n.requestApplied(req) {
		nodeLog.Printf("[node %d] DUPLICATE: client %s timestamp %d already applied — rejecting", n.id, req.ClientId, req.Timestamp)
		return &pb.ClientResponse{
			Success: false,
			Error:   fmt.Sprintf("duplicate: timestamp %d already applied", req.Timestamp),
		}, seqNum
	}
	// ── High-water mark: no new n past certified + H (peers would refuse it) ─
	if seqNum == 0 && n.pastHighWater() {
		return &pb.ClientResponse{Success: false, Error: "past the high-water mark: checkpointing is behind"}, seqNum
	}

	// The epoch state this instance is bound to (paper §3.2). Captured once so
	// every message of the round carries the same ES even if an epoch becomes
	// stable mid-round. Requests are not paused across an epoch transition, in
	// any protocol: a replica whose ES no longer matches stays silent
	// (ES_MISMATCH), so the round may fail — never with a penalty. With
	// consensus.epoch_lag x it is the ES of e − x (boundES).
	es := n.boundES()

	var resp *pb.ClientResponse // the eventual reply, set by whichever protocol branch below runs
	var accepted []*pb.Accepted // Q_a: the ACCEPTED messages that made the quorum (verification/selection)
	var err error               // a protocol-level error from that branch, turned into a failed reply below
	// seqNum is this instance's n: a later attempt reuses its n, a first one
	// is assigned just before its first message is sent (seqlog.go).
	assign := func() {
		if seqNum == 0 {
			seqNum = n.assignSeq()
		}
	}

	switch mode {
	case config.ModeVerification:
		// ── VerificationProtocol ─────────────────────────────────────────────
		// The ACCEPT carries the proposer's answer, so it must be generated
		// before anything is sent. (Selection/Ranking instead generate in
		// parallel with PREPARE collection — see collectWithOwn.) Timed
		// separately: this runs before the accept round opens, so without it
		// the proposer's own inference would show up as unexplained wall time.
		genStart := time.Now()                                                                // start of this node's own answer generation
		answer, carried, genErr := n.proposerAnswer(ctx, req, attempt)                        // this proposer's own answer, a call that outlives the round (owngen.go)
		propose := localPhase(PhasePropose, genStart, n.id)                                   // its timing, for telemetry
		propose.CarriedMs, propose.CarriedUs = carried.Milliseconds(), carried.Microseconds() // the call's part run before this attempt
		if genErr != nil {
			// Nothing was sent, so this failure leaves no hole in this
			// proposer's sequence.
			n.storeFailedRound(req, "", []PhaseTiming{propose})
			return &pb.ClientResponse{Success: false, Error: genErr.Error()}, seqNum
		}

		assign()
		accept := n.signAcceptAt(config.ModeVerification, req, seqNum, attempt, answer, nil, es.GetEpoch(), proof) // the ACCEPT every peer receives
		n.beginInstance(seqNum, accept, nil, config.ModeVerification)
		nodeLog.Printf("[node %d] ACCEPT seq=%d attempt=%d d_m=%x d_s=%x", n.id, seqNum, attempt, accept.RequestDigest[:4], accept.SolutionHash[:4])

		resp, accepted, err = n.runConsensus(ctx, accept,
			consensusInputs{mode: config.ModeVerification, winnerID: n.id, clientReq: req, epoch: es.GetEpoch(),
				phases: []PhaseTiming{propose}})

	case config.ModeSelection:
		// ── SelectionProtocol ────────────────────────────────────────────────
		assign()
		resp, accepted, err = n.runSelectionConsensus(ctx, req, seqNum, attempt, proof, es.GetEpoch())

	case config.ModeRanking:
		// ── RankingProtocol ──────────────────────────────────────────────────
		assign()
		resp, err = n.runRankingConsensus(ctx, req, seqNum, attempt, proof, es)
	}

	if err != nil {
		resp = &pb.ClientResponse{Success: false, Error: err.Error()}
	}
	// Close this proposer's own instance: a committed one was finalized when
	// its COMMIT was built; anything else gets PARTIAL ("round_failed"). A
	// successful verification/selection round is closed by its own
	// finalizeVoteRound instead, after the vote grace and its COMMIT — the
	// REPLY goes out first (paper §3.3).
	if !(resp.Success && mode != config.ModeRanking) {
		n.endInstance(seqNum, resp.Success)
	}
	if err != nil {
		return resp, seqNum
	}

	// ── Sign REPLY & attach proof: ⟨REPLY, p, n, a, c, τc, s, E⟩σp ───────────
	if resp.Success {
		resp.MsgType = KindReply
		resp.ProposerId = n.id
		resp.SeqNum = seqNum
		resp.Attempt = attempt
		resp.ClientId = req.ClientId
		resp.Timestamp = req.Timestamp
		if mode != config.ModeRanking {
			resp.Accepted = accepted // Q_a; Candidates (selection) and Rankings/PAgg (ranking) are set by the protocol
		}
		resp.ProposerSig = crypto.Sign(n.privKey, replySignedPayload(resp, n.id, mode)) // this proposer's signature over the REPLY, the client's proof anchor
		nodeLog.Printf("[node %d] REPLY signed for req %s with %d ACCEPTED, %d candidates, %d rankings",
			n.id, label, len(resp.Accepted), len(resp.Candidates), len(resp.Rankings))
	}

	// Update client table on successful commit — not after a COMMIT that
	// failed the outcome check (a ranking aggregation lie): it committed nothing.
	committed := resp.Success && !n.invalidCommit(label) // whether this round committed the request
	if committed {
		n.recordClientTimestamp(req.ClientId, req.Timestamp)
	}
	// This node answered, so it now heads the client's list (paper §6.1);
	// replicas do the same when they apply the COMMIT.
	if committed {
		n.rotatePreference(req.ClientId, n.id, req.Timestamp)
	}

	return resp, seqNum
}

// signAccept builds and signs this proposer's ACCEPT for req under protocol
// (paper ⟨ACCEPT, p, n, e, d_m, d_s [, D(C)]⟩σp, with m and s(t) attached
// on verification, s*(t) and C on selection): the one message every peer receives, and the one this proposer
// keeps as evidence. candidates is the finalized set on ACCEPT/selection, nil
// on verification.
func (n *Node) signAccept(protocol config.ConsensusMode, req *pb.ClientRequest, seqNum int64,
	answer string, candidates []*pb.Prepared, epoch uint64) *pb.AcceptRequest {
	return n.signAcceptAt(protocol, req, seqNum, 1, answer, candidates, epoch, nil)
}

// signAcceptAt is signAccept for attempt `attempt` of (p, n). proof — the
// previous attempt's f+1 REJECTs — is attached to an ACCEPT/verification (the
// attempt's first message) of a self-started attempt.
func (n *Node) signAcceptAt(protocol config.ConsensusMode, req *pb.ClientRequest, seqNum int64, attempt int32,
	answer string, candidates []*pb.Prepared, epoch uint64, proof []*pb.Reject) *pb.AcceptRequest {
	a := &pb.AcceptRequest{
		MsgType:        MsgType(KindAccept, protocol),
		ProposedAnswer: answer,
		ProposerId:     n.id,
		SeqNum:         seqNum,
		Attempt:        attempt,
		RequestDigest:  ClientRequestDigest(req),
		SolutionHash:   crypto.HashFields([]byte(answer)), // d_s: binds the accept round to this exact answer
		Candidates:     candidates,
		Epoch:          epoch,
	}
	if protocol == config.ModeVerification {
		// m: lets each validator confirm a client asked for this task (paper
		// ⟨⟨ACCEPT, …⟩σp, m, s(t)⟩, §4.1). ACCEPT/selection carries none
		// (⟨⟨ACCEPT, …, D(C)⟩σp, s*(t), C⟩, §4.2): m came with the PREPARE.
		a.ClientRequest = req
		a.PrevRejects = proof
	}
	a.ProposerSig = crypto.Sign(n.privKey, acceptSignedPayload(a))
	return a
}

// recordClientTimestamp records clientID's τc timestamp as applied, under
// the current stable epoch (recordClientTimestampAt).
func (n *Node) recordClientTimestamp(clientID string, timestamp int64) {
	n.recordClientTimestampAt(clientID, timestamp, n.stableE())
}

// recordClientTimestampAt advances the recorded timestamp for clientID, never
// regressing it, and keeps timestamp in the applied set under epoch e, the
// epoch the request's round ran under (memory.window decides how long). Two
// in-flight requests from the same client (e.g. timestamp 4 and 5) can commit
// out of order; without the monotonic guard, 5 committing first followed by
// 4 would overwrite the table back down to 4 and reopen 5 to replay.
func (n *Node) recordClientTimestampAt(clientID string, timestamp int64, e uint64) {
	n.clientTableMu.Lock()
	defer n.clientTableMu.Unlock()
	if timestamp > n.clientTable[clientID] { // only advance the high-water mark, never regress it
		n.clientTable[clientID] = timestamp
	}
	if n.clientApplied == nil {
		n.clientApplied = make(map[string]*appliedSet)
	}
	set := n.clientApplied[clientID] // exactly which τc of this client were applied
	if set == nil {
		set = &appliedSet{seen: make(map[int64]appliedEntry)}
		n.clientApplied[clientID] = set
	}
	set.add(timestamp, appliedEntry{epoch: e, at: time.Now()})
}

// requestApplied reports whether m's (c, τc) was already applied here — the
// proposer's freshness check (propose) and the validators' ALREADY_PROCESSED
// check. It is exact per τc: a client's concurrent requests can commit out of
// order, and request 4 must still be served after request 5 committed. A
// τc ≤ 0 never reaches it (verifyClientSignature refuses it).
func (n *Node) requestApplied(m *pb.ClientRequest) bool {
	if m == nil || m.Timestamp <= 0 {
		return false
	}
	n.clientTableMu.Lock()
	defer n.clientTableMu.Unlock()
	set := n.clientApplied[m.ClientId]
	return set != nil && set.applied(m.Timestamp)
}

// appliedSet is which timestamps of one client were applied here: exactly,
// for every τc whose entry is still in memory (memory.window, forget), and
// every τc ≤ below, the highest τc forgotten, counts as applied. So a request
// that left memory is still refused as a replay — as is a lower τc of the
// client still unapplied by then, which has been pending for the whole
// window.
type appliedSet struct {
	below int64                  // every τc ≤ below counts as applied: the highest τc forgotten
	seen  map[int64]appliedEntry // applied τc above below → when
}

// appliedEntry is when one τc was applied: the epoch its round ran under
// (the COMMIT's e) and the local time.
type appliedEntry struct {
	epoch uint64
	at    time.Time
}

func (a *appliedSet) applied(ts int64) bool {
	_, ok := a.seen[ts]
	return ts <= a.below || ok
}

func (a *appliedSet) add(ts int64, x appliedEntry) {
	if ts > a.below {
		a.seen[ts] = x
	}
}

// forget drops every entry gone reports, raising below to the highest τc
// dropped (and dropping what that covers).
func (a *appliedSet) forget(gone func(appliedEntry) bool) {
	for ts, x := range a.seen {
		if gone(x) && ts > a.below {
			a.below = ts
		}
	}
	for ts := range a.seen {
		if ts <= a.below {
			delete(a.seen, ts)
		}
	}
}

// Accept handles the paper's ACCEPT phase from a proposer (§4.1's single-shot
// proposal, or §4.2's post-PREPARE proposal) and answers with a signed
// ACCEPTED — but only when it accepts. RankingProtocol (§4.3) does not use
// this RPC at all; its quorum certificate is the finalized ranking set itself
// (see finalizeRankingRound in ranking_consensus.go).
//
// A validator that refuses the solution itself answers with a signed REJECT —
// REJECT/WRONG_ANSWER on verification, REJECT/WRONG_SELECTION on selection —
// a deliberate addition to the paper, whose refusers stay silent: the
// proposer counts them, and f+1 end the attempt at once (quorum out of reach)
// instead of at the timeout. Any other refusal (wrong protocol, not
// designated, already processed, ES mismatch, unjudged, …) sends no
// ACCEPTED and no REJECT: it returns an error — unsigned, carrying no vote,
// its text only for the proposer's log. What a refusing node keeps is
// evidence (history.go): the proposer's signed ACCEPT, and its own status
// (WRONG_ANSWER / WRONG_SELECTION / MISMATCH / PARTIAL).
//
// Order: verify the proposer's signature (and, on verification, the client's
// authorization), record the message (a re-delivery or a conflicting ACCEPT
// stops here), find the client request m — attached on verification, from
// the PREPARE on selection (requestOrFetch) — then the gates — requested
// protocol, (c, τc), epoch state — each a signed refusal, then the judgment
// itself.
func (n *Node) Accept(ctx context.Context, req *pb.AcceptRequest) (_ *pb.AcceptResponse, err error) {
	defer func() { n.logRefusal(KindAccept, req.ProposerId, req.SeqNum, err) }()
	nodeLog.Printf("[node %d] VERIFIER for proposer %d seq=%d", n.id, req.ProposerId, req.SeqNum)

	protocol, setHash, digest, err := n.verifyProposerAcceptParts(req) // the protocol this ACCEPT runs under, once its signature and binding check out; its D(C) and digest
	if err != nil {
		return nil, n.refuseAccept(req, err.Error())
	}
	key := instanceKey{req.ProposerId, req.SeqNum} // this instance
	if err := n.awaitAttempt(ctx, key, req.Attempt, req.PrevRejects, req.ClientRequest); err != nil {
		return nil, n.refuseAccept(req, err.Error())
	}
	if err := n.admit(n.recordAcceptDigest(req, protocol, digest), KindAccept, req.ProposerId, req.SeqNum); err != nil {
		return nil, n.refuseAccept(req, err.Error())
	}
	if protocol == config.ModeVerification {
		n.markVerifiedReq(key, req.RequestDigest) // m checked against d_m and its client signature in verifyProposerAccept
	}
	m, err := n.requestOrFetch(ctx, key, req.RequestDigest) // the client's signed request this ACCEPT's d_m names
	if err != nil {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "no_request")
		return nil, n.refuseAccept(req, err.Error())
	}
	if err := n.gate(ctx, key, KindAccept, protocol, m, req.Epoch); err != nil {
		return nil, n.refuseAccept(req, err.Error())
	}

	// ── Byzantine behaviour ───────────────────────────────────────────────────
	if byz := n.getByzantine(); byz != nil {
		switch byz.Behavior {
		case ByzantineAlwaysReject:
			return n.rejectSolution(req, protocol, acceptSetHash(req, protocol), "byzantine: always_reject")

		case ByzantineSilent:
			nodeLog.Printf("[node %d] BYZANTINE: silent (sleeping until timeout)", n.id)
			n.stayQuiet(ctx)
			return nil, ctx.Err()

		case ByzantineEquivocate:
			return n.rejectSolution(req, protocol, acceptSetHash(req, protocol), "byzantine: equivocate")

		case ByzantineWrongAnswer:
			// wrong_answer only affects the node when it is proposer.
		}
	}

	if protocol == config.ModeSelection {
		return n.verifySelectionPath(ctx, req, m, setHash)
	}

	// VerificationProtocol: generate own answer and rank against the
	// proposer's. Accept iff the proposer's answer ranks first (index 0) — i.e.,
	// the proposer's answer is at least as good as ours under the unified
	// deterministic score.
	prompt := m.Prompt // the task, as the client signed it
	// The validator's LLM gets the task and the proposer's answer
	// (llm.VerificationPrompt): it reproduces a correct answer, corrects a wrong one. Only
	// the LLM's input changed; its reply is ranked against the proposer's as before.
	ownAnswer, err := n.timedGenerateInput(ctx, m, req.ProposerId, llm.VerificationPrompt(prompt, req.ProposedAnswer))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "unjudged")
		return nil, n.refuseAccept(req, fmt.Sprintf("llm generate error: %v", err))
	}

	// Accept iff this validator's answer is the proposer's (validator.Same: the
	// same text once cleaned; the LLM reproduces a correct answer exactly) — or,
	// colluding, whatever an accomplice proposer proposed.
	if !validator.Same(n.validator, prompt, ownAnswer, req.ProposedAnswer) && !n.byzColludes(m, req.ProposerId, req.Attempt) {
		n.refuseWrongAnswer(key, ownAnswer)
		return n.rejectSolution(req, protocol, nil, fmt.Sprintf("validator[%s]: own answer is not the proposer's (own=%q proposed=%q)",
			n.validator.Name(), truncate(ownAnswer, 60), truncate(req.ProposedAnswer, 60)))
	}

	nodeLog.Printf("[node %d] verify result for req %s: accept (validator[%s]: same answer as the proposer's)",
		n.id, RequestKey(m), n.validator.Name())
	a := n.buildAccepted(req, protocol, nil) // this validator's signed ACCEPTED
	n.byzBadSignature(m, protocol, req.Attempt, &a.Signature)
	n.markResponded(key)
	return &pb.AcceptResponse{Accepted: a}, nil
}

// acceptSetHash is D(C) of an ACCEPT's candidates on selection, nil on
// verification — what its ACCEPTED or REJECT signs.
func acceptSetHash(req *pb.AcceptRequest, protocol config.ConsensusMode) []byte {
	if protocol == config.ModeSelection {
		return candidateSetHash(req.Candidates)
	}
	return nil
}

// rejectSolution answers req with this validator's signed REJECT — the
// refusal of the proposer's solution under protocol, the reason fixed by the
// protocol (REJECT/WRONG_ANSWER, REJECT/WRONG_SELECTION) — and logs why.
// setHash is D(C) of req's candidates on selection, nil on verification.
func (n *Node) rejectSolution(req *pb.AcceptRequest, protocol config.ConsensusMode, setHash []byte, reason string) (*pb.AcceptResponse, error) {
	r := n.buildReject(protocol, req.ProposerId, req.SeqNum, req.Attempt, req.Epoch, req.RequestDigest,
		crypto.HashFields([]byte(req.ProposedAnswer)), setHash)
	nodeLog.Printf("[node %d] REJECT (%s) proposer %d seq=%d: %s", n.id, r.MsgType, req.ProposerId, req.SeqNum, reason)
	n.logReject(KindAccept, nodeLabel(req.ProposerId), req.ProposerId, req.SeqNum, fmt.Errorf("%s: %s", r.MsgType, reason))
	return &pb.AcceptResponse{Reject: r}, nil
}

// buildReject signs this node's REJECT of the solution with digest solHash in
// attempt a of (p, n) under protocol — the paper's ACCEPTED tuple's
// counterpart for a refusal, every signed field on the wire. With the
// authentication attack (4.d) its signature does not verify, as an ACCEPTED's
// wouldn't.
func (n *Node) buildReject(protocol config.ConsensusMode, p int32, seq int64, attempt int32, epoch uint64,
	dm, solHash, setHash []byte) *pb.Reject {
	r := &pb.Reject{
		MsgType:          RejectType(rejectReasonFor(protocol)),
		NodeId:           n.id,
		ProposerId:       p,
		SeqNum:           seq,
		Attempt:          attempt,
		RequestDigest:    dm,
		SolutionHash:     solHash,
		CandidateSetHash: setHash,
		Epoch:            epoch,
	}
	r.Signature = crypto.Sign(n.privKey, rejectPayload(r))
	if byz := n.getByzantine(); byz != nil && byz.Behavior == ByzantineAuthentication {
		r.Signature = corruptSig(r.Signature)
	}
	return r
}

// refuseAccept logs why this validator does not accept req and returns the
// error Accept answers with in place of an ACCEPTED. It is not a signed
// reject and never goes on the wire as one: the proposer simply has one fewer
// ACCEPTED and decides the round by timeout. (The record of why, this node's
// status for the instance, stays in its history.)
func (n *Node) refuseAccept(req *pb.AcceptRequest, reason string) error {
	nodeLog.Printf("[node %d] NOT ACCEPTING proposer %d seq=%d: %s",
		n.id, req.ProposerId, req.SeqNum, reason)
	return fmt.Errorf("not accepted: %s", reason)
}

// verifySelectionPath handles Phase 2 of SelectionProtocol: verify candidate
// signatures, independently Rank the same set, and accept only if the winner
// matches the proposer's pick — else a signed REJECT/WRONG_SELECTION. Rank is pure, so honest validators all agree.
// setHash is D(C) of req.Candidates, already bound by the proposer's signature;
// m is the client request the PREPARE brought, whose prompt is ranked over.
func (n *Node) verifySelectionPath(ctx context.Context, req *pb.AcceptRequest, m *pb.ClientRequest, setHash []byte) (*pb.AcceptResponse, error) {
	nodeLog.Printf("[node %d] SELECTION verify for req %s: %d candidates", n.id, RequestKey(m), len(req.Candidates))
	key := instanceKey{req.ProposerId, req.SeqNum} // this instance

	// ── Verify each candidate belongs to this round and is genuinely signed,
	// in the canonical node_id order every node ranks (paper §4.2) ──────────
	ref := roundRef{protocol: config.ModeSelection, proposerID: req.ProposerId, seqNum: req.SeqNum, attempt: req.Attempt, dm: req.RequestDigest, epoch: req.Epoch}
	if err := n.verifyCandidates(req.Candidates, ref); err != nil {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "unjudged")
		return nil, n.refuseAccept(req, err.Error())
	}
	if !candidatesSorted(req.Candidates) {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "unjudged")
		return nil, n.refuseAccept(req, "candidate set is not in node_id order")
	}
	n.markVerifiedSet(key, setHash) // setHash is D(C) of req.Candidates, every one just verified

	// ── Independently rank candidates and check proposer's pick is best ───────
	candidateAnswers := make([]string, len(req.Candidates)) // plain answer strings, in candidate-list order, for Rank
	for i, c := range req.Candidates {
		candidateAnswers[i] = c.Answer
	}

	order := n.validator.Rank(m.Prompt, candidateAnswers) // this validator's own best-to-worst ordering, over the client-signed prompt
	selectedIdx := order[0]                               // the index this validator independently ranks first
	// Accept iff that matches the proposer's announced pick — or, colluding,
	// whatever an accomplice proposer picked.
	if candidateAnswers[selectedIdx] != req.ProposedAnswer && !n.byzColludes(m, req.ProposerId, req.Attempt) {
		n.refuse(key, pb.Status_STATUS_WRONG_SELECTION, "")
		return n.rejectSolution(req, config.ModeSelection, setHash, fmt.Sprintf("selection[%s]: ranked candidate %d (%q) first ≠ proposer's pick (%q)",
			n.validator.Name(), selectedIdx,
			truncate(candidateAnswers[selectedIdx], 60), truncate(req.ProposedAnswer, 60)))
	}

	nodeLog.Printf("[node %d] selection verify result for req %s: accept (selection[%s]: independently ranked candidate %d first)",
		n.id, RequestKey(m), n.validator.Name(), selectedIdx)
	a := n.buildAccepted(req, config.ModeSelection, setHash) // this validator's signed ACCEPTED
	n.byzBadSignature(m, config.ModeSelection, req.Attempt, &a.Signature)
	n.markResponded(key)
	return &pb.AcceptResponse{Accepted: a}, nil
}

// buildAccepted constructs this validator's signed ACCEPTED for req under
// protocol. Only used by VerificationProtocol/SelectionProtocol, and only on
// accept.
//
// Signing over the candidate-set hash commits the validator to the exact set
// it saw, so a proposer that equivocates it across validators produces
// ACCEPTED messages with mismatched hashes that fail the client's cross-check.
func (n *Node) buildAccepted(req *pb.AcceptRequest, protocol config.ConsensusMode, setHash []byte) *pb.Accepted {
	a := &pb.Accepted{ // paper ⟨ACCEPTED, p, n, e, d_m, d_s [, D(C)], r⟩σr
		MsgType:          MsgType(KindAccepted, protocol),
		NodeId:           n.id,
		ProposerId:       req.ProposerId,
		SeqNum:           req.SeqNum,
		Attempt:          req.Attempt,
		RequestDigest:    req.RequestDigest,                             // d_m, checked against the attached m in verifyProposerAccept
		SolutionHash:     crypto.HashFields([]byte(req.ProposedAnswer)), // d_s of the answer this validator judged
		CandidateSetHash: setHash,
		Epoch:            req.Epoch,
	}
	a.Signature = crypto.Sign(n.privKey, acceptedPayload(a))
	n.markOwnSigned(instanceKey{req.ProposerId, req.SeqNum}, acceptedPayload(a), a.Signature)

	// Authentication attack (4.d): emit the ACCEPTED with a signature that does
	// not verify. An honest proposer drops it in validatePeerAccepted, so a
	// single such node degrades to a non-voter rather than swaying quorum.
	if byz := n.getByzantine(); byz != nil && byz.Behavior == ByzantineAuthentication {
		nodeLog.Printf("[node %d] BYZANTINE: authentication attack — emitting invalid ACCEPTED signature", n.id)
		a.Signature = corruptSig(a.Signature)
	}

	return a
}

// BuildAcceptedPayload encodes the validator-signed ACCEPTED payload — the
// paper's ⟨ACCEPTED, p, n, e, d_m, d_s, r⟩σr on verification and
// ⟨ACCEPTED, p, n, e, d_m, d_s, D(C), r⟩σr on selection. Proposer, validator,
// and client all reach it (verifiers via acceptedPayload in evidence.go), so
// the format cannot drift:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m, d_s, [D(C),] Int32(r))
//
// a is the attempt of (p, n). D(C) is a field only when msg_type is
// ACCEPTED/selection; candidateSetHash is ignored otherwise (a verification
// ACCEPTED must carry none — checked by its verifiers).
func BuildAcceptedPayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm, solHash, candidateSetHash []byte, nodeID int32) []byte {
	fields := [][]byte{[]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt)),
		epochField(epoch), dm, solHash}
	if msgType == MsgType(KindAccepted, config.ModeSelection) {
		fields = append(fields, candidateSetHash)
	}
	return crypto.MakePayload(append(fields, crypto.Int32Bytes(nodeID))...)
}

// BuildAcceptPayload encodes the proposer-signed ACCEPT payload — the paper's
// ⟨ACCEPT, p, n, e, d_m, d_s⟩σp on verification and
// ⟨ACCEPT, p, n, e, d_m, d_s, D(C)⟩σp on selection, with m, s(t) (and C)
// attached:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m, d_s [, D(C)])
//
// a is the attempt of (p, n). d_s = HashFields(answer), D(C) =
// candidateSetHash of the attached set; D(C) is a field only when msg_type is
// ACCEPT/selection.
func BuildAcceptPayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm, solHash, candidateSetHash []byte) []byte {
	fields := [][]byte{[]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt)),
		epochField(epoch), dm, solHash}
	if msgType == MsgType(KindAccept, config.ModeSelection) {
		fields = append(fields, candidateSetHash)
	}
	return crypto.MakePayload(fields...)
}

// BuildPreparePayload encodes the proposer-signed PREPARE payload — the
// paper's ⟨PREPARE, p, n, e, d_m⟩σp, with m attached:
//
//	MakePayload(msg_type, Int32(p), Int64(n), Int32(a), Int64(e), d_m)
//
// a is the attempt of (p, n). The task t is m.prompt, signed by the client
// and bound here by d_m.
func BuildPreparePayload(msgType string, proposerID int32, seqNum int64, attempt int32, epoch uint64, dm []byte) []byte {
	return crypto.MakePayload([]byte(msgType), crypto.Int32Bytes(proposerID), crypto.Int64Bytes(seqNum), crypto.Int32Bytes(attemptOf(attempt)),
		epochField(epoch), dm)
}

// Prepare handles SelectionProtocol/RankingProtocol Phase 1 (paper's
// PREPARE): the proposer asks this validator to independently generate an
// answer for the prompt and return it signed (paper's PREPARED). Same order
// as Accept: verify, record, gate, then generate.
func (n *Node) Prepare(ctx context.Context, req *pb.PrepareRequest) (_ *pb.Prepared, err error) {
	defer func() { n.logRefusal(KindPrepare, req.ProposerId, req.SeqNum, err) }()
	nodeLog.Printf("[node %d] GENERATE for req %s from proposer %d seq=%d", n.id, RequestKey(req.ClientRequest), req.ProposerId, req.SeqNum)

	protocol, err := n.verifyProposerPrepare(req) // PREPARE/selection or PREPARE/ranking, once its signature and binding check out
	if err != nil {
		nodeLog.Printf("[node %d] REFUSING prepare from proposer %d for req %s: %v", n.id, req.ProposerId, RequestKey(req.ClientRequest), err)
		return nil, err
	}
	key := instanceKey{req.ProposerId, req.SeqNum} // this instance
	if err := n.awaitAttempt(ctx, key, req.Attempt, req.PrevRejects, req.ClientRequest); err != nil {
		return nil, err
	}
	if err := n.admit(n.recordPrepare(req, protocol), KindPrepare, req.ProposerId, req.SeqNum); err != nil {
		return nil, err
	}
	n.markVerifiedReq(key, req.RequestDigest) // m checked against d_m and its client signature in verifyProposerPrepare
	if err := n.gate(ctx, key, KindPrepare, protocol, req.ClientRequest, req.Epoch); err != nil {
		return nil, err
	}

	// ── Byzantine behaviour ──────────────────────────────────────────────────
	if byz := n.getByzantine(); byz != nil {
		switch byz.Behavior {
		case ByzantineSilent:
			nodeLog.Printf("[node %d] BYZANTINE: silent (sleeping until timeout)", n.id)
			n.stayQuiet(ctx)
			return nil, ctx.Err()

		case ByzantineAlwaysReject:
			// Return an empty answer — the proposer will still include it as a candidate
			// but it won't be selected as "best".
			nodeLog.Printf("[node %d] BYZANTINE: always_reject → returning empty answer for req %s", n.id, RequestKey(req.ClientRequest))
			resp := n.buildPrepared(req, protocol, "") // this node's signed (empty) candidate
			n.markResponded(key)
			return resp, nil
		}
	}

	// ── Generate answer via LLM ──────────────────────────────────────────────
	attack := n.byzAttack(req.ClientRequest, protocol, false, req.Attempt) // rate-driven: "" in an honest round
	input := req.ClientRequest.Prompt                                      // the LLM's input: the task, or the instruction to answer it wrongly
	if attack == AttackWrongCandidate {
		input = llm.WrongAnswerPrompt(input) // rate-driven: its LLM's wrong answer in place of its own
	}
	var answer string    // this validator's own candidate answer
	var claim *candClaim // its pooled call, nil off the honest path
	if attack == "" {
		claim = n.claimCandidate(req.ClientRequest, req.ProposerId)
	}
	if claim != nil {
		// honest: a call an earlier attempt never used, or a new one that outlives this attempt (candgen.go)
		if answer, err = claim.wait(ctx); err == nil && ctx.Err() != nil {
			err = ctx.Err() // ready, but the attempt is over: a PREPARED now would never be delivered
		}
		if err == nil {
			claim.use(req.ProposerId)
		} else {
			claim.release()
		}
	} else {
		answer, err = n.timedGenerateInput(ctx, req.ClientRequest, req.ProposerId, input)
	}
	if err != nil {
		if ctx.Err() == nil {
			nodeLog.Printf("[node %d] llm generate error for req %s: %v", n.id, RequestKey(req.ClientRequest), err)
			n.setStatus(key, pb.Status_STATUS_PARTIAL, "unjudged")
		}
		return nil, fmt.Errorf("llm generate: %w", err)
	}
	nodeLog.Printf("[node %d] generated candidate for req %s: %q", n.id, RequestKey(req.ClientRequest), truncate(answer, 80))

	resp := n.buildPrepared(req, protocol, answer) // this node's signed candidate
	if attack == AttackBadSignature {
		nodeLog.Printf("[node %d] BYZANTINE (rate): invalid PREPARED signature for req %s", n.id, RequestKey(req.ClientRequest))
		resp.Signature = corruptSig(resp.Signature)
	}
	n.markResponded(key)
	return resp, nil
}

// buildPrepared signs answer as this node's candidate for req's round under
// protocol: the paper's ⟨PREPARED, p, n, e, d_m, s_r(t), r⟩σr, every signed
// field on the wire.
func (n *Node) buildPrepared(req *pb.PrepareRequest, protocol config.ConsensusMode, answer string) *pb.Prepared {
	c := &pb.Prepared{
		MsgType:       MsgType(KindPrepared, protocol),
		NodeId:        n.id,
		Answer:        answer,
		ProposerId:    req.ProposerId,
		SeqNum:        req.SeqNum,
		Attempt:       req.Attempt,
		RequestDigest: req.RequestDigest,
		Epoch:         req.Epoch,
	}
	c.Signature = crypto.Sign(n.privKey, candidatePayload(c))
	n.markOwnPrepared(instanceKey{req.ProposerId, req.SeqNum}, candidatePayload(c), c.Signature) // its own check skipped in verifyCandidates
	return c
}

// Rank handles RankingProtocol Phase 2 (paper's RANK): verify the proposer's
// and every candidate's signature, rank the set, and return the signed
// ordering (paper's RANKED). Same order as Accept: verify, record, find the
// client request (from the PREPARE — a RANK carries none — or fetched from
// the proposer), gate, then rank.
func (n *Node) Rank(ctx context.Context, req *pb.RankRequest) (_ *pb.Ranked, err error) {
	defer func() { n.logRefusal(KindRank, req.ProposerId, req.SeqNum, err) }()
	nodeLog.Printf("[node %d] RANK from proposer %d seq=%d (%d candidates)",
		n.id, req.ProposerId, req.SeqNum, len(req.Candidates))

	setHash, digest, err := n.verifyProposerRankParts(req) // its D(C) and digest
	if err != nil {
		nodeLog.Printf("[node %d] REFUSING rank from proposer %d seq=%d: %v", n.id, req.ProposerId, req.SeqNum, err)
		return nil, err
	}
	key := instanceKey{req.ProposerId, req.SeqNum} // this instance
	if err := n.awaitAttempt(ctx, key, req.Attempt, nil, nil); err != nil {
		return nil, err
	}
	if err := n.admit(n.recordRankDigest(req, n.clientRequestFor(key, req.RequestDigest), digest), KindRank, req.ProposerId, req.SeqNum); err != nil {
		return nil, err
	}
	m, err := n.requestOrFetch(ctx, key, req.RequestDigest) // the client's signed request this RANK's d_m names
	if err != nil {
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "no_request")
		return nil, err
	}
	if err := n.gate(ctx, key, KindRank, config.ModeRanking, m, req.Es.GetEpoch()); err != nil {
		return nil, err
	}

	// ── Byzantine behaviour ──────────────────────────────────────────────────
	if byz := n.getByzantine(); byz != nil {
		switch byz.Behavior {
		case ByzantineSilent:
			nodeLog.Printf("[node %d] BYZANTINE: silent on RankCandidates (sleeping)", n.id)
			n.stayQuiet(ctx)
			return nil, ctx.Err()

		case ByzantineAlwaysReject:
			// RankingProtocol has no accept/reject vote to cast (paper §4.3
			// has no Accept/Accepted round) — the closest analogue to
			// "always reject" is sending no RANKED message at all, dropped
			// by the proposer's collectFromPeers exactly like a transport
			// error.
			nodeLog.Printf("[node %d] BYZANTINE: always_reject on Rank — sending no ranking", n.id)
			return nil, fmt.Errorf("byzantine: always_reject (no ranking)")
		}
	}

	// ── Verify each candidate belongs to this round and is genuinely signed ──
	ref := roundRef{protocol: config.ModeRanking, proposerID: req.ProposerId, seqNum: req.SeqNum, attempt: req.Attempt, dm: req.RequestDigest, epoch: req.Es.GetEpoch()}
	if err := n.verifyCandidates(req.Candidates, ref); err != nil {
		nodeLog.Printf("[node %d] candidate check failed for req %s: %v", n.id, RequestKey(m), err)
		n.setStatus(key, pb.Status_STATUS_PARTIAL, "unjudged")
		return nil, err
	}
	n.markVerifiedSet(key, setHash) // D(C) of the set just verified

	// ── Compute ranking ──────────────────────────────────────────────────────
	// Uses this node's optional Ranker (Regime C LLM-judge) if installed,
	// else falls back to the pure validator.
	order := n.rankCandidates(ctx, m, req.ProposerId, req.Candidates) // this node's ordering of the candidate set, by candidate node_id
	nodeLog.Printf("[node %d] ranked candidates for req %s: order=%v", n.id, RequestKey(m), order)

	// ── Sign the ranking ─────────────────────────────────────────────────────
	// The signature commits to a hash of the candidate set we actually saw,
	// so a proposer that equivocates the set across Phase 2 cannot reuse this
	// ranking against a different set in Phase 3. It signs this node's own
	// ES of the RANK's e, never the RANK's: nodes that reached the same e
	// hold the same ES, so a GS the proposer forged into its RANK never
	// reaches L. The RANK's e is checked once, when it arrives (gate), as an
	// ACCEPT's or PREPARE's is: epochs that became stable while this node was
	// ranking don't end the round. Only a node that no longer holds its own
	// ES of e can't sign, and stays silent.
	e := req.Es.GetEpoch()
	w := n.ownWireES(e) // this node's own ES of e, the GS the ranking weights come from
	if w == nil {
		n.refuseESMismatch(key, config.ModeRanking)
		n.stayQuiet(ctx)
		return nil, fmt.Errorf("epoch state mismatch")
	}
	es := proto.Clone(w.es).(*pb.EpochState) // ownWireES's is shared, read-only
	ranking := &pb.Ranked{                   // paper ⟨RANKED, p, n, ES, d_m, D(C), π_r, r⟩σr
		MsgType:          MsgType(KindRanked, config.ModeRanking),
		NodeId:           n.id,
		Order:            order,
		ProposerId:       req.ProposerId,
		SeqNum:           req.SeqNum,
		Attempt:          req.Attempt,
		RequestDigest:    req.RequestDigest,
		CandidateSetHash: setHash,
		Es:               es,
	}
	ranking.Signature = crypto.Sign(n.privKey, rankingPayload(ranking))
	n.markOwnSigned(key, rankingPayload(ranking), ranking.Signature)

	// Authentication attack (4.d) on RankingProtocol: emit the RANKED with a
	// signature that does not verify. An honest proposer drops it in
	// validRanking, so the ranking never enters L.
	if byz := n.getByzantine(); byz != nil && byz.Behavior == ByzantineAuthentication {
		nodeLog.Printf("[node %d] BYZANTINE: authentication attack — emitting invalid RANKED signature", n.id)
		ranking.Signature = corruptSig(ranking.Signature)
	}
	n.byzBadSignature(m, config.ModeRanking, req.Attempt, &ranking.Signature)
	n.markResponded(key)
	return ranking, nil // every signed field on the wire
}

// ── Checks shared by Accept, Prepare and Rank ───────────────────────────────

// verifyProposerSig checks sig is proposer p's signature over payload. The
// signature is mandatory: an unsigned proposer message is not evidence of
// anything, so it is refused rather than acted on.
func (n *Node) verifyProposerSig(p int32, payload, sig []byte) error {
	if len(sig) == 0 {
		return fmt.Errorf("unsigned proposer message")
	}
	pub, err := n.pubKeyFor(p) // the proposer's key from the PKI
	if err != nil {
		return err
	}
	if !n.verify(pub, payload, sig) {
		return fmt.Errorf("invalid proposer signature")
	}
	return nil
}

// verifyProposerAccept checks an ACCEPT is what its proposer signed and that
// every unsigned part agrees with a signed digest: msg_type is
// ACCEPT/verification or ACCEPT/selection; the signature covers d_m, d_s
// (recomputed from the attached answer) and, on selection, D(C) (recomputed
// from the attached candidates); solution_hash is d_s. On verification the
// attached m must be the request d_m names, signed by its client (paper
// ⟨⟨ACCEPT, …⟩σp, m, s(t)⟩); on selection there must be none (⟨⟨ACCEPT, …,
// D(C)⟩σp, s*(t), C⟩ — m came with the PREPARE, see requestOrFetch). Only a
// message passing all of it is ever stored.
func (n *Node) verifyProposerAccept(req *pb.AcceptRequest) (config.ConsensusMode, error) {
	protocol, _, _, err := n.verifyProposerAcceptParts(req)
	return protocol, err
}

// verifyProposerAcceptParts is verifyProposerAccept that also returns D(C) (selection) and the signed payload's digest.
func (n *Node) verifyProposerAcceptParts(req *pb.AcceptRequest) (_ config.ConsensusMode, setHash, digest []byte, _ error) {
	return n.verifyProposerAcceptPartsKnown(req, nil)
}

// verifyProposerAcceptPartsKnown is verifyProposerAcceptParts that skips the
// ed25519 calls (proposer, and client on verification) when known marks this
// very message (msgKey) as passed here; every other check still runs.
func (n *Node) verifyProposerAcceptPartsKnown(req *pb.AcceptRequest, known *verifiedInfo) (_ config.ConsensusMode, setHash, digest []byte, _ error) {
	protocol, err := protocolOf(req.MsgType, KindAccept) // signed by the proposer, so the protocol it asked for is on record
	if err != nil {
		return "", nil, nil, err
	}
	if protocol == config.ModeVerification && len(req.Candidates) > 0 {
		return "", nil, nil, fmt.Errorf("ACCEPT/verification carries a candidate set")
	}
	if protocol == config.ModeSelection && req.ClientRequest != nil {
		return "", nil, nil, fmt.Errorf("ACCEPT/selection carries a client request (its m comes with the PREPARE)")
	}
	payload, setHash := acceptSignedParts(req) // what the proposer signed, and its D(C)
	digest = crypto.HashFields(payload)
	mk := known.msgKeyOf(digest, req.ProposerSig) // this message with its signature
	skip := known.knownMsg(mk)                    // its ed25519 calls already passed here
	if skip {
		n.skipVerify()
	} else if err := n.verifyProposerSig(req.ProposerId, payload, req.ProposerSig); err != nil {
		return "", nil, nil, err
	}
	if !bytes.Equal(req.SolutionHash, crypto.HashFields([]byte(req.ProposedAnswer))) {
		return "", nil, nil, fmt.Errorf("solution hash mismatch")
	}
	if protocol == config.ModeVerification {
		if err := n.verifyClientAuthorizationSkip(req.ClientRequest, req.RequestDigest, skip || known.knownReq(req.RequestDigest)); err != nil {
			return "", nil, nil, fmt.Errorf("client authorization: %w", err)
		}
	}
	known.remember(mk)
	return protocol, setHash, digest, nil
}

// verifyProposerPrepare is verifyProposerAccept for a PREPARE.
func (n *Node) verifyProposerPrepare(req *pb.PrepareRequest) (config.ConsensusMode, error) {
	protocol, _, err := n.verifyProposerPrepareKnown(req, nil)
	return protocol, err
}

// verifyProposerPrepareKnown is verifyProposerPrepare that also returns the
// signed payload's digest, and skips the ed25519 calls (proposer, client)
// when known marks this very message as passed here.
func (n *Node) verifyProposerPrepareKnown(req *pb.PrepareRequest, known *verifiedInfo) (config.ConsensusMode, []byte, error) {
	protocol, err := protocolOf(req.MsgType, KindPrepare) // the protocol this PREPARE runs under
	if err != nil {
		return "", nil, err
	}
	payload := prepareSignedPayload(req) // what the proposer signed
	digest := crypto.HashFields(payload)
	mk := known.msgKeyOf(digest, req.ProposerSig) // this message with its signature
	skip := known.knownMsg(mk)                    // its ed25519 calls already passed here
	if skip {
		n.skipVerify()
	} else if err := n.verifyProposerSig(req.ProposerId, payload, req.ProposerSig); err != nil {
		return "", nil, err
	}
	if err := n.verifyClientAuthorizationSkip(req.ClientRequest, req.RequestDigest, skip || known.knownReq(req.RequestDigest)); err != nil {
		return "", nil, fmt.Errorf("client authorization: %w", err)
	}
	known.remember(mk)
	return protocol, digest, nil
}

// verifyProposerRank is verifyProposerAccept for a RANK. The candidates are
// bound by the signature (through D(C)); whether each is itself genuinely
// signed is checked by the handler before ranking (a RANK over a bad set is
// still the proposer's signed statement, so it is kept as evidence). A RANK
// carries no m (paper ⟨⟨RANK, …⟩σp, C⟩): the client's authorization is checked
// on the m the PREPARE brought (requestOrFetch).
func (n *Node) verifyProposerRank(req *pb.RankRequest) error {
	_, _, err := n.verifyProposerRankParts(req)
	return err
}

// verifyProposerRankParts is verifyProposerRank that also returns D(C) and the signed payload's digest.
func (n *Node) verifyProposerRankParts(req *pb.RankRequest) (setHash, digest []byte, _ error) {
	return n.verifyProposerRankPartsKnown(req, nil)
}

// verifyProposerRankPartsKnown is verifyProposerRankParts that skips the
// proposer's ed25519 call when known marks this very message as passed here.
func (n *Node) verifyProposerRankPartsKnown(req *pb.RankRequest, known *verifiedInfo) (setHash, digest []byte, _ error) {
	if _, err := protocolOf(req.MsgType, KindRank); err != nil {
		return nil, nil, err
	}
	payload, setHash := rankSignedParts(req) // what the proposer signed, and its D(C)
	digest = crypto.HashFields(payload)
	mk := known.msgKeyOf(digest, req.ProposerSig) // this message with its signature
	if known.knownMsg(mk) {
		n.skipVerify()
	} else if err := n.verifyProposerSig(req.ProposerId, payload, req.ProposerSig); err != nil {
		return nil, nil, err
	}
	known.remember(mk)
	return setHash, digest, nil
}

// admit turns the outcome of recording a proposer message into whether the
// handler goes on: only a first-of-its-kind message is acted on. A
// re-delivery gets no second response (so a replica never signs two
// responses for one instance); a conflicting message is kept as equivocation
// evidence but not acted on; a message at or below the proposer's certified
// checkpoint is stale.
func (n *Node) admit(res recordResult, kind string, p int32, seq int64) error {
	switch res {
	case recordDuplicate:
		return fmt.Errorf("%s from proposer %d seq %d already handled (re-delivery)", kind, p, seq)
	case recordConflict:
		return fmt.Errorf("conflicting %s from proposer %d seq %d (stored as evidence)", kind, p, seq)
	case recordStale:
		return fmt.Errorf("%s from proposer %d seq %d is below its certified checkpoint", kind, p, seq)
	case recordTooFar:
		return fmt.Errorf("%s from proposer %d seq %d is past the high-water mark", kind, p, seq)
	case recordStaleAttempt:
		return fmt.Errorf("%s from proposer %d seq %d is of an earlier attempt (stored as evidence)", kind, p, seq)
	}
	return nil
}

// gate runs the refusals every first-phase message is subject to, each
// recorded as this node's status MISMATCH (detail below) and none of them
// penalized:
//
//   - "wrong_protocol": the protocol in the proposer's signed msg_type is not
//     the one the client signed in m.type;
//   - "not_designated": the proposer is not the one this node's own view of
//     the client's list designates for m (awaitDesignated, request_handler.go) —
//     which may mean waiting out the rest of this node's current t_retry first.
//     Checked once per attempt, at its first message: the ACCEPT/selection or
//     RANK of an attempt whose PREPARE passed here is not checked again;
//   - "already_processed": m's (c, τc) was already applied here (the paper's
//     "(c, τc) distinguishes retransmissions", enforced by validators too);
//   - "es_mismatch": the message's e is later than this node's own, or more
//     than 2·epoch_lag older (epochAcceptable). As the
//     paper says, the node then "does not send the corresponding protocol
//     response": it stays silent, like the ByzantineSilent case.
func (n *Node) gate(ctx context.Context, key instanceKey, kind string, protocol config.ConsensusMode, m *pb.ClientRequest, epoch uint64) error {
	if err := checkRequestedProtocol(m, protocol); err != nil {
		n.refuse(key, pb.Status_STATUS_MISMATCH, "wrong_protocol")
		return err
	}
	if kind == KindPrepare || !n.designatedAttempt(key) { // an ACCEPT/RANK of an attempt whose PREPARE passed here keeps its proposer
		if !n.awaitDesignated(ctx, m, key.proposer) {
			n.refuse(key, pb.Status_STATUS_MISMATCH, "not_designated")
			return fmt.Errorf("proposer %d is not designated for client %s's request τc=%d", key.proposer, m.ClientId, m.Timestamp)
		}
		if kind == KindPrepare {
			n.markDesignated(key)
		}
	}
	if n.requestApplied(m) {
		n.refuse(key, pb.Status_STATUS_MISMATCH, "already_processed")
		return fmt.Errorf("client %s request τc=%d already processed", m.ClientId, m.Timestamp)
	}
	if !n.epochAcceptable(epoch) {
		n.refuseESMismatch(key, protocol)
		n.stayQuiet(ctx)
		return fmt.Errorf("epoch state mismatch") // even once ctx is done: it is still the reason, for the message log
	}
	return nil
}

// stayQuiet blocks until ctx ends or byzantine_silent_sec passes: how this
// node sends "no response" rather than a fast error.
func (n *Node) stayQuiet(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(n.cfg.Consensus.ByzantineSilentSec) * time.Second):
	}
}

// candidatesSorted reports whether candidates are in ascending node_id order
// — the canonical order of a candidate set (paper §4.2), so every node
// derives the same D(C) and ranks the same list.
func candidatesSorted(candidates []*pb.Prepared) bool {
	for i := 1; i < len(candidates); i++ {
		if candidates[i-1].NodeId >= candidates[i].NodeId {
			return false
		}
	}
	return true
}

// generateProposerAnswer is this proposer's answer to req in attempt. A
// wrong_answer proposer asks its LLM for a plausible wrong answer instead
// (llm.WrongAnswerPrompt) — one call either
// way — and the lie is kept in the round's Byzantine telemetry. An
// equivocating verification proposer asks for two answers in one call
// (llm.TwoAnswersPrompt, one per line): the first is its answer, the second
// goes in its conflicting ACCEPT. An equivocating selection proposer asks
// nothing more: its conflicting ACCEPT names another candidate of C
// (runSelectionConsensus).
func (n *Node) generateProposerAnswer(ctx context.Context, req *pb.ClientRequest, attempt int32) (string, error) {
	lie := false // whether this attempt proposes a wrong answer
	if byz := n.proposerByzantine(attempt); byz != nil && byz.Behavior == ByzantineWrongAnswer ||
		n.byzAttack(req, config.ConsensusMode(req.Type), true, attempt) == AttackWrongAnswer {
		lie = true
	}
	mode := config.ConsensusMode(req.Type)
	equiv := !lie && mode == config.ModeVerification && n.equivocates(req, attempt)
	two := equiv        // both answers from one call
	input := req.Prompt // the LLM's input: the task, the instruction to answer it wrongly, or to answer it twice
	switch {
	case lie:
		input = llm.WrongAnswerPrompt(req.Prompt)
	case two:
		input = llm.TwoAnswersPrompt(req.Prompt)
	}
	answer, err := n.timedGenerateInput(ctx, req, n.id, input) // this proposer's own answer
	if err != nil {
		return "", fmt.Errorf("llm generate: %w", err)
	}
	if two {
		if first, second, ok := llm.SplitTwoAnswers(answer); ok {
			answer = first
			n.equivLies.Store(equivLieKey(req, attempt), second)
			n.noteLie(RequestKey(req), second)
		} else { // one answer only: proposed as is, no conflicting ACCEPT
			answer = strings.TrimSpace(answer)
			nodeLog.Printf("[node %d] BYZANTINE: one answer, not two, for the conflicting ACCEPT of req %s", n.id, RequestKey(req))
		}
	}
	if lie {
		nodeLog.Printf("[node %d] BYZANTINE: wrong answer for req %s: %q", n.id, RequestKey(req), truncate(answer, 80))
		n.noteLie(RequestKey(req), answer)
	} else {
		nodeLog.Printf("[node %d] generated answer for req %s: %q", n.id, RequestKey(req), truncate(answer, 80))
	}
	return answer, nil
}

// equivLieKey names an attempt of a request in Node.equivLies.
func equivLieKey(req *pb.ClientRequest, attempt int32) string {
	return fmt.Sprintf("%s/%d", RequestKey(req), attemptOf(attempt))
}

// ── Peer management ───────────────────────────────────────────────────────────

// ConnectPeers dials every other node, then starts the background checkpoint
// loop (checkpoint.go), which needs the peers. Peer public keys are not
// exchanged here — every node already has them from the PKI. Close stops the
// loop.
func (n *Node) ConnectPeers(retries int, retryDelay time.Duration) error {
	for _, nodeCfg := range n.cfg.Nodes {
		if nodeCfg.ID == n.id {
			continue
		}
		var (
			conn *grpc.ClientConn // gRPC connection to this peer, dialed with retry below
			err  error            // last dial error, if any
		)
		for i := 0; i < retries; i++ {
			conn, err = grpc.NewClient(nodeCfg.Address,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessageBytes), grpc.MaxCallSendMsgSize(MaxMessageBytes)), // reports and epoch records outgrow gRPC's 4 MB default
				// logs every message sent to this peer (msglog.go)
				grpc.WithUnaryInterceptor(n.clientInterceptor))
			if err == nil {
				break
			}
			nodeLog.Printf("[node %d] dial peer %d at %s failed (attempt %d/%d): %v",
				n.id, nodeCfg.ID, nodeCfg.Address, i+1, retries, err)
			time.Sleep(retryDelay)
		}
		if err != nil {
			return fmt.Errorf("node %d: could not dial peer %d: %w", n.id, nodeCfg.ID, err)
		}

		peerClient := pb.NewPBFTNodeClient(conn) // gRPC client stub for this peer
		n.peers[nodeCfg.ID] = peerClient
		nodeLog.Printf("[node %d] connected to peer %d at %s", n.id, nodeCfg.ID, nodeCfg.Address)
	}
	go n.runCheckpointing()
	return nil
}

// Close stops this node's background checkpoint loop. The gRPC server is the
// caller's to stop, and the message log its to close (CloseMessageLog) once
// the server has drained, so the log keeps the in-flight rounds' tail.
func (n *Node) Close() {
	n.stopOnce.Do(func() { close(n.stop) })
}

// MaxMessageBytes caps one gRPC message between nodes, both ways. A
// checkpoint report carries every instance of its interval, and an epoch
// record 2f+1 such reports, so at a large checkpoint_interval or cluster they
// outgrow gRPC's 4 MB default — and an epoch that can't be sent never
// becomes stable.
const MaxMessageBytes = 256 << 20

// ServerOptions are the gRPC server options every node's server needs (the
// MaxMessageBytes cap); append the interceptors to them.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(MaxMessageBytes), grpc.MaxSendMsgSize(MaxMessageBytes)}
}

// getPeerKey returns peerID's public key from the PKI, or (nil, false) if the
// PKI has none.
func (n *Node) getPeerKey(peerID int32) (ed25519.PublicKey, bool) {
	return n.reg.Node(peerID)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// truncate shortens s to at most n bytes for log readability, appending an
// ellipsis when it had to cut.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
