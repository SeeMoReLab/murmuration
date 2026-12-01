package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"murmuration/internal/validator"
)

// ─── Top-level config ────────────────────────────────────────────────────────

// Config is the full cluster configuration loaded from config.yaml.
type Config struct {
	Consensus  ConsensusConfig  `yaml:"consensus"`  // protocol mode, quorum size, timeouts, grace periods
	Reputation ReputationConfig `yaml:"reputation"` // PR/SQ scoring parameters (only consumed by RankingProtocol)
	Memory     MemoryConfig     `yaml:"memory"`     // how many stable epochs a node keeps in memory
	Validator  validator.Config `yaml:"validator"`  // which deterministic ranker to build
	PKI        PKIConfig        `yaml:"pki"`        // where the key files live and how many clients exist
	Nodes      []NodeConfig     `yaml:"nodes"`      // per-node identity, address, and LLM assignment
	Simulation SimulationConfig `yaml:"simulation"` // simulation knobs (reuse of verified signatures)
}

// SimulationConfig holds the simulation knobs. The simulated delays (Seed,
// GeoDelay, LinkLatencyMs, LLMConfig.MockDelayMs) were removed; the loader
// refuses their keys.
type SimulationConfig struct {
	// ReuseVerified lets a node skip, in a COMMIT, the signature checks of
	// items it already verified itself (the candidate set, the client
	// request, its own ACCEPTED/RANKED), by comparing digests. Absent: on.
	ReuseVerified *bool `yaml:"reuse_verified"`
}

// ReuseVerifiedOn reports whether simulation.reuse_verified is on (absent: on).
func (c *Config) ReuseVerifiedOn() bool {
	return c.Simulation.ReuseVerified == nil || *c.Simulation.ReuseVerified
}

// PKIConfig locates the public-key infrastructure (paper §2): every node's and
// every client's public key under <dir>/public, node private keys under
// <dir>/nodes, client private keys under <dir>/clients. Generate them with
// `go run ./cmd/pki`. Nodes and clients learn every public key from here, never
// from the other party.
type PKIConfig struct {
	Dir          string `yaml:"dir"`           // key directory root; default "keys"
	TotalClients int    `yaml:"total_clients"` // number of clients client-0 … client-{m-1}; default 1
}

// ConsensusMode selects which consensus protocol to run.
type ConsensusMode string

const (
	// ModeVerification — paper Protocol 1 (§4.1, deterministic solutions):
	// validator generates its own answer and ranks it against the proposer's
	// proposed answer.
	ModeVerification ConsensusMode = "verification"

	// ModeSelection — paper Protocol 2 (§4.2, non-deterministic solution /
	// deterministic judgment): proposer collects 2f+1 candidates, picks
	// Rank[0], validators re-run Rank to verify the proposer's pick.
	ModeSelection ConsensusMode = "selection"

	// ModeRanking — paper Protocol 3 (§4.3, non-deterministic solution /
	// non-deterministic judgment): three-phase — every node ranks the
	// candidate set, proposer aggregates by reputation-weighted sum-of-positions,
	// validators re-aggregate.
	ModeRanking ConsensusMode = "ranking"
)

// ParseMode validates and normalizes a caller-supplied protocol type string,
// case-insensitive. Used wherever a request's type comes from a flag or CSV
// column instead of a config file — there is no config-level default to fall
// back to; every caller must supply this explicitly.
func ParseMode(s string) (ConsensusMode, error) {
	m := ConsensusMode(strings.ToLower(strings.TrimSpace(s)))
	switch m {
	case ModeVerification, ModeSelection, ModeRanking:
		return m, nil
	default:
		return "", fmt.Errorf("unknown type %q (want verification|selection|ranking)", s)
	}
}

// ConsensusConfig controls the shared BFT machinery: quorum size, timeouts,
// which protocol runs, and the per-phase grace periods.
type ConsensusConfig struct {
	TotalNodes         int `yaml:"total_nodes"`          // n, the cluster size
	MaxFaults          int `yaml:"max_faults"`           // f, the tolerated number of byzantine nodes
	Quorum             int `yaml:"quorum"`               // 2f+1
	ByzantineSilentSec int `yaml:"byzantine_silent_sec"` // how long a `silent` byzantine node sleeps before giving up

	// Timeouts are a request's two timeouts, per request type (protocol):
	// node_sec bounds a proposer's whole round — every phase shares it — and
	// sets t_retry and the instance deadline; client_sec is the client's
	// timer t before it broadcasts. Unset types take DefaultTimeouts.
	Timeouts map[string]TypeTimeouts `yaml:"timeouts"`

	// LLMJudge installs a per-node LLM judge for RankingProtocol's Phase 2
	// ranking, in place of the pure validator (paper's Regime C, "LLM as jury").
	//
	// It matters more than it looks. With no judge, every node ranks the same
	// candidate set with the same pure function, so all rankings are identical
	// and the sum-of-positions aggregation can never disagree — RankingProtocol
	// degenerates into an expensive SelectionProtocol. The judge is what makes
	// the aggregation carry information, and it stays BFT-safe because each
	// ranking is signed and committed in Phase 2 while Phase 3 validators only
	// re-run the pure aggregation over those rankings.
	//
	// Costs one extra LLM call per node per round, and only applies in
	// ranking mode. Pointless with mock LLMs (the judge cannot parse a
	// ranking out of a mock answer, so every node falls back to the validator),
	// which is why the benchmark configs leave it off.
	LLMJudge bool `yaml:"llm_judge"`

	// LLMJudgeCriterion overrides what the judge ranks on. Empty uses
	// judge.DefaultCriterion.
	LLMJudgeCriterion string `yaml:"llm_judge_criterion"`

	// Grace periods (paper's t_g / t_gp / t_gr): once a phase has its minimum
	// 2f peer responses, wait this long for stragglers before finalizing.
	// Lets slow honest peers in rather than letting a fast Byzantine peer
	// displace them by finishing first. 0 proceeds immediately at the floor.
	// These used to be one shared knob (phase1_grace_ms); they are now split
	// because the three phases have distinct cost/latency tradeoffs (see
	// CLAUDE.md's "Phase 1 grace and candidate exclusion" section).

	// VoteGraceMs (paper t_g): post-quorum accept/ranked-vote collection grace,
	// shared by all three protocols' final vote round.
	VoteGraceMs int `yaml:"vote_grace_ms"`
	// CandidateGraceMs (paper t_gp): candidate-collection grace for
	// SelectionProtocol Phase 1 and RankingProtocol Phase 1.
	CandidateGraceMs int `yaml:"candidate_grace_ms"`
	// RankingGraceMs (paper t_gr): ranking-collection grace for RankingProtocol
	// Phase 2.
	RankingGraceMs int `yaml:"ranking_grace_ms"`

	// CheckpointInterval is I, the number of consecutive instances of one
	// proposer a checkpoint covers (paper §5.1): every replica reports each
	// interval (cp_p − I, cp_p] of p it holds complete data for, and each
	// certified interval is one checkpoint epoch (§5.2) — the only thing that
	// advances the stable epoch state and applies rewards and penalties (see
	// internal/node/checkpoint.go and epoch.go). Default 10.
	CheckpointInterval int `yaml:"checkpoint_interval"`

	// CheckpointGraceMs is the epoch leader's checkpoint-report grace
	// (paper-external, t_gc): once the leader holds 2f+1 reports for a
	// proposer's next interval, it waits this long for the remaining reports
	// before proposing the epoch — more reports in the checkpoint quorum mean
	// more refusals and more evidence seen, so fewer missed penalties and
	// recoveries. It proposes at once if all N reports are in. Every other
	// node's timer that waits for the leader to propose must add it: a timer
	// of t_wait becomes t_wait + t_gc (EpochTimeout). Default 250.
	CheckpointGraceMs int `yaml:"checkpoint_grace_ms"`

	// EpochWaitMs is t_wait, a replica's base wait for epoch progress: once
	// it holds 2f+1 checkpoint reports for some proposer's next interval, it
	// starts a timer of t_wait + t_gc (EpochTimeout) and starts a view change
	// if no epoch becomes stable before it expires (internal/node/epoch.go).
	// Default 2000.
	EpochWaitMs int `yaml:"epoch_wait_ms"`

	// CheckpointReport is what a checkpoint report carries per instance
	// (internal/node/checkpoint.go): "optimistic" (default) — one row per
	// sequence with message digests, statuses and scores; evidence moves only
	// for a disputed instance (internal/node/rows.go); "attempt" — the same
	// rows with one digest per attempt (internal/node/attemptrows.go); or
	// "pessimistic" — the reporter's whole record of every instance.
	CheckpointReport string `yaml:"checkpoint_report"`

	// ProofGraceMs is t_proof: how long the epoch leader waits for the
	// evidence of a disputed instance (optimistic and attempt reports). Every
	// replica timer waiting on the leader includes it in those formats
	// (EpochTimeout). Default 250.
	ProofGraceMs int `yaml:"proof_grace_ms"`

	// MaxSelfRetries caps the attempts a proposer starts on its own after f+1
	// REJECTs of a request, before any broadcast reaches it
	// (internal/node/request_handler.go): attempts 2 … 1+k. Past it the
	// proposer waits for the client's broadcast. It bounds what one request
	// costs before failover — inferences at every node, penalties, and the
	// evidence a checkpoint report carries. 0 uses the default (3); -1 turns
	// self-retry off.
	MaxSelfRetries int `yaml:"max_self_retries"`

	// EpochLag is x, how many stable epochs back a proposer binds its rounds
	// (internal/node/epochstate.go): a proposer at stable e binds every round
	// to max(e − x, 0), and a node answers a message bound to any epoch from
	// its own e − 2x to its own e, in every protocol — so nodes up to x
	// epochs apart, either way, answer each other. 0 (default): only a node's
	// own e. Must satisfy 2x < memory.window, so the oldest accepted epoch is
	// still in memory.
	EpochLag int `yaml:"epoch_lag"`
}

// defaultMaxSelfRetries is MaxSelfRetries' default.
const defaultMaxSelfRetries = 3

// SelfRetryLimit is how many attempts a proposer may start on its own for
// one request (MaxSelfRetries; 0 means the default, -1 none).
func (c ConsensusConfig) SelfRetryLimit() int {
	switch {
	case c.MaxSelfRetries < 0:
		return 0
	case c.MaxSelfRetries == 0:
		return defaultMaxSelfRetries
	}
	return c.MaxSelfRetries
}

// CheckpointGrace is t_gc (CheckpointGraceMs).
func (c ConsensusConfig) CheckpointGrace() time.Duration {
	return time.Duration(c.CheckpointGraceMs) * time.Millisecond
}

// EpochWait is t_wait (EpochWaitMs).
func (c ConsensusConfig) EpochWait() time.Duration {
	return time.Duration(c.EpochWaitMs) * time.Millisecond
}

// Checkpoint report formats (CheckpointReport).
const (
	ReportPessimistic = "pessimistic"
	ReportOptimistic  = "optimistic"
	ReportAttempt     = "attempt"
)

// DigestReports reports whether checkpoint reports carry digest rows
// (optimistic or attempt), whose disputed instances the leader gathers for up to t_proof.
func (c ConsensusConfig) DigestReports() bool {
	f := c.ReportFormat()
	return f == ReportOptimistic || f == ReportAttempt
}

// ReportFormat is CheckpointReport, "optimistic" when unset.
func (c ConsensusConfig) ReportFormat() string {
	if c.CheckpointReport == "" {
		return ReportOptimistic
	}
	return c.CheckpointReport
}

// ProofGrace is t_proof (ProofGraceMs); 250 ms when unset (a config built in code).
func (c ConsensusConfig) ProofGrace() time.Duration {
	if c.ProofGraceMs <= 0 {
		return 250 * time.Millisecond
	}
	return time.Duration(c.ProofGraceMs) * time.Millisecond
}

// EpochTimeout is how long a node waits for the epoch leader to make
// progress when it would otherwise wait wait (t_wait): the leader holds every
// eligible operation for up to t_gc after its 2f+1st report, and with digest
// reports may then gather disputed evidence for up to t_proof, so every such
// timer is t_wait + t_gc (+ t_proof).
func (c ConsensusConfig) EpochTimeout(wait time.Duration) time.Duration {
	d := wait + c.CheckpointGrace()
	if c.DigestReports() {
		d += c.ProofGrace()
	}
	return d
}

// RetryMargin is how long a node waits for its own part in an attempt to end
// before refusing the next attempt (attemptWait).
const RetryMargin = time.Second

// TypeTimeouts are one request type's two timeouts.
type TypeTimeouts struct {
	NodeSec   int `yaml:"node_sec"`   // a proposer's whole round, every phase included
	ClientSec int `yaml:"client_sec"` // the client's timer t before it broadcasts
}

// DefaultTimeouts are the timeouts of a type the config leaves out, sized
// for the slowest model: per sequential LLM step, the p95 of the slowest of
// the four models profiled in n=4 round runs, summed with the graces on the
// path and rounded up (client = node + 2 s).
var DefaultTimeouts = map[ConsensusMode]TypeTimeouts{
	ModeVerification: {NodeSec: 25, ClientSec: 27},   // generate 10.3 + validator generate 10.3 (3.8-flash)
	ModeSelection:    {NodeSec: 140, ClientSec: 142}, // generate 85.0 + select 26.8 + check 26.8 (3.6-flash) + t_gp
	ModeRanking:      {NodeSec: 45, ClientSec: 47},   // generate 28.8 + rank 14.1 (3.8-flash) + t_gp + t_gr
}

// timeoutsOf is mode's timeouts: the config's, else DefaultTimeouts (a mode
// with neither — an unknown one — gets the longest default).
func (c ConsensusConfig) timeoutsOf(mode ConsensusMode) TypeTimeouts {
	if t, ok := c.Timeouts[string(mode)]; ok {
		return t
	}
	if t, ok := DefaultTimeouts[mode]; ok {
		return t
	}
	return DefaultTimeouts[ModeSelection]
}

// RoundTimeout is a request type's node-side timeout: it bounds a
// proposer's whole round, from the attempt's start, every phase included.
func (c ConsensusConfig) RoundTimeout(mode ConsensusMode) time.Duration {
	return time.Duration(c.timeoutsOf(mode).NodeSec) * time.Second
}

// ClientTimeout is a request type's client-side timer t: how long the client
// waits for its direct attempt before it broadcasts.
func (c ConsensusConfig) ClientTimeout(mode ConsensusMode) time.Duration {
	return time.Duration(c.timeoutsOf(mode).ClientSec) * time.Second
}

// RetryTimeout is t_retry for a request type: the instance deadline, so a
// relay waits on a proposer as long as a replica waits for its COMMIT — an
// honest round has ended, its reply arrived and its COMMIT gone out before
// a relay moves on. Shared by the nodes and the clients.
func (c ConsensusConfig) RetryTimeout(mode ConsensusMode) time.Duration {
	return c.InstanceDeadline(mode)
}

// InstanceDeadline is how long after an instance's first proposer message a
// node waits before concluding no COMMIT is coming: the round, then the
// vote grace t_g the COMMIT follows the REPLY by, plus slack for its delivery.
func (c ConsensusConfig) InstanceDeadline(mode ConsensusMode) time.Duration {
	return c.RoundTimeout(mode) + time.Duration(c.VoteGraceMs)*time.Millisecond + time.Second
}

// MaxInstanceDeadline is the longest InstanceDeadline over the request types,
// for a wait that no single type governs.
func (c ConsensusConfig) MaxInstanceDeadline() time.Duration {
	var d time.Duration
	for _, m := range []ConsensusMode{ModeVerification, ModeSelection, ModeRanking} {
		d = max(d, c.InstanceDeadline(m))
	}
	return d
}

// SetNodeTimeoutForTest gives every request type node timeout sec, and a
// client timeout of at least that. Tests only; production code never calls it.
func (c *ConsensusConfig) SetNodeTimeoutForTest(sec int) {
	c.Timeouts = map[string]TypeTimeouts{}
	for m := range DefaultTimeouts {
		c.Timeouts[string(m)] = TypeTimeouts{NodeSec: sec, ClientSec: sec}
	}
}

// MaxRoundTimeout is the longest node-side timeout over the request types.
func (c ConsensusConfig) MaxRoundTimeout() time.Duration {
	var d time.Duration
	for _, m := range []ConsensusMode{ModeVerification, ModeSelection, ModeRanking} {
		d = max(d, c.RoundTimeout(m))
	}
	return d
}

// MaxRetryTimeout is the longest t_retry over the request types.
func (c ConsensusConfig) MaxRetryTimeout() time.Duration {
	var d time.Duration
	for _, m := range []ConsensusMode{ModeVerification, ModeSelection, ModeRanking} {
		d = max(d, c.RetryTimeout(m))
	}
	return d
}

// ReputationConfig controls reputation-weighted scoring (paper §3, Eq. 1-2).
//
// A node's reputation splits into two independently-discounted components:
// a GLOBAL participation-reliability score PR(n) (shared across all three
// protocols — an agent's promptness/honesty track record is not per-task-type)
// and a PER-FAMILY solution-quality score SQ(n,a) (kept separate per protocol,
// since an agent's answer quality may differ across task categories):
//
//	PR(n)   = clamp(1 + (1−γ)/(1−γ^T)·Σ γ^(T−t)·p_t − (1−δ)/(1−δ^T)·Σ δ^(T−t)·x_t, PRFloor, PRCeiling)
//	SQ(n,a) = clamp(1 + (1−λ)/(1−λ^T)·Σ λ^(T−t)·s_t − (1−μ)/(1−μ^T)·Σ μ^(T−t)·x_t, SQFloor, SQCeiling)
//	R(n,a)  = PR(n) + SQ(n,a)
//
// The +1 offset centers a no-history node at PR = SQ = 1; the clamps keep
// each component strictly positive (a penalized node never goes negative)
// and bound how much influence any one node can accumulate.
//
// Only RankingProtocol (Protocol 3) ever weights anything with R(n,a): the
// reputation-weighted sum-of-positions when aggregating rankings. The accept/
// commit quorum in all three protocols is a plain count of 2f+1 matching
// votes — reputation never changes whether a round commits, only (in
// RankingProtocol) which candidate wins. R(n,a) is used as the ranking weight
// directly — the per-component clamps already bound it to
// [PRFloor+SQFloor, PRCeiling+SQCeiling] (anti-centralization, paper §3).
type ReputationConfig struct {
	// Gamma is the PR reward discount γ ∈ (0,1]; higher = longer reward memory.
	Gamma float64 `yaml:"gamma"`
	// Delta is the PR penalty discount δ ∈ (0,1]; higher = longer penalty memory.
	Delta float64 `yaml:"delta"`
	// Lambda is the SQ reward discount λ ∈ (0,1]; higher = longer reward memory.
	Lambda float64 `yaml:"lambda"`
	// Mu is the SQ penalty discount μ ∈ (0,1]; higher = longer penalty memory.
	Mu float64 `yaml:"mu"`
	// PRFloor/PRCeiling bound PR(n) after the +1 offset. The floor keeps a
	// marginalized node from being silenced entirely; the ceiling caps how much
	// participation credit any one node can accumulate.
	PRFloor   float64 `yaml:"pr_floor"`
	PRCeiling float64 `yaml:"pr_ceiling"`
	// SQFloor/SQCeiling bound SQ(n,a) after the +1 offset, same roles as above.
	SQFloor   float64 `yaml:"sq_floor"`
	SQCeiling float64 `yaml:"sq_ceiling"`
	// ParticipationValue is p, what one participation (a phase a node's
	// signed message makes the finalized set) adds to PR's reward sum;
	// SolutionValue is s, a round's solution-quality pool on SQ's;
	// ProtocolPenaltyValue is X_P, one provable protocol offense on PR's
	// track (equivocation, the aggregation lie); SolutionPenaltyValue is
	// X_S, one wrong answer or selection on SQ's. An epoch's totals count
	// them in units (1, 2, 1 per track); these weigh them. They are small
	// because one epoch certifies checkpoint_interval instances: an honest
	// node's per-epoch participation is ~1.5·I units, and at p = 1 PR sat at
	// its ceiling from the first epoch, with penalties invisible.
	ParticipationValue   float64 `yaml:"participation_value"`
	SolutionValue        float64 `yaml:"solution_value"`
	ProtocolPenaltyValue float64 `yaml:"protocol_penalty_value"`
	SolutionPenaltyValue float64 `yaml:"solution_penalty_value"`
}

// NodeConfig is one cluster member's identity, network address, and LLM assignment.
type NodeConfig struct {
	ID      int32     `yaml:"id"`      // this node's cluster-wide identifier
	Address string    `yaml:"address"` // host:port this node's gRPC server listens on
	LLM     LLMConfig `yaml:"llm"`     // which LLM provider/model this node uses
}

// LLMConfig selects and configures one node's LLM provider.
type LLMConfig struct {
	Provider  string `yaml:"provider"`    // "gemini" | "openai" | "deepseek" | "qwen" | "groq" | "openrouter" | "ollama" | "vllm" | "openai_compat" | "mock"
	Model     string `yaml:"model"`       // provider-specific model identifier
	APIKeyEnv string `yaml:"api_key_env"` // name of the environment variable holding the API key
	// LatencyMs adds a fixed artificial delay before each generation. It exists
	// so heterogeneous node speed can be studied deterministically: real cloud
	// models differ by 2x and drift with load and rate limits, which makes any
	// latency-sensitive behaviour (the Phase 1 grace window, and which nodes it
	// shuts out) impossible to measure repeatably against them. 0 = no delay.
	LatencyMs int `yaml:"latency_ms"`

	// MockLLM makes the node answer with the mock LLM instead of its
	// provider (no API call), with no delay.
	MockLLM bool `yaml:"mock_llm"`

	// BaseURL overrides the provider's default endpoint. Required for any
	// OpenAI-compatible server reached at a non-default URL (e.g. a remote
	// Ollama host); optional otherwise. Empty → provider default.
	BaseURL string `yaml:"base_url"`

	// Params are the node's request settings (temperature, top_p, top_k, max_tokens,
	// chat_template_kwargs, reasoning_effort, thinking_level, …). OpenAI-
	// compatible providers send them in each request as is; gemini maps them
	// into generationConfig. A node sends exactly its params; with none,
	// gemini / groq / openrouter / ollama send temperature 0.7 and max_tokens
	// 1024 (the old fixed values), the others nothing (the API's defaults).
	Params map[string]any `yaml:"params"`
}

// APIKey resolves the key from the environment.
func (l *LLMConfig) APIKey() (string, error) {
	key := os.Getenv(l.APIKeyEnv) // the raw environment variable value
	if key == "" {
		return "", fmt.Errorf("env var %s is not set", l.APIKeyEnv)
	}
	return key, nil
}

// DefaultMemoryWindow is memory.window when the config sets none.
const DefaultMemoryWindow = 50

// MemoryConfig is how much certified history a node keeps.
type MemoryConfig struct {
	// Window is the number of most recent stable epochs a node keeps in
	// memory. It is T of the reputation series (Eq. 1–2 sum over the last
	// Window certified epochs, one entry each), and it bounds how long a
	// finished request's info — the proposer's round with its reply, the
	// relay chain, the applied (c, τc) entry, the evidence record of its
	// instance — is kept: while the epoch its round ran under is one of the
	// last Window stable epochs, and for at least (N+1)·t_retry.
	Window int `yaml:"window"`
}

// Epochs is memory.window, or DefaultMemoryWindow for a config built in code
// without it.
func (m MemoryConfig) Epochs() int {
	if m.Window <= 0 {
		return DefaultMemoryWindow
	}
	return m.Window
}

// InMemory reports whether epoch e is still among the last Epochs() stable
// epochs when the stable epoch is stable.
func (m MemoryConfig) InMemory(e, stable uint64) bool {
	return e+uint64(m.Epochs()) > stable
}

// ─── Loader ──────────────────────────────────────────────────────────────────

// Load reads, parses, defaults, and validates the config at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path) // raw YAML bytes
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config // the config being built up below
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	var old struct { // keys that were renamed, refused so they never silently fall back to a default
		Reputation map[string]any `yaml:"reputation"`
		Consensus  map[string]any `yaml:"consensus"`
		Simulation map[string]any `yaml:"simulation"`
		Nodes      []struct {
			ID  int32          `yaml:"id"`
			LLM map[string]any `yaml:"llm"`
		} `yaml:"nodes"`
	}
	if err := yaml.Unmarshal(data, &old); err == nil {
		if _, ok := old.Reputation["window"]; ok {
			return nil, fmt.Errorf("config: reputation.window was renamed memory.window")
		}
		if _, ok := old.Reputation["penalty_value"]; ok {
			return nil, fmt.Errorf("config: reputation.penalty_value was split into protocol_penalty_value (PR) and solution_penalty_value (SQ)")
		}
		for _, k := range []string{"verify_timeout_sec", "retry_timeout_sec"} {
			if _, ok := old.Consensus[k]; ok {
				return nil, fmt.Errorf("config: consensus.%s was replaced by consensus.timeouts.<type>.{node_sec, client_sec}", k)
			}
		}
		if v, ok := old.Consensus["checkpoint_report"].(string); ok && (v == "slot" || v == "full") {
			return nil, fmt.Errorf("config: consensus.checkpoint_report %q was renamed %q", v, map[string]string{"slot": ReportOptimistic, "full": ReportPessimistic}[v])
		}
		for _, k := range []string{"geo_delay", "link_latency_ms"} {
			if _, ok := old.Simulation[k]; ok {
				return nil, fmt.Errorf("config: simulation.%s was removed (no simulated link delay any more)", k)
			}
		}
		for _, nd := range old.Nodes {
			for _, k := range []string{"delay_ms", "mock_delay_ms"} {
				if _, ok := nd.LLM[k]; ok {
					return nil, fmt.Errorf("config: node %d llm.%s was removed (no simulated LLM delay any more)", nd.ID, k)
				}
			}
		}
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// applyDefaults fills in zero-valued fields with the project's documented defaults.
func (c *Config) applyDefaults() {
	if c.Consensus.ByzantineSilentSec == 0 {
		c.Consensus.ByzantineSilentSec = 120
	}
	if c.Consensus.VoteGraceMs == 0 {
		c.Consensus.VoteGraceMs = 250
	}
	if c.Consensus.CandidateGraceMs == 0 {
		c.Consensus.CandidateGraceMs = 250
	}
	if c.Consensus.RankingGraceMs == 0 {
		c.Consensus.RankingGraceMs = 250
	}
	if c.Consensus.CheckpointInterval == 0 {
		c.Consensus.CheckpointInterval = 10
	}
	if c.Consensus.CheckpointGraceMs == 0 {
		c.Consensus.CheckpointGraceMs = 250
	}
	if c.Consensus.EpochWaitMs == 0 {
		c.Consensus.EpochWaitMs = 2000
	}
	if c.Consensus.ProofGraceMs == 0 {
		c.Consensus.ProofGraceMs = 250
	}
	if c.PKI.Dir == "" {
		c.PKI.Dir = "keys"
	}
	if c.PKI.TotalClients == 0 {
		c.PKI.TotalClients = 1
	}

	if c.Reputation.Gamma == 0 {
		c.Reputation.Gamma = 0.9
	}
	if c.Reputation.Delta == 0 {
		c.Reputation.Delta = 0.9
	}
	if c.Reputation.Lambda == 0 {
		c.Reputation.Lambda = 0.9
	}
	if c.Reputation.Mu == 0 {
		c.Reputation.Mu = 0.9
	}
	if c.Memory.Window == 0 {
		c.Memory.Window = DefaultMemoryWindow
	}
	if c.Reputation.PRFloor == 0 {
		c.Reputation.PRFloor = 0.1
	}
	if c.Reputation.PRCeiling == 0 {
		c.Reputation.PRCeiling = 3.0
	}
	if c.Reputation.SQFloor == 0 {
		c.Reputation.SQFloor = 0.1
	}
	if c.Reputation.SQCeiling == 0 {
		c.Reputation.SQCeiling = 3.0
	}
	if c.Reputation.ParticipationValue == 0 {
		c.Reputation.ParticipationValue = 0.01
	}
	if c.Reputation.SolutionValue == 0 {
		c.Reputation.SolutionValue = 0.02
	}
	if c.Reputation.ProtocolPenaltyValue == 0 {
		c.Reputation.ProtocolPenaltyValue = 0.1
	}
	if c.Reputation.SolutionPenaltyValue == 0 {
		c.Reputation.SolutionPenaltyValue = 0.1
	}
}

// validate checks internal consistency and safety bounds after defaults are applied.
func (c *Config) validate() error {
	if len(c.Nodes) != c.Consensus.TotalNodes {
		return fmt.Errorf("config: expected %d node entries, got %d",
			c.Consensus.TotalNodes, len(c.Nodes))
	}
	if c.PKI.TotalClients < 1 {
		return fmt.Errorf("config: pki.total_clients must be ≥ 1, got %d", c.PKI.TotalClients)
	}
	expected := 2*c.Consensus.MaxFaults + 1 // the paper's quorum formula, 2f+1
	if c.Consensus.Quorum != expected {
		return fmt.Errorf("config: quorum should be 2f+1=%d, got %d", expected, c.Consensus.Quorum)
	}
	if c.Consensus.EpochLag < 0 || 2*c.Consensus.EpochLag >= c.Memory.Epochs() {
		return fmt.Errorf("config: consensus.epoch_lag must be ≥ 0 with 2·epoch_lag < memory.window (%d), got %d", c.Memory.Epochs(), c.Consensus.EpochLag)
	}
	if f := c.Consensus.ReportFormat(); f != ReportOptimistic && f != ReportAttempt && f != ReportPessimistic {
		return fmt.Errorf("config: consensus.checkpoint_report must be %q, %q or %q, got %q", ReportOptimistic, ReportAttempt, ReportPessimistic, f)
	}
	if c.Consensus.ProofGraceMs < 0 {
		return fmt.Errorf("config: consensus.proof_grace_ms must be ≥ 0, got %d", c.Consensus.ProofGraceMs)
	}
	if c.Consensus.MaxSelfRetries < -1 {
		return fmt.Errorf("config: consensus.max_self_retries must be ≥ -1 (-1: off, 0: default), got %d", c.Consensus.MaxSelfRetries)
	}
	for name, t := range c.Consensus.Timeouts {
		mode := ConsensusMode(name)
		if _, ok := DefaultTimeouts[mode]; !ok {
			return fmt.Errorf("config: consensus.timeouts: unknown request type %q (want verification|selection|ranking)", name)
		}
		// The graces a round of this type waits out (t_g follows the REPLY, so it isn't one).
		grace := c.Consensus.CandidateGraceMs
		if mode == ModeRanking {
			grace += c.Consensus.RankingGraceMs
		}
		if mode == ModeVerification {
			grace = 0
		}
		switch {
		case t.NodeSec < 1:
			return fmt.Errorf("config: consensus.timeouts.%s.node_sec must be ≥ 1, got %d", name, t.NodeSec)
		case time.Duration(t.NodeSec)*time.Second <= time.Duration(grace)*time.Millisecond:
			return fmt.Errorf("config: consensus.timeouts.%s.node_sec (%d s) must exceed the graces its round waits out (%d ms)", name, t.NodeSec, grace)
		case t.ClientSec < t.NodeSec:
			return fmt.Errorf("config: consensus.timeouts.%s.client_sec (%d) must be ≥ node_sec (%d): a shorter client timer broadcasts while an honest round is still running", name, t.ClientSec, t.NodeSec)
		}
	}
	// The paper allows γ, δ, λ, μ ∈ (0,1]. A discount factor of 1 (uniform
	// weighting over the window) makes the closed-form normalizer 0/0; the
	// scorer uses its limit 1/T.
	if c.Memory.Window < 1 {
		return fmt.Errorf("config: memory.window must be ≥ 1, got %d", c.Memory.Window)
	}
	if err := c.Reputation.Validate(); err != nil {
		return err
	}
	return nil
}

// Validate checks the reputation settings alone: discounts in (0,1],
// 0 < floor < ceiling for PR and SQ, and every value ≥ 0 (also used by
// cmd/repsim on overridden values).
func (r ReputationConfig) Validate() error {
	if r.Gamma <= 0 || r.Gamma > 1 {
		return fmt.Errorf("config: reputation.gamma must be in (0,1], got %v", r.Gamma)
	}
	if r.Delta <= 0 || r.Delta > 1 {
		return fmt.Errorf("config: reputation.delta must be in (0,1], got %v", r.Delta)
	}
	if r.Lambda <= 0 || r.Lambda > 1 {
		return fmt.Errorf("config: reputation.lambda must be in (0,1], got %v", r.Lambda)
	}
	if r.Mu <= 0 || r.Mu > 1 {
		return fmt.Errorf("config: reputation.mu must be in (0,1], got %v", r.Mu)
	}
	// A floor of 0 would let a marginalized node's ranking weight reach 0,
	// silencing it entirely; floor ≥ ceiling leaves no room to move.
	if r.PRFloor <= 0 || r.PRFloor >= r.PRCeiling {
		return fmt.Errorf("config: reputation needs 0 < pr_floor < pr_ceiling, got pr_floor=%v pr_ceiling=%v",
			r.PRFloor, r.PRCeiling)
	}
	if r.SQFloor <= 0 || r.SQFloor >= r.SQCeiling {
		return fmt.Errorf("config: reputation needs 0 < sq_floor < sq_ceiling, got sq_floor=%v sq_ceiling=%v",
			r.SQFloor, r.SQCeiling)
	}
	if r.ParticipationValue < 0 || r.SolutionValue < 0 || r.ProtocolPenaltyValue < 0 || r.SolutionPenaltyValue < 0 {
		return fmt.Errorf("config: reputation participation_value, solution_value, protocol_penalty_value and solution_penalty_value must be ≥ 0, got %v, %v, %v, %v",
			r.ParticipationValue, r.SolutionValue, r.ProtocolPenaltyValue, r.SolutionPenaltyValue)
	}
	return nil
}

// NodeIDs returns every configured node id, in config order.
func (c *Config) NodeIDs() []int32 {
	ids := make([]int32, len(c.Nodes))
	for i, n := range c.Nodes {
		ids[i] = n.ID
	}
	return ids
}

// NodeByID returns the config for a specific node id.
func (c *Config) NodeByID(id int32) (*NodeConfig, error) {
	for i := range c.Nodes {
		if c.Nodes[i].ID == id {
			return &c.Nodes[i], nil
		}
	}
	return nil, fmt.Errorf("node %d not found in config", id)
}
