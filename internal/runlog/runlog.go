// Package runlog defines the on-disk schema for one consensus round and the
// reader/writer for it.
//
// It exists because cmd/bench and cmd/analyze previously each declared their own
// copy of this struct, with a comment asking whoever edited one to keep the json
// tags in lockstep by hand. That failed silently and changed a reported number:
// cmd/analyze omitted the per-node `byzantine` flag, so faulty nodes were
// averaged into the honest single-model baseline.
//
// One definition, imported by both, makes that class of bug impossible: a field
// the writer emits is a field the reader has.
package runlog

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Round is one consensus round, written as a single JSON line to the
// -out file. cmd/analyze reads these back and slices them per research figure
// (scalability, overhead, correctness, faults). Everything a figure needs is
// here, so the sweep runs once and is re-analyzed forever.
type Round struct {
	Suite      string            `json:"suite"`
	SampleID   string            `json:"sample_id"`
	N          int               `json:"n"`
	F          int               `json:"f"`
	Mode       string            `json:"mode"`
	ProposerID int               `json:"proposer_id"`
	Byzantine  map[string]string `json:"byzantine,omitempty"`

	// ByzDecisions is what each rate-driven Byzantine node (cmd/bench
	// -byzantine-config) did this round: node id → the attack its draw gave
	// it ("wrong_answer" | "wrong_selection" | "wrong_aggregation" |
	// "wrong_candidate"), or "honest". A node is listed only if the round was
	// eligible for it — it was the proposer, or a selection/ranking peer — so
	// per node, listed rounds are the denominator of its misbehavior rate.
	// ByzColluded lists the nodes that sent ACCEPTED for an accomplice
	// proposer's answer or pick their own judgment refused.
	ByzDecisions map[string]string `json:"byz_decisions,omitempty"`
	ByzColluded  []int32           `json:"byz_colluded,omitempty"`
	// ByzLies is node id → the wrong answer it proposed, whether or not it
	// committed: wrong_answer and equivocation its LLM's answer to the
	// wrong-answer prompt (llm.WrongAnswerPrompt), wrong_selection the candidate it announced when that is
	// not the winner's text.
	ByzLies map[string]string `json:"byz_lies,omitempty"`

	// TaskID and Category are set only by test-set runs (cmd/bench -testset,
	// built by cmd/testgen): the task's id and its application category.
	// ClientID and Timestamp are the request's (c, τc), on every run.
	TaskID   int    `json:"task_id,omitempty"`
	ClientID string `json:"client_id,omitempty"`
	// Timestamp is the request's τc; with ClientID it names the request
	// (paper §3.1: (c, τc) identifies a request — there is no request id).
	Timestamp int64  `json:"timestamp,omitempty"`
	Category  string `json:"category,omitempty"`

	// LegacyLeaderID is the pre-rename name of ProposerID ("leader_id"). Read
	// folds it into ProposerID so older JSONL files stay analyzable; nothing
	// writes it.
	LegacyLeaderID *int `json:"leader_id,omitempty"`

	// Failure handling (paper §6, cmd/bench's clients, internal/client).
	// DesignatedID is the proposer the client's direct attempt went to — the
	// head of its preference list when it sent the request; ProposerID is the
	// proposer whose reply the client took (on a request with no verified
	// reply, the designated one). FailedOver marks a request whose direct
	// attempt yielded no verified reply, so the client broadcast it and the
	// nodes relayed it down its list; DirectError is why, DirectMs how long
	// the direct attempt took. Attempts are the rounds this request ran at
	// proposers other than ProposerID — a failed direct round, a relay target
	// that failed — read from those proposers' telemetry. SentAtMs is when the
	// client sent it, from the start of the run (its pacing, -client-rate /
	// -client-gap). Read fills DesignatedID with ProposerID on JSONL written
	// before these fields (no failover then: every request went to its
	// designated proposer only). ReplierID is the node that built and signed
	// the reply the client took from the COMMIT it holds — a relay answering
	// the broadcast, or a node answering a retransmission — absent when the
	// proposer's own REPLY was taken.
	DesignatedID *int      `json:"designated_id,omitempty"`
	ReplierID    *int      `json:"replier_id,omitempty"`
	FailedOver   bool      `json:"failed_over,omitempty"`
	DirectError  string    `json:"direct_error,omitempty"`
	Stopped      bool      `json:"stopped,omitempty"` // still in flight at the run's time limit (-stop-after): cancelled, not committed, TotalMs cut there
	DirectMs     int64     `json:"direct_ms,omitempty"`
	DirectUs     int64     `json:"direct_us,omitempty"` // DirectMs in µs
	SentAtMs     int64     `json:"sent_at_ms,omitempty"`
	Attempts     []Attempt `json:"attempts,omitempty"`
	// AttemptLog is every attempt the request ran, at every proposer —
	// earlier attempts at the answering proposer, rounds at other proposers
	// (with their own earlier attempts) and the answering round — in start
	// order, each with its timing. Absent on JSONL written before it.
	AttemptLog []AttemptTiming `json:"attempt_log,omitempty"`
	// The outside-phase time (OtherMs) split by the attempt log, on the
	// client's timeline: FailedAttemptsMs while some other attempt ran (the
	// overlap of every attempt but the answered one, outside it);
	// BetweenAttemptsMs before the answered attempt started with no attempt
	// running (the client's timer, relays' t_retry waits, forwarding);
	// OutsideRestMs the remainder (client↔node transport, REPLY and proof
	// checks). OtherMs = FailedAttemptsMs + BetweenAttemptsMs + OutsideRestMs
	// up to rounding; absent before the attempt log.
	FailedAttemptsMs  int64 `json:"failed_attempts_ms,omitempty"`
	BetweenAttemptsMs int64 `json:"between_attempts_ms,omitempty"`
	OutsideRestMs     int64 `json:"outside_rest_ms,omitempty"`
	FailedAttemptsUs  int64 `json:"failed_attempts_us,omitempty"`
	BetweenAttemptsUs int64 `json:"between_attempts_us,omitempty"`
	OutsideRestUs     int64 `json:"outside_rest_us,omitempty"`

	Success bool `json:"success"`
	// ClientRefused marks a request one of whose replies claimed success but
	// failed the client's proof check (node.CheckReplyProof) — e.g. a
	// RankingProtocol aggregation lie. Without failover Success is false on
	// such a round; with it, the refused reply was the direct attempt's and
	// the client then failed over, so Success says whether that recovered.
	ClientRefused bool    `json:"client_refused,omitempty"`
	Answer        string  `json:"answer"`
	Metric        string  `json:"metric"`     // headline metric name (em|f1|acc|pass|…)
	Score         float64 `json:"score"`      // its value for the consensus answer
	GoldKnown     bool    `json:"gold_known"` // false for reference-free (judged) suites
	GoldOK        bool    `json:"gold_correct"`

	TotalMs      int64 `json:"total_ms"`                 // end-to-end wall time for the sample
	TotalUs      int64 `json:"total_us,omitempty"`       // TotalMs in µs
	ProtocolMs   int64 `json:"protocol_ms"`              // ACCEPT→quorum accept round only
	Rejects      int   `json:"rejects,omitempty"`        // valid signed REJECTs the proposer's accept round collected
	PrevAttempts int   `json:"prev_attempts,omitempty"`  // failed attempts of the same instance at the answering proposer before the committed one
	PrevRejects  int   `json:"prev_rejects,omitempty"`   // the REJECTs those attempts collected
	ProposeGenMs int64 `json:"propose_gen_ms,omitempty"` // proposer's own answer, before the accept round (verification; overlaps phase1 on selection/ranking)
	Phase1Ms     int64 `json:"phase1_ms,omitempty"`      // candidate collection (selection, ranking)
	Phase2Ms     int64 `json:"phase2_ms,omitempty"`      // ranking collection (ranking)

	// Slowest single-node inference on each phase's critical path. Generation and
	// judging are separate calls in separate phases, so they are reported
	// separately — folding them together would hide that turning on an LLM judge
	// doubles a RankingProtocol round's inference bill.
	MaxInferMs int64 `json:"max_infer_ms"`
	MaxJudgeMs int64 `json:"max_judge_ms,omitempty"`

	// Nodes whose candidate never made the set this round voted on, and (on
	// RankingProtocol) whose ranking never made the ranking set. A proposer
	// can drop a slow node's candidate and no honest validator objects, so
	// this is the only place that loss is visible. See node.RoundTelemetry.
	ExcludedCandidates []int32 `json:"excluded_candidates,omitempty"`
	ExcludedRankers    []int32 `json:"excluded_rankers,omitempty"`
	// RankingProtocol's L as aggregated: each ranker's order of C (candidate node ids, best first) and its P_agg
	// weight, in node_id order.
	Rankings []Ranking `json:"rankings,omitempty"`

	// Time split of TotalMs along the answering round's critical path (from
	// Phases): LLM generation + LLM judging + protocol, where protocol =
	// NetMs (simulated link latency; no longer set — the simulated link delay
	// was removed, kept to read older JSONL) + WaitMs (grace/timeout waits) +
	// ComputeMs (the rest of the phases, network time included) + OtherMs
	// (outside every phase: client↔node transport, failover waits, REPLY and
	// proof checks). On older JSONL the two LLM figures include the simulated
	// (mock) delay. Absent (no Phases) on JSONL written before it.
	LLMGenMs       int64 `json:"llm_gen_ms,omitempty"`
	LLMJudgeMs     int64 `json:"llm_judge_ms,omitempty"`
	ProtocolPartMs int64 `json:"protocol_part_ms,omitempty"` // TotalMs − LLMGenMs − LLMJudgeMs
	NetMs          int64 `json:"net_ms,omitempty"`
	WaitMs         int64 `json:"wait_ms,omitempty"`
	ComputeMs      int64 `json:"compute_ms,omitempty"`
	OtherMs        int64 `json:"other_ms,omitempty"`
	// The same split in µs (the ms figures truncate a sub-ms protocol share to 0):
	// TotalUs = LLMGenUs + LLMJudgeUs + ProtocolPartUs, ProtocolPartUs = WaitUs + ComputeUs + OtherUs.
	LLMGenUs       int64   `json:"llm_gen_us,omitempty"`
	LLMJudgeUs     int64   `json:"llm_judge_us,omitempty"`
	ProtocolPartUs int64   `json:"protocol_part_us,omitempty"`
	WaitUs         int64   `json:"wait_us,omitempty"`
	ComputeUs      int64   `json:"compute_us,omitempty"`
	OtherUs        int64   `json:"other_us,omitempty"`
	Phases         []Phase `json:"phases,omitempty"`
	// The answering verification proposer's own answer generation: OwnGenMs its LLM call's full time, however
	// many attempts it spanned; OwnGenCarriedMs the part of it run before the answering attempt began (a call an
	// earlier attempt started and the answering attempt took over), which lies outside the answering round's
	// phases — in FailedAttemptsMs / BetweenAttemptsMs — while the rest is the propose phase's LLMGenMs.
	OwnGenMs        int64 `json:"own_gen_ms,omitempty"`
	OwnGenUs        int64 `json:"own_gen_us,omitempty"`
	OwnGenCarriedMs int64 `json:"own_gen_carried_ms,omitempty"`
	OwnGenCarriedUs int64 `json:"own_gen_carried_us,omitempty"`

	// Messages of the request: what every node sent for it (proto.Size of
	// each request and reply, sender side, re-sends included; gRPC framing
	// excluded), summed over every attempt at every proposer.
	SeqNum           int64            `json:"seq_num,omitempty"`             // n of the answering instance
	ProtoMsgs        int64            `json:"proto_msgs,omitempty"`          // §4 messages: PREPARE … COMMIT and their replies
	ProtoBytes       int64            `json:"proto_bytes,omitempty"`         // their bytes
	ProtoBytesByKind map[string]int64 `json:"proto_bytes_by_kind,omitempty"` // by kind
	RelayBytes       int64            `json:"relay_bytes,omitempty"`         // relays' forwarded REQUESTs and REPLYs (§6)
	FetchBytes       int64            `json:"fetch_bytes,omitempty"`         // instance / COMMIT fetches
	ClientBytes      int64            `json:"client_bytes,omitempty"`        // the client's REQUEST(s) and REPLY(s)

	Nodes []Node `json:"nodes"`
}

// Epoch is one checkpoint epoch (paper §5), merged over every node's view of
// it (node.EpochTelemetry): one record per stable epoch in <out>.epochs.jsonl.
// Times are ms from the first report built for its interval (the interval
// complete at some node, ≤ one checkpoint tick late); compute is ms of CPU
// work; sizes are encoded bytes.
// EpochTotals is one node's totals in one certified epoch: participation P,
// PR penalties X_P, and per family S_a, X_{S,a} (node.EpochTotals).
type EpochTotals struct {
	Node int32          `json:"node"`
	P    float64        `json:"p"`
	XP   float64        `json:"xp"`
	SQ   []FamilyTotals `json:"sq"`
}

// FamilyTotals is one family's S_a, X_{S,a}.
type FamilyTotals struct {
	Family string  `json:"family"`
	S      float64 `json:"s"`
	X      float64 `json:"x"`
}

type Epoch struct {
	Suite    string `json:"suite"`
	N        int    `json:"n"`
	Epoch    uint64 `json:"epoch"`
	View     uint64 `json:"view"`
	Leader   int32  `json:"leader"`
	Proposer int32  `json:"proposer_id"`
	CP       int64  `json:"cp"`       // the interval's last n
	Interval int64  `json:"interval"` // checkpoint_interval: sequences it certifies
	Nodes    int    `json:"nodes"`    // nodes that saw it stable
	Adopted  int    `json:"adopted"`  // of them, by catch-up

	ReportMs       int64 `json:"report_ms"`        // first report built → the leader holds 2f+1
	LeaderWaitMs   int64 `json:"leader_wait_ms"`   // → E-PRE-PREPARE sent (t_gc + the leader's GS_e)
	PrepareMs      int64 `json:"prepare_ms"`       // → median prepared certificate
	AgreementMs    int64 `json:"agreement_ms"`     // E-PRE-PREPARE → median stable
	TotalMs        int64 `json:"total_ms"`         // first report built → median stable
	StableSpreadMs int64 `json:"stable_spread_ms"` // last − first node stable

	BuildReportMsMean float64 `json:"build_report_ms_mean"`
	NextEpochMsMean   float64 `json:"next_epoch_ms_mean"` // GS_e on the epoch's path: verify the reports and evaluate every instance, or apply the precomputed totals
	NextEpochMsMax    float64 `json:"next_epoch_ms_max"`
	PrecomputeMsMean  float64 `json:"precompute_ms_mean"` // background evaluation of the held reports, per node that ran one
	AbsorbMsMean      float64 `json:"absorb_ms_mean"`

	ReportBytesMean int64            `json:"report_bytes_mean"`
	ReportBytesMax  int64            `json:"report_bytes_max"`
	RecordBytes     int64            `json:"record_bytes"`      // ER_e
	PrePrepareBytes int64            `json:"pre_prepare_bytes"` // E-PRE-PREPARE with ER_e
	CertBytes       int64            `json:"cert_bytes"`        // EC_e
	Msgs            int64            `json:"msgs"`              // §5 messages sent by every node for the epoch
	Bytes           int64            `json:"bytes"`             // their bytes
	BytesByKind     map[string]int64 `json:"bytes_by_kind"`     // CHECKPOINT, E-PRE-PREPARE, E-PREPARE, E-COMMIT, VIEW-CHANGE, NEW-VIEW, EPOCH-FETCH, CQ-FETCH

	// The leader's D(CQ) against the reports each replica held at its first
	// check of the E-PRE-PREPARE (the leader not counted).
	CQReports      int `json:"cq_reports"`       // reports in the CQ
	CQDigestChecks int `json:"cq_digest_checks"` // replicas that checked it
	CQDigestMatch  int `json:"cq_digest_match"`  // held reports with that D(CQ): precomputed totals applied, no report re-verified
	CQPrecomputed  int `json:"cq_precomputed"`   // of those, their evaluation had started before the E-PRE-PREPARE
	CQFetched      int `json:"cq_fetched"`       // reports fetched by every node to fill the record's CQ in

	// Slot and attempt reports (consensus.checkpoint_report: optimistic, attempt).
	Disputes            int   `json:"disputes"`              // instances of the interval its rows dispute
	ProofItems          int   `json:"proof_items"`           // disputed evidence items the leader lacked and asked for (PROOF-REQ)
	ProofWaitMs         int64 `json:"proof_wait_ms"`         // the leader's gathering of the disputed evidence
	UnbackedRows        int   `json:"unbacked_rows"`         // (reporter, attempt) rows left out, summed over nodes
	InlineEvidenceBytes int64 `json:"inline_evidence_bytes"` // the disputed evidence the E-PRE-PREPARE carried inline

	// Attempt reports (consensus.checkpoint_report: attempt).
	Backfilled int `json:"backfilled,omitempty"` // attempt sets nodes pulled as reports arrived, summed over nodes
	Swept      int `json:"swept,omitempty"`      // attempt sets still missing once stable and pulled then, summed over nodes

	// The epoch's totals (TOT_e), one entry per node by id, in units: what
	// cmd/repsim replays under other reputation values.
	Totals []EpochTotals `json:"totals,omitempty"`
}

// Phase is one phase of the answering round on its critical path
// (node.PhaseTiming), split: WallMs = LLMGenMs + LLMJudgeMs + NetMs +
// WaitMs + ComputeMs. The LLM and network figures are those of Critical,
// the node whose work the phase ended on.
type Phase struct {
	Name       string `json:"name"`     // propose | prepare | select | accept | rank | aggregate
	EndedBy    string `json:"ended_by"` // all | grace | own | quorum | timeout | local
	Critical   int32  `json:"critical"` // -1: none
	WallMs     int64  `json:"wall_ms"`
	LLMGenMs   int64  `json:"llm_gen_ms,omitempty"`
	LLMJudgeMs int64  `json:"llm_judge_ms,omitempty"`
	NetMs      int64  `json:"net_ms,omitempty"` // simulated round trip proposer ↔ Critical (older JSONL only)
	WaitMs     int64  `json:"wait_ms,omitempty"`
	ComputeMs  int64  `json:"compute_ms,omitempty"`
	// The same in µs.
	WallUs     int64 `json:"wall_us,omitempty"`
	LLMGenUs   int64 `json:"llm_gen_us,omitempty"`
	LLMJudgeUs int64 `json:"llm_judge_us,omitempty"`
	WaitUs     int64 `json:"wait_us,omitempty"`
	ComputeUs  int64 `json:"compute_us,omitempty"`
	// The part of Critical's LLM call that ran before the phase began (a taken-over own answer); LLMGenMs is the
	// rest, the part inside the phase.
	CarriedMs int64           `json:"carried_ms,omitempty"`
	CarriedUs int64           `json:"carried_us,omitempty"`
	Responses []PhaseResponse `json:"responses,omitempty"`
	// The proposer's own answer or ranking in a collection phase: in the set, and when it finished since the
	// phase started (0: already finished then).
	OwnIn        bool  `json:"own_in,omitempty"`
	OwnArrivedMs int64 `json:"own_arrived_ms,omitempty"`
	OwnArrivedUs int64 `json:"own_arrived_us,omitempty"`
}

// Ranking is one ranking of a round's L.
type Ranking struct {
	NodeID int32   `json:"node_id"`
	Order  []int32 `json:"order"`
	Weight float64 `json:"weight"`
}

// PhaseResponse is one peer's response in a phase, as the proposer saw it.
type PhaseResponse struct {
	NodeID    int32 `json:"node_id"`
	ArrivedMs int64 `json:"arrived_ms"`           // since the phase started
	ArrivedUs int64 `json:"arrived_us,omitempty"` // the same in µs
	Valid     bool  `json:"valid"`
}

// Attempt is one round a request ran at a proposer other than the one whose
// reply the client took (see Round.Attempts), as that proposer recorded it.
type Attempt struct {
	ProposerID int32  `json:"proposer_id"`
	Success    bool   `json:"success"`          // whether that round reached its quorum
	Answer     string `json:"answer,omitempty"` // the answer it proposed
}

// AttemptTiming is one attempt (p, n, a) a request ran, as its proposer
// timed it. StartMs places it on the client's timeline: from when the client
// sent the request to when the proposer started the attempt (the proposer's
// clock against the client's — in-process the same clock; distributed,
// their offset is in it). WallMs is the sum of its phases, which run back to
// back. Phases carry each phase's wall time, what ended it and whose work
// it waited on, without the LLM split of Round.Phases (per-node LLM times
// are kept per proposer, not per attempt).
type AttemptTiming struct {
	ProposerID    int32   `json:"proposer_id"`
	Attempt       int32   `json:"attempt"`                   // a of (p, n): 1, 2, …
	Answered      bool    `json:"answered,omitempty"`        // the round whose reply the record describes
	Success       bool    `json:"success"`                   // whether it reached its quorum
	StartMs       int64   `json:"start_ms"`                  // since the client sent the request
	StartedUnixUs int64   `json:"started_unix_us,omitempty"` // the proposer's clock
	WallMs        int64   `json:"wall_ms"`
	WallUs        int64   `json:"wall_us,omitempty"`
	Rejects       int     `json:"rejects,omitempty"` // valid REJECTs its accept round collected
	Error         string  `json:"error,omitempty"`   // why it failed
	Answer        string  `json:"answer,omitempty"`  // the answer it proposed, on a failed attempt
	Phases        []Phase `json:"phases,omitempty"`
}

// Node is one node's contribution. OwnCorrect lets the analyzer score
// each model in isolation from the same run — the "without consensus" baseline
// falls out of an ordinary multi-node round, no separate solo pass needed.
type Node struct {
	NodeID      int32   `json:"node_id"`
	Answer      string  `json:"answer,omitempty"`
	Accept      bool    `json:"accept"`
	Byzantine   bool    `json:"byzantine"`
	InferenceMs int64   `json:"inference_ms"`
	OwnKnown    bool    `json:"own_known"` // whether this node's own answer was gradable
	OwnCorrect  bool    `json:"own_correct"`
	Weight      float64 `json:"weight,omitempty"`   // proposer-local voting weight this round
	JudgeMs     int64   `json:"judge_ms,omitempty"` // this node's LLM-judge call, if any
}

// Writer appends rounds to a JSONL file.
type Writer struct {
	f  *os.File
	bw *bufio.Writer
}

// NewWriter creates path and buffers rounds into it.
func NewWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, bw: bufio.NewWriter(f)}, nil
}

func (w *Writer) Write(r Round) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		return err
	}
	return w.bw.WriteByte('\n')
}

// WriteEpoch appends one epoch record (an <out>.epochs.jsonl writer).
func (w *Writer) WriteEpoch(e Epoch) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		return err
	}
	return w.bw.WriteByte('\n')
}

func (w *Writer) Close() error {
	if err := w.bw.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Read parses a JSONL run log. Blank lines are skipped; a malformed line is an
// error naming the file and line, since a partially-read sweep would quietly
// change every figure computed from it.
func Read(path string) ([]Round, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []Round
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<24)
	for line := 0; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var r Round
		if err := json.Unmarshal([]byte(text), &r); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line+1, err)
		}
		r.Mode = normalizeMode(r.Mode)
		if r.LegacyLeaderID != nil {
			r.ProposerID = *r.LegacyLeaderID
			r.LegacyLeaderID = nil
		}
		if r.DesignatedID == nil {
			d := r.ProposerID
			r.DesignatedID = &d
		}
		out = append(out, r)
	}
	return out, sc.Err()
}

// normalizeMode maps the pre-rename mode strings ("fast"/"slow"/"leaderboard")
// to the current canonical ones ("verification"/"selection"/"ranking"), so
// JSONL files written before the rename stay analyzable without migration.
// Applied at read time so every consumer (cmd/analyze and anything else that
// calls Read) sees only current names.
func normalizeMode(m string) string {
	switch m {
	case "fast":
		return "verification"
	case "slow":
		return "selection"
	case "leaderboard":
		return "ranking"
	default:
		return m
	}
}

// AttackOutcome is how a proposer attack by node id (its ByzDecisions entry:
// wrong_answer, wrong_selection) ended: "rejected" (attempt 1 refused with
// REJECTs, a later attempt at it committed), "retried" (attempt 1 failed with
// no REJECT), "failed over" (another proposer committed it), "failed", or
// committed at attempt 1: a wrong answer "accepted, wrong" / "accepted,
// correct" (judged against the gold; "accepted" with no gold), a wrong
// selection "accepted" (a candidate other than the winner, ByzLies) or
// "no-op" (every candidate the winner's text: nothing else to pick). A
// selection is never judged against the gold: the lie is the pick itself.
func (r Round) AttackOutcome(id string) string {
	selection := r.ByzDecisions[id] == "wrong_selection"
	switch {
	case !r.Success:
		return "failed"
	case strconv.Itoa(r.ProposerID) != id:
		return "failed over"
	case r.PrevAttempts > 0 && r.PrevRejects > 0:
		return "rejected"
	case r.PrevAttempts > 0:
		return "retried"
	case selection && r.ByzLies[id] == "":
		return "no-op"
	case selection:
		return "accepted"
	case !r.GoldKnown:
		return "accepted"
	case r.GoldOK:
		return "accepted, correct"
	}
	return "accepted, wrong"
}
