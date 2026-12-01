package main

import (
	"context"
	"crypto/ed25519"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"murmuration/internal/client"
	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/validator"
)

var (
	nodeAddresses []string                    // node id (as slice index) → its gRPC address, from config
	nodePubKeys   map[int32]ed25519.PublicKey // node id → public key, from the PKI, for proof verification
	clusterQuorum int                         // populated from config at startup
	rankFn        validator.Validator         // the cluster's deterministic ranking function (config validator.type), to re-check a selection REPLY's winner
	cl            *client.Client              // this client: its identity, key, preference list, τc and failover (internal/client)
)

// main parses flags, loads the config, the PKI and this client's key and τc
// counter, connects to every node, and runs single-prompt or scenario mode.
func main() {
	var (
		nodeID     = flag.Int("node", -1, "node ID to try first (default: head of preference list)")                                                                               // which node to submit to first
		prompt     = flag.String("prompt", "", "question to send (single-prompt mode)")                                                                                            // single-prompt mode trigger
		scenarioF  = flag.String("scenarios", "", "path to scenarios CSV (scenario mode)")                                                                                         // scenario mode trigger
		configPath = flag.String("config", "cluster_config/config.yaml", "path to the cluster config")                                                                             // cluster config file
		timeout    = flag.Duration("timeout", 0, "t for every request type: the direct attempt's timer before the broadcast. 0: each type's consensus.timeouts.<type>.client_sec") // the client's timer t
		clientIdx  = flag.Int("id", 0, "this client's index i: signs as client-<i> with the PKI's client-<i>.key (0 ≤ i < pki.total_clients)")
		typeF      = flag.String("type", "", "request type (verification|selection|ranking) — required in single-prompt mode; scenario mode reads it per-row from the CSV's mode column instead")
	)
	flag.Parse()

	cfg, err := config.Load(*configPath) // the parsed, defaulted, validated cluster config
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	nodeAddresses = make([]string, len(cfg.Nodes)) // index == node id, so lookups below are O(1)
	for _, n := range cfg.Nodes {
		nodeAddresses[n.ID] = n.Address
	}
	clusterQuorum = cfg.Consensus.Quorum
	rankFn, err = validator.New(cfg.Validator)
	if err != nil {
		log.Fatalf("validator: %v", err)
	}

	// Single-prompt mode requires -type explicitly — there is no config
	// default to fall back to. Scenario mode instead takes its type per row
	// from the CSV's own mode column (see loadCSV/scenarioRow below).
	var singlePromptType config.ConsensusMode
	if *prompt != "" {
		if *typeF == "" {
			log.Fatalf("-type is required in single-prompt mode (verification|selection|ranking)")
		}
		singlePromptType, err = config.ParseMode(*typeF)
		if err != nil {
			log.Fatalf("%v", err)
		}
	}

	// ── Load the PKI and this client's private key (keys from cmd/pki) ───────
	if *clientIdx < 0 || *clientIdx >= cfg.PKI.TotalClients {
		log.Fatalf("-id %d out of range: pki.total_clients is %d", *clientIdx, cfg.PKI.TotalClients)
	}
	if *clientIdx >= len(cfg.Nodes) {
		log.Fatalf("-id %d out of range: one client per node, and the cluster has %d nodes", *clientIdx, len(cfg.Nodes))
	}
	reg, err := pki.Load(cfg.PKI.Dir, cfg.NodeIDs(), cfg.PKI.TotalClients) // every node's and client's public key
	if err != nil {
		log.Fatalf("load PKI: %v", err)
	}
	nodePubKeys = reg.Nodes
	clientPrivKey, err := pki.LoadClientKey(cfg.PKI.Dir, *clientIdx) // this client's signing key, from the PKI's clients/ directory
	if err != nil {
		log.Fatalf("load client key: %v", err)
	}

	// One connection per node, reused by every request (grpc.NewClient is
	// lazy: a node that is down is no startup error, only a failed attempt).
	conns := make(map[int32]pb.PBFTNodeClient, len(cfg.Nodes)) // node id → its connection
	for _, nc := range cfg.Nodes {
		conn, err := grpc.NewClient(nc.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("connect to node %d: %v", nc.ID, err)
		}
		defer conn.Close()
		conns[nc.ID] = pb.NewPBFTNodeClient(conn)
	}

	// The preference list is the same derivation every node uses for its copy
	// (node.InitialPreferenceOrder), so the client and the cluster agree on
	// the order. The sequence number (sent as the request's timestamp, the
	// paper's τc) must be persisted alongside the identity: the nodes refuse
	// a τc they already applied, so a client that keeps its identity but
	// restarts its counter at 0 has every request after its first refused as
	// a duplicate — for the life of the cluster. One file per client, so two
	// clients never share a counter.
	cl, err = client.New(client.Config{
		ID:           pki.ClientID(*clientIdx),
		Index:        *clientIdx,
		Key:          clientPrivKey,
		NodeIDs:      cfg.NodeIDs(),
		Conns:        conns,
		PubKeys:      reg.Nodes,
		Quorum:       cfg.Consensus.Quorum,
		Validator:    rankFn,
		Timeout:      clientTimer(cfg, *timeout), // t per request type, or -timeout for every type
		RetryTimeout: cfg.Consensus.RetryTimeout,
		Failover:     true,
		SeqPath:      pki.ClientSeqPath(cfg.PKI.Dir, *clientIdx),
		Logf:         log.Printf,
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	fmt.Printf("Client ID:  %s (PKI %s)\n\n", cl.ID(), cfg.PKI.Dir)

	switch {
	case *prompt != "":
		runSingle(*nodeID, *prompt, singlePromptType)
	case *scenarioF != "":
		runScenarios(*scenarioF, *timeout)
	default:
		fmt.Println("Usage:")
		fmt.Println("  Single prompt:  client -id 0 -type verification -prompt \"What is the capital of France?\"")
		fmt.Println("  Scenarios file: client -id 0 -scenarios scenarios.csv   (format: see loadCSV in cmd/client/main.go)")
		os.Exit(1)
	}
}

// clientTimer is the client's timer t per request type: override for every
// type when set (-timeout), else the config's per-type client timeout.
func clientTimer(cfg *config.Config, override time.Duration) func(config.ConsensusMode) time.Duration {
	if override > 0 {
		return client.Fixed(override)
	}
	return cfg.Consensus.ClientTimeout
}

// ── Single prompt mode ────────────────────────────────────────────────────────

// runSingle submits one prompt, prints the reply, and verifies its proof.
func runSingle(nodeID int, prompt string, reqType config.ConsensusMode) {
	req := cl.NewRequest(prompt, reqType)                                             // signed, under this client's next τc
	ctx, cancel := context.WithTimeout(context.Background(), cl.RequestWait(reqType)) // the relays keep trying; this command doesn't wait forever
	defer cancel()
	res, err := cl.SendTo(ctx, req, int32(nodeID)) // the verified reply (the client already rotated its list to its proposer), or why none came
	if err != nil {
		fmt.Printf("ERROR: %v\n", err)
		os.Exit(1)
	}
	if res.FailedOver {
		fmt.Printf("(failed over via broadcast → proposer %d, %dms after the request was sent)\n\n", res.Proposer, res.TotalMs)
	}
	printReply(int(res.Proposer), res.Resp)

	// SendTo only returns a reply whose proof verified; this re-runs the
	// check to narrate it.
	if err := verifyProof(res.Proposer, res.Resp, req); err != nil {
		fmt.Printf("\nPROOF REJECTED: %v\n", err)
		os.Exit(2)
	}
}

// printReply displays the response fields.
func printReply(nodeID int, resp *pb.ClientResponse) {
	fmt.Printf("Node %d replied:\n", nodeID)
	fmt.Printf("  success=%v\n", resp.Success)
	if resp.Answer != "" {
		fmt.Printf("  answer=%s\n", resp.Answer)
	}
	if resp.Error != "" {
		fmt.Printf("  error=%s\n", resp.Error)
	}
	if resp.Success {
		fmt.Printf("  seq_num=%d\n", resp.SeqNum)
		fmt.Printf("  request=(%s, τc=%d)\n", resp.ClientId, resp.Timestamp)
		fmt.Printf("  accepted=%d\n", len(resp.Accepted))
	}
}

// verifyProof independently verifies the consensus proof in the response and
// prints each check as it passes. See node.CheckReplyProof for what is checked
// and why; this wrapper only supplies the client's keys and the narration.
func verifyProof(proposerID int32, resp *pb.ClientResponse, req *pb.ClientRequest) error {
	fmt.Println("\n── Proof verification ───────────────────────────────────────")

	res, err := node.CheckReplyProof(resp, req, proposerID, nodePubKeys, clusterQuorum, rankFn) // the verified proof result, or an error explaining what failed
	if err != nil {
		return err
	}

	fmt.Printf("  [OK] proposer sig valid (node %d)\n", proposerID)
	for _, id := range res.AcceptedVoters {
		fmt.Printf("  [OK] ACCEPTED valid (node %d, sol_hash matches answer)\n", id)
	}
	fmt.Printf("\n  Verified: 1 proposer + %d validator ACCEPTED = %d / quorum %d (plain count)\n",
		len(res.AcceptedVoters), 1+len(res.AcceptedVoters), clusterQuorum)
	if res.Audited && len(resp.Rankings) > 0 {
		fmt.Printf("  [OK] re-aggregated %d rankings (weighted by P_agg, checked against the ES the rankings sign) over %d candidates → the delivered answer\n",
			len(resp.Rankings), len(resp.Candidates))
	} else if res.Audited {
		fmt.Printf("  [OK] re-ranked the %d candidates of C (validator %s) → the delivered answer is the winner\n",
			len(resp.Candidates), rankFn.Name())
	}

	fmt.Println("────────────────────────────────────────────────────────────")
	return nil
}

// ── Scenarios CSV mode ────────────────────────────────────────────────────────

// byzantineSpec is one "node N behaves as B" instruction parsed from a scenario row.
type byzantineSpec struct {
	nodeID   int    // which node to configure
	behavior string // the byzantine behavior name to set on it
}

// scenarioRow is one parsed row of the scenarios CSV.
type scenarioRow struct {
	name           string               // scenario name (rows sharing a name run as one group)
	description    string               // human-readable description, printed as a header
	byzantineNodes []byzantineSpec      // byzantine configuration to apply before this group runs
	prompt         string               // the prompt to submit
	targetNode     int                  // which node to submit to
	expectSuccess  bool                 // whether this row's round is expected to reach quorum
	mode           config.ConsensusMode // this row's own request type, from the CSV's mode column
}

// runScenarios loads a scenarios CSV, groups rows by scenario name, and runs
// each group against a freshly-reset cluster, reporting pass/fail per row.
func runScenarios(csvPath string, timeout time.Duration) {
	rows, err := loadCSV(csvPath) // every parsed scenario row, in file order
	if err != nil {
		log.Fatalf("load scenarios: %v", err)
	}

	var order []string                   // scenario names in first-seen order, for stable output ordering
	groups := map[string][]scenarioRow{} // scenario name → its rows
	for _, r := range rows {
		if _, seen := groups[r.name]; !seen {
			order = append(order, r.name)
		}
		groups[r.name] = append(groups[r.name], r)
	}

	resetAllNodes(timeout)

	passed, failed := 0, 0 // running totals across all scenarios, printed at the end

	for _, name := range order {
		group := groups[name] // every row belonging to this scenario
		fmt.Printf("\n=== %s ===\n", name)
		fmt.Printf("    %s\n", group[0].description)

		resetAllNodes(timeout)
		for _, spec := range group[0].byzantineNodes {
			if err := setByzantine(spec.nodeID, spec.behavior, timeout); err != nil {
				fmt.Printf("  WARNING: could not set node %d byzantine (%s): %v\n",
					spec.nodeID, spec.behavior, err)
			} else {
				fmt.Printf("  node %d → %s\n", spec.nodeID, spec.behavior)
			}
		}
		fmt.Println()

		for _, row := range group {
			req := cl.NewRequest(row.prompt, row.mode)                                         // signed, under this client's next τc
			ctx, cancel := context.WithTimeout(context.Background(), cl.RequestWait(row.mode)) // the relays keep trying; a row doesn't wait forever
			res, err := cl.SendTo(ctx, req, int32(row.targetNode))                             // the verified reply (list already rotated), or why none came
			cancel()
			resp := res.Resp                                        // nil unless a reply verified
			gotSuccess := err == nil && resp != nil && resp.Success // whether the round appeared to succeed, before proof-checking

			// On a successful claim, the proof must verify too — otherwise the
			// "success" is just the proposer's word, not a real consensus.
			// (SendTo only returns a verified reply; this narrates the check.)
			var proofErr error // set if verifyProof rejects a claimed success
			if gotSuccess {
				proofErr = verifyProof(res.Proposer, resp, req)
				if proofErr != nil {
					gotSuccess = false
				}
			}

			marker := "PASS" // this row's outcome label, flipped to FAIL below if expectations don't match
			if gotSuccess != row.expectSuccess {
				marker = "FAIL"
				failed++
			} else {
				passed++
			}

			answer := "" // the (possibly truncated) answer text to print, if any
			if resp != nil && resp.Answer != "" {
				answer = resp.Answer
				if len(answer) > 80 {
					answer = answer[:80] + "…"
				}
			}
			errStr := "" // the error text to print, from whichever source produced one
			if err != nil {
				errStr = err.Error()
			} else if proofErr != nil {
				errStr = "proof rejected: " + proofErr.Error()
			} else if resp != nil && resp.Error != "" {
				errStr = resp.Error
			}

			fmt.Printf("  [%s] node=%d  expect_success=%-5v  got_success=%-5v\n",
				marker, row.targetNode, row.expectSuccess, gotSuccess)
			fmt.Printf("        prompt:  %s\n", row.prompt)
			if answer != "" {
				fmt.Printf("        answer:  %s\n", answer)
			}
			if errStr != "" {
				fmt.Printf("        error:   %s\n", errStr)
			}
			if resp != nil && resp.Success && len(resp.Accepted) > 0 {
				fmt.Printf("        proof:   seq=%d accepted=%d\n", resp.SeqNum, len(resp.Accepted))
			}
			fmt.Println()
		}
	}

	resetAllNodes(timeout)

	fmt.Printf("Results: %d passed, %d failed\n", passed, failed)
	if failed > 0 {
		os.Exit(1)
	}
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// setByzantine sets nodeID's byzantine behavior via the admin RPC ("" clears it).
func setByzantine(nodeID int, behavior string, timeout time.Duration) error {
	conn, err := grpc.NewClient(nodeAddresses[nodeID],
		grpc.WithTransportCredentials(insecure.NewCredentials())) // connection to the target node
	if err != nil {
		return fmt.Errorf("connect to node %d: %w", nodeID, err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	client := pb.NewPBFTNodeClient(conn)
	_, err = client.SetByzantine(ctx, &pb.SetByzantineRequest{Behavior: behavior})
	return err
}

// resetAllNodes clears byzantine mode on every configured node.
func resetAllNodes(timeout time.Duration) {
	for i := range nodeAddresses {
		if err := setByzantine(i, "", timeout); err != nil {
			fmt.Printf("  WARNING: could not reset node %d to honest: %v\n", i, err)
		}
	}
}

// loadCSV reads and parses the scenarios CSV at path into scenarioRows. After
// a header row, one scenario per row: name, description, byzantine_node_id
// and byzantine_behavior (comma-separated, paired; empty: none), prompt,
// target node, expect success (true/false), and an optional mode (request
// type, default verification). Lines starting with # are skipped.
func loadCSV(path string) ([]scenarioRow, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.Comment = '#'
	if _, err := r.Read(); err != nil { // discard header row
		return nil, err
	}

	var rows []scenarioRow // every parsed row, built up below
	for {
		rec, err := r.Read() // one raw CSV record
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		byzantineNodes, err := parseByzantineSpecs(rec[2], rec[3]) // this row's byzantine node/behavior pairs
		if err != nil {
			return nil, fmt.Errorf("scenario %q: %v", rec[0], err)
		}
		targetNode, _ := strconv.Atoi(rec[5])
		expectSuccess := strings.EqualFold(rec[6], "true")

		// Column 7 (mode) selects this row's own request type; absent means
		// verification.
		mode := config.ModeVerification
		if len(rec) > 7 && rec[7] != "" {
			mode, err = config.ParseMode(rec[7])
			if err != nil {
				return nil, fmt.Errorf("scenario %q: %v", rec[0], err)
			}
		}

		rows = append(rows, scenarioRow{
			name:           rec[0],
			description:    rec[1],
			byzantineNodes: byzantineNodes,
			prompt:         rec[4],
			mode:           mode,
			targetNode:     targetNode,
			expectSuccess:  expectSuccess,
		})
	}
	return rows, nil
}

// parseByzantineSpecs parses the CSV's comma-separated node-id and behavior
// columns into paired byzantineSpecs; the two lists must be the same length.
func parseByzantineSpecs(nodeIDs, behaviors string) ([]byzantineSpec, error) {
	if nodeIDs == "" {
		return nil, nil
	}
	ids := strings.Split(nodeIDs, ",")   // raw node-id strings, one per configured byzantine node
	bvs := strings.Split(behaviors, ",") // raw behavior strings, paired positionally with ids
	if len(ids) != len(bvs) {
		return nil, fmt.Errorf("byzantine_node_id has %d values but byzantine_behavior has %d",
			len(ids), len(bvs))
	}
	specs := make([]byzantineSpec, len(ids)) // parsed (node id, behavior) pairs
	for i, id := range ids {
		n, err := strconv.Atoi(strings.TrimSpace(id)) // this entry's parsed node id
		if err != nil {
			return nil, fmt.Errorf("invalid byzantine_node_id %q: %v", id, err)
		}
		specs[i] = byzantineSpec{nodeID: n, behavior: strings.TrimSpace(bvs[i])}
	}
	return specs, nil
}

// ── Callback server for direct ACCEPTED delivery ──────────────────────────────
