package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"murmuration/internal/config"
	"murmuration/internal/judge"
	"murmuration/internal/llm"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/validator"
)

// main wires up and starts one cluster node: loads config, its key pair, its
// LLM client and validator, an optional byzantine/LLM-judge configuration,
// then serves the PBFT gRPC service until SIGINT/SIGTERM.
func main() {
	var (
		nodeID     = flag.Int("id", 0, "node ID: one of the config's nodes")                                                                                                                              // which cluster_config/config.yaml entry this process is
		configPath = flag.String("config", "cluster_config/config.yaml", "path to the cluster config")                                                                                                    // cluster config file
		byzantineF = flag.String("byzantine", "", "byzantine behavior: always_reject | wrong_answer | silent | crash_silent | equivocate | proposer_equivocate | in_dark | aggregation | authentication") // optional startup fault mode
		logDir     = flag.String("logdir", "logs", "directory for node-<id>.log and the message log n<id>_log.txt")                                                                                       // where this node's log file goes
		mockLLM    = flag.Bool("mock-llm", false, "answer with the mock LLM (no API call, no delay). Default: this node's llm.mock_llm")                                                                  // overrides llm.mock_llm
		historyDir = flag.String("historydir", "", "directory for this node's per-sequence history n<id>_history.jsonl (empty: none)")                                                                    // per-sequence history
		nodeLog    = flag.Bool("node-log", true, "write the node's operational log (the \"[node i] …\" lines); false: off")                                                                               // node log on/off
	)
	flag.Parse()
	set := map[string]bool{} // flags given on the command line
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	// ── Per-node log file ─────────────────────────────────────────────────────
	if err := os.MkdirAll(*logDir, 0o755); err != nil {
		log.Fatalf("create log dir: %v", err)
	}
	logPath := filepath.Join(*logDir, fmt.Sprintf("node-%d.log", *nodeID))           // this node's dedicated log file path
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644) // the opened log file handle
	if err != nil {
		log.Fatalf("open log file: %v", err)
	}
	defer logFile.Close()

	log.SetOutput(io.MultiWriter(os.Stderr, logFile))
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	node.SetLogFlags(log.Flags()) // the node log follows the same output (log.Writer) and format
	if !*nodeLog {
		node.SetLogOutput(io.Discard)
	}
	defer node.FlushLog() // runs after the closes deferred below, before the log file closes
	log.Printf("[node %d] logging to %s", *nodeID, logPath)

	// ── Load config ───────────────────────────────────────────────────────────
	cfg, err := config.Load(*configPath) // the parsed, defaulted, validated cluster config
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	nodeCfg, err := cfg.NodeByID(int32(*nodeID)) // this node's entry within cfg.Nodes
	if err != nil {
		log.Fatalf("node config: %v", err)
	}
	// -mock-llm overrides the config's flag for this process.
	if set["mock-llm"] {
		nodeCfg.LLM.MockLLM = *mockLLM
	}
	log.Printf("[node %d] mock LLM %v", *nodeID, llm.IsMock(*nodeCfg))

	// ── Load the PKI and this node's private key (keys from cmd/pki) ─────────
	reg, err := pki.Load(cfg.PKI.Dir, cfg.NodeIDs(), cfg.PKI.TotalClients) // every node's and client's public key
	if err != nil {
		log.Fatalf("load PKI: %v", err)
	}
	privKey, err := pki.LoadNodeKey(cfg.PKI.Dir, int32(*nodeID)) // this node's Ed25519 identity
	if err != nil {
		log.Fatalf("load private key for node %d: %v", *nodeID, err)
	}
	log.Printf("[node %d] PKI loaded from %s: %d nodes, %d clients", *nodeID, cfg.PKI.Dir, len(reg.Nodes), len(reg.Clients))

	// ── Build LLM client ──────────────────────────────────────────────────────
	// llm.ForNode's mode parameter only selects mock-provider tagging
	// behavior (identical vs per-node-diverse answers); every real provider
	// ignores it entirely, and no real deployment config here uses a mock
	// provider (only the scaling/latency sweep configs do, driven through
	// cmd/bench, not this binary) — so this is a dead-but-harmless default,
	// not a process-level "mode".
	llmClient, err := llm.ForNode(*nodeCfg, config.ModeVerification)
	if err != nil {
		log.Fatalf("build llm client: %v", err)
	}

	// ── Build deterministic validator ────────────────────────────────────────
	v, err := validator.New(cfg.Validator) // this node's pure ranking function
	if err != nil {
		log.Fatalf("build validator: %v", err)
	}
	log.Printf("[node %d] validator: %s", *nodeID, v.Name())

	// ── Optional byzantine config ─────────────────────────────────────────────
	var byz *node.ByzantineConfig // nil unless -byzantine was passed at startup
	if *byzantineF != "" {
		byz = &node.ByzantineConfig{Behavior: node.ByzantineBehavior(*byzantineF)}
		log.Printf("[node %d] starting in BYZANTINE mode: %s", *nodeID, *byzantineF)
	}

	// ── Start gRPC server ─────────────────────────────────────────────────────
	lis, err := net.Listen("tcp", nodeCfg.Address) // the TCP listener this node's gRPC server serves on
	if err != nil {
		log.Fatalf("listen %s: %v", nodeCfg.Address, err)
	}

	n := node.New(int32(*nodeID), cfg, llmClient, v, byz, privKey, reg) // this node's protocol state

	// ── Optional LLM judge for ranking Phase 2 (Regime C) ────────────────
	// Without it every node ranks with the same pure validator over the same
	// candidate set, so all rankings match and the aggregation cannot disagree.
	// Installed unconditionally on cfg.Consensus.LLMJudge: the ranker it sets
	// is only ever invoked during RankingProtocol's Phase 2, which already
	// only runs for a request whose own type is "ranking" — there is no
	// process-level mode left to gate this on.
	if cfg.Consensus.LLMJudge && !llm.IsMock(*nodeCfg) { // a judge over mock text always falls back to the validator
		criterion := cfg.Consensus.LLMJudgeCriterion // what the judge ranks candidates on
		if criterion == "" {
			criterion = judge.DefaultCriterion
		}
		n.SetRanker(judge.NewListwiseJudge(llmClient, criterion))
		log.Printf("[node %d] LLM judge installed for Phase 2 ranking (criterion: %s)", *nodeID, criterion)
	}

	// Message log (internal/node/msglog.go): every message this node sends,
	// receives or rejects, in <logdir>/n<id>_log.txt.
	if err := n.OpenMessageLog(*logDir); err != nil {
		log.Fatalf("%v", err)
	}
	defer n.CloseMessageLog()
	// Per-sequence history (internal/node/seqhistory.go): one line per
	// sequence, written once when it resolves, in <historydir>/n<id>_history.jsonl.
	if *historyDir != "" {
		if err := os.MkdirAll(*historyDir, 0o755); err != nil {
			log.Fatalf("create history dir: %v", err)
		}
		if err := n.OpenSequenceHistory(*historyDir); err != nil {
			log.Fatalf("%v", err)
		}
		defer n.CloseSequenceHistory() // after the server drains: deferred calls run in reverse, before CloseMessageLog
	}

	srv := grpc.NewServer(append(node.ServerOptions(), grpc.ChainUnaryInterceptor(n.ServerInterceptor()))...) // this node's gRPC server instance; the interceptor logs every RPC it serves
	pb.RegisterPBFTNodeServer(srv, n)

	log.Printf("[node %d] listening on %s (llm=%s/%s, mode=%s)",
		*nodeID, nodeCfg.Address, nodeCfg.LLM.Provider, nodeCfg.LLM.Model, byz)

	go func() {
		time.Sleep(2 * time.Second) // gives sibling nodes time to start listening before we dial them
		if err := n.ConnectPeers(10, time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "connect peers: %v\n", err)
			os.Exit(1)
		}
		log.Printf("[node %d] all peers connected", *nodeID)
	}()

	// Graceful shutdown on SIGINT/SIGTERM (stop.sh sends SIGTERM). Without it
	// the process dies mid-round, dropping in-flight votes, and none of main's
	// deferred cleanup runs — including the log file close, so the tail of the
	// log could be lost exactly when something went wrong.
	stop := make(chan os.Signal, 1) // receives the terminating signal, if any
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-stop // the signal that triggered shutdown
		log.Printf("[node %d] %v received — draining in-flight rounds", *nodeID, sig)
		n.Close()
		srv.GracefulStop()
	}()

	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
	log.Printf("[node %d] stopped cleanly", *nodeID)
}
