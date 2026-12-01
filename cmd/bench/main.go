// bench runs the whole BFT cluster in-process against one benchmark suite
// (-suite) or a cmd/testgen test set (-testset) and reports consensus success,
// the suite's own metrics and latency; -out writes one JSON record per
// request for cmd/analyze. The -role flag runs one part of a distributed run
// instead (remote.go, scripts/deploy).
//
// Usage:
//
//	go run ./cmd/bench -suite squad -data internal/bench/testdata/squad_mini.json -type verification -n 3 -mock-llm all
//	go run ./cmd/bench -suite gsm8k -data datasets/benchmark_datasets/deterministic/gsm8k_platinum.jsonl \
//	    -type selection -n 50 -byzantine 2:wrong_answer
//	go run ./cmd/bench -suite squad -data datasets/benchmark_datasets/deterministic/squad.jsonl \
//	    -type ranking -n 500 -batch 4                       # 4 requests in flight
//	go run ./cmd/bench -testset testset.jsonl -out run.jsonl  # a cmd/testgen test set
//
// Every request goes through a client (internal/client), one per PKI client:
// it is sent to the head of that client's preference list and, without a
// verified reply within -timeout, broadcast so the nodes relay it (paper §6;
// -failover=false turns this off). Pacing: -pacing client (-client-rate /
// -client-gap) or burst (-burst, -burst-gap, -burst-window); -batch caps the
// requests in flight (default 1, 0: no cap).
//
// Set LLM_CACHE_DIR to cache generations (free, reproducible re-runs).
package main

import (
	"context"
	"crypto/ed25519"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"murmuration/internal/bench"
	"murmuration/internal/client"
	"murmuration/internal/config"
	"murmuration/internal/llm"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/runlog"
	"murmuration/internal/testset"
	"murmuration/internal/validator"
)

func main() {
	var (
		suite        = flag.String("suite", "", "benchmark suite: "+strings.Join(bench.Names(), " | "))
		dataPath     = flag.String("data", "", "path to the dataset file (required with -suite)")
		configPath   = flag.String("config", "cluster_config/config.yaml", "path to the cluster config")
		n            = flag.Int("n", 20, "number of samples to run (with -testset: run only the first n tasks; default all)")
		typeStr      = flag.String("type", "", "request type: verification | selection | ranking (required with -suite)")
		byzSpec      = flag.String("byzantine", "", "comma-separated node:behavior, e.g. 2:wrong_answer,3:always_reject")
		mockLLMSpec  = flag.String("mock-llm", "", "nodes that answer with the mock LLM (no API call, no delay): all | none | comma-separated ids. Default: each node's llm.mock_llm")
		crashSpec    = flag.String("crash", "", "comma-separated node ids that are down for the whole run: server stopped and node closed before the first request, e.g. 2 or 2,5")
		byzConfig    = flag.String("byzantine-config", "", "YAML of rate-driven Byzantine nodes: per node, the % of rounds it misbehaves in and the mix of attacks (format: see cmd/bench/byzantine.go)")
		proposerSpec = flag.String("proposer", "0", "node ID i: client-i, whose list starts at node i, sends every request; 'rotate': round-robin the samples across all clients")
		timeout      = flag.Duration("timeout", 0, "the client timer t for every request type: how long the direct attempt may take before the client broadcasts (paper §6). 0: each type's consensus.timeouts.<type>.client_sec")
		quiet        = flag.Bool("quiet", false, "suppress per-sample log lines")
		outPath      = flag.String("out", "", "write one JSON record per round to this file (for cmd/analyze)")
		batch        = flag.Int("batch", 1, "requests in flight across all clients (0: no cap; raises per-round latency once the LLM backend saturates)")
		pacingF      = flag.String("pacing", "", "client: each client paced by -client-rate/-client-gap | burst: -burst jobs every -burst-gap. Default: the mode of the pacing flags given, else client")
		clientRate   = flag.Float64("client-rate", 0, "client pacing: requests per second each client sends (open loop; 0: as fast as -batch allows). Exclusive with -client-gap")
		clientGapF   = flag.Duration("client-gap", 0, "client pacing: time between one client's successive sends (open loop; 0: as fast as -batch allows). Exclusive with -client-rate")
		burstSize    = flag.Int("burst", 0, "burst pacing: jobs per burst, in job order across all clients, each sent by its own client (lifts -batch's default cap of 1)")
		burstGap     = flag.Duration("burst-gap", 0, "burst pacing: time from one burst's start to the next's (open loop: a burst still running doesn't delay the next)")
		burstWindow  = flag.Int("burst-window", 0, "burst pacing: only the first W bursts go by the clock; each later one once -burst more requests have finished (at most W·burst in flight). 0: every burst by the clock")
		failover     = flag.Bool("failover", true, "clients broadcast a request whose direct attempt yields no verified reply, and nodes relay it down the client's list (paper §6); false: direct attempt only")
		testsetPath  = flag.String("testset", "", "run a test set (cmd/testgen JSONL) instead of one suite: each task carries its own dataset, type, client and proposer, so -suite/-data/-type/-proposer don't apply")
		nodeLog      = flag.Bool("node-log", true, "write the nodes' operational log (the \"[node i] …\" lines) to stderr; false: off, which saves CPU on a loaded run")
		cpuProfile   = flag.String("cpuprofile", "", "write a CPU profile of the run (the jobs only) to this file, for go tool pprof")
		memProfile   = flag.String("memprofile", "", "write a heap profile, taken right after the jobs, to this file, for go tool pprof")
		soloNode     = flag.Int("solo-node", -1, "solo baseline: this node alone answers every request with its LLM — no consensus, no failover; -byzantine-config may list only it (wrong answers at its rate). -1: off")
		mockPath     = flag.String("mock", "", "with -testset: the test set's mock-answer file (cmd/testgen mock_flag) — every node answers, selects and ranks as it scripts, wrong rows included, and no LLM is called (see cmd/bench/mock.go)")
	)
	flag.StringVar(&msgLogDir, "logdir", "logs", "directory for each node's message log n<id>_log.txt (empty: no message logs)")
	flag.StringVar(&historyDir, "historydir", "", "directory for each node's per-sequence history n<id>_history.jsonl: one line per sequence, written once when it resolves (empty: none)")
	flag.IntVar(&relayLaps, "relay-laps", 4, "relay laps a client waits for after its broadcast before giving up on a request (t + laps·N·t_retry)")
	flag.DurationVar(&stopAfter, "stop-after", 0, "the run's time limit from its first request: nothing is sent after it and requests still in flight are recorded as failed (0: no limit)")
	flag.Parse()
	set := map[string]bool{} // flags given on the command line
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if *batch < 0 {
		*batch = 0
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	// -mock-llm overrides the config's flag.
	if set["mock-llm"] {
		if err := applyMockLLM(cfg, *mockLLMSpec); err != nil {
			log.Fatalf("bench: %v", err)
		}
	}
	if !*nodeLog {
		node.SetLogOutput(io.Discard)
	}
	// Pacing mode: -pacing, else the one the pacing flags given belong to, else client.
	mode := pacingClient
	clientFlags, burstFlags := set["client-rate"] || set["client-gap"], set["burst"] || set["burst-gap"] || set["burst-window"]
	switch {
	case set["pacing"]:
		mode = *pacingF
	case clientFlags && burstFlags:
		log.Fatalf("bench: -client-rate/-client-gap and -burst/-burst-gap given: choose one with -pacing")
	case burstFlags:
		mode = pacingBurst
	}
	pace, err := newPacing(mode, *clientRate, *clientGapF, *burstSize, *burstGap, *burstWindow) // when each job is sent
	if err != nil {
		log.Fatalf("bench: %v", err)
	}
	if pace.burst > 0 && !set["batch"] {
		*batch = 0 // a burst goes out at once; -batch's default of 1 would send it one by one
	}

	// Nodes verify every REQUEST against the PKI, and only take a proposer the
	// client's preference list designates (paper §6), so each request is signed
	// as the client whose list its proposer heads.
	if cfg.PKI.TotalClients < len(cfg.Nodes) {
		log.Fatalf("bench: pki.total_clients (%d) must be ≥ the number of nodes (%d): each proposer signs as its own client",
			cfg.PKI.TotalClients, len(cfg.Nodes))
	}

	// -byzantine: fixed modes, applied on every round.
	byzantines, err := parseByzantineSpec(*byzSpec)
	if err != nil {
		log.Fatalf("parse byzantine spec: %v", err)
	}

	// -byzantine-config: per-node misbehavior rates (nil without the flag).
	var byzRates map[int32]*node.ByzantineConfig // rate-driven Byzantine nodes, by id
	if *byzConfig != "" {
		if byzRates, err = loadByzantineConfig(*byzConfig, cfg, byzantines); err != nil {
			log.Fatalf("bench: %v", err)
		}
	}

	// -crash: nodes down for the whole run.
	crashed, err := parseCrashSpec(*crashSpec, cfg, byzantines, byzRates)
	if err != nil {
		log.Fatalf("bench: %v", err)
	}

	// -solo-node: one agent, no cluster.
	solo := *soloNode >= 0
	if solo {
		for _, f := range []string{"byzantine", "crash"} {
			if set[f] {
				log.Fatalf("bench: -%s does not apply with -solo-node (use -byzantine-config for the agent's rate)", f)
			}
		}
		if set["timeout"] {
			log.Fatalf("bench: -timeout does not apply with -solo-node: a solo request waits for its answer (-stop-after ends the run)")
		}
		if *roleF != roleLocal {
			log.Fatalf("bench: -solo-node runs in-process only (-role %s)", *roleF)
		}
		if err := checkSolo(cfg, int32(*soloNode), byzRates); err != nil {
			log.Fatalf("bench: %v", err)
		}
	}
	soloArgsFor := func(jobs []job, setup nodeSetup) soloArgs {
		return soloArgs{cfg: cfg, jobs: jobs, setup: setup, id: int32(*soloNode), byzRates: byzRates, pace: pace,
			batch: *batch, quiet: *quiet, out: *outPath}
	}

	// -mock scripts a test set's tasks, so it needs -testset.
	if *mockPath != "" && *testsetPath == "" {
		log.Fatalf("bench: -mock needs -testset (it scripts that test set's tasks)")
	}

	var jobs []job
	var cl *cluster
	var script *mockScript // the -mock script, nil without it
	if *testsetPath != "" {
		for _, f := range []string{"suite", "data", "type", "proposer"} {
			if set[f] {
				log.Fatalf("bench: -%s does not apply with -testset (each task carries its own)", f)
			}
		}
		tasks, err := testset.ReadJSONL(*testsetPath)
		if err != nil {
			log.Fatalf("bench: read test set: %v", err)
		}
		if set["n"] && *n > 0 && *n < len(tasks) {
			tasks = tasks[:*n]
		}
		if len(tasks) == 0 {
			log.Fatalf("bench: no tasks in %s", *testsetPath)
		}
		if jobs, err = testSetJobs(tasks, cfg); err != nil {
			log.Fatalf("bench: %v", err)
		}
		planAttacks(byzRates, jobs) // a mix's exact schedule, from the test set
		if *mockPath != "" {
			if script, err = loadMockScript(*mockPath, jobs, cfg, scriptedNodes(cfg)); err != nil {
				log.Fatalf("bench: %v", err)
			}
		}
		if solo {
			ts, err := testSetSetup(jobs, script)
			if err != nil {
				log.Fatalf("bench: %v", err)
			}
			a := soloArgsFor(jobs, ts)
			a.source = []string{"testset      = " + *testsetPath}
			if script != nil {
				a.source = append(a.source, "mock         = "+script.path+" (the agent answers as scripted; scored against correct_answer)")
			}
			runSolo(a)
			return
		}
		printTestSetHeader(*testsetPath, jobs, cfg, *byzSpec, byzRates, crashed, *batch)
		if script != nil {
			fmt.Printf("  mock         = %s (scripted answers / selections / rankings; scored against correct_answer)\n\n", script.path)
		}
		if *roleF != roleLocal { // a distributed run: this process is one node, some clients, the wait or the merge
			ts, err := testSetSetup(jobs, script)
			if err != nil {
				log.Fatalf("bench: %v", err)
			}
			runRole(roleArgs{cfg: cfg, jobs: jobs, setup: ts, script: script, byzantines: byzantines, byzRates: byzRates, crashed: crashed,
				pace: pace, batch: *batch, timeout: *timeout, failover: *failover, quiet: *quiet, out: *outPath, label: "testset", memProfile: *memProfile})
			return
		}
		if cl, err = startTestSetCluster(cfg, jobs, byzantines, script); err != nil {
			log.Fatalf("start cluster: %v", err)
		}
	} else {
		for id, b := range byzRates {
			if b.Mix != nil {
				log.Fatalf("bench: node %d's mix needs -testset (its schedule is planned over the test set)", id)
			}
		}
		ds, ok := bench.Get(*suite)
		if !ok {
			fmt.Fprintf(os.Stderr, "bench: unknown suite %q (have: %s)\n", *suite, strings.Join(bench.Names(), ", "))
			os.Exit(2)
		}
		if *dataPath == "" {
			fmt.Fprintln(os.Stderr, "bench: -data is required")
			flag.Usage()
			os.Exit(2)
		}
		if *typeStr == "" {
			log.Fatalf("bench: -type is required (verification|selection|ranking)")
		}
		reqType, err := config.ParseMode(*typeStr) // this run's request type; every sample is submitted under it
		if err != nil {
			log.Fatalf("bench: %v", err)
		}
		// Load the dataset, and build one job per sample: the client whose list the designated proposer
		// heads sends it, and the sample's dataset validator scores it.
		samples, err := ds.Load(*dataPath, *n)
		if err != nil {
			log.Fatalf("load %s: %v", *suite, err)
		}
		if len(samples) == 0 {
			log.Fatalf("no samples in %s", *dataPath)
		}

		// Proposer selection: fixed node ID, or round-robin per sample ("rotate").
		rotate := strings.EqualFold(strings.TrimSpace(*proposerSpec), "rotate")
		fixedProposer := 0

		// Fixed proposer: must be a node ID in [0, N).
		if !rotate {
			fixedProposer, err = strconv.Atoi(strings.TrimSpace(*proposerSpec))
			if err != nil || fixedProposer < 0 || fixedProposer >= cfg.Consensus.TotalNodes {
				log.Fatalf("bench: -proposer must be a node ID in [0,%d) or 'rotate', got %q",
					cfg.Consensus.TotalNodes, *proposerSpec)
			}
		}

		clientOf := make(map[int]string, len(cfg.Nodes)) // proposer node id → the client whose list it heads
		for i, nc := range cfg.Nodes {
			clientOf[int(nc.ID)] = pki.ClientID(i)
		}
		// Build the jobs: each sample is submitted by the client whose list the
		// designated proposer heads.
		for i, s := range samples {
			proposer := fixedProposer
			if rotate {
				proposer = i % cfg.Consensus.TotalNodes
			}
			jobs = append(jobs, job{ds: ds, sample: s, reqType: reqType, proposer: proposer, client: clientOf[proposer], index: i})
		}

		if solo {
			a := soloArgsFor(jobs, suiteSetup(ds, reqType))
			a.source = []string{fmt.Sprintf("suite        = %s (%d samples, type %s)", ds.Name(), len(samples), reqType)}
			runSolo(a)
			return
		}
		v := ds.Validator()
		_, judged := ds.(bench.JudgedDataset)
		fmt.Printf("bench\n")
		fmt.Printf("  suite        = %s (%d samples)\n", ds.Name(), len(samples))
		fmt.Printf("  type         = %s\n", reqType)
		fmt.Printf("  validator    = %s\n", v.Name())
		if judged {
			mark := "active"
			if reqType != config.ModeRanking {
				mark = "ignored (only used in ranking mode)"
			}
			fmt.Printf("  judge        = LLM-as-jury — %s\n", mark)
		}
		if rotate {
			fmt.Printf("  proposer       = rotate (round-robin over %d nodes)\n", cfg.Consensus.TotalNodes)
		} else {
			fmt.Printf("  proposer       = node %d\n", fixedProposer)
		}
		// Reputation weights: the cluster's R = PR + SQ, with the configured γ, δ, λ, μ and T, and the PR/SQ floors and ceilings.
		printReputationLine(cfg)
		printSimulationLine(cfg)
		// Byzantine nodes: fixed modes, and per-node misbehavior rates if -byzantine-config is given.
		printByzantineLines(*byzSpec, byzRates)
		printCrashLine(crashed, len(byzantines)+len(byzRates), cfg)
		if *batch > 1 {
			fmt.Printf("  batch        = %d rounds in flight (pipelined)\n", *batch)
		}
		fmt.Println()

		if *roleF != roleLocal { // a distributed run: this process is one node, some clients, the wait or the merge
			runRole(roleArgs{cfg: cfg, jobs: jobs, setup: suiteSetup(ds, reqType), byzantines: byzantines, byzRates: byzRates, crashed: crashed,
				pace: pace, batch: *batch, timeout: *timeout, failover: *failover, quiet: *quiet, out: *outPath, label: *suite, memProfile: *memProfile})
			return
		}
		if cl, err = startCluster(cfg, ds, byzantines, reqType); err != nil {
			log.Fatalf("start cluster: %v", err)
		}
	}
	defer cl.stop()
	cl.crash(crashed)
	if err := cl.startClients(cfg, *timeout, *failover, *quiet); err != nil {
		log.Fatalf("start clients: %v", err)
	}
	fmt.Printf("  clients      = %d (failover %v, %s, batch=%s)\n", len(cl.cls), *failover, pace, batchLabel(*batch))
	fmt.Printf("  timeouts     = %s\n\n", timeoutsLabel(cfg, *timeout))
	for id, b := range byzRates {
		cl.nodes[id].SetByzantineConfig(b)
	}

	// Map of node id → byzantine behavior, for tagging records.
	byzMap := buildByzMap(byzantines, byzRates, crashed)

	var writer *runlog.Writer
	if *outPath != "" {
		writer, err = runlog.NewWriter(*outPath)
		if err != nil {
			log.Fatalf("open -out %s: %v", *outPath, err)
		}
		fmt.Printf("  out          = %s (per-round JSONL)\n\n", *outPath)
	}
	closeOut := func() { // before the message counts are merged into it, and on any early return
		if writer != nil {
			if cerr := writer.Close(); cerr != nil {
				log.Printf("close -out: %v", cerr)
			}
			writer = nil
		}
	}
	defer closeOut()

	stopSampler := startMemSampler(memSamplePath(*memProfile), func() string { return stableEpochs(cl) })
	stopProfile := startCPUProfile(*cpuProfile)
	instances := runJobs(jobs, cl, cfg, byzMap, byzRates, writer, pace, *batch, *quiet)
	stopProfile()
	writeHeapProfile(*memProfile)
	settled := waitEpochs(cl, cfg, instances) // the checkpoint epochs of the run's last intervals
	stopSampler()
	if *memProfile != "" {
		writeHeapProfile(*memProfile + ".settled") // after the last epochs: kept certificates included
	}
	if script != nil || len(byzRates) > 0 || *byzSpec != "" { // a Byzantine run: are its attacks penalized?
		printMockReputation(cl, cfg, settled)
	}
	closeOut()
	label := *suite // the runlog records' suite, for the epochs file
	if *testsetPath != "" {
		label = "testset"
	}
	reportTelemetry(cl, cfg, *outPath, label)
	printMaxRSS("process")
}

// applyMockLLM sets each node's llm.mock_llm from -mock-llm: all, none, or
// the listed node ids (every other node off).
func applyMockLLM(cfg *config.Config, spec string) error {
	spec = strings.TrimSpace(spec)
	on := map[int32]bool{} // nodes to run on the mock LLM
	switch spec {
	case "all":
		for _, id := range cfg.NodeIDs() {
			on[id] = true
		}
	case "none", "":
	default:
		for _, part := range strings.Split(spec, ",") {
			id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 32)
			if err != nil {
				return fmt.Errorf("-mock-llm: bad node id %q (want all, none or ids)", part)
			}
			if _, err := cfg.NodeByID(int32(id)); err != nil {
				return fmt.Errorf("-mock-llm: node %d is not in the cluster config", id)
			}
			on[int32(id)] = true
		}
	}
	for i := range cfg.Nodes {
		cfg.Nodes[i].LLM.MockLLM = on[cfg.Nodes[i].ID]
	}
	return nil
}

// printSimulationLine is the header's simulation line: which nodes run the
// mock LLM.
func printSimulationLine(cfg *config.Config) {
	var mock []string // ids of mock-LLM nodes
	for _, nc := range cfg.Nodes {
		if llm.IsMock(nc) {
			mock = append(mock, strconv.Itoa(int(nc.ID)))
		}
	}
	mockList := "none"
	if len(mock) > 0 {
		mockList = "nodes " + strings.Join(mock, ",")
	}
	fmt.Printf("  simulation   = mock LLM: %s\n", mockList)
}

func printReputationLine(cfg *config.Config) {
	fmt.Printf("  reputation   = ranking weights R = PR + SQ (γ=%.2f δ=%.2f λ=%.2f μ=%.2f T=%d PR∈[%.2f,%.2f] SQ∈[%.2f,%.2f])\n",
		cfg.Reputation.Gamma, cfg.Reputation.Delta, cfg.Reputation.Lambda, cfg.Reputation.Mu, cfg.Memory.Epochs(),
		cfg.Reputation.PRFloor, cfg.Reputation.PRCeiling,
		cfg.Reputation.SQFloor, cfg.Reputation.SQCeiling)
}

// printTestSetHeader is a test-set run's header: what the tasks are, by
// dataset, type and client.
func printTestSetHeader(path string, jobs []job, cfg *config.Config, byzSpec string, byzRates map[int32]*node.ByzantineConfig, crashed []int32, batch int) {
	byDS, byType, byClient := map[string]int{}, map[string]int{}, map[string]int{}
	proposerOf := map[string]int{}
	for _, j := range jobs {
		byDS[j.category+"/"+j.ds.Name()]++
		byType[string(j.reqType)]++
		byClient[j.client]++
		proposerOf[j.client] = j.proposer
	}
	fmt.Printf("bench\n")
	fmt.Printf("  testset      = %s (%d tasks)\n", path, len(jobs))
	for _, k := range sortedKeys(toFloat(byDS)) {
		fmt.Printf("    %-28s %d\n", k, byDS[k])
	}
	fmt.Printf("  types        = %s\n", countList(byType))
	clients := sortedKeys(toFloat(byClient))
	parts := make([]string, len(clients))
	for i, c := range clients {
		parts[i] = fmt.Sprintf("%s→node %d: %d", c, proposerOf[c], byClient[c])
	}
	fmt.Printf("  clients      = %s\n", strings.Join(parts, ", "))
	fmt.Printf("  validator    = per task (its dataset's)\n")
	printReputationLine(cfg)
	printSimulationLine(cfg)
	printByzantineLines(byzSpec, byzRates)
	printCrashLine(crashed, countByzantine(byzSpec, byzRates), cfg)
	if batch > 1 {
		fmt.Printf("  batch        = %d rounds in flight (pipelined)\n", batch)
	}
	fmt.Println()
}

var cutOff, unsent int // -stop-after: cancelled in flight, never sent

// runJobs sends every job through its client (cluster.clientFor, one
// internal/client instance per PKI client), prints and records each outcome
// in job order, then the summary, and returns how many rounds each proposer
// ran (an estimate for the -mock epoch wait: the designated proposer's round,
// plus the answering one's after a failover).
//
// Each client sends its own jobs in τc order on its own schedule — the k-th at
// k·gap from the start of the run (open loop: it doesn't wait for earlier
// replies; gap 0 sends as fast as the caps below allow) — to the head of its
// preference list as the client then sees it. The client rotates its list on
// a verified reply, so after a failover its later requests go to the new head
// directly, while those already in flight still went to the old one (paper
// §6; internal/client.SendTo). Up to batch requests are in flight across all
// clients (0: no cap). A cap that delays a send shows in sent_at_ms.
func runJobs(jobs []job, cl *cluster, cfg *config.Config, byzMap map[string]string, byzRates map[int32]*node.ByzantineConfig,
	writer *runlog.Writer, pace pacing, batch int, quiet bool) map[int]int {
	// decided counts requests that came to a consensus outcome. A transport
	// error with failover off is not one (the cluster never voted), so counting
	// it against the success rate would report a broken connection as a
	// consensus failure. With failover on, a direct attempt's transport error
	// is just a reason to broadcast.
	var consensusSuccess, decided, transportErrs, clientRefused int
	var failedOver, failoverOK int // requests that broadcast, and those that then got a verified reply
	instances := map[int]int{}     // proposer → rounds it ran, as estimated above
	// End-to-end latency (what the client waited, failover included) of every
	// decided request, and per case: failures and Byzantine behavior are part
	// of what is measured, so none is left out.
	lat := map[string][]int64{}
	var completedAt []int64 // each committed request's completion: its send time + latency, ms
	// Per dataset: metric names collide across suites (gsm8k's "em" is not
	// squad's), so metrics are summed and averaged within one dataset only.
	metricSum := map[string]map[string]float64{}
	dsSuccess, dsDecided := map[string]int{}, map[string]int{}
	catSuccess, catDecided := map[string]int{}, map[string]int{}

	// sent is one request's outcome, as its client saw it.
	type sent struct {
		req     *pb.ClientRequest
		key     string         // node.RequestKey of the request: (c, τc), the key its telemetry is stored under
		res     *client.Result // never nil, unless unsent
		err     error          // non-nil iff no verified reply came
		sentAt  time.Duration  // when the client sent it, from the start of the run
		stopped bool           // cancelled in flight at -stop-after
		unsent  bool           // its turn came after -stop-after: never sent, nothing else set
	}

	// maxAhead bounds how far sends run ahead of the ordered consumer. Their
	// telemetry sits untaken in the per-node bounded maps, so the backlog must
	// stay under telemetryCap or a straggler blocking the consumer would get
	// later rounds' telemetry evicted. It is a window over job indices — job i
	// waits until job i−maxAhead has been consumed — not a count of slots:
	// clients send independently, and a fast client holding every slot while
	// the consumer waits on a slower client's earlier job would deadlock.
	const maxAhead = 10000
	var winMu sync.Mutex
	win := sync.NewCond(&winMu)
	consumed := 0 // jobs the consumer has finished
	waitWindow := func(i int) {
		winMu.Lock()
		for i >= consumed+maxAhead {
			win.Wait()
		}
		winMu.Unlock()
	}

	var running chan struct{} // requests in flight across all clients; nil: no cap
	if batch > 0 {
		running = make(chan struct{}, batch)
	}
	done := make([]chan sent, len(jobs))
	for i := range done {
		done[i] = make(chan sent, 1)
	}
	byClient := map[string][]int{} // client → its job indices, in job (= τc) order
	for i, j := range jobs {
		byClient[j.client] = append(byClient[j.client], i)
	}

	// -start-at on a distributed client driver, else now
	benchStart := runStart()
	var gate *burstGate // windowed bursts: released by the clock, then by replies; nil: by the clock only
	if pace.burst > 0 && pace.window > 0 {
		indexes := make([]int, len(jobs)) // each job's place in the whole run: its burst
		for i, j := range jobs {
			indexes[i] = j.index
		}
		gate = newBurstGate(pace, indexes, benchStart)
	}
	var deadline time.Time // -stop-after: nothing is sent, or waited for, past it; zero: no limit
	if stopAfter > 0 {
		deadline = benchStart.Add(stopAfter)
		if gate != nil {
			time.AfterFunc(time.Until(deadline), gate.releaseAll)
		}
	}
	pastDeadline := func(t time.Time) bool { return !deadline.IsZero() && !t.Before(deadline) }
	for id, idx := range byClient {
		c := cl.clientFor(id)
		go func(c *client.Client, idx []int) {
			for k, i := range idx {
				if gate != nil {
					gate.wait(jobs[i].index / pace.burst)
				} else if at := benchStart.Add(pace.offset(jobs[i].index, k)); pastDeadline(at) {
					done[i] <- sent{unsent: true} // scheduled after the limit: don't sleep for it
					continue
				} else if d := time.Until(at); d > 0 {
					time.Sleep(d)
				}
				waitWindow(i)
				if pastDeadline(time.Now()) {
					done[i] <- sent{unsent: true}
					continue
				}
				if running != nil {
					running <- struct{}{}
				}
				// τc is mandatory (a request is (c, τc), paper §3.1): a
				// test-set job carries the one cmd/testgen assigned it; a
				// single-suite job takes its client's next. Reserved here, in
				// send order, so a client's τc and send order agree.
				j := jobs[i]
				var req *pb.ClientRequest
				if j.timestamp != 0 {
					req = c.NewRequestAt(j.sample.Prompt, j.reqType, j.timestamp)
				} else {
					req = c.NewRequest(j.sample.Prompt, j.reqType)
				}
				sentAt := time.Since(benchStart)
				if gate != nil {
					gate.sent()
				}
				go func(i int) {
					if running != nil {
						defer func() { <-running }()
					}
					wait := c.RequestWaitLaps(j.reqType, relayLaps) // the relays keep trying; the run doesn't wait forever
					if !deadline.IsZero() {
						wait = min(wait, time.Until(deadline))
					}
					ctx, cancel := context.WithTimeout(context.Background(), wait)
					res, err := c.Send(ctx, req)
					cancel()
					if gate != nil {
						gate.replied() // frees its slot: may release the next burst
					}
					done[i] <- sent{req: req, key: node.RequestKey(req), res: res, err: err, sentAt: sentAt,
						stopped: err != nil && pastDeadline(time.Now())}
				}(i)
			}
		}(c, idx)
	}

	datasets := map[string]bool{}
	byzCounts := byzTally{} // rate-driven nodes' eligible rounds and attacks, for the summary
	for i, j := range jobs {
		datasets[j.ds.Name()] = true
		r := <-done[i]
		winMu.Lock()
		consumed++
		win.Broadcast()
		winMu.Unlock()
		if r.unsent {
			unsent++
			continue
		}
		decisions, colluded, lies := byzDecisions(cl, byzRates, r.key) // what each rate-driven node did this request, at every proposer it ran at
		byzCounts.add(decisions, colluded)

		res := r.res
		proposer := int(res.Designated) // whose round the record describes: the answering proposer, else the designated one
		if res.Resp != nil {
			proposer = int(res.Proposer)
		}
		for _, p := range ranAt(res.DirectResp != nil, int(res.Designated), proposer, res.Resp != nil) {
			instances[p]++
		}
		if res.DirectRefused {
			clientRefused++
		}
		if res.FailedOver {
			failedOver++
			if r.err == nil {
				failoverOK++
			}
		}

		row := fmt.Sprintf("[%d/%d]", i+1, len(jobs))
		if j.taskID != 0 {
			row += fmt.Sprintf(" task %d %s", j.taskID, j.ds.Name())
		}
		if res.FailedOver {
			row += fmt.Sprintf(" (node %d failed: %s — broadcast", res.Designated, truncate(res.DirectErr.Error(), 60))
			if r.err == nil {
				row += fmt.Sprintf(" → proposer %d)", res.Proposer)
			} else {
				row += ")"
			}
		}
		switch {
		case r.stopped:
			// Cancelled at -stop-after: a request the run sent but didn't let
			// finish — counted as failed, its latency cut at the limit.
			cutOff++
			decided++
			dsDecided[j.ds.Name()]++
			catDecided[j.category]++
			if !quiet {
				fmt.Printf("%s STOPPED at the run's time limit (%s)\n", row, stopAfter)
			}
		case r.err != nil && !res.FailedOver && res.DirectResp == nil:
			// Failover off and the direct attempt never got an answer:
			// infrastructure, not a consensus decision — don't record it.
			transportErrs++
			if !quiet {
				fmt.Printf("%s gRPC error: %v\n", row, res.DirectErr)
			}
			continue
		case r.err != nil && res.DirectRefused && !res.FailedOver:
			decided++
			dsDecided[j.ds.Name()]++
			catDecided[j.category]++
			if !quiet {
				fmt.Printf("%s client REFUSED the reply: %s\n", row, truncate(res.DirectErr.Error(), 80))
			}
		case r.err != nil:
			decided++
			dsDecided[j.ds.Name()]++
			catDecided[j.category]++
			if !quiet {
				fmt.Printf("%s consensus FAIL: %s\n", row, truncate(r.err.Error(), 80))
			}
		default:
			decided++
			consensusSuccess++
			completedAt = append(completedAt, r.sentAt.Milliseconds()+res.TotalMs)
			dsDecided[j.ds.Name()]++
			dsSuccess[j.ds.Name()]++
			catDecided[j.category]++
			catSuccess[j.category]++
			// A mock run scores against correct_answer only: ds.Score on a code
			// suite runs a Python sandbox per request, which would pace the run.
			var scores map[string]float64
			var gold string
			if j.mock != nil {
				scores, gold = mockScores(res.Resp.Answer, j.mock), j.mock.CorrectAnswer
			} else {
				scores, gold = j.ds.Score(res.Resp.Answer, j.sample), strings.Join(j.sample.Gold, " | ")
			}
			if metricSum[j.ds.Name()] == nil {
				metricSum[j.ds.Name()] = map[string]float64{}
			}
			for k, val := range scores {
				metricSum[j.ds.Name()][k] += val
			}
			if !quiet {
				fmt.Printf("%s %s  ans=%q  gold=%q\n",
					row, fmtScores(scores), truncate(res.Resp.Answer, 50),
					truncate(gold, 40))
			}
		}

		cases := []string{"all", "failed", "direct", "clean"} // the latency cases this request counts in
		if r.err == nil {
			cases[1] = "committed"
		}
		if res.FailedOver {
			cases[2] = "failed over"
		}
		if attacked(decisions, colluded) {
			cases[3] = "attacked"
		}
		for _, c := range cases {
			lat[c] = append(lat[c], res.TotalMs)
		}

		if writer != nil {
			judged := unscored(j)
			resp := res.Resp // the reply the record describes: the verified one, else the direct attempt's
			if resp == nil {
				resp = res.DirectResp
			}
			if resp == nil {
				resp = &pb.ClientResponse{}
			}
			rec := buildRecord(j.ds, j.sample, r.key, resp, cl, proposer, cfg, byzMap, judged, res.TotalMs, res.TotalUs, j.reqType, j.mock)
			rec.TaskID, rec.ClientID, rec.Timestamp, rec.Category = j.taskID, j.client, r.req.Timestamp, j.category
			rec.ByzDecisions, rec.ByzColluded, rec.ByzLies = decisions, colluded, lies
			rec.Success = r.err == nil // only a reply whose proof verified counts
			rec.Stopped = r.stopped
			rec.ClientRefused = res.DirectRefused
			designated := int(res.Designated)
			rec.DesignatedID = &designated
			rec.FailedOver = res.FailedOver
			if res.Resp != nil && res.Resp.ReplierId != nil {
				replier := int(res.Resp.GetReplierId())
				rec.ReplierID = &replier
			}
			if res.DirectErr != nil {
				rec.DirectError = res.DirectErr.Error()
			}
			rec.DirectMs, rec.DirectUs = res.DirectMs, res.DirectUs
			rec.SentAtMs = r.sentAt.Milliseconds()
			var others []*node.RoundTelemetry // the other proposers' records, for the attempt log
			rec.Attempts, others = otherAttempts(cl, r.key, proposer)
			finishAttemptLog(&rec, others, benchStart.UnixMilli())
			if werr := writer.Write(rec); werr != nil {
				log.Printf("write record: %v", werr)
			}
		}
	}
	elapsed := time.Since(benchStart)

	total := len(jobs)
	fmt.Println()
	fmt.Println("─── summary ──────────────────────────────────────────")
	// Denominator is requests that reached a decision, not samples submitted:
	// a transport error (failover off) means the cluster never voted, and
	// folding those in reports an unreachable node as a consensus failure.
	fmt.Printf("  consensus_success : %d / %d  (%.1f%%)\n",
		consensusSuccess, decided, 100*safeRatio(consensusSuccess, decided))
	if failedOver > 0 {
		fmt.Printf("  failed_over       : %d / %d — direct attempt gave no verified reply, client broadcast; %d recovered\n",
			failedOver, total, failoverOK)
	}
	printLatencyCases(lat, len(byzRates) > 0)
	if clientRefused > 0 {
		fmt.Printf("  client_refused    : %d — a direct reply claimed success but failed the client's proof check\n", clientRefused)
	}
	if transportErrs > 0 {
		fmt.Printf("  transport_errors  : %d / %d submitted — excluded from the rate above\n",
			transportErrs, total)
	}
	printStops(stopAfter, cutOff, unsent)
	runStops.cutOff, runStops.unsent = cutOff, unsent
	fmt.Printf("  wall_time         : %.1fs  (batch=%s, %s, %.2f samples/s)\n",
		elapsed.Seconds(), batchLabel(batch), pace, float64(total-unsent)/elapsed.Seconds()) // jobs never sent (-stop-after) took no time
	printSteady(completedAt, len(lat["all"]))
	if gate != nil {
		fmt.Printf("  in flight         : at most %d at once (window %d × %d)\n", gate.peakInFlight(), pace.window, pace.burst)
	}
	printSigChecks(cl, total)
	byzCounts.print(byzRates)

	if len(datasets) == 1 {
		for name := range datasets {
			printMetrics("  ", metricSum[name], consensusSuccess)
		}
		return instances
	}
	// A test set: success per category, then success and metrics per dataset.
	if len(catDecided) > 1 || catDecided[""] == 0 {
		fmt.Println("  by category:")
		for _, c := range sortedKeys(toFloat(catDecided)) {
			fmt.Printf("    %-22s : %d / %d  (%.1f%%)\n", c, catSuccess[c], catDecided[c], 100*safeRatio(catSuccess[c], catDecided[c]))
		}
	}
	fmt.Println("  by dataset:")
	for _, d := range sortedKeys(toFloat(dsDecided)) {
		fmt.Printf("    %-22s : %d / %d  (%.1f%%)\n", d, dsSuccess[d], dsDecided[d], 100*safeRatio(dsSuccess[d], dsDecided[d]))
		printMetrics("      ", metricSum[d], dsSuccess[d])
	}
	return instances
}

// attacked reports whether some node misbehaved on a request: a rate-driven
// Byzantine node drew an attack, or a colluder backed an accomplice.
func attacked(decisions map[string]string, colluded []int32) bool {
	if len(colluded) > 0 {
		return true
	}
	for _, act := range decisions {
		if act != "honest" {
			return true
		}
	}
	return false
}

// printLatencyCases prints end-to-end latency over every decided request and
// per case — committed vs failed, direct vs failed over, attacked vs clean —
// each case only when the run has both sides of it (attacked/clean only with
// rate-driven Byzantine nodes).
func printLatencyCases(lat map[string][]int64, byz bool) {
	if len(lat["all"]) == 0 {
		return
	}
	fmt.Println("  latency           : end-to-end, every decided request counted")
	for _, pair := range [][2]string{{"all", ""}, {"committed", "failed"}, {"direct", "failed over"}, {"attacked", "clean"}} {
		if pair[1] != "" && (len(lat[pair[1]]) == 0 || pair[0] == "attacked" && !byz) {
			continue
		}
		for _, c := range pair {
			if c != "" && len(lat[c]) > 0 {
				fmt.Printf("    %-15s : %s\n", c, latencyStats(lat[c]))
			}
		}
	}
}

// printSteady prints the steady throughput: the requests completed between the
// 10% and 90% completions, over the time between those two completions (each
// committed request completing at its send time + latency). It leaves out the
// ramp-up and the drain of the requests still in flight at the end; the paper's
// tables report it (scripts/steady_throughput.py computes it from a JSONL).
// done: the committed requests' completions in ms; n: every decided request.
func printSteady(done []int64, n int) {
	lo, hi := n/10, n*9/10
	if lo < 1 || len(done) < hi {
		return
	}
	d := append([]int64(nil), done...)
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	if span := d[hi-1] - d[lo-1]; span > 0 {
		fmt.Printf("  steady            : %.2f samples/s  (requests completed between the 10%% and 90%% completions, over the time between them)\n",
			float64(hi-lo)/(float64(span)/1000))
	}
}

// latencyStats is mean, p50, p95 and max of ms (nearest rank), with the count.
func latencyStats(ms []int64) string {
	s := append([]int64(nil), ms...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum int64
	for _, v := range s {
		sum += v
	}
	rank := func(p float64) int64 { // nearest-rank percentile
		i := int(math.Ceil(p*float64(len(s)))) - 1
		if i < 0 {
			i = 0
		}
		return s[i]
	}
	return fmt.Sprintf("mean %.0fms  p50 %dms  p95 %dms  max %dms  [%d]",
		float64(sum)/float64(len(s)), rank(0.50), rank(0.95), s[len(s)-1], len(s))
}

// sendOffset is when a client sends its k-th request (0-based), from the
// start of the run: k·gap.
func sendOffset(k int, gap time.Duration) time.Duration { return time.Duration(k) * gap }

// clientGap turns -client-rate (requests/s per client) or -client-gap into
// the gap between one client's sends; at most one may be given, and 0 means
// no pacing.
func clientGap(rate float64, gap time.Duration) (time.Duration, error) {
	switch {
	case rate < 0 || gap < 0:
		return 0, fmt.Errorf("-client-rate and -client-gap must be ≥ 0")
	case rate > 0 && gap > 0:
		return 0, fmt.Errorf("give -client-rate or -client-gap, not both")
	case rate > 0:
		return time.Duration(float64(time.Second) / rate), nil
	}
	return gap, nil
}

// pacing is when each job is sent: every client's k-th job at k·gap, or, in
// burst mode, job i (job order, across all clients) at (i / burst)·burstGap.
type pacing struct {
	gap      time.Duration // between one client's successive sends (no bursts)
	burst    int           // jobs per burst; 0: no bursts
	burstGap time.Duration // from one burst's start to the next's
	window   int           // bursts sent by the clock; each later one waits for burst more replies (0: all by the clock)
}

// Pacing modes (-pacing).
const (
	pacingClient = "client" // each client paced by -client-rate / -client-gap
	pacingBurst  = "burst"  // -burst jobs every -burst-gap, across all clients
)

// newPacing builds the pacing of mode: client, from a rate or a gap (at
// most one set), or burst, which needs a burst size and gap, and takes an
// optional window (≥ 0; burst pacing only).
func newPacing(mode string, rate float64, gap time.Duration, burst int, burstGap time.Duration, window int) (pacing, error) {
	if window < 0 {
		return pacing{}, fmt.Errorf("-burst-window must be ≥ 0, got %d", window)
	}
	switch mode {
	case pacingClient:
		if window > 0 {
			return pacing{}, fmt.Errorf("-burst-window needs burst pacing")
		}
		g, err := clientGap(rate, gap)
		if err != nil {
			return pacing{}, err
		}
		return pacing{gap: g}, nil
	case pacingBurst:
		if burst <= 0 || burstGap <= 0 {
			return pacing{}, fmt.Errorf("burst pacing needs -burst and -burst-gap > 0, got %d and %v", burst, burstGap)
		}
		return pacing{burst: burst, burstGap: burstGap, window: window}, nil
	}
	return pacing{}, fmt.Errorf("-pacing must be %s or %s, got %q", pacingClient, pacingBurst, mode)
}

// offset is when job i, its client's k-th (both 0-based), is sent, from the
// start of the run.
func (p pacing) offset(i, k int) time.Duration {
	if p.burst > 0 {
		return time.Duration(i/p.burst) * p.burstGap
	}
	return sendOffset(k, p.gap)
}

func (p pacing) String() string {
	switch {
	case p.burst > 0 && p.window > 0:
		return fmt.Sprintf("bursts of %d, the first %d every %v, then each after %d replies", p.burst, p.window, p.burstGap, p.burst)
	case p.burst > 0:
		return fmt.Sprintf("bursts of %d every %v", p.burst, p.burstGap)
	}
	return fmt.Sprintf("gap=%v per client", p.gap)
}

// burstGate releases the bursts of a windowed burst pacing for one client
// driver: burst b < window at b·burstGap from the start, burst b ≥ window
// once every request of this driver's in bursts 0 … b−window has finished (a
// verified reply, a failure, or the client giving up). Bursts are numbered by
// the jobs' global index, so with one driver holding every job that is
// (b−window+1)·burst requests, and at most window·burst are in flight; with
// several drivers each gates its own jobs on its own replies, so together
// they keep at most window·burst in flight too, with no traffic between them.
type burstGate struct {
	p        pacing
	mu       sync.Mutex
	released []chan struct{} // per burst, closed when it may go
	need     []int           // need[b]: this driver's jobs in bursts 0 … b
	next     int             // the next burst a reply can release (≥ window)
	replies  int             // requests finished
	inFlight int             // sent and not finished
	peak     int             // most in flight at once
}

// newBurstGate makes the gate for a driver's jobs, given by their global
// indexes, the first window bursts released by the clock from start. A burst
// whose earlier bursts hold none of this driver's jobs needs no reply.
func newBurstGate(p pacing, indexes []int, start time.Time) *burstGate {
	bursts := 0
	for _, i := range indexes {
		bursts = max(bursts, i/p.burst+1)
	}
	g := &burstGate{p: p, released: make([]chan struct{}, bursts), need: make([]int, bursts), next: p.window}
	for _, i := range indexes {
		g.need[i/p.burst]++
	}
	for b := 1; b < bursts; b++ {
		g.need[b] += g.need[b-1]
	}
	for b := range g.released {
		g.released[b] = make(chan struct{})
	}
	for b := 0; b < p.window && b < bursts; b++ {
		ch := g.released[b]
		time.AfterFunc(time.Until(start.Add(time.Duration(b)*p.burstGap)), func() { close(ch) })
	}
	g.mu.Lock()
	g.releaseLocked()
	g.mu.Unlock()
	return g
}

// wait blocks until burst b may go.
func (g *burstGate) wait(b int) { <-g.released[b] }

// sent counts one request in flight.
func (g *burstGate) sent() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inFlight++
	g.peak = max(g.peak, g.inFlight)
}

// replied counts one finished request and releases every burst it unlocks.
func (g *burstGate) replied() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.replies++
	g.inFlight--
	g.releaseLocked()
}

// releaseLocked releases every burst past the window whose earlier bursts'
// requests of this driver have all finished. g.mu must be held.
func (g *burstGate) releaseLocked() {
	for g.next < len(g.released) && g.replies >= g.need[g.next-g.p.window] {
		close(g.released[g.next])
		g.next++
	}
}

// printStops prints what -stop-after cut, if anything.
func printStops(limit time.Duration, cutOff, unsent int) {
	if cutOff > 0 || unsent > 0 {
		fmt.Printf("  stop_after        : %s — %d cut off in flight (failed, latency cut at the limit), %d never sent\n", limit, cutOff, unsent)
	}
}

// releaseAll releases every burst still held, at -stop-after: their jobs are
// then not sent, so no reply would ever release them.
func (g *burstGate) releaseAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for ; g.next < len(g.released); g.next++ {
		close(g.released[g.next])
	}
}

// peakInFlight is the most requests in flight at once.
func (g *burstGate) peakInFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

func batchLabel(batch int) string {
	if batch <= 0 {
		return "unlimited"
	}
	return strconv.Itoa(batch)
}

// otherAttempts collects the rounds a request ran at proposers other than
// the one its record describes, as Round.Attempts lists them, and those
// proposers' records (each with its earlier attempts) for the attempt log.
func otherAttempts(cl *cluster, key string, except int) ([]runlog.Attempt, []*node.RoundTelemetry) {
	var out []runlog.Attempt
	var tels []*node.RoundTelemetry
	for _, id := range cl.tel.ids() {
		if int(id) == except {
			continue
		}
		if tel := cl.tel.roundNow(id, key); tel != nil {
			out = append(out, runlog.Attempt{ProposerID: tel.ProposerID, Success: tel.Success, Answer: tel.Answer})
			tels = append(tels, tel)
		}
	}
	return out, tels
}

// printMetrics prints one dataset's metrics averaged over its successful rounds.
func printMetrics(indent string, sum map[string]float64, successes int) {
	for _, k := range sortedKeys(sum) {
		avg := 0.0
		if successes > 0 {
			avg = sum[k] / float64(successes)
		}
		// Ratio metrics (em/f1/acc/pass) render as percentages; raw magnitudes
		// (len_chars, runtime_ms, runtime_ratio, …) print as-is — the old code
		// multiplied everything by 100, turning len_chars=576 into "57600%".
		if bench.IsRatioMetric(k) {
			fmt.Printf("%s%-17s : %.2f%%  [over %d successes]\n", indent, k+" (avg)", 100*avg, successes)
		} else {
			fmt.Printf("%s%-17s : %.3f  [over %d successes]\n", indent, k+" (avg)", avg, successes)
		}
	}
}

func toFloat(m map[string]int) map[string]float64 {
	out := make(map[string]float64, len(m))
	for k, v := range m {
		out[k] = float64(v)
	}
	return out
}

func countList(m map[string]int) string {
	keys := sortedKeys(toFloat(m))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s %d", k, m[k])
	}
	return strings.Join(parts, ", ")
}

// safeRatio guards the all-errored run: it must print 0%, not NaN.
func safeRatio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func fmtScores(m map[string]float64) string {
	parts := make([]string, 0, len(m))
	for _, k := range sortedKeys(m) {
		parts = append(parts, fmt.Sprintf("%s=%.2f", k, m[k]))
	}
	return strings.Join(parts, " ")
}

func sortedKeys(m map[string]float64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ─── byzantine spec parser ───────────────────────────────────────────────────

type byzantineSpec struct {
	nodeID   int32
	behavior string
}

func parseByzantineSpec(spec string) ([]byzantineSpec, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	var out []byzantineSpec
	for _, part := range strings.Split(spec, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), ":", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad spec %q (want id:behavior)", part)
		}
		id, err := strconv.ParseInt(strings.TrimSpace(kv[0]), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("bad node id in %q: %v", part, err)
		}
		out = append(out, byzantineSpec{nodeID: int32(id), behavior: strings.TrimSpace(kv[1])})
	}
	return out, nil
}

// ─── crashed nodes (-crash) ──────────────────────────────────────────────────

// parseCrashSpec reads -crash: comma-separated node ids of cfg, each listed
// once and in neither -byzantine nor -byzantine-config (a down node can't
// misbehave).
func parseCrashSpec(spec string, cfg *config.Config, byzantines []byzantineSpec, byzRates map[int32]*node.ByzantineConfig) ([]int32, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	known := map[int32]bool{} // the cluster's node ids
	for _, id := range cfg.NodeIDs() {
		known[id] = true
	}
	byz := map[int32]bool{} // nodes already Byzantine
	for _, b := range byzantines {
		byz[b.nodeID] = true
	}
	for id := range byzRates {
		byz[id] = true
	}
	seen := map[int32]bool{}
	var out []int32
	for _, part := range strings.Split(spec, ",") {
		id64, err := strconv.ParseInt(strings.TrimSpace(part), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("-crash: bad node id %q", part)
		}
		id := int32(id64)
		switch {
		case !known[id]:
			return nil, fmt.Errorf("-crash: node %d is not in the cluster config", id)
		case seen[id]:
			return nil, fmt.Errorf("-crash: node %d listed twice", id)
		case byz[id]:
			return nil, fmt.Errorf("-crash: node %d is also Byzantine; a crashed node can't misbehave", id)
		}
		seen[id] = true
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// countByzantine is how many nodes -byzantine and -byzantine-config make Byzantine.
func countByzantine(byzSpec string, byzRates map[int32]*node.ByzantineConfig) int {
	specs, _ := parseByzantineSpec(byzSpec) // already parsed once in main
	return len(specs) + len(byzRates)
}

// printCrashLine is the header's crash line, with a warning when crashed plus
// Byzantine nodes exceed f: then no quorum can form and every request fails.
func printCrashLine(crashed []int32, byzantine int, cfg *config.Config) {
	if len(crashed) == 0 {
		return
	}
	parts := make([]string, len(crashed))
	for i, id := range crashed {
		parts[i] = fmt.Sprintf("node %d", id)
	}
	fmt.Printf("  crashed      = %s (down for the whole run)\n", strings.Join(parts, ", "))
	if faulty := len(crashed) + byzantine; faulty > cfg.Consensus.MaxFaults {
		fmt.Printf("  WARNING      = %d faulty nodes > f=%d: no quorum of %d can form, so requests will fail\n",
			faulty, cfg.Consensus.MaxFaults, cfg.Consensus.Quorum)
	}
}

// ─── in-process cluster ──────────────────────────────────────────────────────

type cluster struct {
	reg        *pki.Registry       // the in-memory PKI, for checking each REPLY's proof as the client would
	validator  validator.Validator // the cluster's ranking function, for re-checking a selection REPLY
	nodes      []*node.Node
	servers    []*grpc.Server
	conns      []*grpc.ClientConn
	clients    []pb.PBFTNodeClient
	clientKeys map[string]ed25519.PrivateKey // the in-memory PKI's client private keys, by client_id
	cls        map[string]*client.Client     // the clients every request goes through, by client_id (startClients)
	crashed    map[int32]bool                // nodes taken down by -crash (crash)
	tel        nodeTel                       // where node telemetry is read: the nodes above, a distributed run's files, or none
}

// startClients creates one client per PKI client (client-i ↔ cfg.Nodes[i], so
// each heads with a different node), over the cluster's connections: each
// keeps its own preference list and τc, and runs the paper's §6 failure
// handling — t is timeout, t_retry the config's — unless failover is off.
func (c *cluster) startClients(cfg *config.Config, timeout time.Duration, failover, quiet bool) error {
	conns := make(map[int32]pb.PBFTNodeClient, len(cfg.Nodes)) // node id → the cluster's connection to it
	for _, nc := range cfg.Nodes {
		conns[nc.ID] = c.clients[nc.ID]
	}
	var logf func(string, ...any) // the clients' diagnostics (broadcasts, rotations); silent with -quiet
	if !quiet {
		logf = log.Printf
	}
	c.cls = make(map[string]*client.Client, len(cfg.Nodes))
	for i := range cfg.Nodes {
		id := pki.ClientID(i)
		if c.clientKeys[id] == nil { // a client driver (-role client) runs only the clients it holds keys for
			continue
		}
		cl, err := client.New(client.Config{
			ID:           id,
			Index:        i,
			Key:          c.clientKeys[id],
			NodeIDs:      cfg.NodeIDs(),
			Conns:        conns,
			PubKeys:      c.reg.Nodes,
			Quorum:       cfg.Consensus.Quorum,
			Validator:    c.validator,
			Timeout:      clientTimer(cfg, timeout),
			RetryTimeout: cfg.Consensus.RetryTimeout,
			Failover:     failover,
			Logf:         logf,
		})
		if err != nil {
			return err
		}
		c.cls[id] = cl
	}
	return nil
}

// clientTimer is the clients' timer t per request type: override for every
// type when set (-timeout), else the config's per-type client timeout.
func clientTimer(cfg *config.Config, override time.Duration) func(config.ConsensusMode) time.Duration {
	if override > 0 {
		return client.Fixed(override)
	}
	return cfg.Consensus.ClientTimeout
}

// timeoutsLabel is the header's timeouts line: per request type, the node
// timeout (a proposer's whole round), t_retry, and the client timer t.
func timeoutsLabel(cfg *config.Config, override time.Duration) string {
	t := clientTimer(cfg, override)
	var parts []string
	for _, m := range []config.ConsensusMode{config.ModeVerification, config.ModeSelection, config.ModeRanking} {
		parts = append(parts, fmt.Sprintf("%s node %v / t_retry %v / client %v", m,
			cfg.Consensus.RoundTimeout(m), cfg.Consensus.RetryTimeout(m), t(m)))
	}
	return strings.Join(parts, "; ")
}

// clientFor is the client a job's requests go through. Jobs only name
// clients of the cluster (testSetJobs and the single-suite mapping check it).
func (c *cluster) clientFor(id string) *client.Client { return c.cls[id] }

// nodeSetup is how every node of a run is built: its LLM, validator and
// Ranker (build), what to install once it exists (after, may be nil), and the
// run's ranking function, which clients also re-check a selection REPLY with.
type nodeSetup struct {
	build     func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker)
	after     func(nd *node.Node)
	validator validator.Validator
}

// suiteSetup is a single-suite run's nodeSetup: every node ranks with the
// suite's validator and, for a judged suite, judges with the suite's LLM
// judge over its own LLM.
func suiteSetup(ds bench.Dataset, reqType config.ConsensusMode) nodeSetup {
	v := ds.Validator()
	jd, judged := ds.(bench.JudgedDataset)
	return nodeSetup{validator: v, build: func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker) {
		llmClient, err := llm.ForNode(nodeCfg, reqType)
		if err != nil { // a mock in its place would pass for a real-LLM run
			log.Fatalf("node %d: %v (use -mock-llm to run it on the mock LLM)", nodeCfg.ID, err)
		}
		var r node.Ranker
		if judged && !llm.IsMock(nodeCfg) { // a judge over mock text always falls back to the validator
			// Each node's judge wraps its OWN llm.Client — heterogeneous models
			// give heterogeneous judgements, which is what makes the Borda
			// aggregation in Phase 2 non-trivial.
			r = jd.NewJudge(llmClient)
		}
		return llmClient, v, r
	}}
}

// testSetSetup is a test-set run's nodeSetup, where tasks mix datasets and
// request types: each node ranks through the promptRouter (every task's own
// dataset's validator), judges judged tasks through a judgeRouter over its
// own LLM, and — when mocked — answers through a typeRoutedLLM. With a mock
// script (-mock), every node answers, ranks and picks from the script
// instead (mock.go).
func testSetSetup(jobs []job, script *mockScript) (nodeSetup, error) {
	router, err := newPromptRouter(jobs)
	if err != nil {
		return nodeSetup{}, err
	}
	if script != nil {
		v := mockValidator{script: script, fallback: router}
		return nodeSetup{validator: v, build: mockSetup(script, v), after: func(nd *node.Node) {
			nd.SetSelectionPicker(mockPicker{id: nd.ID(), v: v})
		}}, nil
	}
	return nodeSetup{validator: router, build: func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker) {
		llmClient := testSetLLM(nodeCfg, jobs)
		if llm.IsMock(nodeCfg) { // a judge over mock text always falls back to the validator
			return llmClient, router, nil
		}
		return llmClient, router, newJudgeRouter(jobs, llmClient, router, nodeCfg.ID)
	}}, nil
}

// startCluster starts the in-process cluster for a single-suite run (suiteSetup).
func startCluster(cfg *config.Config, ds bench.Dataset, byzantines []byzantineSpec, reqType config.ConsensusMode) (*cluster, error) {
	return launchSetup(cfg, byzantines, suiteSetup(ds, reqType))
}

// startTestSetCluster starts the in-process cluster for a test-set run (testSetSetup).
func startTestSetCluster(cfg *config.Config, jobs []job, byzantines []byzantineSpec, script *mockScript) (*cluster, error) {
	s, err := testSetSetup(jobs, script)
	if err != nil {
		return nil, err
	}
	return launchSetup(cfg, byzantines, s)
}

// launchSetup is launchCluster over s, then s.after on every node.
func launchSetup(cfg *config.Config, byzantines []byzantineSpec, s nodeSetup) (*cluster, error) {
	c, err := launchCluster(cfg, byzantines, s.build)
	if err != nil {
		return nil, err
	}
	if s.after != nil {
		for _, nd := range c.nodes {
			if nd != nil {
				s.after(nd)
			}
		}
	}
	return c, nil
}

// msgLogDir is where launchCluster opens each node's message log
// (n<id>_log.txt, internal/node/msglog.go); empty means no message logs.
var msgLogDir string

// stopAfter is -stop-after: the run's time limit from its start (0: none).
var stopAfter time.Duration

// relayLaps is -relay-laps: the relay laps a client waits for after its broadcast (client.RequestWaitLaps).
var relayLaps int

// runStops is what -stop-after cut from the last runJobs: requests cancelled
// in flight and jobs never sent (a client driver's meta reports them).
var runStops struct{ cutOff, unsent int }

// launchCluster starts one node per cfg.Nodes entry, with the LLM client,
// validator and optional Ranker setup gives it, serves each over gRPC, connects
// the peers, dials a client connection to every node, and applies the
// byzantine behaviors.
func launchCluster(cfg *config.Config, byzantines []byzantineSpec,
	setup func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker)) (*cluster, error) {
	// A throwaway PKI for this in-process run: no key files, but the same
	// rule as a real deployment — every party verifies against it.
	reg, nodeKeys, clientKeys, err := pki.NewInMemory(cfg.NodeIDs(), cfg.PKI.TotalClients)
	if err != nil {
		return nil, fmt.Errorf("build PKI: %w", err)
	}

	c := &cluster{
		reg:        reg,
		nodes:      make([]*node.Node, cfg.Consensus.TotalNodes),
		servers:    make([]*grpc.Server, cfg.Consensus.TotalNodes),
		conns:      make([]*grpc.ClientConn, cfg.Consensus.TotalNodes),
		clients:    make([]pb.PBFTNodeClient, cfg.Consensus.TotalNodes),
		clientKeys: clientKeys,
	}
	c.tel = liveTel{c}

	for _, nodeCfg := range cfg.Nodes {
		nd, v, err := newBenchNode(cfg, nodeCfg, setup, nodeKeys[nodeCfg.ID], reg)
		if err != nil {
			return nil, err
		}
		c.validator = v // every node gets the same ranking function

		srv := grpc.NewServer(append(node.ServerOptions(), grpc.ChainUnaryInterceptor(nd.ServerInterceptor()))...) // the interceptor logs every RPC nd serves
		pb.RegisterPBFTNodeServer(srv, nd)

		lis, err := net.Listen("tcp", nodeCfg.Address)
		if err != nil {
			return nil, fmt.Errorf("listen %s: %w", nodeCfg.Address, err)
		}
		go func() {
			if err := srv.Serve(lis); err != nil && err != grpc.ErrServerStopped {
				log.Printf("serve error: %v", err)
			}
		}()
		c.nodes[nodeCfg.ID] = nd
		c.servers[nodeCfg.ID] = srv
	}

	time.Sleep(250 * time.Millisecond)

	for _, nd := range c.nodes {
		if err := nd.ConnectPeers(5, 200*time.Millisecond); err != nil {
			return nil, fmt.Errorf("connect peers: %w", err)
		}
	}

	for _, nodeCfg := range cfg.Nodes {
		conn, err := grpc.NewClient(nodeCfg.Address,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("dial node %d: %w", nodeCfg.ID, err)
		}
		c.conns[nodeCfg.ID] = conn
		c.clients[nodeCfg.ID] = pb.NewPBFTNodeClient(conn)
	}

	for _, b := range byzantines {
		c.nodes[b.nodeID].SetByzantineMode(b.behavior)
	}
	return c, nil
}

// newBenchNode builds one node the way setup says, signing with key under
// reg, with its message log, history and step trace opened; it returns the
// node and its validator.
func newBenchNode(cfg *config.Config, nodeCfg config.NodeConfig,
	setup func(nodeCfg config.NodeConfig) (llm.Client, validator.Validator, node.Ranker),
	key ed25519.PrivateKey, reg *pki.Registry) (*node.Node, validator.Validator, error) {
	llmClient, v, ranker := setup(nodeCfg)
	nd := node.New(nodeCfg.ID, cfg, llmClient, v, nil, key, reg)
	if ranker != nil {
		nd.SetRanker(ranker)
	}
	if msgLogDir != "" {
		if err := os.MkdirAll(msgLogDir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("create message log dir: %w", err)
		}
		if err := nd.OpenMessageLog(msgLogDir); err != nil {
			return nil, nil, err
		}
	}
	if err := openHistory(nd); err != nil {
		return nil, nil, err
	}
	return nd, v, nil
}

// crash takes each node in ids down for good: its server stops (every RPC to
// it fails at once) and the node closes (its own loops end), as the tests'
// testCluster.crash does. stop stays safe afterwards.
func (c *cluster) crash(ids []int32) {
	c.crashed = make(map[int32]bool, len(ids))
	for _, id := range ids {
		c.crashed[id] = true
		c.servers[id].Stop()
		c.nodes[id].Close()
		log.Printf("bench: node %d crashed (down for the whole run)", id)
	}
}

func (c *cluster) stop() {
	for _, nd := range c.nodes {
		if nd != nil {
			nd.Close()
		}
	}
	for _, conn := range c.conns {
		if conn != nil {
			conn.Close()
		}
	}
	for _, srv := range c.servers {
		if srv != nil {
			srv.GracefulStop()
		}
	}
	for _, nd := range c.nodes { // after the servers drain, so the logs keep the tail
		if nd != nil {
			nd.CloseMessageLog()
			nd.CloseSequenceHistory() // writes every sequence still pending
		}
	}
	node.FlushLog() // the node log is written asynchronously
}

// printSigChecks prints the signature checks every node ran per request, and
// the share that reuse of verified signatures skipped.
func printSigChecks(c *cluster, requests int) {
	checks, skipped, reply := c.tel.sigChecks()
	if requests == 0 || checks+skipped == 0 {
		return
	}
	fmt.Printf("  signature checks  : %.1f per request run, %.1f skipped (%.1f%% of %.1f)\n",
		float64(checks)/float64(requests), float64(skipped)/float64(requests),
		100*float64(skipped)/float64(checks+skipped), float64(checks+skipped)/float64(requests))
	// reply: the clients' (and relays') reply-proof checks, outside SigCheckStats
	fmt.Printf("                      + %.1f reply-proof checks per request (clients, relays) = %.1f run in all\n",
		float64(reply)/float64(requests), float64(checks+reply)/float64(requests))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// startCPUProfile starts a CPU profile into path (empty: none) and returns its stop.
func startCPUProfile(path string) func() {
	if path == "" {
		return func() {}
	}
	f, err := os.Create(path)
	if err != nil {
		log.Fatalf("bench: -cpuprofile: %v", err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		log.Fatalf("bench: -cpuprofile: %v", err)
	}
	return func() {
		pprof.StopCPUProfile()
		f.Close()
	}
}

// writeHeapProfile writes a heap profile into path (empty: none).
func writeHeapProfile(path string) {
	if path == "" {
		return
	}
	f, err := os.Create(path)
	if err != nil {
		log.Printf("bench: -memprofile: %v", err)
		return
	}
	defer f.Close()
	runtime.GC() // up-to-date live-heap figures
	if err := pprof.WriteHeapProfile(f); err != nil {
		log.Printf("bench: -memprofile: %v", err)
	}
}
