package main

// Distributed runs: each node and each client on its own machine
// (scripts/deploy). The same binary plays every part, chosen by -role:
//
//	node    one node (-id), built as the in-process bench builds it; on SIGTERM
//	        it writes its telemetry (node<id>.telemetry.json) and exits
//	client  the clients named by -clients, sending only their jobs, from -start-at
//	wait    waits until a node has the run's checkpoint epochs stable
//	merge   joins the client records with the nodes' telemetry into the run's
//	        JSONL and epochs file, as an in-process run writes them
//
// Every role takes the run's flags (-config, -testset/-suite, -mock,
// -byzantine*, -crash, pacing), so each one builds the same jobs.

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/pb"
	"murmuration/internal/pki"
	"murmuration/internal/runlog"
)

// Roles (-role).
const (
	roleLocal  = "local"  // the whole cluster and every client in this process
	roleNode   = "node"   // one node
	roleClient = "client" // some clients
	roleWait   = "wait"   // wait for the run's epochs
	roleMerge  = "merge"  // build the run's records from every machine's files
)

var (
	roleF      = flag.String("role", roleLocal, "local: cluster and clients in this process | node | client | wait | merge (distributed runs, see scripts/deploy)")
	nodeIDF    = flag.Int("id", -1, "-role node: this node's id")
	clientsF   = flag.String("clients", "", "-role client: the client indexes this driver runs, e.g. 0 or 0,4 (or 0+4)")
	startAtF   = flag.Int64("start-at", 0, "-role client: unix ms at which the run starts (every driver the same), so send times share one timeline; 0: now")
	dumpDirF   = flag.String("dump-dir", ".", "-role node: where it writes node<id>.telemetry.json and node<id>.ready")
	instancesF = flag.String("instances", "", "-role wait: glob of the client drivers' *.meta.json files (how many rounds each proposer ran)")
	rawDirF    = flag.String("raw", "", "-role merge: directory holding every machine's files (searched recursively)")
)

// roleArgs is what every role needs from main: the run as main built it.
type roleArgs struct {
	cfg        *config.Config
	jobs       []job
	setup      nodeSetup
	script     *mockScript
	byzantines []byzantineSpec
	byzRates   map[int32]*node.ByzantineConfig
	crashed    []int32
	pace       pacing
	batch      int
	timeout    time.Duration
	failover   bool
	quiet      bool
	out        string
	label      string // the runlog records' suite, for the epochs file
	memProfile string // -memprofile: -role node writes node<id>.heap.pprof (and, with -memprofile-every, node<id>.mem.tsv) into -dump-dir
}

// runRole runs a's role; main returns after it.
func runRole(a roleArgs) {
	var err error
	switch *roleF {
	case roleNode:
		err = runNode(a)
	case roleClient:
		err = runClients(a)
	case roleWait:
		err = runWait(a)
	case roleMerge:
		err = runMerge(a)
	default:
		err = fmt.Errorf("-role must be %s, %s, %s, %s or %s, got %q", roleLocal, roleNode, roleClient, roleWait, roleMerge, *roleF)
	}
	if err != nil {
		log.Fatalf("bench -role %s: %v", *roleF, err)
	}
}

// runStart is when the run starts: -start-at (slept until), else now.
func runStart() time.Time {
	if *startAtF == 0 {
		return time.Now()
	}
	t := time.UnixMilli(*startAtF)
	if d := time.Until(t); d > 0 {
		time.Sleep(d)
	} else {
		log.Printf("bench: -start-at was %v ago; sending late", -d)
	}
	return t
}

// buildByzMap tags each misbehaving node for the records: its -byzantine
// mode, its -byzantine-config rate, or "crashed".
func buildByzMap(byzantines []byzantineSpec, byzRates map[int32]*node.ByzantineConfig, crashed []int32) map[string]string {
	byzMap := map[string]string{}
	for _, b := range byzantines {
		byzMap[strconv.Itoa(int(b.nodeID))] = b.behavior
	}
	for id, b := range byzRates {
		byzMap[strconv.Itoa(int(id))] = "rate " + b.RateSpec()
	}
	for _, id := range crashed {
		byzMap[strconv.Itoa(int(id))] = "crashed"
	}
	return byzMap
}

// ─── -role node ──────────────────────────────────────────────────────────────

// runNode serves node -id until SIGTERM/SIGINT, then writes its telemetry.
func runNode(a roleArgs) error {
	id := int32(*nodeIDF)
	nodeCfg, err := a.cfg.NodeByID(id)
	if err != nil {
		return fmt.Errorf("-id: %w", err)
	}
	for _, c := range a.crashed {
		if c == id {
			return fmt.Errorf("node %d is in -crash: don't start it", id)
		}
	}
	reg, err := pki.Load(a.cfg.PKI.Dir, a.cfg.NodeIDs(), a.cfg.PKI.TotalClients)
	if err != nil {
		return fmt.Errorf("load PKI: %w", err)
	}
	key, err := pki.LoadNodeKey(a.cfg.PKI.Dir, id)
	if err != nil {
		return fmt.Errorf("load key: %w", err)
	}
	node.SetTelemetryCap(0) // keep every request's telemetry until the dump

	nd, _, err := newBenchNode(a.cfg, *nodeCfg, a.setup.build, key, reg)
	if err != nil {
		return err
	}
	if a.setup.after != nil {
		a.setup.after(nd)
	}
	for _, b := range a.byzantines {
		if b.nodeID == id {
			nd.SetByzantineMode(b.behavior)
		}
	}
	if b := a.byzRates[id]; b != nil {
		nd.SetByzantineConfig(b)
	}
	a.jobs, a.setup = nil, nodeSetup{} // built: the jobs' prompts and gold can go (the tables keep prompt digests)

	srv := grpc.NewServer(append(node.ServerOptions(), grpc.ChainUnaryInterceptor(nd.ServerInterceptor()))...) // the interceptor logs every RPC nd serves
	pb.RegisterPBFTNodeServer(srv, nd)
	lis, err := net.Listen("tcp", nodeCfg.Address)
	if err != nil {
		return fmt.Errorf("listen %s: %w", nodeCfg.Address, err)
	}
	go func() {
		if err := srv.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			log.Printf("serve: %v", err)
		}
	}()
	log.Printf("bench: node %d listening on %s", id, nodeCfg.Address)

	if err := os.MkdirAll(*dumpDirF, 0o755); err != nil {
		return err
	}
	ready := filepath.Join(*dumpDirF, fmt.Sprintf("node%d.ready", id))
	os.Remove(ready)
	go func() {
		if err := nd.ConnectPeers(60, time.Second); err != nil { // machines start staggered
			log.Fatalf("bench: node %d: connect peers: %v", id, err)
		}
		if err := os.WriteFile(ready, nil, 0o644); err != nil {
			log.Printf("bench: write %s: %v", ready, err)
		}
		log.Printf("bench: node %d: all peers connected", id)
	}()

	go writeNodeStatus(nd, filepath.Join(*dumpDirF, fmt.Sprintf("node%d.status", id))) // live counters a run script can poll

	var stopSampler func() = func() {}
	if a.memProfile != "" {
		stopSampler = startMemSampler(filepath.Join(*dumpDirF, fmt.Sprintf("node%d.mem.tsv", id)),
			func() string { return fmt.Sprintf("e%d", nd.StableEpochForTest()) })
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	sig := <-stop
	log.Printf("bench: node %d: %v — writing telemetry", id, sig)

	stopSampler()
	if a.memProfile != "" {
		writeHeapProfile(filepath.Join(*dumpDirF, fmt.Sprintf("node%d.heap.pprof", id)))
	}
	d, err := takeDump(nd)
	if err != nil {
		return err
	}
	d.MaxRSSBytes = maxRSSBytes()
	d.GC = readGCStat()
	path := dumpPath(*dumpDirF, id)
	if err := writeDump(path, d); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	log.Printf("bench: node %d: telemetry in %s (stable epoch %d, %d rounds led)", id, path, d.Stable, len(d.Rounds))
	nd.Close()
	stopWithin(srv, nodeDrainWait)
	nd.CloseMessageLog() // after the server drains, so the log keeps the tail
	nd.CloseSequenceHistory()
	node.FlushLog()
	return nil
}

// nodeDrainWait is how long a stopping node lets its open RPCs finish before it closes them.
const nodeDrainWait = 10 * time.Second

// stopWithin stops srv gracefully, or forcibly once d has passed with RPCs still open,
// so the node process always exits and frees its port for the next run.
func stopWithin(srv *grpc.Server, d time.Duration) {
	done := make(chan struct{})
	go func() { srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		log.Printf("bench: RPCs still open after %v — closing them", d)
		srv.Stop()
	}
}

// nodeStatusEvery is how often a node rewrites its status file;
// nodeStableSample how often it looks at its stable epoch (first_stable_ms's
// precision).
const (
	nodeStatusEvery  = 2 * time.Second
	nodeStableSample = 50 * time.Millisecond
)

// writeNodeStatus rewrites path every nodeStatusEvery with the node's live
// counters, one "key value" per line — for a run script watching a run
// (scripts/deploy/run_watched.sh):
// epoch_mismatches (messages refused for an epoch outside this node's
// window), stable_epoch, and first_stable_ms (unix ms its first epoch became
// stable here, 0 before). The file is replaced whole (written aside,
// renamed), never read half-written.
func writeNodeStatus(nd *node.Node, path string) {
	var firstStable int64 // unix ms the node first held a stable epoch, to nodeStableSample
	samples := int(nodeStatusEvery / nodeStableSample)
	for k := 1; ; k++ {
		time.Sleep(nodeStableSample)
		stable := nd.StableEpochForTest()
		if firstStable == 0 && stable > 0 {
			firstStable = time.Now().UnixMilli()
		}
		if k%samples != 0 {
			continue
		}
		var mismatches int64
		for _, c := range nd.EpochMismatches() {
			mismatches += c
		}
		body := fmt.Sprintf("epoch_mismatches %d\nstable_epoch %d\nfirst_stable_ms %d\n", mismatches, stable, firstStable)
		tmp := path + ".tmp"
		if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
			continue
		}
		os.Rename(tmp, path)
	}
}

// ─── -role client ────────────────────────────────────────────────────────────

// clientMeta is what a client driver writes beside its records
// (<out>.meta.json): what the wait and the merge need from it.
type clientMeta struct {
	Clients          []string      `json:"clients"`
	Instances        map[int]int   `json:"instances"`          // proposer → rounds it ran (runJobs' estimate)
	ReplyProofChecks uint64        `json:"reply_proof_checks"` // this driver's reply-proof checks
	StartMs          int64         `json:"start_ms"`           // the run's start, unix ms
	EndMs            int64         `json:"end_ms"`             // this driver's last reply, unix ms
	Pacing           string        `json:"pacing"`
	Timeouts         string        `json:"timeouts"`
	Jobs             int           `json:"jobs"`
	Wall             time.Duration `json:"wall_ns"`
	StopAfter        time.Duration `json:"stop_after_ns,omitempty"` // -stop-after: the run's time limit from StartMs
	CutOff           int           `json:"cut_off,omitempty"`       // requests cancelled in flight at the limit
	Unsent           int           `json:"unsent,omitempty"`        // jobs never sent: their turn came after the limit
}

// metaPath is the meta file beside a client driver's records.
func metaPath(out string) string { return strings.TrimSuffix(out, ".jsonl") + ".meta.json" }

// parseClientIndexes reads -clients: indexes separated by "," or "+".
func parseClientIndexes(spec string, cfg *config.Config) ([]int, error) {
	var out []int
	seen := map[int]bool{}
	for _, part := range strings.FieldsFunc(spec, func(r rune) bool { return r == ',' || r == '+' }) {
		i, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || i < 0 || i >= cfg.PKI.TotalClients || i >= len(cfg.Nodes) {
			return nil, fmt.Errorf("-clients: bad client index %q (0 ≤ i < %d)", part, min(cfg.PKI.TotalClients, len(cfg.Nodes)))
		}
		if !seen[i] {
			seen[i] = true
			out = append(out, i)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("-clients is required")
	}
	return out, nil
}

// runClients runs the jobs of the -clients clients against the cluster's
// nodes over the network, and writes their records (client side only: the
// merge adds the nodes' telemetry) and the meta file.
func runClients(a roleArgs) error {
	if a.out == "" {
		return fmt.Errorf("-out is required")
	}
	idx, err := parseClientIndexes(*clientsF, a.cfg)
	if err != nil {
		return err
	}
	reg, err := pki.Load(a.cfg.PKI.Dir, a.cfg.NodeIDs(), a.cfg.PKI.TotalClients)
	if err != nil {
		return fmt.Errorf("load PKI: %w", err)
	}
	keys := map[string]ed25519.PrivateKey{}
	var names []string
	for _, i := range idx {
		k, err := pki.LoadClientKey(a.cfg.PKI.Dir, i)
		if err != nil {
			return fmt.Errorf("load client key: %w", err)
		}
		keys[pki.ClientID(i)] = k
		names = append(names, pki.ClientID(i))
	}
	var jobs []job // this driver's, each keeping its index in the whole run
	for _, j := range a.jobs {
		if keys[j.client] != nil {
			jobs = append(jobs, j)
		}
	}
	if len(jobs) == 0 {
		return fmt.Errorf("no jobs for %s", strings.Join(names, ", "))
	}

	cl := &cluster{
		reg:        reg,
		validator:  a.setup.validator,
		conns:      make([]*grpc.ClientConn, a.cfg.Consensus.TotalNodes),
		clients:    make([]pb.PBFTNodeClient, a.cfg.Consensus.TotalNodes),
		clientKeys: keys,
		tel:        noTel{},
	}
	for _, nc := range a.cfg.Nodes {
		conn, err := grpc.NewClient(nc.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("dial node %d: %w", nc.ID, err)
		}
		cl.conns[nc.ID], cl.clients[nc.ID] = conn, pb.NewPBFTNodeClient(conn)
	}
	defer func() {
		for _, c := range cl.conns {
			if c != nil {
				c.Close()
			}
		}
	}()
	if err := cl.startClients(a.cfg, a.timeout, a.failover, a.quiet); err != nil {
		return err
	}
	fmt.Printf("  clients      = %s: %d of %d jobs (failover %v, %s, batch=%s)\n", strings.Join(names, ", "), len(jobs), len(a.jobs), a.failover, a.pace, batchLabel(a.batch))
	fmt.Printf("  timeouts     = %s\n\n", timeoutsLabel(a.cfg, a.timeout))

	writer, err := runlog.NewWriter(a.out)
	if err != nil {
		return fmt.Errorf("open -out %s: %w", a.out, err)
	}
	start := time.Now()
	if *startAtF != 0 {
		start = time.UnixMilli(*startAtF)
	}
	instances := runJobs(jobs, cl, a.cfg, buildByzMap(a.byzantines, a.byzRates, a.crashed), nil, writer, a.pace, a.batch, a.quiet)
	if err := writer.Close(); err != nil {
		return fmt.Errorf("close -out: %w", err)
	}
	m := clientMeta{Clients: names, Instances: instances, ReplyProofChecks: node.ReplyProofChecks(),
		StartMs: start.UnixMilli(), EndMs: time.Now().UnixMilli(), Pacing: a.pace.String(),
		Timeouts: timeoutsLabel(a.cfg, a.timeout), Jobs: len(jobs), Wall: time.Since(start),
		StopAfter: stopAfter, CutOff: runStops.cutOff, Unsent: runStops.unsent}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(metaPath(a.out), data, 0o644)
}

// ─── -role wait ──────────────────────────────────────────────────────────────

// epochTarget is how many epochs a run's rounds certify — one per full
// interval of each proposer — and how many proposers end with a partial
// interval (never certified).
func epochTarget(cfg *config.Config, perProposer map[int]int) (want uint64, partial int) {
	interval := cfg.Consensus.CheckpointInterval
	for _, k := range perProposer {
		if interval > 0 {
			want += uint64(k / interval)
			if k%interval != 0 {
				partial++
			}
		}
	}
	return want, partial
}

// readMetas reads every client driver's meta file matching glob.
func readMetas(paths []string) ([]clientMeta, error) {
	var out []clientMeta
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var m clientMeta
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		out = append(out, m)
	}
	return out, nil
}

// sumInstances adds up the drivers' rounds per proposer.
func sumInstances(metas []clientMeta) map[int]int {
	out := map[int]int{}
	for _, m := range metas {
		for p, k := range m.Instances {
			out[p] += k
		}
	}
	return out
}

// runWait polls the first live node for stable epochs (GetEpochRecord) until
// it has the run's, or none became stable for the longest instance deadline
// + an epoch timeout — the in-process waitEpochs' rule.
func runWait(a roleArgs) error {
	paths, err := filepath.Glob(*instancesF)
	if err != nil || len(paths) == 0 {
		return fmt.Errorf("-instances %q matches no file", *instancesF)
	}
	metas, err := readMetas(paths)
	if err != nil {
		return err
	}
	want, partial := epochTarget(a.cfg, sumInstances(metas))
	down := map[int32]bool{}
	for _, id := range a.crashed {
		down[id] = true
	}
	var observer *config.NodeConfig
	for i := range a.cfg.Nodes {
		if !down[a.cfg.Nodes[i].ID] {
			observer = &a.cfg.Nodes[i]
			break
		}
	}
	if observer == nil {
		return fmt.Errorf("every node is in -crash")
	}
	conn, err := grpc.NewClient(observer.Address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(node.MaxMessageBytes)))
	if err != nil {
		return err
	}
	defer conn.Close()
	nc := pb.NewPBFTNodeClient(conn)

	quiet := a.cfg.Consensus.MaxInstanceDeadline() + a.cfg.Consensus.EpochTimeout(a.cfg.Consensus.EpochWait())
	var limit time.Time // -stop-after: the wait ends with the run (zero: no limit)
	for _, m := range metas {
		if m.StopAfter > 0 {
			limit = time.UnixMilli(m.StartMs).Add(m.StopAfter)
		}
	}
	var last uint64 // the observer's latest stable epoch
	since := time.Now()
	for last < want && time.Since(since) < quiet && (limit.IsZero() || time.Now().Before(limit)) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		r, err := nc.GetEpochRecord(ctx, &pb.GetEpochRecordRequest{Latest: true})
		cancel()
		if chain := r.GetChain(); err == nil && len(chain) > 0 {
			if e := chain[len(chain)-1].GetRecord().GetEpoch(); e > last {
				last, since = e, time.Now()
			}
		}
		if last < want {
			time.Sleep(250 * time.Millisecond)
		}
	}
	fmt.Printf("  epochs       = node %d stable at %d of %d expected", observer.ID, last, want)
	if !limit.IsZero() && last < want && !time.Now().Before(limit) {
		fmt.Printf(" (stopped at the run's time limit)")
	}
	if partial > 0 {
		fmt.Printf(" (%d proposer(s) end with a partial interval, never certified)", partial)
	}
	fmt.Println()
	return nil
}

// ─── -role merge ─────────────────────────────────────────────────────────────

// runFiles finds a distributed run's files under dir: the node dumps, the
// client drivers' records and their meta files.
func runFiles(dir string) (dumps, records, metas []string, err error) {
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		name := d.Name()
		switch {
		case strings.HasSuffix(name, ".telemetry.json"), strings.HasSuffix(name, ".telemetry.json.gz"):
			dumps = append(dumps, p)
		case strings.HasSuffix(name, ".meta.json"):
			metas = append(metas, p)
		case strings.HasPrefix(name, "client-") && strings.HasSuffix(name, ".jsonl"):
			records = append(records, p)
		}
		return nil
	})
	sort.Strings(dumps)
	sort.Strings(records)
	sort.Strings(metas)
	return dumps, records, metas, err
}

// jobIndexByKey maps each job's request key (c, τc) to its index: τc from the
// test set, or — single-suite — its client's count of jobs so far, which is
// the τc the client signs it with (it reserves them in send order, from 1).
func jobIndexByKey(jobs []job) map[string]int {
	out := make(map[string]int, len(jobs))
	next := map[string]int64{}
	for i, j := range jobs {
		next[j.client]++
		ts := j.timestamp
		if ts == 0 {
			ts = next[j.client]
		}
		out[j.client+"/"+strconv.FormatInt(ts, 10)] = i
	}
	return out
}

// runMerge rebuilds every record as an in-process run writes it — the
// client's view from its driver's records, the rest from the nodes' dumps —
// writes -out and its epochs file, and prints the run's summary.
func runMerge(a roleArgs) error {
	if *rawDirF == "" || a.out == "" {
		return fmt.Errorf("-raw and -out are required")
	}
	dumpPaths, recPaths, metaPaths, err := runFiles(*rawDirF)
	if err != nil {
		return err
	}
	if len(recPaths) == 0 {
		return fmt.Errorf("no client records (client-*.jsonl) under %s", *rawDirF)
	}
	tel := fileTel{dumps: map[int32]*nodeDump{}}
	dumps := make([]*nodeDump, len(dumpPaths)) // decoded in parallel, one goroutine per dump
	errs := make([]error, len(dumpPaths))
	var wg sync.WaitGroup
	for i, p := range dumpPaths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dumps[i], errs[i] = readDump(p)
		}()
	}
	wg.Wait()
	for i, d := range dumps {
		if errs[i] != nil {
			return errs[i]
		}
		tel.dumps[d.Node] = d
	}
	metas, err := readMetas(metaPaths)
	if err != nil {
		return err
	}
	var runStartMs int64 // the run's start, unix ms: every driver's (-start-at), the earliest
	for _, m := range metas {
		tel.clientReply += m.ReplyProofChecks
		if runStartMs == 0 || m.StartMs > 0 && m.StartMs < runStartMs {
			runStartMs = m.StartMs
		}
	}
	cl := &cluster{tel: tel}
	byzMap := buildByzMap(a.byzantines, a.byzRates, a.crashed)

	// Every client record, in job order.
	byKey := jobIndexByKey(a.jobs)
	type entry struct {
		rec runlog.Round
		job int // index in a.jobs; -1: not one of this run's jobs
	}
	var entries []entry
	for _, p := range recPaths {
		recs, err := runlog.Read(p)
		if err != nil {
			return err
		}
		for _, r := range recs {
			i, ok := byKey[r.ClientID+"/"+strconv.FormatInt(r.Timestamp, 10)]
			if !ok {
				log.Printf("merge: %s: record %s/%d is not one of this run's jobs (same -testset/-suite/-n?)", p, r.ClientID, r.Timestamp)
				i = -1
			}
			entries = append(entries, entry{r, i})
		}
	}
	sort.SliceStable(entries, func(x, y int) bool { return entries[x].job < entries[y].job })

	writer, err := runlog.NewWriter(a.out)
	if err != nil {
		return fmt.Errorf("open -out %s: %w", a.out, err)
	}
	sum := newRunSummary()
	for _, e := range entries {
		c := e.rec // the client's view
		if e.job < 0 {
			if err := writer.Write(c); err != nil {
				return err
			}
			continue
		}
		j := a.jobs[e.job]
		key := c.ClientID + "/" + strconv.FormatInt(c.Timestamp, 10) // node.RequestKey
		judged := unscored(j)
		decisions, colluded, lies := byzDecisions(cl, a.byzRates, key)
		resp := &pb.ClientResponse{Success: c.Success, SeqNum: c.SeqNum, Answer: c.Answer}
		rec := buildRecord(j.ds, j.sample, key, resp, cl, c.ProposerID, a.cfg, byzMap, judged, c.TotalMs, c.TotalUs, j.reqType, j.mock)
		rec.TaskID, rec.ClientID, rec.Timestamp, rec.Category = c.TaskID, c.ClientID, c.Timestamp, c.Category
		rec.ByzDecisions, rec.ByzColluded, rec.ByzLies = decisions, colluded, lies
		rec.Success, rec.ClientRefused = c.Success, c.ClientRefused
		rec.DesignatedID, rec.ReplierID, rec.FailedOver = c.DesignatedID, c.ReplierID, c.FailedOver
		rec.DirectError, rec.DirectMs, rec.DirectUs, rec.SentAtMs = c.DirectError, c.DirectMs, c.DirectUs, c.SentAtMs
		rec.Stopped = c.Stopped
		var others []*node.RoundTelemetry // the other proposers' records, for the attempt log
		rec.Attempts, others = otherAttempts(cl, key, c.ProposerID)
		finishAttemptLog(&rec, others, runStartMs)
		if err := writer.Write(rec); err != nil {
			return err
		}
		sum.add(j, rec, c.Answer)
	}
	if err := writer.Close(); err != nil {
		return err
	}

	fmt.Printf("merge: %d records from %d client file(s), %d node dump(s) → %s\n", len(entries), len(recPaths), len(tel.dumps), a.out)
	sum.print(cl, a.byzRates, metas)
	instances := sumInstances(metas)
	want, partial := epochTarget(a.cfg, instances)
	if a.script != nil {
		printDumpReputation(a.cfg, tel, a.crashed, want, partial)
	}
	reportTelemetry(cl, a.cfg, a.out, a.label)
	return nil
}

// printDumpReputation is printMockReputation over a distributed run's dumps:
// the first live node's table, and every node not at its epoch.
func printDumpReputation(cfg *config.Config, tel fileTel, crashed []int32, want uint64, partial int) {
	down := map[int32]bool{}
	for _, id := range crashed {
		down[id] = true
	}
	var obs *nodeDump
	for _, id := range tel.ids() {
		if !down[id] {
			obs = tel.dumps[id]
			break
		}
	}
	if obs == nil {
		return
	}
	behind := map[int32]uint64{}
	for _, id := range tel.ids() {
		if d := tel.dumps[id]; !down[id] && d.Stable != obs.Stable {
			behind[id] = d.Stable
		}
	}
	lists := [][]string{obs.Penalties} // the observer's first, then every other live node's
	for _, id := range tel.ids() {
		if d := tel.dumps[id]; !down[id] && d != obs {
			lists = append(lists, d.Penalties)
		}
	}
	printReputationTable(cfg, obs.Stable, want, partial, behind, obs.epochState(), penaltyUnion(lists...))
}

// runSummary is the run summary runJobs prints, rebuilt from merged records.
type runSummary struct {
	total, success, decided, failedOver, failoverOK, refused int
	stopped                                                  int // cancelled at -stop-after
	lat                                                      map[string][]int64
	done                                                     []int64 // committed requests' completions (send + latency), ms
	metricSum                                                map[string]map[string]float64
	dsSuccess, dsDecided, catSuccess, catDecided             map[string]int
	datasets                                                 map[string]bool
	byz                                                      byzTally
	end                                                      int64 // latest sent_at + total, ms
}

func newRunSummary() *runSummary {
	return &runSummary{lat: map[string][]int64{}, metricSum: map[string]map[string]float64{},
		dsSuccess: map[string]int{}, dsDecided: map[string]int{}, catSuccess: map[string]int{}, catDecided: map[string]int{},
		datasets: map[string]bool{}, byz: byzTally{}}
}

// add counts one request: j its job, rec its merged record, answer the
// answer its client took (scored, as runJobs scores it).
func (s *runSummary) add(j job, rec runlog.Round, answer string) {
	s.total++
	s.decided++
	s.datasets[j.ds.Name()] = true
	s.dsDecided[j.ds.Name()]++
	s.catDecided[j.category]++
	s.byz.add(rec.ByzDecisions, rec.ByzColluded)
	s.end = max(s.end, rec.SentAtMs+rec.TotalMs)
	if rec.Stopped {
		s.stopped++
	}
	if rec.ClientRefused {
		s.refused++
	}
	if rec.FailedOver {
		s.failedOver++
		if rec.Success {
			s.failoverOK++
		}
	}
	if rec.Success {
		s.success++
		s.done = append(s.done, rec.SentAtMs+rec.TotalMs)
		s.dsSuccess[j.ds.Name()]++
		s.catSuccess[j.category]++
		var scores map[string]float64
		if j.mock != nil {
			scores = mockScores(answer, j.mock)
		} else {
			scores = j.ds.Score(answer, j.sample)
		}
		if s.metricSum[j.ds.Name()] == nil {
			s.metricSum[j.ds.Name()] = map[string]float64{}
		}
		for k, v := range scores {
			s.metricSum[j.ds.Name()][k] += v
		}
	}
	cases := []string{"all", "failed", "direct", "clean"}
	if rec.Success {
		cases[1] = "committed"
	}
	if rec.FailedOver {
		cases[2] = "failed over"
	}
	if attacked(rec.ByzDecisions, rec.ByzColluded) {
		cases[3] = "attacked"
	}
	for _, c := range cases {
		s.lat[c] = append(s.lat[c], rec.TotalMs)
	}
}

// print prints the summary as runJobs does, with the drivers' pacing and wall time.
func (s *runSummary) print(cl *cluster, byzRates map[int32]*node.ByzantineConfig, metas []clientMeta) {
	fmt.Println()
	fmt.Println("─── summary ──────────────────────────────────────────")
	fmt.Printf("  consensus_success : %d / %d  (%.1f%%)\n", s.success, s.decided, 100*safeRatio(s.success, s.decided))
	if s.failedOver > 0 {
		fmt.Printf("  failed_over       : %d / %d — direct attempt gave no verified reply, client broadcast; %d recovered\n",
			s.failedOver, s.total, s.failoverOK)
	}
	printLatencyCases(s.lat, len(byzRates) > 0)
	if s.refused > 0 {
		fmt.Printf("  client_refused    : %d — a direct reply claimed success but failed the client's proof check\n", s.refused)
	}
	var wall, limit time.Duration
	pacingLabel := ""
	unsent := 0
	for _, m := range metas {
		wall = max(wall, m.Wall)
		pacingLabel = m.Pacing
		limit = max(limit, m.StopAfter)
		unsent += m.Unsent
	}
	printStops(limit, s.stopped, unsent)
	if wall == 0 {
		wall = time.Duration(s.end) * time.Millisecond
	}
	fmt.Printf("  wall_time         : %.1fs  (%d client drivers, %s, %.2f samples/s)\n",
		wall.Seconds(), len(metas), pacingLabel, float64(s.total)/wall.Seconds())
	printSteady(s.done, len(s.lat["all"]))
	printSigChecks(cl, s.total)
	printNodeRSS(cl)
	printNodeGC(cl)
	s.byz.print(byzRates)
	if len(s.datasets) == 1 {
		for name := range s.datasets {
			printMetrics("  ", s.metricSum[name], s.success)
		}
		return
	}
	if len(s.catDecided) > 1 || s.catDecided[""] == 0 {
		fmt.Println("  by category:")
		for _, c := range sortedKeys(toFloat(s.catDecided)) {
			fmt.Printf("    %-22s : %d / %d  (%.1f%%)\n", c, s.catSuccess[c], s.catDecided[c], 100*safeRatio(s.catSuccess[c], s.catDecided[c]))
		}
	}
	fmt.Println("  by dataset:")
	for _, d := range sortedKeys(toFloat(s.dsDecided)) {
		fmt.Printf("    %-22s : %d / %d  (%.1f%%)\n", d, s.dsSuccess[d], s.dsDecided[d], 100*safeRatio(s.dsSuccess[d], s.dsDecided[d]))
		printMetrics("      ", s.metricSum[d], s.dsSuccess[d])
	}
}
