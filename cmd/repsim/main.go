// repsim replays a run's reputation under other reputation values: it reads
// the certified epochs' totals (the `totals` field of `<out>.epochs.jsonl`)
// and recomputes every node's PR and SQ with the nodes' own formula
// (node.ReplayReputation), once with the run's values and once with the
// overrides. The totals don't depend on those values, so the replay is what
// the run would have ended with (except a ranking aggregation picking another
// winner under other weights, which is not modelled).
//
// Usage:
//
//	go run ./cmd/repsim -run experiments/runs/gcp/<run> -set solution_penalty_value=0.3
//	go run ./cmd/repsim -epochs out.epochs.jsonl -config cluster_config/config.yaml -set gamma=0.8 -window 20
//	go run ./cmd/repsim -run <dir> -sweep protocol_penalty_value=0.05,0.1,0.2,0.5
//	go run ./cmd/repsim -run <dir> -set mu=0.5 -trace scores.csv
//
// -run takes a run directory as scripts/deploy/run.sh writes it (its
// *.epochs.jsonl and config.yaml).
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"murmuration/internal/config"
	"murmuration/internal/node"
	"murmuration/internal/runlog"
)

// multi is a repeatable string flag.
type multi []string

func (m *multi) String() string     { return strings.Join(*m, " ") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

// keys maps each reputation key, as config.yaml names it, to its field.
func keys(r *config.ReputationConfig) map[string]*float64 {
	return map[string]*float64{
		"gamma": &r.Gamma, "delta": &r.Delta, "lambda": &r.Lambda, "mu": &r.Mu,
		"pr_floor": &r.PRFloor, "pr_ceiling": &r.PRCeiling, "sq_floor": &r.SQFloor, "sq_ceiling": &r.SQCeiling,
		"participation_value": &r.ParticipationValue, "solution_value": &r.SolutionValue,
		"protocol_penalty_value": &r.ProtocolPenaltyValue, "solution_penalty_value": &r.SolutionPenaltyValue,
	}
}

func keyNames() string {
	var r config.ReputationConfig
	var out []string
	for k := range keys(&r) {
		out = append(out, k)
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

func main() {
	run := flag.String("run", "", "run directory: its *.epochs.jsonl and config.yaml")
	epochsPath := flag.String("epochs", "", "epochs file (<out>.epochs.jsonl); overrides -run's")
	cfgPath := flag.String("config", "", "the run's cluster config; overrides -run's (default cluster_config/config.yaml without -run)")
	window := flag.Int("window", 0, "memory.window T to replay with (0: the config's)")
	trace := flag.String("trace", "", "write the overridden scores after every epoch to this CSV")
	var sets, sweeps multi
	flag.Var(&sets, "set", "key=value, repeatable; keys: "+keyNames())
	flag.Var(&sweeps, "sweep", "key=v1,v2,…: one replay per value (on top of -set), repeatable for a grid")
	flag.Parse()

	if *run != "" {
		if *epochsPath == "" {
			m, _ := filepath.Glob(filepath.Join(*run, "*.epochs.jsonl"))
			if len(m) != 1 {
				fail("%s: want one *.epochs.jsonl, found %d", *run, len(m))
			}
			*epochsPath = m[0]
		}
		if *cfgPath == "" {
			*cfgPath = filepath.Join(*run, "config.yaml")
		}
	}
	if *epochsPath == "" {
		fail("-run or -epochs is required")
	}
	if *cfgPath == "" {
		*cfgPath = filepath.Join("cluster_config", "config.yaml")
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fail("%v", err)
	}
	epochs, err := readTotals(*epochsPath)
	if err != nil {
		fail("%v", err)
	}
	baseWindow := cfg.Memory.Epochs()
	simWindow := baseWindow
	if *window > 0 {
		simWindow = *window
	}

	sim := cfg.Reputation
	for _, kv := range sets {
		k, v, err := parseSet(kv)
		if err != nil {
			fail("-set %s: %v", kv, err)
		}
		*keys(&sim)[k] = v
	}
	grid, err := parseSweeps(sweeps)
	if err != nil {
		fail("%v", err)
	}

	base, err := node.ReplayReputation(cfg.Reputation, baseWindow, epochs)
	if err != nil {
		fail("%v", err)
	}
	fams := node.ApplicationFamilies()
	fmt.Printf("%s: %d certified epochs, %d nodes\n", *epochsPath, len(epochs), len(base))
	printTotals(epochs, fams)

	if len(grid) == 0 {
		if err := sim.Validate(); err != nil {
			fail("%v", err)
		}
		out, err := node.ReplayReputation(sim, simWindow, epochs)
		if err != nil {
			fail("%v", err)
		}
		fmt.Printf("\nrun's values : %s, window %d\n", describe(cfg.Reputation), baseWindow)
		fmt.Printf("replayed with: %s, window %d\n\n", describe(sim), simWindow)
		printCompare(base, out, fams)
		if *trace != "" {
			if err := writeTrace(*trace, sim, simWindow, epochs, fams); err != nil {
				fail("%v", err)
			}
			fmt.Printf("\nper-epoch scores written to %s\n", *trace)
		}
		return
	}

	fmt.Printf("\nrun's values: %s, window %d\n\n", describe(cfg.Reputation), baseWindow)
	printSweepHeader(base, fams, len(grid[0]))
	printSweepRow(nil, base, fams, "run")
	for _, point := range grid {
		r := sim
		for _, a := range point {
			*keys(&r)[a.key] = a.val
		}
		if err := r.Validate(); err != nil {
			fail("%s: %v", label(point), err)
		}
		out, err := node.ReplayReputation(r, simWindow, epochs)
		if err != nil {
			fail("%v", err)
		}
		printSweepRow(point, out, fams, "")
	}
}

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "repsim: "+format+"\n", a...)
	os.Exit(2)
}

// readTotals reads every epoch's totals, in epoch order, refusing a gap or an
// epoch without totals (a run from before they were recorded).
func readTotals(path string) ([][]node.EpochTotals, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	byE := map[uint64][]runlog.EpochTotals{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		if len(strings.TrimSpace(sc.Text())) == 0 {
			continue
		}
		var e runlog.Epoch
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("%s: %v", path, err)
		}
		if len(e.Totals) == 0 {
			return nil, fmt.Errorf("%s: epoch %d has no totals (the run predates them; rerun it to replay)", path, e.Epoch)
		}
		byE[e.Epoch] = e.Totals
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	out := make([][]node.EpochTotals, 0, len(byE))
	for e := uint64(1); e <= uint64(len(byE)); e++ {
		t, ok := byE[e]
		if !ok {
			return nil, fmt.Errorf("%s: epoch %d is missing (%d epochs read)", path, e, len(byE))
		}
		var et []node.EpochTotals
		for _, x := range t {
			n := node.EpochTotals{Node: x.Node, P: x.P, XP: x.XP}
			for _, s := range x.SQ {
				n.SQ = append(n.SQ, node.FamilyTotals{Family: s.Family, S: s.S, X: s.X})
			}
			et = append(et, n)
		}
		out = append(out, et)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no epochs", path)
	}
	return out, nil
}

func parseSet(kv string) (string, float64, error) {
	k, v, ok := strings.Cut(kv, "=")
	if !ok {
		return "", 0, fmt.Errorf("want key=value")
	}
	var r config.ReputationConfig
	if _, ok := keys(&r)[k]; !ok {
		return "", 0, fmt.Errorf("unknown key %q (want one of %s)", k, keyNames())
	}
	x, err := strconv.ParseFloat(v, 64)
	return k, x, err
}

type assign struct {
	key string
	val float64
}

// parseSweeps is the grid of every -sweep's values (their cross product).
func parseSweeps(sweeps []string) ([][]assign, error) {
	grid := [][]assign{nil}
	if len(sweeps) == 0 {
		return nil, nil
	}
	for _, s := range sweeps {
		k, vs, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("-sweep %s: want key=v1,v2,…", s)
		}
		var vals []float64
		for _, v := range strings.Split(vs, ",") {
			_, x, err := parseSet(k + "=" + v)
			if err != nil {
				return nil, fmt.Errorf("-sweep %s: %v", s, err)
			}
			vals = append(vals, x)
		}
		var next [][]assign
		for _, g := range grid {
			for _, x := range vals {
				next = append(next, append(append([]assign(nil), g...), assign{k, x}))
			}
		}
		grid = next
	}
	return grid, nil
}

func label(point []assign) string {
	var b []string
	for _, a := range point {
		b = append(b, fmt.Sprintf("%s=%g", a.key, a.val))
	}
	return strings.Join(b, " ")
}

func describe(r config.ReputationConfig) string {
	return fmt.Sprintf("γ=%g δ=%g λ=%g μ=%g, p=%g s=%g X_P=%g X_S=%g, PR∈[%g,%g] SQ∈[%g,%g]",
		r.Gamma, r.Delta, r.Lambda, r.Mu, r.ParticipationValue, r.SolutionValue,
		r.ProtocolPenaltyValue, r.SolutionPenaltyValue, r.PRFloor, r.PRCeiling, r.SQFloor, r.SQCeiling)
}

// printTotals is each node's units summed over every epoch: what the values weigh.
func printTotals(epochs [][]node.EpochTotals, fams []string) {
	type sum struct {
		p, xp float64
		s, x  map[string]float64
	}
	by := map[int32]*sum{}
	var ids []int32
	for _, tot := range epochs {
		for _, t := range tot {
			u := by[t.Node]
			if u == nil {
				u = &sum{s: map[string]float64{}, x: map[string]float64{}}
				by[t.Node] = u
				ids = append(ids, t.Node)
			}
			u.p += t.P
			u.xp += t.XP
			for _, f := range t.SQ {
				u.s[f.Family] += f.S
				u.x[f.Family] += f.X
			}
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	fmt.Printf("\nunits over the run (participation P, PR penalties X_P; per family solution S / SQ penalties X_S):\n")
	fmt.Printf("  %-5s %9s %5s", "node", "P", "X_P")
	for _, f := range fams {
		fmt.Printf("  %18s", f+" S / X_S")
	}
	fmt.Println()
	for _, id := range ids {
		u := by[id]
		fmt.Printf("  %-5d %9.0f %5.0f", id, u.p, u.xp)
		for _, f := range fams {
			fmt.Printf("  %18s", fmt.Sprintf("%.2f / %.0f", u.s[f], u.x[f]))
		}
		fmt.Println()
	}
}

// printCompare is each node's PR, SQ per family and R per family, run → replay.
func printCompare(base, out []node.ReplayedScore, fams []string) {
	fmt.Printf("  %-5s %17s", "node", "PR")
	for _, f := range fams {
		fmt.Printf("  %17s", "SQ "+f)
	}
	for _, f := range fams {
		fmt.Printf("  %17s", "R "+f)
	}
	fmt.Println()
	for i, b := range base {
		o := out[i]
		fmt.Printf("  %-5d %17s", b.Node, arrow(b.PR, o.PR))
		for _, f := range fams {
			fmt.Printf("  %17s", arrow(b.SQ[f], o.SQ[f]))
		}
		for _, f := range fams {
			fmt.Printf("  %17s", arrow(b.PR+b.SQ[f], o.PR+o.SQ[f]))
		}
		fmt.Println()
	}
}

func arrow(a, b float64) string { return fmt.Sprintf("%.4f → %.4f", a, b) }

func printSweepHeader(base []node.ReplayedScore, fams []string, nkeys int) {
	fmt.Printf("  %-40s", "values")
	for _, b := range base {
		fmt.Printf("  %8s", fmt.Sprintf("PR n%d", b.Node))
	}
	for _, f := range fams {
		for _, b := range base {
			fmt.Printf("  %8s", fmt.Sprintf("SQ%c n%d", f[0], b.Node))
		}
	}
	fmt.Println()
}

func printSweepRow(point []assign, out []node.ReplayedScore, fams []string, name string) {
	if name == "" {
		name = label(point)
	}
	fmt.Printf("  %-40s", name)
	for _, o := range out {
		fmt.Printf("  %8.4f", o.PR)
	}
	for _, f := range fams {
		for _, o := range out {
			fmt.Printf("  %8.4f", o.SQ[f])
		}
	}
	fmt.Println()
}

// writeTrace writes, after each epoch, every node's PR and SQ per family
// under r: one row per (epoch, node).
func writeTrace(path string, r config.ReputationConfig, window int, epochs [][]node.EpochTotals, fams []string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	fmt.Fprintf(w, "epoch,node,pr")
	for _, fam := range fams {
		fmt.Fprintf(w, ",sq_%s", fam)
	}
	fmt.Fprintln(w)
	for e := 1; e <= len(epochs); e++ {
		out, err := node.ReplayReputation(r, window, epochs[:e])
		if err != nil {
			f.Close()
			return err
		}
		for _, o := range out {
			fmt.Fprintf(w, "%d,%d,%.6f", e, o.Node, o.PR)
			for _, fam := range fams {
				fmt.Fprintf(w, ",%.6f", o.SQ[fam])
			}
			fmt.Fprintln(w)
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
