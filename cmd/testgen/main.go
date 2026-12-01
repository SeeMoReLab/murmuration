// testgen builds a test set — the fixed list of tasks a run submits — from a
// test config that splits total_tasks by percentage across clients (and so
// nodes), application categories, and the datasets within each category. See
// internal/testset for the format and the rules; with base: <test set> it
// repeats an existing test set instead (e.g. the configs under
// paper_experiments/datasets/mock/).
//
// Usage:
//
//	go run ./cmd/testgen -test-config test_config.yaml
//	go run ./cmd/testgen -test-config test_config.yaml -out testset.jsonl
//
// Output is JSONL, one task per line: task_id, client_id, timestamp, node_id,
// category, type, dataset, sample_id, prompt, gold. A breakdown of the counts
// is printed to stdout.
//
// With mock_flag: true in the test config it also writes a mock-answer file
// (mock_output, default <output>.mock.jsonl): one row per task, in the same
// order, scripting what every node answers, the correct answer, and every
// node's selection or ranking (see testset.GenerateMock).
package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"

	"murmuration/internal/config"
	"murmuration/internal/testset"
)

func main() {
	var (
		specPath = flag.String("test-config", "", "path to the test config (required)")
		outPath  = flag.String("out", "", "output JSONL path (overrides the test config's output)")
		mockOut  = flag.String("mock-out", "", "mock-answer JSONL path (overrides the test config's mock_output; needs mock_flag: true)")
	)
	flag.Parse()
	if *specPath == "" {
		log.Fatal("testgen: -test-config is required")
	}

	spec, err := testset.LoadSpec(*specPath)
	if err != nil {
		log.Fatalf("testgen: %v", err)
	}
	if *outPath != "" {
		spec.Output = *outPath
	}
	if spec.Output == "" {
		log.Fatalf("testgen: no output path (set output: in %s or pass -out)", *specPath)
	}
	if spec.ClusterConfig == "" {
		log.Fatalf("testgen: %s has no cluster_config (needed to pair clients with nodes)", *specPath)
	}
	cfg, err := config.Load(spec.ClusterConfig)
	if err != nil {
		log.Fatalf("testgen: load cluster config: %v", err)
	}

	tasks, err := testset.Generate(spec, cfg.NodeIDs())
	if err != nil {
		log.Fatalf("testgen: %v", err)
	}
	if err := testset.WriteJSONL(spec.Output, tasks); err != nil {
		log.Fatalf("testgen: write %s: %v", spec.Output, err)
	}

	printSummary(tasks)
	fmt.Printf("\nwrote %d tasks to %s\n", len(tasks), spec.Output)

	if !spec.MockFlag {
		if *mockOut != "" {
			log.Fatalf("testgen: -mock-out given but %s has no mock_flag: true", *specPath)
		}
		return
	}
	if *mockOut != "" {
		spec.MockOutput = *mockOut
	}
	if spec.MockOutput == "" {
		spec.MockOutput = testset.MockOutputPath(spec.Output)
	}
	rows, err := testset.GenerateMock(spec, tasks, cfg.NodeIDs())
	if err != nil {
		log.Fatalf("testgen: %v", err)
	}
	if err := testset.WriteMockJSONL(spec.MockOutput, rows); err != nil {
		log.Fatalf("testgen: write %s: %v", spec.MockOutput, err)
	}
	printMockSummary(tasks, rows, cfg.NodeIDs())
	fmt.Printf("\nwrote %d mock rows to %s\n", len(rows), spec.MockOutput)
}

// printMockSummary prints how often each node's answer wins, per request
// type, and the answer sizes per category.
func printMockSummary(tasks []testset.Task, rows []testset.MockRow, nodeIDs []int32) {
	wins := map[string]map[int32]int{} // type → node → wins
	ofType := map[string]int{}
	type sizes struct{ min, max, sum, n int }
	bySize := map[string]*sizes{} // category → answer sizes
	for i, r := range rows {
		ofType[r.Type]++
		if r.Winner != nil {
			if wins[r.Type] == nil {
				wins[r.Type] = map[int32]int{}
			}
			wins[r.Type][*r.Winner]++
		}
		cat := tasks[i].Category
		if bySize[cat] == nil {
			bySize[cat] = &sizes{min: -1}
		}
		for _, a := range r.Answers {
			z := bySize[cat]
			if z.min < 0 || len(a) < z.min {
				z.min = len(a)
			}
			z.max = max(z.max, len(a))
			z.sum += len(a)
			z.n++
		}
	}

	fmt.Printf("\nmock winners (node: tasks)\n")
	for _, t := range []string{"selection", "ranking"} {
		if ofType[t] == 0 {
			continue
		}
		fmt.Printf("  %-10s", t)
		for _, id := range nodeIDs {
			fmt.Printf("  node %d: %4d (%5.1f%%)", id, wins[t][id], 100*float64(wins[t][id])/float64(ofType[t]))
		}
		fmt.Println()
	}
	fmt.Printf("\nmock answer bytes\n")
	cats := make([]string, 0, len(bySize))
	for c := range bySize {
		cats = append(cats, c)
	}
	sort.Strings(cats)
	for _, cat := range cats {
		z := bySize[cat]
		fmt.Printf("  %-22s min %6d  max %6d  mean %8.1f\n", cat, z.min, z.max, float64(z.sum)/float64(z.n))
	}
}

// printSummary prints counts per category, per dataset, and a client × category
// table, so the realized split can be checked against the config at a glance.
func printSummary(tasks []testset.Task) {
	total := len(tasks)
	byCat := map[string]int{}
	byDS := map[string]int{}      // "category/dataset"
	byClient := map[string]int{}  // client
	cell := map[[2]string]int{}   // (client, category)
	nodeOf := map[string]int32{}  // client → node
	typeOf := map[string]string{} // category → request type
	for _, t := range tasks {
		byCat[t.Category]++
		byDS[t.Category+"/"+t.Dataset]++
		byClient[t.ClientID]++
		cell[[2]string{t.ClientID, t.Category}]++
		nodeOf[t.ClientID] = t.NodeID
		typeOf[t.Category] = t.Type
	}
	pct := func(n, of int) string { return fmt.Sprintf("%6.2f%%", 100*float64(n)/float64(of)) }

	fmt.Printf("categories (of %d tasks)\n", total)
	for _, c := range keys(byCat) {
		fmt.Printf("  %-22s %6d  %s  type=%s\n", c, byCat[c], pct(byCat[c], total), typeOf[c])
		for _, d := range keys(byDS) {
			if cat, ds, _ := strings.Cut(d, "/"); cat == c {
				fmt.Printf("    %-20s %6d  %s of category\n", ds, byDS[d], pct(byDS[d], byCat[c]))
			}
		}
	}

	cats := keys(byCat)
	fmt.Printf("\nclients\n  %-10s %4s %6s %8s", "client", "node", "tasks", "share")
	for _, c := range cats {
		fmt.Printf(" %14s", c)
	}
	fmt.Println()
	for _, cl := range keys(byClient) {
		fmt.Printf("  %-10s %4d %6d %s", cl, nodeOf[cl], byClient[cl], pct(byClient[cl], total))
		for _, c := range cats {
			fmt.Printf(" %14d", cell[[2]string{cl, c}])
		}
		fmt.Println()
	}
}

func keys(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
