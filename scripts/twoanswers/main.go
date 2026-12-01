// Command twoanswers asks one node's LLM the equivocation prompt (llm.TwoAnswersPrompt) on a few verification
// tasks and prints both lines beside the gold: whether line 1 is right and line 2 wrong, as 6.3 assumes.
//
//	go run ./scripts/twoanswers -config cluster_config/config.llm.n4.yaml -node 3
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"murmuration/internal/config"
	"murmuration/internal/llm"
	"murmuration/internal/validator"
)

func main() {
	cfgPath := flag.String("config", "cluster_config/config.llm.n4.yaml", "cluster config")
	nodeID := flag.Int("node", 3, "node whose LLM to ask")
	set := flag.String("set", "datasets/final_LLM_run_datasets/benchmark_mix/exp1_default.jsonl", "test set")
	ids := flag.String("samples", "gsm8k_platinum-000419,squad-003921,gsm8k_platinum-000283,math-000321,math-004508", "sample ids (the 6.3 equivocation tasks)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fail(err)
	}
	var nc *config.NodeConfig
	for i := range cfg.Nodes {
		if int(cfg.Nodes[i].ID) == *nodeID {
			nc = &cfg.Nodes[i]
		}
	}
	if nc == nil {
		fail(fmt.Errorf("node %d not in %s", *nodeID, *cfgPath))
	}
	client, err := llm.ForNode(*nc, config.ModeVerification)
	if err != nil {
		fail(err)
	}

	want := map[string]bool{}
	for _, s := range strings.Split(*ids, ",") {
		want[strings.TrimSpace(s)] = true
	}
	f, err := os.Open(*set)
	if err != nil {
		fail(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	for sc.Scan() {
		var t struct {
			SampleID string   `json:"sample_id"`
			Dataset  string   `json:"dataset"`
			Type     string   `json:"type"`
			Prompt   string   `json:"prompt"`
			Gold     []string `json:"gold"`
		}
		if json.Unmarshal(sc.Bytes(), &t) != nil || t.Type != "verification" || !want[t.SampleID] {
			continue
		}
		delete(want, t.SampleID)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		start := time.Now()
		reply, err := client.Generate(ctx, llm.TwoAnswersPrompt(t.Prompt))
		cancel()
		fmt.Printf("=== %s (%s), gold %q, %.1f s\n", t.SampleID, t.Dataset, t.Gold, time.Since(start).Seconds())
		if err != nil {
			fmt.Println("  error:", err)
			continue
		}
		fmt.Printf("  raw reply: %q\n", reply)
		first, second, ok := llm.SplitTwoAnswers(reply)
		if !ok {
			fmt.Println("  not two lines: proposed as is, no conflicting ACCEPT")
			continue
		}
		fmt.Printf("  line 1 (proposal):          %q  correct=%v\n", first, matches(first, t.Gold, t.Dataset))
		fmt.Printf("  line 2 (conflicting ACCEPT): %q  correct=%v\n", second, matches(second, t.Gold, t.Dataset))
	}
	for s := range want {
		fmt.Println("not found in the test set:", s)
	}
}

func matches(a string, golds []string, dataset string) bool {
	for _, g := range golds {
		if validator.SameAnswer(a, g, dataset) {
			return true
		}
	}
	return false
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
