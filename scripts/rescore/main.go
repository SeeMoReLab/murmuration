// Command rescore prints, for each JSONL item on stdin ({"a", "golds", "dataset"}), the two base checks the
// results use: strict (the suite's own scorer, bench.IsCorrect) and same (validator.SameAnswer against any gold).
// One line per item: "<strict> <same>". scripts/rescore/rescore.py adds the extended non-strict rules on top.
//
//	go run ./scripts/rescore < items.jsonl
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"

	"murmuration/internal/bench"
	"murmuration/internal/validator"
)

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	for sc.Scan() {
		var it struct {
			A       string   `json:"a"`
			Golds   []string `json:"golds"`
			Dataset string   `json:"dataset"`
		}
		if err := json.Unmarshal(sc.Bytes(), &it); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		ds, ok := bench.Get(it.Dataset)
		if !ok {
			fmt.Fprintln(os.Stderr, "unknown dataset", it.Dataset)
			os.Exit(1)
		}
		strict := bench.IsCorrect(ds.Score(it.A, bench.Sample{Gold: it.Golds}))
		same := false
		for _, g := range it.Golds {
			same = same || validator.SameAnswer(it.A, g, it.Dataset)
		}
		fmt.Println(strict, same)
	}
}
