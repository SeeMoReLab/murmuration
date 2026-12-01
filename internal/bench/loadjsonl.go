package bench

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// Line buffer: start at 1MB and allow growth to 64MB. bufio's 64KB default
// fails on long reasoning traces and code samples as a truncated-JSON parse
// error, which names nothing useful. The max used to be 16MB (1 << 24);
// a merged code-benchmark file had lines up to ~34MB (stress
// inputs), and a line over the max fails as "token too long", which names
// nothing useful either. The buffer only grows to the longest line read.
const (
	scanBufInit = 1 << 20
	scanBufMax  = 1 << 26
)

// errSkipSample lets a converter drop a line without failing the load — for
// fixtures that legitimately contain records a suite cannot use.
var errSkipSample = fmt.Errorf("skip sample")

// loadJSONL reads a JSONL file, decodes each non-blank line into a fresh T, and
// lets convert turn it into a Sample. It stops once limit samples are collected
// (limit <= 0 reads everything), and returns errSkipSample-flagged lines as
// skipped rather than fatal.
//
// Every suite's Load is this same scan-decode-convert loop, so it lives here
// once: the boilerplate was 24 near-identical copies, which is 24 places for a
// buffer size or an off-by-one in the error line number to drift.
//
// suite only appears in error messages, so a bad line reports which dataset and
// which line number (1-based, counting blanks, so it matches an editor).
//
// convert receives the 0-based *line* index, not the output index: sample IDs
// are built from it and appear in benchmark JSONL, so they must stay tied to
// file position even when a line is blank or skipped.
//
// Each line's "_split" / "_subset" tags (the merged files') land in the
// Sample's Split / Subset unless convert set them itself. They are decoded
// separately from T so no suite's record type has to declare them.
func loadJSONL[T any](suite, path string, limit int, convert func(i int, rec T) (Sample, error)) ([]Sample, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", suite, err)
	}
	defer f.Close()

	var out []Sample
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, scanBufInit), scanBufMax)
	for line := 0; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var rec T
		if err := json.Unmarshal([]byte(text), &rec); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", suite, line+1, err)
		}
		s, err := convert(line, rec)
		if err != nil {
			if err == errSkipSample {
				continue
			}
			return nil, fmt.Errorf("%s line %d: %w", suite, line+1, err)
		}
		var meta struct {
			Split  any `json:"_split"`
			Subset any `json:"_subset"`
		}
		if err := json.Unmarshal([]byte(text), &meta); err == nil {
			if s.Split == "" && meta.Split != nil {
				s.Split = fmt.Sprint(meta.Split)
			}
			if s.Subset == "" && meta.Subset != nil {
				s.Subset = fmt.Sprint(meta.Subset)
			}
		}
		out = append(out, s)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", suite, err)
	}
	return out, nil
}
