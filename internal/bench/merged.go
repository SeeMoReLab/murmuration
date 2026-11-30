package bench

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Helpers for the merged dataset files under
// datasets/{benchmark,unused}_datasets/<category>/<suite>.jsonl
// (scripts/merge_datasets.py): one JSONL per suite, every record in its
// upstream schema plus "_split" / "_subset" tags. Each loader also still reads
// the format it was first written for (its legacy branch), which is what the
// fixtures under internal/bench/testdata use.

// firstJSONKey reports how a JSON file starts: its first delimiter ('[' or
// '{') and, for an object, its first key. Loaders whose legacy format is one
// JSON document (SQuAD's {"version", "data"}, TriviaQA's {"Data", …},
// HotpotQA's [...]) use it to tell that from JSONL without reading the file.
func firstJSONKey(path string) (delim byte, key string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	tok, err := dec.Token()
	if err != nil {
		return 0, "", fmt.Errorf("%s: %w", path, err)
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return 0, "", fmt.Errorf("%s: does not start with a JSON object or array", path)
	}
	if d != '{' {
		return byte(d), "", nil
	}
	if tok, err = dec.Token(); err != nil {
		return '{', "", fmt.Errorf("%s: %w", path, err)
	}
	key, _ = tok.(string)
	return '{', key, nil
}

// maxTestBlockBytes bounds the hidden test data a merged-format code suite
// embeds in its prompt. The whole prompt goes to every node's LLM, test block
// included, and upstream test sets run to megabytes (EffiBench's largest is
// 6MB), so tests are kept in order until this budget is spent.
const maxTestBlockBytes = 6000

// fitTests keeps tests, in order, while their total length stays within
// budget. A test that would overflow is skipped rather than truncated (a cut
// assert is a syntax error), and later, smaller ones may still fit.
func fitTests(tests []string, budget int) []string {
	var out []string
	used := 0
	for _, t := range tests {
		if used+len(t) > budget {
			continue
		}
		out = append(out, t)
		used += len(t)
	}
	return out
}

// pyStr renders s as a Python string literal. Every escape strconv.Quote
// emits (\a \b \f \n \r \t \v \\ \" \xNN \uNNNN \UNNNNNNNN) means the same in
// a Python str literal.
func pyStr(s string) string { return strconv.Quote(s) }

// stdioInstruction is how a stdin/stdout problem is asked for. The Code
// validator runs candidate and tests as one script with no stdin, so a program
// that reads input at top level would crash before any test ran; a function
// from the whole input to the whole output can be called by the tests instead.
const stdioInstruction = "Write it as a Python function `solve(input_str: str) -> str` " +
	"that takes the whole standard input as one string and returns the whole standard output as one string. " +
	"Do not read from stdin, print, or call solve yourself."

// stdioTestBlock builds the hidden tests for a stdin/stdout problem from
// (input, expected output) pairs: solve(input) must match the expected output
// token by token (whitespace-insensitive, the usual judge rule). ok is false
// when no pair fits the budget.
func stdioTestBlock(pairs [][2]string) (block string, ok bool) {
	calls := make([]string, 0, len(pairs))
	for _, p := range pairs {
		calls = append(calls, fmt.Sprintf("_check(%s, %s)\n", pyStr(p[0]), pyStr(p[1])))
	}
	calls = fitTests(calls, maxTestBlockBytes)
	if len(calls) == 0 {
		return "", false
	}
	return "def _check(inp, out):\n" +
		"    got = solve(inp)\n" +
		"    assert isinstance(got, str), 'solve must return a str'\n" +
		"    assert got.split() == out.split(), 'wrong output'\n" +
		strings.Join(calls, ""), true
}

// leetCodePrelude is the test block's first part for LeetCode-style suites.
// LeetCode's Python runtime pre-imports these, and both upstream reference
// solutions and models write against that (inf, defaultdict, heapq, cache, …
// used without an import). Method bodies resolve such names when the tests
// call them, after this prelude has run, so it fixes those; an annotation like
// List[int] is resolved when the class is defined, before any test, which is
// why the prompts ask for the imports too. math is imported by name: `from
// math import *` would shadow the builtin three-argument pow.
const leetCodePrelude = "from typing import *\n" +
	"from collections import *\n" +
	"from itertools import *\n" +
	"from functools import *\n" +
	"from heapq import *\n" +
	"from bisect import *\n" +
	"from math import inf, floor, ceil, sqrt, isqrt, gcd, lcm, log, log2, log10, comb, perm, factorial\n" +
	"import collections, itertools, functools, heapq, bisect, math, re, string, operator, copy\n"

// acceptsAnyAnswer reports whether a judge problem statement allows several
// correct outputs ("print any of them", "in any order"). Such a problem needs
// a checker, not the exact token match stdioTestBlock does, so its correct
// solutions would fail.
func acceptsAnyAnswer(statement string) bool {
	s := strings.ToLower(statement)
	for _, p := range []string{"print any", "output any", "any of them", "any order", "if there are multiple", "if there are several", "any valid"} {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}

// hasHTMLEntity reports whether s still holds escaped HTML ("&lt;"). Some
// upstream judge tests were stored escaped and their expected outputs computed
// on the escaped text, so neither the raw nor the unescaped input is right.
func hasHTMLEntity(s string) bool {
	for _, e := range []string{"&lt;", "&gt;", "&amp;", "&quot;", "&#"} {
		if strings.Contains(s, e) {
			return true
		}
	}
	return false
}

// stringOrList decodes a field upstream files store either as one string or as
// a list of strings (Chatbot Arena's per-turn prompt/response). JSON nulls in
// a list become "".
func stringOrList(raw json.RawMessage) []string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var one string
	if json.Unmarshal(raw, &one) == nil {
		return []string{one}
	}
	var many []*string
	if json.Unmarshal(raw, &many) != nil {
		return nil
	}
	out := make([]string, len(many))
	for i, s := range many {
		if s != nil {
			out[i] = *s
		}
	}
	return out
}

// jsonScalar renders an id that upstream files store as a string in one
// release and a number in another ("HumanEval/113" vs 239). "" when absent.
func jsonScalar(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return strings.TrimSpace(string(raw))
}

// uniqueStrings drops repeats (and empties), keeping first-seen order — gold
// lists like SQuAD's carry one entry per annotator, mostly identical.
func uniqueStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	var out []string
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}
