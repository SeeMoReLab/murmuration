#!/usr/bin/env python3
"""Build the filtered selection set: datasets/efficiency_filtered/prompts.jsonl (+ manifest.json).

Frozen copy (datasets/reproduce/code/); reproduce.py copies it to <work_dir>/llmbft/LLM_api_check/, and
build_benchmark_all.py uses its prompt cuts.

From datasets/efficiency/prompts.jsonl it keeps, per benchmark, the slices whose answers were short and
seldom ran to max_tokens on Qwen3-30B-A3B, thinking off (Nov 7 burst run):
  coffe      function-level tasks (MBPP, HumanEval) and APPS programs, not code_contests (14% ran to max_tokens)
  bigobench  time subset, problem A only (B to D: 5-27%; the space subset: 6-16%; AtCoder / AOJ: 6-12%)
  mercury    Easy problems
  effibench  all (no difficulty tag)
No problem twice: the benchmarks take theirs in that order, each skipping a prompt whose problem (a LeetCode
or Codeforces problem name; mercury and effibench share ~700 problems) or text one taken before poses.
At most --per-benchmark (500) prompts of each, its first ones in file order.

Every prompt loses the Goal paragraph's detail (asymptotic order, shortest code, hidden tests) and the
trace-by-hand sentence; "Goal: give the most efficient correct solution." and "Respond with only the code"
stay. Rows keep their id, source and test cases, so results map back to the original prompts.

  python3 -I LLM_api_check/build_selection_set.py [--per-benchmark 500]
"""
import argparse
import json
import os
import re
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_FILE = os.path.join(ROOT, "datasets", "efficiency", "prompts.jsonl")
OUT_DIR = os.path.join(ROOT, "datasets", "efficiency_filtered")

BENCHMARKS = ["coffe", "bigobench", "mercury", "effibench"]  # order of taking: mercury before effibench
KEEP = {
    "coffe": lambda src: src.get("subset") == "function_level" or src.get("origin") == "codeparrot/apps",
    "bigobench": lambda src: src.get("subset") == "time" and re.match(r"\d+_A\d*\.", src.get("problem_name") or ""),
    "mercury": lambda src: src.get("difficulty") == "Easy",
}
KEEP_TEXT = {
    "coffe": "function_level, or origin codeparrot/apps",
    "bigobench": "subset time, problem A (A, A1, ...)",
    "mercury": "difficulty Easy",
    "effibench": "all",
}

# The Goal paragraph's detail, and the instruction to trace the code by hand (02_selection_tasks.ipynb).
GOAL_DETAIL = re.compile(r"Minimize the asymptotic time complexity first,\s+then memory\.\s+Among equally efficient "
                         r"solutions,\s+give the shortest code \(counted in UTF-8 bytes,\s+comments excluded\)\.\s+"
                         r"Your code will be judged on hidden test cases that are not shown here,\s+including large "
                         r"and edge-case\s+inputs\.\s+")
TRACE_SENTENCE = re.compile(r"Before answering, trace your code by hand on the examples given above \(if any\) "
                            r"and on edge cases you construct yourself(?: \([^)]*\))?, and fix any failure\. ")


def flat_text(text):
    """A prompt's text for comparing two prompts: lower-case letters and digits only."""
    return re.sub(r"[^a-z0-9]", "", text.lower())


def problem_key(src):
    """The problem a prompt poses: a LeetCode problem's name (mercury's slug, effibench's task name), a
    Codeforces problem's (bigobench); None for coffe, where only the same text counts as the same problem."""
    bench = src["benchmark"]
    if bench == "mercury":
        return "leetcode:" + flat_text(src.get("benchmark_id") or "")
    if bench == "effibench":
        return "leetcode:" + flat_text(src.get("task_name") or "")
    if bench == "bigobench":
        return "codeforces:" + flat_text(src.get("problem_name") or "")
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--per-benchmark", type=int, default=500, help="prompts at most from each benchmark")
    args = ap.parse_args()

    rows = {bench: [] for bench in BENCHMARKS}
    seen = Counter()
    with open(SRC_FILE) as f:
        for line in f:
            m = re.match(r'\{"id": "([^"]+)-\d+"', line)
            bench = m.group(1) if m else json.loads(line)["source"]["benchmark"]
            if bench not in rows:
                continue
            seen[bench] += 1
            row = json.loads(line)
            if KEEP.get(bench, lambda src: True)(row["source"]):
                row["prompt"] = TRACE_SENTENCE.sub("", GOAL_DETAIL.sub("", row["prompt"]))
                rows[bench].append(row)

    out, keys, texts, repeats = [], set(), set(), Counter()
    for bench in BENCHMARKS:
        n = 0
        for row in rows[bench]:
            if n == args.per_benchmark:
                break
            key, text = problem_key(row["source"]), flat_text(row["prompt"])
            if text in texts or (key and key in keys):
                repeats[bench] += 1
                continue
            texts.add(text)
            if key:
                keys.add(key)
            out.append(row)
            n += 1

    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "prompts.jsonl"), "w") as f:
        for row in out:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    taken = Counter(row["source"]["benchmark"] for row in out)
    manifest = {
        "source": os.path.relpath(SRC_FILE, ROOT),
        "per_benchmark": args.per_benchmark,
        "kept": KEEP_TEXT,
        "removed_from_prompts": ["the Goal paragraph's detail (asymptotic order, shortest code, hidden tests)",
                                 "the trace-by-hand sentence"],
        "benchmarks": {b: {"in_source": seen[b], "kept_by_filter": len(rows[b]),
                           "skipped_as_repeats": repeats[b], "written": taken[b]} for b in BENCHMARKS},
        "total": len(out),
    }
    with open(os.path.join(OUT_DIR, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")
    print(f"{len(out)} prompts -> {os.path.relpath(OUT_DIR, ROOT)}/prompts.jsonl:",
          ", ".join(f"{b} {taken[b]}" for b in BENCHMARKS))


if __name__ == "__main__":
    main()
