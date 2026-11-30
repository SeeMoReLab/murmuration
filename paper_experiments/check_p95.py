#!/usr/bin/env python3
"""Recompute the p95 cut of Section 7.2 from the Table 1 runs and compare it with the recorded one.

For each of the 9 Table 1 runs (paper_experiments/run_results/table1/<test set>.jsonl, one record per request),
the p95 of the end-to-end latency (total_ms, linear interpolation between ranks) is computed over every request,
and every task above it is removed. The removed tasks must be exactly the ones
paper_experiments/datasets/llm/p95_filtered/manifest.json lists, the list datasets/reproduce replays to build
the p95-filtered test sets.

  python3 paper_experiments/check_p95.py
"""
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = os.path.join(HERE, "run_results", "table1")
MANIFEST = os.path.join(HERE, "datasets", "llm", "p95_filtered", "manifest.json")


def percentile(xs, p):
    xs = sorted(xs)
    k = (len(xs) - 1) * p / 100
    f = math.floor(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def main():
    manifest = json.load(open(MANIFEST))
    bad = 0
    for name in sorted(os.listdir(RUNS)):
        if not name.endswith(".jsonl"):
            continue
        recs = [json.loads(line) for line in open(os.path.join(RUNS, name))]
        p95 = percentile([r["total_ms"] for r in recs], 95)
        removed = sorted(r["task_id"] for r in recs if r["total_ms"] > p95)
        entry = [v for v in manifest.values() if v["from"].endswith("/" + name)]
        if len(entry) != 1:
            print(f"{name}: no manifest entry")
            bad += 1
            continue
        want = sorted(t["task_id"] for t in entry[0]["removed"])
        ok = removed == want and round(p95 / 1000, 2) == entry[0]["p95_s"]
        bad += not ok
        print(f"{'OK     ' if ok else 'DIFFERS'} {name}: p95 {p95 / 1000:.2f} s, {len(removed)} of {len(recs)} tasks removed")
    print("every cut matches the manifest" if bad == 0 else f"{bad} cut(s) differ")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
