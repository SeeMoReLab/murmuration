#!/usr/bin/env python3
"""A longer test set for experiment 6.1 (a crash-silent node over a longer run), drawn from the p95-filtered
benchmark sets (../p95_filtered) as build_mix.py draws the 1000-task sets, with an equal share per benchmark
within each type. Frozen copy (datasets/reproduce/code/); reproduce.py runs it from
<work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix/.

  python3 -I datasets/final_LLM_run_datasets/benchmark_mix/build_long.py

  exp6.1_long_5000.jsonl   5000: 2500 verification (834 / 833 / 833), 1250 selection (313 / 313 / 312 / 312),
                           1250 ranking (625 / 625); clients 25 / 25 / 25 / 25 (1250 each)

No task repeats: every benchmark's share fits its p95 set (BigO-Bench, the smallest, has 528). 10000 tasks would
not fit (2500 selection needs 625 BigO-Bench tasks), so this is the largest set without repeats at 50 / 25 / 25.
Each benchmark's tasks are a random draw from its p95 set (random.Random("<SEED>/<benchmark>/long")); order as
build.py's interleave, client labels as build_mix.py's label_per_benchmark (each client gets every benchmark in
its share, spread through the run; τc per client down the file). Writes exp6.1_long_5000.jsonl and
manifest_long.json into this directory; the 1000-task sets and manifest.json are not touched.
"""
import json
import os
import random
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
SETS = os.path.dirname(HERE)
sys.path.insert(0, SETS)
sys.path.insert(0, HERE)
from build import SPLITS, interleave, shares  # noqa: E402
from build_mix import LABELS, P95, SEED, SOURCES, label_per_benchmark  # noqa: E402

TOTAL = 5000
MIX = {"verification": 2500, "selection": 1250, "ranking": 1250}
NAME = f"exp6.1_long_{TOTAL}"


def draw(kind, n):
    """n tasks of kind, an equal share per benchmark (shares), each benchmark's a seeded random draw from its
    p95 set; refuses a share larger than the set (no repeats)."""
    pools = {}
    for bench, name in sorted(SOURCES[kind].items()):
        with open(os.path.join(P95, name), encoding="utf-8") as f:
            rows = [{k: v for k, v in json.loads(line).items() if k not in LABELS} for line in f]
        if any(r["source_benchmark"] != bench or r["type"] != kind for r in rows):
            raise SystemExit(f"{name}: not all {kind} tasks of {bench}")
        pools[bench] = rows
    want = shares(n, {b: len(p) for b, p in pools.items()})
    if sum(want.values()) != n:
        raise SystemExit(f"{kind}: {n} tasks don't fit the p95 sets without repeats ({want})")
    return [t for b in sorted(pools) for t in random.Random(f"{SEED}/{b}/long").sample(pools[b], want[b])]


def main():
    tasks = []
    for kind in ("verification", "selection", "ranking"):
        tasks += draw(kind, MIX[kind])
    out = label_per_benchmark(interleave(tasks), SPLITS["exp1_default"])
    if len({(t["source_benchmark"], t["sample_id"]) for t in out}) != len(out):
        raise SystemExit("a task repeats")
    with open(os.path.join(HERE, NAME + ".jsonl"), "w", encoding="utf-8") as f:
        for t in out:
            f.write(json.dumps(t, ensure_ascii=False) + "\n")
    per_client = {}
    for t in out:
        per_client.setdefault(t["client_id"], Counter())[t["source_benchmark"]] += 1
    manifest = {"seed": SEED, "source": "datasets/final_LLM_run_datasets/p95_filtered",
                "labels": "label_per_benchmark", "sets": {NAME + ".jsonl": {
                    "tasks": len(out),
                    "types": dict(Counter(t["type"] for t in out)),
                    "source_benchmarks": dict(sorted(Counter(t["source_benchmark"] for t in out).items())),
                    "clients": dict(sorted(Counter(t["client_id"] for t in out).items())),
                    "client_benchmarks": {c: dict(sorted(per_client[c].items()))
                                          for c in sorted(per_client, key=lambda c: int(c.split("-")[1]))}}}}
    with open(os.path.join(HERE, "manifest_long.json"), "w") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")
    s = manifest["sets"][NAME + ".jsonl"]
    print(f"{NAME}.jsonl: {s['tasks']} tasks, {s['types']}, {s['source_benchmarks']}, clients {s['clients']}")


if __name__ == "__main__":
    main()
