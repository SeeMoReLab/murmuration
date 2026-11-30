#!/usr/bin/env python3
"""The experiments' test sets drawn from the p95-filtered benchmark sets (../p95_filtered), an equal share per
benchmark within each type. Frozen copy (datasets/reproduce/code/); reproduce.py runs it from
<work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix/.

  python3 -I datasets/final_LLM_run_datasets/benchmark_mix/build_mix.py

  exp2.1_verification.jsonl       1000 verification: GSM8K-Platinum, MATH Level 1–3, squad — 334 / 333 / 333
  exp2.2_selection.jsonl          1000 selection: BigO-Bench, COFFE, EffiBench, Mercury — 250 each
  exp2.3_ranking.jsonl            1000 ranking: mt_bench_101, soda_eval — 500 each
  exp1_default.jsonl              1000: 500 verification (167 / 167 / 166), 250 selection (63 / 63 / 62 / 62),
                                  250 ranking (125 / 125); clients 25 / 25 / 25 / 25 (also experiments 4.1, 5, 6)
  exp3.1_load_40-20-20-20.jsonl … exp3.3_load_100-0-0-0.jsonl   exp1's tasks in exp1's order, other client splits
  exp4.2_n7.jsonl, exp4.3_n10.jsonl, exp4.4_n13.jsonl            exp1's tasks, 7 / 10 / 13 clients, equal shares

Each benchmark's tasks are a random draw from its p95 set (random.Random("<SEED>/<benchmark>"), its first 2.x
count); exp1 takes the first rows of the same draw, so every exp1 task is in experiment 2's set of its type.
Equal shares by build.py's shares(): a remainder goes to the earlier benchmark (names in sorted order). The
tasks keep their prompt, gold and dataset as the benchmark set has them (build.py's task rules). Order as
build.py's interleave (each type, and each benchmark within it, spread evenly through the run). Client labels by
label_per_benchmark: each client gets each type in its share (build.py's per_type_counts), and within a type
every benchmark in that share too — dealt over each benchmark's tasks in turn, so client i's tasks of a
benchmark are spread through the run; τc per client down the file. Writes only into this directory.

  python3 -I …/build_mix.py --v1

writes the first version instead, into ../benchmark_mix_v1 (the sets earlier runs used): the same tasks in the same order, labelled by build.py's label(), which deals each type's
clients over the type's tasks as a whole. With the benchmarks interleaved, that put each client on one
selection and one ranking benchmark (4 selection benchmarks and 4 clients, 2 ranking benchmarks: the two
patterns repeat together).
"""
import json
import os
import random
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
SETS = os.path.dirname(HERE)
P95 = os.path.join(SETS, "p95_filtered")
sys.path.insert(0, SETS)
import build  # noqa: E402
from build import SCALING, SPLITS, interleave, label, per_type_counts, shares, spread  # noqa: E402

SEED = 67  # every draw: random.Random(f"{SEED}/{benchmark}")
if build.SEED != SEED:
    raise SystemExit(f"build.py's SEED is {build.SEED}, not {SEED}")
TOTAL = 1000
DEFAULT_MIX = {"verification": 500, "selection": 250, "ranking": 250}
# type → benchmark (source_benchmark) → its p95 set
SOURCES = {
    "verification": {"gsm8k_platinum": "exp2.1_gsm8k_platinum_test_p95_950.jsonl",
                     "math": "exp2.1_math_level1-3_test_p95_950.jsonl",
                     "squad": "exp2.1_squad_validation_p95_950.jsonl"},
    "selection": {"bigobench": "exp2.2_bigobench_test_p95_528.jsonl",
                  "coffe": "exp2.2_coffe_all_p95_718.jsonl",
                  "effibench": "exp2.2_effibench_train_p95_950.jsonl",
                  "mercury": "exp2.2_mercury_train-eval_p95_950.jsonl"},
    "ranking": {"mt_bench_101": "exp2.3_mt_bench_101_all_p95_950.jsonl",
                "soda_eval": "exp2.3_soda_eval_test_p95_950.jsonl"},
}
EXP2 = {"verification": "exp2.1_verification", "selection": "exp2.2_selection", "ranking": "exp2.3_ranking"}
LABELS = ("task_id", "client_id", "timestamp", "node_id")  # set again by label()


def draws(kind):
    """benchmark → its tasks in draw order, as many as experiment 2 takes of it."""
    pools = {}
    for bench, name in sorted(SOURCES[kind].items()):
        with open(os.path.join(P95, name), encoding="utf-8") as f:
            rows = [{k: v for k, v in json.loads(line).items() if k not in LABELS} for line in f]
        if any(r["source_benchmark"] != bench or r["type"] != kind for r in rows):
            raise SystemExit(f"{name}: not all {kind} tasks of {bench}")
        pools[bench] = rows
    want = shares(TOTAL, {b: len(p) for b, p in pools.items()})
    return {b: random.Random(f"{SEED}/{b}").sample(p, want[b]) for b, p in pools.items()}


def label_per_benchmark(tasks, split):
    """tasks in their order, labelled so that each client gets each type in its share (per_type_counts) and,
    within the type, each benchmark in that share too: the type's client labels, spread evenly (spread), are
    dealt over the type's tasks taken benchmark by benchmark (sorted names), each benchmark's tasks in file
    order. A benchmark's tasks get a run of the evenly spread labels, so every client gets its share of it (±1),
    spread through the run. τc per client down the file. Deterministic: no randomness."""
    names = [f"client-{i}" for i in range(len(split))]
    types = Counter(t["type"] for t in tasks)
    counts = per_type_counts(dict(sorted(types.items())), split)
    client = [None] * len(tasks)
    for ty in types:
        labels = spread([[names[c]] * counts[ty, c] for c in range(len(split)) if counts[ty, c]])
        order = sorted((i for i, t in enumerate(tasks) if t["type"] == ty),
                       key=lambda i: (tasks[i]["source_benchmark"], i))
        for i, c in zip(order, labels):
            client[i] = c
    seq, out = Counter(), []
    for i, (t, c) in enumerate(zip(tasks, client)):
        seq[c] += 1
        row = {"task_id": i + 1, "client_id": c, "timestamp": seq[c], "node_id": names.index(c), **t}
        if not row.get("gold"):
            row.pop("gold", None)
        out.append(row)
    return out


def main():
    v1 = "--v1" in sys.argv[1:]
    out_dir = os.path.join(SETS, "benchmark_mix_v1") if v1 else HERE
    deal = (lambda tasks, split: label(tasks, split, SEED)) if v1 else label_per_benchmark
    exp2, default = {}, []
    for kind in ("verification", "selection", "ranking"):
        drawn = draws(kind)
        exp2[kind] = [t for b in sorted(drawn) for t in drawn[b]]
        take = shares(DEFAULT_MIX[kind], {b: len(v) for b, v in sorted(drawn.items())})
        default += [t for b in sorted(drawn) for t in drawn[b][:take[b]]]

    default = interleave(default)
    sets = {name: deal(default, split) for name, split in SPLITS.items()}
    for name, n in SCALING.items():
        sets[name] = deal(default, [1] * n)
    for kind, name in EXP2.items():
        sets[name] = deal(interleave(exp2[kind]), SPLITS["exp1_default"])

    manifest = {"seed": SEED, "source": "datasets/final_LLM_run_datasets/p95_filtered",
                "labels": "label (per type; v1)" if v1 else "label_per_benchmark", "sets": {}}
    for name in sorted(sets):
        tasks = sets[name]
        with open(os.path.join(out_dir, name + ".jsonl"), "w", encoding="utf-8") as f:
            for t in tasks:
                f.write(json.dumps(t, ensure_ascii=False) + "\n")
        per_client = {}
        for t in tasks:
            per_client.setdefault(t["client_id"], Counter())[t["source_benchmark"]] += 1
        manifest["sets"][name + ".jsonl"] = {
            "tasks": len(tasks),
            "types": dict(Counter(t["type"] for t in tasks)),
            "source_benchmarks": dict(sorted(Counter(t["source_benchmark"] for t in tasks).items())),
            "clients": dict(sorted(Counter(t["client_id"] for t in tasks).items())),
        }
        if not v1:
            manifest["sets"][name + ".jsonl"]["client_benchmarks"] = {
                c: dict(sorted(per_client[c].items())) for c in sorted(per_client, key=lambda c: int(c.split("-")[1]))}
        print(f"{name}.jsonl: {len(tasks)} tasks, {manifest['sets'][name + '.jsonl']['source_benchmarks']}")
    with open(os.path.join(out_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main()
