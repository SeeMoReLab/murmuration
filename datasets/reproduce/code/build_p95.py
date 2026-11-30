#!/usr/bin/env python3
"""The experiment-2 benchmark test sets without their slowest 5%: each task whose latency in its benchmark run
was above that run's p95 is left out. Frozen copy (datasets/reproduce/code/); reproduce.py runs it with
--from-manifest from <work_dir>/llmbft/datasets/final_LLM_run_datasets/p95_filtered/ (the run records the
plain mode reads are no longer in the repository; paper_experiments/run_results/table1/ holds 9 of them).

  python3 -I datasets/final_LLM_run_datasets/p95_filtered/build_p95.py

For each of the 12 runs: p95 of total_ms over every request (linear interpolation between ranks, the report's
p95); a task is kept iff its total_ms <= p95. The kept rows are copied from the test set byte for byte, in file
order, so task_id and each client's timestamp (τc) keep their values and have gaps (cmd/bench only requires each
client's τc to increase). Output <test set name minus its count>_p95_<kept>.jsonl here, and manifest.json: per
file its source test set, run, p95 and every removed task (task_id, sample_id, latency, failed over or not).

  python3 -I …/build_p95.py --from-manifest

rebuilds the same files without the run records: each file drops the tasks its manifest.json entry lists as
removed (datasets/reproduce does this; the manifest is not rewritten).
"""
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))
SETS = os.path.dirname(HERE)
RUNS = os.path.join(ROOT, "experiments")
# test set → the run of it the report uses
REPORT_RUNS = [
    ("exp2.1_gsm8k_platinum_test_1000", "LLM_run_bench_2.1_owngen_v2"),
    ("exp2.1_squad_validation_1000", "LLM_run_bench_2.1_owngen_v2"),
    ("exp2.1_math_level1-3_test_1000", "LLM_run_bench_2.1_owngen_v2"),
    ("exp2.2_bigobench_test_556", "LLM_run_bench_code_sel150"),
    ("exp2.2_coffe_all_756", "LLM_run_bench_code_sel150"),
    ("exp2.2_effibench_train_1000", "LLM_run_bench_code_sel150"),
    ("exp2.2_mercury_train-eval_1000", "LLM_run_bench_code_sel150"),
    ("exp2.2_mercury_easy_train-eval_534", "LLM_run_bench_code_sel150"),
    ("exp2.2_mercury_medium_train-eval_1000", "LLM_run_bench_code_sel150"),
    ("exp2.2_mercury_hard_train-eval_306", "LLM_run_bench_code_sel150"),
    ("exp2.3_soda_eval_test_1000", "LLM_run_bench_1000_v2"),
    ("exp2.3_mt_bench_101_all_1000", "LLM_run_bench_1000_fast"),
]


def percentile(xs, p):
    xs = sorted(xs)
    k = (len(xs) - 1) * p / 100
    f = math.floor(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def main():
    manifest = {}
    for name, run in REPORT_RUNS:
        rdir = os.path.join(RUNS, run, "runs", name + "_zone_B")
        recs = {r["task_id"]: r for r in map(json.loads, open(os.path.join(rdir, name + "_zone_B.jsonl")))}
        lines = open(os.path.join(SETS, name + ".jsonl"), encoding="utf-8").readlines()
        if len(recs) != len(lines):
            raise SystemExit(f"{name}: {len(recs)} records, {len(lines)} tasks")
        p95 = percentile([r["total_ms"] for r in recs.values()], 95)
        kept, removed = [], []
        for line in lines:
            t = json.loads(line)
            r = recs[t["task_id"]]
            if r["total_ms"] <= p95:
                kept.append(line)
            else:
                removed.append({"task_id": t["task_id"], "sample_id": t["sample_id"],
                                "latency_s": round(r["total_ms"] / 1000, 1), "failed_over": bool(r.get("failed_over"))})
        out = f"{name.rsplit('_', 1)[0]}_p95_{len(kept)}.jsonl"
        with open(os.path.join(HERE, out), "w", encoding="utf-8") as f:
            f.writelines(kept)
        manifest[out] = {"from": f"datasets/final_LLM_run_datasets/{name}.jsonl",
                         "run": f"experiments/{run}/runs/{name}_zone_B",
                         "p95_s": round(p95 / 1000, 2), "tasks": len(lines), "kept": len(kept),
                         "removed": sorted(removed, key=lambda x: -x["latency_s"])}
        print(f"{out}: kept {len(kept)} of {len(lines)}, p95 {p95 / 1000:.2f} s, removed {len(removed)} "
              f"(slowest {max(x['latency_s'] for x in removed)} s, {sum(x['failed_over'] for x in removed)} failed over)")
    with open(os.path.join(HERE, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1, ensure_ascii=False)
        f.write("\n")


def from_manifest():
    """Each manifest entry's file again: its source test set less the tasks listed as removed."""
    manifest = json.load(open(os.path.join(HERE, "manifest.json")))
    for out, m in manifest.items():
        drop = {x["task_id"] for x in m["removed"]}
        src = os.path.join(SETS, os.path.basename(m["from"]))
        lines = open(src, encoding="utf-8").readlines()
        kept = [line for line in lines if json.loads(line)["task_id"] not in drop]
        if len(lines) != m["tasks"] or len(kept) != m["kept"]:
            raise SystemExit(f"{out}: {len(kept)} of {len(lines)} kept, manifest says {m['kept']} of {m['tasks']}")
        with open(os.path.join(HERE, out), "w", encoding="utf-8") as f:
            f.writelines(kept)
        print(f"{out}: kept {len(kept)} of {len(lines)} (removed list from manifest.json)")


if __name__ == "__main__":
    from_manifest() if "--from-manifest" in sys.argv[1:] else main()
