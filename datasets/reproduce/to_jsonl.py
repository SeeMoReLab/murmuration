#!/usr/bin/env python3
"""Step 2: the downloaded sources as JSONL, one file per subset and split, in the layout datasets/ has.

  python3 -I to_jsonl.py <raw_dir> <datasets_dir>

The first download (2026-09-27) did this in two scripts, kept here as one with the same rules:
- a parquet file becomes JSONL: one row per line, json.dumps(row, ensure_ascii=False), bytes as base64, dates
  ISO (no source used here has either); rows in file order;
- a split's file is named <split>.jsonl (HF's "<split>-00000-of-00001[-hash]" shard names dropped; every source
  here has one shard per split);
- a JSONL source is copied as is; COFFE's per-level JSON files become one row per problem (its data.json row
  plus its test cases, stress tests, best and ground-truth solutions and io flag, looked up by final_prompt).
Writes only under <datasets_dir>; an existing file is overwritten.
"""
import base64
import datetime
import decimal
import glob
import json
import os
import re
import shutil
import sys

import pyarrow.parquet as pq

RAW, OUT = sys.argv[1], sys.argv[2]


def default(o):
    if isinstance(o, bytes):
        return base64.b64encode(o).decode()
    if isinstance(o, (datetime.date, datetime.datetime, datetime.time)):
        return o.isoformat()
    if isinstance(o, decimal.Decimal):
        return float(o)
    return str(o)


def dest(rel):
    p = os.path.join(OUT, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p


def parquet_dir(src_dir, dst_dir):
    """Every '<split>-NNNNN-of-NNNNN[-hash].parquet' in src_dir as dst_dir/<split>.jsonl."""
    files = sorted(glob.glob(os.path.join(RAW, src_dir, "*.parquet")))
    if not files:
        raise SystemExit(f"no parquet file in {os.path.join(RAW, src_dir)}")
    for f in files:
        split = re.match(r"(.+?)-\d{5}-of-\d{5}", os.path.basename(f)).group(1)
        pf, n = pq.ParquetFile(f), 0
        with open(dest(f"{dst_dir}/{split}.jsonl"), "w", encoding="utf-8") as out:
            for batch in pf.iter_batches(batch_size=2000):
                for row in batch.to_pylist():
                    out.write(json.dumps(row, ensure_ascii=False, default=default) + "\n")
                    n += 1
        if n != pf.metadata.num_rows:
            raise SystemExit(f"{f}: {n} rows written, {pf.metadata.num_rows} in the file")
        print(f"{n:>9} rows  {dst_dir}/{split}.jsonl")


def copy(src_rel, rel):
    shutil.copyfile(os.path.join(RAW, src_rel), dest(rel))
    print(f"   copied  {rel}")


def coffe_rows(level):
    d = os.path.join(RAW, "efficiency/coffe/datasets", level)
    load = lambda n: json.load(open(os.path.join(d, n), encoding="utf-8"))
    tc, stc, best, sol = (load(n) for n in
                          ("testcases.json", "stressful_testcases.json", "best_solutions.json", "solutions.json"))
    for rec in load("data.json"):
        p = rec["final_prompt"]
        yield {**rec, "correctness_testcases": tc[p], "stressful_testcases": stc[p],
               "best_solutions": best[p], "groundtruth_solutions": sol["prompt2groundtruth"][p],
               "io": sol["prompt2io"][p]}


def write_rows(rel, rows):
    n = 0
    with open(dest(rel), "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
            n += 1
    print(f"{n:>9} rows  {rel}")


# verification
for cfg in ("main", "socratic"):
    parquet_dir(f"deterministic/gsm8k/{cfg}", f"deterministic/gsm8k/{cfg}")
parquet_dir("deterministic/gsm8k_platinum/main", "deterministic/gsm8k_platinum/main")
for subj in ("algebra", "counting_and_probability", "geometry", "intermediate_algebra", "number_theory",
             "prealgebra", "precalculus"):
    parquet_dir(f"deterministic/math/{subj}", f"deterministic/math/{subj}")
parquet_dir("deterministic/squad/plain_text", "deterministic/squad")
# selection
for f in ("time_complexity_test_set", "space_complexity_test_set"):
    copy(f"efficiency/bigobench/data/{f}.jsonl", f"efficiency/bigobench/{f}.jsonl")
for level in ("function", "file"):
    write_rows(f"efficiency/coffe/{level}_level.jsonl", coffe_rows(level))
parquet_dir("efficiency/effibench/data", "efficiency/effibench")
copy("efficiency/effibench_github/data/dataset.json", "efficiency/effibench/dataset.json")
parquet_dir("efficiency/mercury/data", "efficiency/mercury")
# ranking
copy("open_ended/mt_bench_101/data/subjective/mtbench101.jsonl", "open_ended/mt_bench_101/mtbench101.jsonl")
parquet_dir("open_ended/soda_eval/data", "open_ended/soda_eval")
parquet_dir("open_ended/wildbench/v2", "open_ended/wildbench/v2")
