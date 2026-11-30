#!/usr/bin/env python3
"""Rebuild every experiment-2 benchmark test set from its upstream source, in an empty directory, and check
each file against the one the runs used (expected.sha256).

  python3 -I datasets/reproduce/reproduce.py <work_dir> [--skip-download]

<work_dir> gets a fresh tree, the repository's layout:
  <work_dir>/raw/                                    step 1, download.sh (pinned commits; checked by raw.sha256)
  <work_dir>/llmbft/datasets/<family>/<benchmark>/   step 2, to_jsonl.py, then one recorded edit (SOURCE_PATCHES)
  <work_dir>/llmbft/datasets/<family>/<benchmark>.jsonl   step 3, code/merge_datasets.py
  <work_dir>/llmbft/datasets/<family>/prompts.jsonl  step 4, code/build_prompts.py --only <the benchmarks>
                                                     step 5, one recorded edit (PATCHES)
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/exp2.*.jsonl + manifest_benchmarks.json
                                                     step 6, code/build_benchmark_all.py
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/p95_filtered/*_p95_*.jsonl
                                                     step 7, code/build_p95.py --from-manifest (p95_manifest.json)
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix/exp*.jsonl + manifest.json
                                                     step 8, code/build_mix.py (seed 67)
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix/exp6.1_long_5000.jsonl + manifest_long.json
                                                     step 8, code/build_long.py (seed 67, 5000 tasks, no repeats)
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix_v1/exp*.jsonl + manifest.json
                                                     step 8, code/build_mix.py --v1 (the first version's labels)
Step 9 compares every file with expected.sha256, and each manifest entry with expected_manifest_benchmarks.json
(how each set was drawn, the flawed questions swapped out and their replacements), and prints OK or each mismatch. Nothing outside <work_dir>
is written. The code run is the frozen copy in code/, not the live scripts in datasets/, so a later edit
there does not change what this rebuilds.

Needs Python 3 with pyarrow (to_jsonl.py), and hf + curl (download.sh). Built and checked with Python 3.15.0,
pyarrow 26.0.1, hf 1.12.0; the random draws use random.Random(<string seed>), stable across Python 3 versions.
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys

KIT = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.join(KIT, "code")
# benchmark → family; the order build_benchmark_all.py writes them in
BENCHMARKS = {"gsm8k": "deterministic", "math": "deterministic", "squad": "deterministic",
              "gsm8k_platinum": "deterministic", "bigobench": "efficiency", "coffe": "efficiency",
              "effibench": "efficiency", "mercury": "efficiency", "mt_bench_101": "open_ended",
              "soda_eval": "open_ended", "wildbench": "open_ended"}
# The one edit made to the local sources after the first download: the two U+2028 (LINE SEPARATOR) characters
# of GSM8K's train question "Clive opens a box full of different colored balls…" (row 2382 of main and of
# socratic train) were removed on 2026-09-27, 17 minutes after the conversion, most likely by an editor's
# "remove unusual line terminators". Train split only: no test set uses it, but prompts.jsonl's gsm8k rows do.
# (file under datasets/, character removed, how many times)
SOURCE_PATCHES = [("deterministic/gsm8k/main/train.jsonl", " ", 2),
                  ("deterministic/gsm8k/socratic/train.jsonl", " ", 2)]
# The one edit made to a prompts.jsonl row after build_prompts.py wrote it: the first gsm8k test question's
# curly apostrophe made straight, as the LLM_api_check profiling runs sent it and as every gsm8k test set
# carries it (manifest_benchmarks.json: prompt_differs_from_source). (family, row id, old text, new text)
PATCHES = [("deterministic", "gsm8k-000000", "Janet’s ducks", "Janet's ducks")]


def run(*cmd, cwd=None):
    print("$", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=cwd, check=True)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def rows_digest(prompts, bench):
    """sha256 of one benchmark's rows of a prompts.jsonl, in file order (the file also holds other benchmarks)."""
    h, head = hashlib.sha256(), f'{{"id": "{bench}-'.encode()
    with open(prompts, "rb") as f:
        for line in f:
            if line.startswith(head):
                h.update(line)
    return h.hexdigest()


def expected(name):
    """path → sha256 from a sha256sum-format file (a "prompts.jsonl#bench" path is that benchmark's rows)."""
    out = {}
    with open(os.path.join(KIT, name)) as f:
        for line in f:
            if line.strip() and not line.startswith("#"):
                digest, rel = line.split(None, 1)
                out[rel.strip()] = digest
    return out


def verify(root, sums):
    bad = 0
    for rel, want in sums.items():
        path, _, bench = rel.partition("#")
        full = os.path.join(root, path)
        if not os.path.exists(full):
            print(f"MISSING   {rel}")
            bad += 1
            continue
        got = rows_digest(full, bench) if bench else sha256(full)
        if got != want:
            print(f"DIFFERS   {rel}")
            bad += 1
    return bad


def patch_sources(datasets):
    for rel, ch, times in SOURCE_PATCHES:
        path = os.path.join(datasets, rel)
        text = open(path, encoding="utf-8", newline="").read()
        if text.count(ch) != times:
            raise SystemExit(f"patch {rel}: expected {times} × {ch!r}, found {text.count(ch)}")
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(text.replace(ch, ""))
        print(f"patched {rel}: {times} × {ch!r} removed")


def patch(datasets):
    for family, rid, old, new in PATCHES:
        path = os.path.join(datasets, family, "prompts.jsonl")
        lines = open(path, encoding="utf-8").readlines()
        hits = [i for i, l in enumerate(lines) if l.startswith(f'{{"id": "{rid}", ')]
        if len(hits) != 1 or lines[hits[0]].count(old) != 1:
            raise SystemExit(f"patch {rid}: expected one row with one {old!r}")
        lines[hits[0]] = lines[hits[0]].replace(old, new)
        with open(path, "w", encoding="utf-8") as f:
            f.writelines(lines)
        print(f"patched {family}/prompts.jsonl {rid}: {old!r} → {new!r}")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(args) != 1:
        raise SystemExit(__doc__)
    work = os.path.abspath(args[0])
    raw, repo = os.path.join(work, "raw"), os.path.join(work, "llmbft")
    datasets = os.path.join(repo, "datasets")
    final = os.path.join(datasets, "final_LLM_run_datasets")

    # 1. download (pinned) and check the bytes
    if "--skip-download" not in sys.argv:
        run("bash", os.path.join(KIT, "download.sh"), raw)
    if verify(raw, expected("raw.sha256")):
        raise SystemExit("downloaded files differ from raw.sha256")
    print("downloaded files: OK")

    # 2. JSONL per subset / split
    if os.path.exists(repo):
        shutil.rmtree(repo)
    run(sys.executable, "-I", os.path.join(KIT, "to_jsonl.py"), raw, datasets)
    patch_sources(datasets)

    # 3. one merged JSONL per benchmark (merge_datasets.py's MANIFEST entry for each)
    sys.path.insert(0, CODE)
    import merge_datasets
    for bench, family in BENCHMARKS.items():
        name = f"{family}/{bench}"
        path, counts = merge_datasets.merge(datasets, name, merge_datasets.MANIFEST[name])
        merge_datasets.check(path, counts)

    # 4–6. the frozen build scripts, placed where they live in the repository
    os.makedirs(final, exist_ok=True)
    os.makedirs(os.path.join(repo, "LLM_api_check"), exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_prompts.py"), datasets)
    shutil.copy(os.path.join(CODE, "build.py"), final)
    shutil.copy(os.path.join(CODE, "build_benchmark_all.py"), final)
    shutil.copy(os.path.join(CODE, "build_selection_set.py"), os.path.join(repo, "LLM_api_check"))
    run(sys.executable, "-I", "build_prompts.py", "--only", ",".join(BENCHMARKS), cwd=datasets)
    patch(datasets)
    run(sys.executable, "-I", os.path.join(final, "build_benchmark_all.py"), *BENCHMARKS, cwd=repo)

    # 7. the p95-filtered sets: each run's slowest 5% left out, from the recorded removed list (p95_manifest.json)
    p95 = os.path.join(final, "p95_filtered")
    os.makedirs(p95, exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_p95.py"), p95)
    shutil.copy(os.path.join(KIT, "p95_manifest.json"), os.path.join(p95, "manifest.json"))
    run(sys.executable, "-I", os.path.join(p95, "build_p95.py"), "--from-manifest", cwd=repo)

    # 8. the experiments' sets drawn from them (seed 67, an equal share per benchmark)
    mix = os.path.join(final, "benchmark_mix")
    os.makedirs(mix, exist_ok=True)
    os.makedirs(os.path.join(final, "benchmark_mix_v1"), exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_mix.py"), mix)
    run(sys.executable, "-I", os.path.join(mix, "build_mix.py"), cwd=repo)
    # and the first version (benchmark_mix_v1: the same tasks, clients dealt per type), which the runs
    # LLM_run_mix_zone and LLM_run_mix_zone_v2 used
    run(sys.executable, "-I", os.path.join(mix, "build_mix.py"), "--v1", cwd=repo)
    # and the 5000-task set for the longer 6.1 run (its own manifest_long.json)
    shutil.copy(os.path.join(CODE, "build_long.py"), mix)
    run(sys.executable, "-I", os.path.join(mix, "build_long.py"), cwd=repo)

    # 9. every file against the one the runs used
    bad = verify(datasets, expected("expected.sha256"))
    built = json.load(open(os.path.join(final, "manifest_benchmarks.json")))
    want = json.load(open(os.path.join(KIT, "expected_manifest_benchmarks.json")))
    for name in sorted(set(built) | set(want)):
        if built.get(name) != want.get(name):
            print(f"DIFFERS   manifest_benchmarks.json entry {name}")
            bad += 1
    if bad:
        raise SystemExit(f"{bad} file(s) differ from expected.sha256")
    print(f"OK: every file matches expected.sha256 ({len(expected('expected.sha256'))} checked) and every "
          f"manifest entry expected_manifest_benchmarks.json ({len(want)}); the test sets are in {final}")


if __name__ == "__main__":
    main()
