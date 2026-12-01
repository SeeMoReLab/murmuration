#!/usr/bin/env python3
"""Rebuild the paper's LLM test sets from their upstream sources, in an empty directory, and check each file
against the one the runs used (expected.sha256).

  python3 -I datasets/reproduce/reproduce.py <work_dir> [--skip-download]

<work_dir> gets a fresh tree, the repository's layout:
  <work_dir>/raw/                                    step 1, download.sh (pinned commits; checked by raw.sha256)
  <work_dir>/llmbft/datasets/<family>/<benchmark>/   step 2, to_jsonl.py
  <work_dir>/llmbft/datasets/<family>/<benchmark>.jsonl   step 3, code/merge_datasets.py
  <work_dir>/llmbft/datasets/<family>/prompts.jsonl  step 4, code/build_prompts.py --only <the benchmarks>
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/exp2.*.jsonl + manifest_benchmarks.json
                                                     step 5, code/build_benchmark_all.py
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/p95_filtered/*_p95_*.jsonl
                                                     step 6, code/build_p95.py --from-manifest (p95_manifest.json)
  <work_dir>/llmbft/datasets/final_LLM_run_datasets/benchmark_mix/exp*.jsonl + manifest.json
                                                     step 7, code/build_mix.py (seed 67)
Step 8 compares every file with expected.sha256, and each manifest entry with expected_manifest_benchmarks.json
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
BENCHMARKS = {"math": "deterministic", "squad": "deterministic", "gsm8k_platinum": "deterministic",
              "bigobench": "efficiency", "coffe": "efficiency", "effibench": "efficiency", "mercury": "efficiency",
              "mt_bench_101": "open_ended", "soda_eval": "open_ended"}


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

    # 3. one merged JSONL per benchmark (merge_datasets.py's MANIFEST entry for each)
    sys.path.insert(0, CODE)
    import merge_datasets
    for bench, family in BENCHMARKS.items():
        name = f"{family}/{bench}"
        path, counts = merge_datasets.merge(datasets, name, merge_datasets.MANIFEST[name])
        merge_datasets.check(path, counts)

    # 4–5. the frozen build scripts, placed where they live in the repository
    os.makedirs(final, exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_prompts.py"), datasets)
    shutil.copy(os.path.join(CODE, "build.py"), final)
    shutil.copy(os.path.join(CODE, "build_benchmark_all.py"), final)
    run(sys.executable, "-I", "build_prompts.py", "--only", ",".join(BENCHMARKS), cwd=datasets)
    run(sys.executable, "-I", os.path.join(final, "build_benchmark_all.py"), *BENCHMARKS, cwd=repo)

    # 6. the p95-filtered sets: each run's slowest 5% left out, from the recorded removed list (p95_manifest.json)
    p95 = os.path.join(final, "p95_filtered")
    os.makedirs(p95, exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_p95.py"), p95)
    shutil.copy(os.path.join(KIT, "p95_manifest.json"), os.path.join(p95, "manifest.json"))
    run(sys.executable, "-I", os.path.join(p95, "build_p95.py"), "--from-manifest", cwd=repo)

    # 7. the experiments' sets drawn from them (seed 67, an equal share per benchmark)
    mix = os.path.join(final, "benchmark_mix")
    os.makedirs(mix, exist_ok=True)
    shutil.copy(os.path.join(CODE, "build_mix.py"), mix)
    run(sys.executable, "-I", os.path.join(mix, "build_mix.py"), cwd=repo)

    # 8. every file against the one the runs used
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
