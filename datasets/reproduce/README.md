# Rebuilding the paper's LLM test sets

This folder rebuilds, from the public upstream sources, the 28 test sets of the paper's LLM runs:
- the 9 single-benchmark sets of Table 1 (`final_LLM_run_datasets/exp2.*_<benchmark>_*.jsonl`);
- their p95-filtered copies (`final_LLM_run_datasets/p95_filtered/`);
- the 10 mixed workloads drawn from those copies (`final_LLM_run_datasets/benchmark_mix/`).

It then checks each file, byte for byte, against the checksums in `expected.sha256`, those of the sets
the paper's runs used. One command does all of it:

```bash
pip install huggingface_hub pyarrow          # the hf CLI, and the parquet reader; also needs curl
python3 -I datasets/reproduce/reproduce.py /path/to/empty/work_dir
```

The run takes about 4 minutes and downloads about 500 MB. It writes only inside `work_dir` and ends with
`OK: every file matches …`, or lists each file that differs. The rebuilt test sets are in
`work_dir/llmbft/datasets/final_LLM_run_datasets/`. Add `--skip-download` to reuse an earlier download in
the same `work_dir`.

Tested with Python 3.15.0, pyarrow 26.0.1 and hf 1.12.0.

## What it rebuilds

| test set | benchmark (upstream) | how the tasks were chosen |
|---|---|---|
| `exp2.1_gsm8k_platinum_test_1000` | GSM8K-Platinum (`madrylab/gsm8k-platinum`) | 1000 of its test set at random, 2 flawed questions swapped out |
| `exp2.1_math_level1-3_test_1000` | MATH (`EleutherAI/hendrycks_math`) | 1000 of the Level 1–3 test problems, each level × subject keeping its share |
| `exp2.1_squad_validation_1000` | SQuAD v1.1 (`rajpurkar/squad`) | 1000 of the validation split at random; 1 flawed question swapped out |
| `exp2.2_bigobench_test_556` | BigO(Bench) (`facebook/BigOBench`) | both test sets, each problem once |
| `exp2.2_coffe_all_756` | COFFE (GitHub `JohnnyPeng18/Coffe`) | function and file level, all |
| `exp2.2_effibench_train_1000` | EffiBench (`DONG19/EffiBench`, plus GitHub `huangd1999/EffiBench`) | all |
| `exp2.2_mercury_train-eval_1000` | Mercury (`Elfsong/Mercury`) | 1000 of train and eval, each difficulty keeping its share |
| `exp2.3_mt_bench_101_all_1000` | MT-Bench-101 (GitHub `mtbench101/mt-bench-101`) | 1000, each task type keeping its share |
| `exp2.3_soda_eval_test_1000` | SODA-Eval (`Johndfm/soda_eval`) | 1000 of the test split at random |

Every random draw uses `random.Random("67/<benchmark>[/<stratum>]")`. A swapped-out question's replacement is
drawn from outside the benchmark's larger sample built with it: SQuAD's lies outside its 10% draw (1057 rows),
which `code/build_benchmark_all.py` keeps as `REPLACEMENT_AVOIDS`.

`expected_manifest_benchmarks.json` records, for each set:
- how it was drawn;
- its split and group counts;
- the questions swapped out, with the reason and the replacement (`excluded`);
- its type, dataset and client counts.

### The p95-filtered sets and the experiments' sets

**p95-filtered sets.** For each of the 9 benchmark sets, the slowest 5% of tasks are left
out: every task whose latency in its run was above that run's p95. The cut was computed once from the run
records (`paper_experiments/check_p95.py` recomputes it), and `p95_manifest.json` records every removed task (task id, sample id,
latency, failover). This folder replays that list, so it needs no run records. Kept rows are byte-identical
to the source set.

**The experiments' sets** (`benchmark_mix/`, seed 67) are drawn from the p95-filtered sets, with an equal
share per benchmark within each type:

| set | verification (Platinum / MATH L1–3 / squad) | selection (BigO / COFFE / EffiBench / Mercury) | ranking (mt_bench_101 / soda_eval) |
|---|---|---|---|
| `exp2.1_verification` | 334 / 333 / 333 | | |
| `exp2.2_selection` | | 250 / 250 / 250 / 250 | |
| `exp2.3_ranking` | | | 500 / 500 |
| `exp1_default` (and `exp3.*`, `exp4.*`, the same tasks) | 167 / 167 / 166 | 63 / 63 / 62 / 62 | 125 / 125 |

How the draws and labels work:
- **Draws:** each benchmark's tasks are a draw with `random.Random("67/<benchmark>")`.
- **exp1 inside exp2:** exp1 takes the first rows of each benchmark's draw, so every exp1 task is also in
  experiment 2's set of its type.
- **Remainders:** a remainder goes to the earlier benchmark, in sorted name order.
- **Order:** the same rule as `code/build.py`: each type, and each benchmark within it, is spread evenly
  through the run.
- **Clients:** each client gets each type in its share (25 / 25 / 25 / 25 for exp1 and 2.x, the load splits
  for 3.x, 7 / 10 / 13 equal clients for 4.x), and within each type every benchmark in that same share,
  within ±1. In exp2.2, for example, each client sends 62–63 tasks of each of the four selection benchmarks.
  The labels are dealt deterministically, with no random draw.

## The steps

| step | file | what it does |
|---|---|---|
| 1 | `download.sh` | Downloads each source at a fixed commit; `raw.sha256` checks every file. |
| 2 | `to_jsonl.py` | Converts each source to one JSONL per subset and split, in the layout of `datasets/benchmark_datasets/`: a parquet row becomes `json.dumps(row, ensure_ascii=False)`, and COFFE's per-level JSON files become one row per problem. |
| 3 | `code/merge_datasets.py` | Merges each benchmark's files into `datasets/<family>/<benchmark>.jsonl`, adding `_subset` / `_split` to each row and copying the rest byte for byte. |
| 4 | `code/build_prompts.py --only <benchmarks>` | Builds `datasets/<family>/prompts.jsonl`: one row per distinct prompt, `id` = `<benchmark>-<index>`, with the prompt, gold answers or hidden tests. |
| 5 | `code/build_benchmark_all.py` | Writes the 9 test sets and `manifest_benchmarks.json`. It uses `code/build.py` (task rows, client labels, even spreading). |
| 6 | `code/build_p95.py --from-manifest` | Writes the 9 p95-filtered sets, leaving out the tasks `p95_manifest.json` lists. |
| 7 | `code/build_mix.py` | Writes the 10 mixed workloads and their `manifest.json` (seed 67). |
| 8 | `reproduce.py` | Checks every file against `expected.sha256` and every manifest entry against `expected_manifest_benchmarks.json`. |

`code/` holds copies of the scripts that built the sets, cut to what these 28 sets need; `reproduce.py` copies
each into the work directory at its original place (`build.py`, `build_benchmark_all.py` in
`final_LLM_run_datasets/`, `build_p95.py` in `p95_filtered/`, `build_mix.py` in `benchmark_mix/`) and runs it
there. To rebuild with an edited script, put it in `code/`. The checksum check reports any changed outputs.

## Files

```
README.md                         this file
reproduce.py                      runs steps 1–8
download.sh                       step 1
to_jsonl.py                       step 2
code/                             steps 3–7, the build scripts
raw.sha256                        the downloaded files
expected.sha256                   every file the steps write: the per-split JSONL, the merged JSONL, each
                                  benchmark's prompts.jsonl rows, the 9 test sets, the 9 p95-filtered sets,
                                  the 10 mixed workloads and their manifest
expected_manifest_benchmarks.json the 9 test sets' manifest entries
p95_manifest.json                 the tasks each p95-filtered set leaves out, with their latency
```
