# Rebuilding the experiment-2 benchmark test sets

This folder rebuilds, from the public upstream sources:
- every benchmark test set of experiment 2 (`final_LLM_run_datasets/exp2.*_<benchmark>_*.jsonl`);
- their p95-filtered copies (`final_LLM_run_datasets/p95_filtered/`);
- the experiments' test sets drawn from those copies (`final_LLM_run_datasets/benchmark_mix/`, and the
  first version in `benchmark_mix_v1/`).

It then checks each file, byte for byte, against the checksums in `expected.sha256` (`datasets/final_LLM_run_datasets/`
keeps the sets the paper's runs used). One command does all of it:

```bash
pip install huggingface_hub pyarrow          # the hf CLI, and the parquet reader; also needs curl
python3 -I datasets/reproduce/reproduce.py /path/to/empty/work_dir
```

The run takes about 4 minutes and downloads about 410 MB. It writes only inside `work_dir` and ends with
`OK: every file matches …`, or lists each file that differs. The rebuilt test sets are in
`work_dir/llmbft/datasets/final_LLM_run_datasets/`. Add `--skip-download` to reuse an earlier download in
the same `work_dir`.

Tested with Python 3.15.0, pyarrow 26.0.1 and hf 1.12.0.

## What it rebuilds

| test set | benchmark (upstream) | how the tasks were chosen |
|---|---|---|
| `exp2.1_gsm8k_test_1319` / `_1000` | GSM8K (`openai/gsm8k`) | main test set / 1000 of it at random |
| `exp2.1_gsm8k_platinum_test_1209` / `_1000` | GSM8K-Platinum (`madrylab/gsm8k-platinum`) | its test set / 1000 at random, 2 flawed questions swapped out |
| `exp2.1_math_test_5000` / `_1000` | MATH (`EleutherAI/hendrycks_math`) | test split / 20%, each subject keeping its share |
| `exp2.1_math_level1-3_test_1000` | MATH | 1000 of the Level 1–3 test problems, each level × subject keeping its share |
| `exp2.1_squad_validation_10570` / `_1057` / `_1000` | SQuAD v1.1 (`rajpurkar/squad`) | validation split / 10% / the first 1000 of that 10%; 1 flawed question swapped out |
| `exp2.2_bigobench_test_556` | BigO(Bench) (`facebook/BigOBench`) | both test sets, each problem once |
| `exp2.2_coffe_all_756` | COFFE (GitHub `JohnnyPeng18/Coffe`) | function and file level, all |
| `exp2.2_effibench_train_1000` | EffiBench (`DONG19/EffiBench`, plus GitHub `huangd1999/EffiBench`) | all |
| `exp2.2_mercury_*` (6 sets) | Mercury (`Elfsong/Mercury`) | all / 1000 by difficulty / each difficulty / 1000 Medium by split |
| `exp2.3_mt_bench_101_all_1388` / `_1000` | MT-Bench-101 (GitHub `mtbench101/mt-bench-101`) | all / 1000, each task type keeping its share |
| `exp2.3_soda_eval_test_1224` / `_1000` | SODA-Eval (`Johndfm/soda_eval`) | 10% of the test split / the first 1000 of that 10% |
| `exp2.3_wildbench_test_1024` / `_634` | WildBench v2 (`allenai/WildBench`) | all / without coding, reasoning and math (built but never run) |

Every random draw uses `random.Random("67/<benchmark>[/<stratum>]")`. A smaller sample is the start of a larger
draw, so it lies inside it: squad's 1000 are inside its 1057, and soda_eval's 1000 inside its 1224.
`expected_manifest_benchmarks.json` records, for each set:
- how it was drawn;
- its split and group counts;
- the questions swapped out, with the reason and the replacement (`excluded`);
- its type, dataset and client counts.

### The p95-filtered sets and the experiments' sets

**p95-filtered sets.** For each of 12 benchmark sets run in experiment 2, the slowest 5% of tasks are left
out: every task whose latency in its run was above that run's p95. The cut was computed once from the run
records (`paper_experiments/check_p95.py` recomputes it for the 9 the paper uses), and `p95_manifest.json` records every removed task (task id, sample id,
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
- **First version, `benchmark_mix_v1/`:** the same tasks in the same order, but with each type's clients
  dealt over the type as a whole (`code/build.py`'s `label()`). Because the benchmarks are interleaved, that tied
  each client to one selection and one ranking benchmark. Earlier runs used it. `build_mix.py --v1` rebuilds it,
  and this folder checks it too.
- **The 5000-task set, `benchmark_mix/exp6.1_long_5000.jsonl`** (`build_long.py`, its own `manifest_long.json`),
  for the longer 6.1 run: 2500 verification (834 / 833 / 833), 1250 selection (313 / 313 / 312 / 312) and
  1250 ranking (625 / 625), drawn per benchmark with `random.Random("67/<benchmark>/long")`, with no task
  repeated (BigO-Bench's 528 tasks are why 10000 wouldn't fit), interleaved and labelled as above, 1250 tasks per
  client. This folder rebuilds and checks it too.

## The steps

| step | file | what it does |
|---|---|---|
| 1 | `download.sh` | Downloads each source at a fixed commit (see below); `raw.sha256` checks every file. |
| 2 | `to_jsonl.py` | Converts each source to one JSONL per subset and split, in the layout of `datasets/benchmark_datasets/`: a parquet row becomes `json.dumps(row, ensure_ascii=False)`, and COFFE's per-level JSON files become one row per problem. Then applies the recorded source edit (below). |
| 3 | `code/merge_datasets.py` | Merges each benchmark's files into `datasets/<family>/<benchmark>.jsonl`, adding `_subset` / `_split` to each row and copying the rest byte for byte. |
| 4 | `code/build_prompts.py --only <benchmarks>` | Builds `datasets/<family>/prompts.jsonl`: one row per distinct prompt, `id` = `<benchmark>-<index>`, with the prompt, gold answers or hidden tests. |
| 5 | `reproduce.py` (`PATCHES`) | Applies the one recorded edit to `prompts.jsonl` (below). |
| 6 | `code/build_benchmark_all.py` | Writes the 25 test sets and `manifest_benchmarks.json`. It uses `code/build.py` (task rows, client labels, even spreading) and `code/build_selection_set.py` (the two prompt cuts applied to selection prompts). |
| 7 | `code/build_p95.py --from-manifest` | Writes the 12 p95-filtered sets, leaving out the tasks `p95_manifest.json` lists. |
| 8 | `code/build_mix.py`, then `--v1`; `code/build_long.py` | Writes the experiments' 10 sets and their `manifest.json` (seed 67), then the first version's into `benchmark_mix_v1/`, and the 5000-task set. |
| 9 | `reproduce.py` | Checks every file against `expected.sha256` and every manifest entry against `expected_manifest_benchmarks.json`. |

`code/` holds frozen copies of the scripts that built the sets; `reproduce.py` copies each into the work
directory at its original place (`build.py`, `build_benchmark_all.py` in `final_LLM_run_datasets/`,
`build_p95.py` in `p95_filtered/`, `build_mix.py` and `build_long.py` in `benchmark_mix/`,
`build_selection_set.py` in `LLM_api_check/`) and runs it there. `datasets/build_prompts.py` and
`scripts/merge_datasets.py` are the live versions of `code/build_prompts.py` and `code/merge_datasets.py`; the
other scripts exist only here. A later edit to a live script cannot change what this folder rebuilds. To rebuild
with an edited script, copy it into `code/` and expect `expected.sha256` to report the files it changes.

## Pinned sources

Each commit is the one that was on the repository's main branch on 2026-09-27, the date of the first
download. A commit names fixed bytes, so the same download always returns the same files. For the
Hugging Face files, the checksums in `raw.sha256` are the repositories' own LFS sha256 values.

| source | commit |
|---|---|
| huggingface.co/datasets/openai/gsm8k | `740312add88f781978c0658806c59bc2815b9866` |
| huggingface.co/datasets/madrylab/gsm8k-platinum | `e762492455a1cf7967de89f05b6bef72fc713b66` |
| huggingface.co/datasets/EleutherAI/hendrycks_math | `21a5633873b6a120296cce3e2df9d5550074f4a3` |
| huggingface.co/datasets/rajpurkar/squad | `7b6d24c440a36b6815f21b70d25016731768db1f` |
| huggingface.co/datasets/facebook/BigOBench | `4eaa570861b819eded824ac7f4e5e70f7a63c008` |
| github.com/JohnnyPeng18/Coffe | `7979acb4f2b11cba6c81f3149f64f14a7931955f` |
| huggingface.co/datasets/DONG19/EffiBench | `cdbb570f8e1940f3a60f55fc031bec8b91696571` |
| github.com/huangd1999/EffiBench (`data/dataset.json`, Git LFS) | `d29e43bccdfa6a9ba9e76c10d79e4b57aaa4a154` |
| huggingface.co/datasets/Elfsong/Mercury | `98946f8e1ab656b7acdbd308d0de1eade9b2aefe` |
| github.com/mtbench101/mt-bench-101 | `bc18b3e2c18c99164e11528f1a79c92083db5953` |
| huggingface.co/datasets/Johndfm/soda_eval | `a70c2268e290f04096a0a0f3b1ea0a089cbdbe3b` |
| huggingface.co/datasets/allenai/WildBench | `26c49eb39d7d5ce2099b0bbafed5a88dcce954ec` |

## Two recorded edits

The files the runs used differ from a plain rebuild in two places. `reproduce.py` applies both edits, and
each one stops the run if it does not find exactly the text it expects.

1. **GSM8K train, one question** (`SOURCE_PATCHES`). The train question "Clive opens a box full of
   different colored balls…" (row 2382 of both `main` and `socratic`) contains two U+2028 line-separator
   characters upstream; the local copy lost them (most likely an editor removing unusual line
   terminators). No test set uses the train split, but the
   gsm8k rows of `prompts.jsonl` include it.
2. **The first GSM8K test question** (`PATCHES`). In `gsm8k-000000` of `prompts.jsonl`, "Janet’s ducks"
   has a straight apostrophe, "Janet's". That is the text the profiling runs sent and the
   text every gsm8k test set carries; `manifest_benchmarks.json` lists it under `prompt_differs_from_source`.

## Files

```
README.md                         this file
reproduce.py                      runs steps 1–9
download.sh                       step 1
to_jsonl.py                       step 2
code/                             steps 3–8, frozen copies of the build scripts
raw.sha256                        the downloaded files
expected.sha256                   every file the steps write: the per-split JSONL, the merged JSONL, each
                                  benchmark's prompts.jsonl rows, the 25 test sets, the 12 p95-filtered
                                  sets, the experiment sets (both versions) and their manifests
expected_manifest_benchmarks.json the 25 test sets' manifest entries
p95_manifest.json                 the tasks each p95-filtered set leaves out, with their latency
```
