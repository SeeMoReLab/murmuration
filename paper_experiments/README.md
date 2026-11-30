# Rebuilding the paper's experiments

This folder holds everything needed to regenerate the test sets of the paper's evaluation (Section 7) and to rerun
every experiment on Google Cloud. It doesn't depend on any other result folder. All commands run from the
repository root.

| Path | Contents |
|---|---|
| `configs/` | The cluster configuration of every paper run, and the two attack configs (see "Configs" below) |
| `datasets/llm/` | Where the LLM test sets go; holds their manifests (how each was drawn) |
| `datasets/mock/tasks100000_seed67_exp1_llmsizes/` | The generator configs of the 100000-task test sets for the runs without LLMs; the sets are written next to them |
| `run_results/table1/` | The per-request records of the 9 Table 1 runs, from which the p95 cut was taken |
| `run_results/mock_answer_sizes.json` | The answer sizes measured in the LLM runs, which the mock test sets draw from (already copied into each generator config) |
| `check_p95.py` | Recomputes the p95 cut from `run_results/table1/` and compares it with the recorded one |

The test set files (`*.jsonl` under `datasets/`) aren't stored; steps 1 and 3 rebuild them.

## Requirements

- Go 1.22 or later
- Python 3 with `pyarrow` and `huggingface_hub` (`pip install pyarrow huggingface_hub`), and `curl`
- For the cloud runs:
  - the `gcloud` CLI, logged in, with a project selected;
  - quota for the machine types below (Arm `n4a`);
  - for the LLM runs, `OPENAI_API_KEY` (GPT-6 Luna) and `DEEPSEEK_API_KEY` (DeepSeek V4.1 Flash) in `.env` at the
    repository root. The setup steps copy it to the VMs.

## 1. LLM test sets

Download the nine benchmarks at pinned commits, rebuild every test set, and check each against its recorded
checksum (about 410 MB, about 4 minutes, written only inside the folder you give):

```bash
python3 -I datasets/reproduce/reproduce.py /path/to/empty/work_dir
```

It ends with `OK: every file matches expected.sha256 …`. Then copy the 28 rebuilt test sets from your work
directory into place:

```bash
W=/path/to/empty/work_dir/llmbft/datasets/final_LLM_run_datasets
L=paper_experiments/datasets/llm
for f in exp2.1_gsm8k_platinum_test_1000 exp2.1_squad_validation_1000 exp2.1_math_level1-3_test_1000 \
         exp2.2_bigobench_test_556 exp2.2_coffe_all_756 exp2.2_effibench_train_1000 \
         exp2.2_mercury_train-eval_1000 exp2.3_mt_bench_101_all_1000 exp2.3_soda_eval_test_1000; do
  cp "$W/$f.jsonl" $L/single_benchmark/
done
for f in exp2.1_gsm8k_platinum_test_p95_950 exp2.1_math_level1-3_test_p95_950 exp2.1_squad_validation_p95_950 \
         exp2.2_bigobench_test_p95_528 exp2.2_coffe_all_p95_718 exp2.2_effibench_train_p95_950 \
         exp2.2_mercury_train-eval_p95_950 exp2.3_mt_bench_101_all_p95_950 exp2.3_soda_eval_test_p95_950; do
  cp "$W/p95_filtered/$f.jsonl" $L/p95_filtered/
done
for f in exp1_default exp2.1_verification exp2.2_selection exp2.3_ranking exp3.1_load_40-20-20-20 \
         exp3.2_load_70-10-10-10 exp3.3_load_100-0-0-0 exp4.2_n7 exp4.3_n10 exp4.4_n13; do
  cp "$W/benchmark_mix/$f.jsonl" $L/benchmark_mix/
done
```

| Folder | Test sets | Used by |
|---|---|---|
| `single_benchmark/` | one per benchmark: 1000 tasks drawn at random with seed 67, or the whole benchmark (BigO(Bench) 556, COFFE 756) | Table 1 |
| `p95_filtered/` | each of those without its slowest 5% in its Table 1 run | input of the next row |
| `benchmark_mix/` | the mixed workloads drawn from the p95 sets (seed 67) | Tables 2 and 3 |

Each task row is self-contained: the final prompt, the gold answer, the dataset, the request type, the client
and its timestamp. A run reads nothing else from the datasets. `datasets/reproduce/README.md` lists the pinned
sources and every build step (the Python scripts in `datasets/reproduce/code/`).

## 2. Check the p95 cut (optional)

The p95-filtered sets drop the tasks that were slower than the 95th percentile in their Table 1 run. Step 1
replays the recorded list of dropped tasks; this recomputes it from the runs' own records:

```bash
python3 paper_experiments/check_p95.py        # ends with: every cut matches the manifest
```

## 3. Mock test sets (for the runs without LLMs)

Each repeats a mixed workload from step 1 to 100000 tasks, with a file of predetermined responses:
- N = 4 repeats `exp1_default`;
- N = 7, 10 and 13 repeat `exp4.2_n7`, `exp4.3_n10` and `exp4.4_n13`.

```bash
for n in 4 7 10 13; do
  go run ./cmd/testgen -test-config paper_experiments/datasets/mock/tasks100000_seed67_exp1_llmsizes/n${n}_exp1.yaml
done
```

Each writes `n<N>_exp1.jsonl` and `n<N>_exp1.mock.jsonl` next to its config. The configs record every parameter:
- the base workload and its sha256;
- seed 67;
- the measured answer sizes;
- each node's share of winning answers;
- the ranking noise.

All eight files are byte-identical to the ones the paper's runs used.

## 4. Quick check on one machine (optional, no cloud, no API key)

One run without LLMs: the first 20000 tasks of the N = 4 set, with the paper's N = 4 settings, every node on
localhost.

```bash
python3 -c "
import re, sys
n = iter(range(100))
s = open(sys.argv[1]).read()
s = re.sub(r'address: \"[^\"]+\"', lambda m: 'address: \"127.0.0.1:%d\"' % (50050 + next(n)), s)
open(sys.argv[2], 'w').write(s)" paper_experiments/configs/mock.n4.yaml local.n4.yaml
M=paper_experiments/datasets/mock/tasks100000_seed67_exp1_llmsizes
go run ./cmd/bench -config local.n4.yaml -testset $M/n4_exp1.jsonl -mock $M/n4_exp1.mock.jsonl -mock-llm all \
  -pacing burst -burst 36 -burst-gap 20ms -n 20000 -logdir '' -node-log=false -quiet -out mock_n4.jsonl
go run ./cmd/analyze -in mock_n4.jsonl
```

On a 10-core laptop all 20000 requests commit in about 13 s and every checkpoint epoch becomes stable. In the paper,
each node had its own VM.

## 5. Google Cloud: one or two runs first

Complete step 1 before either quick-start run. For the run without LLMs, also generate the N = 4 test set
and its mock responses as described in step 3. You can run just the N = 4 iteration of that step.

Each script below launches its VMs, which bill until torn down, and asks before launching (`YES=1` skips the
question). The machines are torn down at the end, or with the `teardown` command shown.

**A run without LLMs (no API cost): Table 4, N = 4.** It launches 4 node VMs and 2 client VMs, runs, and tears
them down:

```bash
GCP_ZONE=us-central1-b NODE_TYPE=n4a-highcpu-4 FORMAT=optimistic SIZES="4:1000:7:500:5200" RUNS=1 \
DATASET=$PWD/paper_experiments/datasets/mock/tasks100000_seed67_exp1_llmsizes MIX=exp1 \
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 RUN_PREFIX=scalability_ RUN_TAG=_exp4centralbm \
  scripts/deploy/gcp_sizes.sh
```

The paper's run committed all 100000 requests at 5174 req/s steady throughput, with p95 latency 204 ms.

**The LLM baseline: Table 2, first row.** This needs the API keys. `N=100` first runs only the first 100 tasks,
to check the setup cheaply:

```bash
CONFIG=paper_experiments/configs/llm.n4.yaml scripts/deploy/llm_runs.sh setup   # 4 nodes + 1 client, us-east4-c
export PACING="-pacing burst -burst 1 -burst-gap 20ms -burst-window 0 -quiet" STOP_AFTER=750s
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB N=100 scripts/deploy/llm_runs.sh 1          # smoke run: exp1_default_zone_n100
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB       scripts/deploy/llm_runs.sh 1          # the full run: exp1_default_zone
scripts/deploy/llm_runs.sh teardown
```

The paper's run committed all 1000 requests, every Attest answer correct, at a mean latency of 5.29 s.

## 6. Google Cloud: every run of the paper

In every LLM run, clients send 50 requests per second, open loop. Set this once:

```bash
export PACING="-pacing burst -burst 1 -burst-gap 20ms -burst-window 0 -quiet"
```

`scripts/deploy/llm_runs.sh list` shows every key and its run. Results land in:
- `experiments/LLM_run_<TAG>/runs/<run>/` for the LLM runs;
- `experiments/LLM_solo_gcp/` for the single-agent runs;
- `experiments/runs/<provider>/<run>/` for the runs without LLMs.

Each run directory holds the per-request JSONL, the epochs file, `<run>.summary.txt` and `<run>.analyze.txt`.

### Tables 2 and 3, Sections 7.3–7.5 and 7.8: four nodes in one zone

One deployment (4 × `n4a-highcpu-4` nodes, 1 × `n4a-highcpu-2` client, `us-east4-c`) serves all of these runs:

```bash
CONFIG=paper_experiments/configs/llm.n4.yaml scripts/deploy/llm_runs.sh setup
export STOP_AFTER=750s
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB scripts/deploy/llm_runs.sh 1 2.1 2.2 2.3 3.1 3.2 3.3 6.2e 6.3
scripts/deploy/llm_runs.sh 6.1s          # the non-responsive node ran with Go's default GC settings
scripts/deploy/llm_runs.sh teardown
```

| Key | Paper |
|---|---|
| `1` | Baseline (7.3) |
| `2.1` / `2.2` / `2.3` | Attest / Compete / Deliberate only (7.4) |
| `3.1` / `3.2` / `3.3` | Load share 40-20-20-20 / 70-10-10-10 / 100-0-0-0 (7.5) |
| `6.1s` | Non-responsive node (7.8) |
| `6.2e` | Solution attacks (7.8; `configs/byz_node3_solution_exact.yaml`) |
| `6.3` | Protocol attacks (7.8; `configs/byz_node3_protocol.yaml`) |

### Section 7.6: N = 7, 10 and 13

One deployment per size; tear one down before the next:

```bash
export STOP_AFTER=750s NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB
NODES=7  CONFIG=paper_experiments/configs/llm.n7.yaml  scripts/deploy/llm_runs.sh setup
scripts/deploy/llm_runs.sh 4.2 && scripts/deploy/llm_runs.sh teardown
NODES=10 CONFIG=paper_experiments/configs/llm.n10.yaml scripts/deploy/llm_runs.sh setup
scripts/deploy/llm_runs.sh 4.3 && scripts/deploy/llm_runs.sh teardown
NODES=13 CONFIG=paper_experiments/configs/llm.n13.yaml scripts/deploy/llm_runs.sh setup
scripts/deploy/llm_runs.sh 4.4 && scripts/deploy/llm_runs.sh teardown
```

### Section 7.7: geo-distribution

Each client is next to its node:
- **Zones of one region:** nodes in `us-central1-a/b/c/f`, on `n4a-highcpu-2`.
- **Four US regions:** nodes in `us-east4-c`, `us-east1-b`, `us-west1-b` and `us-west4-b`.

```bash
export STOP_AFTER=750s
PROVIDER=gcpregion NODE_TYPE=n4a-highcpu-2 CONFIG=paper_experiments/configs/llm.n4.region.yaml \
  scripts/deploy/llm_runs.sh setup
PROVIDER=gcpregion NODE_GOGC=400 NODE_GOMEMLIMIT=3GiB scripts/deploy/llm_runs.sh 5
PROVIDER=gcpregion scripts/deploy/llm_runs.sh teardown

PROVIDER=gcpgeo CONFIG=paper_experiments/configs/llm.n4.yaml scripts/deploy/llm_runs.sh setup
PROVIDER=gcpgeo NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB scripts/deploy/llm_runs.sh 5
PROVIDER=gcpgeo scripts/deploy/llm_runs.sh teardown
```

### Table 1: single-benchmark runs (Section 7.2)

Four deployments, one per configuration. The verification runs use 40 s Attest timeouts, the Compete runs 150 s
Compete timeouts, and the two Deliberate runs each have their own config. These runs used Go's default GC settings.

```bash
CONFIG=paper_experiments/configs/bench.verification.yaml scripts/deploy/llm_runs.sh setup
STOP_AFTER=750s scripts/deploy/llm_runs.sh 2.1.gsm8k_platinum_test_1000 2.1.squad_validation_1000 2.1.math_level1-3_test_1000
scripts/deploy/llm_runs.sh teardown

CONFIG=paper_experiments/configs/bench.selection.yaml scripts/deploy/llm_runs.sh setup
STOP_AFTER=600s scripts/deploy/llm_runs.sh 2.2.bigobench_test_556 2.2.coffe_all_756 2.2.effibench_train_1000 2.2.mercury_train-eval_1000
scripts/deploy/llm_runs.sh teardown

CONFIG=paper_experiments/configs/bench.ranking.mt_bench_101.yaml scripts/deploy/llm_runs.sh setup
STOP_AFTER=400s scripts/deploy/llm_runs.sh 2.3.mt_bench_101_all_1000
scripts/deploy/llm_runs.sh teardown

CONFIG=paper_experiments/configs/bench.ranking.soda_eval.yaml scripts/deploy/llm_runs.sh setup
STOP_AFTER=400s scripts/deploy/llm_runs.sh 2.3.soda_eval_test_1000
scripts/deploy/llm_runs.sh teardown
```

### Table 3: a single agent without consensus

Each of the four models answers the Attest-only workload alone, on one VM (`n4a-highcpu-4`, `us-east4-c`):

```bash
scripts/deploy/gcp_solo.sh setup
SET=exp2.1_verification MODELS=all scripts/deploy/gcp_solo.sh run
scripts/deploy/gcp_solo.sh teardown
```

### Tables 4 and 5: runs without LLMs (Section 7.9)

No API keys. Each command launches its VMs (2 client machines in one zone, one per node across zones), runs, and
tears them down.

```bash
export DATASET=$PWD/paper_experiments/datasets/mock/tasks100000_seed67_exp1_llmsizes MIX=exp1
export NODE_TYPE=n4a-highcpu-4 NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 RUNS=1 FORMAT=optimistic

# Table 4, N = 4, 7, 10, 13 in one zone (n:interval:epoch lag:checkpoint grace ms:offered req/s)
GCP_ZONE=us-central1-b RUN_PREFIX=scalability_ RUN_TAG=_exp4centralbm \
SIZES="4:1000:7:500:5200 7:1000:7:250:3600 10:750:9:250:2600 13:500:13:250:2050" scripts/deploy/gcp_sizes.sh

# Table 4, N = 4 across the zones of one region, and across four US regions
CLIENT_MACHINES=4 ZONES="us-central1-a us-central1-b us-central1-c us-central1-f" RUN_TAG=_exp5regionbm \
SIZES="4:1000:7:500:5200" scripts/deploy/gcpregion_sizes.sh
CLIENT_MACHINES=4 ZONES="us-east4-c us-east1-c us-west1-b us-west4-b" RUN_TAG=_exp5usllmbm \
SIZES="4:1000:7:500:5200" scripts/deploy/gcpgeo_sizes.sh

# Table 5: optimistic and pessimistic checkpoint reports at 3500 req/s
GCP_ZONE=us-central1-b RUN_PREFIX=formats_ RUN_TAG=_centralbm FORMATS="optimistic pessimistic" \
SIZES="4:1000:7:500:3500" scripts/deploy/gcp_sizes.sh
```

## Configs

`configs/` holds the cluster configuration each paper run used, with the timeouts the paper states (Sections 7.1,
7.2 and 7.6): Attest 20 s and Compete 60 s at the nodes (Table 1: 40 s and 150 s), and Deliberate 70 s at the client
(100 s at N = 7, 10 and 13). Each client's timer is 1 s longer than the nodes' timeout. In the Table 1 configs, the
timeouts of the types a run never sends differ from the paper's runs. The node addresses in the configs are the
paper's VMs; `scripts/deploy/gen_config.sh` replaces them with the new VMs' and keeps every other setting.

| Config | Runs |
|---|---|
| `llm.n4.yaml` | keys 1, 2.1–2.3, 3.1–3.3, 6.1s, 6.2e, 6.3, and 5 across four US regions |
| `llm.n4.region.yaml` | key 5 across the zones of one region (epoch lag 6) |
| `llm.n7.yaml`, `llm.n10.yaml`, `llm.n13.yaml` | keys 4.2, 4.3, 4.4 |
| `bench.verification.yaml`, `bench.selection.yaml`, `bench.ranking.mt_bench_101.yaml`, `bench.ranking.soda_eval.yaml` | Table 1 |
| `solo.n4.yaml` | Table 3, as a record: `gcp_solo.sh` uses `cluster_config/config.llm.n4.yaml`, which has the same models and model settings (a single-agent run has no timeouts or checkpoints) |
| `mock.n4.yaml`, `mock.n4.pessimistic.yaml`, `mock.n7.yaml`, `mock.n10.yaml`, `mock.n13.yaml` | Tables 4 and 5: what `gcp*_sizes.sh` builds from `cluster_config/config.n<N>.yaml` and the `SIZES` and `FORMAT` values above |
| `byz_node3_solution_exact.yaml`, `byz_node3_protocol.yaml` | the attacks of keys 6.2e and 6.3 |

`cluster_config/config.llm.n<N>.yaml` are the current LLM configs for new runs. They have the paper's timeouts
(Deliberate: 69 s at the nodes and 70 s at the client for N = 4, 99 s and 100 s for N = 7, 10 and 13), but other
checkpoint intervals and epoch lags (e.g. interval 100 instead of 80 at N = 4), so use `configs/` to reproduce the
paper.
