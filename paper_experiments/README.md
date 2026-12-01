# Rebuilding the paper's experiments

This folder holds everything needed to regenerate the test sets of the paper's evaluation (Section 7) and to rerun
every experiment on Google Cloud. It doesn't depend on any other result folder. All commands run from the
repository root.

**Node numbering:** the paper numbers nodes from 1 (n1, n2, …); the code, configs and file names number them from 0,
so the paper's n<sub>i</sub> is node i−1 here, and client-i is paired with node i. For example, the faulty node n4 of
Section 7.8 is node 3 (`configs/byz_node3_*.yaml`), and n1, whose load share Section 7.5 varies, is node 0 (client-0).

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
    repository root. The setup steps copy it to the VMs. The N = 7, 10 and 13 configs put at most two nodes on one
    key, so Section 7.6 also needs `OPENAI_API_KEY_2` and `DEEPSEEK_API_KEY_2` (N = 7), `OPENAI_API_KEY_3` and
    `DEEPSEEK_API_KEY_3` (N = 10) and `OPENAI_API_KEY_4` (N = 13). A node whose key is unset fails to start.
    `sample_env` lists them all: `cp sample_env .env`, then replace each placeholder with your key.

## 1. LLM test sets

Download the nine benchmarks at pinned commits, rebuild every test set, and check each against its recorded
checksum (about 500 MB, about 4 minutes, written only inside the folder you give):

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
| `benchmark_mix/` | the mixed workloads drawn from the p95 sets (seed 67) | Figure 2 and Table 2 |

Each task row is self-contained: the final prompt, the gold answer, the dataset, the request type, the client
and its timestamp. A run reads nothing else from the datasets.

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

A working setup ends with all 20000 requests committed and every checkpoint epoch stable (about 13 s on a
10-core laptop).

## 5. Google Cloud

Complete step 1 first; the runs without LLMs also need their test sets from step 3. Each script launches its VMs,
which bill until torn down, and asks before launching (`YES=1` skips the question).

Results land in:
- `experiments/LLM_run_<TAG>/runs/<run>/` for the LLM runs (`TAG`: `zone`, `region` or `geo`);
- `experiments/runs/<provider>/<run>/` for the runs without LLMs;
- `experiments/LLM_solo_gcp/` for the single-agent runs.

Each run directory holds the per-request JSONL, the epochs file, `<run>.summary.txt` and `<run>.analyze.txt`.

### LLM runs

They need the API keys. The clients send 50 requests per second, open loop.

**The baseline, experiment 1 (Figure 2, Section 7.3):** four `n4a-highcpu-4` nodes and one `n4a-highcpu-2` client in
`us-east4-c`:

```bash
export PACING="-pacing burst -burst 1 -burst-gap 20ms -burst-window 0 -quiet" STOP_AFTER=750s
CONFIG=paper_experiments/configs/llm.n4.yaml scripts/deploy/llm_runs.sh setup
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB scripts/deploy/llm_runs.sh 1
scripts/deploy/llm_runs.sh teardown
```

**Geo-distributed, four US regions (Section 7.7):** the baseline's workload with one node, and its client, in each
of `us-east4-c`, `us-east1-b`, `us-west1-b` and `us-west4-b`:

```bash
export PACING="-pacing burst -burst 1 -burst-gap 20ms -burst-window 0 -quiet" STOP_AFTER=750s
PROVIDER=gcpgeo CONFIG=paper_experiments/configs/llm.n4.yaml scripts/deploy/llm_runs.sh setup
PROVIDER=gcpgeo NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB scripts/deploy/llm_runs.sh 5
PROVIDER=gcpgeo scripts/deploy/llm_runs.sh teardown
```

The other LLM runs are one of these two with the changes below. `scripts/deploy/llm_runs.sh list` shows every key.

| Paper | Like | Change |
|---|---|---|
| Figure 2 and Table 2, Sections 7.4, 7.5, 7.8 | baseline | keys `2.1` `2.2` `2.3` (Attest / Compete / Deliberate only), `3.1` `3.2` `3.3` (load shares), `6.2e` and `6.3` (attacks) on the same deployment; `6.1s` (non-responsive node) without `NODE_GOGC` / `NODE_GOMEMLIMIT` |
| Section 7.6, N = 7, 10, 13 | baseline | `NODES=7 CONFIG=paper_experiments/configs/llm.n7.yaml` at setup and key `4.2` (N = 10: `llm.n10.yaml`, `4.3`; N = 13: `llm.n13.yaml`, `4.4`); one deployment per size |
| Section 7.7, zones of one region | geo | `PROVIDER=gcpregion`, plus `NODE_TYPE=n4a-highcpu-2 CONFIG=paper_experiments/configs/llm.n4.region.yaml` at setup and `NODE_GOMEMLIMIT=3GiB` for the run |
| Table 1 (Section 7.2) | baseline | one deployment per `bench.*.yaml` config (see "Configs"); keys `2.x.<set>`, e.g. `2.1.gsm8k_platinum_test_1000`; `STOP_AFTER` 750s for Attest, 600s for Compete, 400s for Deliberate; without `NODE_GOGC` / `NODE_GOMEMLIMIT` |
| Table 2, single agent | — | `scripts/deploy/gcp_solo.sh setup`, then `SET=exp2.1_verification MODELS=all scripts/deploy/gcp_solo.sh run`, then `scripts/deploy/gcp_solo.sh teardown` |

### Runs without LLMs (Tables 3 and 4, Section 7.9)

No API keys. Each command launches its VMs, runs, and tears them down. Every run without LLMs uses a 500 ms
checkpoint grace.

Each `SIZES` entry is one run, `n:interval:epoch lag:checkpoint grace ms:offered req/s`, so `4:1000:7:500:5200` is:
- `4`: the cluster size, N = 4 node VMs;
- `1000`: the checkpoint interval (`consensus.checkpoint_interval`), the instances of one proposer each checkpoint
  epoch covers;
- `7`: the epoch lag (`consensus.epoch_lag`), how many stable epochs apart nodes may be and still answer each other;
- `500`: the checkpoint grace in ms (`consensus.checkpoint_grace_ms`), how long the epoch leader waits for more
  checkpoint reports after it has 2f+1;
- `5200`: the offered load in requests per second, open loop.

**Pacing:** the clients send a burst of rate ÷ 50 requests every 20 ms, by the clock, whatever is still in flight.
The burst is a whole number, so the rate moves in steps of 50 req/s: a rate that isn't a multiple of 50 runs at the
multiple below it (3520 req/s runs at 3500).

**Throughput** in Tables 3 and 4 is the steady throughput, as the paper defines it (Section 7.9): the requests
completed between the 10% and 90% completions, divided by the time between those two completions, each request
completing at its send time plus its latency. This leaves out the ramp-up at the start and the drain of the requests
still in flight at the end. Each run's summary prints it as `steady`, beside `samples/s` on the `wall_time` line,
which is the whole-run rate (every request over the whole run, a little lower); the paper uses `steady`.

The script writes these settings into the config it deploys, built from `cluster_config/config.n<N>.yaml`. Several
entries in one `SIZES`, separated by spaces, run one after another, each on its own VMs. The four scalability
entries are also the scripts' default `SIZES`. Each size needs its own test set from step 3 (`n<N>_exp1.jsonl` and
`n<N>_exp1.mock.jsonl`).

**Scalability, one zone, N = 4, 7, 10 and 13:** N node VMs in `us-central1-b`, one size after another:

```bash
GCP_ZONE=us-central1-b NODE_TYPE=n4a-highcpu-4 FORMAT=optimistic RUNS=1 \
SIZES="4:1000:7:500:5200 7:1000:7:500:3600 10:750:9:500:2600 13:500:13:500:2050" \
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 RUN_PREFIX=scalability_ RUN_TAG=_exp4centralbm \
  scripts/deploy/gcp_sizes.sh
```

For one size only, give only its entry, e.g. `SIZES="7:1000:7:500:3600"`.

**Zones of one region, N = 4:** one node VM in each of the four zones of `us-central1` (`us-central1-a`,
`us-central1-b`, `us-central1-c` and `us-central1-f`):

```bash
NODE_TYPE=n4a-highcpu-4 FORMAT=optimistic SIZES="4:1000:7:500:5200" RUNS=1 \
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 \
ZONES="us-central1-a us-central1-b us-central1-c us-central1-f" \
  scripts/deploy/gcpregion_sizes.sh
```

**Four US regions, N = 4:** one node VM and one client VM in each of `us-east4-c`, `us-east1-c`, `us-west1-b` and
`us-west4-b`:

```bash
NODE_TYPE=n4a-highcpu-4 FORMAT=optimistic SIZES="4:1000:7:500:5200" RUNS=1 \
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 RUN_TAG=_exp5usllmbm \
CLIENT_MACHINES=4 ZONES="us-east4-c us-east1-c us-west1-b us-west4-b" \
  scripts/deploy/gcpgeo_sizes.sh
```

**Report formats, optimistic against pessimistic (Table 4), N = 4:** both formats on the same VMs in
`us-central1-b`, one after the other:

```bash
GCP_ZONE=us-central1-b NODE_TYPE=n4a-highcpu-4 FORMATS="optimistic pessimistic" SIZES="4:1000:7:500:3500" RUNS=1 \
NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB MONITOR=1 \
  scripts/deploy/gcp_sizes.sh
```

## Configs

`configs/` holds the cluster configuration each paper run used, with the timeouts the paper states (Sections 7.1,
7.2 and 7.6), given as the client's timeout: Attest 21 s, Compete 61 s and Deliberate 70 s (Table 1: Attest 41 s and
Compete 151 s; Deliberate 100 s at N = 7, 10 and 13). In the Table 1 configs, the
timeouts of the types a run never sends differ from the paper's runs. The node addresses in the configs are the
paper's VMs; `scripts/deploy/gen_config.sh` replaces them with the new VMs' and keeps every other setting.

| Config | Runs |
|---|---|
| `llm.n4.yaml` | keys 1, 2.1–2.3, 3.1–3.3, 6.1s, 6.2e, 6.3, and 5 across four US regions |
| `llm.n4.region.yaml` | key 5 across the zones of one region (epoch lag 6) |
| `llm.n7.yaml`, `llm.n10.yaml`, `llm.n13.yaml` | keys 4.2, 4.3, 4.4 |
| `bench.verification.yaml`, `bench.selection.yaml`, `bench.ranking.mt_bench_101.yaml`, `bench.ranking.soda_eval.yaml` | Table 1 |
| `solo.n4.yaml` | Table 2, as a record: `gcp_solo.sh` uses `cluster_config/config.llm.n4.yaml`, which has the same models and model settings (a single-agent run has no timeouts or checkpoints) |
| `mock.n4.yaml`, `mock.n4.pessimistic.yaml`, `mock.n7.yaml`, `mock.n10.yaml`, `mock.n13.yaml` | Tables 3 and 4: what `gcp*_sizes.sh` built from `cluster_config/config.n<N>.yaml` with each run's `SIZES` and `FORMAT` settings |
| `byz_node3_solution_exact.yaml`, `byz_node3_protocol.yaml` | the attacks of keys 6.2e and 6.3 |

`cluster_config/config.llm.n<N>.yaml` are the current LLM configs for new runs. They have the paper's timeouts
(client: Attest 21 s, Compete 61 s, Deliberate 70 s for N = 4 and 100 s for N = 7, 10 and 13), but other
checkpoint intervals and epoch lags (e.g. interval 100 instead of 80 at N = 4), so use `configs/` to reproduce the
paper.
