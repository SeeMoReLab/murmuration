# Murmuration: Byzantine-Robust Data Processing with Untrusted LLM Agents

A consensus layer in which every node pairs a consensus process with an LLM agent. Results are committed only with signed, verifiable evidence. There are three protocols, chosen per request by its `type`:

- `verification` (Attest): one verifiable answer, validated by the other nodes.
- `selection` (Compete): candidates from every node, compared by a deterministic ranking function.
- `ranking` (Deliberate): candidates from every node, ranked by every node, with the rankings weighted by reputation.

**Node numbering:** the paper numbers nodes from 1 (n1, n2, …); the code, configs and file names number them from 0,
so the paper's n<sub>i</sub> is node i−1 here, and client-i is paired with node i. For example, the paper's faulty node
n4 is node 3 (`paper_experiments/configs/byz_node3_*.yaml`).

## Requirements
- Go 1.22 or later
- `protoc` with `protoc-gen-go` and `protoc-gen-go-grpc`, only to regenerate `internal/pb` (`make proto`)
- API keys for the LLMs a config names (each node's `api_key_env`; a node whose key is unset fails to start):
  - `cluster_config/config.yaml`: `GEMINI_API_KEY` and `GROQ_API_KEY`
  - `cluster_config/config.llm.n4.yaml`: `OPENAI_API_KEY` and `DEEPSEEK_API_KEY`
  - the larger LLM configs put at most two nodes on one key, so they add `OPENAI_API_KEY_2` and `DEEPSEEK_API_KEY_2` (N = 7), `OPENAI_API_KEY_3` and `DEEPSEEK_API_KEY_3` (N = 10) and `OPENAI_API_KEY_4` (N = 13)

  For the LLM configs, `cp sample_env .env` and replace each placeholder with your key. The Go binaries don't read `.env`; export the keys first (`set -a; source .env; set +a`). The mock LLM (`-mock-llm`) needs no key.

## Cluster configs (`cluster_config/`)
| File | Use |
|---|---|
| `config.yaml` | n = 4 on Gemini / Groq: the default `-config` of the binaries, the Makefile and the tests |
| `config.llm.n{4,7,10,13}.yaml` | GPT-6 Luna and DeepSeek V4.1 Flash nodes, the paper's models (to reproduce the paper, use `paper_experiments/configs/`) |
| `config.llm_sel150.n4.yaml` | `config.llm.n4.yaml` with the single-benchmark runs' timeouts (client: Attest 41 s, Compete 151 s) |
| `config.n{4,7,10,13}.yaml` | mock-LLM clusters for the runs without LLMs |

## Build and test
- `make build` builds `bin/pbft-node`, `bin/pbft-client`, `bin/bench`, `bin/analyze` and `bin/testgen`
- `make pki` creates any missing key pair under `keys/`, one per node and one per client (`FORCE=1` regenerates them all)
- `make test` runs the package unit tests

## Running a cluster

### Node: `cmd/node`
| Flag | Type | Default | Description |
|---|---|---|---|
| `--id` | int | `0` | Node ID |
| `--config` | string | `cluster_config/config.yaml` | Cluster config |
| `--byzantine` | string | `""` | Startup fault mode: `always_reject`, `wrong_answer`, `silent`, `crash_silent`, `equivocate`, `proposer_equivocate`, `in_dark`, `aggregation`, `authentication` |
| `--mock-llm` | bool | config's `llm.mock_llm` | Answer with the mock LLM (no API call) |
| `--logdir` | string | `logs` | Directory for the node log and message log |
| `--historydir` | string | `""` | Directory for the per-sequence history (empty: none) |
| `--node-log` | bool | `true` | Write the operational log |

### Client: `cmd/client`
| Flag | Type | Default | Description |
|---|---|---|---|
| `--id` | int | `0` | Client index i: signs as `client-i` |
| `--config` | string | `cluster_config/config.yaml` | Cluster config |
| `--type` | string | `""` | `verification`, `selection` or `ranking` (required with `--prompt`) |
| `--prompt` | string | `""` | Send one prompt (single-prompt mode) |
| `--scenarios` | string | `""` | Run a scenarios CSV (scenario mode) |
| `--node` | int | `-1` | Node to try first (default: head of the client's preference list) |
| `--timeout` | duration | per-type `client_sec` | The client's timer before it broadcasts |

### MacOS
- Put the config's API keys in `.env` (`start.sh` sources it; for `make run-node-*`, export them first)
- Run `./start.sh` to generate the PKI, build, and open one terminal window per node (`./start.sh wrong_answer` makes node 3 Byzantine), or start nodes one by one with `make run-node-0` … `make run-node-3`
- Send a request: `make run-client ID=0 ARGS='-type verification -prompt "What is 2+2?"'`

## Benchmarks: `cmd/bench`
`cmd/bench` runs the whole cluster in one process, sends requests through one client per node, and writes one JSON record per request.

| Flag | Type | Default | Description |
|---|---|---|---|
| `-config` | string | `cluster_config/config.yaml` | Cluster config |
| `-testset` | string | `""` | Test set from `cmd/testgen`: each task carries its dataset, type and client |
| `-suite`, `-data`, `-type` | string | `""` | One benchmark suite instead of a test set |
| `-n` | int | `20` | Tasks to run (with `-testset`: the first n, default all) |
| `-mock-llm` | string | config's | `all`, `none` or node ids that answer with the mock LLM |
| `-mock` | string | `""` | With `-testset`: play back its mock-answer file (no LLM calls) |
| `-pacing` | string | from the flags given | `client` (`-client-rate`, `-client-gap`) or `burst` (`-burst`, `-burst-gap`, `-burst-window`) |
| `-batch` | int | `1` | Requests in flight across all clients (0: no cap) |
| `-byzantine` | string | `""` | `node:behavior` pairs, e.g. `2:wrong_answer,3:always_reject` |
| `-byzantine-config` | string | `""` | Rate-driven Byzantine nodes (format: see `cmd/bench/byzantine.go`) |
| `-crash` | string | `""` | Node ids that are down for the whole run |
| `-solo-node` | int | `-1` | Single-agent baseline: this node alone answers every request |
| `-stop-after` | duration | `0` | The run's time limit |
| `-out` | string | `""` | Per-request JSONL, read by `cmd/analyze -in` |
| `-quiet` | bool | `false` | No per-request log lines |

Example: `go run ./cmd/bench -testset testset.jsonl -mock-llm all -out run.jsonl`, then `go run ./cmd/analyze -in run.jsonl`.

Other tools:
- `cmd/testgen -test-config <yaml>` builds a test set: total tasks split by percentage across clients, request types and datasets, plus an optional mock-answer file (`mock_flag: true`)
- `cmd/analyze -in <jsonl>` prints latency, the time split, correctness and failovers of a run
- `cmd/repsim -run <run dir>` replays a run's certified epochs under other reputation parameters

## Datasets

Rebuild the paper's LLM test sets with `python3 -I datasets/reproduce/reproduce.py <work_dir>`. The script
downloads the nine benchmark sources, checks the generated files against `expected.sha256`, and writes
the test sets to `<work_dir>/llmbft/datasets/final_LLM_run_datasets/`.

## Paper experiments
[`paper_experiments/README.md`](paper_experiments/README.md) rebuilds every test set of the paper's evaluation and shows how to rerun each experiment on Google Cloud: example commands, and the settings that change for every other run. `paper_experiments/configs/` holds the exact cluster configuration of each paper run.
