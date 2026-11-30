# Distributed runs: one machine per node and per client

These scripts run a `cmd/bench` experiment with each node and each client machine as its own process on its own machine: a Compute Engine VM, or a process on your laptop with the `local` provider. A run produces the same `<run>.jsonl`, `<run>.epochs.jsonl` and summary as an in-process `cmd/bench` run, so `cmd/analyze` reads it unchanged.

## How it works

`cmd/bench` plays every part, chosen by `-role`:

| role | where | what it does |
|---|---|---|
| `node -id i` | node machine i | Builds node i as the in-process bench does and serves on its config address. On SIGTERM it writes `node<i>.telemetry.json` and exits. |
| `client -clients 0+4` | client machine | Runs only those clients' jobs against the remote nodes, starting at `-start-at`. Writes the client records and a `.meta.json`. |
| `wait` | first client machine | Polls a node until the run's checkpoint epochs are stable. |
| `merge` | your machine | Joins the client records with every node's telemetry into the run's JSONL, epochs file and summary. |

Every role takes the same run flags (`-testset`, `-mock`, `-mock-llm`, pacing, …). Nodes keep their telemetry in memory and dump it once at the end.

A provider only writes `hosts.tsv`, one row per machine:

```
role  id  private_ip  ssh_host  ssh_user  arch
node  0   10.0.1.12   34.86.4.20 user      arm64
client 0+4 10.0.1.30  34.86.4.77 user      arm64
```

Providers: `local/`, `gcp/` (one zone), `gcpgeo/` (several regions), `gcpregion/` (several zones of one region). Each keeps its state in `deployrun/<provider>/` (gitignored): `hosts.tsv`, the staged config, the PKI and the binaries. Several deployments can be up at once. `gen_config.sh`, `deploy.sh` and `run.sh` use the only deployment there is; with several, name one:

```bash
PROVIDER=gcp scripts/deploy/deploy.sh …
PROVIDER=gcpgeo scripts/deploy/run.sh …
```

`DEPLOY_DIR` overrides the directory.

## Steps

```bash
# 1. machines → hosts.tsv
scripts/deploy/local/launch.sh 4          # 4 nodes + 4 client processes on this machine
# or: scripts/deploy/gcp/launch.sh        # Compute Engine (settings in scripts/deploy/gcp/gcp.env)

# 2. cluster config (node addresses → machines) and the PKI
scripts/deploy/gen_config.sh              # base: cluster_config/config.n<N>.yaml
#    CHECKPOINT_INTERVAL=10001 / EPOCH_LAG=2 / EPOCH_WAIT_MS=4000 scripts/deploy/gen_config.sh   — overrides

# 3. ship the binary, config, files and keys (each host gets only its own private key)
#    (mock test sets: generate them first with scripts/exp_datasets.sh)
scripts/deploy/deploy.sh experiments/datasets/<set>/n4_mixed.jsonl experiments/datasets/<set>/n4_mixed.mock.jsonl
#    SHIP_ENV=1 also copies .env (LLM API keys) to the nodes — for real-LLM runs

# 4. one experiment (files by the basenames deploy.sh shipped)
scripts/deploy/run.sh n4_burst -testset n4_mixed.jsonl -mock n4_mixed.mock.jsonl -mock-llm all \
    -pacing burst -burst 13 -burst-gap 100ms -quiet -node-log=false

# 5. release the machines
scripts/deploy/local/teardown.sh          # or scripts/deploy/gcp/teardown.sh
```

`run.sh` writes `experiments/runs/<provider>/<run>/`:
- `<run>.jsonl`, `<run>.epochs.jsonl`, `<run>.summary.txt`, `<run>.analyze.txt`
- the `config.yaml`, `hosts.tsv` and `RUN` (the args) it ran with
- `raw/<role><id>/`: every machine's logs, node dumps (`node<id>.telemetry.json.gz`) and client records

Each run restarts every node (nothing is persisted). Other `run.sh` options:
- `-crash 2,5` in the args leaves those nodes unstarted.
- `MERGE_ASYNC=1` (set by the `gcp*_sizes.sh` scripts) merges and analyzes in the background (`<run>/merge.log`), so the next run or teardown starts at once.
- `NODE_GOGC=400 NODE_GOMEMLIMIT=6GiB` sets the nodes' Go GC settings (recorded in `RUN`; the summary prints the GC cost).

Helpers: `monitor.sh` (CPU/memory per host), `progress.sh` (per-driver progress), `rtt.sh` (TCP round trips between machines), `run_watched.sh` (`run.sh` stopped on the first epoch mismatch).

## GCP

Prerequisites:
- the gcloud CLI, logged in (`gcloud auth login`), with a project set (`gcloud config set project <id>`, or `GCP_PROJECT`)
- the Compute Engine API enabled and billing linked
- quota in the region for the vCPUs (`CPUS` and the family's, e.g. `C4A_CPUS`) and one external IP per VM (`IN_USE_ADDRESSES`)

Settings are in `gcp/gcp.env`; the environment overrides them:

```bash
NODES=13 CLIENT_MACHINES=13 GCP_ZONE=us-central1-a scripts/deploy/gcp/launch.sh
```

`launch.sh`:
- asks before launching (`YES=1` skips it); the VMs bill until `teardown.sh`
- creates the VMs `llmbft-<TAG>-node<i>` / `-client<k>`, labelled `llmbft-run=<TAG>`, in one zone, on Debian 12 (arm64 build for `c4a`/`n4a`/`t2a`, else amd64)
- opens the node ports among the VMs and ssh from your IP only
- installs `SSH_KEY` (default `~/.ssh/llmbft_gcp`, generated if missing) for `SSH_USER`; `OSLOGIN=1` where an org policy enforces OS Login
- installs rsync and chrony (for `run.sh`'s clock check)
- `PLACEMENT=compact`: one placement policy (not every family supports it); `SPOT=1`: Spot VMs (may be reclaimed mid-run)

`SHARED_MACHINES=2` launches only 2 machines and spreads the roles over them, to check the setup end to end (timings are not measurements), e.g. on a free trial:

```bash
SHARED_MACHINES=2 NODES=4 CLIENT_MACHINES=1 NODE_TYPE=e2-standard-2 VOLUME_GB=10 scripts/deploy/gcp/launch.sh
```

What is running: `gcloud compute instances list --filter=labels.llmbft-run=llmbft`.

`gcp_sizes.sh` sweeps cluster sizes (launch, configure, deploy, run, teardown per size) into `experiments/runs/gcp/`. `llm_runs.sh` runs the paper's real-LLM experiments (`llm_runs.sh list` shows them); `gcp_solo.sh` runs the solo baseline on one VM.

## GCP across regions (`gcpgeo`)

Its own provider (`gcpgeo/`, state in `deployrun/gcpgeo/`, runs in `experiments/runs/gcpgeo/`). Node i goes to `ZONES[i mod Z]`, client machine k to `CLIENT_ZONES[k mod C]` (default `ZONES`). Default zones, one per continent: `us-east4-c` (N. Virginia), `europe-west4-a` (Netherlands), `asia-southeast1-b` (Singapore), `australia-southeast1-b` (Sydney). All VMs share one VPC network and talk over internal IPs. VMs are labelled `llmbft-run=geo`. `launch.sh` prints the plan per region before asking and writes `zones.tsv` beside `hosts.tsv`.

Quotas are per region (in-use IPs, CPUs per family) and global (CPUs).

```bash
NODES=4 scripts/deploy/gcpgeo/launch.sh                  # then gen_config.sh, deploy.sh, run.sh as usual
ZONES="us-east4-c europe-west4-a" scripts/deploy/gcpgeo/launch.sh
SIZES="4:1000:4:500:4400" WINDOW=4 scripts/deploy/gcpgeo_sizes.sh
scripts/deploy/gcpgeo/teardown.sh
```

Wide-area round trips are much longer, so the graces and `epoch_wait_ms` (`EPOCH_WAIT_MS` to `gen_config.sh`) may need raising.

## GCP regional (`gcpregion`): several zones of one region

The `gcpgeo` launcher with its own settings (`gcpregion/gcpregion.env`: `us-east4-a us-east4-b us-east4-c`, `TAG=region`), state (`deployrun/gcpregion/`) and runs (`experiments/runs/gcpregion/`). Every VM counts against one region's quotas.

```bash
SIZES="4:1000:4:500:4400" WINDOW=4 scripts/deploy/gcpregion_sizes.sh
scripts/deploy/gcpregion/teardown.sh
```

## SSH connection reuse

`lib.sh` reuses one ssh connection per host (`ControlMaster`, kept 2 minutes) for every `on`, `push` and `pull`, so frequent polling isn't reset by firewalls or sshd's `MaxStartups`. `SSH_MUX=0` turns it off.

## Notes and limits

- `-burst-window`, open-loop bursts and client pacing work with any number of client machines; the `gcp*_sizes.sh` scripts take `WINDOW=W`.
- Another provider only needs a `launch.sh`/`teardown.sh` that writes `hosts.tsv`; everything else is shared.
- GCP without external IPs is not supported (ssh would need IAP tunnelling).
- No TLS. The node ports are open only among the deployment's VMs.
